import asyncio
import json
import time
from datetime import datetime, timezone
from enum import StrEnum

from faststream import Depends
from faststream.rabbit import RabbitMessage
from sqlalchemy.exc import DataError, IntegrityError, InterfaceError, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import settings
from src.core.database import get_session
from src.core.logger import (
    db_query_source_var,
    extract_w3c_traceparent,
    setup_trigger_logger,
    span_id_var,
    trace_id_var,
)
from src.infra.messaging.broker import broker
from src.infra.messaging.events.payload import AuditLogPayload
from src.infra.messaging.exchanges import dlx_exchange, exchange_log
from src.infra.messaging.queues import dlq_queue, log_receiver_queue
from src.infra.observability.metrics import (
    DB_WRITE_DURATION,
    EVENT_LAG_SECONDS,
    INFLIGHT_MESSAGES,
    INGESTED,
    MESSAGES_PROCESSED,
    PAYLOAD_BYTES,
    REJECTED,
    action_label,
    microservice_label,
)
from src.models.log import AuditLog

logger = setup_trigger_logger('db.audit')

# Índice único de audit_log.event_id
EVENT_ID_UNIQUE_INDEX = 'ix_audit_log_event_id'


class WriteOutcome(StrEnum):
    STORED = 'stored'
    DUPLICATE = 'duplicate'
    DATA_ERROR = 'data_error'
    INTEGRITY_ERROR = 'integrity_error'
    DB_UNAVAILABLE = 'db_unavailable'
    VALIDATION_ERROR = 'validation_error'
    ERROR = 'error'


def is_duplicate_event(error: IntegrityError) -> bool:
    orig = getattr(error, 'orig', None)
    diag = getattr(orig, 'diag', None)
    constraint = getattr(diag, 'constraint_name', None)
    if constraint == EVENT_ID_UNIQUE_INDEX:
        return True
    sqlstate = getattr(orig, 'sqlstate', None) or getattr(orig, 'pgcode', None)
    return sqlstate == '23505' and EVENT_ID_UNIQUE_INDEX in str(orig)


def _estimate_payload_bytes(data: AuditLogPayload) -> int:
    try:
        delta_bytes = len(
            json.dumps(data.changes, ensure_ascii=False, default=str).encode('utf-8')
        )
    except Exception:
        delta_bytes = 0
    reason_bytes = len((data.reason or '').encode('utf-8'))
    return delta_bytes + reason_bytes


def _compute_event_lag_seconds(event_ts: datetime) -> float | None:
    now_utc = datetime.now(timezone.utc)
    ts = (
        event_ts
        if event_ts.tzinfo is not None
        else event_ts.replace(tzinfo=timezone.utc)
    )
    return max((now_utc - ts).total_seconds(), 0.0)


async def persist_audit_log(
    data: AuditLogPayload, session: AsyncSession, queue: str
) -> WriteOutcome:
    """Grava o log e registra as métricas; a confirmação da mensagem fica com o
    handler, pois a fila principal e a DLQ tratam falhas de forma diferente."""
    source_name = 'consumer_dlq' if queue == 'dlq' else 'consumer_main'
    src_token = db_query_source_var.set(source_name)
    microservice = microservice_label(data.microservice)
    act = action_label(data.action)
    PAYLOAD_BYTES.labels(microservice=microservice).observe(
        _estimate_payload_bytes(data)
    )

    start = time.perf_counter()
    INFLIGHT_MESSAGES.labels(queue=queue).inc()
    try:
        new_log = AuditLog(
            event_id=data.log_id,
            user_id=data.actor.user_id,
            entity_type=data.resource,
            entity_id=str(data.resource_id),
            service_source=data.microservice,
            action=data.action,
            delta=data.changes,
            reason=data.reason,
            event_timestamp=data.timestamp,
        )

        session.add(new_log)
        await session.commit()
        outcome = WriteOutcome.STORED
        lag = _compute_event_lag_seconds(data.timestamp)
        if lag is not None:
            EVENT_LAG_SECONDS.labels(microservice=microservice).observe(lag)
        logger.info(
            'Log de auditoria persistido com sucesso',
            extra={
                'obs_fields': {
                    'event.domain': 'audit.ingest',
                    'microservice': microservice,
                    'action': act,
                    'entity_type': data.resource,
                    'log_id': data.log_id,
                    'queue': queue,
                    'outcome': str(outcome),
                }
            },
        )

    except IntegrityError as exc:
        await session.rollback()
        if is_duplicate_event(exc):
            outcome = WriteOutcome.DUPLICATE
            logger.info(
                'Evento duplicado ignorado; mensagem confirmada',
                extra={
                    'obs_fields': {
                        'event.domain': 'audit.ingest',
                        'microservice': microservice,
                        'log_id': data.log_id,
                        'queue': queue,
                        'outcome': str(outcome),
                    }
                },
            )
        else:
            outcome = WriteOutcome.INTEGRITY_ERROR
            logger.error(
                'Violação de integridade ao gravar AuditLog',
                extra={
                    'obs_fields': {
                        'event.domain': 'audit.ingest',
                        'microservice': microservice,
                        'log_id': data.log_id,
                        'queue': queue,
                        'outcome': str(outcome),
                        'error_type': type(exc).__name__,
                    }
                },
            )

    except DataError as exc:
        await session.rollback()
        outcome = WriteOutcome.DATA_ERROR
        logger.error(
            'Erro de dados/truncamento ao gravar AuditLog',
            extra={
                'obs_fields': {
                    'event.domain': 'audit.ingest',
                    'microservice': microservice,
                    'log_id': data.log_id,
                    'queue': queue,
                    'outcome': str(outcome),
                    'error_type': type(exc).__name__,
                }
            },
        )

    except (OperationalError, InterfaceError) as exc:
        await session.rollback()
        outcome = WriteOutcome.DB_UNAVAILABLE
        logger.error(
            'Banco indisponível durante gravação de AuditLog',
            extra={
                'obs_fields': {
                    'event.domain': 'audit.ingest',
                    'microservice': microservice,
                    'log_id': data.log_id,
                    'queue': queue,
                    'outcome': str(outcome),
                    'error_type': type(exc).__name__,
                }
            },
        )

    except Exception as exc:
        await session.rollback()
        outcome = WriteOutcome.ERROR
        logger.error(
            'Falha inesperada ao gravar AuditLog no banco',
            extra={
                'obs_fields': {
                    'event.domain': 'audit.ingest',
                    'microservice': microservice,
                    'log_id': data.log_id,
                    'queue': queue,
                    'outcome': str(outcome),
                    'error_type': type(exc).__name__,
                }
            },
            exc_info=True,
        )
    finally:
        INFLIGHT_MESSAGES.labels(queue=queue).dec()
        db_query_source_var.reset(src_token)

    duration = time.perf_counter() - start
    DB_WRITE_DURATION.labels(queue=queue, outcome=outcome).observe(duration)
    MESSAGES_PROCESSED.labels(
        queue=queue, microservice=microservice, action=act, outcome=outcome
    ).inc()

    if outcome in {WriteOutcome.STORED, WriteOutcome.DUPLICATE}:
        INGESTED.labels(microservice=microservice, outcome=outcome).inc()
    elif queue == 'main':
        # Rejeições primárias contadas apenas na fila principal; retentativas de DLQ
        # ficam segregadas em atelie_audit_messages_total{queue="dlq"} e write_duration.
        REJECTED.labels(microservice=microservice, outcome=outcome).inc()
    return outcome


@broker.subscriber(queue=log_receiver_queue, exchange=exchange_log)
async def saved_log_audit(
    data: AuditLogPayload,
    msg: RabbitMessage,
    session: AsyncSession = Depends(get_session),
):
    trace_id, span_id = extract_w3c_traceparent(msg.headers)
    t_tok = trace_id_var.set(trace_id)
    s_tok = span_id_var.set(span_id)
    try:
        outcome = await persist_audit_log(data, session, queue='main')
        if outcome in {WriteOutcome.STORED, WriteOutcome.DUPLICATE}:
            await msg.ack()
        else:
            # Vai para a DLQ (x-dead-letter-exchange da fila principal)
            await msg.reject()
    finally:
        trace_id_var.reset(t_tok)
        span_id_var.reset(s_tok)


@broker.subscriber(queue=dlq_queue, exchange=dlx_exchange)
async def reprocess_dlq_audit(
    data: AuditLogPayload,
    msg: RabbitMessage,
    session: AsyncSession = Depends(get_session),
):
    trace_id, span_id = extract_w3c_traceparent(msg.headers)
    t_tok = trace_id_var.set(trace_id)
    s_tok = span_id_var.set(span_id)
    try:
        outcome = await persist_audit_log(data, session, queue='dlq')
        if outcome in {WriteOutcome.STORED, WriteOutcome.DUPLICATE}:
            await msg.ack()
        else:
            # Backoff evita tempestade de rollbacks/consumo de sequence em poison pills.
            if settings.DLQ_RETRY_DELAY_SECONDS > 0:
                await asyncio.sleep(settings.DLQ_RETRY_DELAY_SECONDS)
            await msg.nack(requeue=True)
    finally:
        trace_id_var.reset(t_tok)
        span_id_var.reset(s_tok)
