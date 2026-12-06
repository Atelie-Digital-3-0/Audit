"""Gravação dos logs recebidos e tratamento das falhas.

Nenhuma mensagem é descartada: o produtor apaga o log depois que o RabbitMQ o
recebe, então a mensagem só pode sair do broker depois de gravada no banco.

- evento repetido: já está salvo, a mensagem é confirmada;
- mensagem inválida ou dado recusado pelo banco: fila de retenção;
- banco indisponível: fila de espera, sem limite de tentativas;
- erro inesperado: fila de espera e, esgotadas as tentativas, fila de retenção.
"""

import asyncio
import json
import time
from datetime import datetime, timezone
from enum import StrEnum

from faststream.rabbit import RabbitMessage
from pamqp.commands import Basic
from pydantic import ValidationError
from sqlalchemy.exc import DataError, IntegrityError, InterfaceError, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import settings
from src.core.logger import (
    db_query_source_var,
    extract_w3c_traceparent,
    setup_trigger_logger,
    span_id_var,
    trace_id_var,
)
from src.infra.messaging.broker import broker
from src.infra.messaging.events.payload import AuditLogPayload
from src.infra.messaging.queues import parking_queue, retry_queue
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
# Quantidade de erros inesperados já ocorridos com a mensagem
ATTEMPTS_HEADER = 'x-attempts'
ERROR_HEADER = 'x-error'
# Espera antes de devolver à fila uma mensagem que não pôde ser encaminhada
REQUEUE_DELAY_SECONDS = 5
# Cabeçalhos W3C repassados ao mover a mensagem entre filas
TRACE_HEADERS = {'traceparent', 'Traceparent', 'tracestate'}


class WriteOutcome(StrEnum):
    STORED = 'stored'
    DUPLICATE = 'duplicate'
    DATA_ERROR = 'data_error'
    INTEGRITY_ERROR = 'integrity_error'
    DB_UNAVAILABLE = 'db_unavailable'
    VALIDATION_ERROR = 'validation_error'
    ERROR = 'error'


# Resultados que exigem correção antes de nova tentativa
PARK_OUTCOMES = {
    WriteOutcome.DATA_ERROR,
    WriteOutcome.INTEGRITY_ERROR,
    WriteOutcome.VALIDATION_ERROR,
}


def is_duplicate_event(error: IntegrityError) -> bool:
    orig = getattr(error, 'orig', None)
    diag = getattr(orig, 'diag', None)
    constraint = getattr(diag, 'constraint_name', None)
    if constraint == EVENT_ID_UNIQUE_INDEX:
        return True
    sqlstate = getattr(orig, 'sqlstate', None) or getattr(orig, 'pgcode', None)
    return sqlstate == '23505' and EVENT_ID_UNIQUE_INDEX in str(orig)


def describe(error: Exception) -> str:
    """Resumo do erro sem o conteúdo da mensagem, que tem dados pessoais."""
    if isinstance(error, ValidationError):
        problems = (
            f'{".".join(map(str, item["loc"])) or "corpo"}: {item["type"]}'
            for item in error.errors()
        )
        return f'Mensagem inválida ({"; ".join(problems)})'
    sqlstate = getattr(getattr(error, 'orig', None), 'sqlstate', None)
    suffix = f' (SQLSTATE {sqlstate})' if sqlstate else ''
    return f'{type(error).__name__}{suffix}'


def _estimate_payload_bytes(data: AuditLogPayload) -> int:
    try:
        delta_bytes = len(
            json.dumps(data.changes, ensure_ascii=False, default=str).encode('utf-8')
        )
    except Exception:
        delta_bytes = 0
    reason_bytes = len((data.reason or '').encode('utf-8'))
    return delta_bytes + reason_bytes


def _compute_event_lag_seconds(event_ts: datetime) -> float:
    now_utc = datetime.now(timezone.utc)
    ts = (
        event_ts
        if event_ts.tzinfo is not None
        else event_ts.replace(tzinfo=timezone.utc)
    )
    return max((now_utc - ts).total_seconds(), 0.0)


def _log_failure(
    message: str,
    data: AuditLogPayload,
    queue: str,
    outcome: WriteOutcome,
    exc: Exception,
) -> None:
    logger.error(
        message,
        extra={
            'obs_fields': {
                'event.domain': 'audit.ingest',
                'microservice': microservice_label(data.microservice),
                'log_id': data.log_id,
                'queue': queue,
                'outcome': str(outcome),
                'error_type': type(exc).__name__,
            }
        },
        # Só o erro inesperado leva o traceback
        exc_info=outcome == WriteOutcome.ERROR,
    )


async def _write(
    data: AuditLogPayload, session: AsyncSession, queue: str
) -> tuple[WriteOutcome, Exception | None]:
    """Grava o log e registra as métricas; o destino da mensagem fica com
    process_audit_message."""
    source_name = 'consumer_dlq' if queue == 'dlq' else 'consumer_main'
    src_token = db_query_source_var.set(source_name)
    microservice = microservice_label(data.microservice)
    act = action_label(data.action)
    PAYLOAD_BYTES.labels(microservice=microservice).observe(
        _estimate_payload_bytes(data)
    )

    error: Exception | None = None
    start = time.perf_counter()
    INFLIGHT_MESSAGES.labels(queue=queue).inc()
    try:
        session.add(
            AuditLog(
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
        )
        await session.commit()
        outcome = WriteOutcome.STORED
        EVENT_LAG_SECONDS.labels(microservice=microservice).observe(
            _compute_event_lag_seconds(data.timestamp)
        )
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
        error = exc
        if is_duplicate_event(exc):
            # O produtor pode reenviar um evento: o log já está salvo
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
            _log_failure(
                'Violação de integridade ao gravar AuditLog', data, queue, outcome, exc
            )

    except DataError as exc:
        await session.rollback()
        error = exc
        outcome = WriteOutcome.DATA_ERROR
        _log_failure(
            'Erro de dados/truncamento ao gravar AuditLog', data, queue, outcome, exc
        )

    except (OperationalError, InterfaceError, OSError) as exc:
        await session.rollback()
        error = exc
        outcome = WriteOutcome.DB_UNAVAILABLE
        _log_failure(
            'Banco indisponível durante gravação de AuditLog', data, queue, outcome, exc
        )

    except Exception as exc:
        await session.rollback()
        error = exc
        outcome = WriteOutcome.ERROR
        _log_failure(
            'Falha inesperada ao gravar AuditLog no banco', data, queue, outcome, exc
        )
    finally:
        INFLIGHT_MESSAGES.labels(queue=queue).dec()
        db_query_source_var.reset(src_token)

    _record_write_metrics(
        queue, microservice, act, outcome, time.perf_counter() - start
    )
    return outcome, error


def _record_write_metrics(
    queue: str, microservice: str, act: str, outcome: WriteOutcome, duration: float
) -> None:
    DB_WRITE_DURATION.labels(queue=queue, outcome=outcome).observe(duration)
    MESSAGES_PROCESSED.labels(
        queue=queue, microservice=microservice, action=act, outcome=outcome
    ).inc()

    if outcome in {WriteOutcome.STORED, WriteOutcome.DUPLICATE}:
        INGESTED.labels(microservice=microservice, outcome=outcome).inc()
    elif queue == 'main':
        # Rejeições primárias contadas apenas na fila principal; o que chega pela
        # DLQ fica segregado em atelie_audit_messages_total{queue="dlq"}.
        REJECTED.labels(microservice=microservice, outcome=outcome).inc()


async def persist_audit_log(
    data: AuditLogPayload, session: AsyncSession, queue: str
) -> WriteOutcome:
    """Grava o log e registra as métricas, sem confirmar nem mover a mensagem."""
    outcome, _ = await _write(data, session, queue)
    return outcome


def _record_validation_error(queue: str, error: ValidationError) -> None:
    MESSAGES_PROCESSED.labels(
        queue=queue,
        microservice='unknown',
        action='OTHER',
        outcome=WriteOutcome.VALIDATION_ERROR,
    ).inc()
    if queue == 'main':
        REJECTED.labels(
            microservice='unknown', outcome=WriteOutcome.VALIDATION_ERROR
        ).inc()
    logger.error(
        'Payload de auditoria inválido rejeitado na validação Pydantic',
        extra={
            'obs_fields': {
                'event.domain': 'audit.ingest',
                'queue': queue,
                'outcome': str(WriteOutcome.VALIDATION_ERROR),
                'error_count': error.error_count(),
            }
        },
    )


async def process_audit_message(
    msg: RabbitMessage, session: AsyncSession, queue: str = 'main'
) -> None:
    trace_id, span_id = extract_w3c_traceparent(msg.headers)
    t_tok = trace_id_var.set(trace_id)
    s_tok = span_id_var.set(span_id)
    try:
        await _process(msg, session, queue)
    finally:
        trace_id_var.reset(t_tok)
        span_id_var.reset(s_tok)


async def _process(msg: RabbitMessage, session: AsyncSession, queue: str) -> None:
    attempts = int((msg.headers or {}).get(ATTEMPTS_HEADER, 0))

    try:
        data = AuditLogPayload.model_validate_json(msg.body)
    except ValidationError as e:
        _record_validation_error(queue, e)
        await park(msg, describe(e), attempts)
        return

    outcome, error = await _write(data, session, queue)

    if outcome in {WriteOutcome.STORED, WriteOutcome.DUPLICATE}:
        await msg.ack()
    elif outcome in PARK_OUTCOMES:
        await park(msg, describe(error), attempts)
    elif outcome == WriteOutcome.DB_UNAVAILABLE:
        await retry_later(msg, describe(error), attempts)
    else:
        attempts += 1
        if attempts >= settings.MESSAGING_MAX_ATTEMPTS:
            await park(msg, describe(error), attempts)
        else:
            await retry_later(msg, describe(error), attempts)


async def retry_later(msg: RabbitMessage, error: str, attempts: int) -> None:
    logger.warning(
        'Falha ao gravar o log; nova tentativa pela fila de espera',
        extra={
            'obs_fields': {
                'event.domain': 'audit.ingest',
                'message_id': msg.message_id,
                'destination': retry_queue.name,
                'attempts': attempts,
                'error': error,
            }
        },
    )
    await forward(msg, retry_queue.name, error, attempts)


async def park(msg: RabbitMessage, error: str, attempts: int) -> None:
    logger.error(
        'Log enviado para a fila de retenção. Corrija a causa e reprocesse a fila.',
        extra={
            'obs_fields': {
                'event.domain': 'audit.ingest',
                'message_id': msg.message_id,
                'destination': parking_queue.name,
                'attempts': attempts,
                'error': error,
            }
        },
    )
    await forward(msg, parking_queue.name, error, attempts)


async def forward(msg: RabbitMessage, queue: str, error: str, attempts: int) -> None:
    """Move a mensagem; a original só é confirmada se o broker receber a cópia."""
    # Mantém o traceparent para a próxima tentativa continuar o mesmo trace
    headers = {
        key: value for key, value in (msg.headers or {}).items() if key in TRACE_HEADERS
    }
    headers.update({ATTEMPTS_HEADER: attempts, ERROR_HEADER: error})
    try:
        confirmation = await broker.publish(
            msg.body,
            queue=queue,
            persist=True,
            message_id=msg.message_id,
            content_type=msg.content_type or 'application/json',
            headers=headers,
        )
        # Uma mensagem sem fila de destino é devolvida sem gerar exceção
        if not isinstance(confirmation, Basic.Ack):
            raise RuntimeError(f'O broker não aceitou a mensagem em {queue}')
    except Exception as e:
        logger.error(
            'Falha ao encaminhar o log; a mensagem volta para a fila',
            extra={
                'obs_fields': {
                    'event.domain': 'audit.ingest',
                    'message_id': msg.message_id,
                    'destination': queue,
                    'error': describe(e),
                }
            },
        )
        await asyncio.sleep(REQUEUE_DELAY_SECONDS)
        await msg.nack(requeue=True)
    else:
        await msg.ack()
