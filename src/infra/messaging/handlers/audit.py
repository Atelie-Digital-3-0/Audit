import time
from enum import StrEnum

from faststream import Depends
from faststream.rabbit import RabbitMessage
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.database import get_session
from src.core.logger import setup_trigger_logger
from src.infra.messaging.broker import broker
from src.infra.messaging.events.payload import AuditLogPayload
from src.infra.messaging.exchanges import dlx_exchange, exchange_log
from src.infra.messaging.queues import dlq_queue, log_receiver_queue
from src.infra.observability.metrics import (
    DB_WRITE_DURATION,
    INGESTED,
    REJECTED,
    microservice_label,
)
from src.models.log import AuditLog

logger = setup_trigger_logger()

# Índice único de audit_log.event_id
EVENT_ID_UNIQUE_INDEX = 'ix_audit_log_event_id'


class WriteOutcome(StrEnum):
    STORED = 'stored'
    DUPLICATE = 'duplicate'
    INTEGRITY_ERROR = 'integrity_error'
    ERROR = 'error'


def is_duplicate_event(error: IntegrityError) -> bool:
    diag = getattr(error.orig, 'diag', None)
    return getattr(diag, 'constraint_name', None) == EVENT_ID_UNIQUE_INDEX


async def persist_audit_log(
    data: AuditLogPayload, session: AsyncSession, queue: str
) -> WriteOutcome:
    """Grava o log e registra as métricas; a confirmação da mensagem fica com o
    handler, pois a fila principal e a DLQ tratam falhas de forma diferente."""
    start = time.perf_counter()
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
        logger.info(
            f'Log do serviço {new_log.service_source} salvo no banco com sucesso'
        )
        outcome = WriteOutcome.STORED

    except IntegrityError as e:
        await session.rollback()
        if is_duplicate_event(e):
            # O produtor pode reenviar um evento: o log já está salvo
            logger.info(f'Evento {data.log_id} já registrado; mensagem confirmada')
            outcome = WriteOutcome.DUPLICATE
        else:
            logger.error(f'Falha ao gravar AuditLog no banco: {str(e)}', exc_info=True)
            outcome = WriteOutcome.INTEGRITY_ERROR

    except Exception as e:
        await session.rollback()
        logger.error(f'Falha ao gravar AuditLog no banco: {str(e)}', exc_info=True)
        outcome = WriteOutcome.ERROR

    DB_WRITE_DURATION.labels(queue=queue, outcome=outcome).observe(
        time.perf_counter() - start
    )
    microservice = microservice_label(data.microservice)
    if outcome in {WriteOutcome.STORED, WriteOutcome.DUPLICATE}:
        INGESTED.labels(microservice=microservice, outcome=outcome).inc()
    else:
        REJECTED.labels(microservice=microservice, outcome=outcome).inc()
    return outcome


@broker.subscriber(queue=log_receiver_queue, exchange=exchange_log)
async def saved_log_audit(
    data: AuditLogPayload,
    msg: RabbitMessage,
    session: AsyncSession = Depends(get_session),
):
    outcome = await persist_audit_log(data, session, queue='main')
    if outcome in {WriteOutcome.STORED, WriteOutcome.DUPLICATE}:
        await msg.ack()
    else:
        # Vai para a DLQ (x-dead-letter-exchange da fila principal)
        await msg.reject()


@broker.subscriber(queue=dlq_queue, exchange=dlx_exchange)
async def reprocess_dlq_audit(
    data: AuditLogPayload,
    msg: RabbitMessage,
    session: AsyncSession = Depends(get_session),
):
    outcome = await persist_audit_log(data, session, queue='dlq')
    if outcome in {WriteOutcome.STORED, WriteOutcome.DUPLICATE}:
        await msg.ack()
    else:
        await msg.nack(requeue=True)
