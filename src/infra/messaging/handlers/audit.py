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
from src.models.log import AuditLog

logger = setup_trigger_logger()

# Índice único de audit_log.event_id
EVENT_ID_UNIQUE_INDEX = 'ix_audit_log_event_id'


def is_duplicate_event(error: IntegrityError) -> bool:
    diag = getattr(error.orig, 'diag', None)
    return getattr(diag, 'constraint_name', None) == EVENT_ID_UNIQUE_INDEX


@broker.subscriber(queue=log_receiver_queue, exchange=exchange_log)
async def saved_log_audit(
    data: AuditLogPayload,
    msg: RabbitMessage,
    session: AsyncSession = Depends(get_session),
):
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
        await msg.ack()

    except IntegrityError as e:
        await session.rollback()
        if is_duplicate_event(e):
            # O produtor pode reenviar um evento: o log já está salvo
            logger.info(f'Evento {data.log_id} já registrado; mensagem confirmada')
            await msg.ack()
        else:
            logger.error(f'Falha ao gravar AuditLog no banco: {str(e)}', exc_info=True)
            await msg.reject()

    except Exception as e:
        await session.rollback()
        logger.error(f'Falha ao gravar AuditLog no banco: {str(e)}', exc_info=True)
        await msg.reject()


@broker.subscriber(queue=dlq_queue, exchange=dlx_exchange)
async def reprocess_dlq_audit(
    data: AuditLogPayload,
    msg: RabbitMessage,
    session: AsyncSession = Depends(get_session),
):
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
        await msg.ack()

    except IntegrityError as e:
        await session.rollback()
        if is_duplicate_event(e):
            # O produtor pode reenviar um evento: o log já está salvo
            logger.info(f'Evento {data.log_id} já registrado; mensagem confirmada')
            await msg.ack()
        else:
            logger.error(f'Falha ao gravar AuditLog no banco: {str(e)}', exc_info=True)
            await msg.nack(requeue=True)

    except Exception as e:
        await session.rollback()
        logger.error(f'Falha ao gravar AuditLog no banco: {str(e)}', exc_info=True)
        await msg.nack(requeue=True)
