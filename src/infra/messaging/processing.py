"""Gravação dos logs recebidos e tratamento das falhas.

Nenhuma mensagem é descartada: o produtor apaga o log depois que o RabbitMQ o
recebe, então a mensagem só pode sair do broker depois de gravada no banco.

- evento repetido: já está salvo, a mensagem é confirmada;
- mensagem inválida ou dado recusado pelo banco: fila de retenção;
- banco indisponível: fila de espera, sem limite de tentativas;
- erro inesperado: fila de espera e, esgotadas as tentativas, fila de retenção.
"""

import asyncio

from faststream.rabbit import RabbitMessage
from pamqp.commands import Basic
from pydantic import ValidationError
from sqlalchemy.exc import DataError, IntegrityError, InterfaceError, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.config import settings
from src.core.logger import setup_trigger_logger
from src.infra.messaging.broker import broker
from src.infra.messaging.events.payload import AuditLogPayload
from src.infra.messaging.queues import parking_queue, retry_queue
from src.models.log import AuditLog

logger = setup_trigger_logger()

# Índice único de audit_log.event_id
EVENT_ID_UNIQUE_INDEX = 'ix_audit_log_event_id'
# Quantidade de erros inesperados já ocorridos com a mensagem
ATTEMPTS_HEADER = 'x-attempts'
ERROR_HEADER = 'x-error'
# Espera antes de devolver à fila uma mensagem que não pôde ser encaminhada
REQUEUE_DELAY_SECONDS = 5


def is_duplicate_event(error: IntegrityError) -> bool:
    diag = getattr(error.orig, 'diag', None)
    return getattr(diag, 'constraint_name', None) == EVENT_ID_UNIQUE_INDEX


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


async def process_audit_message(msg: RabbitMessage, session: AsyncSession) -> None:
    attempts = int(msg.headers.get(ATTEMPTS_HEADER, 0))

    try:
        data = AuditLogPayload.model_validate_json(msg.body)
    except ValidationError as e:
        await park(msg, describe(e), attempts)
        return

    try:
        await save(session, data)
    except IntegrityError as e:
        await session.rollback()
        if is_duplicate_event(e):
            # O produtor pode reenviar um evento: o log já está salvo
            logger.info(f'Evento {data.log_id} já registrado; mensagem confirmada')
            await msg.ack()
        else:
            await park(msg, describe(e), attempts)
    except DataError as e:
        await session.rollback()
        await park(msg, describe(e), attempts)
    except (OperationalError, InterfaceError, OSError) as e:
        await session.rollback()
        await retry_later(msg, describe(e), attempts)
    except Exception as e:
        await session.rollback()
        attempts += 1
        if attempts >= settings.MESSAGING_MAX_ATTEMPTS:
            await park(msg, describe(e), attempts)
        else:
            await retry_later(msg, describe(e), attempts)
    else:
        logger.info(f'Log do serviço {data.microservice} salvo no banco com sucesso')
        await msg.ack()


async def save(session: AsyncSession, data: AuditLogPayload) -> None:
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


async def retry_later(msg: RabbitMessage, error: str, attempts: int) -> None:
    logger.warning(f'Falha ao gravar o log {msg.message_id}: {error}; nova tentativa')
    await forward(msg, retry_queue.name, error, attempts)


async def park(msg: RabbitMessage, error: str, attempts: int) -> None:
    logger.error(
        f'Log {msg.message_id} enviado para {parking_queue.name}: {error}. '
        'Corrija a causa e reprocesse a fila.'
    )
    await forward(msg, parking_queue.name, error, attempts)


async def forward(msg: RabbitMessage, queue: str, error: str, attempts: int) -> None:
    """Move a mensagem; a original só é confirmada se o broker receber a cópia."""
    try:
        confirmation = await broker.publish(
            msg.body,
            queue=queue,
            persist=True,
            message_id=msg.message_id,
            content_type=msg.content_type or 'application/json',
            headers={ATTEMPTS_HEADER: attempts, ERROR_HEADER: error},
        )
        # Uma mensagem sem fila de destino é devolvida sem gerar exceção
        if not isinstance(confirmation, Basic.Ack):
            raise RuntimeError(f'O broker não aceitou a mensagem em {queue}')
    except Exception as e:
        logger.error(
            f'Falha ao encaminhar o log {msg.message_id}: {describe(e)}; '
            'a mensagem volta para a fila'
        )
        await asyncio.sleep(REQUEUE_DELAY_SECONDS)
        await msg.nack(requeue=True)
    else:
        await msg.ack()
