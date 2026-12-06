from faststream import AckPolicy, Depends
from faststream.rabbit import RabbitMessage
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.database import get_session
from src.infra.messaging.broker import broker
from src.infra.messaging.exchanges import dlx_exchange, exchange_log
from src.infra.messaging.processing import (  # noqa: F401
    WriteOutcome,
    persist_audit_log,
    process_audit_message,
)
from src.infra.messaging.queues import dlq_queue, log_receiver_queue


async def keep_raw_body(msg: RabbitMessage) -> bytes:
    # A validação fica no processamento: um corpo inválido não pode descartar a mensagem
    return msg.body


# Numa falha não tratada, a mensagem volta para a fila em vez de ser descartada
@broker.subscriber(
    queue=log_receiver_queue,
    exchange=exchange_log,
    decoder=keep_raw_body,
    ack_policy=AckPolicy.NACK_ON_ERROR,
)
async def saved_log_audit(
    msg: RabbitMessage,
    session: AsyncSession = Depends(get_session),
):
    await process_audit_message(msg, session, queue='main')


# Recebe o que o próprio broker enviar à fila de erro
@broker.subscriber(
    queue=dlq_queue,
    exchange=dlx_exchange,
    decoder=keep_raw_body,
    ack_policy=AckPolicy.NACK_ON_ERROR,
)
async def reprocess_dlq_audit(
    msg: RabbitMessage,
    session: AsyncSession = Depends(get_session),
):
    await process_audit_message(msg, session, queue='dlq')
