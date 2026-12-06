from contextlib import asynccontextmanager

from fastapi import FastAPI
from faststream.rabbit import RabbitBroker

from src.core.config import settings
from src.core.database import engine
from src.core.logger import setup_trigger_logger
from src.infra.messaging.constants import Queue
from src.infra.messaging.exchanges import declare_exchange
from src.infra.messaging.queues import (
    dlq_queue,
    log_receiver_queue,
    parking_queue,
    retry_queue,
)
from src.infra.observability.server import management_server

logger = setup_trigger_logger('messaging.broker')

# A validação do payload acontece em processing.py (decoder mantém o corpo bruto),
# que também contabiliza as falhas de validação nas métricas.
broker = RabbitBroker(settings.MESSAGING_URL)
from .handlers.audit import saved_log_audit  # noqa: E402, F401


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Health e /metrics sobem antes do broker para a readiness já refletir o banco.
    async with management_server(engine):
        logger.info('Conectando ao RabbitMQ...')
        await broker.connect()
        # As filas precisam existir antes de o consumo começar
        await declare_exchange(broker=broker)
        await broker.declare_queue(log_receiver_queue)
        await broker.declare_queue(dlq_queue)
        await broker.declare_queue(retry_queue)
        await broker.declare_queue(parking_queue)
        await broker.start()
        logger.info(
            'Consumidores RabbitMQ iniciados',
            extra={
                'obs_fields': {
                    'queues': [Queue.LOG_REGISTER_QUEUE, Queue.LOG_REGISTER_DLQ]
                }
            },
        )

        try:
            yield
        finally:
            logger.info('Desconectando do RabbitMQ...')
            await broker.stop()
