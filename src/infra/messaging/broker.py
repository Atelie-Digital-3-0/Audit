from contextlib import asynccontextmanager

from fastapi import FastAPI
from faststream.rabbit import RabbitBroker

from src.core.config import settings
from src.core.database import engine
from src.infra.messaging.exchanges import declare_exchange
from src.infra.messaging.queues import dlq_queue, log_receiver_queue
from src.infra.observability.server import management_server

broker = RabbitBroker(settings.MESSAGING_URL)
from .handlers.audit import saved_log_audit

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Health e /metrics sobem antes do broker para a readiness já refletir o banco.
    async with management_server(engine):
        print('Conectando ao RabbitMQ...')
        await broker.connect()
        await broker.start()
        await declare_exchange(broker=broker)
        await broker.declare_queue(log_receiver_queue)
        await broker.declare_queue(dlq_queue)

        try:
            yield
        finally:
            print('Desconectando do RabbitMQ...')
            await broker.stop()
