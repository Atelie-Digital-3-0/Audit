from contextlib import asynccontextmanager

from fastapi import FastAPI
from faststream.rabbit import RabbitBroker

from src.core.config import settings
from src.infra.messaging.exchanges import declare_exchange
from src.infra.messaging.queues import (
    dlq_queue,
    log_receiver_queue,
    parking_queue,
    retry_queue,
)

broker = RabbitBroker(settings.MESSAGING_URL)
from .handlers.audit import saved_log_audit

@asynccontextmanager
async def lifespan(app: FastAPI):

    print('Conectando ao RabbitMQ...')
    await broker.connect()
    # As filas precisam existir antes de o consumo começar
    await declare_exchange(broker=broker)
    await broker.declare_queue(log_receiver_queue)
    await broker.declare_queue(dlq_queue)
    await broker.declare_queue(retry_queue)
    await broker.declare_queue(parking_queue)
    await broker.start()

    try:
        yield
    finally:
        print('Desconectando do RabbitMQ...')
        await broker.stop()
