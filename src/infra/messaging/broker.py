from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI
from faststream import BaseMiddleware
from faststream.rabbit import RabbitBroker
from pydantic import ValidationError

from src.core.config import settings
from src.core.database import engine
from src.core.logger import setup_trigger_logger
from src.infra.messaging.constants import Queue
from src.infra.messaging.exchanges import declare_exchange
from src.infra.messaging.queues import dlq_queue, log_receiver_queue
from src.infra.observability.metrics import MESSAGES_PROCESSED, REJECTED
from src.infra.observability.server import management_server

logger = setup_trigger_logger('messaging.broker')


class ValidationObservabilityMiddleware(BaseMiddleware):
    """Contabiliza falhas de decodificação/validação Pydantic antes do handler."""

    async def consume_scope(self, call_next: Any, msg: Any) -> Any:
        try:
            return await call_next(msg)
        except ValidationError as exc:
            raw_msg = getattr(msg, 'raw_message', None)
            routing_key = getattr(raw_msg, 'routing_key', '') or ''
            queue = 'dlq' if 'dlq' in routing_key else 'main'
            MESSAGES_PROCESSED.labels(
                queue=queue,
                microservice='unknown',
                action='OTHER',
                outcome='validation_error',
            ).inc()
            if queue == 'main':
                REJECTED.labels(
                    microservice='unknown', outcome='validation_error'
                ).inc()
            logger.error(
                'Payload de auditoria inválido rejeitado na validação Pydantic',
                extra={
                    'obs_fields': {
                        'event.domain': 'audit.ingest',
                        'queue': queue,
                        'outcome': 'validation_error',
                        'error_count': exc.error_count(),
                    }
                },
            )
            raise


broker = RabbitBroker(
    settings.MESSAGING_URL,
    middlewares=(ValidationObservabilityMiddleware,),
)
from .handlers.audit import saved_log_audit  # noqa: E402, F401


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Health e /metrics sobem antes do broker para a readiness já refletir o banco.
    async with management_server(engine):
        logger.info('Conectando ao RabbitMQ...')
        await broker.connect()
        await broker.start()
        await declare_exchange(broker=broker)
        await broker.declare_queue(log_receiver_queue)
        await broker.declare_queue(dlq_queue)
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
