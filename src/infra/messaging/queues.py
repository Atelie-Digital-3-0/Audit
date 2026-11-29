from faststream.rabbit import RabbitQueue

from src.core.config import settings

from .constants import Exchange, Queue, RoutingKey

log_receiver_queue = RabbitQueue(
    name=Queue.LOG_REGISTER_QUEUE,
    routing_key=RoutingKey.LOG_REGISTER_ROUTING_KEY,
    durable=True,
    arguments={
        'x-dead-letter-exchange': Exchange.DLX_EXCHANGE.value,
        'x-dead-letter-routing-key': RoutingKey.LOG_REGISTER_DLQ_ROUTING_KEY.value,
    },
)

dlq_queue = RabbitQueue(
    name=Queue.LOG_REGISTER_DLQ,
    routing_key=RoutingKey.LOG_REGISTER_DLQ_ROUTING_KEY,
    durable=True,
)

# Espera entre tentativas: ao expirar, a mensagem volta para a fila principal.
# Sem consumidor. Mudar o tempo exige apagar a fila no broker.
retry_queue = RabbitQueue(
    name=Queue.LOG_REGISTER_RETRY,
    durable=True,
    arguments={
        'x-message-ttl': settings.MESSAGING_RETRY_DELAY_MS,
        'x-dead-letter-exchange': '',
        'x-dead-letter-routing-key': Queue.LOG_REGISTER_QUEUE.value,
    },
)

# Retenção do que não pode ser gravado sem correção. Sem consumidor: ver replay.py
parking_queue = RabbitQueue(name=Queue.LOG_REGISTER_PARKING, durable=True)
