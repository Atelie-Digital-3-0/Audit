"""Devolve à fila principal as mensagens da fila de retenção.

Use depois de corrigir a causa das falhas:

    python -m src.infra.messaging.replay
"""

import asyncio

import aio_pika
from pamqp.commands import Basic

from src.core.config import settings
from src.infra.messaging.constants import Queue


async def replay() -> int:
    connection = await aio_pika.connect_robust(settings.MESSAGING_URL)
    async with connection:
        channel = await connection.channel()
        parking = await channel.get_queue(Queue.LOG_REGISTER_PARKING)
        # Só o que já está na fila: o que falhar de novo não entra em ciclo
        pending = parking.declaration_result.message_count
        moved = 0

        for _ in range(pending):
            message = await parking.get(fail=False)
            if message is None:
                break
            confirmation = await channel.default_exchange.publish(
                aio_pika.Message(
                    body=message.body,
                    message_id=message.message_id,
                    content_type=message.content_type,
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key=Queue.LOG_REGISTER_QUEUE,
            )
            if not isinstance(confirmation, Basic.Ack):
                await message.nack(requeue=True)
                raise RuntimeError(
                    'O broker não aceitou a mensagem; ela continua retida'
                )
            await message.ack()
            moved += 1

    return moved


if __name__ == '__main__':
    print(f'Mensagens devolvidas à fila principal: {asyncio.run(replay())}')
