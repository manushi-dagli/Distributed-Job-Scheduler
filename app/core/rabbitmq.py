import json
import aio_pika
from aio_pika import Message, DeliveryMode
from app.core.config import get_settings

settings = get_settings()

_connection: aio_pika.abc.AbstractRobustConnection | None = None
_channel: aio_pika.abc.AbstractChannel | None = None


async def get_connection() -> aio_pika.abc.AbstractRobustConnection:
    global _connection
    if _connection is None or _connection.is_closed:
        _connection = await aio_pika.connect_robust(settings.RABBITMQ_URL)
    return _connection


async def get_channel() -> aio_pika.abc.AbstractChannel:
    global _channel
    conn = await get_connection()
    if _channel is None or _channel.is_closed:
        _channel = await conn.channel()
        await _channel.set_qos(prefetch_count=1)
    return _channel


async def declare_queues(channel: aio_pika.abc.AbstractChannel) -> None:
    """Declare all required queues with dead-letter exchange."""
    dlx = await channel.declare_exchange(
        "dlx", aio_pika.ExchangeType.DIRECT, durable=True
    )
    dead_letter_queue = await channel.declare_queue(
        settings.DEAD_LETTER_QUEUE_NAME, durable=True
    )
    await dead_letter_queue.bind(dlx, routing_key=settings.DEAD_LETTER_QUEUE_NAME)

    await channel.declare_queue(
        settings.TASK_QUEUE_NAME,
        durable=True,
        arguments={
            "x-dead-letter-exchange": "dlx",
            "x-dead-letter-routing-key": settings.DEAD_LETTER_QUEUE_NAME,
        },
    )
    await channel.declare_queue(settings.RESULT_QUEUE_NAME, durable=True)


async def publish_task(task_payload: dict) -> None:
    channel = await get_channel()
    await declare_queues(channel)
    await channel.default_exchange.publish(
        Message(
            body=json.dumps(task_payload).encode(),
            delivery_mode=DeliveryMode.PERSISTENT,
            content_type="application/json",
        ),
        routing_key=settings.TASK_QUEUE_NAME,
    )


async def publish_result(result_payload: dict) -> None:
    channel = await get_channel()
    await channel.default_exchange.publish(
        Message(
            body=json.dumps(result_payload).encode(),
            delivery_mode=DeliveryMode.PERSISTENT,
            content_type="application/json",
        ),
        routing_key=settings.RESULT_QUEUE_NAME,
    )


async def close_connection() -> None:
    global _connection, _channel
    if _channel and not _channel.is_closed:
        await _channel.close()
    if _connection and not _connection.is_closed:
        await _connection.close()
    _connection = None
    _channel = None
