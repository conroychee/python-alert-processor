import aio_pika
import asyncio

class RabbitMQConnection:
    _connection = None
    _channel = None

    @classmethod
    async def get_channel(cls, rabbitmq_url: str):
        if cls._channel is None:
            cls._connection = await aio_pika.connect_robust(rabbitmq_url)
            cls._channel = await cls._connection.channel()
            await cls._channel.set_qos(prefetch_count=1)
            print("[RabbitMQ] Connected and channel ready")
        return cls._channel