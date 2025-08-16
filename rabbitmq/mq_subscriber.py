from rabbitmq.mq_conn import RabbitMQConnection
from postgres.db_updater import write_to_postgres


async def consume_messages(rabbitmq_url, queue_name):
    channel = await RabbitMQConnection.get_channel(rabbitmq_url)
    queue = await channel.declare_queue(queue_name, durable=True)

    async with queue.iterator() as queue_iter:
        async for message in queue_iter:
            async with message.process():
                decoded_message = message.body.decode()
                print(f"[Consumer] Received: {decoded_message}")
                yield decoded_message
                #return message
                # await write_to_postgres(decoded_message)
