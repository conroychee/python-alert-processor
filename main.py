import asyncio, os, json
from postgres.pg_conn import PostgresConnection
from rabbitmq.mq_subscriber import consume_messages
from mykafka.kafka_publisher import publish_message
from postgres.db_updater import write_to_postgres
from postgres.pg_conn import PostgresConnection
RABBITMQ_URL = "amqp://guest:guest@localhost/"
QUEUE_NAME = "motor.alerts"

async def main():
    await PostgresConnection.init_pool()

    async for msg in consume_messages(RABBITMQ_URL, QUEUE_NAME):
        print("The message received: ", msg)
        # parse if JSON; else wrap as raw
        try:
            motor_notification = json.loads(msg)
        except json.JSONDecodeError:
            motor_notification = {"raw": msg}

        key = motor_notification.get("sensorType") + "_" + motor_notification.get("motorId")
        print("The key is" + key)
        await publish_message(
            value=motor_notification,
            key=key,
            wait_for_ack=True,
        )
        await write_to_postgres(motor_notification)

        #print("[Kafka] forwarded:", motor_notification)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass