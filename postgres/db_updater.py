from postgres.pg_conn import PostgresConnection
from datetime import datetime, timezone
import json

async def write_to_postgres(motor_notification: dict) -> None:

    motor_id = motor_notification.get("motorId")
    timestamp = datetime.fromtimestamp(motor_notification.get("timestamp"), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    sensor_type = motor_notification.get("sensorType")
    alert_type = motor_notification.get("alertType")
    value = motor_notification.get("value")

    pool = PostgresConnection.get_pool()
    if pool is None:
        raise RuntimeError("Postgres pool is not initialized")
    async with pool.acquire() as conn:
        await conn.execute(
            f"INSERT INTO motor_alerts (motor_id, sensor_type, alert_type, timestamp, value) VALUES ('{motor_id}','{sensor_type}','{alert_type}','{timestamp}',{value}) "
        )

    print(f"INSERT INTO motor_alerts (motor_id, sensor_type, timestamp, value) VALUES ('{motor_id}','{sensor_type}','{timestamp}',{value}) ")
    print(f"[DB] Message stored: {motor_notification}")
