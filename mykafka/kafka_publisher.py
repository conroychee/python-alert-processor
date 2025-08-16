from typing import Any, Dict, Optional, Tuple, List
from dotenv import load_dotenv
from .kafka_conn import KafkaConnection
import os

load_dotenv("config.env")

async def publish_message(
    value: Dict[str, Any],
    key: Optional[Any] = None,
    headers: Optional[Dict[str, Any]] = None,
    partition: Optional[int] = None,
    wait_for_ack: bool = True,
    timeout_sec: float = 10.0,
):
    """
    Publish using the shared KafkaConnection (same manner as  RabbitMQ flow).
    """
    _topic = os.getenv("KAFKA_TOPIC")
    producer = await KafkaConnection.get_producer()

    # dict -> [('k', b'v'), ...]
    hdrs: Optional[List[Tuple[str, bytes]]] = None
    if headers:
        hdrs = [(str(k), v if isinstance(v, (bytes, bytearray)) else str(v).encode("utf-8"))
                for k, v in headers.items()]

    fut = producer.send(_topic, key=key, value=value, headers=hdrs, partition=partition)

    if wait_for_ack:
        # block until ack (raises on error)
        md = fut.get(timeout=timeout_sec)
        # optional: return metadata (topic, partition, offset)
        return (md.topic, md.partition, md.offset)
