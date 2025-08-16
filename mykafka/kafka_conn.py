import json
from typing import Optional, Any, Dict, Tuple, List

from dotenv import load_dotenv
from kafka import KafkaProducer
import os

load_dotenv("config.env")

class KafkaConnection:
    _producer: Optional[KafkaProducer] = None
    _servers: Optional[str] = None
    _bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS")

    @classmethod
    async def get_producer(cls) -> KafkaProducer:
        """
        one shared instance.
        Kept async
        """
        if cls._producer is None or cls._servers != cls._bootstrap_servers:
            # close old one if switching clusters
            if cls._producer:
                try:
                    cls._producer.flush()
                    cls._producer.close()
                except Exception:
                    pass

            cls._servers = cls._bootstrap_servers
            cls._producer = KafkaProducer(
                bootstrap_servers=cls._bootstrap_servers,
                acks="all",
                linger_ms=5,
                retries=5,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: (
                    None if k is None else (
                        k if isinstance(k, (bytes, bytearray)) else str(k).encode("utf-8")
                    )
                ),
            )
            print("[Kafka] Producer created")
        return cls._producer

    @classmethod
    async def close(cls) -> None:
        if cls._producer:
            try:
                cls._producer.flush()
                cls._producer.close()
            finally:
                cls._producer = None
                cls._servers = None
            print("[Kafka] Producer closed")
