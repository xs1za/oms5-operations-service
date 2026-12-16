import json
import logging
from typing import Any

from confluent_kafka import Producer

from app.settings import settings

logger = logging.getLogger(__name__)


def publish_event(topic: str, payload: dict[str, Any], key: str | None = None) -> None:
    try:
        producer = Producer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "enable.idempotence": True,
                "acks": "all",
                "message.timeout.ms": 10000,
            }
        )
        producer.produce(topic, key=key.encode("utf-8") if key is not None else None, value=json.dumps(payload, default=str).encode("utf-8"))
        producer.flush(10)
        logger.info("Published Kafka event to %s", topic, extra={"kafka_key": key})
    except Exception:
        logger.exception("Failed to publish Kafka event to %s", topic)
