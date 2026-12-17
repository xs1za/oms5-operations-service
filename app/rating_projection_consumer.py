from __future__ import annotations

import json
import logging
from threading import Event
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

from confluent_kafka import Consumer, KafkaError, TopicPartition
from confluent_kafka.admin import AdminClient

from app import metrics
from app.settings import settings
from app.storage import storage

logger = logging.getLogger(settings.service_name)

TOPIC = "people.performer.rating.v1"
EVENT_TYPE = "people.performer.rating_applied.v1"
RETRY_DELAY_SECONDS = 0.5


def _failure_event_id(value: Any) -> str:
    if isinstance(value, dict):
        raw_id = value.get("event_id")
        try:
            return str(UUID(str(raw_id)))
        except (ValueError, TypeError, AttributeError):
            pass
        payload = value.get("payload")
        if isinstance(payload, dict):
            try:
                return str(UUID(str(payload.get("event_id"))))
            except (ValueError, TypeError, AttributeError):
                pass
    basis = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)
    return str(uuid5(NAMESPACE_URL, f"oms5-rating-failed:{basis}"))


def apply_rating_message(
    event: dict[str, Any],
    *,
    partition: int = 0,
    offset: int = 0,
    attempts: int = 1,
) -> str:
    return storage.apply_rating_applied_event(
        event,
        topic=TOPIC,
        partition=partition,
        offset=offset,
        attempts=attempts,
    )


def _record_invalid_message(
    raw_value: bytes | None,
    *,
    partition: int,
    offset: int,
    error_code: str,
    attempts: int = 1,
) -> bool:
    text = ""
    if raw_value is not None:
        try:
            text = raw_value.decode("utf-8")
        except UnicodeDecodeError:
            text = raw_value.hex()
    event_id = str(uuid5(NAMESPACE_URL, f"oms5-rating-invalid-raw:{text}"))
    inserted = storage.record_person_event_failed(
        event_id=event_id,
        topic=TOPIC,
        partition=partition,
        offset=offset,
        payload={"raw": text[:2000]},
        error_code=error_code,
        attempts=attempts,
    )
    if not inserted:
        logger.info(
            "Rating projection invalid message already recorded",
            extra={
                "event_id": event_id,
                "result": "duplicate",
                "error_code": error_code,
            },
        )
        return True
    metrics.record_rating_projection("failed")
    logger.error(
        "Rejected rating projection message",
        extra={
            "event_id": event_id,
            "assignment_id": None,
            "shift_id": None,
            "result": "failed",
            "error_code": error_code,
            "alert": "rating_projection_failed",
        },
    )
    return True


def _record_db_failure(
    event: dict[str, Any],
    *,
    partition: int,
    offset: int,
    attempts: int,
    error: Exception,
) -> bool:
    event_id = _failure_event_id(event)
    try:
        inserted = storage.record_person_event_failed(
            event_id=event_id,
            topic=TOPIC,
            partition=partition,
            offset=offset,
            payload=event,
            error_code="rating_projection_db_error",
            attempts=attempts,
        )
    except Exception:
        logger.exception(
            "Failed to persist rating projection failure",
            extra={
                "event_id": event_id,
                "result": "failed",
                "error_code": "rating_projection_failed_write_error",
                "alert": "rating_projection_failed",
            },
        )
        return False
    if not inserted:
        logger.info(
            "Rating projection failure already recorded",
            extra={
                "event_id": event_id,
                "result": "duplicate",
                "error_code": "rating_projection_db_error",
            },
        )
        return True
    metrics.record_rating_projection("failed")
    logger.error(
        "Rating projection event failed after retries",
        extra={
            "event_id": event_id,
            "assignment_id": (event.get("payload") or {}).get("assignment_id") if isinstance(event, dict) else None,
            "shift_id": (event.get("payload") or {}).get("shift_id") if isinstance(event, dict) else None,
            "result": "failed",
            "attempts": attempts,
            "error": str(error)[:300],
            "error_code": "rating_projection_db_error",
            "alert": "rating_projection_failed",
        },
    )
    return True


def _initial_offset_reset() -> str:
    """Pick start offset policy for a brand-new consumer group.

    If the topic already exists, start at the end so a fresh group does not replay
    historical rating events without booking_events.rating_pending. If the topic is
    not created yet (fresh environment), start at the beginning so the first
    published events are not skipped.
    """
    try:
        admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
        metadata = admin.list_topics(timeout=5.0)
        return "latest" if TOPIC in metadata.topics else "earliest"
    except Exception:
        logger.warning(
            "Failed to probe rating projection topic metadata; using earliest offset reset",
            extra={"topic": TOPIC, "result": "metadata_probe_failed"},
        )
        return "earliest"


def run_rating_projection_consumer(stop_event: Event | None = None) -> None:
    stop = stop_event or Event()
    offset_reset = _initial_offset_reset()
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": settings.rating_projection_group_id,
            "auto.offset.reset": offset_reset,
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC])
    max_attempts = max(int(settings.person_consumer_max_attempts or 5), 1)
    logger.info(
        "Started rating projection Kafka consumer",
        extra={
            "topic": TOPIC,
            "group_id": settings.rating_projection_group_id,
            "offset_reset": offset_reset,
            "result": "started",
        },
    )
    try:
        while not stop.is_set():
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() != KafkaError._PARTITION_EOF:
                    logger.error("Rating projection consumer error: %s", message.error())
                continue
            partition = int(message.partition())
            offset = int(message.offset())
            try:
                event = json.loads(message.value().decode("utf-8"))
                if not isinstance(event, dict):
                    raise ValueError("event must be an object")
            except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
                persisted = False
                for record_attempt in range(1, max_attempts + 1):
                    try:
                        _record_invalid_message(
                            message.value(), partition=partition, offset=offset, error_code="invalid_json"
                        )
                        persisted = True
                        break
                    except Exception:
                        logger.exception(
                            "Failed to persist invalid rating projection message",
                            extra={
                                "result": "retry",
                                "attempt": record_attempt,
                                "error_code": "rating_projection_failed_write_error",
                            },
                        )
                        if record_attempt < max_attempts:
                            stop.wait(RETRY_DELAY_SECONDS)
                if not persisted:
                    consumer.seek(TopicPartition(message.topic(), partition, offset))
                    stop.wait(RETRY_DELAY_SECONDS)
                    continue
                consumer.commit(message=message, asynchronous=False)
                continue

            result: str | None = None
            attempts = 0
            while attempts < max_attempts:
                attempts += 1
                try:
                    result = apply_rating_message(
                        event, partition=partition, offset=offset, attempts=attempts
                    )
                    break
                except Exception as exc:
                    logger.exception(
                        "Rating projection event apply failed; retrying",
                        extra={
                            "event_id": _failure_event_id(event),
                            "result": "retry",
                            "attempt": attempts,
                            "error_code": type(exc).__name__,
                        },
                    )
                    if attempts >= max_attempts:
                        if _record_db_failure(
                            event,
                            partition=partition,
                            offset=offset,
                            attempts=attempts,
                            error=exc,
                        ):
                            result = "failed"
                        else:
                            result = None
                        break
                    stop.wait(RETRY_DELAY_SECONDS)
            if result is None:
                # Could not fix the failure safely; rewind and retry later instead of losing the event.
                logger.error(
                    "Rating projection message left uncommitted after failure",
                    extra={"event_id": _failure_event_id(event), "result": "failed", "error_code": "offset_not_committed"},
                )
                consumer.seek(TopicPartition(message.topic(), partition, offset))
                stop.wait(RETRY_DELAY_SECONDS)
                continue
            consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()
        logger.info("Stopped rating projection Kafka consumer", extra={"result": "stopped"})
