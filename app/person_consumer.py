from __future__ import annotations

import json
import logging
from threading import Event
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

from confluent_kafka import Consumer, KafkaError, TopicPartition

from app import metrics
from app.settings import settings
from app.storage import storage

logger = logging.getLogger(settings.service_name)

TOPIC = "people.performer.v1"
RETRY_DELAY_SECONDS = 0.5
SUPPORTED_EVENT_TYPES = {"people.performer_profile.changed", "people.merged"}


def _log_gap(event: dict[str, Any]) -> None:
    payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
    logger.error(
        "Performer event version gap",
        extra={
            "event_id": event.get("event_id"),
            "assignment_id": payload.get("assignment_id"),
            "shift_id": payload.get("shift_id"),
            "aggregate_id": event.get("aggregate_id"),
            "aggregate_version": event.get("aggregate_version"),
            "result": "gap",
            "error_code": "person_event_version_gap",
        },
    )


def _failure_event_id(event: Any) -> str:
    if isinstance(event, dict):
        try:
            return str(UUID(str(event.get("event_id"))))
        except (ValueError, TypeError, AttributeError):
            pass
    basis = json.dumps(event, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)
    return str(uuid5(NAMESPACE_URL, f"oms5-person-failed:{basis}"))


def apply_person_message(event: dict[str, Any]) -> str:
    """Apply one people.performer.v1 envelope. Returns applied/duplicate/stale/gap/invalid."""
    if not isinstance(event, dict) or not event.get("event_id") or event.get("aggregate_id") is None:
        logger.warning("Rejected malformed person event", extra={"event_id": event.get("event_id") if isinstance(event, dict) else None})
        return "invalid"
    try:
        UUID(str(event.get("event_id")))
    except (ValueError, TypeError, AttributeError):
        logger.warning("Rejected person event with invalid event_id", extra={"event_id": event.get("event_id")})
        return "invalid"
    try:
        int(event.get("aggregate_id"))
    except (TypeError, ValueError):
        logger.warning("Rejected person event with invalid aggregate_id", extra={"event_id": event.get("event_id")})
        return "invalid"
    if event.get("event_type") not in SUPPORTED_EVENT_TYPES:
        logger.warning(
            "Rejected person event with unsupported event_type",
            extra={"event_id": event.get("event_id"), "error_code": "unsupported_event_type"},
        )
        return "unsupported"
    return storage.apply_person_event(event)


def _record_failed(event: dict[str, Any], *, partition: int, offset: int, error_code: str, attempts: int) -> bool:
    event_id = _failure_event_id(event)
    payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
    try:
        inserted = storage.record_person_event_failed(
            event_id=event_id,
            topic=TOPIC,
            partition=partition,
            offset=offset,
            payload=event,
            error_code=error_code,
            attempts=attempts,
        )
    except Exception:
        logger.exception(
            "Failed to persist person consumer failure",
            extra={
                "event_id": event_id,
                "assignment_id": payload.get("assignment_id"),
                "shift_id": payload.get("shift_id"),
                "result": "failed",
                "error_code": "person_consumer_failed_write_error",
                "alert": "person_consumer_failed",
            },
        )
        return False
    if not inserted:
        logger.info(
            "Person consumer failure already recorded",
            extra={
                "event_id": event_id,
                "assignment_id": payload.get("assignment_id"),
                "shift_id": payload.get("shift_id"),
                "result": "duplicate",
                "error_code": error_code,
            },
        )
        return True
    metrics.record_person_consumer_failed()
    logger.error(
        "Person consumer event fixed as failed",
        extra={
            "event_id": event_id,
            "assignment_id": payload.get("assignment_id"),
            "shift_id": payload.get("shift_id"),
            "result": "failed",
            "attempts": attempts,
            "error_code": error_code,
            "alert": "person_consumer_failed",
        },
    )
    return True


def run_person_consumer(stop_event: Event | None = None) -> None:
    stop = stop_event or Event()
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": "oms5.people.performer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC])
    max_attempts = max(int(settings.person_consumer_max_attempts or 5), 1)
    logger.info("Started OMS5 Kafka consumer for %s", TOPIC)
    try:
        while not stop.is_set():
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() != KafkaError._PARTITION_EOF:
                    logger.error("Kafka consumer error: %s", message.error())
                continue
            partition = int(message.partition())
            offset = int(message.offset())
            try:
                event = json.loads(message.value().decode("utf-8"))
                if not isinstance(event, dict):
                    raise ValueError("event must be an object")
            except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
                raw = message.value()
                text = raw.decode("utf-8", errors="replace") if raw is not None else ""
                synthetic = {
                    "event_id": None,
                    "raw": text[:2000],
                }
                event_id = str(uuid5(NAMESPACE_URL, f"oms5-person-invalid-raw:{text}"))
                persisted = False
                for record_attempt in range(1, max_attempts + 1):
                    try:
                        inserted = storage.record_person_event_failed(
                            event_id=event_id,
                            topic=TOPIC,
                            partition=partition,
                            offset=offset,
                            payload=synthetic,
                            error_code="invalid_json",
                            attempts=1,
                        )
                        persisted = True
                        if inserted:
                            metrics.record_person_consumer_failed()
                            logger.error(
                                "Rejected OMS5 people event: invalid JSON",
                                extra={
                                    "event_id": event_id,
                                    "assignment_id": None,
                                    "shift_id": None,
                                    "result": "failed",
                                    "error_code": "invalid_json",
                                    "alert": "person_consumer_failed",
                                },
                            )
                        else:
                            logger.info(
                                "Rejected OMS5 people event already recorded",
                                extra={"event_id": event_id, "result": "duplicate", "error_code": "invalid_json"},
                            )
                        break
                    except Exception:
                        logger.exception(
                            "Failed to persist invalid person JSON",
                            extra={
                                "event_id": event_id,
                                "result": "retry",
                                "attempt": record_attempt,
                                "error_code": "invalid_json",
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

            failure_id = _failure_event_id(event)
            try:
                already_failed = storage.is_person_event_failed(failure_id)
            except Exception:
                logger.exception(
                    "Failed to check person_event_failed dedup",
                    extra={"event_id": failure_id, "result": "retry", "error_code": "person_consumer_failed_check_error"},
                )
                consumer.seek(TopicPartition(message.topic(), partition, offset))
                stop.wait(RETRY_DELAY_SECONDS)
                continue
            if already_failed:
                logger.info(
                    "Person event already fixed as failed; skipping duplicate",
                    extra={"event_id": failure_id, "result": "duplicate"},
                )
                consumer.commit(message=message, asynchronous=False)
                continue

            result: str | None = None
            attempts = 0
            while attempts < max_attempts:
                attempts += 1
                try:
                    result = apply_person_message(event)
                except Exception as exc:
                    logger.exception(
                        "Failed to apply OMS5 people event; retrying",
                        extra={
                            "event_id": failure_id,
                            "result": "retry",
                            "attempt": attempts,
                            "error_code": type(exc).__name__,
                        },
                    )
                    if attempts >= max_attempts:
                        if _record_failed(
                            event,
                            partition=partition,
                            offset=offset,
                            error_code="person_event_db_error",
                            attempts=attempts,
                        ):
                            result = "failed"
                        else:
                            result = None
                        break
                    stop.wait(RETRY_DELAY_SECONDS)
                    continue

                if result == "gap":
                    _log_gap(event)
                    if attempts >= max_attempts:
                        if _record_failed(
                            event,
                            partition=partition,
                            offset=offset,
                            error_code="person_event_version_gap",
                            attempts=attempts,
                        ):
                            result = "failed"
                        else:
                            result = None
                        break
                    stop.wait(RETRY_DELAY_SECONDS)
                    continue

                if result in {"invalid", "unsupported"}:
                    error_code = "person_event_invalid" if result == "invalid" else "unsupported_event_type"
                    if _record_failed(
                        event,
                        partition=partition,
                        offset=offset,
                        error_code=error_code,
                        attempts=attempts,
                    ):
                        result = "failed"
                    else:
                        result = None
                    break
                break

            if result is None:
                logger.error(
                    "Person consumer message left uncommitted after failure",
                    extra={"event_id": failure_id, "result": "failed", "error_code": "offset_not_committed"},
                )
                consumer.seek(TopicPartition(message.topic(), partition, offset))
                stop.wait(RETRY_DELAY_SECONDS)
                continue
            consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()
        logger.info("Stopped OMS5 Kafka consumer for %s", TOPIC)
