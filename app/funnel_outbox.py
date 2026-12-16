from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from threading import Event
from typing import Any, Callable

from confluent_kafka import Producer
import psycopg

from app import metrics
from app.outbox import (
    TOPIC_PERFORMER,
    allocate_versions,
    insert_event,
    utc_iso as outbox_utc_iso,
)
from app.settings import settings
from app.storage import storage

logger = logging.getLogger(settings.service_name)

OUTBOX_TOPIC = TOPIC_PERFORMER
FACT_ASSIGNED = "operations.shift.assigned"
FACT_COMPLETED = "operations.shift.completed"
SCHEMA_VERSION = 1
MAX_LAST_ERROR_LENGTH = 500
PUBLISH_FLUSH_TIMEOUT_SECONDS = 10.0
OUTBOX_LEADER_LOCK_KEY = 1330528565


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def utc_iso(value: datetime) -> str:
    return outbox_utc_iso(value)


def funnel_outbox_enabled() -> bool:
    return str(settings.enable_funnel_outbox).strip().lower() not in {"0", "false", "no"}


def _effective_batch_size() -> int:
    if os.environ.get("OUTBOX_BATCH_SIZE"):
        return int(settings.outbox_batch_size)
    if os.environ.get("FUNNEL_OUTBOX_BATCH_SIZE"):
        return int(settings.funnel_outbox_batch_size or settings.outbox_batch_size)
    return int(settings.outbox_batch_size)


def _effective_poll_interval() -> float:
    if os.environ.get("OUTBOX_POLL_INTERVAL"):
        return float(settings.outbox_poll_interval)
    if os.environ.get("FUNNEL_OUTBOX_POLL_INTERVAL"):
        return float(settings.funnel_outbox_poll_interval)
    return float(settings.outbox_poll_interval)


def _producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "enable.idempotence": True,
            "acks": "all",
            "message.timeout.ms": 10000,
        }
    )


def enqueue_fact(
    connection,
    *,
    event_type: str,
    person_id: int,
    assignment_id: str | None,
    payload: dict[str, Any],
    occurred_at: datetime | None = None,
    event_id: str | None = None,
    **_: Any,
) -> dict[str, Any] | None:
    """Insert a funnel fact into operations_outbox using the caller's transaction."""
    if person_id is None:
        logger.warning(
            "Funnel fact skipped: person_id is missing",
            extra={"event_type": event_type, "assignment_id": assignment_id, "error_code": "funnel_fact_missing_person"},
        )
        return None
    if assignment_id is not None:
        duplicate = connection.execute(
            """
            SELECT 1 FROM operations_outbox
            WHERE topic = %s AND event_type = %s AND assignment_id = %s
            LIMIT 1
            """,
            (TOPIC_PERFORMER, event_type, assignment_id),
        ).fetchone()
        if duplicate is not None:
            logger.info(
                "Funnel fact already enqueued",
                extra={
                    "event_type": event_type,
                    "assignment_id": assignment_id,
                    "person_id": int(person_id),
                    "error_code": "funnel_fact_duplicate",
                },
            )
            return None

    occurred = occurred_at or utcnow()
    versions = allocate_versions(
        connection,
        [
            {
                "topic": TOPIC_PERFORMER,
                "aggregate_type": "performer",
                "aggregate_id": str(int(person_id)),
            }
        ],
    )
    aggregate_version = versions[(TOPIC_PERFORMER, "performer", str(int(person_id)))]
    envelope = insert_event(
        connection,
        event_type=event_type,
        topic=TOPIC_PERFORMER,
        aggregate_type="performer",
        aggregate_id=str(int(person_id)),
        aggregate_version=aggregate_version,
        payload=payload,
        person_id=int(person_id),
        assignment_id=assignment_id,
        occurred_at=occurred,
        event_id=event_id,
    )
    logger.info(
        "Funnel fact enqueued",
        extra={
            "event_id": envelope["event_id"],
            "event_type": event_type,
            "assignment_id": assignment_id,
            "person_id": int(person_id),
            "shift_id": payload.get("shift_id"),
        },
    )
    return envelope


def _message_key(row: dict[str, Any]) -> bytes:
    if row["topic"] == TOPIC_PERFORMER and row.get("person_id") is not None:
        return str(row["person_id"]).encode("utf-8")
    return str(row["aggregate_id"]).encode("utf-8")


def _produce_row(producer: Producer, row: dict[str, Any], on_delivery) -> None:
    producer.produce(
        str(row["topic"]),
        key=_message_key(row),
        value=json.dumps(row["payload"], default=str).encode("utf-8"),
        on_delivery=on_delivery,
    )


def _update_pending_gauge(connection) -> None:
    row = connection.execute(
        "SELECT count(*) AS count FROM operations_outbox WHERE published_at IS NULL AND dead = FALSE"
    ).fetchone()
    metrics.set_outbox_pending(int(row["count"] if row else 0))


def dispatch_outbox_once(batch_size: int | None = None, producer_factory: Callable[[], Any] | None = None) -> int:
    """Publish one ordered batch of pending outbox rows."""
    limit = int(batch_size or _effective_batch_size() or 100)
    max_attempts = max(int(settings.outbox_max_attempts or 1), 1)
    factory = producer_factory or _producer
    with storage.connection() as read_connection:
        rows = read_connection.execute(
            """
            SELECT o.id, o.event_id, o.topic, o.event_type, o.aggregate_type,
                   o.aggregate_id, o.aggregate_version, o.person_id,
                   o.assignment_id, o.payload, o.attempts
            FROM operations_outbox o
            WHERE o.published_at IS NULL
              AND o.dead = FALSE
              AND o.available_at <= now()
              AND NOT EXISTS (
                  SELECT 1
                  FROM operations_outbox p
                  WHERE p.topic = o.topic
                    AND p.aggregate_id = o.aggregate_id
                    AND p.aggregate_version < o.aggregate_version
                    AND p.published_at IS NULL
                    AND p.dead = FALSE
              )
            ORDER BY o.created_at, o.id
            LIMIT %s
            """,
            (limit,),
        ).fetchall()
        if not rows:
            _update_pending_gauge(read_connection)
            return 0

    results: dict[str, Exception | None] = {}
    producer = None
    producer_error: Exception | None = None
    try:
        producer = factory()
    except Exception as exc:  # noqa: BLE001 - retried on next dispatch
        producer_error = exc
    if producer is not None:
        def callback_for(row_id: str):
            def on_delivery(error, _message) -> None:
                results[row_id] = RuntimeError(str(error)) if error is not None else None
            return on_delivery

        produced = 0
        for row in rows:
            row_id = str(row["id"])
            try:
                _produce_row(producer, row, callback_for(row_id))
                produced += 1
            except Exception as exc:  # noqa: BLE001 - recorded per row
                results[row_id] = exc
        if produced:
            try:
                producer.flush(PUBLISH_FLUSH_TIMEOUT_SECONDS)
            except Exception as exc:  # noqa: BLE001
                for row in rows:
                    results.setdefault(str(row["id"]), exc)
        close = getattr(producer, "close", None)
        if callable(close):
            try:
                close()
            except Exception:  # noqa: BLE001
                pass

    published = 0
    now = utcnow()
    with storage.connection() as connection:
        for row in rows:
            row_id = str(row["id"])
            info = {
                "event_id": str(row["event_id"]),
                "topic": row["topic"],
                "event_type": row["event_type"],
                "aggregate_id": str(row["aggregate_id"]),
                "aggregate_version": row["aggregate_version"],
                "assignment_id": str(row["assignment_id"]) if row["assignment_id"] else None,
                "person_id": row["person_id"],
                "attempts": row["attempts"],
            }
            error = producer_error
            if error is None:
                if row_id in results:
                    error = results[row_id]
                else:
                    error = RuntimeError("Kafka did not confirm message")
            if error is not None:
                error_text = str(error)[:MAX_LAST_ERROR_LENGTH] or error.__class__.__name__
                new_attempts = int(row["attempts"]) + 1
                dead = new_attempts >= max_attempts
                connection.execute(
                    """
                    UPDATE operations_outbox
                    SET attempts = attempts + 1,
                        last_error = %s,
                        updated_at = %s,
                        dead = (dead OR %s)
                    WHERE id = %s AND published_at IS NULL
                    """,
                    (error_text, now, dead, row["id"]),
                )
                if dead:
                    metrics.record_outbox_dead()
                logger.warning(
                    "Outbox publish failed",
                    extra={
                        **info,
                        "attempts": new_attempts,
                        "dead": dead,
                        "error": error_text,
                        "error_code": "outbox_publish_failed",
                    },
                )
                continue
            updated = connection.execute(
                """
                UPDATE operations_outbox
                SET published_at = %s, updated_at = %s
                WHERE id = %s AND published_at IS NULL
                RETURNING id
                """,
                (now, now, row["id"]),
            ).fetchone()
            if updated is not None:
                published += 1
                metrics.record_outbox_published(str(row["topic"]))
                logger.info("Outbox event published", extra={**info, "error_code": None})
        _update_pending_gauge(connection)
    return published


def run_funnel_outbox(
    poll_interval: float | None = None,
    stop_event: Event | None = None,
) -> None:
    interval = _effective_poll_interval() if poll_interval is None else poll_interval
    stop = stop_event or Event()
    logger.info(
        "Started outbox publisher",
        extra={"poll_interval": interval, "batch_size": _effective_batch_size()},
    )
    leader_connection = None
    is_leader = False
    try:
        while not stop.is_set():
            if leader_connection is None or getattr(leader_connection, "closed", False):
                try:
                    leader_connection = psycopg.connect(settings.database_url, autocommit=True)
                    is_leader = False
                except Exception:
                    logger.exception("Outbox leader connection failed", extra={"error_code": "outbox_leader_lock_failed"})
                    leader_connection = None
                    is_leader = False
            if leader_connection is not None and not is_leader:
                try:
                    is_leader = bool(
                        leader_connection.execute(
                            "SELECT pg_try_advisory_lock(%s) AS locked",
                            (OUTBOX_LEADER_LOCK_KEY,),
                        ).fetchone()[0]
                    )
                except Exception:
                    logger.exception("Outbox leader lock failed", extra={"error_code": "outbox_leader_lock_failed"})
                    try:
                        leader_connection.close()
                    except Exception:
                        pass
                    leader_connection = None
                    is_leader = False
            if is_leader:
                try:
                    dispatch_outbox_once()
                except Exception:
                    logger.exception("Outbox dispatch failed", extra={"error_code": "outbox_dispatch_failed"})
            if stop.wait(interval):
                break
    finally:
        if leader_connection is not None:
            try:
                if is_leader:
                    leader_connection.execute("SELECT pg_advisory_unlock(%s)", (OUTBOX_LEADER_LOCK_KEY,))
            except Exception:
                pass
            try:
                leader_connection.close()
            except Exception:
                pass
        logger.info("Stopped outbox publisher")
