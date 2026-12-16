from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from psycopg.types.json import Jsonb

from app.settings import settings

logger = logging.getLogger(settings.service_name)

TOPIC_OFFER = "operations.offer.v1"
TOPIC_SHIFT = "operations.shift.v1"
TOPIC_PERFORMER = "operations.performer.v1"
SCHEMA_VERSION = 1


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def utc_iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def json_value(value: Any) -> Jsonb:
    return Jsonb(json.loads(json.dumps(value, default=str)))


def build_envelope(
    *,
    event_type: str,
    topic: str,
    aggregate_type: str,
    aggregate_id: str,
    aggregate_version: int | None,
    payload: dict[str, Any],
    occurred_at: datetime,
    event_id: str | None = None,
    include_version: bool = True,
) -> dict[str, Any]:
    envelope: dict[str, Any] = {
        "event_id": event_id or str(uuid4()),
        "event_type": event_type,
        "schema_version": SCHEMA_VERSION,
        "occurred_at": utc_iso(occurred_at),
        "producer": settings.service_name.lower(),
        "topic": topic,
        "aggregate_type": aggregate_type,
        "aggregate_id": str(aggregate_id),
    }
    if include_version and aggregate_version is not None:
        envelope["aggregate_version"] = int(aggregate_version)
    envelope["payload"] = payload
    return envelope


def allocate_versions(
    connection,
    requests: list[dict[str, Any]],
) -> dict[tuple[str, str, str], int]:
    """Allocate and lock aggregate versions in (topic, aggregate_id) order.

    Each request item contains topic, aggregate_type, aggregate_id and optional
    current_version (mirror column value, e.g. shifts.version or
    shift_offers.version).
    """
    by_key: dict[tuple[str, str, str], int | None] = {}
    for item in requests:
        key = (item["topic"], item["aggregate_type"], str(item["aggregate_id"]))
        if key in by_key:
            continue
        current = item.get("current_version")
        by_key[key] = int(current) if current is not None else None

    result: dict[tuple[str, str, str], int] = {}
    for topic, aggregate_type, aggregate_id in sorted(by_key, key=lambda item: (item[0], item[2], item[1])):
        current_version = by_key[(topic, aggregate_type, aggregate_id)]
        row = connection.execute(
            """
            SELECT version
            FROM operations_aggregate_versions
            WHERE topic = %s AND aggregate_type = %s AND aggregate_id = %s
            FOR UPDATE
            """,
            (topic, aggregate_type, aggregate_id),
        ).fetchone()
        if row is None:
            version = (current_version or 0) + 1
            connection.execute(
                """
                INSERT INTO operations_aggregate_versions
                    (topic, aggregate_type, aggregate_id, version)
                VALUES (%s, %s, %s, %s)
                """,
                (topic, aggregate_type, aggregate_id, version),
            )
        else:
            version = max(int(row["version"]), current_version or 0) + 1
            connection.execute(
                """
                UPDATE operations_aggregate_versions
                SET version = %s
                WHERE topic = %s AND aggregate_type = %s AND aggregate_id = %s
                """,
                (version, topic, aggregate_type, aggregate_id),
            )
        result[(topic, aggregate_type, aggregate_id)] = version
    return result


def allocate_event_versions(
    connection,
    requests: list[dict[str, Any]],
) -> list[int]:
    """Allocate consecutive versions for an ordered event list.

    Multiple events for one aggregate in the same transaction receive
    consecutive versions. Version rows are locked in (topic, aggregate_id)
    lexicographic order.
    """
    by_key: dict[tuple[str, str, str], list[int]] = {}
    current_versions: dict[tuple[str, str, str], int | None] = {}
    for index, item in enumerate(requests):
        key = (item["topic"], item["aggregate_type"], str(item["aggregate_id"]))
        by_key.setdefault(key, []).append(index)
        current = item.get("current_version")
        if key not in current_versions:
            current_versions[key] = int(current) if current is not None else None
        elif current is not None:
            current_versions[key] = max(current_versions[key] or 0, int(current))

    result = [0] * len(requests)
    for topic, aggregate_type, aggregate_id in sorted(by_key, key=lambda item: (item[0], item[2], item[1])):
        key = (topic, aggregate_type, aggregate_id)
        row = connection.execute(
            """
            SELECT version
            FROM operations_aggregate_versions
            WHERE topic = %s AND aggregate_type = %s AND aggregate_id = %s
            FOR UPDATE
            """,
            (topic, aggregate_type, aggregate_id),
        ).fetchone()
        current_version = current_versions.get(key)
        base = max(int(row["version"]) if row is not None else 0, current_version or 0)
        indices = by_key[key]
        for index in indices:
            base += 1
            result[index] = base
        if row is None:
            connection.execute(
                """
                INSERT INTO operations_aggregate_versions
                    (topic, aggregate_type, aggregate_id, version)
                VALUES (%s, %s, %s, %s)
                """,
                (topic, aggregate_type, aggregate_id, base),
            )
        else:
            connection.execute(
                """
                UPDATE operations_aggregate_versions
                SET version = %s
                WHERE topic = %s AND aggregate_type = %s AND aggregate_id = %s
                """,
                (base, topic, aggregate_type, aggregate_id),
            )
    return result


def initialize_aggregate_version(
    connection,
    *,
    topic: str,
    aggregate_type: str,
    aggregate_id: str,
    version: int = 1,
) -> int:
    connection.execute(
        """
        INSERT INTO operations_aggregate_versions
            (topic, aggregate_type, aggregate_id, version)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (topic, aggregate_type, aggregate_id) DO UPDATE
        SET version = GREATEST(operations_aggregate_versions.version, EXCLUDED.version)
        """,
        (topic, aggregate_type, str(aggregate_id), int(version)),
    )
    return int(version)


def insert_event(
    connection,
    *,
    event_type: str,
    topic: str,
    aggregate_type: str,
    aggregate_id: str,
    aggregate_version: int,
    payload: dict[str, Any],
    person_id: int | None = None,
    assignment_id: str | None = None,
    occurred_at: datetime | None = None,
    event_id: str | None = None,
    include_version_in_envelope: bool = True,
) -> dict[str, Any]:
    occurred = occurred_at or utcnow()
    envelope = build_envelope(
        event_type=event_type,
        topic=topic,
        aggregate_type=aggregate_type,
        aggregate_id=str(aggregate_id),
        aggregate_version=int(aggregate_version),
        payload=payload,
        occurred_at=occurred,
        event_id=event_id,
        include_version=include_version_in_envelope,
    )
    row_id = str(uuid4())
    connection.execute(
        """
        INSERT INTO operations_outbox
            (id, event_id, topic, event_type, aggregate_type, aggregate_id,
             aggregate_version, person_id, assignment_id, payload, created_at,
             available_at, updated_at, dead)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, FALSE)
        ON CONFLICT (event_type, assignment_id)
            WHERE topic = 'operations.performer.v1' AND assignment_id IS NOT NULL
        DO NOTHING
        """,
        (
            row_id, envelope["event_id"], topic, event_type, aggregate_type,
            str(aggregate_id), int(aggregate_version), person_id, assignment_id,
            json_value(envelope), occurred, occurred, occurred,
        ),
    )
    return envelope


def insert_events(connection, events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    versions = allocate_versions(connection, events)
    envelopes = []
    for event in events:
        key = (event["topic"], event["aggregate_type"], str(event["aggregate_id"]))
        version = int(event.get("aggregate_version") or versions[key])
        envelopes.append(
            insert_event(
                connection,
                event_type=event["event_type"],
                topic=event["topic"],
                aggregate_type=event["aggregate_type"],
                aggregate_id=str(event["aggregate_id"]),
                aggregate_version=version,
                payload=event["payload"],
                person_id=event.get("person_id"),
                assignment_id=event.get("assignment_id"),
                occurred_at=event.get("occurred_at"),
                event_id=event.get("event_id"),
                include_version_in_envelope=event.get("include_version_in_envelope", True),
            )
        )
    return envelopes
