from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
import json
import logging
from pathlib import Path
from typing import Any, Iterator
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import psycopg
from psycopg.errors import ExclusionViolation, LockNotAvailable, UniqueViolation
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from app import booking_state as booking_state_module
from app import metrics
from app import outbox as outbox_module
from app.booking_state import PerformerBookingProfileNotFound, PerformerBookingServiceUnavailable
from app.crypto import decrypt_value, encrypt_value
from app.eligibility import DOCUMENTS_STATUSES, evaluate_performer_eligibility, medical_book_rank
from app.settings import settings


MIGRATIONS_DIR = Path(__file__).with_name("migrations")
MIGRATION_PATH = MIGRATIONS_DIR / "001_create_operational_state.sql"

logger = logging.getLogger(settings.service_name)

ENGAGEMENT_TYPES = {"gph", "self_employed"}
ENGAGEMENT_VALIDATION_STATUSES = {"pending", "verified", "rejected"}
MEDICAL_BOOK_STATUSES = {"none", "non_food", "food"}


class ActiveRateCardExistsError(Exception):
    pass


class RateCardArchivedError(Exception):
    pass


class RateCardNotFoundError(Exception):
    pass
TIMELINE_EVENT_TYPES = ("booked", "started", "completed", "cancelled")
RATING_EVENT_TYPES = ("rating_pending", "rating_applied")
RATING_REASONS = {"completed", "late_cancel", "no_show", "manual_adjustment"}
RATING_OCCURRED_AT_FUTURE_TOLERANCE = timedelta(seconds=60)
BOOKING_STATUSES = {"booked", "completed", "cancelled"}
FUNNEL_STAGES = {
    "PERFORMER_BLANK",
    "PERFORMER_PROFILE",
    "PERFORMER_DOCS_PENDING",
    "PERFORMER_READY_NON_MEDICAL",
    "PERFORMER_READY_NON_FOOD",
    "PERFORMER_READY_FOOD",
    "PERFORMER_BOOKED_SHIFT",
    "PERFORMER_FIRST_SHIFT_COMPLETED",
    "PERFORMER_FIFTH_SHIFT_COMPLETED",
    "PERFORMER_PROFILE_DELETED",
}


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def utc_iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def parse_datetime(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    return None


def allowed_value(value: Any, allowed: set[str], field: str, person_id: int | None = None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or value not in allowed:
        logger.warning(
            "Ignored unknown %s value",
            field,
            extra={"person_id": person_id, "value": value, "error_code": f"unknown_{field}"},
        )
        return None
    return value


def keep_or_update(payload: dict[str, Any], key: str, current: str | None, allowed: set[str], person_id: int) -> str | None:
    value = payload.get(key)
    if value is None:
        return current
    return allowed_value(value, allowed, key, person_id) or current


def max_completed_shifts(current: Any, value: Any) -> int:
    try:
        incoming = int(value)
    except (TypeError, ValueError):
        return int(current or 0)
    return max(int(current or 0), incoming)


def json_value(value: Any) -> Jsonb:
    return Jsonb(json.loads(json.dumps(value, default=str)))


def normalize_row(row: dict[str, Any] | None) -> dict[str, Any] | None:
    if row is None:
        return None
    result = dict(row)
    for key in (
        "id",
        "assignment_id",
        "shift_id",
        "offer_id",
        "campaign_id",
        "performer_id",
        "client_id",
    ):
        if isinstance(result.get(key), UUID):
            result[key] = str(result[key])
    if isinstance(result.get("status"), str):
        result["status"] = result["status"]
    return result


class OperationalStorage:
    @contextmanager
    def connection(self) -> Iterator[psycopg.Connection]:
        with psycopg.connect(settings.database_url, row_factory=dict_row) as connection:
            yield connection

    def migrate(self) -> None:
        with self.connection() as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version VARCHAR(100) PRIMARY KEY,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """
            )
            applied = {
                row["version"]
                for row in connection.execute("SELECT version FROM schema_migrations").fetchall()
            }
            for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
                if path.stem in applied:
                    continue
                connection.execute(path.read_text(encoding="utf-8"))
                connection.execute(
                    "INSERT INTO schema_migrations (version) VALUES (%s) ON CONFLICT (version) DO NOTHING",
                    (path.stem,),
                )
                logger.info("Applied migration %s", path.stem)

    def check(self) -> dict[str, Any]:
        try:
            with self.connection() as connection:
                connection.execute("SELECT 1")
            return {"status": "ok"}
        except Exception as exc:
            return {"status": "failed", "error": str(exc)}

    def create_client(self, item: dict[str, Any]) -> dict[str, Any]:
        with self.connection() as connection:
            row = connection.execute(
                """
                INSERT INTO clients
                    (id, name, external_id, client_type_code, parent_client_id, created_at,
                     address, country_code, timezone, lon, lat, city)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING *
                """,
                (
                    item["id"], item["name"], item.get("external_id"), item.get("client_type_code", "object"),
                    item.get("parent_client_id"), item["created_at"], item.get("address"),
                    item.get("country_code"), item.get("timezone"), item.get("lon"), item.get("lat"),
                    item.get("city"),
                ),
            ).fetchone()
            return normalize_row(row)  # type: ignore[return-value]

    def get_client(self, client_id: str) -> dict[str, Any] | None:
        with self.connection() as connection:
            return normalize_row(connection.execute("SELECT * FROM clients WHERE id = %s", (client_id,)).fetchone())

    def client_within_scope(self, organization_id: str, client_id: str) -> bool:
        current: str | None = client_id
        while current is not None:
            if current == organization_id:
                return True
            row = self.get_client(current)
            if row is None:
                return False
            current = row.get("parent_client_id")
        return False

    def client_depth(self, client_id: str) -> int:
        depth = 0
        current: str | None = client_id
        while current is not None:
            row = self.get_client(current)
            if row is None:
                break
            current = row.get("parent_client_id")
            depth += 1
        return depth

    def node_has_children(self, client_id: str) -> bool:
        with self.connection() as connection:
            count = connection.execute(
                "SELECT count(*) AS count FROM clients WHERE parent_client_id = %s", (client_id,)
            ).fetchone()["count"]
            return count > 0

    def descendant_client_ids(self, organization_id: str) -> list[str]:
        with self.connection() as connection:
            rows = connection.execute("SELECT id, parent_client_id FROM clients").fetchall()
        children: dict[str, list[str]] = {}
        for row in rows:
            children.setdefault(row["parent_client_id"], []).append(row["id"])
        result: list[str] = []
        stack = [organization_id]
        while stack:
            node = stack.pop()
            result.append(node)
            stack.extend(children.get(node, []))
        return result

    def assignment_stats(self, organization_id: str) -> dict[str, Any]:
        client_ids = self.descendant_client_ids(organization_id)
        if not client_ids:
            return {"organization_id": organization_id, "total_shifts": 0, "assigned_shifts": 0, "unassigned_shifts": 0}
        with self.connection() as connection:
            rows = connection.execute(
                """
                SELECT assigned_performer_id
                FROM shifts
                WHERE client_id = ANY(%s)
                """,
                (client_ids,),
            ).fetchall()
        total = len(rows)
        assigned = sum(1 for row in rows if row["assigned_performer_id"] is not None)
        return {
            "organization_id": organization_id,
            "total_shifts": total,
            "assigned_shifts": assigned,
            "unassigned_shifts": total - assigned,
        }

    def sync_performer(self, item: dict[str, Any], created: bool) -> dict[str, Any]:
        rating = self._rating(item.get("rating")) if item.get("rating") is not None else None
        booking_blocked = item.get("booking_blocked") if "booking_blocked" in item else None
        raw_block_reason = item.get("block_reason")
        block_reason_provided = "block_reason" in item and (
            raw_block_reason is None or isinstance(raw_block_reason, str)
        )
        block_reason = raw_block_reason[:64] if isinstance(raw_block_reason, str) else None
        raw_documents_status = item.get("documents_status")
        documents_status_valid = (
            raw_documents_status is None
            or (isinstance(raw_documents_status, str) and raw_documents_status in DOCUMENTS_STATUSES)
        )
        if "documents_status" in item and not documents_status_valid:
            allowed_value(raw_documents_status, DOCUMENTS_STATUSES, "documents_status", item.get("person_id"))
        documents_status_provided = "documents_status" in item and documents_status_valid
        documents_status = raw_documents_status if documents_status_valid else None
        with self.connection() as connection:
            if created:
                row = connection.execute(
                    """
                    INSERT INTO performers
                        (id, person_id, display_name, email, phone, status, source_version, synced_at,
                         engagement_type, engagement_type_validation_status, funnel_stage, medical_book_status,
                         completed_shifts_count, first_booked_at, first_shift_completed_at, fifth_shift_completed_at,
                         rating, booking_blocked, block_reason, documents_status)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                            %s, %s, %s, %s)
                    RETURNING *
                    """,
                    (
                        item["id"], item["person_id"], item["display_name"], item["email"],
                        item["phone"], item["status"], item["source_version"], item["synced_at"],
                        self._engagement_type(item.get("engagement_type"), item["person_id"]),
                        self._validation_status(item.get("engagement_type_validation_status"), item["person_id"]),
                        self._funnel_stage(item.get("funnel_stage"), item["person_id"]),
                        allowed_value(item.get("medical_book_status"), MEDICAL_BOOK_STATUSES, "medical_book_status", item["person_id"]),
                        max_completed_shifts(0, item.get("completed_shifts_count")),
                        parse_datetime(item.get("first_booked_at")),
                        parse_datetime(item.get("first_shift_completed_at")),
                        parse_datetime(item.get("fifth_shift_completed_at")),
                        rating if rating is not None else Decimal("4.00"),
                        bool(booking_blocked) if booking_blocked is not None else False,
                        block_reason if block_reason_provided and isinstance(block_reason, str) else None,
                        documents_status,
                    ),
                ).fetchone()
            else:
                row = connection.execute(
                    """
                    UPDATE performers
                    SET display_name = %s, email = %s, phone = %s, status = %s,
                        source_version = %s, synced_at = %s,
                        engagement_type = COALESCE(%s, engagement_type),
                        engagement_type_validation_status = COALESCE(%s, engagement_type_validation_status),
                        funnel_stage = COALESCE(%s, funnel_stage),
                        medical_book_status = COALESCE(%s, medical_book_status),
                        completed_shifts_count = GREATEST(completed_shifts_count, %s),
                        first_booked_at = COALESCE(%s, first_booked_at),
                        first_shift_completed_at = COALESCE(%s, first_shift_completed_at),
                        fifth_shift_completed_at = COALESCE(%s, fifth_shift_completed_at),
                        rating = COALESCE(%s, rating),
                        booking_blocked = COALESCE(%s, booking_blocked),
                        block_reason = CASE WHEN %s THEN %s ELSE block_reason END,
                        documents_status = CASE WHEN %s THEN %s ELSE documents_status END
                    WHERE person_id = %s AND merged_into_performer_id IS NULL
                    RETURNING *
                    """,
                    (
                        item["display_name"], item["email"], item["phone"], item["status"],
                        item["source_version"], item["synced_at"],
                        self._engagement_type(item.get("engagement_type"), item["person_id"]),
                        self._validation_status(item.get("engagement_type_validation_status"), item["person_id"]),
                        self._funnel_stage(item.get("funnel_stage"), item["person_id"]),
                        allowed_value(item.get("medical_book_status"), MEDICAL_BOOK_STATUSES, "medical_book_status", item["person_id"]),
                        max_completed_shifts(0, item.get("completed_shifts_count")),
                        parse_datetime(item.get("first_booked_at")),
                        parse_datetime(item.get("first_shift_completed_at")),
                        parse_datetime(item.get("fifth_shift_completed_at")),
                        rating,
                        booking_blocked if booking_blocked is not None else None,
                        block_reason_provided,
                        block_reason if isinstance(block_reason, str) else None,
                        documents_status_provided,
                        documents_status,
                        item["person_id"],
                    ),
                ).fetchone()
            return normalize_row(row)  # type: ignore[return-value]

    @staticmethod
    def _rating(value: Any) -> Decimal | None:
        if value is None:
            return None
        try:
            return Decimal(str(value))
        except Exception:
            return None

    @staticmethod
    def _engagement_type(value: Any, person_id: int | None) -> str | None:
        return allowed_value(value, ENGAGEMENT_TYPES, "engagement_type", person_id)

    @staticmethod
    def _validation_status(value: Any, person_id: int | None) -> str | None:
        return allowed_value(value, ENGAGEMENT_VALIDATION_STATUSES, "engagement_type_validation_status", person_id)

    @staticmethod
    def _funnel_stage(value: Any, person_id: int | None) -> str | None:
        return allowed_value(value, FUNNEL_STAGES, "funnel_stage", person_id)

    def get_performer_by_person_id(self, person_id: int) -> dict[str, Any] | None:
        with self.connection() as connection:
            return normalize_row(
                connection.execute(
                    "SELECT * FROM performers WHERE person_id = %s AND merged_into_performer_id IS NULL",
                    (person_id,),
                ).fetchone()
            )

    def get_performer(self, performer_id: str) -> dict[str, Any] | None:
        with self.connection() as connection:
            return normalize_row(connection.execute("SELECT * FROM performers WHERE id = %s", (performer_id,)).fetchone())

    def update_performer(self, performer_id: str, values: dict[str, Any]) -> dict[str, Any] | None:
        if not values:
            return self.get_performer(performer_id)
        assignments = ", ".join(f"{column} = %s" for column in values)
        params = list(values.values()) + [performer_id]
        with self.connection() as connection:
            row = connection.execute(
                f"UPDATE performers SET {assignments}, synced_at = now() WHERE id = %s RETURNING *",
                params,
            ).fetchone()
            return normalize_row(row) if row else None

    def apply_person_event(self, event: dict[str, Any]) -> str:
        """Apply a people.performer.v1 event transactionally, with inbox and version ordering."""
        event_id = event.get("event_id")
        aggregate_id = int(event.get("aggregate_id"))
        aggregate_version = int(event.get("aggregate_version") or 0)
        event_type = event.get("event_type") or ""
        payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
        now = utcnow()

        with self.connection() as connection:
            duplicate = connection.execute(
                "SELECT event_id FROM person_event_inbox WHERE event_id = %s", (event_id,)
            ).fetchone()
            if duplicate is not None:
                return "duplicate"

            state = connection.execute(
                "SELECT last_version FROM person_consumer_state WHERE aggregate_id = %s FOR UPDATE",
                (aggregate_id,),
            ).fetchone()
            last_version = int(state["last_version"]) if state else 0
            if aggregate_version <= last_version:
                return "stale"
            if aggregate_version != last_version + 1:
                return "gap"

            if event_type == "people.merged":
                self._apply_merged_event(connection, payload, aggregate_id, now)
            else:
                self._apply_performer_profile(connection, payload, aggregate_id, now, aggregate_version)

            connection.execute(
                """
                INSERT INTO person_event_inbox
                    (event_id, event_type, aggregate_id, aggregate_version, payload, processed_at)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (event_id, event_type, aggregate_id, aggregate_version, json_value(payload), now),
            )
            connection.execute(
                """
                INSERT INTO person_consumer_state (aggregate_id, last_version, last_event_id, updated_at)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (aggregate_id) DO UPDATE
                SET last_version = EXCLUDED.last_version,
                    last_event_id = EXCLUDED.last_event_id,
                    updated_at = EXCLUDED.updated_at
                """,
                (aggregate_id, aggregate_version, event_id, now),
            )
            return "applied"

    def _apply_performer_profile(self, connection, payload: dict[str, Any], person_id: int, now: datetime, aggregate_version: int) -> None:
        row = connection.execute(
            """
            SELECT * FROM performers
            WHERE person_id = %s
            ORDER BY (merged_into_performer_id IS NULL) DESC, id
            LIMIT 1
            """,
            (person_id,),
        ).fetchone()
        if row is not None and row.get("merged_into_performer_id") is not None:
            # Merged duplicate events must never overwrite the canonical projection.
            return
        display_name = (payload.get("display_name") or f"Performer {person_id}")[:255]
        status = payload.get("profile_status") or payload.get("status") or "active"
        incoming_rating = self._rating(payload.get("rating")) if payload.get("rating") is not None else None
        incoming_blocked = payload.get("booking_blocked") if isinstance(payload.get("booking_blocked"), bool) else None
        if row is None:
            connection.execute(
                """
                INSERT INTO performers
                    (id, person_id, display_name, email, phone, status, source_version, synced_at,
                     engagement_type, engagement_type_validation_status, funnel_stage, medical_book_status,
                     completed_shifts_count, first_booked_at, first_shift_completed_at, fifth_shift_completed_at,
                     rating, booking_blocked, block_reason, documents_status)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s)
                """,
                (
                    str(__import__("uuid").uuid4()), person_id, display_name, payload.get("email"),
                    payload.get("phone"), status, max(aggregate_version, 1), now,
                    self._engagement_type(payload.get("engagement_type"), person_id),
                    self._validation_status(payload.get("engagement_type_validation_status"), person_id),
                    self._funnel_stage(payload.get("funnel_stage"), person_id),
                    allowed_value(payload.get("medical_book_status"), MEDICAL_BOOK_STATUSES, "medical_book_status", person_id),
                    max_completed_shifts(0, payload.get("completed_shifts_count")),
                    parse_datetime(payload.get("first_booked_at")),
                    parse_datetime(payload.get("first_shift_completed_at")),
                    parse_datetime(payload.get("fifth_shift_completed_at")),
                    incoming_rating if incoming_rating is not None else Decimal("4.00"),
                    incoming_blocked if incoming_blocked is not None else False,
                    payload.get("block_reason") if isinstance(payload.get("block_reason"), str) else None,
                    allowed_value(payload.get("documents_status"), DOCUMENTS_STATUSES, "documents_status", person_id),
                ),
            )
            return
        raw_block_reason = payload.get("block_reason")
        block_reason_valid = raw_block_reason is None or isinstance(raw_block_reason, str)
        block_reason_provided = "block_reason" in payload and block_reason_valid
        block_reason_value = raw_block_reason[:64] if isinstance(raw_block_reason, str) else None
        raw_documents_status = payload.get("documents_status")
        documents_status_valid = (
            raw_documents_status is None
            or (isinstance(raw_documents_status, str) and raw_documents_status in DOCUMENTS_STATUSES)
        )
        if "documents_status" in payload and not documents_status_valid:
            allowed_value(raw_documents_status, DOCUMENTS_STATUSES, "documents_status", person_id)
        documents_status_provided = "documents_status" in payload and documents_status_valid
        documents_status_value = raw_documents_status if documents_status_valid else None
        connection.execute(
            """
            UPDATE performers
            SET display_name = %s, email = %s, phone = %s, status = %s, source_version = %s, synced_at = %s,
                engagement_type = %s, engagement_type_validation_status = %s, funnel_stage = %s,
                medical_book_status = %s, completed_shifts_count = %s, first_booked_at = %s,
                first_shift_completed_at = %s, fifth_shift_completed_at = %s,
                rating = COALESCE(%s, rating),
                booking_blocked = COALESCE(%s, booking_blocked),
                block_reason = CASE WHEN %s THEN %s ELSE block_reason END,
                documents_status = CASE WHEN %s THEN %s ELSE documents_status END
            WHERE id = %s
            """,
            (
                display_name, payload.get("email"), payload.get("phone"), status,
                max(aggregate_version, 1), now,
                keep_or_update(payload, "engagement_type", row["engagement_type"], ENGAGEMENT_TYPES, person_id),
                keep_or_update(payload, "engagement_type_validation_status", row["engagement_type_validation_status"], ENGAGEMENT_VALIDATION_STATUSES, person_id),
                keep_or_update(payload, "funnel_stage", row["funnel_stage"], FUNNEL_STAGES, person_id),
                keep_or_update(payload, "medical_book_status", row["medical_book_status"], MEDICAL_BOOK_STATUSES, person_id),
                max_completed_shifts(row["completed_shifts_count"], payload.get("completed_shifts_count")),
                parse_datetime(payload.get("first_booked_at")) or row["first_booked_at"],
                parse_datetime(payload.get("first_shift_completed_at")) or row["first_shift_completed_at"],
                parse_datetime(payload.get("fifth_shift_completed_at")) or row["fifth_shift_completed_at"],
                incoming_rating,
                incoming_blocked,
                block_reason_provided,
                block_reason_value,
                documents_status_provided,
                documents_status_value,
                row["id"],
            ),
        )

    def _apply_merged_event(self, connection, payload: dict[str, Any], duplicate_person_id: int, now: datetime) -> None:
        canonical_person_id = payload.get("canonical_person_id")
        if canonical_person_id is None:
            return
        canonical_person_id = int(canonical_person_id)

        duplicate = connection.execute(
            "SELECT * FROM performers WHERE person_id = %s AND merged_into_performer_id IS NULL",
            (duplicate_person_id,),
        ).fetchone()
        canonical = connection.execute(
            "SELECT * FROM performers WHERE person_id = %s AND merged_into_performer_id IS NULL",
            (canonical_person_id,),
        ).fetchone()

        if duplicate is None:
            return
        if canonical is None:
            # Canonical profile not received yet: keep the profile id and rebind it to the canonical person.
            connection.execute(
                "UPDATE performers SET person_id = %s, synced_at = %s WHERE id = %s",
                (canonical_person_id, now, duplicate["id"]),
            )
            return
        connection.execute(
            "UPDATE performers SET status = 'merged', merged_into_performer_id = %s, synced_at = %s WHERE id = %s",
            (canonical["id"], now, duplicate["id"]),
        )

    def create_shift(self, item: dict[str, Any]) -> dict[str, Any]:
        with self.connection() as connection:
            row = connection.execute(
                """
                INSERT INTO shifts (
                    id, client_id, starts_at, ends_at, location, required_performers_count,
                    created_by_user_id, created_by_person_id, created_by_display_name,
                    status, assigned_performer_id, assigned_performer_person_id, close_reason,
                    failure_reason, auto_closed, auto_close_reason, created_at, updated_at,
                    publish_at, required_engagement_type, required_medical_book_status,
                    pay_rate, pay_currency, pay_unit, rate_line_id, description, on_site_contact, version
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                          %s, %s, %s, %s, %s, %s, %s::uuid, %s, %s, %s)
                RETURNING *
                """,
                (
                    item["id"], item["client_id"], item["starts_at"], item["ends_at"], item["location"],
                    item["required_performers_count"], item.get("created_by_user_id"), item.get("created_by_person_id"),
                    item.get("created_by_display_name"), item["status"], item["assigned_performer_id"],
                    item.get("assigned_performer_person_id"), item["close_reason"], item["failure_reason"],
                    item["auto_closed"], item["auto_close_reason"], item["created_at"], item["updated_at"],
                    item.get("publish_at"), item.get("required_engagement_type"), item.get("required_medical_book_status"),
                    item.get("pay_rate"), item.get("pay_currency") or "RUB", item.get("pay_unit") or "shift",
                    item.get("rate_line_id"), item.get("description"), item.get("on_site_contact"), int(item.get("version") or 0),
                ),
            ).fetchone()
            return normalize_row(row)  # type: ignore[return-value]

    def get_shift(self, shift_id: str, for_update: bool = False, connection=None) -> dict[str, Any] | None:
        query = "SELECT * FROM shifts WHERE id = %s"
        if for_update:
            query += " FOR UPDATE"
        if connection is not None:
            return normalize_row(connection.execute(query, (shift_id,)).fetchone())
        with self.connection() as db:
            return normalize_row(db.execute(query, (shift_id,)).fetchone())

    def update_shift(
        self,
        connection,
        shift: dict[str, Any],
        *,
        explicit_version: int | None = None,
        bump_version: bool = True,
    ) -> dict[str, Any]:
        if explicit_version is not None:
            version_sql = "version = %s"
            version_params: list[Any] = [int(explicit_version)]
        elif bump_version:
            version_sql = "version = COALESCE(version, 0) + 1"
            version_params = []
        else:
            version_sql = "version = COALESCE(version, 0)"
            version_params = []
        row = connection.execute(
            f"""
            UPDATE shifts
            SET status = %s, assigned_performer_id = %s, assigned_performer_person_id = %s, close_reason = %s,
                failure_reason = %s, auto_closed = %s, auto_close_reason = %s, updated_at = %s,
                starts_at = %s, ends_at = %s,
                publish_at = %s, required_engagement_type = %s, required_medical_book_status = %s,
                pay_rate = %s, pay_currency = %s, pay_unit = %s, rate_line_id = %s::uuid,
                description = %s, on_site_contact = %s,
                verification_required = %s, verification_reason = %s,
                outcome_revision = %s, rating_effect = %s, {version_sql}
            WHERE id = %s
            RETURNING *
            """,
            (
                shift["status"], shift.get("assigned_performer_id"), shift.get("assigned_performer_person_id"),
                shift.get("close_reason"), shift.get("failure_reason"), shift.get("auto_closed"),
                shift.get("auto_close_reason"), shift["updated_at"], shift["starts_at"], shift["ends_at"],
                shift.get("publish_at"), shift.get("required_engagement_type"),
                shift.get("required_medical_book_status"), shift.get("pay_rate"), shift.get("pay_currency") or "RUB",
                shift.get("pay_unit") or "shift", shift.get("rate_line_id"), shift.get("description"),
                shift.get("on_site_contact"),
                bool(shift.get("verification_required", False)),
                shift.get("verification_reason"),
                int(shift.get("outcome_revision") or 0),
                shift.get("rating_effect") or "none",
                *version_params,
                shift["id"],
            ),
        ).fetchone()
        return normalize_row(row)  # type: ignore[return-value]

    def update_shift_fields(self, shift_id: str, values: dict[str, Any]) -> dict[str, Any] | None:
        if not values:
            return self.get_shift(shift_id)
        assignments = ", ".join(f"{column} = %s" for column in values)
        params = list(values.values()) + [shift_id]
        with self.connection() as connection:
            row = connection.execute(
                f"UPDATE shifts SET {assignments}, updated_at = now() WHERE id = %s RETURNING *",
                params,
            ).fetchone()
            return normalize_row(row) if row else None

    def insert_history(self, connection, item: dict[str, Any]) -> dict[str, Any]:
        row = connection.execute(
            """
            INSERT INTO shift_status_history
                (id, shift_id, from_status, to_status, transition_code, reason,
                 actor_user_id, actor_person_id, actor_display_name, occurred_at, correlation_id, metadata)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING *
            """,
            (
                item["id"], item["shift_id"], item["from_status"], item["to_status"],
                item["transition_code"], item["reason"], item["actor_user_id"], item.get("actor_person_id"),
                item.get("actor_display_name"), item["occurred_at"], item["correlation_id"], json_value(item["metadata"]),
            ),
        ).fetchone()
        return normalize_row(row)  # type: ignore[return-value]

    def get_history(self, shift_id: str) -> list[dict[str, Any]]:
        with self.connection() as connection:
            rows = connection.execute(
                "SELECT * FROM shift_status_history WHERE shift_id = %s ORDER BY occurred_at, id",
                (shift_id,),
            ).fetchall()
            return [normalize_row(row) for row in rows]  # type: ignore[misc]

    # ------------------------------------------------------------------
    # Booking history events and rating projection
    # ------------------------------------------------------------------
    def insert_booking_event(
        self,
        connection,
        *,
        assignment_id: str,
        shift_id: str,
        person_id: int,
        event_type: str,
        occurred_at: datetime,
        metadata: dict[str, Any] | None = None,
        source_event_id: str | None = None,
        rating_event_id: str | None = None,
        applied_delta: Decimal | None = None,
        rating_status: str | None = None,
        rating_delta: Decimal | None = None,
    ) -> str | None:
        """Insert one immutable booking event; duplicate timeline/rating rows are ignored."""
        row = connection.execute(
            """
            INSERT INTO booking_events
                (id, assignment_id, shift_id, person_id, event_type, source_event_id,
                 occurred_at, metadata, rating_event_id, applied_delta,
                 rating_status, rating_delta)
            VALUES (%s::uuid, %s::uuid, %s::uuid, %s, %s, %s::uuid,
                    %s, %s, %s::uuid, %s, %s, %s)
            ON CONFLICT DO NOTHING
            RETURNING id
            """,
            (
                str(uuid4()), assignment_id, shift_id, int(person_id), event_type,
                source_event_id, occurred_at, json_value(metadata or {}),
                rating_event_id, applied_delta, rating_status, rating_delta,
            ),
        ).fetchone()
        return str(row["id"]) if row is not None else None

    def insert_timeline_event(
        self,
        connection,
        *,
        assignment_id: str,
        shift_id: str,
        person_id: int | None,
        event_type: str,
        occurred_at: datetime,
        metadata: dict[str, Any] | None = None,
    ) -> str | None:
        if person_id is None:
            return None
        return self.insert_booking_event(
            connection,
            assignment_id=assignment_id,
            shift_id=shift_id,
            person_id=int(person_id),
            event_type=event_type,
            occurred_at=occurred_at,
            metadata=metadata,
        )

    def insert_rating_pending_event(
        self,
        connection,
        *,
        assignment_id: str,
        shift_id: str,
        person_id: int | None,
        source_event_id: str,
        occurred_at: datetime,
        reason: str,
    ) -> str | None:
        if person_id is None:
            return None
        return self.insert_booking_event(
            connection,
            assignment_id=assignment_id,
            shift_id=shift_id,
            person_id=int(person_id),
            event_type="rating_pending",
            source_event_id=source_event_id,
            occurred_at=occurred_at,
            metadata={"reason": reason},
            rating_status="pending",
        )

    def record_person_event_failed(
        self,
        *,
        event_id: str,
        topic: str,
        partition: int,
        offset: int,
        payload: Any,
        error_code: str,
        attempts: int = 1,
    ) -> bool:
        with self.connection() as connection:
            row = connection.execute(
                """
                INSERT INTO person_event_failed
                    (event_id, topic, partition, "offset", payload, error_code, attempts, failed_at)
                VALUES (%s::uuid, %s, %s, %s, %s, %s, %s, now())
                ON CONFLICT (event_id) DO NOTHING
                RETURNING event_id
                """,
                (
                    event_id, topic, int(partition), int(offset),
                    json_value(payload if isinstance(payload, (dict, list)) else {"raw": payload}),
                    error_code[:100], max(int(attempts), 1),
                ),
            ).fetchone()
            return row is not None

    def is_person_event_failed(self, event_id: str) -> bool:
        with self.connection() as connection:
            row = connection.execute(
                """
                SELECT 1
                FROM person_event_failed
                WHERE event_id = %s::uuid AND resolved_at IS NULL
                LIMIT 1
                """,
                (event_id,),
            ).fetchone()
            return row is not None

    def booking_rating_projection(self, connection, assignment_id: str) -> tuple[str, Decimal | None]:
        row = connection.execute(
            """
            SELECT
                EXISTS (
                    SELECT 1 FROM booking_events e
                    WHERE e.assignment_id = %s::uuid
                      AND e.event_type IN ('rating_pending', 'rating_applied')
                ) AS has_any,
                EXISTS (
                    SELECT 1 FROM booking_events p
                    WHERE p.assignment_id = %s::uuid
                      AND p.event_type = 'rating_pending'
                      AND NOT EXISTS (
                          SELECT 1 FROM booking_events a
                          WHERE a.assignment_id = p.assignment_id
                            AND a.event_type = 'rating_applied'
                            AND a.source_event_id = p.source_event_id
                      )
                ) AS has_pending,
                COALESCE((
                    SELECT SUM(e.applied_delta) FROM booking_events e
                    WHERE e.assignment_id = %s::uuid
                      AND e.event_type = 'rating_applied'
                ), 0) AS applied_sum
            """,
            (assignment_id, assignment_id, assignment_id),
        ).fetchone()
        if not row or not row["has_any"]:
            return "none", Decimal("0.00")
        if row["has_pending"]:
            return "pending", None
        total = Decimal(str(row["applied_sum"] or 0)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        return "applied", total

    @staticmethod
    def _parse_uuid_value(value: Any, field_name: str) -> str:
        if not isinstance(value, str):
            raise ValueError(f"{field_name}_invalid")
        try:
            return str(UUID(value))
        except (ValueError, TypeError, AttributeError):
            raise ValueError(f"{field_name}_invalid") from None

    @staticmethod
    def _parse_decimal_delta(value: Any) -> Decimal:
        if value is None or isinstance(value, bool):
            raise ValueError("applied_delta_invalid")
        try:
            delta = Decimal(str(value))
        except Exception:
            raise ValueError("applied_delta_invalid") from None
        if not delta.is_finite():
            raise ValueError("applied_delta_invalid")
        quantized = delta.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        if quantized != delta:
            raise ValueError("applied_delta_invalid")
        if abs(quantized) >= Decimal("1000"):
            raise ValueError("applied_delta_invalid")
        return quantized

    @staticmethod
    def _parse_rating_timestamp(value: Any, now: datetime) -> datetime:
        if not isinstance(value, str) or not value:
            raise ValueError("occurred_at_invalid")
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except (ValueError, TypeError, AttributeError):
            raise ValueError("occurred_at_invalid") from None
        if parsed.tzinfo is None:
            raise ValueError("occurred_at_invalid")
        parsed = parsed.astimezone(timezone.utc)
        if parsed > now + RATING_OCCURRED_AT_FUTURE_TOLERANCE:
            raise ValueError("occurred_at_future")
        return parsed

    def _parse_rating_applied_event(self, event: dict[str, Any], now: datetime) -> dict[str, Any]:
        if not isinstance(event, dict):
            raise ValueError("event_invalid")
        if event.get("event_type") != "people.performer.rating_applied.v1":
            raise ValueError("event_type_invalid")
        schema_version = event.get("schema_version", 1)
        if isinstance(schema_version, bool):
            raise ValueError("schema_version_invalid")
        try:
            schema_version_value = int(schema_version)
        except (TypeError, ValueError):
            raise ValueError("schema_version_invalid") from None
        if schema_version_value != 1:
            raise ValueError("schema_version_invalid")
        envelope_event_id = self._parse_uuid_value(event.get("event_id"), "event_id")
        self._parse_rating_timestamp(event.get("occurred_at"), now)
        aggregate_id = self._parse_uuid_value(event.get("aggregate_id"), "aggregate_id")
        if event.get("aggregate_type") not in (None, "assignment"):
            raise ValueError("aggregate_type_invalid")
        envelope_version = event.get("aggregate_version")
        if isinstance(envelope_version, bool) or not isinstance(envelope_version, int) or envelope_version < 1:
            raise ValueError("aggregate_version_invalid")
        payload = event.get("payload")
        if not isinstance(payload, dict):
            raise ValueError("payload_invalid")
        rating_event_id = self._parse_uuid_value(payload.get("event_id"), "payload_event_id")
        source_event_id = self._parse_uuid_value(payload.get("source_event_id"), "source_event_id")
        assignment_id = self._parse_uuid_value(payload.get("assignment_id"), "assignment_id")
        shift_id = self._parse_uuid_value(payload.get("shift_id"), "shift_id")
        if assignment_id != aggregate_id:
            raise ValueError("assignment_mismatch")
        person_raw = payload.get("person_id")
        if isinstance(person_raw, bool):
            raise ValueError("person_id_invalid")
        if isinstance(person_raw, int):
            person_id = person_raw
        elif isinstance(person_raw, str) and person_raw.isdigit():
            person_id = int(person_raw)
        else:
            raise ValueError("person_id_invalid")
        if person_id <= 0:
            raise ValueError("person_id_invalid")
        reason = payload.get("reason")
        if reason not in RATING_REASONS:
            raise ValueError("reason_invalid")
        applied_delta = self._parse_decimal_delta(payload.get("applied_delta"))
        occurred_at = self._parse_rating_timestamp(payload.get("occurred_at"), now)
        payload_version = payload.get("aggregate_version", envelope_version)
        if isinstance(payload_version, bool):
            raise ValueError("aggregate_version_invalid")
        try:
            payload_version_value = int(payload_version)
        except (TypeError, ValueError):
            raise ValueError("aggregate_version_invalid") from None
        if payload_version_value != int(envelope_version):
            raise ValueError("aggregate_version_invalid")
        return {
            "envelope_event_id": envelope_event_id,
            "rating_event_id": rating_event_id,
            "source_event_id": source_event_id,
            "person_id": person_id,
            "assignment_id": assignment_id,
            "shift_id": shift_id,
            "reason": reason,
            "applied_delta": applied_delta,
            "occurred_at": occurred_at,
            "aggregate_version": int(envelope_version),
        }

    def _record_failed_in_connection(
        self,
        connection,
        *,
        event_id: str,
        topic: str,
        partition: int,
        offset: int,
        payload: Any,
        error_code: str,
        attempts: int = 1,
    ) -> bool:
        row = connection.execute(
            """
            INSERT INTO person_event_failed
                (event_id, topic, partition, "offset", payload, error_code, attempts, failed_at)
            VALUES (%s::uuid, %s, %s, %s, %s, %s, %s, now())
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            (
                event_id, topic, int(partition), int(offset),
                json_value(payload if isinstance(payload, (dict, list)) else {"raw": payload}),
                error_code[:100], max(int(attempts), 1),
            ),
        ).fetchone()
        return row is not None

    def apply_rating_applied_event(
        self,
        event: dict[str, Any],
        *,
        topic: str = "people.performer.rating.v1",
        partition: int = 0,
        offset: int = 0,
        attempts: int = 1,
    ) -> str:
        now = utcnow()
        try:
            parsed = self._parse_rating_applied_event(event, now)
        except ValueError as exc:
            error_code = str(exc) or "contract_error"
            event_id = event.get("event_id") if isinstance(event, dict) else None
            try:
                event_id = self._parse_uuid_value(event_id, "event_id")
            except ValueError:
                try:
                    payload_id = (event.get("payload") or {}).get("event_id") if isinstance(event, dict) else None
                    event_id = self._parse_uuid_value(payload_id, "event_id")
                except Exception:
                    event_id = str(uuid5(NAMESPACE_URL, f"oms5-rating-invalid:{json.dumps(event, sort_keys=True, default=str)}"))
            inserted = self.record_person_event_failed(
                event_id=event_id,
                topic=topic,
                partition=partition,
                offset=offset,
                payload=event,
                error_code=error_code,
                attempts=attempts,
            )
            if inserted:
                metrics.record_rating_projection("failed")
                logger.error(
                    "Rating projection event rejected by contract",
                    extra={
                        "event_id": event_id,
                        "result": "failed",
                        "error_code": error_code,
                        "alert": "rating_projection_failed",
                    },
                )
            else:
                logger.info(
                    "Rating projection contract error already recorded",
                    extra={
                        "event_id": event_id,
                        "result": "duplicate",
                        "error_code": error_code,
                    },
                )
            return "failed"

        assignment_id = parsed["assignment_id"]
        with self.connection() as connection:
            assignment = connection.execute(
                """
                SELECT sa.id, sa.shift_id, p.person_id, p.id AS performer_id
                FROM shift_assignments sa
                LEFT JOIN performers p ON p.id = sa.performer_id
                WHERE sa.id::text = %s
                FOR UPDATE OF sa
                """,
                (assignment_id,),
            ).fetchone()
            if assignment is None:
                self._record_failed_in_connection(
                    connection,
                    event_id=parsed["envelope_event_id"],
                    topic=topic,
                    partition=partition,
                    offset=offset,
                    payload=event,
                    error_code="assignment_not_found",
                    attempts=attempts,
                )
                metrics.record_rating_projection("ignored")
                logger.warning(
                    "Rating projection event ignored: assignment not found",
                    extra={
                        "event_id": parsed["envelope_event_id"],
                        "assignment_id": assignment_id,
                        "shift_id": parsed["shift_id"],
                        "result": "ignored",
                        "error_code": "assignment_not_found",
                        "alert": "rating_projection_failed",
                    },
                )
                return "ignored"

            duplicate = connection.execute(
                """
                SELECT 1 FROM booking_events
                WHERE rating_event_id = %s::uuid
                   OR (
                       assignment_id = %s::uuid
                       AND event_type = 'rating_applied'
                       AND source_event_id = %s::uuid
                   )
                LIMIT 1
                """,
                (parsed["rating_event_id"], assignment_id, parsed["source_event_id"]),
            ).fetchone()
            if duplicate is not None:
                metrics.record_rating_projection("duplicate")
                logger.info(
                    "Rating projection event duplicate",
                    extra={
                        "event_id": parsed["envelope_event_id"],
                        "assignment_id": assignment_id,
                        "shift_id": parsed["shift_id"],
                        "result": "duplicate",
                    },
                )
                return "duplicate"

            pending = connection.execute(
                """
                SELECT * FROM booking_events
                WHERE assignment_id = %s::uuid
                  AND event_type = 'rating_pending'
                  AND source_event_id = %s::uuid
                FOR UPDATE
                """,
                (assignment_id, parsed["source_event_id"]),
            ).fetchone()
            if pending is None:
                inserted = self._record_failed_in_connection(
                    connection,
                    event_id=parsed["envelope_event_id"],
                    topic=topic,
                    partition=partition,
                    offset=offset,
                    payload=event,
                    error_code="rating_pending_not_found",
                    attempts=attempts,
                )
                if inserted:
                    metrics.record_rating_projection("failed")
                    logger.error(
                        "Rating projection event has no matching pending event",
                        extra={
                            "event_id": parsed["envelope_event_id"],
                            "assignment_id": assignment_id,
                            "shift_id": parsed["shift_id"],
                            "result": "failed",
                            "error_code": "rating_pending_not_found",
                            "alert": "rating_projection_failed",
                        },
                    )
                else:
                    logger.info(
                        "Rating projection pending-not-found error already recorded",
                        extra={
                            "event_id": parsed["envelope_event_id"],
                            "assignment_id": assignment_id,
                            "shift_id": parsed["shift_id"],
                            "result": "duplicate",
                            "error_code": "rating_pending_not_found",
                        },
                    )
                return "failed"

            existing_sum = connection.execute(
                """
                SELECT COALESCE(SUM(applied_delta), 0) AS total
                FROM booking_events
                WHERE assignment_id = %s::uuid AND event_type = 'rating_applied'
                """,
                (assignment_id,),
            ).fetchone()["total"]
            still_pending = connection.execute(
                """
                SELECT EXISTS (
                    SELECT 1 FROM booking_events p
                    WHERE p.assignment_id = %s::uuid
                      AND p.event_type = 'rating_pending'
                      AND p.source_event_id <> %s::uuid
                      AND NOT EXISTS (
                          SELECT 1 FROM booking_events a
                          WHERE a.assignment_id = p.assignment_id
                            AND a.event_type = 'rating_applied'
                            AND a.source_event_id = p.source_event_id
                      )
                ) AS pending
                """,
                (assignment_id, parsed["source_event_id"]),
            ).fetchone()["pending"]
            total_after = (
                Decimal(str(existing_sum or 0)) + parsed["applied_delta"]
            ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            projection_status = "pending" if still_pending else "applied"
            projection_delta = None if still_pending else total_after
            self.insert_booking_event(
                connection,
                assignment_id=assignment_id,
                shift_id=str(assignment["shift_id"]),
                person_id=parsed["person_id"],
                event_type="rating_applied",
                source_event_id=parsed["source_event_id"],
                rating_event_id=parsed["rating_event_id"],
                occurred_at=parsed["occurred_at"],
                applied_delta=parsed["applied_delta"],
                metadata={"reason": parsed["reason"]},
                rating_status=projection_status,
                rating_delta=projection_delta,
            )
            metrics.record_rating_projection("applied")
            logger.info(
                "Rating projection event applied",
                extra={
                    "event_id": parsed["envelope_event_id"],
                    "assignment_id": assignment_id,
                    "shift_id": parsed["shift_id"],
                    "result": "applied",
                    "rating_event_id": parsed["rating_event_id"],
                },
            )
            return "applied"

    def record_shift_started_event(self, connection, shift_id: str, occurred_at: datetime) -> str | None:
        assignment = connection.execute(
            """
            SELECT * FROM shift_assignments
            WHERE shift_id = %s AND status = 'assigned' AND removed_at IS NULL
            ORDER BY assigned_at DESC, id DESC
            LIMIT 1
            FOR UPDATE
            """,
            (shift_id,),
        ).fetchone()
        if assignment is None:
            return None
        assignment = normalize_row(assignment)
        person_id, _performer = self._assignment_person(connection, {"id": shift_id}, assignment)
        return self.insert_timeline_event(
            connection,
            assignment_id=assignment["id"],
            shift_id=assignment["shift_id"],
            person_id=person_id,
            event_type="started",
            occurred_at=occurred_at,
            metadata={},
        )

    def create_campaign(self, campaign: dict[str, Any], offers: list[dict[str, Any]]) -> list[dict[str, Any]]:
        with self.connection() as connection:
            return self.create_campaign_tx(connection, campaign, offers)

    def create_campaign_tx(
        self,
        connection,
        campaign: dict[str, Any],
        offers: list[dict[str, Any]],
        delivery_events: list[dict[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        connection.execute(
            """
            INSERT INTO offer_campaigns (id, shift_id, status, created_by_user_id, created_by_person_id, created_by_display_name, created_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (
                campaign["id"], campaign["shift_id"], campaign["status"], campaign.get("created_by_user_id"),
                campaign.get("created_by_person_id"), campaign.get("created_by_display_name"), campaign["created_at"],
            ),
        )
        result = []
        for offer in offers:
            row = connection.execute(
                """
                INSERT INTO shift_offers
                    (id, campaign_id, shift_id, performer_id, status, token_hash,
                     expires_at, sent_at, responded_at, version,
                     delivery_url_encrypted, notification_requested_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING *
                """,
                (
                    offer["id"], offer["campaign_id"], offer["shift_id"], offer["performer_id"],
                    offer["status"], offer["token_hash"], offer["expires_at"], offer["sent_at"],
                    offer.get("responded_at"), int(offer.get("version") or 0),
                    offer.get("delivery_url_encrypted"), offer.get("notification_requested_at"),
                ),
            ).fetchone()
            result.append(normalize_row(row))
        if delivery_events:
            sorted_events = sorted(delivery_events, key=lambda item: (item["topic"], str(item["aggregate_id"])))
            for event in sorted_events:
                version = int(event.get("aggregate_version") or 1)
                outbox_module.initialize_aggregate_version(
                    connection,
                    topic=event["topic"],
                    aggregate_type=event["aggregate_type"],
                    aggregate_id=str(event["aggregate_id"]),
                    version=version,
                )
            for event in sorted_events:
                outbox_module.insert_event(
                    connection,
                    event_type=event["event_type"],
                    topic=event["topic"],
                    aggregate_type=event["aggregate_type"],
                    aggregate_id=str(event["aggregate_id"]),
                    aggregate_version=int(event.get("aggregate_version") or 1),
                    payload=event["payload"],
                    person_id=event.get("person_id"),
                    assignment_id=event.get("assignment_id"),
                    occurred_at=event.get("occurred_at"),
                )
        return result  # type: ignore[return-value]

    def get_offer_by_token_hash(self, token_hash: str, connection=None, for_update: bool = False) -> dict[str, Any] | None:
        query = "SELECT * FROM shift_offers WHERE token_hash = %s"
        if for_update:
            query += " FOR UPDATE"
        if connection is not None:
            return normalize_row(connection.execute(query, (token_hash,)).fetchone())
        with self.connection() as db:
            return normalize_row(db.execute(query, (token_hash,)).fetchone())

    def get_offer_context(self, token_hash: str) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]] | None:
        with self.connection() as connection:
            offer = connection.execute("SELECT * FROM shift_offers WHERE token_hash = %s", (token_hash,)).fetchone()
            if offer is None:
                return None
            shift = connection.execute("SELECT * FROM shifts WHERE id = %s", (offer["shift_id"],)).fetchone()
            performer = connection.execute("SELECT * FROM performers WHERE id = %s", (offer["performer_id"],)).fetchone()
            if shift is None or performer is None:
                return None
            return normalize_row(offer), normalize_row(shift), normalize_row(performer)  # type: ignore[return-value]

    def mark_offer_viewed(self, token_hash: str, view: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
        with self.connection() as connection:
            offer = self.get_offer_by_token_hash(token_hash, connection=connection, for_update=True)
            if offer is None:
                raise KeyError("offer_token_not_found")
            connection.execute(
                """
                INSERT INTO shift_offer_views (id, offer_id, viewed_at, ip_address, user_agent, correlation_id)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (view["id"], offer["id"], view["viewed_at"], view["ip_address"], view["user_agent"], view["correlation_id"]),
            )
            if offer["status"] == "sent":
                viewed_at = view["viewed_at"]
                connection.execute(
                    """
                    UPDATE shift_offers
                    SET status = 'viewed', responded_at = COALESCE(responded_at, %s)
                    WHERE id = %s
                    """,
                    (viewed_at, offer["id"]),
                )
                performer = connection.execute(
                    "SELECT person_id FROM performers WHERE id = %s", (offer["performer_id"],)
                ).fetchone()
                self._emit_events(connection, [{
                    "topic": outbox_module.TOPIC_OFFER,
                    "aggregate_type": "offer",
                    "aggregate_id": str(offer["id"]),
                    "event_type": "operations.offer.viewed",
                    "payload": {
                        "offer_id": str(offer["id"]),
                        "shift_id": str(offer["shift_id"]),
                        "performer_id": str(offer["performer_id"]),
                        "responded_at": utc_iso(viewed_at),
                    },
                    "person_id": int(performer["person_id"]) if performer else None,
                    "assignment_id": None,
                    "occurred_at": viewed_at,
                    "current_version": offer.get("version"),
                    "mirror": "offer",
                }])
                offer = self.get_offer_by_token_hash(token_hash, connection=connection)
            shift = self.get_shift(offer["shift_id"], connection=connection)
            return offer, shift  # type: ignore[return-value]

    def accept_offer(self, token_hash: str, assignment: dict[str, Any] | None = None, history: dict[str, Any] | None = None) -> dict[str, Any]:
        context: dict[str, Any] = {}
        if assignment:
            context["assignment_id"] = assignment.get("id")
            context["reason"] = assignment.get("reason") or "first accepted wins"
        if history:
            context["correlation_id"] = history.get("correlation_id")
        try:
            return self.assign_shift(
                None,
                source="offer",
                token_hash=token_hash,
                request_context=context,
            )
        except BookingError as exc:
            try:
                with self.connection() as connection:
                    offer = self.get_offer_by_token_hash(token_hash, connection=connection)
                    shift = self.get_shift(offer["shift_id"], connection=connection) if offer else None
            except Exception:
                offer = None
                shift = None
            return {
                "conflict": True,
                "reason": exc.code,
                "offer": offer,
                "shift": shift,
                "error": exc,
            }

    def _enqueue_assignment_fact(self, connection, shift: dict[str, Any], assignment: dict[str, Any], performer: dict[str, Any]) -> None:
        from app.funnel_outbox import FACT_ASSIGNED, enqueue_fact

        person_id = shift.get("assigned_performer_person_id") or performer.get("person_id")
        if person_id is None:
            logger.warning(
                "Funnel assignment fact skipped: person_id is missing",
                extra={
                    "assignment_id": assignment.get("id"),
                    "shift_id": shift.get("id"),
                    "error_code": "funnel_fact_missing_person",
                },
            )
            return
        enqueue_fact(
            connection,
            event_type=FACT_ASSIGNED,
            person_id=int(person_id),
            assignment_id=assignment["id"],
            occurred_at=assignment["assigned_at"],
            payload={
                "person_id": str(person_id),
                "performer_id": assignment["performer_id"],
                "shift_id": assignment["shift_id"],
                "assignment_id": assignment["id"],
                "engagement_type": assignment.get("engagement_type"),
                "assigned_at": utc_iso(assignment["assigned_at"]),
            },
        )

    @staticmethod
    def calculate_pay_total(rate: Decimal | None, unit: str | None, starts_at: datetime, ends_at: datetime) -> Decimal | None:
        if rate is None:
            return None
        rate_decimal = Decimal(str(rate)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        if (unit or "shift") == "shift":
            return rate_decimal
        start = starts_at if starts_at.tzinfo else starts_at.replace(tzinfo=timezone.utc)
        end = ends_at if ends_at.tzinfo else ends_at.replace(tzinfo=timezone.utc)
        delta = end.astimezone(timezone.utc) - start.astimezone(timezone.utc)
        seconds = Decimal(delta.days * 86400 + delta.seconds) + Decimal(delta.microseconds) / Decimal(1_000_000)
        hours = seconds / Decimal(3600)
        return (rate_decimal * hours).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    def _emit_events(self, connection, events: list[dict[str, Any]]) -> dict[tuple[str, str, str], int]:
        """Allocate aggregate versions in lock order, mirror versions and insert outbox rows."""
        requests = [
            {
                "topic": event["topic"],
                "aggregate_type": event["aggregate_type"],
                "aggregate_id": str(event["aggregate_id"]),
                "current_version": event.get("current_version"),
            }
            for event in events
        ]
        versions_list = outbox_module.allocate_event_versions(connection, requests)
        versions: dict[tuple[str, str, str], int] = {}
        for event, version in zip(events, versions_list):
            key = (event["topic"], event["aggregate_type"], str(event["aggregate_id"]))
            event["aggregate_version"] = version
            versions[key] = version
            mirror = event.get("mirror")
            if mirror == "offer":
                connection.execute(
                    "UPDATE shift_offers SET version = %s WHERE id = %s",
                    (version, str(event["aggregate_id"])),
                )
            elif mirror == "shift":
                connection.execute(
                    "UPDATE shifts SET version = %s WHERE id = %s",
                    (version, str(event["aggregate_id"])),
                )
        for event in events:
            outbox_module.insert_event(
                connection,
                event_type=event["event_type"],
                topic=event["topic"],
                aggregate_type=event["aggregate_type"],
                aggregate_id=str(event["aggregate_id"]),
                aggregate_version=int(event["aggregate_version"]),
                payload=event["payload"],
                person_id=event.get("person_id"),
                assignment_id=event.get("assignment_id"),
                occurred_at=event.get("occurred_at"),
                event_id=event.get("event_id"),
                include_version_in_envelope=event.get("include_version_in_envelope", True),
            )
        return versions

    def _assignment_person(self, connection, shift: dict[str, Any], assignment: dict[str, Any]) -> tuple[int | None, dict[str, Any] | None]:
        person_id = shift.get("assigned_performer_person_id")
        performer = connection.execute(
            "SELECT * FROM performers WHERE id = %s",
            (assignment["performer_id"],),
        ).fetchone()
        if person_id is None and performer is not None:
            person_id = performer.get("person_id")
        return (int(person_id) if person_id is not None else None, performer)

    def upsert_payable(
        self,
        connection,
        shift: dict[str, Any],
        assignment: dict[str, Any],
        *,
        reason: str,
        status: str = "owed",
        now: datetime | None = None,
    ) -> dict[str, Any] | None:
        person_id, _performer = self._assignment_person(connection, shift, assignment)
        if person_id is None:
            logger.warning(
                "Payable skipped: person_id is missing",
                extra={"assignment_id": assignment.get("id"), "shift_id": shift.get("id"), "error_code": "payable_missing_person"},
            )
            return None
        amount = assignment.get("pay_total")
        if amount is None:
            amount = self.calculate_pay_total(
                shift.get("pay_rate"),
                assignment.get("pay_unit") or shift.get("pay_unit"),
                assignment.get("starts_at") or shift["starts_at"],
                assignment.get("ends_at") or shift["ends_at"],
            )
        if amount is None:
            amount = Decimal("0.00")
        amount = Decimal(str(amount)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        currency = (assignment.get("pay_currency") or shift.get("pay_currency") or "RUB")
        if isinstance(currency, str):
            currency = currency.strip() or "RUB"
        timestamp = now or utcnow()
        row = connection.execute(
            """
            INSERT INTO performer_payables
                (id, assignment_id, shift_id, person_id, performer_id, client_id,
                 amount, currency, status, reason, created_at, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (assignment_id) DO UPDATE
            SET amount = CASE WHEN performer_payables.status = 'paid' THEN performer_payables.amount ELSE EXCLUDED.amount END,
                currency = EXCLUDED.currency,
                status = CASE WHEN performer_payables.status = 'paid' THEN 'paid' ELSE EXCLUDED.status END,
                reason = CASE WHEN performer_payables.status = 'paid' THEN performer_payables.reason ELSE EXCLUDED.reason END,
                updated_at = EXCLUDED.updated_at
            RETURNING *
            """,
            (
                str(uuid4()), assignment["id"], shift["id"], person_id, assignment["performer_id"],
                shift["client_id"], amount, currency, status, reason, timestamp, timestamp,
            ),
        ).fetchone()
        if row is not None and status == "owed" and row.get("status") == "owed":
            metrics.record_payable_owed(reason)
        return normalize_row(row)

    def cancel_payable(self, connection, assignment_id: str, now: datetime | None = None) -> dict[str, Any] | None:
        row = connection.execute(
            """
            UPDATE performer_payables
            SET status = 'cancelled', updated_at = %s
            WHERE assignment_id = %s AND status <> 'paid'
            RETURNING *
            """,
            (now or utcnow(), assignment_id),
        ).fetchone()
        if row is not None:
            metrics.record_payable_cancelled()
        return normalize_row(row)

    def prepare_shift_completion(
        self,
        connection,
        shift: dict[str, Any],
        occurred_at: datetime,
        *,
        completion_basis: str | None = None,
    ) -> dict[str, Any] | None:
        """Complete assignment, create payable and return funnel fact arguments."""
        from app.funnel_outbox import FACT_COMPLETED

        if not shift.get("assigned_performer_id"):
            return None
        assignment = connection.execute(
            """
            SELECT * FROM shift_assignments
            WHERE shift_id = %s AND status IN ('assigned', 'completed') AND removed_at IS NULL
            ORDER BY (status = 'assigned') DESC, assigned_at DESC, id
            LIMIT 1
            FOR UPDATE
            """,
            (shift["id"],),
        ).fetchone()
        if assignment is None:
            return None
        assignment = normalize_row(assignment)
        person_id, _performer = self._assignment_person(connection, shift, assignment)
        if assignment.get("completed_at") is not None:
            completed_at = assignment["completed_at"]
            self.insert_timeline_event(
                connection,
                assignment_id=assignment["id"],
                shift_id=assignment["shift_id"],
                person_id=person_id,
                event_type="completed",
                occurred_at=completed_at,
                metadata={},
            )
            existing_funnel = connection.execute(
                """
                SELECT 1 FROM operations_outbox
                WHERE topic = 'operations.performer.v1' AND event_type = %s AND assignment_id = %s
                LIMIT 1
                """,
                (FACT_COMPLETED, assignment["id"]),
            ).fetchone()
            if existing_funnel is not None:
                return None
        else:
            completed_at = occurred_at
            connection.execute(
                """
                UPDATE shift_assignments
                SET status = 'completed', completed_at = %s, removed_at = NULL
                WHERE id = %s
                """,
                (completed_at, assignment["id"]),
            )
            assignment["status"] = "completed"
            assignment["completed_at"] = completed_at
            self.insert_timeline_event(
                connection,
                assignment_id=assignment["id"],
                shift_id=assignment["shift_id"],
                person_id=person_id,
                event_type="completed",
                occurred_at=completed_at,
                metadata={},
            )
        self.upsert_payable(
            connection,
            shift,
            assignment,
            reason="client_timesheet_missing" if completion_basis == "client_timesheet_missing" else "shift_completed",
            status="owed",
            now=occurred_at,
        )
        if person_id is None:
            logger.warning(
                "Funnel completion fact skipped: person_id is missing",
                extra={
                    "assignment_id": assignment["id"],
                    "shift_id": shift["id"],
                    "error_code": "funnel_fact_missing_person",
                },
            )
            return None
        timesheets = connection.execute(
            """
            SELECT id, performer_id, work_date, hours
            FROM timesheets
            WHERE shift_id = %s AND performer_id = %s
            ORDER BY work_date, id
            """,
            (shift["id"], assignment["performer_id"]),
        ).fetchall()
        total_hours = sum(float(row["hours"]) for row in timesheets)
        payload: dict[str, Any] = {
            "person_id": str(person_id),
            "performer_id": assignment["performer_id"],
            "shift_id": assignment["shift_id"],
            "assignment_id": assignment["id"],
            "engagement_type": assignment["engagement_type"],
            "completed_at": utc_iso(completed_at),
            "hours": total_hours,
            "timesheets": [
                {
                    "id": row["id"],
                    "performer_id": row["performer_id"],
                    "work_date": row["work_date"].isoformat(),
                    "hours": float(row["hours"]),
                }
                for row in timesheets
            ],
        }
        if completion_basis == "client_timesheet_missing":
            payload["completion_basis"] = "client_timesheet_missing"
            payload["close_reason"] = "failed"
            payload["failure_reason"] = "client_timesheet_missing"
        return {
            "event_type": FACT_COMPLETED,
            "person_id": int(person_id),
            "assignment_id": assignment["id"],
            "occurred_at": completed_at,
            "payload": payload,
            "performer_id": assignment["performer_id"],
            "shift_id": assignment["shift_id"],
            "completion_basis": completion_basis,
        }

    def decline_offer(self, token_hash: str) -> tuple[dict[str, Any], dict[str, Any], bool]:
        with self.connection() as connection:
            offer = self.get_offer_by_token_hash(token_hash, connection=connection, for_update=True)
            if offer is None:
                raise KeyError("offer_token_not_found")
            changed = False
            if offer["status"] in {"sent", "viewed"}:
                now = utcnow()
                updated = normalize_row(connection.execute(
                    "UPDATE shift_offers SET status = 'declined', responded_at = %s WHERE id = %s RETURNING *",
                    (now, offer["id"]),
                ).fetchone())
                performer = connection.execute(
                    "SELECT person_id FROM performers WHERE id = %s", (offer["performer_id"],)
                ).fetchone()
                self._emit_events(connection, [{
                    "topic": outbox_module.TOPIC_OFFER,
                    "aggregate_type": "offer",
                    "aggregate_id": str(offer["id"]),
                    "event_type": "operations.offer.declined",
                    "payload": {
                        "offer_id": str(offer["id"]),
                        "shift_id": str(offer["shift_id"]),
                        "performer_id": str(offer["performer_id"]),
                        "responded_at": utc_iso(now),
                    },
                    "person_id": int(performer["person_id"]) if performer else None,
                    "assignment_id": None,
                    "occurred_at": now,
                    "current_version": offer.get("version"),
                    "mirror": "offer",
                }])
                offer = self.get_offer_by_token_hash(token_hash, connection=connection)
                changed = True
                del updated
            shift = self.get_shift(offer["shift_id"], connection=connection)
            return offer, shift, changed  # type: ignore[return-value]

    def create_timesheet(self, item: dict[str, Any]) -> dict[str, Any]:
        with self.connection() as connection:
            row = connection.execute(
                """
                INSERT INTO timesheets (id, performer_id, shift_id, work_date, hours, status, created_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                RETURNING *
                """,
                (item["id"], item["performer_id"], item["shift_id"], item["work_date"], item["hours"], item["status"], item["created_at"]),
            ).fetchone()
            return normalize_row(row)  # type: ignore[return-value]

    def list_shifts(self, starts_at_from: datetime, starts_at_to: datetime) -> list[dict[str, Any]]:
        with self.connection() as connection:
            rows = connection.execute(
                """
                SELECT s.id, s.client_id, s.starts_at, s.ends_at, s.status, s.location,
                       s.assigned_performer_id, s.close_reason, s.failure_reason,
                       s.created_at, s.updated_at,
                       p.person_id AS assigned_person_id,
                       p.display_name AS assigned_display_name,
                       pp.id AS payable_id,
                       pp.amount AS payable_amount,
                       pp.currency AS payable_currency,
                       pp.status AS payable_status,
                       pp.reason AS payable_reason
                FROM shifts s
                LEFT JOIN performers p ON p.id = s.assigned_performer_id
                LEFT JOIN LATERAL (
                    SELECT p2.id, p2.amount, p2.currency, p2.status, p2.reason
                    FROM shift_assignments sa2
                    JOIN performer_payables p2 ON p2.assignment_id = sa2.id
                    WHERE sa2.shift_id = s.id
                      AND sa2.performer_id = s.assigned_performer_id
                    ORDER BY (sa2.removed_at IS NULL) DESC, sa2.assigned_at DESC, sa2.id DESC
                    LIMIT 1
                ) pp ON TRUE
                WHERE s.starts_at >= %s AND s.starts_at <= %s
                ORDER BY s.starts_at, s.id
                """,
                (starts_at_from, starts_at_to),
            ).fetchall()
            result: list[dict[str, Any]] = []
            for raw in rows:
                row = normalize_row(raw)
                assert row is not None
                if row.get("assigned_person_id") is not None:
                    row["assigned_person_id"] = str(row["assigned_person_id"])
                if row.get("payable_id") is not None:
                    row["payable_id"] = str(row["payable_id"])
                if row.get("payable_amount") is not None:
                    row["payable_amount"] = str(
                        Decimal(str(row["payable_amount"])).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                    )
                if isinstance(row.get("payable_currency"), str):
                    row["payable_currency"] = row["payable_currency"].strip()
                result.append(row)
            return result

    @staticmethod
    def reporting_period_deadline(starts_at: datetime) -> datetime:
        value = starts_at if starts_at.tzinfo else starts_at.replace(tzinfo=timezone.utc)
        value = value.astimezone(timezone.utc)
        year = value.year + (1 if value.month == 12 else 0)
        month = 1 if value.month == 12 else value.month + 1
        return datetime(year, month, 10, 23, 59, 59, 999999, tzinfo=timezone.utc)

    def auto_close_unfilled(
        self,
        close_at: datetime,
        *,
        batch_size: int = 100,
        use_lock: bool = True,
    ) -> tuple[list[str], list[dict[str, Any]]]:
        """Close reporting-period-expired shifts in short SKIP LOCKED batches."""
        lock_connection = None
        locked = False
        if use_lock:
            lock_connection = psycopg.connect(settings.database_url, row_factory=dict_row, autocommit=True)
            try:
                locked = bool(
                    lock_connection.execute(
                        "SELECT pg_try_advisory_lock(%s) AS locked",
                        (1330528566,),
                    ).fetchone()["locked"]
                )
            except Exception:
                lock_connection.close()
                raise
            if not locked:
                lock_connection.close()
                return [], []

        closed: list[str] = []
        events: list[dict[str, Any]] = []
        try:
            if use_lock:
                self.clear_expired_offer_urls(close_at)
            while True:
                with self.connection() as connection:
                    rows = connection.execute(
                        """
                        SELECT s.*
                        FROM shifts s
                        WHERE s.status IN ('A20_SOURCING', 'A30_CHOICE')
                          AND (
                              date_trunc('month', s.starts_at AT TIME ZONE 'UTC')
                              + interval '1 month' + interval '10 days' - interval '1 microsecond'
                          ) AT TIME ZONE 'UTC' < %s
                          AND NOT EXISTS (
                              SELECT 1 FROM shift_assignments sa
                              WHERE sa.shift_id = s.id AND sa.status = 'completed' AND sa.removed_at IS NULL
                          )
                          AND (
                              NOT EXISTS (
                                  SELECT 1 FROM shift_assignments sa
                                  WHERE sa.shift_id = s.id AND sa.status = 'assigned' AND sa.removed_at IS NULL
                              )
                              OR NOT EXISTS (SELECT 1 FROM timesheets t WHERE t.shift_id = s.id)
                              OR EXISTS (
                                  SELECT 1 FROM timesheets t
                                  WHERE t.shift_id = s.id
                                    AND (t.hours = 'NaN'::double precision OR t.hours <= 0 OR t.hours > 24)
                              )
                          )
                        ORDER BY s.id
                        LIMIT %s
                        FOR UPDATE SKIP LOCKED
                        """,
                        (close_at, batch_size),
                    ).fetchall()
                    if not rows:
                        break
                    for raw_shift in rows:
                        shift = normalize_row(raw_shift)
                        now = close_at
                        assignment = connection.execute(
                            """
                            SELECT * FROM shift_assignments
                            WHERE shift_id = %s AND status = 'assigned' AND removed_at IS NULL
                            ORDER BY assigned_at DESC, id
                            LIMIT 1
                            FOR UPDATE
                            """,
                            (shift["id"],),
                        ).fetchone()
                        assignment = normalize_row(assignment)
                        if assignment is not None:
                            counts = connection.execute(
                                """
                                SELECT count(*) AS total,
                                       count(*) FILTER (
                                           WHERE t.hours = 'NaN'::double precision OR t.hours <= 0 OR t.hours > 24
                                       ) AS invalid
                                FROM timesheets t
                                WHERE t.shift_id = %s
                                """,
                                (shift["id"],),
                            ).fetchone()
                            total_timesheets = int(counts["total"])
                            invalid_timesheets = int(counts["invalid"])
                            if total_timesheets > 0 and invalid_timesheets == 0:
                                continue
                            from_status = shift["status"]
                            if total_timesheets == 0:
                                updated_shift = dict(shift)
                                updated_shift.update({
                                    "status": "A80_CLOSED",
                                    "close_reason": "failed",
                                    "failure_reason": "client_timesheet_missing",
                                    "auto_closed": True,
                                    "auto_close_reason": "client_timesheet_missing",
                                    "rating_effect": "completed",
                                    "verification_required": False,
                                    "verification_reason": None,
                                    "updated_at": now,
                                })
                                fact = self.prepare_shift_completion(
                                    connection,
                                    updated_shift,
                                    shift["ends_at"],
                                    completion_basis="client_timesheet_missing",
                                )
                                shift_events: list[dict[str, Any]] = []
                                completed_event_id: str | None = None
                                if fact is not None:
                                    person_id = fact["person_id"]
                                    assignment_id = fact["assignment_id"]
                                    completed_event_id = str(uuid4())
                                    shift_events.append({
                                        "topic": outbox_module.TOPIC_SHIFT,
                                        "aggregate_type": "shift",
                                        "aggregate_id": shift["id"],
                                        "event_type": "operations.shift.completed",
                                        "event_id": completed_event_id,
                                        "payload": {
                                            "assignment_id": assignment_id,
                                            "person_id": person_id,
                                            "performer_id": fact["performer_id"],
                                            "shift_id": shift["id"],
                                            "completed_at": utc_iso(shift["ends_at"]),
                                            "completion_basis": "client_timesheet_missing",
                                            "close_reason": "failed",
                                            "failure_reason": "client_timesheet_missing",
                                        },
                                        "person_id": person_id,
                                        "assignment_id": assignment_id,
                                        "occurred_at": now,
                                        "current_version": shift.get("version"),
                                        "mirror": "shift",
                                    })
                                    shift_events.append({
                                        "topic": outbox_module.TOPIC_PERFORMER,
                                        "aggregate_type": "performer",
                                        "aggregate_id": str(person_id),
                                        "event_type": "operations.shift.completed",
                                        "payload": fact["payload"],
                                        "person_id": person_id,
                                        "assignment_id": assignment_id,
                                        "occurred_at": now,
                                    })
                                versions = self._emit_events(connection, shift_events) if shift_events else {}
                                if fact is not None and completed_event_id is not None:
                                    self.insert_rating_pending_event(
                                        connection,
                                        assignment_id=fact["assignment_id"],
                                        shift_id=shift["id"],
                                        person_id=fact["person_id"],
                                        source_event_id=completed_event_id,
                                        occurred_at=fact["occurred_at"],
                                        reason="completed",
                                    )
                                shift_version = versions.get(
                                    (outbox_module.TOPIC_SHIFT, "shift", shift["id"]),
                                    int(shift.get("version") or 0),
                                )
                                updated = self.update_shift(
                                    connection,
                                    updated_shift,
                                    explicit_version=shift_version if shift_events else None,
                                    bump_version=not bool(shift_events),
                                )
                                history = {
                                    "id": str(uuid4()), "shift_id": shift["id"], "from_status": from_status,
                                    "to_status": "A80_CLOSED",
                                    "transition_code": f"{from_status}->A80_CLOSED",
                                    "reason": "client_timesheet_missing", "actor_user_id": None,
                                    "occurred_at": now, "correlation_id": str(uuid4()),
                                    "metadata": {"auto_closed": True},
                                }
                                self.insert_history(connection, history)
                                metrics.record_absence_close("client_timesheet_missing")
                                reason = "client_timesheet_missing"
                            else:
                                updated_shift = dict(shift)
                                updated_shift.update({
                                    "status": "A80_CLOSED",
                                    "close_reason": "failed",
                                    "failure_reason": "timesheet_invalid",
                                    "auto_closed": True,
                                    "auto_close_reason": "timesheet_invalid",
                                    "rating_effect": "none",
                                    "verification_required": True,
                                    "verification_reason": "timesheet_invalid",
                                    "updated_at": now,
                                })
                                updated = self.update_shift(connection, updated_shift)
                                history = {
                                    "id": str(uuid4()), "shift_id": shift["id"], "from_status": from_status,
                                    "to_status": "A80_CLOSED",
                                    "transition_code": f"{from_status}->A80_CLOSED",
                                    "reason": "timesheet_invalid", "actor_user_id": None,
                                    "occurred_at": now, "correlation_id": str(uuid4()),
                                    "metadata": {"auto_closed": True},
                                }
                                self.insert_history(connection, history)
                                metrics.record_absence_close("timesheet_invalid")
                                reason = "timesheet_invalid"
                        else:
                            from_status = shift["status"]
                            updated_shift = dict(shift)
                            updated_shift.update({
                                "status": "A80_CLOSED",
                                "close_reason": "failed",
                                "failure_reason": "no_performer_found",
                                "auto_closed": True,
                                "auto_close_reason": "reporting_period_expired",
                                "rating_effect": "none",
                                "verification_required": False,
                                "verification_reason": None,
                                "updated_at": now,
                            })
                            updated = self.update_shift(connection, updated_shift)
                            history = {
                                "id": str(uuid4()), "shift_id": shift["id"], "from_status": from_status,
                                "to_status": "A80_CLOSED",
                                "transition_code": f"{from_status}->A80_CLOSED",
                                "reason": "reporting_period_expired", "actor_user_id": None,
                                "occurred_at": now, "correlation_id": str(uuid4()), "metadata": {},
                            }
                            self.insert_history(connection, history)
                            metrics.record_absence_close("no_performer_found")
                            reason = "no_performer_found"
                        closed.append(shift["id"])
                        events.append({
                            "shift": normalize_row(updated),
                            "history": history,
                            "reason": reason,
                        })
        finally:
            if lock_connection is not None:
                try:
                    if locked:
                        lock_connection.execute("SELECT pg_advisory_unlock(%s)", (1330528566,))
                finally:
                    lock_connection.close()
        return closed, events

    # ------------------------------------------------------------------
    # Idempotency
    # ------------------------------------------------------------------
    def _get_setting_conn(self, connection, key: str, default: Any = None) -> Any:
        row = connection.execute("SELECT value FROM ops_settings WHERE key = %s", (key,)).fetchone()
        return row["value"] if row is not None else default

    def _parse_idempotency_row(self, row: dict[str, Any], request_hash: str) -> dict[str, Any]:
        if row["request_hash"] != request_hash:
            raise BookingError(409, "idempotency_key_reuse", "Idempotency-Key was used with another request body")
        if row["status"] == "completed":
            return {
                "replay": True,
                "status_code": int(row["response_status"]),
                "body": row["response_body"],
            }
        raise BookingError(409, "idempotency_in_progress", "Idempotency-Key is already being processed")

    def check_idempotency_existing(self, scope: str, key: str, request_hash: str, wait_seconds: float = 2.0) -> dict[str, Any] | None:
        from time import monotonic, sleep

        deadline = monotonic() + max(wait_seconds, 0.0)
        with self.connection() as connection:
            while True:
                row = connection.execute(
                    "SELECT * FROM api_idempotency_records WHERE scope = %s AND key = %s",
                    (scope, key),
                ).fetchone()
                row = normalize_row(row)
                if row is None:
                    return None
                if row["request_hash"] != request_hash:
                    raise BookingError(409, "idempotency_key_reuse", "Idempotency-Key was used with another request body")
                if row["status"] == "completed":
                    return {
                        "replay": True,
                        "status_code": int(row["response_status"]),
                        "body": row["response_body"],
                    }
                if monotonic() >= deadline:
                    raise BookingError(409, "idempotency_in_progress", "Idempotency-Key is already being processed")
                sleep(0.05)

    def run_idempotent_tx(
        self,
        scope: str,
        key: str,
        request_hash: str,
        operation: Any,
    ) -> dict[str, Any]:
        from time import monotonic, sleep

        started = monotonic()
        reservation_id: str | None = None
        while reservation_id is None:
            remaining = 2.0 - (monotonic() - started)
            if remaining <= 0:
                raise BookingError(409, "idempotency_in_progress", "Idempotency-Key is already being processed")
            with self.connection() as connection:
                connection.execute(
                    "SELECT set_config('lock_timeout', %s, true)",
                    (f"{max(1, int(remaining * 1000))}ms",),
                )
                try:
                    row = connection.execute(
                        """
                        INSERT INTO api_idempotency_records
                            (id, scope, key, request_hash, status, created_at, expires_at)
                        VALUES (%s, %s, %s, %s, 'in_progress', now(), now() + interval '24 hours')
                        ON CONFLICT (scope, key) DO NOTHING
                        RETURNING id
                        """,
                        (str(uuid4()), scope, key, request_hash),
                    ).fetchone()
                except LockNotAvailable:
                    connection.rollback()
                    row = None
                else:
                    if row is None:
                        connection.rollback()
                if row is not None:
                    reservation_id = str(row["id"])
            if reservation_id is not None:
                break
            remaining = max(0.0, 2.0 - (monotonic() - started))
            existing = self.check_idempotency_existing(scope, key, request_hash, wait_seconds=remaining)
            if existing is not None:
                return existing
            if remaining <= 0.0:
                raise BookingError(409, "idempotency_in_progress", "Idempotency-Key is already being processed")
            sleep(0.05)

        try:
            with self.connection() as connection:
                status_code, body = operation(connection)
                updated = connection.execute(
                    """
                    UPDATE api_idempotency_records
                    SET status = 'completed', response_status = %s, response_body = %s
                    WHERE id = %s AND status = 'in_progress'
                    RETURNING id
                    """,
                    (int(status_code), json_value(body), reservation_id),
                ).fetchone()
                if updated is None:
                    raise RuntimeError("Idempotency reservation is no longer active")
                return {"replay": False, "status_code": int(status_code), "body": body}
        except Exception:
            try:
                with self.connection() as connection:
                    connection.execute(
                        "DELETE FROM api_idempotency_records WHERE id = %s AND status = 'in_progress'",
                        (reservation_id,),
                    )
            except Exception:
                logger.exception(
                    "Failed to release idempotency reservation",
                    extra={"scope": scope, "error_code": "idempotency_release_failed"},
                )
            raise

    # ------------------------------------------------------------------
    # Unified assign_shift
    # ------------------------------------------------------------------
    def _check_performer_service(self, person_id: int) -> None:
        try:
            state = booking_state_module.get_booking_state(person_id)
        except PerformerBookingProfileNotFound:
            raise BookingError(
                409,
                "performer_profile_sync_pending",
                "Performer profile projection is not ready",
            ) from None
        except PerformerBookingServiceUnavailable:
            raise BookingError(
                503,
                "performer_service_unavailable",
                "OMS2 booking-state service is unavailable",
            ) from None
        if bool(state.get("booking_blocked")):
            raise BookingError(
                403,
                "performer_blocked",
                "Performer is blocked from booking",
                rating=state.get("rating"),
                block_reason=state.get("block_reason"),
            )

    def assign_shift(
        self,
        shift_id: str | None,
        performer_id: str | None = None,
        source: str = "catalog",
        offer_id: str | None = None,
        request_context: dict[str, Any] | None = None,
        *,
        person_id: int | None = None,
        token_hash: str | None = None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        moment = now or utcnow()
        context = dict(request_context or {})
        if source == "offer" and (shift_id is None or performer_id is None or offer_id is None or token_hash):
            with self.connection() as connection:
                if token_hash:
                    offer_row = connection.execute(
                        "SELECT * FROM shift_offers WHERE token_hash = %s", (token_hash,)
                    ).fetchone()
                    if offer_row is None:
                        raise BookingError(404, "offer_token_not_found", "Offer token was not found")
                elif offer_id:
                    offer_row = connection.execute(
                        "SELECT * FROM shift_offers WHERE id = %s", (offer_id,)
                    ).fetchone()
                    if offer_row is None:
                        raise BookingError(404, "offer_not_found", "Offer was not found")
                else:
                    offer_row = None
                if offer_row is not None:
                    shift_id = str(offer_row["shift_id"])
                    performer_id = str(offer_row["performer_id"])
                    offer_id = str(offer_row["id"])

        performer = None
        if person_id is None:
            if performer_id is None:
                raise BookingError(403, "performer_account_not_linked", "Performer account is not linked to person_id")
            with self.connection() as connection:
                performer_row = connection.execute(
                    "SELECT * FROM performers WHERE id = %s AND merged_into_performer_id IS NULL",
                    (performer_id,),
                ).fetchone()
            if performer_row is None:
                raise BookingError(409, "performer_profile_sync_pending", "Performer profile projection is not ready")
            performer = normalize_row(performer_row)
            person_id = int(performer["person_id"])

        self._check_performer_service(int(person_id))

        if performer is None:
            with self.connection() as connection:
                if performer_id:
                    performer_row = connection.execute(
                        "SELECT * FROM performers WHERE id = %s AND merged_into_performer_id IS NULL",
                        (performer_id,),
                    ).fetchone()
                    if performer_row is None:
                        performer_row = connection.execute(
                            "SELECT * FROM performers WHERE person_id = %s AND merged_into_performer_id IS NULL",
                            (int(person_id),),
                        ).fetchone()
                else:
                    performer_row = connection.execute(
                        "SELECT * FROM performers WHERE person_id = %s AND merged_into_performer_id IS NULL",
                        (int(person_id),),
                    ).fetchone()
            if performer_row is None:
                raise BookingError(409, "performer_profile_sync_pending", "Performer profile projection is not ready")
            performer = normalize_row(performer_row)
        performer_id = str(performer["id"])
        if shift_id is None:
            raise BookingError(404, "shift_not_found", "Shift not found")

        with self.connection() as connection:
            return self._assign_shift_tx(
                connection,
                shift_id=str(shift_id),
                performer=performer,
                person_id=int(person_id),
                source=source,
                offer_id=offer_id,
                token_hash=token_hash,
                request_context=context,
                now=moment,
            )

    @staticmethod
    def _as_utc(value: datetime) -> datetime:
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)

    def _assign_shift_tx(
        self,
        connection,
        *,
        shift_id: str,
        performer: dict[str, Any],
        person_id: int,
        source: str,
        offer_id: str | None,
        token_hash: str | None,
        request_context: dict[str, Any],
        now: datetime,
    ) -> dict[str, Any]:
        performer_id = str(performer["id"])
        shift = self.get_shift(shift_id, for_update=True, connection=connection)
        if shift is None:
            raise BookingError(404, "shift_not_found", "Shift not found")

        if source == "catalog":
            publish_at = shift.get("publish_at")
            if publish_at is None or self._as_utc(publish_at) > now:
                raise BookingError(404, "shift_not_found", "Shift not found")
            if self._as_utc(shift["starts_at"]) <= now:
                raise BookingError(410, "shift_started", "Shift has already started")
            if shift["status"] != "A20_SOURCING":
                existing = connection.execute(
                    """
                    SELECT performer_id FROM shift_assignments
                    WHERE shift_id = %s AND status = 'assigned'
                    LIMIT 1
                    """,
                    (shift_id,),
                ).fetchone()
                if existing is not None:
                    if str(existing["performer_id"]) == performer_id:
                        metrics.record_assign_conflict("booking_already_exists")
                        raise BookingError(409, "booking_already_exists", "Performer already has an active booking for this shift")
                    metrics.record_assign_conflict("shift_already_booked")
                    raise BookingError(409, "shift_already_booked", "Shift already has an active assignment")
                raise BookingError(409, "shift_not_bookable", "Shift is not bookable")
        else:
            if shift["status"] != "A20_SOURCING":
                code = "offer_lost" if shift.get("assigned_performer_id") else "offer_unavailable"
                raise BookingError(409, code, "Offer is not available")

        eligibility = evaluate_performer_eligibility(performer, shift, now)
        if not eligibility.get("can_book"):
            raise BookingError(
                403,
                "performer_not_ready",
                "Performer is not ready for booking",
                reasons=list(eligibility.get("reasons") or []),
            )

        connection.execute(
            """
            INSERT INTO performer_booking_locks (performer_id, locked_at)
            VALUES (%s, %s)
            ON CONFLICT (performer_id) DO UPDATE SET locked_at = EXCLUDED.locked_at
            RETURNING performer_id
            """,
            (performer_id, now),
        ).fetchone()

        existing_on_shift = connection.execute(
            """
            SELECT * FROM shift_assignments
            WHERE shift_id = %s AND status = 'assigned'
            FOR UPDATE
            """,
            (shift_id,),
        ).fetchall()
        if existing_on_shift:
            if any(str(row["performer_id"]) == performer_id for row in existing_on_shift):
                metrics.record_assign_conflict("booking_already_exists")
                raise BookingError(409, "booking_already_exists", "Performer already has an active booking for this shift")
            metrics.record_assign_conflict("shift_already_booked")
            code = "offer_lost" if source == "offer" else "shift_already_booked"
            raise BookingError(409, code, "Shift already has an active assignment")

        starts_at = self._as_utc(shift["starts_at"])
        ends_at = self._as_utc(shift["ends_at"])
        overlap = connection.execute(
            """
            SELECT id FROM shift_assignments
            WHERE performer_id = %s AND status = 'assigned'
              AND starts_at < %s AND ends_at > %s
            LIMIT 1
            FOR UPDATE
            """,
            (performer_id, ends_at, starts_at),
        ).fetchone()
        if overlap is not None:
            metrics.record_assign_conflict("booking_overlap")
            raise BookingError(409, "booking_overlap", "Performer already has an overlapping booking")

        winning_offer: dict[str, Any] | None = None
        if source == "offer":
            if token_hash:
                offer_row = connection.execute(
                    "SELECT * FROM shift_offers WHERE token_hash = %s FOR UPDATE", (token_hash,)
                ).fetchone()
            else:
                offer_row = connection.execute(
                    "SELECT * FROM shift_offers WHERE id = %s FOR UPDATE", (offer_id,)
                ).fetchone()
            if offer_row is None:
                raise BookingError(404, "offer_token_not_found" if token_hash else "offer_not_found")
            offer_row = normalize_row(offer_row)
            if str(offer_row["shift_id"]) != shift_id or str(offer_row["performer_id"]) != performer_id:
                raise BookingError(409, "offer_unavailable", "Offer does not match this booking")
            if offer_row["status"] == "lost":
                metrics.record_assign_conflict("offer_lost")
                raise BookingError(409, "offer_lost", "Offer has already been lost")
            if offer_row["status"] == "expired" or now >= self._as_utc(offer_row["expires_at"]):
                raise BookingError(409, "token_expired", "Offer token has expired")
            if offer_row["status"] not in {"sent", "viewed"}:
                raise BookingError(409, "offer_unavailable", "Offer is not available")
            winning_offer = offer_row
            offer_id = str(offer_row["id"])
        else:
            winning_row = connection.execute(
                """
                SELECT * FROM shift_offers
                WHERE shift_id = %s AND performer_id = %s
                  AND status IN ('sent', 'viewed')
                  AND expires_at > %s
                ORDER BY expires_at DESC, id DESC
                LIMIT 1
                FOR UPDATE
                """,
                (shift_id, performer_id, now),
            ).fetchone()
            if winning_row is not None:
                winning_offer = normalize_row(winning_row)
                source = "offer"
                offer_id = str(winning_offer["id"])
            else:
                source = "catalog"
                offer_id = None

        all_active_offers = [
            normalize_row(row)
            for row in connection.execute(
                """
                SELECT * FROM shift_offers
                WHERE shift_id = %s AND status IN ('sent', 'viewed')
                ORDER BY id
                FOR UPDATE
                """,
                (shift_id,),
            ).fetchall()
        ]
        lost_offers = [
            offer for offer in all_active_offers
            if winning_offer is None or str(offer["id"]) != str(winning_offer["id"])
        ]
        if winning_offer is not None:
            for offer in all_active_offers:
                if str(offer["id"]) == str(winning_offer["id"]):
                    winning_offer = offer

        pay_rate = shift.get("pay_rate")
        pay_unit = shift.get("pay_unit") or "shift"
        pay_currency = shift.get("pay_currency") or "RUB"
        if isinstance(pay_currency, str):
            pay_currency = pay_currency.strip() or "RUB"
        pay_total = self.calculate_pay_total(pay_rate, pay_unit, starts_at, ends_at)
        assignment_id = str(request_context.get("assignment_id") or uuid4())
        assigned_at = now
        try:
            assignment_row = connection.execute(
                """
                INSERT INTO shift_assignments
                    (id, shift_id, performer_id, offer_id, status, assigned_at, removed_at,
                     reason, engagement_type, source, starts_at, ends_at,
                     pay_rate, pay_currency, pay_unit, pay_total, completed_at)
                VALUES (%s, %s, %s, %s, 'assigned', %s, NULL, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL)
                RETURNING *
                """,
                (
                    assignment_id, shift_id, performer_id, offer_id, assigned_at,
                    request_context.get("reason"), performer.get("engagement_type"),
                    source, starts_at, ends_at, pay_rate, pay_currency, pay_unit, pay_total,
                ),
            ).fetchone()
        except ExclusionViolation as exc:
            metrics.record_assign_conflict("booking_overlap")
            raise BookingError(409, "booking_overlap", "Performer already has an overlapping booking") from exc
        except UniqueViolation as exc:
            constraint_name = (exc.diag.constraint_name or "") if exc.diag else ""
            if "no_overlap" in constraint_name:
                metrics.record_assign_conflict("booking_overlap")
                raise BookingError(409, "booking_overlap", "Performer already has an overlapping booking") from exc
            if "performer_shift" in constraint_name or "offer_assignment" in constraint_name:
                code = "offer_lost" if "offer_assignment" in constraint_name and source == "offer" else "booking_already_exists"
                metrics.record_assign_conflict(code)
                raise BookingError(409, code, "Booking already exists") from exc
            code = "offer_lost" if source == "offer" else "shift_already_booked"
            metrics.record_assign_conflict(code)
            raise BookingError(409, code, "Shift already has an active assignment") from exc

        assignment = normalize_row(assignment_row)
        self.insert_timeline_event(
            connection,
            assignment_id=assignment["id"],
            shift_id=shift_id,
            person_id=person_id,
            event_type="booked",
            occurred_at=assigned_at,
            metadata={"source": source},
        )
        # Update offer states and close the active campaign in the same transaction.
        performer_ids = {str(offer["performer_id"]) for offer in all_active_offers}
        if winning_offer is not None:
            performer_ids.add(str(winning_offer["performer_id"]))
        person_map: dict[str, int] = {}
        if performer_ids:
            for row in connection.execute(
                "SELECT id, person_id FROM performers WHERE id = ANY(%s)", (list(performer_ids),)
            ).fetchall():
                person_map[str(row["id"])] = int(row["person_id"])
        for offer in lost_offers:
            connection.execute(
                "UPDATE shift_offers SET status = 'lost', responded_at = %s WHERE id = %s",
                (now, offer["id"]),
            )
            offer["status"] = "lost"
            offer["responded_at"] = now
        if winning_offer is not None:
            connection.execute(
                "UPDATE shift_offers SET status = 'won', responded_at = %s WHERE id = %s",
                (now, winning_offer["id"]),
            )
            winning_offer["status"] = "won"
            winning_offer["responded_at"] = now
        closed_campaigns = connection.execute(
            """
            UPDATE offer_campaigns SET status = 'closed'
            WHERE shift_id = %s AND status = 'sent'
            RETURNING *
            """,
            (shift_id,),
        ).fetchall()

        outbox_events: list[dict[str, Any]] = []
        for offer in lost_offers:
            outbox_events.append({
                "topic": outbox_module.TOPIC_OFFER,
                "aggregate_type": "offer",
                "aggregate_id": str(offer["id"]),
                "event_type": "operations.offer.lost",
                "payload": {
                    "offer_id": str(offer["id"]),
                    "shift_id": shift_id,
                    "performer_id": str(offer["performer_id"]),
                    "responded_at": utc_iso(now),
                    "reason": "won_by_other",
                },
                "person_id": person_map.get(str(offer["performer_id"])),
                "assignment_id": None,
                "occurred_at": now,
                "current_version": offer.get("version"),
                "mirror": "offer",
            })
        if winning_offer is not None:
            outbox_events.append({
                "topic": outbox_module.TOPIC_OFFER,
                "aggregate_type": "offer",
                "aggregate_id": str(winning_offer["id"]),
                "event_type": "operations.offer.won",
                "payload": {
                    "offer_id": str(winning_offer["id"]),
                    "shift_id": shift_id,
                    "performer_id": str(winning_offer["performer_id"]),
                    "responded_at": utc_iso(now),
                },
                "person_id": person_map.get(str(winning_offer["performer_id"])) or person_id,
                "assignment_id": assignment_id,
                "occurred_at": now,
                "current_version": winning_offer.get("version"),
                "mirror": "offer",
            })
        outbox_events.append({
            "topic": outbox_module.TOPIC_SHIFT,
            "aggregate_type": "shift",
            "aggregate_id": shift_id,
            "event_type": "operations.shift.assigned",
            "payload": {
                "assignment_id": assignment_id,
                "person_id": person_id,
                "performer_id": performer_id,
                "shift_id": shift_id,
                "assigned_at": utc_iso(assigned_at),
                "source": source,
            },
            "person_id": person_id,
            "assignment_id": assignment_id,
            "occurred_at": assigned_at,
            "current_version": shift.get("version"),
            "mirror": "shift",
        })
        outbox_events.append({
            "topic": outbox_module.TOPIC_PERFORMER,
            "aggregate_type": "performer",
            "aggregate_id": str(person_id),
            "event_type": "operations.shift.assigned",
            "payload": {
                "person_id": str(person_id),
                "performer_id": performer_id,
                "shift_id": shift_id,
                "assignment_id": assignment_id,
                "engagement_type": assignment.get("engagement_type"),
                "assigned_at": utc_iso(assigned_at),
            },
            "person_id": person_id,
            "assignment_id": assignment_id,
            "occurred_at": assigned_at,
        })
        versions = self._emit_events(connection, outbox_events)
        shift_version = versions[(outbox_module.TOPIC_SHIFT, "shift", shift_id)]
        shift.update({
            "status": "A30_CHOICE",
            "assigned_performer_id": performer_id,
            "assigned_performer_person_id": person_id,
            "updated_at": assigned_at,
        })
        from_status = shift["status"]
        updated_shift = self.update_shift(connection, shift, explicit_version=shift_version)
        history = {
            "id": str(uuid4()),
            "shift_id": shift_id,
            "from_status": from_status,
            "to_status": "A30_CHOICE",
            "transition_code": f"{from_status}->A30_CHOICE",
            "reason": request_context.get("reason") or "performer_assigned",
            "actor_user_id": request_context.get("actor_user_id"),
            "actor_person_id": request_context.get("actor_person_id"),
            "actor_display_name": request_context.get("actor_display_name"),
            "occurred_at": assigned_at,
            "correlation_id": request_context.get("correlation_id") or str(uuid4()),
            "metadata": {"source": source, **({"offer_id": offer_id} if offer_id else {})},
        }
        history = self.insert_history(connection, history)
        return {
            "conflict": False,
            "assignment": assignment,
            "shift": updated_shift,
            "history": history,
            "offer": winning_offer,
            "winning_offer": winning_offer,
            "offer_id": offer_id,
            "source": source,
            "lost_offers": lost_offers,
            "closed_campaigns": [normalize_row(row) for row in closed_campaigns],
            "outbox_versions": {f"{k[0]}|{k[1]}|{k[2]}": v for k, v in versions.items()},
        }

    # ------------------------------------------------------------------
    # Booking cancellation, payoff and outcome lifecycle
    # ------------------------------------------------------------------
    def cancel_booking_tx(
        self,
        connection,
        *,
        assignment_id: str,
        performer_id: str,
        reason_code: str,
        comment: str | None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        moment = now or utcnow()
        assignment = connection.execute(
            "SELECT * FROM shift_assignments WHERE id = %s", (assignment_id,)
        ).fetchone()
        if assignment is None or str(assignment["performer_id"]) != str(performer_id):
            raise BookingError(404, "booking_not_found", "Booking not found")
        shift = self.get_shift(str(assignment["shift_id"]), for_update=True, connection=connection)
        if shift is None:
            raise BookingError(404, "booking_not_found", "Booking not found")
        assignment = connection.execute(
            "SELECT * FROM shift_assignments WHERE id = %s FOR UPDATE", (assignment_id,)
        ).fetchone()
        if assignment is None or str(assignment["performer_id"]) != str(performer_id):
            raise BookingError(404, "booking_not_found", "Booking not found")
        assignment = normalize_row(assignment)
        if assignment["status"] in {"completed", "cancelled"}:
            raise BookingError(409, "booking_not_cancellable", "Booking cannot be cancelled")
        if self._as_utc(shift["starts_at"]) <= moment:
            raise BookingError(410, "shift_started", "Shift has already started")
        if shift["status"] in {"A80_CLOSED", "A90_ARCHIVE"}:
            raise BookingError(409, "shift_closed", "Shift is closed")

        deadline_hours = int(self._get_setting_conn(connection, "cancellation_deadline_hours", 24) or 24)
        allowed_until = self._as_utc(shift["starts_at"]) - timedelta(hours=deadline_hours)
        cancelled_at = moment
        late_cancellation = cancelled_at > allowed_until
        updated_assignment = normalize_row(connection.execute(
            """
            UPDATE shift_assignments
            SET status = 'cancelled', removed_at = %s, cancelled_at = %s,
                cancel_reason_code = %s, cancel_comment = %s, cancelled_by = 'performer'
            WHERE id = %s
            RETURNING *
            """,
            (cancelled_at, cancelled_at, reason_code, comment, assignment_id),
        ).fetchone())

        active_offers = [
            normalize_row(row)
            for row in connection.execute(
                """
                SELECT * FROM shift_offers
                WHERE shift_id = %s
                  AND (status IN ('sent', 'viewed') OR id = %s)
                ORDER BY id
                FOR UPDATE
                """,
                (shift["id"], assignment.get("offer_id")),
            ).fetchall()
        ]
        person_id = shift.get("assigned_performer_person_id")
        if person_id is None:
            row = connection.execute(
                "SELECT person_id FROM performers WHERE id = %s", (assignment["performer_id"],)
            ).fetchone()
            person_id = row["person_id"] if row else None
        cancel_event_id = str(uuid4())
        outbox_events: list[dict[str, Any]] = [{
            "topic": outbox_module.TOPIC_SHIFT,
            "aggregate_type": "shift",
            "aggregate_id": shift["id"],
            "event_type": "operations.shift.assignment_cancelled",
            "event_id": cancel_event_id,
            "payload": {
                "assignment_id": assignment_id,
                "person_id": int(person_id) if person_id is not None else None,
                "performer_id": assignment["performer_id"],
                "shift_id": shift["id"],
                "cancelled_at": utc_iso(cancelled_at),
                "shift_starts_at": utc_iso(shift["starts_at"]),
                "cancelled_by": "performer",
                "reason_code": reason_code,
                "late_cancellation": bool(late_cancellation),
                "cancellation_deadline_hours": deadline_hours,
            },
            "person_id": int(person_id) if person_id is not None else None,
            "assignment_id": assignment_id,
            "occurred_at": cancelled_at,
            "current_version": shift.get("version"),
            "mirror": "shift",
        }]
        for offer in active_offers:
            connection.execute(
                "UPDATE shift_offers SET status = 'lost', responded_at = %s WHERE id = %s",
                (cancelled_at, offer["id"]),
            )
            outbox_events.append({
                "topic": outbox_module.TOPIC_OFFER,
                "aggregate_type": "offer",
                "aggregate_id": str(offer["id"]),
                "event_type": "operations.offer.lost",
                "payload": {
                    "offer_id": str(offer["id"]),
                    "shift_id": shift["id"],
                    "performer_id": str(offer["performer_id"]),
                    "responded_at": utc_iso(cancelled_at),
                    "reason": "cancelled",
                },
                "person_id": None,
                "assignment_id": None,
                "occurred_at": cancelled_at,
                "current_version": offer.get("version"),
                "mirror": "offer",
            })
        versions = self._emit_events(connection, outbox_events)
        shift_version = versions[(outbox_module.TOPIC_SHIFT, "shift", shift["id"])]
        self.insert_timeline_event(
            connection,
            assignment_id=assignment_id,
            shift_id=shift["id"],
            person_id=int(person_id) if person_id is not None else None,
            event_type="cancelled",
            occurred_at=cancelled_at,
            metadata={"cancel_reason_code": reason_code, "cancelled_by": "performer"},
        )
        if late_cancellation and person_id is not None:
            self.insert_rating_pending_event(
                connection,
                assignment_id=assignment_id,
                shift_id=shift["id"],
                person_id=int(person_id),
                source_event_id=cancel_event_id,
                occurred_at=cancelled_at,
                reason="late_cancel",
            )
        from_status = shift["status"]
        shift.update({
            "status": "A20_SOURCING",
            "assigned_performer_id": None,
            "assigned_performer_person_id": None,
            "updated_at": cancelled_at,
        })
        updated_shift = self.update_shift(connection, shift, explicit_version=shift_version)
        history = {
            "id": str(uuid4()),
            "shift_id": shift["id"],
            "from_status": from_status,
            "to_status": "A20_SOURCING",
            "transition_code": f"{from_status}->A20_SOURCING",
            "reason": reason_code,
            "actor_user_id": None,
            "actor_person_id": int(person_id) if person_id is not None else None,
            "actor_display_name": None,
            "occurred_at": cancelled_at,
            "correlation_id": str(uuid4()),
            "metadata": {
                "cancelled_by": "performer",
                "reason_code": reason_code,
                "assignment_id": assignment_id,
                "late_cancellation": bool(late_cancellation),
            },
        }
        history = self.insert_history(connection, history)
        metrics.record_booking_cancel(late_cancellation)
        return {
            "assignment": updated_assignment,
            "shift": updated_shift,
            "history": history,
            "cancelled_at": cancelled_at,
            "reason_code": reason_code,
            "cancelled_by": "performer",
            "late_cancellation": bool(late_cancellation),
            "deadline_hours": deadline_hours,
            "rating_impact": (
                {"late_cancellation": True, "delta": -1.0, "status": "pending"}
                if late_cancellation
                else {"late_cancellation": False, "delta": 0.0, "status": "none"}
            ),
        }

    def cancel_active_assignment_tx(
        self,
        connection,
        shift: dict[str, Any],
        *,
        cancelled_by: str,
        reason_code: str,
        now: datetime,
        actor_user_id: str | None = None,
        actor_person_id: int | None = None,
        actor_display_name: str | None = None,
        clear_shift_assignment: bool = False,
    ) -> dict[str, Any] | None:
        assignment = connection.execute(
            """
            SELECT * FROM shift_assignments
            WHERE shift_id = %s AND status = 'assigned' AND removed_at IS NULL
            ORDER BY assigned_at DESC, id
            LIMIT 1
            FOR UPDATE
            """,
            (shift["id"],),
        ).fetchone()
        if assignment is None:
            return None
        assignment = normalize_row(assignment)
        updated_assignment = normalize_row(connection.execute(
            """
            UPDATE shift_assignments
            SET status = 'cancelled', removed_at = %s, cancelled_at = %s,
                cancelled_by = %s, cancel_reason_code = %s
            WHERE id = %s
            RETURNING *
            """,
            (now, now, cancelled_by, reason_code, assignment["id"]),
        ).fetchone())
        person_id = shift.get("assigned_performer_person_id")
        if person_id is None:
            row = connection.execute(
                "SELECT person_id FROM performers WHERE id = %s", (assignment["performer_id"],)
            ).fetchone()
            person_id = row["person_id"] if row else None
        deadline_hours = int(self._get_setting_conn(connection, "cancellation_deadline_hours", 24) or 24)
        cancel_event_id = str(uuid4())
        outbox_events: list[dict[str, Any]] = [{
            "topic": outbox_module.TOPIC_SHIFT,
            "aggregate_type": "shift",
            "aggregate_id": shift["id"],
            "event_type": "operations.shift.assignment_cancelled",
            "event_id": cancel_event_id,
            "payload": {
                "assignment_id": assignment["id"],
                "person_id": int(person_id) if person_id is not None else None,
                "performer_id": assignment["performer_id"],
                "shift_id": shift["id"],
                "cancelled_at": utc_iso(now),
                "shift_starts_at": utc_iso(shift["starts_at"]),
                "cancelled_by": cancelled_by,
                "reason_code": reason_code,
                "late_cancellation": False,
                "cancellation_deadline_hours": deadline_hours,
            },
            "person_id": int(person_id) if person_id is not None else None,
            "assignment_id": assignment["id"],
            "occurred_at": now,
            "current_version": shift.get("version"),
            "mirror": "shift",
        }]
        active_offers = connection.execute(
            """
            SELECT * FROM shift_offers
            WHERE shift_id = %s
              AND (status IN ('sent', 'viewed') OR id = %s)
            ORDER BY id
            FOR UPDATE
            """,
            (shift["id"], assignment.get("offer_id")),
        ).fetchall()
        for raw_offer in active_offers:
            offer = normalize_row(raw_offer)
            connection.execute(
                "UPDATE shift_offers SET status = 'lost', responded_at = %s WHERE id = %s",
                (now, offer["id"]),
            )
            outbox_events.append({
                "topic": outbox_module.TOPIC_OFFER,
                "aggregate_type": "offer",
                "aggregate_id": str(offer["id"]),
                "event_type": "operations.offer.lost",
                "payload": {
                    "offer_id": str(offer["id"]),
                    "shift_id": shift["id"],
                    "performer_id": str(offer["performer_id"]),
                    "responded_at": utc_iso(now),
                    "reason": "cancelled",
                },
                "person_id": None,
                "assignment_id": None,
                "occurred_at": now,
                "current_version": offer.get("version"),
                "mirror": "offer",
            })
        versions = self._emit_events(connection, outbox_events)
        shift["version"] = versions[(outbox_module.TOPIC_SHIFT, "shift", shift["id"])]
        self.insert_timeline_event(
            connection,
            assignment_id=assignment["id"],
            shift_id=shift["id"],
            person_id=int(person_id) if person_id is not None else None,
            event_type="cancelled",
            occurred_at=now,
            metadata={"cancel_reason_code": reason_code, "cancelled_by": cancelled_by},
        )
        if clear_shift_assignment:
            shift["assigned_performer_id"] = None
            shift["assigned_performer_person_id"] = None
        shift["updated_at"] = now
        return {
            "assignment": updated_assignment,
            "shift": shift,
            "shift_version": shift["version"],
        }

    def latest_assignment_for_shift(self, connection, shift_id: str, *, for_update: bool = False) -> dict[str, Any] | None:
        query = """
            SELECT * FROM shift_assignments
            WHERE shift_id = %s
            ORDER BY (status = 'assigned') DESC, assigned_at DESC, id DESC
            LIMIT 1
        """
        if for_update:
            query += " FOR UPDATE"
        return normalize_row(connection.execute(query, (shift_id,)).fetchone())

    def _shift_event_person(self, connection, shift: dict[str, Any], assignment: dict[str, Any] | None) -> int | None:
        if assignment is not None:
            person_id, _ = self._assignment_person(connection, shift, assignment)
            if person_id is not None:
                return person_id
        if shift.get("assigned_performer_person_id") is not None:
            return int(shift["assigned_performer_person_id"])
        return None

    def absence_decision_tx(
        self,
        connection,
        *,
        shift_id: str,
        decision: str,
        comment: str | None,
        decided_by_user_id: str | None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        moment = now or utcnow()
        shift = self.get_shift(shift_id, for_update=True, connection=connection)
        if shift is None:
            raise BookingError(404, "shift_not_found", "Shift not found")
        if shift["status"] == "A90_ARCHIVE":
            raise BookingError(409, "shift_archived", "Shift is archived")
        if shift["status"] != "A80_CLOSED":
            raise BookingError(409, "shift_not_closed", "Shift is not closed")
        revision = int(shift.get("outcome_revision") or 0)
        existing = connection.execute(
            "SELECT * FROM absence_decisions WHERE shift_id = %s AND revision = %s",
            (shift_id, revision),
        ).fetchone()
        if existing is not None:
            if existing["decision"] == decision:
                return {
                    "decision": decision,
                    "verification_required": bool(shift.get("verification_required")),
                    "idempotent": True,
                    "shift": shift,
                }
            raise BookingError(409, "absence_decision_conflict", "Another absence decision exists for this revision")
        if not shift.get("verification_required"):
            latest_decision = connection.execute(
                """
                SELECT * FROM absence_decisions
                WHERE shift_id = %s
                ORDER BY revision DESC
                LIMIT 1
                """,
                (shift_id,),
            ).fetchone()
            if (
                decision == "rejected"
                and latest_decision is not None
                and latest_decision["decision"] == "rejected"
                and int(latest_decision["revision"]) == revision - 1
                and shift.get("close_reason") == "paid"
                and shift.get("failure_reason") is None
            ):
                return {
                    "decision": decision,
                    "verification_required": False,
                    "idempotent": True,
                    "shift": shift,
                }
            raise BookingError(409, "absence_decision_not_required", "Absence decision is not required")

        assignment = self.latest_assignment_for_shift(connection, shift_id, for_update=True)
        person_id = self._shift_event_person(connection, shift, assignment)
        connection.execute(
            """
            INSERT INTO absence_decisions
                (shift_id, revision, decision, comment, decided_by_user_id, decided_at)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (shift_id, revision, decision, comment, decided_by_user_id, moment),
        )
        outbox_events: list[dict[str, Any]] = []
        pending_event_id: str | None = None
        pending_reason: str | None = None
        if decision == "confirmed":
            if assignment is not None:
                self.cancel_payable(connection, assignment["id"], moment)
            payload = {
                "assignment_id": assignment["id"] if assignment is not None else None,
                "person_id": person_id,
                "shift_id": shift_id,
                "occurred_at": utc_iso(moment),
                "deadline_at": utc_iso(self.reporting_period_deadline(shift["starts_at"])),
                "revision": revision,
                "rating_effect": "no_show",
            }
            no_show_event_id = str(uuid4())
            outbox_events.append({
                "topic": outbox_module.TOPIC_SHIFT,
                "aggregate_type": "shift",
                "aggregate_id": shift_id,
                "event_type": "operations.shift.no_show",
                "event_id": no_show_event_id,
                "payload": payload,
                "person_id": person_id,
                "assignment_id": assignment["id"] if assignment is not None else None,
                "occurred_at": moment,
                "current_version": shift.get("version"),
                "mirror": "shift",
            })
            if assignment is not None:
                pending_event_id = no_show_event_id
                pending_reason = "no_show"
            shift.update({
                "verification_required": False,
                "verification_reason": None,
                "rating_effect": "no_show",
                "updated_at": moment,
            })
        else:
            new_revision = revision + 1
            if assignment is not None:
                self.upsert_payable(
                    connection,
                    shift,
                    assignment,
                    reason="shift_completed",
                    status="owed",
                    now=moment,
                )
            previous_rating_effect = shift.get("rating_effect") or "none"
            payload = {
                "shift_id": shift_id,
                "assignment_id": assignment["id"] if assignment is not None else None,
                "person_id": person_id,
                "revision": new_revision,
                "occurred_at": utc_iso(moment),
                "previous_close_reason": shift.get("close_reason"),
                "previous_failure_reason": shift.get("failure_reason"),
                "previous_rating_effect": previous_rating_effect,
                "close_reason": "paid",
                "failure_reason": None,
                "rating_effect": "none",
            }
            outcome_event_id = str(uuid4())
            outbox_events.append({
                "topic": outbox_module.TOPIC_SHIFT,
                "aggregate_type": "shift",
                "aggregate_id": shift_id,
                "event_type": "operations.shift.outcome_corrected",
                "event_id": outcome_event_id,
                "payload": payload,
                "person_id": person_id,
                "assignment_id": assignment["id"] if assignment is not None else None,
                "occurred_at": moment,
                "current_version": shift.get("version"),
                "mirror": "shift",
            })
            if assignment is not None and previous_rating_effect != "none":
                pending_event_id = outcome_event_id
                pending_reason = "manual_adjustment"
            shift.update({
                "verification_required": False,
                "verification_reason": None,
                "close_reason": "paid",
                "failure_reason": None,
                "rating_effect": "none",
                "outcome_revision": new_revision,
                "updated_at": moment,
            })
        versions = self._emit_events(connection, outbox_events)
        shift_version = versions[(outbox_module.TOPIC_SHIFT, "shift", shift_id)]
        if pending_event_id is not None and assignment is not None:
            self.insert_rating_pending_event(
                connection,
                assignment_id=assignment["id"],
                shift_id=shift_id,
                person_id=person_id,
                source_event_id=pending_event_id,
                occurred_at=moment,
                reason=pending_reason or "manual_adjustment",
            )
        updated_shift = self.update_shift(connection, shift, explicit_version=shift_version)
        return {
            "decision": decision,
            "verification_required": False,
            "idempotent": False,
            "assignment": assignment,
            "shift": updated_shift,
        }

    def outcome_correction_tx(
        self,
        connection,
        *,
        shift_id: str,
        close_reason: str,
        failure_reason: str | None,
        reason: str,
        corrected_by_user_id: str | None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        moment = now or utcnow()
        valid_failed = {
            "absence", "client_timesheet_missing", "client_rejected",
            "timesheet_invalid", "manual_admin_decision", "no_performer_found",
        }
        if not (
            (close_reason == "paid" and failure_reason is None)
            or (close_reason == "failed" and failure_reason in valid_failed)
        ):
            raise BookingError(422, "invalid_outcome", "Invalid close_reason/failure_reason combination")
        shift = self.get_shift(shift_id, for_update=True, connection=connection)
        if shift is None:
            raise BookingError(404, "shift_not_found", "Shift not found")
        if shift["status"] == "A90_ARCHIVE":
            raise BookingError(409, "shift_archived", "Shift is archived")
        if shift["status"] != "A80_CLOSED":
            raise BookingError(409, "shift_not_closed", "Shift is not closed")
        previous_close_reason = shift.get("close_reason")
        previous_failure_reason = shift.get("failure_reason")
        previous_rating_effect = shift.get("rating_effect") or "none"
        previous_revision = int(shift.get("outcome_revision") or 0)
        new_revision = previous_revision + 1
        if close_reason == "paid":
            new_rating_effect = "completed"
        elif close_reason == "failed" and failure_reason == "client_timesheet_missing":
            new_rating_effect = "completed"
        else:
            new_rating_effect = "none"
        verification_required = close_reason == "failed" and failure_reason == "absence"
        verification_reason = "outcome_absence_pending_review" if verification_required else None
        assignment = self.latest_assignment_for_shift(connection, shift_id, for_update=True)
        person_id = self._shift_event_person(connection, shift, assignment)
        if close_reason == "paid" and assignment is not None:
            self.upsert_payable(
                connection, shift, assignment, reason="shift_completed", status="owed", now=moment
            )
        elif close_reason == "failed" and failure_reason == "client_timesheet_missing" and assignment is not None:
            self.upsert_payable(
                connection, shift, assignment, reason="client_timesheet_missing", status="owed", now=moment
            )
        elif failure_reason in {"absence", "no_performer_found"} or close_reason in {"canceled", "deleted", "cancelled"}:
            if assignment is not None:
                self.cancel_payable(connection, assignment["id"], moment)
        connection.execute(
            """
            INSERT INTO shift_outcome_corrections
                (id, shift_id, revision, close_reason, failure_reason,
                 previous_rating_effect, rating_effect, reason,
                 corrected_by_user_id, corrected_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                str(uuid4()), shift_id, new_revision, close_reason, failure_reason,
                previous_rating_effect, new_rating_effect, reason,
                corrected_by_user_id, moment,
            ),
        )
        outcome_event_id = str(uuid4())
        outbox_events: list[dict[str, Any]] = [{
            "topic": outbox_module.TOPIC_SHIFT,
            "aggregate_type": "shift",
            "aggregate_id": shift_id,
            "event_type": "operations.shift.outcome_corrected",
            "event_id": outcome_event_id,
            "payload": {
                "shift_id": shift_id,
                "assignment_id": assignment["id"] if assignment is not None else None,
                "person_id": person_id,
                "revision": new_revision,
                "occurred_at": utc_iso(moment),
                "previous_close_reason": previous_close_reason,
                "previous_failure_reason": previous_failure_reason,
                "previous_rating_effect": previous_rating_effect,
                "close_reason": close_reason,
                "failure_reason": failure_reason,
                "rating_effect": new_rating_effect,
            },
            "person_id": person_id,
            "assignment_id": assignment["id"] if assignment is not None else None,
            "occurred_at": moment,
            "current_version": shift.get("version"),
            "mirror": "shift",
        }]
        if verification_required:
            outbox_events.append({
                "topic": outbox_module.TOPIC_SHIFT,
                "aggregate_type": "shift",
                "aggregate_id": shift_id,
                "event_type": "operations.shift.absence_pending_review",
                "payload": {
                    "shift_id": shift_id,
                    "assignment_id": assignment["id"] if assignment is not None else None,
                    "person_id": person_id,
                    "revision": new_revision,
                    "occurred_at": utc_iso(moment),
                    "failure_reason": "absence",
                    "verification_reason": "outcome_absence_pending_review",
                },
                "person_id": person_id,
                "assignment_id": assignment["id"] if assignment is not None else None,
                "occurred_at": moment,
                "current_version": None,
                "mirror": "shift",
            })
        versions = self._emit_events(connection, outbox_events)
        shift_version = versions[(outbox_module.TOPIC_SHIFT, "shift", shift_id)]
        if assignment is not None and previous_rating_effect != new_rating_effect:
            self.insert_rating_pending_event(
                connection,
                assignment_id=assignment["id"],
                shift_id=shift_id,
                person_id=person_id,
                source_event_id=outcome_event_id,
                occurred_at=moment,
                reason="manual_adjustment",
            )
        shift.update({
            "close_reason": close_reason,
            "failure_reason": failure_reason,
            "rating_effect": new_rating_effect,
            "verification_required": verification_required,
            "verification_reason": verification_reason,
            "outcome_revision": new_revision,
            "updated_at": moment,
        })
        updated_shift = self.update_shift(connection, shift, explicit_version=shift_version)
        return {
            "shift": updated_shift,
            "revision": new_revision,
            "previous_rating_effect": previous_rating_effect,
            "rating_effect": new_rating_effect,
            "verification_required": verification_required,
        }

    def cleanup_stale_booking_locks(self, older_than: datetime) -> int:
        with self.connection() as connection:
            rows = connection.execute(
                """
                DELETE FROM performer_booking_locks
                WHERE performer_id IN (
                    SELECT performer_id
                    FROM performer_booking_locks
                    WHERE locked_at < %s
                    ORDER BY performer_id
                    LIMIT 1000
                    FOR UPDATE SKIP LOCKED
                )
                RETURNING performer_id
                """,
                (older_than,),
            ).fetchall()
            return len(rows)

    def encrypt_offer_url(self, offer_url: str) -> str:
        return encrypt_value(offer_url)

    def decrypt_offer_url(self, encrypted: str) -> str:
        return decrypt_value(encrypted)

    def clear_expired_offer_urls(self, now: datetime | None = None) -> int:
        moment = now or utcnow()
        with self.connection() as connection:
            result = connection.execute(
                """
                UPDATE shift_offers
                SET delivery_url_encrypted = NULL
                WHERE delivery_url_encrypted IS NOT NULL
                  AND expires_at + (%s * interval '1 day') < %s
                RETURNING id
                """,
                (int(settings.offer_url_retention_days), moment),
            ).fetchall()
            return len(result)

    def get_delivery_link(self, offer_id: str, now: datetime | None = None) -> dict[str, Any]:
        moment = now or utcnow()
        with self.connection() as connection:
            row = connection.execute(
                "SELECT * FROM shift_offers WHERE id = %s", (offer_id,)
            ).fetchone()
        if row is None:
            raise BookingError(404, "offer_not_found", "Offer not found")
        row = normalize_row(row)
        if row["status"] not in {"sent", "viewed"} or self._as_utc(row["expires_at"]) <= moment:
            raise BookingError(409, "offer_not_active", "Offer is not active")
        encrypted = row.get("delivery_url_encrypted")
        if not encrypted:
            raise BookingError(409, "offer_not_active", "Offer delivery link is not available")
        try:
            offer_url = decrypt_value(encrypted)
        except Exception:
            logger.error("Offer URL decryption failed", extra={"offer_id": offer_id, "error_code": "offer_url_decrypt_failed"})
            raise BookingError(409, "offer_not_active", "Offer delivery link is not available") from None
        return {"offer_url": offer_url, "expires_at": utc_iso(row["expires_at"])}

    # ------------------------------------------------------------------
    # Rate cards and ops settings
    # ------------------------------------------------------------------
    @staticmethod
    def _rate_card_row(row: dict[str, Any] | None) -> dict[str, Any] | None:
        if row is None:
            return None
        result = dict(row)
        result["id"] = str(result["id"])
        result["client_id"] = str(result["client_id"])
        if isinstance(result.get("currency"), str):
            result["currency"] = result["currency"].strip()
        return result

    @staticmethod
    def _rate_line_row(row: dict[str, Any] | None) -> dict[str, Any] | None:
        if row is None:
            return None
        result = dict(row)
        if "id" in result:
            result["id"] = str(result["id"])
        if result.get("card_id") is not None:
            result["card_id"] = str(result["card_id"])
        if isinstance(result.get("currency"), str):
            result["currency"] = result["currency"].strip()
        return result

    def create_rate_card(self, item: dict[str, Any]) -> dict[str, Any]:
        with self.connection() as connection:
            row = connection.execute(
                """
                INSERT INTO client_rate_cards
                    (id, client_id, name, currency, status, valid_from, valid_to, created_at, updated_at)
                VALUES (%s::uuid, %s, %s, 'RUB', 'draft', %s, %s, %s, %s)
                RETURNING *
                """,
                (
                    item["id"], item["client_id"], item["name"], item["valid_from"], item.get("valid_to"),
                    item["created_at"], item["updated_at"],
                ),
            ).fetchone()
            return self._rate_card_row(row)  # type: ignore[return-value]

    def get_rate_card(self, card_id: str) -> dict[str, Any] | None:
        with self.connection() as connection:
            row = connection.execute(
                "SELECT * FROM client_rate_cards WHERE id = %s::uuid", (card_id,)
            ).fetchone()
            return self._rate_card_row(row)

    def update_rate_card(self, card_id: str, changes: dict[str, Any]) -> dict[str, Any] | None:
        try:
            with self.connection() as connection:
                row = connection.execute(
                    "SELECT * FROM client_rate_cards WHERE id = %s::uuid FOR UPDATE", (card_id,)
                ).fetchone()
                if row is None:
                    return None
                new_status = changes.get("status", row["status"])
                if new_status == "active" and row["status"] != "active":
                    connection.execute("SELECT id FROM clients WHERE id = %s FOR UPDATE", (row["client_id"],))
                    other = connection.execute(
                        """
                        SELECT 1 FROM client_rate_cards
                        WHERE client_id = %s AND status = 'active' AND id <> %s::uuid
                        LIMIT 1
                        """,
                        (row["client_id"], card_id),
                    ).fetchone()
                    if other is not None:
                        raise ActiveRateCardExistsError()
                updated = connection.execute(
                    """
                    UPDATE client_rate_cards
                    SET name = %s, valid_from = %s, valid_to = %s, status = %s, updated_at = %s
                    WHERE id = %s::uuid
                    RETURNING *
                    """,
                    (
                        changes.get("name", row["name"]),
                        changes.get("valid_from", row["valid_from"]),
                        changes.get("valid_to", row["valid_to"]),
                        new_status,
                        changes.get("updated_at", row["updated_at"]),
                        card_id,
                    ),
                ).fetchone()
                return self._rate_card_row(updated)
        except UniqueViolation as exc:
            raise ActiveRateCardExistsError() from exc

    def upsert_rate_line(self, card_id: str, item: dict[str, Any]) -> dict[str, Any]:
        with self.connection() as connection:
            card = connection.execute(
                "SELECT * FROM client_rate_cards WHERE id = %s::uuid FOR UPDATE", (card_id,)
            ).fetchone()
            if card is None:
                raise RateCardNotFoundError()
            if card["status"] == "archived":
                raise RateCardArchivedError()
            row = connection.execute(
                """
                INSERT INTO client_rate_lines (id, card_id, engagement_type, pay_unit, pay_rate)
                VALUES (%s::uuid, %s::uuid, %s, %s, %s)
                ON CONFLICT (card_id, engagement_type, pay_unit)
                DO UPDATE SET pay_rate = EXCLUDED.pay_rate
                RETURNING *
                """,
                (item["id"], card_id, item["engagement_type"], item["pay_unit"], item["pay_rate"]),
            ).fetchone()
            return self._rate_line_row(row)  # type: ignore[return-value]

    def get_rate_line(self, rate_line_id: str) -> dict[str, Any] | None:
        with self.connection() as connection:
            row = connection.execute(
                """
                SELECT l.*, c.client_id, c.currency, c.status AS card_status
                FROM client_rate_lines l
                JOIN client_rate_cards c ON c.id = l.card_id
                WHERE l.id = %s::uuid
                """,
                (rate_line_id,),
            ).fetchone()
            return self._rate_line_row(row)

    def get_setting(self, key: str, default: Any = None) -> Any:
        with self.connection() as connection:
            row = connection.execute("SELECT value FROM ops_settings WHERE key = %s", (key,)).fetchone()
            return row["value"] if row is not None else default

    def get_cancellation_deadline_hours(self) -> int:
        value = self.get_setting("cancellation_deadline_hours", 24)
        try:
            return int(value)
        except (TypeError, ValueError):
            return 24

    def set_setting(self, key: str, value: Any, updated_by_user_id: str | None) -> dict[str, Any]:
        with self.connection() as connection:
            row = connection.execute(
                """
                INSERT INTO ops_settings (key, value, updated_at, updated_by_user_id)
                VALUES (%s, %s, now(), %s)
                ON CONFLICT (key) DO UPDATE
                SET value = EXCLUDED.value,
                    updated_at = now(),
                    updated_by_user_id = EXCLUDED.updated_by_user_id
                RETURNING *
                """,
                (key, json_value(value), updated_by_user_id),
            ).fetchone()
            return dict(row)

    # ------------------------------------------------------------------
    # Catalog queries
    # ------------------------------------------------------------------
    CATALOG_SELECT = """
        WITH RECURSIVE client_tree AS (
            SELECT id AS leaf_id, id AS node_id, parent_client_id
            FROM clients
            UNION ALL
            SELECT ct.leaf_id, c.id, c.parent_client_id
            FROM client_tree ct
            JOIN clients c ON c.id = ct.parent_client_id
        ),
        client_root AS (
            SELECT ct.leaf_id AS client_id, c.name AS root_name
            FROM client_tree ct
            JOIN clients c ON c.id = ct.node_id
            WHERE c.parent_client_id IS NULL
        )
        SELECT s.id, s.client_id, s.status, s.starts_at, s.ends_at, s.publish_at,
               s.description, s.on_site_contact, s.close_reason, s.failure_reason,
               s.assigned_performer_id,
               s.required_engagement_type, s.required_medical_book_status,
               s.pay_rate, s.pay_currency, s.pay_unit, s.rate_line_id,
               c.name AS object_name, COALESCE(cr.root_name, c.name) AS client_name,
               c.address, c.city, c.country_code, c.lat, c.lon, c.timezone,
               EXISTS (
                   SELECT 1 FROM shift_assignments sa
                   WHERE sa.shift_id = s.id AND sa.status = 'assigned'
               ) AS has_active_assignment,
               EXISTS (
                   SELECT 1 FROM shift_assignments sa
                   WHERE sa.shift_id = s.id AND sa.status = 'assigned'
                     AND sa.performer_id = %s AND sa.removed_at IS NULL
               ) AS booked_by_me,
               ao.id AS active_offer_id, ao.expires_at AS active_offer_expires_at
        FROM shifts s
        JOIN clients c ON c.id = s.client_id
        LEFT JOIN client_root cr ON cr.client_id = c.id
        LEFT JOIN LATERAL (
            SELECT o.id, o.expires_at
            FROM shift_offers o
            WHERE o.shift_id = s.id
              AND o.performer_id = %s
              AND o.status IN ('sent', 'viewed')
              AND o.expires_at > %s
            ORDER BY o.expires_at DESC, o.id DESC
            LIMIT 1
        ) ao ON TRUE
    """

    def list_catalog_shifts(
        self,
        *,
        starts_at_from: datetime,
        starts_at_to: datetime,
        now: datetime,
        performer: dict[str, Any] | None,
        performer_id: str | None,
        city: str | None,
        country_code: str | None,
        client_id: str | None,
        engagement_type: str | None,
        medical_book_status: str | None,
        min_rate: Decimal | None,
        eligible_only: bool,
        cursor_starts_at: datetime | None,
        cursor_shift_id: str | None,
        limit: int,
    ) -> list[dict[str, Any]]:
        if eligible_only:
            if performer is None:
                return []
            probe = evaluate_performer_eligibility(
                performer,
                {"required_engagement_type": None, "required_medical_book_status": None},
                now,
            )
            if not probe["can_book"]:
                return []

        params: list[Any] = [performer_id or "", performer_id or "", now]
        conditions = [
            "s.status = 'A20_SOURCING'",
            "s.publish_at IS NOT NULL",
            "s.publish_at <= %s",
        ]
        params.append(now)
        conditions.extend(["s.starts_at >= %s", "s.starts_at <= %s"])
        params.extend([starts_at_from, starts_at_to])
        if city is not None:
            conditions.append("c.city = %s")
            params.append(city)
        if country_code is not None:
            conditions.append("c.country_code = %s")
            params.append(country_code)
        if client_id is not None:
            conditions.append("s.client_id = %s")
            params.append(client_id)
        if engagement_type is not None:
            conditions.append("s.required_engagement_type = %s")
            params.append(engagement_type)
        if medical_book_status == "none":
            conditions.append("(s.required_medical_book_status IS NULL OR s.required_medical_book_status = 'none')")
        elif medical_book_status == "non_food":
            conditions.append(
                "(s.required_medical_book_status IS NULL OR s.required_medical_book_status IN ('none', 'non_food'))"
            )
        if min_rate is not None:
            conditions.append("s.pay_rate >= %s")
            params.append(min_rate)
        if eligible_only:
            conditions.append("(s.required_engagement_type IS NULL OR s.required_engagement_type = %s)")
            params.append(performer.get("engagement_type"))
            conditions.append(
                """
                (s.required_medical_book_status IS NULL
                 OR s.required_medical_book_status = 'none'
                 OR (CASE s.required_medical_book_status
                        WHEN 'non_food' THEN 1
                        WHEN 'food' THEN 2
                        ELSE 0 END) <= %s)
                """
            )
            params.append(medical_book_rank(performer.get("medical_book_status")))
        if cursor_starts_at is not None and cursor_shift_id is not None:
            conditions.append("(s.starts_at, s.id) > (%s, %s)")
            params.extend([cursor_starts_at, cursor_shift_id])
        params.append(limit + 1)
        query = (
            self.CATALOG_SELECT
            + " WHERE "
            + " AND ".join(conditions)
            + " ORDER BY s.starts_at ASC, s.id ASC LIMIT %s"
        )
        with self.connection() as connection:
            rows = connection.execute(query, params).fetchall()
            return [normalize_row(row) for row in rows]  # type: ignore[misc]

    def get_catalog_shift(
        self,
        shift_id: str,
        *,
        performer_id: str | None,
        now: datetime,
        connection=None,
    ) -> dict[str, Any] | None:
        query = self.CATALOG_SELECT + " WHERE s.id = %s"
        if connection is not None:
            row = connection.execute(
                query, (performer_id or "", performer_id or "", now, shift_id)
            ).fetchone()
            return normalize_row(row)
        with self.connection() as db_connection:
            row = db_connection.execute(
                query, (performer_id or "", performer_id or "", now, shift_id)
            ).fetchone()
            return normalize_row(row)

    def get_shift_assignment_for_performer(
        self, shift_id: str, performer_id: str | None
    ) -> dict[str, Any] | None:
        if not performer_id:
            return None
        with self.connection() as connection:
            row = connection.execute(
                """
                SELECT * FROM shift_assignments
                WHERE shift_id = %s AND performer_id = %s
                ORDER BY assigned_at DESC, id DESC
                LIMIT 1
                """,
                (shift_id, performer_id),
            ).fetchone()
            return normalize_row(row)

    # ------------------------------------------------------------------
    # Booking history queries
    # ------------------------------------------------------------------
    BOOKING_HISTORY_BASE = """
        WITH RECURSIVE client_tree AS (
            SELECT id AS leaf_id, id AS node_id, parent_client_id
            FROM clients
            UNION ALL
            SELECT ct.leaf_id, c.id, c.parent_client_id
            FROM client_tree ct
            JOIN clients c ON c.id = ct.parent_client_id
        ),
        client_root AS (
            SELECT ct.leaf_id AS client_id, c.name AS root_name
            FROM client_tree ct
            JOIN clients c ON c.id = ct.node_id
            WHERE c.parent_client_id IS NULL
        ),
        booking_base AS (
            SELECT
                sa.id AS assignment_id,
                sa.shift_id,
                sa.performer_id,
                sa.status AS assignment_status,
                sa.assigned_at,
                sa.completed_at,
                sa.removed_at,
                COALESCE(sa.cancelled_at, sa.removed_at) AS cancelled_at,
                sa.cancel_reason_code,
                sa.cancelled_by AS cancel_initiator,
                sa.pay_rate,
                sa.pay_currency,
                sa.pay_unit,
                sa.pay_total,
                s.status AS shift_status,
                s.starts_at,
                s.ends_at,
                s.close_reason,
                s.failure_reason,
                s.description,
                s.on_site_contact,
                c.name AS object_name,
                COALESCE(cr.root_name, c.name) AS client_name,
                c.address,
                c.city,
                COALESCE(NULLIF(trim(COALESCE(c.timezone, '')), ''), 'Europe/Moscow') AS timezone,
                CASE
                    WHEN sa.status = 'cancelled'
                         OR sa.removed_at IS NOT NULL
                         OR s.close_reason IN ('canceled', 'deleted')
                         OR s.failure_reason = 'absence'
                        THEN 'cancelled'
                    WHEN sa.status = 'completed'
                         OR sa.completed_at IS NOT NULL
                         OR s.close_reason = 'paid'
                        THEN 'completed'
                    ELSE 'booked'
                END AS booking_status,
                ts.cnt AS timesheet_count,
                ts.latest_status AS timesheet_status,
                ts.total_hours AS timesheet_hours,
                rt.has_any AS rating_has_any,
                rt.has_pending AS rating_has_pending,
                rt.applied_sum AS rating_applied_sum
            FROM shift_assignments sa
            JOIN shifts s ON s.id = sa.shift_id
            JOIN clients c ON c.id = s.client_id
            LEFT JOIN client_root cr ON cr.client_id = c.id
            LEFT JOIN LATERAL (
                SELECT count(*) AS cnt,
                       SUM(t.hours) AS total_hours,
                       (
                           SELECT t2.status
                           FROM timesheets t2
                           WHERE t2.shift_id = sa.shift_id
                           ORDER BY t2.created_at DESC, t2.id DESC
                           LIMIT 1
                       ) AS latest_status
                FROM timesheets t
                WHERE t.shift_id = sa.shift_id
            ) ts ON TRUE
            LEFT JOIN LATERAL (
                SELECT
                    EXISTS (
                        SELECT 1 FROM booking_events e
                        WHERE e.assignment_id::text = sa.id::text
                          AND e.event_type IN ('rating_pending', 'rating_applied')
                    ) AS has_any,
                    EXISTS (
                        SELECT 1 FROM booking_events p
                        WHERE p.assignment_id::text = sa.id::text
                          AND p.event_type = 'rating_pending'
                          AND NOT EXISTS (
                              SELECT 1 FROM booking_events a
                              WHERE a.assignment_id = p.assignment_id
                                AND a.event_type = 'rating_applied'
                                AND a.source_event_id = p.source_event_id
                          )
                    ) AS has_pending,
                    COALESCE((
                        SELECT SUM(e.applied_delta) FROM booking_events e
                        WHERE e.assignment_id::text = sa.id::text
                          AND e.event_type = 'rating_applied'
                    ), 0) AS applied_sum
            ) rt ON TRUE
            WHERE sa.performer_id = ANY(%s)
        )
    """

    @staticmethod
    def _history_row_to_dict(row: dict[str, Any]) -> dict[str, Any]:
        result = normalize_row(row)
        assert result is not None
        if result.get("timesheet_count") is not None:
            result["timesheet_count"] = int(result["timesheet_count"])
        if result.get("timesheet_hours") is not None:
            result["timesheet_hours"] = Decimal(str(result["timesheet_hours"])).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
        if result.get("rating_delta") is not None:
            result["rating_delta"] = Decimal(str(result["rating_delta"])).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
        if not result.get("rating_has_any"):
            result["rating_status"] = "none"
            result["rating_delta"] = Decimal("0.00")
        elif result.get("rating_has_pending"):
            result["rating_status"] = "pending"
            result["rating_delta"] = None
        else:
            result["rating_status"] = "applied"
            result["rating_delta"] = Decimal(str(result.get("rating_applied_sum") or 0)).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
        return result

    def _history_performer_ids(self, connection, person_id: int) -> list[str]:
        rows = connection.execute(
            """
            SELECT id FROM performers
            WHERE person_id = %s
               OR merged_into_performer_id IN (
                   SELECT id FROM performers WHERE person_id = %s
               )
            """,
            (person_id, person_id),
        ).fetchall()
        return [str(row["id"]) for row in rows]

    def list_booking_history(
        self,
        *,
        person_id: int,
        statuses: list[str] | None = None,
        starts_at_from: datetime | None = None,
        starts_at_to: datetime | None = None,
        cursor_starts_at: datetime | None = None,
        cursor_assignment_id: str | None = None,
        order: str = "desc",
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        order_sql = "ASC" if order == "asc" else "DESC"
        with self.connection() as connection:
            performer_ids = self._history_performer_ids(connection, person_id)
            if not performer_ids:
                return []
            params: list[Any] = [performer_ids]
            conditions: list[str] = []
            if statuses:
                conditions.append("booking_status = ANY(%s)")
                params.append(list(statuses))
            if starts_at_from is not None:
                conditions.append("starts_at >= %s")
                params.append(starts_at_from)
            if starts_at_to is not None:
                conditions.append("starts_at <= %s")
                params.append(starts_at_to)
            if cursor_starts_at is not None and cursor_assignment_id is not None:
                operator = ">" if order == "asc" else "<"
                conditions.append(f"(starts_at, assignment_id::text) {operator} (%s, %s)")
                params.extend([cursor_starts_at, cursor_assignment_id])
            params.append(int(limit) + 1)
            where_sql = (" WHERE " + " AND ".join(conditions)) if conditions else ""
            query = (
                self.BOOKING_HISTORY_BASE
                + """
                SELECT bb.*,
                       CASE
                           WHEN NOT bb.rating_has_any THEN 'none'
                           WHEN bb.rating_has_pending THEN 'pending'
                           ELSE 'applied'
                       END AS rating_status,
                       CASE
                           WHEN NOT bb.rating_has_any THEN 0.00
                           WHEN bb.rating_has_pending THEN NULL
                           ELSE ROUND(bb.rating_applied_sum, 2)
                       END AS rating_delta
                FROM booking_base bb
                """
                + where_sql
                + f" ORDER BY starts_at {order_sql}, assignment_id::text {order_sql} LIMIT %s"
            )
            rows = connection.execute(query, params).fetchall()
            return [self._history_row_to_dict(row) for row in rows]

    def get_booking_history_item(self, *, person_id: int, booking_id: str) -> dict[str, Any] | None:
        with self.connection() as connection:
            performer_ids = self._history_performer_ids(connection, person_id)
            if not performer_ids:
                return None
            query = (
                self.BOOKING_HISTORY_BASE
                + """
                SELECT bb.*,
                       CASE
                           WHEN NOT bb.rating_has_any THEN 'none'
                           WHEN bb.rating_has_pending THEN 'pending'
                           ELSE 'applied'
                       END AS rating_status,
                       CASE
                           WHEN NOT bb.rating_has_any THEN 0.00
                           WHEN bb.rating_has_pending THEN NULL
                           ELSE ROUND(bb.rating_applied_sum, 2)
                       END AS rating_delta
                FROM booking_base bb
                WHERE bb.assignment_id::text = %s
                LIMIT 1
                """
            )
            try:
                UUID(str(booking_id))
            except (ValueError, TypeError, AttributeError):
                return None
            row = connection.execute(query, (performer_ids, booking_id)).fetchone()
            return self._history_row_to_dict(row) if row is not None else None

    def get_booking_events(self, booking_id: str) -> list[dict[str, Any]]:
        with self.connection() as connection:
            rows = connection.execute(
                """
                SELECT event_type, occurred_at, metadata
                FROM booking_events
                WHERE assignment_id = %s::uuid
                  AND event_type IN ('booked', 'started', 'completed', 'cancelled')
                ORDER BY occurred_at, id
                """,
                (booking_id,),
            ).fetchall()
            return [
                {
                    "type": row["event_type"],
                    "occurred_at": row["occurred_at"],
                    "metadata": row["metadata"] or {},
                }
                for row in rows
            ]

    # ------------------------------------------------------------------
    # Expired offer sweep
    # ------------------------------------------------------------------
    OFFER_SWEEP_LOCK_KEY = 1330528567

    def _sweep_expired_offers_batch(
        self,
        *,
        moment: datetime,
        limit: int,
        cursor_expires_at: datetime | None = None,
        cursor_offer_id: str | None = None,
    ) -> tuple[int, int, int, datetime | None, str | None]:
        expired = 0
        failed = 0
        row_count = 0
        last_expires_at: datetime | None = None
        last_offer_id: str | None = None
        expired_campaign_ids: set[str] = set()
        with self.connection() as connection:
            params: list[Any] = [moment]
            cursor_sql = ""
            if cursor_expires_at is not None and cursor_offer_id is not None:
                cursor_sql = " AND (o.expires_at, o.id) > (%s, %s)"
                params.extend([cursor_expires_at, cursor_offer_id])
            params.append(limit)
            rows = connection.execute(
                f"""
                SELECT o.*,
                       (SELECT p.person_id FROM performers p WHERE p.id = o.performer_id) AS performer_person_id
                FROM shift_offers o
                WHERE o.status IN ('sent', 'viewed')
                  AND o.expires_at <= %s
                  {cursor_sql}
                ORDER BY o.expires_at, o.id
                LIMIT %s
                FOR UPDATE OF o SKIP LOCKED
                """,
                params,
            ).fetchall()
            row_count = len(rows)
            for raw in rows:
                offer = normalize_row(raw)
                assert offer is not None
                last_expires_at = offer.get("expires_at")
                last_offer_id = str(offer["id"])
                try:
                    with connection.transaction():
                        updated = connection.execute(
                            """
                            UPDATE shift_offers
                            SET status = 'expired', responded_at = %s
                            WHERE id = %s AND status IN ('sent', 'viewed')
                            RETURNING id
                            """,
                            (moment, offer["id"]),
                        ).fetchone()
                        if updated is None:
                            continue
                        event_id = str(uuid4())
                        self._emit_events(
                            connection,
                            [{
                                "topic": outbox_module.TOPIC_OFFER,
                                "aggregate_type": "offer",
                                "aggregate_id": str(offer["id"]),
                                "event_type": "operations.offer.lost",
                                "event_id": event_id,
                                "payload": {
                                    "offer_id": str(offer["id"]),
                                    "shift_id": str(offer["shift_id"]),
                                    "performer_id": str(offer["performer_id"]),
                                    "responded_at": utc_iso(moment),
                                    "reason": "expired",
                                },
                                "person_id": offer.get("performer_person_id"),
                                "assignment_id": None,
                                "occurred_at": moment,
                                "current_version": offer.get("version"),
                                "mirror": "offer",
                            }],
                        )
                    expired += 1
                    expired_campaign_ids.add(str(offer["campaign_id"]))
                    metrics.record_offer_sweep_expired(1)
                    logger.info(
                        "Expired offer swept",
                        extra={
                            "offer_id": str(offer["id"]),
                            "shift_id": str(offer["shift_id"]),
                            "event_id": event_id,
                            "result": "expired",
                        },
                    )
                except Exception:
                    failed += 1
                    metrics.record_offer_sweep("failed")
                    logger.exception(
                        "Failed to sweep expired offer",
                        extra={
                            "offer_id": str(offer["id"]),
                            "shift_id": str(offer["shift_id"]),
                            "result": "failed",
                            "error_code": "offer_sweep_row_failed",
                            "alert": "offer_sweep_failed",
                        },
                    )
            if expired_campaign_ids:
                connection.execute(
                    """
                    UPDATE offer_campaigns c
                    SET status = 'closed'
                    WHERE c.id = ANY(%s)
                      AND c.status = 'sent'
                      AND NOT EXISTS (
                          SELECT 1 FROM shift_offers o
                          WHERE o.campaign_id = c.id
                            AND o.status IN ('sent', 'viewed')
                      )
                    """,
                    (list(expired_campaign_ids),),
                )
        return expired, failed, row_count, last_expires_at, last_offer_id

    def sweep_expired_offers_once(
        self,
        *,
        now: datetime | None = None,
        batch_size: int | None = None,
    ) -> int:
        limit = int(batch_size or settings.offer_sweep_batch_size or 100)
        moment = now or utcnow()
        expired, _failed, _count, _last_at, _last_id = self._sweep_expired_offers_batch(
            moment=moment, limit=limit
        )
        return expired

    def sweep_expired_offers(
        self,
        *,
        now: datetime | None = None,
        batch_size: int | None = None,
        stop_event: Any = None,
        use_lock: bool = True,
    ) -> int:
        limit = int(batch_size or settings.offer_sweep_batch_size or 100)
        moment = now or utcnow()
        lock_connection = None
        locked = False
        total = 0
        if use_lock:
            lock_connection = psycopg.connect(
                settings.database_url, row_factory=dict_row, autocommit=True
            )
            try:
                locked = bool(
                    lock_connection.execute(
                        "SELECT pg_try_advisory_lock(%s) AS locked",
                        (self.OFFER_SWEEP_LOCK_KEY,),
                    ).fetchone()["locked"]
                )
            except Exception:
                lock_connection.close()
                raise
            if not locked:
                lock_connection.close()
                metrics.record_offer_sweep("locked")
                return 0
        cursor_expires_at: datetime | None = None
        cursor_offer_id: str | None = None
        try:
            while True:
                if stop_event is not None and stop_event.is_set():
                    break
                try:
                    expired, _failed, row_count, last_expires_at, last_offer_id = (
                        self._sweep_expired_offers_batch(
                            moment=moment,
                            limit=limit,
                            cursor_expires_at=cursor_expires_at,
                            cursor_offer_id=cursor_offer_id,
                        )
                    )
                except Exception:
                    metrics.record_offer_sweep("failed")
                    logger.exception(
                        "Offer sweep batch failed",
                        extra={"result": "failed", "error_code": "offer_sweep_batch_failed", "alert": "offer_sweep_failed"},
                    )
                    break
                total += expired
                if row_count < limit or last_expires_at is None or last_offer_id is None:
                    break
                cursor_expires_at = last_expires_at
                cursor_offer_id = last_offer_id
            metrics.record_offer_sweep("ok")
        finally:
            if lock_connection is not None:
                try:
                    if locked:
                        lock_connection.execute(
                            "SELECT pg_advisory_unlock(%s)", (self.OFFER_SWEEP_LOCK_KEY,)
                        )
                except Exception:
                    pass
                finally:
                    lock_connection.close()
        return total

    def summary(self) -> dict[str, int]:
        with self.connection() as connection:
            result = {}
            for table, key in (
                ("clients", "clients"), ("performers", "performers"), ("shifts", "shifts"),
                ("offer_campaigns", "offerCampaigns"), ("shift_offers", "offers"),
                ("shift_assignments", "assignments"), ("timesheets", "timesheets"),
            ):
                result[key] = connection.execute(f"SELECT count(*) AS count FROM {table}").fetchone()["count"]
            return result


storage = OperationalStorage()

class BookingError(Exception):
    """Domain error mapped to the public API error envelope."""

    def __init__(self, status_code: int, code: str, message: str | None = None, **extra: Any) -> None:
        super().__init__(code)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.extra = extra

    def detail(self) -> dict[str, Any]:
        result: dict[str, Any] = {"code": self.code}
        if self.message is not None:
            result["message"] = self.message
        result.update(self.extra)
        return result
