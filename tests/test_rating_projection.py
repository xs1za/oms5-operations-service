import json
import os
import unittest
from datetime import datetime, timedelta, timezone
from threading import Event
from unittest.mock import patch
from uuid import NAMESPACE_URL, uuid4, uuid5

from fastapi import Response


DATABASE_URL = os.getenv("OMS5_TEST_DATABASE_URL")


class FakeRatingMessage:
    def __init__(self, value: bytes, partition: int = 0, offset: int = 0):
        self._value = value
        self._partition = partition
        self._offset = offset

    def error(self):
        return None

    def topic(self):
        return "people.performer.rating.v1"

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def value(self):
        return self._value


@unittest.skipUnless(DATABASE_URL, "OMS5_TEST_DATABASE_URL is required")
class RatingProjectionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from app import booking_state
        from app import main as api
        from app.settings import settings
        from app.storage import storage

        settings.database_url = DATABASE_URL
        storage.migrate()
        cls.api = api
        cls.storage = storage
        cls.booking_state = booking_state
        api.emit = lambda *args, **kwargs: None
        api.publish_event = lambda *args, **kwargs: None

    def setUp(self):
        self.booking_state.reset_booking_state_cache()
        self.booking_state.get_booking_state = lambda pid: {
            "person_id": str(pid), "booking_blocked": False, "rating": 4.0, "block_reason": None,
        }
        self.now = datetime.now(timezone.utc)
        self.head_id = str(uuid4())
        self.object_id = str(uuid4())
        self.storage.create_client({
            "id": self.head_id, "name": "Head", "external_id": None,
            "client_type_code": "head", "parent_client_id": None, "created_at": self.now,
        })
        self.storage.create_client({
            "id": self.object_id, "name": "Object", "external_id": None,
            "client_type_code": "object", "parent_client_id": self.head_id,
            "created_at": self.now, "timezone": "Europe/Moscow", "address": "Address", "city": "Moscow",
        })
        self.person_id = int(uuid4().int % 900000000) + 1
        self.performer_id = str(uuid4())
        self.person_ids = [self.person_id]
        self.performer_ids = [self.performer_id]
        self.shift_ids: list[str] = []
        self.assignment_ids: list[str] = []
        self.idempotency_keys: list[str] = []
        self.failed_event_ids: list[str] = []
        self.storage.sync_performer({
            "id": self.performer_id, "person_id": self.person_id, "display_name": "Performer",
            "email": None, "phone": None, "status": "active", "source_version": 1,
            "synced_at": self.now, "engagement_type": "self_employed",
            "engagement_type_validation_status": "verified",
            "funnel_stage": "PERFORMER_READY_FOOD", "medical_book_status": "food",
            "completed_shifts_count": 0, "documents_status": "verified",
        }, created=True)

    def tearDown(self):
        with self.storage.connection() as connection:
            if self.idempotency_keys:
                connection.execute("DELETE FROM api_idempotency_records WHERE key = ANY(%s)", (self.idempotency_keys,))
            if self.failed_event_ids:
                connection.execute("DELETE FROM person_event_failed WHERE event_id = ANY(%s)", (self.failed_event_ids,))
            connection.execute("DELETE FROM operations_outbox WHERE person_id = ANY(%s)", (self.person_ids,))
            connection.execute(
                "DELETE FROM shifts WHERE client_id = ANY(%s)", ([self.head_id, self.object_id],)
            )
            connection.execute(
                "DELETE FROM clients WHERE id = ANY(%s)", ([self.head_id, self.object_id],)
            )
            connection.execute("DELETE FROM performers WHERE id = ANY(%s)", (self.performer_ids,))

    def performer_principal(self) -> dict:
        return {
            "user_id": str(uuid4()), "person_id": str(self.person_id),
            "display_name": "Performer", "roles": ["performer"], "type": "user",
        }

    def operator_principal(self, roles=None) -> dict:
        return {
            "user_id": str(uuid4()), "person_id": str(self.person_id + 500000),
            "display_name": "Operator", "roles": roles or ["administrator"], "type": "user",
        }

    def make_shift(self) -> dict:
        starts = self.now + timedelta(days=2, seconds=len(self.shift_ids))
        shift = {
            "id": str(uuid4()), "client_id": self.object_id,
            "starts_at": starts, "ends_at": starts + timedelta(hours=8),
            "location": "loc", "required_performers_count": 1,
            "created_by_user_id": None, "status": "A20_SOURCING",
            "assigned_performer_id": None, "assigned_performer_person_id": None,
            "close_reason": None, "failure_reason": None,
            "auto_closed": False, "auto_close_reason": None,
            "created_at": self.now, "updated_at": self.now,
            "publish_at": self.now - timedelta(hours=1),
            "required_engagement_type": "self_employed",
            "required_medical_book_status": "non_food",
            "pay_rate": "400.00", "pay_currency": "RUB", "pay_unit": "hour",
            "rate_line_id": None, "description": None, "on_site_contact": None, "version": 0,
        }
        created = self.storage.create_shift(shift)
        self.shift_ids.append(created["id"])
        return created

    def book(self, shift_id: str) -> dict:
        key = str(uuid4())
        self.idempotency_keys.append(key)
        result = self.api.create_booking(
            shift_id, self.api.BookingCreate(), Response(), key, self.performer_principal()
        )
        self.assignment_ids.append(result["booking_id"])
        return result

    def complete_booking(self, transition_to_settle=True) -> tuple[dict, str]:
        shift = self.make_shift()
        booking = self.book(shift["id"])
        assignment_id = booking["booking_id"]
        principal = self.operator_principal()
        for target in ("A40_EXECUTION", "A50_VERIFY"):
            self.api.transition_shift(shift["id"], self.api.ShiftTransition(new_status=target), principal)
        if transition_to_settle:
            self.api.transition_shift(shift["id"], self.api.ShiftTransition(new_status="A60_SETTLE"), principal)
        return shift, assignment_id

    def outbox_event_id(self, assignment_id: str, event_type: str) -> str:
        with self.storage.connection() as connection:
            row = connection.execute(
                """
                SELECT event_id FROM operations_outbox
                WHERE assignment_id = %s AND topic = 'operations.shift.v1' AND event_type = %s
                ORDER BY aggregate_version DESC LIMIT 1
                """,
                (assignment_id, event_type),
            ).fetchone()
        return str(row["event_id"])

    def envelope(
        self,
        assignment_id: str,
        shift_id: str,
        source_event_id: str,
        *,
        reason="completed",
        delta=0.2,
        event_id=None,
        version=1,
        occurred_at=None,
        person_id=None,
        assignment_payload_id=None,
    ) -> dict:
        occurred = occurred_at or (self.now - timedelta(minutes=1))
        rating_event_id = event_id or str(uuid4())
        return {
            "event_id": str(uuid4()),
            "event_type": "people.performer.rating_applied.v1",
            "schema_version": 1,
            "occurred_at": self.api.utc_iso(self.now),
            "aggregate_type": "assignment",
            "aggregate_id": assignment_id,
            "aggregate_version": version,
            "payload": {
                "event_id": rating_event_id,
                "source_event_id": source_event_id,
                "person_id": str(person_id if person_id is not None else self.person_id),
                "assignment_id": assignment_payload_id or assignment_id,
                "shift_id": shift_id,
                "reason": reason,
                "applied_delta": float(delta),
                "occurred_at": self.api.utc_iso(occurred),
                "aggregate_version": version,
            },
        }

    def failed_row(self, envelope: dict) -> dict | None:
        event_id = envelope.get("event_id") if isinstance(envelope, dict) else None
        try:
            from uuid import UUID
            UUID(str(event_id))
        except Exception:
            from uuid import NAMESPACE_URL, uuid5
            import json
            event_id = str(uuid5(NAMESPACE_URL, f"oms5-rating-invalid:{json.dumps(envelope, sort_keys=True, default=str)}"))
        with self.storage.connection() as connection:
            return connection.execute(
                "SELECT * FROM person_event_failed WHERE event_id = %s::uuid", (event_id,)
            ).fetchone()

    def test_completed_pending_applied_duplicate_and_manual_adjustment_sum(self):
        shift, assignment_id = self.complete_booking()
        source_event_id = self.outbox_event_id(assignment_id, "operations.shift.completed")
        item = self.storage.list_booking_history(person_id=self.person_id, limit=20)[0]
        self.assertEqual(item["rating_status"], "pending")
        self.assertIsNone(item["rating_delta"])

        envelope = self.envelope(assignment_id, shift["id"], source_event_id, reason="completed", delta=0.2)
        self.assertEqual(self.storage.apply_rating_applied_event(envelope), "applied")
        item = self.storage.list_booking_history(person_id=self.person_id, limit=20)[0]
        self.assertEqual(item["rating_status"], "applied")
        self.assertEqual(item["rating_delta"], self.api.Decimal("0.20"))
        self.assertEqual(self.storage.apply_rating_applied_event(envelope), "duplicate")
        with self.storage.connection() as connection:
            applied_count = connection.execute(
                "SELECT count(*) AS count FROM booking_events WHERE assignment_id = %s AND event_type = 'rating_applied'",
                (assignment_id,),
            ).fetchone()["count"]
        self.assertEqual(applied_count, 1)

        principal = self.operator_principal()
        self.api.transition_shift(shift["id"], self.api.ShiftTransition(new_status="A70_CONFIRM"), principal)
        self.api.transition_shift(
            shift["id"], self.api.ShiftTransition(new_status="A80_CLOSED", close_reason="paid"), principal
        )
        with self.storage.connection() as connection:
            result = self.storage.outcome_correction_tx(
                connection,
                shift_id=shift["id"],
                close_reason="failed",
                failure_reason="absence",
                reason="manual",
                corrected_by_user_id=str(uuid4()),
                now=self.now,
            )
        self.assertEqual(result["previous_rating_effect"], "completed")
        self.assertEqual(result["rating_effect"], "none")
        outcome_source = self.outbox_event_id(assignment_id, "operations.shift.outcome_corrected")
        manual = self.envelope(
            assignment_id, shift["id"], outcome_source,
            reason="manual_adjustment", delta=-0.2, version=2,
        )
        self.assertEqual(self.storage.apply_rating_applied_event(manual), "applied")
        item = self.storage.list_booking_history(person_id=self.person_id, limit=20)[0]
        self.assertEqual(item["rating_status"], "applied")
        self.assertEqual(item["rating_delta"], self.api.Decimal("0.00"))

    def test_late_cancel_creates_pending_bound_to_outbox_event(self):
        shift = self.make_shift()
        with self.storage.connection() as connection:
            near_start = self.now + timedelta(hours=1)
            connection.execute(
                "UPDATE shifts SET starts_at = %s, ends_at = %s WHERE id = %s",
                (near_start, near_start + timedelta(hours=8), shift["id"]),
            )
        booking = self.book(shift["id"])
        assignment_id = booking["booking_id"]
        key = str(uuid4())
        self.idempotency_keys.append(key)
        self.api.cancel_booking(
            assignment_id,
            self.api.BookingCancelRequest(reason_code="illness"),
            key,
            self.performer_principal(),
        )
        source_event_id = self.outbox_event_id(assignment_id, "operations.shift.assignment_cancelled")
        with self.storage.connection() as connection:
            pending = connection.execute(
                """
                SELECT source_event_id, metadata FROM booking_events
                WHERE assignment_id = %s AND event_type = 'rating_pending'
                """,
                (assignment_id,),
            ).fetchone()
            cancelled = connection.execute(
                """
                SELECT metadata FROM booking_events
                WHERE assignment_id = %s AND event_type = 'cancelled'
                """,
                (assignment_id,),
            ).fetchone()
        self.assertEqual(str(pending["source_event_id"]), source_event_id)
        self.assertEqual(pending["metadata"], {"reason": "late_cancel"})
        self.assertEqual(cancelled["metadata"], {"cancel_reason_code": "illness", "cancelled_by": "performer"})
        envelope = self.envelope(
            assignment_id, shift["id"], source_event_id,
            reason="late_cancel", delta=-1.0,
        )
        self.assertEqual(self.storage.apply_rating_applied_event(envelope), "applied")
        item = self.storage.get_booking_history_item(person_id=self.person_id, booking_id=assignment_id)
        self.assertEqual(item["rating_status"], "applied")
        self.assertEqual(item["rating_delta"], self.api.Decimal("-1.00"))

    def test_projection_errors_contract_and_missing_records(self):
        shift, assignment_id = self.complete_booking()
        completed_source = self.outbox_event_id(assignment_id, "operations.shift.completed")

        missing_pending = self.envelope(
            assignment_id, shift["id"], str(uuid4()), reason="completed", delta=0.2
        )
        self.failed_event_ids.append(missing_pending["event_id"])
        self.assertEqual(self.storage.apply_rating_applied_event(missing_pending), "failed")
        self.assertEqual(self.failed_row(missing_pending)["error_code"], "rating_pending_not_found")

        unknown_assignment = self.envelope(
            str(uuid4()), shift["id"], str(uuid4()), reason="completed", delta=0.2
        )
        self.failed_event_ids.append(unknown_assignment["event_id"])
        self.assertEqual(self.storage.apply_rating_applied_event(unknown_assignment), "ignored")
        self.assertEqual(self.failed_row(unknown_assignment)["error_code"], "assignment_not_found")

        future = self.envelope(
            assignment_id, shift["id"], completed_source,
            reason="completed", delta=0.2, occurred_at=self.now + timedelta(hours=1),
        )
        self.failed_event_ids.append(future["event_id"])
        self.assertEqual(self.storage.apply_rating_applied_event(future), "failed")
        self.assertEqual(self.failed_row(future)["error_code"], "occurred_at_future")

        invalid_uuid = self.envelope(
            assignment_id, shift["id"], str(uuid4()),
            reason="completed", delta=0.2, assignment_payload_id="not-a-uuid",
        )
        self.failed_event_ids.append(invalid_uuid["event_id"])
        self.assertEqual(self.storage.apply_rating_applied_event(invalid_uuid), "failed")
        self.assertEqual(self.failed_row(invalid_uuid)["error_code"], "assignment_id_invalid")

        with self.storage.connection() as connection:
            applied = connection.execute(
                "SELECT count(*) AS count FROM booking_events WHERE assignment_id = %s AND event_type = 'rating_applied'",
                (assignment_id,),
            ).fetchone()["count"]
        self.assertEqual(applied, 0)

    def test_contract_errors_require_envelope_occurred_at_and_dedupe_failed_metric(self):
        from app import metrics

        shift, assignment_id = self.complete_booking()
        source_event_id = self.outbox_event_id(assignment_id, "operations.shift.completed")
        missing_envelope_ts = self.envelope(assignment_id, shift["id"], source_event_id)
        missing_envelope_ts.pop("occurred_at")
        self.failed_event_ids.append(missing_envelope_ts["event_id"])
        before = metrics.METRICS_REGISTRY.get_sample_value("oms5_rating_projection_total", {"result": "failed"}) or 0
        self.assertEqual(self.storage.apply_rating_applied_event(missing_envelope_ts), "failed")
        self.assertEqual(self.failed_row(missing_envelope_ts)["error_code"], "occurred_at_invalid")
        self.assertEqual(self.storage.apply_rating_applied_event(missing_envelope_ts), "failed")
        after = metrics.METRICS_REGISTRY.get_sample_value("oms5_rating_projection_total", {"result": "failed"}) or 0
        self.assertEqual(after - before, 1)

    def test_small_clock_skew_is_accepted_but_far_future_is_rejected(self):
        shift, assignment_id = self.complete_booking()
        source_event_id = self.outbox_event_id(assignment_id, "operations.shift.completed")
        skewed = self.envelope(
            assignment_id, shift["id"], source_event_id,
            reason="completed", delta=0.2, occurred_at=datetime.now(timezone.utc) + timedelta(seconds=30),
        )
        skewed["occurred_at"] = self.api.utc_iso(datetime.now(timezone.utc) + timedelta(seconds=30))
        self.assertEqual(self.storage.apply_rating_applied_event(skewed), "applied")
        item = self.storage.get_booking_history_item(person_id=self.person_id, booking_id=assignment_id)
        self.assertEqual(item["rating_status"], "applied")
        self.assertEqual(item["rating_delta"], self.api.Decimal("0.20"))

        with self.assertRaises(ValueError) as error:
            self.storage._parse_rating_timestamp(
                self.api.utc_iso(datetime.now(timezone.utc) + timedelta(minutes=5)),
                datetime.now(timezone.utc),
            )
        self.assertEqual(str(error.exception), "occurred_at_future")

    def run_rating_consumer(self, messages: list[FakeRatingMessage]):
        from app import rating_projection_consumer

        stop = Event()
        committed: list[tuple[int, int]] = []
        seeks: list[tuple[int, int]] = []
        closed = {"value": False}

        class FakeConsumer:
            def __init__(self, config):
                self.config = config
                self.queue = list(messages)

            def subscribe(self, topics):
                self.topics = topics

            def poll(self, timeout):
                if self.queue:
                    return self.queue.pop(0)
                stop.set()
                return None

            def commit(self, message=None, asynchronous=False):
                committed.append((message.partition(), message.offset()))

            def seek(self, partition):
                seeks.append((int(partition.partition), int(partition.offset)))

            def close(self):
                closed["value"] = True

        with (
            patch.object(rating_projection_consumer, "Consumer", FakeConsumer),
            patch.object(rating_projection_consumer, "RETRY_DELAY_SECONDS", 0.01),
            patch.object(rating_projection_consumer, "_initial_offset_reset", return_value="earliest"),
        ):
            rating_projection_consumer.run_rating_projection_consumer(stop_event=stop)
        return committed, seeks, closed["value"], rating_projection_consumer

    def test_consumer_invalid_json_commit_and_duplicate_metric(self):
        from app import metrics

        raw = b"{broken rating json"
        failed_id = str(uuid5(NAMESPACE_URL, f"oms5-rating-invalid-raw:{raw.decode('utf-8')}"))
        self.failed_event_ids.append(failed_id)
        before = metrics.METRICS_REGISTRY.get_sample_value("oms5_rating_projection_total", {"result": "failed"}) or 0
        committed, seeks, closed, _consumer = self.run_rating_consumer([FakeRatingMessage(raw, offset=7)])
        self.assertTrue(closed)
        self.assertEqual(seeks, [])
        self.assertEqual(committed, [(0, 7)])
        with self.storage.connection() as connection:
            failed = connection.execute(
                "SELECT error_code FROM person_event_failed WHERE event_id = %s::uuid", (failed_id,)
            ).fetchone()
        self.assertEqual(failed["error_code"], "invalid_json")

        committed, seeks, closed, _consumer = self.run_rating_consumer([FakeRatingMessage(raw, offset=7)])
        self.assertTrue(closed)
        self.assertEqual(seeks, [])
        self.assertEqual(committed, [(0, 7)])
        after = metrics.METRICS_REGISTRY.get_sample_value("oms5_rating_projection_total", {"result": "failed"}) or 0
        self.assertEqual(after - before, 1)

    def test_consumer_invalid_json_storage_failure_rewinds_without_committing(self):
        with patch.object(
            self.storage,
            "record_person_event_failed",
            side_effect=RuntimeError("simulated database outage"),
        ):
            committed, seeks, closed, _consumer = self.run_rating_consumer([FakeRatingMessage(b"{broken", offset=8)])
        self.assertTrue(closed)
        self.assertEqual(committed, [])
        self.assertEqual(seeks, [(0, 8)])

    def test_consumer_db_retry_exhaustion_records_failure_and_commits(self):
        from app import rating_projection_consumer
        from app.settings import settings

        event = {"event_id": str(uuid4()), "payload": {"assignment_id": str(uuid4())}}
        self.failed_event_ids.append(event["event_id"])
        original_attempts = settings.person_consumer_max_attempts
        settings.person_consumer_max_attempts = 2
        try:
            with patch.object(
                rating_projection_consumer,
                "apply_rating_message",
                side_effect=RuntimeError("simulated database outage"),
            ):
                committed, seeks, closed, _consumer = self.run_rating_consumer([
                    FakeRatingMessage(json.dumps(event).encode(), offset=5),
                ])
        finally:
            settings.person_consumer_max_attempts = original_attempts
        self.assertTrue(closed)
        self.assertEqual(seeks, [])
        self.assertEqual(committed, [(0, 5)])
        with self.storage.connection() as connection:
            failed = connection.execute(
                "SELECT error_code, attempts FROM person_event_failed WHERE event_id = %s::uuid",
                (event["event_id"],),
            ).fetchone()
        self.assertEqual(failed["error_code"], "rating_projection_db_error")
        self.assertEqual(failed["attempts"], 2)

    def test_consumer_db_retry_and_failure_write_error_rewinds(self):
        from app import rating_projection_consumer
        from app.settings import settings

        event = {"event_id": str(uuid4()), "payload": {}}
        original_attempts = settings.person_consumer_max_attempts
        settings.person_consumer_max_attempts = 2
        try:
            with (
                patch.object(
                    rating_projection_consumer,
                    "apply_rating_message",
                    side_effect=RuntimeError("simulated database outage"),
                ),
                patch.object(
                    self.storage,
                    "record_person_event_failed",
                    side_effect=RuntimeError("simulated database outage"),
                ),
            ):
                committed, seeks, closed, _consumer = self.run_rating_consumer([
                    FakeRatingMessage(json.dumps(event).encode(), offset=6),
                ])
        finally:
            settings.person_consumer_max_attempts = original_attempts
        self.assertTrue(closed)
        self.assertEqual(committed, [])
        self.assertEqual(seeks, [(0, 6)])


if __name__ == "__main__":
    unittest.main()
