import os
import unittest
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from fastapi import Response


DATABASE_URL = os.getenv("OMS5_TEST_DATABASE_URL")


@unittest.skipUnless(DATABASE_URL, "OMS5_TEST_DATABASE_URL is required")
class PayableLifecycleTest(unittest.TestCase):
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
        self.storage.create_client({"id": self.head_id, "name": "Head", "external_id": None, "client_type_code": "head", "parent_client_id": None, "created_at": self.now})
        self.storage.create_client({"id": self.object_id, "name": "Object", "external_id": None, "client_type_code": "object", "parent_client_id": self.head_id, "created_at": self.now})
        self.person_id = int(uuid4().int % 900000000) + 1
        self.performer_id = str(uuid4())
        self.performer_ids = [self.performer_id]
        self.person_ids = [self.person_id]
        self.idempotency_keys: list[str] = []
        self.storage.sync_performer({
            "id": self.performer_id, "person_id": self.person_id, "display_name": "Performer",
            "email": None, "phone": None, "status": "active", "source_version": 1,
            "synced_at": self.now, "engagement_type": "self_employed",
            "engagement_type_validation_status": "verified", "funnel_stage": "PERFORMER_READY_FOOD",
            "medical_book_status": "food", "completed_shifts_count": 0, "documents_status": "verified",
        }, created=True)

    def tearDown(self):
        with self.storage.connection() as connection:
            if self.idempotency_keys:
                connection.execute("DELETE FROM api_idempotency_records WHERE key = ANY(%s)", (self.idempotency_keys,))
            connection.execute("DELETE FROM operations_outbox WHERE person_id = ANY(%s)", (self.person_ids,))
            connection.execute("DELETE FROM shifts WHERE client_id = ANY(%s)", ([self.head_id, self.object_id],))
            connection.execute("DELETE FROM clients WHERE id = ANY(%s)", ([self.head_id, self.object_id],))
            connection.execute("DELETE FROM performers WHERE id = ANY(%s)", (self.performer_ids,))

    def make_shift(self, *, starts_at=None) -> dict:
        starts = starts_at or (self.now + timedelta(days=2))
        shift = {
            "id": str(uuid4()), "client_id": self.object_id, "starts_at": starts,
            "ends_at": starts + timedelta(hours=8), "location": "loc",
            "required_performers_count": 1, "created_by_user_id": None, "status": "A20_SOURCING",
            "assigned_performer_id": None, "assigned_performer_person_id": None,
            "close_reason": None, "failure_reason": None, "auto_closed": False,
            "auto_close_reason": None, "created_at": self.now, "updated_at": self.now,
            "publish_at": self.now - timedelta(hours=1), "required_engagement_type": "self_employed",
            "required_medical_book_status": "non_food", "pay_rate": "400.00",
            "pay_currency": "RUB", "pay_unit": "hour", "rate_line_id": None,
            "description": None, "on_site_contact": None, "version": 0,
        }
        return self.storage.create_shift(shift)

    def book(self, shift_id: str) -> dict:
        key = str(uuid4())
        self.idempotency_keys.append(key)
        principal = {
            "user_id": str(uuid4()), "person_id": str(self.person_id),
            "display_name": "Performer", "roles": ["performer"], "type": "user",
        }
        return self.api.create_booking(shift_id, self.api.BookingCreate(), Response(), key, principal)

    def admin_principal(self) -> dict:
        return {
            "user_id": str(uuid4()), "person_id": str(self.person_id + 900000),
            "display_name": "Admin", "roles": ["administrator"], "type": "user",
        }

    def test_normal_completion_creates_payable_once_and_completed_event(self):
        shift = self.make_shift()
        booking = self.book(shift["id"])
        assignment_id = booking["booking_id"]
        principal = self.admin_principal()
        for target in ("A40_EXECUTION", "A50_VERIFY", "A60_SETTLE"):
            self.api.transition_shift(shift["id"], self.api.ShiftTransition(new_status=target), principal)
        with self.storage.connection() as connection:
            payable = connection.execute("SELECT * FROM performer_payables WHERE assignment_id = %s", (assignment_id,)).fetchone()
            assignment = connection.execute("SELECT * FROM shift_assignments WHERE id = %s", (assignment_id,)).fetchone()
            completed_events = connection.execute(
                "SELECT topic, event_type, aggregate_version, payload FROM operations_outbox WHERE assignment_id = %s AND event_type = 'operations.shift.completed' ORDER BY topic",
                (assignment_id,),
            ).fetchall()
        self.assertEqual(payable["status"], "owed")
        self.assertEqual(payable["reason"], "shift_completed")
        self.assertEqual(str(payable["amount"]), "3200.00")
        self.assertEqual(assignment["status"], "completed")
        self.assertIsNotNone(assignment["completed_at"])
        self.assertEqual({row["topic"] for row in completed_events}, {"operations.shift.v1", "operations.performer.v1"})
        shift_payload = next(row for row in completed_events if row["topic"] == "operations.shift.v1")["payload"]["payload"]
        self.assertEqual(shift_payload["completed_at"], self.api.utc_iso(assignment["completed_at"]))
        self.assertNotIn("completion_basis", shift_payload)

        self.api.transition_shift(shift["id"], self.api.ShiftTransition(new_status="A70_CONFIRM"), principal)
        self.api.transition_shift(shift["id"], self.api.ShiftTransition(new_status="A80_CLOSED", close_reason="paid"), principal)
        with self.storage.connection() as connection:
            payable_count = connection.execute("SELECT count(*) AS count FROM performer_payables WHERE assignment_id = %s", (assignment_id,)).fetchone()["count"]
            completed_count = connection.execute(
                "SELECT count(*) AS count FROM operations_outbox WHERE assignment_id = %s AND event_type = 'operations.shift.completed'",
                (assignment_id,),
            ).fetchone()["count"]
        self.assertEqual(payable_count, 1)
        self.assertEqual(completed_count, 2)

    def test_client_timesheet_missing_payable_and_paid_protection(self):
        shift = self.make_shift()
        booking = self.book(shift["id"])
        assignment_id = booking["booking_id"]
        old_start = self.now - timedelta(days=100)
        with self.storage.connection() as connection:
            connection.execute("UPDATE shifts SET starts_at = %s, ends_at = %s, publish_at = %s WHERE id = %s", (
                old_start, old_start + timedelta(hours=8), old_start - timedelta(hours=1), shift["id"],
            ))
            connection.execute("UPDATE shift_assignments SET starts_at = %s, ends_at = %s WHERE id = %s", (
                old_start, old_start + timedelta(hours=8), assignment_id,
            ))
        self.storage.auto_close_unfilled(self.now)
        with self.storage.connection() as connection:
            payable = connection.execute("SELECT * FROM performer_payables WHERE assignment_id = %s", (assignment_id,)).fetchone()
        self.assertEqual(payable["status"], "owed")
        self.assertEqual(payable["reason"], "client_timesheet_missing")
        with self.storage.connection() as connection:
            self.storage.outcome_correction_tx(
                connection,
                shift_id=shift["id"],
                close_reason="failed",
                failure_reason="client_timesheet_missing",
                reason="recheck",
                corrected_by_user_id=str(uuid4()),
                now=self.now,
            )
        with self.storage.connection() as connection:
            payable = connection.execute("SELECT status, reason FROM performer_payables WHERE assignment_id = %s", (assignment_id,)).fetchone()
        self.assertEqual(payable["status"], "owed")
        self.assertEqual(payable["reason"], "client_timesheet_missing")

        with self.storage.connection() as connection:
            connection.execute("UPDATE performer_payables SET status = 'paid', paid_at = now() WHERE assignment_id = %s", (assignment_id,))
        with self.storage.connection() as connection:
            self.storage.outcome_correction_tx(
                connection,
                shift_id=shift["id"],
                close_reason="failed",
                failure_reason="absence",
                reason="paid stays",
                corrected_by_user_id=str(uuid4()),
                now=self.now,
            )
        with self.storage.connection() as connection:
            payable = connection.execute("SELECT status FROM performer_payables WHERE assignment_id = %s", (assignment_id,)).fetchone()
        self.assertEqual(payable["status"], "paid")


if __name__ == "__main__":
    unittest.main()
