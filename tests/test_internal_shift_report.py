import os
import unittest
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from fastapi import Response


DATABASE_URL = os.getenv("OMS5_TEST_DATABASE_URL")


@unittest.skipUnless(DATABASE_URL, "OMS5_TEST_DATABASE_URL is required")
class InternalShiftReportTest(unittest.TestCase):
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
        self.idempotency_keys: list[str] = []
        self.storage.sync_performer({
            "id": self.performer_id, "person_id": self.person_id, "display_name": "Сидоров Иван",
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
            "display_name": "Сидоров Иван", "roles": ["performer"], "type": "user",
        }

    def make_shift(self, starts_at: datetime, **overrides) -> dict:
        shift = {
            "id": str(uuid4()), "client_id": self.object_id,
            "starts_at": starts_at, "ends_at": starts_at + timedelta(hours=8),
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
        shift.update(overrides)
        return self.storage.create_shift(shift)

    def test_internal_shifts_include_assigned_performer_and_payable_fields(self):
        shift = self.make_shift(self.now + timedelta(days=2))
        key = str(uuid4())
        self.idempotency_keys.append(key)
        booking = self.api.create_booking(
            shift["id"], self.api.BookingCreate(), Response(), key, self.performer_principal()
        )
        assignment_id = booking["booking_id"]
        old_start = self.now - timedelta(days=100)
        with self.storage.connection() as connection:
            connection.execute(
                "UPDATE shifts SET starts_at = %s, ends_at = %s, publish_at = %s WHERE id = %s",
                (old_start, old_start + timedelta(hours=8), old_start - timedelta(hours=1), shift["id"]),
            )
            connection.execute(
                "UPDATE shift_assignments SET starts_at = %s, ends_at = %s WHERE id = %s",
                (old_start, old_start + timedelta(hours=8), assignment_id),
            )
        self.storage.auto_close_unfilled(self.now)
        no_payable_shift = self.make_shift(
            old_start + timedelta(days=1),
            status="A30_CHOICE",
            assigned_performer_id=self.performer_id,
            assigned_performer_person_id=self.person_id,
        )
        outside_shift = self.make_shift(self.now - timedelta(days=300))
        rows = self.api.list_internal_shifts(
            starts_at_from=old_start - timedelta(hours=1),
            starts_at_to=old_start + timedelta(days=2),
            _internal=None,
        )
        by_id = {row["id"]: row for row in rows}
        self.assertIn(shift["id"], by_id)
        self.assertIn(no_payable_shift["id"], by_id)
        self.assertNotIn(outside_shift["id"], by_id)
        closed = by_id[shift["id"]]
        self.assertEqual(closed["failure_reason"], "client_timesheet_missing")
        self.assertEqual(closed["assigned_performer_id"], self.performer_id)
        self.assertEqual(closed["assigned_person_id"], str(self.person_id))
        self.assertEqual(closed["assigned_display_name"], "Сидоров Иван")
        self.assertEqual(closed["payable_status"], "owed")
        self.assertEqual(closed["payable_reason"], "client_timesheet_missing")
        self.assertEqual(closed["payable_amount"], "3200.00")
        self.assertEqual(closed["payable_currency"], "RUB")
        self.assertIsNotNone(closed["payable_id"])
        self.assertEqual(closed["starts_at"], old_start)
        self.assertEqual(closed["ends_at"], old_start + timedelta(hours=8))

        without_payable = by_id[no_payable_shift["id"]]
        self.assertEqual(without_payable["assigned_person_id"], str(self.person_id))
        self.assertEqual(without_payable["assigned_display_name"], "Сидоров Иван")
        for field_name in ("payable_id", "payable_amount", "payable_currency", "payable_status", "payable_reason"):
            self.assertIsNone(without_payable[field_name])

        model = self.api.InternalShiftRead.model_validate(closed)
        self.assertEqual(model.assigned_person_id, str(self.person_id))
        self.assertEqual(model.payable_amount, "3200.00")
        self.assertEqual(model.payable_status, "owed")


if __name__ == "__main__":
    unittest.main()
