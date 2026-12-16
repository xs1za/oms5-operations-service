import os
import unittest
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from fastapi import HTTPException, Response


DATABASE_URL = os.getenv("OMS5_TEST_DATABASE_URL")


@unittest.skipUnless(DATABASE_URL, "OMS5_TEST_DATABASE_URL is required")
class BookingCancelTest(unittest.TestCase):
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
        self.other_object_id = str(uuid4())
        self.storage.create_client({"id": self.head_id, "name": "Head", "external_id": None, "client_type_code": "head", "parent_client_id": None, "created_at": self.now})
        self.storage.create_client({"id": self.object_id, "name": "Object", "external_id": None, "client_type_code": "object", "parent_client_id": self.head_id, "created_at": self.now})
        self.storage.create_client({"id": self.other_object_id, "name": "Other", "external_id": None, "client_type_code": "object", "parent_client_id": None, "created_at": self.now})
        self.person_id = int(uuid4().int % 900000000) + 1
        self.performer_id = str(uuid4())
        self.performer_ids = [self.performer_id]
        self.person_ids = [self.person_id]
        self.shift_ids: list[str] = []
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
            connection.execute("DELETE FROM operations_outbox WHERE payload->'payload'->>'shift_id' = ANY(%s)", (self.shift_ids,))
            connection.execute("DELETE FROM shifts WHERE client_id = ANY(%s)", ([self.head_id, self.object_id, self.other_object_id],))
            connection.execute("DELETE FROM clients WHERE id = ANY(%s)", ([self.head_id, self.object_id, self.other_object_id],))
            connection.execute("DELETE FROM performers WHERE id = ANY(%s)", (self.performer_ids,))

    def make_shift(self, *, starts_at=None, client_id=None) -> dict:
        starts = starts_at or (self.now + timedelta(days=2, seconds=len(self.shift_ids)))
        shift = {
            "id": str(uuid4()), "client_id": client_id or self.object_id,
            "starts_at": starts, "ends_at": starts + timedelta(hours=8),
            "location": "loc", "required_performers_count": 1, "created_by_user_id": None,
            "status": "A20_SOURCING", "assigned_performer_id": None,
            "assigned_performer_person_id": None, "close_reason": None, "failure_reason": None,
            "auto_closed": False, "auto_close_reason": None, "created_at": self.now,
            "updated_at": self.now, "publish_at": self.now - timedelta(hours=1),
            "required_engagement_type": "self_employed", "required_medical_book_status": "non_food",
            "pay_rate": "400.00", "pay_currency": "RUB", "pay_unit": "hour",
            "rate_line_id": None, "description": None, "on_site_contact": None, "version": 0,
        }
        created = self.storage.create_shift(shift)
        self.shift_ids.append(created["id"])
        return created

    def performer_principal(self, person_id=None) -> dict:
        return {
            "user_id": str(uuid4()),
            "person_id": str(person_id if person_id is not None else self.person_id),
            "display_name": "Performer", "roles": ["performer"], "type": "user",
        }

    def admin_principal(self) -> dict:
        return {
            "user_id": str(uuid4()), "person_id": str(self.person_id + 900000),
            "display_name": "Admin", "roles": ["administrator"], "type": "user",
        }

    def create_booking(self, shift_id: str) -> dict:
        key = str(uuid4())
        self.idempotency_keys.append(key)
        return self.api.create_booking(
            shift_id, self.api.BookingCreate(), Response(), key, self.performer_principal()
        )

    def cancel(self, booking_id: str, *, key=None, reason="schedule_conflict", comment=None, principal=None):
        idem_key = key or str(uuid4())
        if idem_key not in self.idempotency_keys:
            self.idempotency_keys.append(idem_key)
        return self.api.cancel_booking(
            booking_id,
            self.api.BookingCancelRequest(reason_code=reason, comment=comment),
            idem_key,
            principal or self.performer_principal(),
        )

    def test_late_and_timely_cancellation_and_idempotency(self):
        late_shift = self.make_shift(starts_at=self.now + timedelta(hours=12))
        booking = self.create_booking(late_shift["id"])
        key = str(uuid4())
        self.idempotency_keys.append(key)
        first = self.cancel(booking["booking_id"], key=key, comment="late")
        self.assertEqual(first["status"], "cancelled")
        self.assertEqual(first["cancelled_by"], "performer")
        self.assertEqual(first["shift"]["status"], "A20_SOURCING")
        self.assertEqual(first["rating_impact"], {"late_cancellation": True, "delta": -1.0, "status": "pending"})
        replay = self.cancel(booking["booking_id"], key=key, comment="late")
        self.assertEqual(first, replay)
        with self.assertRaises(HTTPException) as again:
            self.cancel(booking["booking_id"], reason="illness")
        self.assertEqual(again.exception.status_code, 409)
        self.assertEqual(again.exception.detail["code"], "booking_not_cancellable")
        with self.storage.connection() as connection:
            assignment = connection.execute("SELECT * FROM shift_assignments WHERE id = %s", (booking["booking_id"],)).fetchone()
            shift = connection.execute("SELECT * FROM shifts WHERE id = %s", (late_shift["id"],)).fetchone()
            events = connection.execute(
                """
                SELECT topic, event_type, payload, aggregate_version
                FROM operations_outbox
                WHERE assignment_id = %s AND event_type = 'operations.shift.assignment_cancelled'
                """,
                (booking["booking_id"],),
            ).fetchall()
        self.assertEqual(assignment["status"], "cancelled")
        self.assertEqual(assignment["cancelled_by"], "performer")
        self.assertEqual(assignment["cancel_reason_code"], "schedule_conflict")
        self.assertEqual(assignment["cancel_comment"], "late")
        self.assertIsNotNone(assignment["cancelled_at"])
        self.assertIsNotNone(assignment["removed_at"])
        self.assertEqual(shift["status"], "A20_SOURCING")
        self.assertIsNone(shift["assigned_performer_id"])
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["topic"], "operations.shift.v1")
        payload = events[0]["payload"]["payload"]
        self.assertTrue(payload["late_cancellation"])
        self.assertEqual(payload["cancelled_by"], "performer")
        self.assertEqual(payload["reason_code"], "schedule_conflict")
        self.assertEqual(payload["cancellation_deadline_hours"], 24)

        timely_shift = self.make_shift(starts_at=self.now + timedelta(days=4))
        timely_booking = self.create_booking(timely_shift["id"])
        timely = self.cancel(timely_booking["booking_id"], reason="other")
        self.assertEqual(timely["rating_impact"], {"late_cancellation": False, "delta": 0.0, "status": "none"})

    def test_cancellation_deadline_boundary(self):
        future_shift = self.make_shift(starts_at=self.now + timedelta(days=6))
        exact = self.storage.assign_shift(
            future_shift["id"], performer_id=self.performer_id, source="catalog", person_id=self.person_id
        )
        starts = future_shift["starts_at"]
        with self.storage.connection() as connection:
            on_time = self.storage.cancel_booking_tx(
                connection,
                assignment_id=exact["assignment"]["id"],
                performer_id=self.performer_id,
                reason_code="schedule_conflict",
                comment=None,
                now=starts - timedelta(hours=24),
            )
        self.assertFalse(on_time["late_cancellation"])
        self.assertEqual(on_time["rating_impact"]["status"], "none")

        future_shift_2 = self.make_shift(starts_at=self.now + timedelta(days=7))
        exact_late = self.storage.assign_shift(
            future_shift_2["id"], performer_id=self.performer_id, source="catalog", person_id=self.person_id
        )
        with self.storage.connection() as connection:
            one_microsecond_late = self.storage.cancel_booking_tx(
                connection,
                assignment_id=exact_late["assignment"]["id"],
                performer_id=self.performer_id,
                reason_code="schedule_conflict",
                comment=None,
                now=future_shift_2["starts_at"] - timedelta(hours=24) + timedelta(microseconds=1),
            )
        self.assertTrue(one_microsecond_late["late_cancellation"])

    def test_cancel_errors_started_closed_and_foreign(self):
        started_shift = self.make_shift(starts_at=self.now + timedelta(days=1))
        started_booking = self.create_booking(started_shift["id"])
        with self.storage.connection() as connection:
            connection.execute("UPDATE shifts SET starts_at = %s, ends_at = %s WHERE id = %s", (
                self.now - timedelta(hours=1), self.now + timedelta(hours=7), started_shift["id"],
            ))
        with self.assertRaises(HTTPException) as started:
            self.cancel(started_booking["booking_id"])
        self.assertEqual(started.exception.status_code, 410)
        self.assertEqual(started.exception.detail["code"], "shift_started")

        closed_shift = self.make_shift(starts_at=self.now + timedelta(days=4), client_id=self.other_object_id)
        closed_booking = self.create_booking(closed_shift["id"])
        with self.storage.connection() as connection:
            connection.execute("UPDATE shifts SET status = 'A80_CLOSED', close_reason = 'paid' WHERE id = %s", (closed_shift["id"],))
        with self.assertRaises(HTTPException) as closed:
            self.cancel(closed_booking["booking_id"])
        self.assertEqual(closed.exception.status_code, 409)
        self.assertEqual(closed.exception.detail["code"], "shift_closed")

        other_person = int(uuid4().int % 900000000) + 1
        other_performer = str(uuid4())
        self.person_ids.append(other_person)
        self.performer_ids.append(other_performer)
        self.storage.sync_performer({
            "id": other_performer, "person_id": other_person, "display_name": "Other",
            "email": None, "phone": None, "status": "active", "source_version": 1,
            "synced_at": self.now, "engagement_type": "self_employed",
            "engagement_type_validation_status": "verified", "funnel_stage": "PERFORMER_READY_FOOD",
            "medical_book_status": "food", "completed_shifts_count": 0, "documents_status": "verified",
        }, created=True)
        with self.assertRaises(HTTPException) as foreign:
            self.cancel(closed_booking["booking_id"], principal=self.performer_principal(other_person))
        self.assertEqual(foreign.exception.status_code, 404)
        self.assertEqual(foreign.exception.detail["code"], "booking_not_found")

    def test_offer_booking_cancellation_marks_won_offer_lost(self):
        shift = self.make_shift()
        campaign = self.api.create_offer_campaign(
            shift["id"],
            self.api.OfferCampaignCreate(performer_ids=[self.performer_id]),
            principal=self.admin_principal(),
        )
        token = campaign["offers"][0]["token"]
        accepted = self.api.accept_offer(token)
        booking_id = accepted["assignment"]["id"]
        cancelled = self.cancel(booking_id)
        self.assertEqual(cancelled["status"], "cancelled")
        with self.storage.connection() as connection:
            offer = connection.execute(
                "SELECT status, responded_at FROM shift_offers WHERE id = %s",
                (campaign["offers"][0]["id"],),
            ).fetchone()
            lost = connection.execute(
                """
                SELECT aggregate_version, payload FROM operations_outbox
                WHERE topic = 'operations.offer.v1' AND aggregate_id = %s AND event_type = 'operations.offer.lost'
                """,
                (campaign["offers"][0]["id"],),
            ).fetchone()
        self.assertEqual(offer["status"], "lost")
        self.assertIsNotNone(offer["responded_at"])
        self.assertIsNotNone(lost)
        self.assertEqual(lost["aggregate_version"], 3)
        self.assertEqual(lost["payload"]["payload"]["reason"], "cancelled")

    def test_operator_and_system_cancellation_events(self):
        operator_shift = self.make_shift()
        operator_booking = self.create_booking(operator_shift["id"])
        self.api.transition_shift(
            operator_shift["id"],
            self.api.ShiftTransition(new_status="A20_SOURCING", reason="operator reassign"),
            principal=self.admin_principal(),
        )
        with self.storage.connection() as connection:
            assignment = connection.execute("SELECT * FROM shift_assignments WHERE id = %s", (operator_booking["booking_id"],)).fetchone()
            shift = connection.execute("SELECT * FROM shifts WHERE id = %s", (operator_shift["id"],)).fetchone()
            event = connection.execute(
                "SELECT payload FROM operations_outbox WHERE assignment_id = %s AND event_type = 'operations.shift.assignment_cancelled'",
                (operator_booking["booking_id"],),
            ).fetchone()
        self.assertEqual(assignment["status"], "cancelled")
        self.assertEqual(assignment["cancelled_by"], "operator")
        self.assertIsNotNone(assignment["removed_at"])
        self.assertIsNotNone(assignment["cancel_reason_code"])
        self.assertEqual(shift["status"], "A20_SOURCING")
        self.assertIsNone(shift["assigned_performer_id"])
        self.assertFalse(event["payload"]["payload"]["late_cancellation"])

        system_shift = self.make_shift(starts_at=self.now + timedelta(days=4), client_id=self.other_object_id)
        system_booking = self.create_booking(system_shift["id"])
        self.api.transition_shift(
            system_shift["id"],
            self.api.ShiftTransition(new_status="A80_CLOSED", close_reason="canceled"),
            principal=self.admin_principal(),
        )
        with self.storage.connection() as connection:
            assignment = connection.execute("SELECT * FROM shift_assignments WHERE id = %s", (system_booking["booking_id"],)).fetchone()
            event = connection.execute(
                "SELECT payload FROM operations_outbox WHERE assignment_id = %s AND event_type = 'operations.shift.assignment_cancelled'",
                (system_booking["booking_id"],),
            ).fetchone()
        self.assertEqual(assignment["status"], "cancelled")
        self.assertEqual(assignment["cancelled_by"], "system")
        self.assertFalse(event["payload"]["payload"]["late_cancellation"])


if __name__ == "__main__":
    unittest.main()
