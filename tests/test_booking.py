import os
import unittest
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import psycopg
from fastapi import HTTPException, Response


DATABASE_URL = os.getenv("OMS5_TEST_DATABASE_URL")


@unittest.skipUnless(DATABASE_URL, "OMS5_TEST_DATABASE_URL is required")
class BookingApiTest(unittest.TestCase):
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
        self.storage.create_client({"id": self.object_id, "name": "Object", "external_id": None, "client_type_code": "object", "parent_client_id": self.head_id, "created_at": self.now, "timezone": "Europe/Moscow", "address": "Address", "city": "Moscow", "country_code": "RU"})
        self.storage.create_client({"id": self.other_object_id, "name": "Other", "external_id": None, "client_type_code": "object", "parent_client_id": None, "created_at": self.now})
        self.person_id = int(uuid4().int % 900000000) + 1
        self.performer_id = str(uuid4())
        self.performer_ids = [self.performer_id]
        self.person_ids = [self.person_id]
        self.shift_ids: list[str] = []
        self.idempotency_keys: list[str] = []
        self._create_performer(self.performer_id, self.person_id)

    def tearDown(self):
        with self.storage.connection() as connection:
            if self.idempotency_keys:
                connection.execute("DELETE FROM api_idempotency_records WHERE key = ANY(%s)", (self.idempotency_keys,))
            connection.execute("DELETE FROM operations_outbox WHERE person_id = ANY(%s)", (self.person_ids,))
            connection.execute("DELETE FROM shifts WHERE client_id = ANY(%s)", ([self.head_id, self.object_id, self.other_object_id],))
            connection.execute("DELETE FROM clients WHERE id = ANY(%s)", ([self.head_id, self.object_id, self.other_object_id],))
            connection.execute("DELETE FROM performers WHERE id = ANY(%s)", (self.performer_ids,))

    def _create_performer(self, performer_id: str, person_id: int, **overrides) -> None:
        payload = {
            "id": performer_id,
            "person_id": person_id,
            "display_name": "Performer",
            "email": None,
            "phone": None,
            "status": "active",
            "source_version": 1,
            "synced_at": self.now,
            "engagement_type": "self_employed",
            "engagement_type_validation_status": "verified",
            "funnel_stage": "PERFORMER_READY_FOOD",
            "medical_book_status": "food",
            "completed_shifts_count": 0,
            "documents_status": "verified",
            **overrides,
        }
        self.storage.sync_performer(payload, created=True)

    def performer_principal(self, person_id: int | None = None) -> dict:
        return {
            "user_id": str(uuid4()),
            "person_id": str(person_id if person_id is not None else self.person_id),
            "display_name": "Performer",
            "roles": ["performer"],
            "type": "user",
        }

    def operator_principal(self, roles: list[str] | None = None) -> dict:
        return {
            "user_id": str(uuid4()),
            "person_id": str(self.person_id + 500000),
            "display_name": "Operator",
            "roles": roles or ["manager"],
            "type": "user",
        }

    def make_shift(self, *, client_id=None, starts_at=None, status="A20_SOURCING", publish_at="now", pay_rate="400.00", pay_unit="hour", duration_hours=8) -> dict:
        starts = starts_at or (self.now + timedelta(days=2, seconds=len(self.shift_ids)))
        publish = self.now - timedelta(hours=1) if publish_at == "now" else publish_at
        shift = {
            "id": str(uuid4()),
            "client_id": client_id or self.object_id,
            "starts_at": starts,
            "ends_at": starts + timedelta(hours=duration_hours),
            "location": "loc",
            "required_performers_count": 1,
            "created_by_user_id": None,
            "status": status,
            "assigned_performer_id": None,
            "assigned_performer_person_id": None,
            "close_reason": None,
            "failure_reason": None,
            "auto_closed": False,
            "auto_close_reason": None,
            "created_at": self.now,
            "updated_at": self.now,
            "publish_at": publish,
            "required_engagement_type": "self_employed",
            "required_medical_book_status": "non_food",
            "pay_rate": pay_rate,
            "pay_currency": "RUB",
            "pay_unit": pay_unit,
            "rate_line_id": None,
            "description": "desc",
            "on_site_contact": "contact",
            "version": 0,
        }
        created = self.storage.create_shift(shift)
        self.shift_ids.append(created["id"])
        return created

    def book(self, shift_id: str, *, principal=None, comment="hello", key=None) -> tuple[dict, Response]:
        idem_key = key or str(uuid4())
        if idem_key not in self.idempotency_keys:
            self.idempotency_keys.append(idem_key)
        response = Response()
        result = self.api.create_booking(
            shift_id,
            self.api.BookingCreate(comment=comment),
            response,
            idem_key,
            principal or self.performer_principal(),
        )
        return result, response

    def test_booking_creates_snapshot_location_and_events(self):
        shift = self.make_shift(starts_at=self.now + timedelta(days=5))
        result, response = self.book(shift["id"])
        self.assertEqual(response.headers["Location"], f"/v1/bookings/{result['booking_id']}")
        self.assertEqual(result["status"], "booked")
        self.assertEqual(result["source"], "catalog")
        self.assertEqual(result["engagement_type"], "self_employed")
        self.assertEqual(result["pay"], {"rate": "400.00", "currency": "RUB", "unit": "hour", "total": "3200.00"})
        self.assertEqual(
            result["cancellation"]["allowed_until"],
            self.api.utc_iso(shift["starts_at"] - timedelta(hours=24)),
        )
        self.assertEqual(result["cancellation"]["deadline_hours"], 24)
        self.assertEqual(result["shift"]["status"], "A30_CHOICE")
        self.assertEqual(result["shift"]["timezone"], "Europe/Moscow")
        with self.storage.connection() as connection:
            assignment = connection.execute("SELECT * FROM shift_assignments WHERE id = %s", (result["booking_id"],)).fetchone()
            history = connection.execute("SELECT metadata FROM shift_status_history WHERE shift_id = %s ORDER BY occurred_at DESC LIMIT 1", (shift["id"],)).fetchone()
            outbox = connection.execute(
                """
                SELECT topic, event_type, aggregate_version
                FROM operations_outbox
                WHERE assignment_id = %s ORDER BY topic
                """,
                (result["booking_id"],),
            ).fetchall()
        self.assertEqual(assignment["source"], "catalog")
        self.assertIsNone(assignment["offer_id"])
        self.assertEqual(assignment["pay_total"], self.api.Decimal("3200.00"))
        self.assertEqual(assignment["status"], "assigned")
        self.assertEqual(history["metadata"], {"source": "catalog"})
        self.assertIn(("operations.shift.v1", "operations.shift.assigned", 1), [(row["topic"], row["event_type"], row["aggregate_version"]) for row in outbox])
        self.assertIn(("operations.performer.v1", "operations.shift.assigned", 1), [(row["topic"], row["event_type"], row["aggregate_version"]) for row in outbox])

    def test_idempotency_replay_reuse_and_validation(self):
        shift = self.make_shift()
        key = str(uuid4())
        first, _ = self.book(shift["id"], key=key, comment="same")
        replay, _ = self.book(shift["id"], key=key, comment="same")
        self.assertEqual(first["booking_id"], replay["booking_id"])
        with self.assertRaises(HTTPException) as reuse:
            self.book(shift["id"], key=key, comment="different")
        self.assertEqual(reuse.exception.status_code, 409)
        self.assertEqual(reuse.exception.detail["code"], "idempotency_key_reuse")
        with self.assertRaises(HTTPException) as missing:
            self.api.create_booking(shift["id"], self.api.BookingCreate(), Response(), None, self.performer_principal())
        self.assertEqual(missing.exception.status_code, 422)
        with self.storage.connection() as connection:
            count = connection.execute("SELECT count(*) AS count FROM shift_assignments WHERE shift_id = %s", (shift["id"],)).fetchone()["count"]
        self.assertEqual(count, 1)

    def test_overlap_is_rejected_and_exclusion_constraint_protects_db(self):
        starts = self.now + timedelta(days=3)
        first = self.make_shift(starts_at=starts, client_id=self.object_id)
        second = self.make_shift(starts_at=starts + timedelta(hours=1), client_id=self.other_object_id)
        self.book(first["id"])
        with self.assertRaises(HTTPException) as overlap:
            self.book(second["id"])
        self.assertEqual(overlap.exception.status_code, 409)
        self.assertEqual(overlap.exception.detail["code"], "booking_overlap")
        with self.storage.connection() as connection:
            count = connection.execute("SELECT count(*) AS count FROM shift_assignments WHERE shift_id = %s", (second["id"],)).fetchone()["count"]
        self.assertEqual(count, 0)
        with self.assertRaises(psycopg.errors.ExclusionViolation):
            with self.storage.connection() as connection:
                connection.execute(
                    """
                    INSERT INTO shift_assignments
                        (id, shift_id, performer_id, offer_id, status, assigned_at, source, starts_at, ends_at)
                    VALUES (%s, %s, %s, NULL, 'assigned', now(), 'catalog', %s, %s)
                    """,
                    (str(uuid4()), second["id"], self.performer_id, starts + timedelta(hours=1), starts + timedelta(hours=5)),
                )

    def test_booking_blocked_and_unavailable(self):
        shift = self.make_shift()
        self.booking_state.get_booking_state = lambda pid: {
            "person_id": str(pid), "booking_blocked": True, "rating": 2.5, "block_reason": "rating_zero",
        }
        with self.assertRaises(HTTPException) as blocked:
            self.book(shift["id"])
        self.assertEqual(blocked.exception.status_code, 403)
        self.assertEqual(blocked.exception.detail["code"], "performer_blocked")
        self.assertEqual(blocked.exception.detail["rating"], 2.5)
        self.assertEqual(blocked.exception.detail["block_reason"], "rating_zero")
        self.booking_state.get_booking_state = lambda pid: (_ for _ in ()).throw(
            self.booking_state.PerformerBookingServiceUnavailable("down")
        )
        with self.assertRaises(HTTPException) as unavailable:
            self.book(shift["id"])
        self.assertEqual(unavailable.exception.status_code, 503)
        self.assertEqual(unavailable.exception.detail["code"], "performer_service_unavailable")

    def test_booking_validation_errors(self):
        missing = self.make_shift(publish_at=None)
        with self.assertRaises(HTTPException) as not_found:
            self.book(missing["id"])
        self.assertEqual(not_found.exception.status_code, 404)
        self.assertEqual(not_found.exception.detail["code"], "shift_not_found")
        started = self.make_shift(starts_at=self.now - timedelta(minutes=1))
        with self.assertRaises(HTTPException) as shifted:
            self.book(started["id"])
        self.assertEqual(shifted.exception.status_code, 410)
        self.assertEqual(shifted.exception.detail["code"], "shift_started")
        not_bookable = self.make_shift(status="A30_CHOICE")
        with self.assertRaises(HTTPException) as status_error:
            self.book(not_bookable["id"])
        self.assertEqual(status_error.exception.status_code, 409)
        self.assertEqual(status_error.exception.detail["code"], "shift_not_bookable")
        ready_shift = self.make_shift()
        unlinked_person = int(uuid4().int % 900000000) + 1
        principal = self.performer_principal(unlinked_person)
        with self.assertRaises(HTTPException) as pending:
            self.book(ready_shift["id"], principal=principal)
        self.assertEqual(pending.exception.status_code, 409)
        self.assertEqual(pending.exception.detail["code"], "performer_profile_sync_pending")

    def test_booking_uses_active_offer_and_closes_campaign(self):
        shift = self.make_shift()
        other_performer_id = str(uuid4())
        other_person_id = int(uuid4().int % 900000000) + 1
        self.performer_ids.append(other_performer_id)
        self.person_ids.append(other_person_id)
        self._create_performer(other_performer_id, other_person_id)
        campaign = self.api.create_offer_campaign(
            shift["id"],
            self.api.OfferCampaignCreate(performer_ids=[self.performer_id, other_performer_id]),
            principal=self.operator_principal(),
        )
        result, _ = self.book(shift["id"])
        self.assertEqual(result["source"], "offer")
        with self.storage.connection() as connection:
            offers = connection.execute("SELECT id, performer_id, status FROM shift_offers WHERE shift_id = %s", (shift["id"],)).fetchall()
            campaign_row = connection.execute("SELECT status FROM offer_campaigns WHERE id = %s", (campaign["campaign"]["id"],)).fetchone()
            events = connection.execute(
                """
                SELECT aggregate_id, event_type, aggregate_version, payload
                FROM operations_outbox WHERE topic = 'operations.offer.v1'
                  AND event_type IN ('operations.offer.won', 'operations.offer.lost')
                ORDER BY aggregate_version
                """
            ).fetchall()
            assignment = connection.execute("SELECT offer_id, source FROM shift_assignments WHERE id = %s", (result["booking_id"],)).fetchone()
        statuses = {row["performer_id"]: row["status"] for row in offers}
        self.assertEqual(statuses[self.performer_id], "won")
        self.assertEqual(statuses[other_performer_id], "lost")
        self.assertEqual(campaign_row["status"], "closed")
        self.assertEqual(assignment["source"], "offer")
        self.assertIsNotNone(assignment["offer_id"])
        relevant = [row for row in events if row["aggregate_id"] in {offer["id"] for offer in offers}]
        self.assertEqual({row["event_type"] for row in relevant}, {"operations.offer.won", "operations.offer.lost"})
        lost = next(row for row in relevant if row["event_type"] == "operations.offer.lost")
        self.assertEqual(lost["payload"]["payload"]["reason"], "won_by_other")


if __name__ == "__main__":
    unittest.main()
