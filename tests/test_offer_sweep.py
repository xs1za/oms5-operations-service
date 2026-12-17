import os
import time
import unittest
from datetime import datetime, timedelta, timezone
from threading import Event, Thread
from unittest.mock import patch
from uuid import uuid4

import psycopg
from psycopg.rows import dict_row


DATABASE_URL = os.getenv("OMS5_TEST_DATABASE_URL")


@unittest.skipUnless(DATABASE_URL, "OMS5_TEST_DATABASE_URL is required")
class OfferSweepTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from app import offer_sweep
        from app.settings import settings
        from app.storage import storage, utc_iso

        settings.database_url = DATABASE_URL
        storage.migrate()
        cls.storage = storage
        cls.offer_sweep = offer_sweep
        cls.utc_iso = staticmethod(utc_iso)

    def setUp(self):
        self.now = datetime.now(timezone.utc)
        self.client_id = str(uuid4())
        self.person_id = int(uuid4().int % 900000000) + 1
        self.performer_id = str(uuid4())
        self.person_ids = [self.person_id]
        self.performer_ids = [self.performer_id]
        self.shift_ids: list[str] = []
        self.offer_ids: list[str] = []
        self.storage.create_client({
            "id": self.client_id, "name": "Sweep Client", "external_id": None,
            "client_type_code": "object", "parent_client_id": None, "created_at": self.now,
        })
        self.storage.sync_performer({
            "id": self.performer_id, "person_id": self.person_id, "display_name": "Sweep Performer",
            "email": None, "phone": None, "status": "active", "source_version": 1,
            "synced_at": self.now, "engagement_type": "self_employed",
            "engagement_type_validation_status": "verified",
            "funnel_stage": "PERFORMER_READY_FOOD", "medical_book_status": "food",
            "completed_shifts_count": 0, "documents_status": "verified",
        }, created=True)

    def tearDown(self):
        with self.storage.connection() as connection:
            if self.offer_ids:
                connection.execute(
                    "DELETE FROM operations_outbox WHERE aggregate_type = 'offer' AND aggregate_id = ANY(%s)",
                    (self.offer_ids,),
                )
                connection.execute(
                    "DELETE FROM operations_aggregate_versions WHERE aggregate_type = 'offer' AND aggregate_id = ANY(%s)",
                    (self.offer_ids,),
                )
            connection.execute("DELETE FROM operations_outbox WHERE person_id = ANY(%s)", (self.person_ids,))
            connection.execute("DELETE FROM shifts WHERE client_id = %s", (self.client_id,))
            connection.execute("DELETE FROM clients WHERE id = %s", (self.client_id,))
            connection.execute("DELETE FROM performers WHERE id = ANY(%s)", (self.performer_ids,))

    def make_shift(self) -> str:
        starts = self.now + timedelta(days=2, seconds=len(self.shift_ids))
        shift_id = str(uuid4())
        self.storage.create_shift({
            "id": shift_id, "client_id": self.client_id,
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
        })
        self.shift_ids.append(shift_id)
        return shift_id

    def add_performer(self) -> str:
        performer_id = str(uuid4())
        person_id = int(uuid4().int % 900000000) + 1
        self.performer_ids.append(performer_id)
        self.person_ids.append(person_id)
        self.storage.sync_performer({
            "id": performer_id, "person_id": person_id, "display_name": f"Sweep Performer {person_id}",
            "email": None, "phone": None, "status": "active", "source_version": 1,
            "synced_at": self.now, "engagement_type": "self_employed",
            "engagement_type_validation_status": "verified",
            "funnel_stage": "PERFORMER_READY_FOOD", "medical_book_status": "food",
            "completed_shifts_count": 0, "documents_status": "verified",
        }, created=True)
        return performer_id

    def make_campaign(self, shift_id: str, specs: list[tuple[str, datetime]]) -> tuple[str, list[dict]]:
        campaign_id = str(uuid4())
        offers = []
        for index, (status, expires_at) in enumerate(specs):
            offer_id = str(uuid4())
            self.offer_ids.append(offer_id)
            offers.append({
                "id": offer_id,
                "campaign_id": campaign_id,
                "shift_id": shift_id,
                "performer_id": self.add_performer(),
                "status": status,
                "token_hash": uuid4().hex.ljust(64, "0"),
                "expires_at": expires_at,
                "sent_at": self.now - timedelta(days=1),
                "responded_at": None,
                "version": 1,
                "delivery_url_encrypted": None,
                "notification_requested_at": None,
            })
        stored = self.storage.create_campaign(
            {
                "id": campaign_id,
                "shift_id": shift_id,
                "status": "sent",
                "created_by_user_id": "test",
                "created_at": self.now,
            },
            offers,
        )
        return campaign_id, stored

    def test_sweep_expires_only_overdue_active_offers_and_closes_campaigns(self):
        shift_id = self.make_shift()
        campaign_a, offers_a = self.make_campaign(shift_id, [
            ("sent", self.now - timedelta(minutes=10)),
            ("viewed", self.now - timedelta(minutes=5)),
        ])
        campaign_b, offers_b = self.make_campaign(shift_id, [
            ("sent", self.now - timedelta(minutes=1)),
            ("sent", self.now + timedelta(hours=1)),
        ])
        campaign_c, offers_c = self.make_campaign(shift_id, [
            ("won", self.now - timedelta(minutes=10)),
            ("lost", self.now - timedelta(minutes=10)),
            ("declined", self.now - timedelta(minutes=10)),
            ("cancelled", self.now - timedelta(minutes=10)),
        ])
        sweep_now = self.now
        expired = self.storage.sweep_expired_offers(now=sweep_now, batch_size=100, use_lock=False)
        self.assertEqual(expired, 3)
        with self.storage.connection() as connection:
            offers = {
                str(row["id"]): row
                for row in connection.execute(
                    "SELECT * FROM shift_offers WHERE shift_id = %s", (shift_id,)
                ).fetchall()
            }
            campaigns = {
                str(row["id"]): row["status"]
                for row in connection.execute(
                    "SELECT id, status FROM offer_campaigns WHERE id = ANY(%s)",
                    ([campaign_a, campaign_b, campaign_c],),
                ).fetchall()
            }
            outbox = connection.execute(
                """
                SELECT event_id, topic, aggregate_id, aggregate_version, payload
                FROM operations_outbox
                WHERE aggregate_type = 'offer' AND aggregate_id = ANY(%s)
                """,
                ([offer["id"] for offer in offers_a + offers_b],),
            ).fetchall()
        for offer in offers_a:
            row = offers[offer["id"]]
            self.assertEqual(row["status"], "expired")
            self.assertEqual(row["responded_at"], sweep_now)
            self.assertEqual(row["version"], 2)
        self.assertEqual(offers[offers_b[0]["id"]]["status"], "expired")
        self.assertEqual(offers[offers_b[1]["id"]]["status"], "sent")
        for offer in offers_c:
            self.assertEqual(offers[offer["id"]]["status"], offer["status"])
        self.assertEqual(campaigns[campaign_a], "closed")
        self.assertEqual(campaigns[campaign_b], "sent")
        self.assertEqual(campaigns[campaign_c], "sent")
        self.assertEqual(len(outbox), 3)
        by_offer = {str(row["aggregate_id"]): row for row in outbox}
        for offer in offers_a + [offers_b[0]]:
            row = by_offer[offer["id"]]
            self.assertEqual(row["topic"], "operations.offer.v1")
            self.assertEqual(row["aggregate_version"], 2)
            payload = row["payload"]
            self.assertEqual(payload["event_type"], "operations.offer.lost")
            self.assertEqual(payload["event_id"], str(row["event_id"]))
            self.assertEqual(payload["payload"]["reason"], "expired")
            self.assertEqual(payload["payload"]["responded_at"], self.utc_iso(sweep_now))
            self.assertEqual(payload["payload"]["offer_id"], offer["id"])
        with self.storage.connection() as connection:
            shift_status = connection.execute("SELECT status FROM shifts WHERE id = %s", (shift_id,)).fetchone()["status"]
        self.assertEqual(shift_status, "A20_SOURCING")

        self.assertEqual(self.storage.sweep_expired_offers(now=sweep_now, use_lock=False), 0)
        with self.storage.connection() as connection:
            outbox_count = connection.execute(
                "SELECT count(*) AS count FROM operations_outbox WHERE aggregate_type = 'offer' AND aggregate_id = ANY(%s)",
                ([offer["id"] for offer in offers_a + offers_b + offers_c],),
            ).fetchone()["count"]
        self.assertEqual(outbox_count, 3)

    def test_batch_size_and_stop_event(self):
        shift_id = self.make_shift()
        for index in range(3):
            self.make_campaign(shift_id, [("sent", self.now - timedelta(minutes=10 + index))])
        stop = Event()
        stop.set()
        self.assertEqual(
            self.offer_sweep.sweep_expired_offers(now=self.now, batch_size=100, stop_event=stop, use_lock=False),
            0,
        )
        expired = self.offer_sweep.sweep_expired_offers(
            now=self.now, batch_size=1, stop_event=Event(), use_lock=False
        )
        self.assertEqual(expired, 3)

    def test_advisory_lock_and_failed_row_does_not_hide_others(self):
        shift_id = self.make_shift()
        self.make_campaign(shift_id, [("sent", self.now - timedelta(minutes=10))])
        self.make_campaign(shift_id, [("sent", self.now - timedelta(minutes=9))])
        lock_connection = psycopg.connect(DATABASE_URL, row_factory=dict_row, autocommit=True)
        try:
            locked = lock_connection.execute(
                "SELECT pg_try_advisory_lock(%s) AS locked", (self.storage.OFFER_SWEEP_LOCK_KEY,)
            ).fetchone()["locked"]
            self.assertTrue(locked)
            self.assertEqual(
                self.offer_sweep.sweep_expired_offers(now=self.now, use_lock=True),
                0,
            )
        finally:
            lock_connection.execute("SELECT pg_advisory_unlock(%s)", (self.storage.OFFER_SWEEP_LOCK_KEY,))
            lock_connection.close()

        original_emit = self.storage._emit_events
        failed_once = {"done": False}

        def flaky_emit(connection, events):
            if not failed_once["done"]:
                failed_once["done"] = True
                raise RuntimeError("simulated outbox failure")
            return original_emit(connection, events)

        with patch.object(self.storage, "_emit_events", side_effect=flaky_emit):
            expired = self.storage.sweep_expired_offers(now=self.now, batch_size=100, use_lock=False)
        self.assertEqual(expired, 1)
        with self.storage.connection() as connection:
            statuses = [
                row["status"]
                for row in connection.execute(
                    "SELECT status FROM shift_offers WHERE shift_id = %s ORDER BY expires_at", (shift_id,)
                ).fetchall()
            ]
        self.assertEqual(sorted(statuses), ["expired", "sent"])
        remaining = self.storage.sweep_expired_offers(now=self.now, use_lock=False)
        self.assertEqual(remaining, 1)

    def test_stop_in_the_middle_finishes_current_batch_and_skips_next(self):
        shift_id = self.make_shift()
        for index in range(3):
            self.make_campaign(shift_id, [("sent", self.now - timedelta(minutes=10 + index))])

        class StopAfterFirstBatch:
            def __init__(self):
                self.checks = 0

            def is_set(self):
                self.checks += 1
                return self.checks > 1

        expired = self.offer_sweep.sweep_expired_offers(
            now=self.now, batch_size=1, stop_event=StopAfterFirstBatch(), use_lock=False
        )
        self.assertEqual(expired, 1)
        with self.storage.connection() as connection:
            statuses = [
                row["status"]
                for row in connection.execute(
                    "SELECT status FROM shift_offers WHERE shift_id = %s ORDER BY expires_at", (shift_id,)
                ).fetchall()
            ]
        self.assertEqual(sorted(statuses), ["expired", "sent", "sent"])
        self.assertEqual(self.storage.sweep_expired_offers(now=self.now, batch_size=100, use_lock=False), 2)

    def test_sweep_worker_stops_on_stop_event(self):
        stop = Event()
        stop.set()
        started = time.monotonic()
        self.offer_sweep.run_offer_sweep(stop_event=stop, poll_interval=0.01)
        self.assertLess(time.monotonic() - started, 2.0)
        # A stop event must stop the loop promptly.
        stop2 = Event()
        thread = Thread(
            target=self.offer_sweep.run_offer_sweep,
            kwargs={"stop_event": stop2, "poll_interval": 0.01},
        )
        thread.start()
        time.sleep(0.05)
        stop2.set()
        thread.join(timeout=3.0)
        self.assertFalse(thread.is_alive())


if __name__ == "__main__":
    unittest.main()
