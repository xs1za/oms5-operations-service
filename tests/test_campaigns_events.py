import json
import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
from uuid import uuid4

import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import HTTPException, Response
from jwt.algorithms import RSAAlgorithm


DATABASE_URL = os.getenv("OMS5_TEST_DATABASE_URL")


@unittest.skipUnless(DATABASE_URL, "OMS5_TEST_DATABASE_URL is required")
class CampaignsEventsTest(unittest.TestCase):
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
        self.storage.create_client({"id": self.object_id, "name": "Object", "external_id": None, "client_type_code": "object", "parent_client_id": self.head_id, "created_at": self.now, "timezone": "Europe/Moscow", "address": "Address"})
        self.performer_ids: list[str] = []
        self.person_ids: list[int] = []
        self.idempotency_keys: list[str] = []
        self.performer1_id, self.person1_id = self.create_performer()

    def tearDown(self):
        with self.storage.connection() as connection:
            if self.idempotency_keys:
                connection.execute("DELETE FROM api_idempotency_records WHERE key = ANY(%s)", (self.idempotency_keys,))
            connection.execute("DELETE FROM operations_outbox WHERE person_id = ANY(%s)", (self.person_ids,))
            connection.execute("DELETE FROM shifts WHERE client_id = ANY(%s)", ([self.head_id, self.object_id],))
            connection.execute("DELETE FROM clients WHERE id = ANY(%s)", ([self.head_id, self.object_id],))
            connection.execute("DELETE FROM performers WHERE id = ANY(%s)", (self.performer_ids,))

    def create_performer(self, **overrides) -> tuple[str, int]:
        performer_id = str(uuid4())
        person_id = int(uuid4().int % 900000000) + 1
        self.performer_ids.append(performer_id)
        self.person_ids.append(person_id)
        self.storage.sync_performer({
            "id": performer_id, "person_id": person_id, "display_name": "Performer",
            "email": None, "phone": None, "status": "active", "source_version": 1,
            "synced_at": self.now, "engagement_type": "self_employed",
            "engagement_type_validation_status": "verified", "funnel_stage": "PERFORMER_READY_FOOD",
            "medical_book_status": "food", "completed_shifts_count": 0, "documents_status": "verified",
            **overrides,
        }, created=True)
        return performer_id, person_id

    def make_shift(self) -> dict:
        starts = self.now + timedelta(days=2)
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

    def operator_principal(self) -> dict:
        return {
            "user_id": str(uuid4()), "person_id": str(self.person1_id + 900000),
            "display_name": "Operator", "roles": ["manager"], "type": "user",
        }

    def performer_principal(self, person_id: int) -> dict:
        return {
            "user_id": str(uuid4()), "person_id": str(person_id),
            "display_name": "Performer", "roles": ["performer"], "type": "user",
        }

    def test_offer_delivery_viewed_declined_and_delivery_link(self):
        shift = self.make_shift()
        campaign = self.api.create_offer_campaign(
            shift["id"], self.api.OfferCampaignCreate(performer_ids=[self.performer1_id]),
            principal=self.operator_principal(),
        )
        offer_response = campaign["offers"][0]
        offer_id = offer_response["id"]
        raw_token = offer_response["token"]
        expected_url = f"https://api.oms.test/v1/shift-offers/{raw_token}"
        with self.storage.connection() as connection:
            row = connection.execute("SELECT * FROM shift_offers WHERE id = %s", (offer_id,)).fetchone()
            delivery = connection.execute(
                "SELECT * FROM operations_outbox WHERE topic = 'operations.offer.v1' AND aggregate_id = %s AND aggregate_version = 1",
                (offer_id,),
            ).fetchone()
        self.assertEqual(row["version"], 1)
        self.assertIsNotNone(row["notification_requested_at"])
        self.assertNotEqual(row["delivery_url_encrypted"], expected_url)
        self.assertNotIn(raw_token, row["delivery_url_encrypted"])
        self.assertEqual(self.storage.decrypt_offer_url(row["delivery_url_encrypted"]), expected_url)
        envelope = delivery["payload"]
        self.assertEqual(envelope["event_type"], "operations.offer.delivery_requested")
        self.assertEqual(envelope["aggregate_type"], "offer")
        self.assertEqual(envelope["aggregate_id"], offer_id)
        self.assertEqual(envelope["aggregate_version"], 1)
        payload = envelope["payload"]
        self.assertEqual(payload["template_code"], "offer.invitation.v1")
        self.assertNotIn("offer_url", payload)
        self.assertNotIn(raw_token, json.dumps(envelope))
        self.assertEqual(payload["person_id"], self.person1_id)

        with self.assertLogs("OMS5", level="INFO") as logs:
            link = self.api.offer_delivery_link(offer_id, _principal={"type": "service"})
        self.assertEqual(link["offer_url"], expected_url)
        self.assertNotIn(raw_token, "\n".join(logs.output))

        with self.assertRaises(HTTPException) as missing:
            self.api.offer_delivery_link(str(uuid4()), _principal={"type": "service"})
        self.assertEqual(missing.exception.status_code, 404)
        self.assertEqual(missing.exception.detail["code"], "offer_not_found")

        viewed = self.api.mark_offer_viewed(raw_token)
        self.assertEqual(viewed["offerStatus"], "viewed")
        with self.storage.connection() as connection:
            row = connection.execute("SELECT status, version FROM shift_offers WHERE id = %s", (offer_id,)).fetchone()
            viewed_events = connection.execute(
                "SELECT aggregate_version, payload FROM operations_outbox WHERE topic = 'operations.offer.v1' AND aggregate_id = %s AND event_type = 'operations.offer.viewed'",
                (offer_id,),
            ).fetchall()
        self.assertEqual(row["status"], "viewed")
        self.assertEqual(row["version"], 2)
        self.assertEqual(len(viewed_events), 1)
        self.assertEqual(viewed_events[0]["aggregate_version"], 2)
        self.assertIn("responded_at", viewed_events[0]["payload"]["payload"])
        self.api.mark_offer_viewed(raw_token)
        with self.storage.connection() as connection:
            row = connection.execute("SELECT version FROM shift_offers WHERE id = %s", (offer_id,)).fetchone()
            viewed_count = connection.execute(
                "SELECT count(*) AS count FROM operations_outbox WHERE aggregate_id = %s AND event_type = 'operations.offer.viewed'",
                (offer_id,),
            ).fetchone()["count"]
        self.assertEqual(row["version"], 2)
        self.assertEqual(viewed_count, 1)

        declined = self.api.decline_offer(raw_token)
        self.assertEqual(declined["offer"]["status"], "declined")
        self.api.decline_offer(raw_token)
        with self.storage.connection() as connection:
            row = connection.execute("SELECT status, version FROM shift_offers WHERE id = %s", (offer_id,)).fetchone()
            declined_events = connection.execute(
                "SELECT aggregate_version, payload FROM operations_outbox WHERE aggregate_id = %s AND event_type = 'operations.offer.declined'",
                (offer_id,),
            ).fetchall()
        self.assertEqual(row["status"], "declined")
        self.assertEqual(row["version"], 3)
        self.assertEqual(len(declined_events), 1)
        self.assertEqual(declined_events[0]["aggregate_version"], 3)
        self.assertIn("responded_at", declined_events[0]["payload"]["payload"])
        with self.assertRaises(HTTPException) as inactive:
            self.api.offer_delivery_link(offer_id, _principal={"type": "service"})
        self.assertEqual(inactive.exception.status_code, 409)
        self.assertEqual(inactive.exception.detail["code"], "offer_not_active")

    def test_oms4_service_jwt_delivery_link_auth(self):
        from app import auth
        from app.settings import settings

        private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        kid = "oms4-test-key"
        jwk = json.loads(RSAAlgorithm.to_jwk(private_key.public_key()))
        jwk.update({"kid": kid, "use": "sig", "alg": "RS256"})
        jwks = {"keys": [jwk]}

        def make_token(**overrides):
            now = datetime.now(timezone.utc)
            claims = {
                "iss": settings.jwt_issuer,
                "aud": "OMS4",
                "typ": "service",
                "sub": "OMS4",
                "scopes": ["offers:delivery"],
                "iat": now,
                "exp": now + timedelta(minutes=5),
                "jti": uuid4().hex,
            }
            claims.update(overrides)
            return jwt.encode(claims, private_key, algorithm="RS256", headers={"kid": kid})

        auth.reset_jwks_cache()
        try:
            with patch.object(auth, "_fetch_jwks", return_value=jwks):
                principal = auth.require_oms4_delivery_token(f"Bearer {make_token()}")
                self.assertEqual(principal["type"], "service")
                self.assertEqual(principal["subject"], "OMS4")
                with self.assertRaises(HTTPException) as no_scope:
                    auth.require_oms4_delivery_token(f"Bearer {make_token(scopes=['operations'])}")
                self.assertEqual(no_scope.exception.status_code, 403)
                with self.assertRaises(HTTPException) as wrong_aud:
                    auth.require_oms4_delivery_token(f"Bearer {make_token(aud='OMS5')}")
                self.assertEqual(wrong_aud.exception.status_code, 401)
                with self.assertRaises(HTTPException) as wrong_type:
                    auth.require_oms4_delivery_token(f"Bearer {make_token(typ='user', uid=str(uuid4()))}")
                self.assertEqual(wrong_type.exception.status_code, 401)
        finally:
            auth.reset_jwks_cache()

    def test_concurrent_catalog_booking_and_offer_accept_have_one_winner(self):
        shift = self.make_shift()
        performer2_id, person2_id = self.create_performer()
        campaign = self.api.create_offer_campaign(
            shift["id"], self.api.OfferCampaignCreate(performer_ids=[self.performer1_id]),
            principal=self.operator_principal(),
        )
        token = campaign["offers"][0]["token"]

        def accept_offer():
            try:
                return ("accepted", self.api.accept_offer(token))
            except HTTPException as exc:
                return ("rejected", exc.status_code, exc.detail)

        def book_catalog():
            key = str(uuid4())
            self.idempotency_keys.append(key)
            try:
                return ("booked", self.api.create_booking(
                    shift["id"], self.api.BookingCreate(), Response(), key,
                    self.performer_principal(person2_id),
                ))
            except HTTPException as exc:
                return ("rejected", exc.status_code, exc.detail)

        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(lambda fn: fn(), (accept_offer, book_catalog)))
        successes = [item for item in results if item[0] in {"accepted", "booked"}]
        rejections = [item for item in results if item[0] == "rejected"]
        self.assertEqual(len(successes), 1, results)
        self.assertEqual(len(rejections), 1, results)
        self.assertEqual(rejections[0][1], 409)
        self.assertIn(rejections[0][2]["code"], {"shift_already_booked", "offer_lost"})
        with self.storage.connection() as connection:
            assignment_count = connection.execute("SELECT count(*) AS count FROM shift_assignments WHERE shift_id = %s", (shift["id"],)).fetchone()["count"]
            campaign_row = connection.execute("SELECT status FROM offer_campaigns WHERE id = %s", (campaign["campaign"]["id"],)).fetchone()
            offer = connection.execute("SELECT status FROM shift_offers WHERE id = %s", (campaign["offers"][0]["id"],)).fetchone()
            offer_events = connection.execute(
                "SELECT event_type FROM operations_outbox WHERE topic = 'operations.offer.v1' AND aggregate_id = %s AND event_type IN ('operations.offer.won', 'operations.offer.lost')",
                (campaign["offers"][0]["id"],),
            ).fetchall()
        self.assertEqual(assignment_count, 1)
        self.assertEqual(campaign_row["status"], "closed")
        self.assertIn(offer["status"], {"won", "lost"})
        self.assertEqual(len(offer_events), 1)
        self.assertIn(offer_events[0]["event_type"], {"operations.offer.won", "operations.offer.lost"})


if __name__ == "__main__":
    unittest.main()
