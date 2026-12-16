import os
from datetime import datetime, timedelta, timezone
import unittest
from uuid import uuid4

from fastapi import HTTPException, Response


DATABASE_URL = os.getenv("OMS5_TEST_DATABASE_URL")


@unittest.skipUnless(DATABASE_URL, "OMS5_TEST_DATABASE_URL is required")
class CatalogApiTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from app import main as api
        from app.settings import settings
        from app.storage import storage

        settings.database_url = DATABASE_URL
        storage.migrate()
        from app import booking_state

        booking_state.get_booking_state = lambda pid: {
            "person_id": str(pid), "booking_blocked": False, "rating": 4.0, "block_reason": None,
        }
        cls.api = api
        cls.storage = storage
        api.emit = lambda *args, **kwargs: None
        api.publish_event = lambda *args, **kwargs: None

    def setUp(self):
        self.now = datetime.now(timezone.utc)
        self.head_id = str(uuid4())
        self.object_id = str(uuid4())
        self.other_object_id = str(uuid4())
        self.storage.create_client({
            "id": self.head_id, "name": "ООО Ромашка", "external_id": None,
            "client_type_code": "head", "parent_client_id": None, "created_at": self.now,
        })
        self.storage.create_client({
            "id": self.object_id, "name": "Кофейня на Ленина", "external_id": None,
            "client_type_code": "object", "parent_client_id": self.head_id, "created_at": self.now,
            "address": "Москва, ул. Ленина, 1", "city": "Москва", "country_code": "RU",
            "timezone": "Europe/Moscow", "lat": 55.75, "lon": 37.61,
        })
        self.storage.create_client({
            "id": self.other_object_id, "name": "Other Object", "external_id": None,
            "client_type_code": "object", "parent_client_id": None, "created_at": self.now,
            "address": "Казань, ул. Мира, 2", "city": "Казань", "country_code": "KZ",
            "timezone": None, "lat": 55.8, "lon": 49.1,
        })
        self.person_id = int(uuid4().int % 1000000000) + 1
        self.performer_id = str(uuid4())
        self.performer_ids = [self.performer_id]
        self.person_ids = [self.person_id]
        self.sync_performer(
            self.performer_id,
            self.person_id,
            engagement_type="self_employed",
            medical_book_status="non_food",
            documents_status="verified",
        )
        self.create_performer("Other Performer", documents_status="verified", medical_book_status="food")
        self.created_shift_ids: list[str] = []
        self.storage.set_setting("cancellation_deadline_hours", 24, None)

    def tearDown(self):
        with self.storage.connection() as connection:
            connection.execute("DELETE FROM operations_outbox WHERE person_id = ANY(%s)", (self.person_ids,))
            connection.execute(
                "DELETE FROM shifts WHERE client_id = ANY(%s)",
                ([self.head_id, self.object_id, self.other_object_id],),
            )
            connection.execute(
                "DELETE FROM clients WHERE id = ANY(%s)",
                ([self.head_id, self.object_id, self.other_object_id],),
            )
            connection.execute("DELETE FROM performers WHERE id = ANY(%s)", (self.performer_ids,))
        self.storage.set_setting("cancellation_deadline_hours", 24, None)

    def sync_performer(self, performer_id: str, person_id: int, **values) -> None:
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
            **values,
        }
        self.storage.sync_performer(payload, created=True)

    def create_performer(self, display_name: str, **values) -> tuple[str, int]:
        performer_id = str(uuid4())
        person_id = int(uuid4().int % 1000000000) + 1
        payload = {
            "id": performer_id,
            "person_id": person_id,
            "display_name": display_name,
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
            **values,
        }
        self.storage.sync_performer(payload, created=True)
        self.performer_ids.append(performer_id)
        self.person_ids.append(person_id)
        return performer_id, person_id

    def performer_principal(self, person_id: int | None = None, roles: list[str] | None = None) -> dict:
        return {
            "user_id": str(uuid4()),
            "person_id": str(person_id if person_id is not None else self.person_id),
            "display_name": "Performer",
            "roles": roles if roles is not None else ["performer"],
            "type": "user",
        }

    def operator_principal(self) -> dict:
        return {
            "user_id": str(uuid4()),
            "person_id": str(self.person_id + 900000),
            "display_name": "Operator",
            "roles": ["manager"],
            "type": "user",
        }

    def create_shift(
        self,
        *,
        client_id: str | None = None,
        starts_at: datetime | None = None,
        duration_hours: float = 8,
        status: str = "A20_SOURCING",
        publish_at: datetime | None = "now",
        pay_rate: str | None = "400.00",
        pay_unit: str = "hour",
        required_engagement_type: str | None = "self_employed",
        required_medical_book_status: str | None = "non_food",
        description: str | None = "Описание смены",
        on_site_contact: str | None = "Контакт на месте",
    ) -> dict:
        starts = starts_at or (self.now + timedelta(days=2))
        if publish_at == "now":
            publish = self.now - timedelta(hours=1)
        else:
            publish = publish_at
        now = datetime.now(timezone.utc)
        shift = {
            "id": str(uuid4()),
            "client_id": client_id or self.object_id,
            "starts_at": starts,
            "ends_at": starts + timedelta(hours=duration_hours),
            "location": "shift-location-ignored",
            "required_performers_count": 1,
            "created_by_user_id": None,
            "status": status,
            "assigned_performer_id": None,
            "assigned_performer_person_id": None,
            "close_reason": None,
            "failure_reason": None,
            "auto_closed": False,
            "auto_close_reason": None,
            "created_at": now,
            "updated_at": now,
            "publish_at": publish,
            "required_engagement_type": required_engagement_type,
            "required_medical_book_status": required_medical_book_status,
            "pay_rate": pay_rate,
            "pay_currency": "RUB",
            "pay_unit": pay_unit,
            "rate_line_id": None,
            "description": description,
            "on_site_contact": on_site_contact,
            "version": 0,
        }
        created = self.storage.create_shift(shift)
        self.created_shift_ids.append(created["id"])
        return created

    def create_offer(
        self,
        shift_id: str,
        performer_id: str | None = None,
        *,
        status: str = "sent",
        expires_at: datetime | None = None,
    ) -> tuple[dict, dict, str]:
        raw_token = f"token-{uuid4()}"
        campaign = {
            "id": str(uuid4()),
            "shift_id": shift_id,
            "status": "sent",
            "created_by_user_id": None,
            "created_at": self.now,
        }
        offer = {
            "id": str(uuid4()),
            "campaign_id": campaign["id"],
            "shift_id": shift_id,
            "performer_id": performer_id or self.performer_id,
            "status": status,
            "token_hash": self.api.token_hash(raw_token),
            "expires_at": expires_at or (self.now + timedelta(days=1)),
            "sent_at": self.now,
            "responded_at": None,
        }
        stored = self.storage.create_campaign(campaign, [offer])[0]
        return stored, campaign, raw_token

    def list_shifts(self, response: Response | None = None, **kwargs) -> dict:
        return self.api.list_available_shifts(
            response=response,
            principal=kwargs.pop("principal", self.performer_principal()),
            **kwargs,
        )

    def test_catalog_item_pay_offer_and_client_location(self):
        shift = self.create_shift(
            starts_at=self.now + timedelta(days=3),
            duration_hours=8,
            pay_rate="400.00",
            pay_unit="hour",
        )
        offer, _, _ = self.create_offer(shift["id"])
        result = self.list_shifts()
        items = [item for item in result["items"] if item["shift_id"] == shift["id"]]
        self.assertEqual(len(items), 1)
        item = items[0]
        self.assertEqual(item["status"], "A20_SOURCING")
        self.assertEqual(item["timezone"], "Europe/Moscow")
        self.assertEqual(item["client"], {
            "id": self.object_id,
            "name": "ООО Ромашка",
            "object_name": "Кофейня на Ленина",
        })
        self.assertEqual(item["location"], {
            "address": "Москва, ул. Ленина, 1",
            "city": "Москва",
            "country_code": "RU",
            "lat": 55.75,
            "lon": 37.61,
        })
        self.assertEqual(item["requirements"], {
            "engagement_type": "self_employed",
            "medical_book_status": "non_food",
        })
        self.assertEqual(item["pay"], {
            "rate": "400.00",
            "currency": "RUB",
            "unit": "hour",
            "total": "3200.00",
        })
        self.assertEqual(item["cancellation_deadline_hours"], 24)
        self.assertEqual(item["available_slots"], 1)
        self.assertFalse(item["booked_by_me"])
        self.assertEqual(item["active_offer"], {
            "offer_id": offer["id"],
            "expires_at": self.api.utc_iso(self.now + timedelta(days=1)),
        })
        self.assertEqual(item["eligibility"], {"can_book": True, "reasons": []})
        self.assertTrue(item["starts_at"].endswith("Z"))
        self.assertTrue(item["ends_at"].endswith("Z"))

    def test_shift_pay_rounding_and_shift_unit(self):
        half_shift = self.create_shift(
            starts_at=self.now + timedelta(days=1),
            duration_hours=1.5,
            pay_rate="333.33",
            pay_unit="hour",
        )
        shift_unit = self.create_shift(
            starts_at=self.now + timedelta(days=1, hours=2),
            duration_hours=9,
            pay_rate="5000.00",
            pay_unit="shift",
        )
        items = {item["shift_id"]: item for item in self.list_shifts()["items"]}
        self.assertEqual(items[half_shift["id"]]["pay"]["total"], "500.00")
        self.assertEqual(items[shift_unit["id"]]["pay"]["total"], "5000.00")

    def test_unpublished_and_future_shifts_are_hidden(self):
        published = self.create_shift(starts_at=self.now + timedelta(days=1))
        future = self.create_shift(
            starts_at=self.now + timedelta(days=2),
            publish_at=self.now + timedelta(days=1),
        )
        hidden = self.create_shift(starts_at=self.now + timedelta(days=3), publish_at=None)
        items = {item["shift_id"] for item in self.list_shifts()["items"]}
        self.assertIn(published["id"], items)
        self.assertNotIn(future["id"], items)
        self.assertNotIn(hidden["id"], items)

        for shift_id in (future["id"], hidden["id"]):
            with self.assertRaises(HTTPException) as missing:
                self.api.get_shift_detail(shift_id, principal=self.performer_principal())
            self.assertEqual(missing.exception.status_code, 404)
            self.assertEqual(missing.exception.detail["code"], "shift_not_found")

        detail = self.api.get_shift_detail(published["id"], principal=self.performer_principal())
        self.assertEqual(detail["shift_id"], published["id"])
        self.assertEqual(detail["description"], "Описание смены")
        self.assertEqual(detail["on_site_contact"], "Контакт на месте")
        self.assertEqual(detail["cancellation_deadline_hours"], 24)
        self.assertEqual(
            detail["cancellation_policy"]["allowed_until"],
            self.api.utc_iso(published["starts_at"] - timedelta(hours=24)),
        )
        self.assertIsNone(detail["booking"])

    def test_pagination_with_equal_starts_at_and_cursor_validation(self):
        starts_at = self.now + timedelta(days=4)
        client_ids = [self.object_id, self.other_object_id, self.head_id]
        shifts = [
            self.create_shift(
                client_id=client_ids[index],
                starts_at=starts_at,
                pay_rate=str(100 + index),
            )
            for index in range(3)
        ]
        first_response = Response()
        first = self.list_shifts(response=first_response, limit=2, starts_at_from=starts_at, starts_at_to=starts_at + timedelta(days=1))
        self.assertEqual(len(first["items"]), 2)
        next_cursor = first_response.headers.get("X-Next-Cursor")
        self.assertIsNotNone(next_cursor)
        second = self.list_shifts(
            limit=2,
            cursor=next_cursor,
            starts_at_from=starts_at,
            starts_at_to=starts_at + timedelta(days=1),
        )
        self.assertEqual(len(second["items"]), 1)
        ids = [item["shift_id"] for item in first["items"] + second["items"]]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertTrue({shift["id"] for shift in shifts}.issubset(set(ids)))

        with self.assertRaises(HTTPException) as invalid_cursor:
            self.list_shifts(cursor="not-a-cursor")
        self.assertEqual(invalid_cursor.exception.status_code, 422)
        self.assertEqual(invalid_cursor.exception.detail["code"], "invalid_cursor")

        tampered = next_cursor[:-2] + ("AA" if not next_cursor.endswith("AA") else "BB")
        with self.assertRaises(HTTPException) as bad_signature:
            self.list_shifts(
                cursor=tampered,
                starts_at_from=starts_at,
                starts_at_to=starts_at + timedelta(days=1),
            )
        self.assertEqual(bad_signature.exception.status_code, 422)
        self.assertEqual(bad_signature.exception.detail["code"], "invalid_cursor")

        with self.assertRaises(HTTPException) as filter_mismatch:
            self.list_shifts(
                cursor=next_cursor,
                city="Москва",
                starts_at_from=starts_at,
                starts_at_to=starts_at + timedelta(days=1),
            )
        self.assertEqual(filter_mismatch.exception.status_code, 422)
        self.assertEqual(filter_mismatch.exception.detail["code"], "invalid_cursor")

    def test_period_and_limit_validation(self):
        with self.assertRaises(HTTPException) as too_large:
            self.list_shifts(
                starts_at_from=self.now,
                starts_at_to=self.now + timedelta(days=32),
            )
        self.assertEqual(too_large.exception.status_code, 422)
        self.assertEqual(too_large.exception.detail["code"], "invalid_period")
        with self.assertRaises(HTTPException) as reversed_period:
            self.list_shifts(
                starts_at_from=self.now + timedelta(days=2),
                starts_at_to=self.now + timedelta(days=1),
            )
        self.assertEqual(reversed_period.exception.detail["code"], "invalid_period")
        self.list_shifts(
            starts_at_from=self.now,
            starts_at_to=self.now + timedelta(days=31),
        )
        for limit in (0, 51):
            with self.subTest(limit=limit):
                with self.assertRaises(HTTPException) as invalid_limit:
                    self.list_shifts(limit=limit)
                self.assertEqual(invalid_limit.exception.status_code, 422)
                self.assertEqual(invalid_limit.exception.detail["code"], "validation_error")

    def test_filters_and_timezone_fallback(self):
        matches = self.create_shift(
            starts_at=self.now + timedelta(days=1),
            pay_rate="450.00",
            required_engagement_type="self_employed",
            required_medical_book_status="none",
        )
        self.create_shift(
            starts_at=self.now + timedelta(days=1, hours=1),
            pay_rate="300.00",
            required_engagement_type="gph",
            required_medical_book_status="food",
        )
        other = self.create_shift(
            client_id=self.other_object_id,
            starts_at=self.now + timedelta(days=1, hours=2),
            pay_rate="500.00",
            required_engagement_type="self_employed",
            required_medical_book_status="non_food",
        )
        by_city = self.list_shifts(city="Москва", country_code="ru", min_rate="400")
        ids = {item["shift_id"] for item in by_city["items"]}
        self.assertIn(matches["id"], ids)
        self.assertNotIn(other["id"], ids)

        by_engagement = self.list_shifts(engagement_type="gph", min_rate="1", eligible_only=False)
        self.assertTrue(by_engagement["items"])
        self.assertTrue(all(item["requirements"]["engagement_type"] == "gph" for item in by_engagement["items"]))

        only_none = self.list_shifts(medical_book_status="none", min_rate="1", eligible_only=False)
        self.assertTrue(only_none["items"])
        self.assertTrue(all(item["requirements"]["medical_book_status"] in (None, "none") for item in only_none["items"]))
        allowed_non_food = self.list_shifts(medical_book_status="non_food", min_rate="1", eligible_only=False)
        self.assertTrue(
            all(item["requirements"]["medical_book_status"] in (None, "none", "non_food") for item in allowed_non_food["items"])
        )
        self.assertFalse(
            any(item["shift_id"] == matches["id"] and item["requirements"]["medical_book_status"] == "non_food"
                for item in only_none["items"])
        )

        other_items = self.list_shifts(client_id=self.other_object_id)
        item = next(item for item in other_items["items"] if item["shift_id"] == other["id"])
        self.assertEqual(item["timezone"], "Europe/Moscow")
        self.assertEqual(item["client"]["name"], "Other Object")
        self.assertEqual(item["location"]["country_code"], "KZ")

    def test_eligibility_filter_off_and_missing_projection(self):
        shift = self.create_shift(starts_at=self.now + timedelta(days=1))
        with self.storage.connection() as connection:
            connection.execute(
                "UPDATE performers SET booking_blocked = true, block_reason = 'rating_zero' WHERE id = %s",
                (self.performer_id,),
            )
        hidden = self.list_shifts()
        self.assertNotIn(shift["id"], {item["shift_id"] for item in hidden["items"]})
        visible = self.list_shifts(eligible_only=False)
        item = next(item for item in visible["items"] if item["shift_id"] == shift["id"])
        self.assertFalse(item["eligibility"]["can_book"])
        self.assertIn("rating_blocked", item["eligibility"]["reasons"])

        _, unlinked_person_id = self.create_performer("Unlinked", documents_status="verified")
        unlinked_principal = self.performer_principal(person_id=unlinked_person_id)
        with self.storage.connection() as connection:
            connection.execute("DELETE FROM performers WHERE person_id = %s", (unlinked_person_id,))
        self.assertEqual(self.list_shifts(principal=unlinked_principal)["items"], [])
        visible_for_missing = self.list_shifts(principal=unlinked_principal, eligible_only=False)
        self.assertTrue(any(item["shift_id"] == shift["id"] for item in visible_for_missing["items"]))
        missing_item = next(item for item in visible_for_missing["items"] if item["shift_id"] == shift["id"])
        self.assertEqual(missing_item["eligibility"]["reasons"], ["profile_incomplete"])

    def test_detail_visibility_and_booking_summary(self):
        shift = self.create_shift(starts_at=self.now + timedelta(days=1))
        offer, _, raw_token = self.create_offer(shift["id"])
        accepted = self.api.accept_offer(raw_token)
        owner_detail = self.api.get_shift_detail(shift["id"], principal=self.performer_principal())
        self.assertEqual(owner_detail["status"], "A30_CHOICE")
        self.assertEqual(owner_detail["booking"]["booking_id"], accepted["assignment"]["id"])
        self.assertEqual(owner_detail["booking"]["status"], "booked")
        self.assertIsNotNone(owner_detail["booking"]["booked_at"])
        self.assertIsNone(owner_detail["booking"]["cancelled_at"])
        self.assertIsNone(owner_detail["booking"]["rating_delta"])
        self.assertIn(owner_detail["booking"]["rating_status"], {"pending", "applied", "none"})

        with self.assertRaises(HTTPException) as other_missing:
            self.api.get_shift_detail(shift["id"], principal=self.performer_principal(self.person_ids[1]))
        self.assertEqual(other_missing.exception.status_code, 404)
        self.assertEqual(other_missing.exception.detail["code"], "shift_not_found")

        unexpected = self.create_offer(shift["id"], status="expired", expires_at=self.now - timedelta(hours=1))
        current = self.create_shift(starts_at=self.now + timedelta(hours=1))
        expired_offer, _, _ = self.create_offer(current["id"], expires_at=self.now - timedelta(minutes=1), status="viewed")
        item = next(item for item in self.list_shifts()["items"] if item["shift_id"] == current["id"])
        self.assertIsNone(item["active_offer"])
        del offer, unexpected, expired_offer

    def test_settings_change_reflected_in_catalog_and_detail(self):
        shift = self.create_shift(starts_at=self.now + timedelta(days=1))
        self.api.patch_operations_settings(
            {"cancellation_deadline_hours": 12}, principal=self.operator_principal()
        )
        item = next(item for item in self.list_shifts()["items"] if item["shift_id"] == shift["id"])
        self.assertEqual(item["cancellation_deadline_hours"], 12)
        detail = self.api.get_shift_detail(shift["id"], principal=self.performer_principal())
        self.assertEqual(detail["cancellation_deadline_hours"], 12)
        self.assertEqual(detail["cancellation_policy"]["deadline_hours"], 12)
        self.assertEqual(
            detail["cancellation_policy"]["allowed_until"],
            self.api.utc_iso(shift["starts_at"] - timedelta(hours=12)),
        )

    def test_transition_requires_pay_rate_and_applies_publish_at(self):
        starts_at = self.now + timedelta(days=5)
        principal = self.operator_principal()
        created = self.api.create_shift(
            self.api.ShiftCreate(
                client_id=self.object_id,
                starts_at=starts_at,
                ends_at=starts_at + timedelta(hours=4),
            ),
            principal=principal,
        )
        self.created_shift_ids.append(created["id"])
        self.api.transition_shift(
            created["id"],
            self.api.ShiftTransition(new_status="A10_CONFIRM"),
            principal=principal,
        )
        with self.assertRaises(HTTPException) as missing_rate:
            self.api.transition_shift(
                created["id"],
                self.api.ShiftTransition(new_status="A20_SOURCING"),
                principal=principal,
            )
        self.assertEqual(missing_rate.exception.status_code, 422)
        self.assertEqual(missing_rate.exception.detail["code"], "pay_rate_required")

        self.api.patch_shift(
            created["id"],
            self.api.ShiftUpdate(
                pay_rate="1000",
                pay_unit="shift",
                publish_at=self.now - timedelta(minutes=1),
            ),
            principal=principal,
        )
        transitioned = self.api.transition_shift(
            created["id"],
            self.api.ShiftTransition(new_status="A20_SOURCING"),
            principal=principal,
        )
        self.assertEqual(transitioned["shift"]["status"], "A20_SOURCING")
        self.assertEqual(transitioned["shift"]["pay_rate"], "1000.00")
        item = next(item for item in self.list_shifts()["items"] if item["shift_id"] == created["id"])
        self.assertEqual(item["pay"]["total"], "1000.00")
        updated = self.api.patch_shift(
            created["id"],
            self.api.ShiftUpdate(pay_rate="2000"),
            principal=principal,
        )
        self.assertEqual(updated["pay_rate"], "2000.00")
        self.assertEqual(updated["pay_unit"], "shift")

    def test_auth_role_errors_and_shift_patch_after_a30(self):
        with self.assertRaises(HTTPException) as missing_role:
            self.api.list_available_shifts(
                principal=self.performer_principal(roles=["manager"]),
            )
        self.assertEqual(missing_role.exception.status_code, 403)
        self.assertEqual(missing_role.exception.detail["code"], "performer_role_required")
        no_person = self.performer_principal()
        no_person.pop("person_id")
        with self.assertRaises(HTTPException) as unlinked:
            self.api.list_available_shifts(principal=no_person)
        self.assertEqual(unlinked.exception.status_code, 403)
        self.assertEqual(unlinked.exception.detail["code"], "performer_account_not_linked")
        bool_person = self.performer_principal()
        bool_person["person_id"] = True
        with self.assertRaises(HTTPException) as bool_unlinked:
            self.api.list_available_shifts(principal=bool_person)
        self.assertEqual(bool_unlinked.exception.status_code, 403)
        self.assertEqual(bool_unlinked.exception.detail["code"], "performer_account_not_linked")

        shift = self.create_shift(starts_at=self.now + timedelta(days=1))
        offer, _, raw_token = self.create_offer(shift["id"])
        self.api.accept_offer(raw_token)
        with self.assertRaises(HTTPException) as immutable:
            self.api.patch_shift(
                shift["id"],
                self.api.ShiftUpdate(pay_rate="500.00"),
                principal=self.operator_principal(),
            )
        self.assertEqual(immutable.exception.status_code, 409)
        self.assertEqual(immutable.exception.detail["code"], "shift_immutable")
        with self.assertRaises(HTTPException) as immutable_time:
            self.api.patch_shift(
                shift["id"],
                self.api.ShiftUpdate(starts_at=shift["starts_at"] + timedelta(hours=1)),
                principal=self.operator_principal(),
            )
        self.assertEqual(immutable_time.exception.status_code, 409)
        self.assertEqual(immutable_time.exception.detail["code"], "shift_immutable")
        del offer

    def test_patch_time_collision_and_time_edit_before_a30(self):
        first = self.create_shift(starts_at=self.now + timedelta(days=2))
        second = self.create_shift(starts_at=self.now + timedelta(days=3))
        principal = self.operator_principal()
        with self.assertRaises(HTTPException) as collision:
            self.api.patch_shift(
                second["id"],
                self.api.ShiftUpdate(starts_at=first["starts_at"]),
                principal=principal,
            )
        self.assertEqual(collision.exception.status_code, 409)
        self.assertEqual(collision.exception.detail["code"], "shift_time_conflict")
        new_start = self.now + timedelta(days=4)
        updated = self.api.patch_shift(
            second["id"],
            self.api.ShiftUpdate(starts_at=new_start, ends_at=new_start + timedelta(hours=5)),
            principal=principal,
        )
        self.assertEqual(self.api.as_aware(updated["starts_at"]), new_start)
        with self.assertRaises(HTTPException) as invalid_interval:
            self.api.patch_shift(
                second["id"],
                self.api.ShiftUpdate(ends_at=new_start),
                principal=principal,
            )
        self.assertEqual(invalid_interval.exception.status_code, 422)
        self.assertEqual(invalid_interval.exception.detail["code"], "validation_error")

    def test_detail_hides_draft_and_confirm_and_publish_at_equal_now(self):
        draft = self.create_shift(
            starts_at=self.now + timedelta(days=2),
            status="A00_DRAFT",
            publish_at=self.now - timedelta(minutes=1),
        )
        confirm = self.create_shift(
            starts_at=self.now + timedelta(days=3),
            status="A10_CONFIRM",
            publish_at=self.now - timedelta(minutes=1),
        )
        for shift in (draft, confirm):
            with self.assertRaises(HTTPException) as missing:
                self.api.get_shift_detail(shift["id"], principal=self.performer_principal())
            self.assertEqual(missing.exception.status_code, 404)
        items = {item["shift_id"] for item in self.list_shifts()["items"]}
        self.assertNotIn(draft["id"], items)
        self.assertNotIn(confirm["id"], items)

        now = datetime.now(timezone.utc)
        published = self.create_shift(
            starts_at=now + timedelta(days=1), publish_at=now
        )
        items = {item["shift_id"] for item in self.list_shifts()["items"]}
        self.assertIn(published["id"], items)
        detail = self.api.get_shift_detail(published["id"], principal=self.performer_principal())
        self.assertEqual(detail["shift_id"], published["id"])

    def test_sync_preserves_projection_fields_and_ignores_invalid_values(self):
        payload = self.api.PerformerSync(
            person_id=str(self.person_id),
            display_name="Performer",
            status="active",
            source_version=2,
            engagement_type="self_employed",
            engagement_type_validation_status="verified",
            funnel_stage="PERFORMER_READY_FOOD",
            medical_book_status="non_food",
            completed_shifts_count=0,
            rating="3.80",
            booking_blocked=True,
            block_reason="rating_zero",
            documents_status="verified",
        )
        first = self.api.sync_performer(payload, _=None)
        self.assertEqual(first["rating"], 3.8)
        self.assertTrue(first["booking_blocked"])
        second_payload = self.api.PerformerSync(
            person_id=str(self.person_id),
            display_name="Performer",
            status="active",
            source_version=3,
            engagement_type="self_employed",
            engagement_type_validation_status="verified",
            funnel_stage="PERFORMER_READY_FOOD",
            medical_book_status="non_food",
            completed_shifts_count=0,
        )
        second = self.api.sync_performer(second_payload, _=None)
        self.assertEqual(second["rating"], 3.8)
        self.assertTrue(second["booking_blocked"])
        self.assertEqual(second["block_reason"], "rating_zero")
        self.assertEqual(second["documents_status"], "verified")

        existing = self.storage.get_performer_by_person_id(self.person_id)
        self.storage.sync_performer(
            {
                "id": existing["id"],
                "person_id": self.person_id,
                "display_name": "Performer",
                "email": None,
                "phone": None,
                "status": "active",
                "source_version": 4,
                "synced_at": self.now,
                "engagement_type": "self_employed",
                "engagement_type_validation_status": "verified",
                "funnel_stage": "PERFORMER_READY_FOOD",
                "medical_book_status": "non_food",
                "completed_shifts_count": 0,
                "block_reason": 123,
                "documents_status": "broken",
            },
            created=False,
        )
        preserved = self.storage.get_performer_by_person_id(self.person_id)
        self.assertEqual(preserved["rating"], existing["rating"])
        self.assertTrue(preserved["booking_blocked"])
        self.assertEqual(preserved["block_reason"], "rating_zero")
        self.assertEqual(preserved["documents_status"], "verified")

    def test_campaign_uses_eligibility_function(self):
        shift = self.create_shift(starts_at=self.now + timedelta(days=1))
        with self.storage.connection() as connection:
            connection.execute(
                "UPDATE performers SET booking_blocked = true, block_reason = 'rating_zero' WHERE id = %s",
                (self.performer_id,),
            )
        with self.assertRaises(HTTPException) as rejected:
            self.api.create_offer_campaign(
                shift["id"],
                self.api.OfferCampaignCreate(performer_ids=[self.performer_id]),
                principal=self.operator_principal(),
            )
        self.assertEqual(rejected.exception.status_code, 409)
        self.assertEqual(rejected.exception.detail["code"], "performer_not_ready")
        self.assertIn("rating_blocked", rejected.exception.detail["reasons"])

    def test_hour_pay_uses_absolute_duration_across_dst(self):
        start = datetime(2027, 3, 14, 6, 30, tzinfo=timezone.utc)
        end = datetime(2027, 3, 14, 14, 30, tzinfo=timezone.utc)
        total = self.api.calculate_pay_total(
            self.api.Decimal("400.00"), "hour", start, end
        )
        self.assertEqual(self.api._money_string(total), "3200.00")

    def test_consumer_projection_preserves_fields_and_ignores_invalid_values(self):
        person_id = int(uuid4().int % 1000000000) + 500000
        self.person_ids.append(person_id)

        def envelope(version: int, payload: dict) -> dict:
            return {
                "event_id": str(uuid4()),
                "event_type": "people.performer_profile.changed",
                "schema_version": 1,
                "occurred_at": self.now.isoformat(),
                "aggregate_type": "person",
                "aggregate_id": str(person_id),
                "aggregate_version": version,
                "payload": {"person_id": str(person_id), **payload},
            }

        try:
            base = {"profile_status": "active", "display_name": "Consumer Performer"}
            self.assertEqual(
                self.storage.apply_person_event(envelope(1, {
                    **base,
                    "engagement_type": "self_employed",
                    "engagement_type_validation_status": "verified",
                    "funnel_stage": "PERFORMER_READY_FOOD",
                    "medical_book_status": "non_food",
                    "rating": "3.80",
                    "booking_blocked": True,
                    "block_reason": "rating_zero",
                    "documents_status": "verified",
                })),
                "applied",
            )
            created = self.storage.get_performer_by_person_id(person_id)
            self.performer_ids.append(created["id"])
            self.assertEqual(created["rating"], self.api.Decimal("3.80"))
            self.assertTrue(created["booking_blocked"])
            self.assertEqual(created["documents_status"], "verified")

            self.assertEqual(
                self.storage.apply_person_event(envelope(2, {**base, "completed_shifts_count": 1})),
                "applied",
            )
            preserved = self.storage.get_performer_by_person_id(person_id)
            self.assertEqual(preserved["rating"], self.api.Decimal("3.80"))
            self.assertTrue(preserved["booking_blocked"])
            self.assertEqual(preserved["block_reason"], "rating_zero")
            self.assertEqual(preserved["documents_status"], "verified")

            self.assertEqual(
                self.storage.apply_person_event(envelope(3, {
                    **base,
                    "block_reason": 123,
                    "documents_status": "broken",
                })),
                "applied",
            )
            still_preserved = self.storage.get_performer_by_person_id(person_id)
            self.assertEqual(still_preserved["block_reason"], "rating_zero")
            self.assertEqual(still_preserved["documents_status"], "verified")
        finally:
            with self.storage.connection() as connection:
                connection.execute("DELETE FROM person_event_inbox WHERE aggregate_id = %s", (person_id,))
                connection.execute("DELETE FROM person_consumer_state WHERE aggregate_id = %s", (person_id,))
                connection.execute("DELETE FROM performers WHERE person_id = %s", (person_id,))


if __name__ == "__main__":
    unittest.main()
