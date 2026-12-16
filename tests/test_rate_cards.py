import os
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import unittest
from uuid import uuid4

from fastapi import HTTPException


DATABASE_URL = os.getenv("OMS5_TEST_DATABASE_URL")


@unittest.skipUnless(DATABASE_URL, "OMS5_TEST_DATABASE_URL is required")
class RateCardsAndSettingsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from app import main as api
        from app.settings import settings
        from app.storage import storage

        settings.database_url = DATABASE_URL
        storage.migrate()
        cls.api = api
        cls.storage = storage
        api.emit = lambda *args, **kwargs: None
        api.publish_event = lambda *args, **kwargs: None

    def setUp(self):
        self.client_id = str(uuid4())
        self.other_client_id = str(uuid4())
        now = datetime.now(timezone.utc)
        self.storage.create_client({
            "id": self.client_id, "name": "Rate Client", "external_id": None,
            "client_type_code": "object", "parent_client_id": None, "created_at": now,
        })
        self.storage.create_client({
            "id": self.other_client_id, "name": "Other Rate Client", "external_id": None,
            "client_type_code": "object", "parent_client_id": None, "created_at": now,
        })
        self.created_shift_ids: list[str] = []
        self.storage.set_setting("cancellation_deadline_hours", 24, None)

    def tearDown(self):
        with self.storage.connection() as connection:
            connection.execute("DELETE FROM shifts WHERE client_id = ANY(%s)", ([self.client_id, self.other_client_id],))
            connection.execute("DELETE FROM client_rate_cards WHERE client_id = ANY(%s)", ([self.client_id, self.other_client_id],))
            connection.execute("DELETE FROM clients WHERE id = ANY(%s)", ([self.client_id, self.other_client_id],))
        self.storage.set_setting("cancellation_deadline_hours", 24, None)

    def principal(self, *roles: str) -> dict:
        return {
            "user_id": str(uuid4()),
            "person_id": str(int(uuid4().int % 1000000000)),
            "display_name": "Operator",
            "roles": list(roles or ("manager",)),
            "type": "user",
        }

    def test_rate_card_create_line_activation_and_conflict(self):
        first = self.api.create_rate_card(
            self.api.RateCardCreate(
                client_id=self.client_id, name="Version 1",
                valid_from=date(2026, 1, 1), valid_to=date(2026, 12, 31),
            ),
            principal=self.principal(),
        )
        self.assertEqual(first["status"], "draft")
        self.assertEqual(first["currency"], "RUB")
        line = self.api.put_rate_card_line(
            first["id"],
            self.api.RateLineUpsert(engagement_type="self_employed", pay_unit="hour", pay_rate="400"),
            principal=self.principal("supervisor"),
        )
        self.assertEqual(line["pay_rate"], "400.00")
        self.assertEqual(line["pay_unit"], "hour")

        default_unit = self.api.put_rate_card_line(
            first["id"],
            self.api.RateLineUpsert(engagement_type="gph", pay_rate="5000.5"),
            principal=self.principal("administrator"),
        )
        self.assertEqual(default_unit["pay_unit"], "shift")
        self.assertEqual(default_unit["pay_rate"], "5000.50")

        activated = self.api.patch_rate_card(
            first["id"],
            self.api.RateCardUpdate(status="active"),
            principal=self.principal(),
        )
        self.assertEqual(activated["status"], "active")

        second = self.api.create_rate_card(
            self.api.RateCardCreate(client_id=self.client_id, name="Version 2", valid_from=date(2026, 1, 1)),
            principal=self.principal(),
        )
        with self.assertRaises(HTTPException) as conflict:
            self.api.patch_rate_card(
                second["id"],
                self.api.RateCardUpdate(status="active"),
                principal=self.principal(),
            )
        self.assertEqual(conflict.exception.status_code, 409)
        self.assertEqual(conflict.exception.detail["code"], "active_rate_card_exists")

        other = self.api.create_rate_card(
            self.api.RateCardCreate(client_id=self.other_client_id, name="Other", valid_from=date(2026, 1, 1)),
            principal=self.principal(),
        )
        self.api.patch_rate_card(
            other["id"], self.api.RateCardUpdate(status="active"), principal=self.principal()
        )

    def test_rate_card_line_validation_and_archived_card(self):
        card = self.api.create_rate_card(
            self.api.RateCardCreate(client_id=self.client_id, name="Card", valid_from=date(2026, 1, 1)),
            principal=self.principal(),
        )
        for rate in (0, -1, "1.234", "abc", None, True):
            with self.subTest(rate=rate):
                with self.assertRaises(HTTPException) as invalid:
                    self.api.put_rate_card_line(
                        card["id"],
                        self.api.RateLineUpsert(engagement_type="self_employed", pay_unit="shift", pay_rate=rate),
                        principal=self.principal(),
                    )
                self.assertEqual(invalid.exception.status_code, 422)
                self.assertEqual(invalid.exception.detail["code"], "invalid_rate")
        self.api.patch_rate_card(
            card["id"], self.api.RateCardUpdate(status="archived"), principal=self.principal()
        )
        with self.assertRaises(HTTPException) as archived:
            self.api.put_rate_card_line(
                card["id"],
                self.api.RateLineUpsert(engagement_type="self_employed", pay_unit="shift", pay_rate="300"),
                principal=self.principal(),
            )
        self.assertEqual(archived.exception.status_code, 409)
        self.assertEqual(archived.exception.detail["code"], "rate_card_archived")

    def test_concurrent_activation_produces_single_active_card(self):
        cards = [
            self.api.create_rate_card(
                self.api.RateCardCreate(client_id=self.client_id, name=f"Card {index}", valid_from=date(2026, 1, 1)),
                principal=self.principal(),
            )
            for index in range(2)
        ]

        def activate(card_id: str):
            try:
                self.storage.update_rate_card(card_id, {"status": "active", "updated_at": datetime.now(timezone.utc)})
                return "active"
            except Exception as exc:
                return type(exc).__name__

        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(activate, [card["id"] for card in cards]))
        self.assertEqual(results.count("active"), 1)
        with self.storage.connection() as connection:
            active_count = connection.execute(
                "SELECT count(*) AS count FROM client_rate_cards WHERE client_id = %s AND status = 'active'",
                (self.client_id,),
            ).fetchone()["count"]
        self.assertEqual(active_count, 1)

    def test_shift_rate_line_copy_and_source_conflict(self):
        card = self.api.create_rate_card(
            self.api.RateCardCreate(client_id=self.client_id, name="Card", valid_from=date(2026, 1, 1)),
            principal=self.principal(),
        )
        line = self.api.put_rate_card_line(
            card["id"],
            self.api.RateLineUpsert(engagement_type="self_employed", pay_unit="hour", pay_rate="400.00"),
            principal=self.principal(),
        )
        self.api.patch_rate_card(card["id"], self.api.RateCardUpdate(status="active"), principal=self.principal())
        starts_at = datetime.now(timezone.utc) + timedelta(days=20)
        principal = self.principal()
        shift = self.api.create_shift(
            self.api.ShiftCreate(
                client_id=self.client_id,
                starts_at=starts_at,
                ends_at=starts_at + timedelta(hours=8),
                rate_line_id=line["id"],
            ),
            principal=principal,
        )
        self.assertEqual(shift["pay_rate"], "400.00")
        self.assertEqual(shift["pay_currency"], "RUB")
        self.assertEqual(shift["pay_unit"], "hour")
        self.assertEqual(shift["rate_line_id"], line["id"])

        with self.assertRaises(HTTPException) as conflict:
            self.api.create_shift(
                self.api.ShiftCreate(
                    client_id=self.client_id,
                    starts_at=starts_at + timedelta(days=1),
                    ends_at=starts_at + timedelta(days=1, hours=4),
                    rate_line_id=line["id"],
                    pay_rate="300",
                ),
                principal=principal,
            )
        self.assertEqual(conflict.exception.status_code, 422)
        self.assertEqual(conflict.exception.detail["code"], "rate_source_conflict")

        for currency in ("USD", "EUR"):
            with self.subTest(currency=currency):
                with self.assertRaises(HTTPException) as unsupported:
                    self.api.create_shift(
                        self.api.ShiftCreate(
                            client_id=self.client_id,
                            starts_at=starts_at + timedelta(days=2),
                            ends_at=starts_at + timedelta(days=2, hours=4),
                            pay_rate="300",
                            pay_currency=currency,
                        ),
                        principal=principal,
                    )
                self.assertEqual(unsupported.exception.status_code, 422)
                self.assertEqual(unsupported.exception.detail["code"], "unsupported_currency")

        with self.assertRaises(HTTPException) as missing_line:
            self.api.create_shift(
                self.api.ShiftCreate(
                    client_id=self.client_id,
                    starts_at=starts_at + timedelta(days=3),
                    ends_at=starts_at + timedelta(days=3, hours=4),
                    rate_line_id=str(uuid4()),
                ),
                principal=principal,
            )
        self.assertEqual(missing_line.exception.status_code, 404)
        self.assertEqual(missing_line.exception.detail["code"], "rate_line_not_found")

        self.api.patch_rate_card(card["id"], self.api.RateCardUpdate(status="archived"), principal=principal)
        with self.assertRaises(HTTPException) as archived:
            self.api.create_shift(
                self.api.ShiftCreate(
                    client_id=self.client_id,
                    starts_at=starts_at + timedelta(days=4),
                    ends_at=starts_at + timedelta(days=4, hours=4),
                    rate_line_id=line["id"],
                ),
                principal=principal,
            )
        self.assertEqual(archived.exception.status_code, 409)
        self.assertEqual(archived.exception.detail["code"], "rate_card_archived")

    def test_settings_patch_roles_and_validation(self):
        result = self.api.patch_operations_settings(
            {"cancellation_deadline_hours": 12}, principal=self.principal("manager")
        )
        self.assertEqual(result, {"cancellation_deadline_hours": 12})
        self.assertEqual(self.storage.get_cancellation_deadline_hours(), 12)
        for role in ("supervisor", "administrator"):
            self.assertEqual(
                self.api.patch_operations_settings(
                    {"cancellation_deadline_hours": 24}, principal=self.principal(role)
                ),
                {"cancellation_deadline_hours": 24},
            )
        for value in (0, 721, -1, 12.5, "12", True, None):
            with self.subTest(value=value):
                with self.assertRaises(HTTPException) as invalid:
                    self.api.patch_operations_settings(
                        {"cancellation_deadline_hours": value}, principal=self.principal()
                    )
                self.assertEqual(invalid.exception.status_code, 422)
                self.assertEqual(invalid.exception.detail["code"], "invalid_setting")
        with self.assertRaises(HTTPException) as extra:
            self.api.patch_operations_settings(
                {"cancellation_deadline_hours": 12, "other": 1}, principal=self.principal()
            )
        self.assertEqual(extra.exception.status_code, 422)
        self.assertEqual(extra.exception.detail["code"], "invalid_setting")
        with self.assertRaises(HTTPException) as forbidden:
            self.api.patch_operations_settings(
                {"cancellation_deadline_hours": 12}, principal=self.principal("performer")
            )
        self.assertEqual(forbidden.exception.status_code, 403)
        self.assertEqual(forbidden.exception.detail["code"], "operator_role_required")

    def test_rate_card_endpoints_reject_performer_role(self):
        performer = self.principal("performer")
        with self.assertRaises(HTTPException) as create_denied:
            self.api.create_rate_card(
                self.api.RateCardCreate(client_id=self.client_id, name="Denied", valid_from=date(2026, 1, 1)),
                principal=performer,
            )
        self.assertEqual(create_denied.exception.status_code, 403)
        self.assertEqual(create_denied.exception.detail["code"], "operator_role_required")
        with self.assertRaises(HTTPException) as settings_denied:
            self.api.patch_operations_settings({"cancellation_deadline_hours": 12}, principal=performer)
        self.assertEqual(settings_denied.exception.status_code, 403)
        self.assertEqual(settings_denied.exception.detail["code"], "operator_role_required")


if __name__ == "__main__":
    unittest.main()
