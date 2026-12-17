import os
import unittest
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from fastapi import HTTPException, Response


DATABASE_URL = os.getenv("OMS5_TEST_DATABASE_URL")


@unittest.skipUnless(DATABASE_URL, "OMS5_TEST_DATABASE_URL is required")
class BookingHistoryApiTest(unittest.TestCase):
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
        self.other_head_id = str(uuid4())
        self.other_object_id = str(uuid4())
        self.storage.create_client({
            "id": self.head_id, "name": "ООО Ромашка", "external_id": None,
            "client_type_code": "head", "parent_client_id": None, "created_at": self.now,
        })
        self.storage.create_client({
            "id": self.object_id, "name": "Кофейня на Ленина", "external_id": None,
            "client_type_code": "object", "parent_client_id": self.head_id,
            "created_at": self.now, "timezone": "Europe/Moscow",
            "address": "Москва, ул. Ленина, 1", "city": "Москва", "country_code": "RU",
        })
        self.storage.create_client({
            "id": self.other_head_id, "name": "Другой клиент", "external_id": None,
            "client_type_code": "head", "parent_client_id": None, "created_at": self.now,
        })
        self.storage.create_client({
            "id": self.other_object_id, "name": "Другой объект", "external_id": None,
            "client_type_code": "object", "parent_client_id": self.other_head_id,
            "created_at": self.now,
        })
        self.person_id = int(uuid4().int % 900000000) + 1
        self.performer_id = str(uuid4())
        self.other_person_id = int(uuid4().int % 900000000) + 1
        self.other_performer_id = str(uuid4())
        self.person_ids = [self.person_id, self.other_person_id]
        self.performer_ids = [self.performer_id, self.other_performer_id]
        self.shift_ids: list[str] = []
        self.assignment_ids: list[str] = []
        self.idempotency_keys: list[str] = []
        for performer_id, person_id, name in (
            (self.performer_id, self.person_id, "Иванов Иван"),
            (self.other_performer_id, self.other_person_id, "Петров Пётр"),
        ):
            self.storage.sync_performer({
                "id": performer_id, "person_id": person_id, "display_name": name,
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
            if self.assignment_ids:
                connection.execute(
                    "DELETE FROM person_event_failed WHERE payload::text = ANY(%s)",
                    ([f"%{assignment_id}%" for assignment_id in self.assignment_ids],),
                )
            connection.execute("DELETE FROM operations_outbox WHERE person_id = ANY(%s)", (self.person_ids,))
            connection.execute(
                "DELETE FROM shifts WHERE client_id = ANY(%s)",
                ([self.head_id, self.object_id, self.other_head_id, self.other_object_id],),
            )
            connection.execute(
                "DELETE FROM clients WHERE id = ANY(%s)",
                ([self.head_id, self.object_id, self.other_head_id, self.other_object_id],),
            )
            connection.execute("DELETE FROM performers WHERE id = ANY(%s)", (self.performer_ids,))

    def performer_principal(self, person_id: int | None = None) -> dict:
        return {
            "user_id": str(uuid4()),
            "person_id": str(person_id if person_id is not None else self.person_id),
            "display_name": "Performer",
            "roles": ["performer"],
            "type": "user",
        }

    def operator_principal(self) -> dict:
        return {
            "user_id": str(uuid4()),
            "person_id": str(self.person_id + 500000),
            "display_name": "Operator",
            "roles": ["administrator"],
            "type": "user",
        }

    def make_shift(self, *, starts_at=None, client_id=None, status="A20_SOURCING") -> dict:
        starts = starts_at or (self.now + timedelta(days=2, seconds=len(self.shift_ids)))
        shift = {
            "id": str(uuid4()), "client_id": client_id or self.object_id,
            "starts_at": starts, "ends_at": starts + timedelta(hours=8),
            "location": "loc", "required_performers_count": 1,
            "created_by_user_id": None, "status": status,
            "assigned_performer_id": None, "assigned_performer_person_id": None,
            "close_reason": None, "failure_reason": None,
            "auto_closed": False, "auto_close_reason": None,
            "created_at": self.now, "updated_at": self.now,
            "publish_at": self.now - timedelta(hours=1),
            "required_engagement_type": "self_employed",
            "required_medical_book_status": "non_food",
            "pay_rate": "400.00", "pay_currency": "RUB", "pay_unit": "hour",
            "rate_line_id": None, "description": "Описание смены",
            "on_site_contact": "Администратор объекта", "version": 0,
        }
        created = self.storage.create_shift(shift)
        self.shift_ids.append(created["id"])
        return created

    def book(self, shift_id: str, *, principal=None) -> dict:
        key = str(uuid4())
        self.idempotency_keys.append(key)
        result = self.api.create_booking(
            shift_id,
            self.api.BookingCreate(comment="test"),
            Response(),
            key,
            principal or self.performer_principal(),
        )
        self.assignment_ids.append(result["booking_id"])
        return result

    def complete_shift(self, shift_id: str) -> None:
        principal = self.operator_principal()
        for target in ("A40_EXECUTION", "A50_VERIFY", "A60_SETTLE"):
            self.api.transition_shift(shift_id, self.api.ShiftTransition(new_status=target), principal)

    def test_history_filters_status_pagination_and_ownership(self):
        booked_shift = self.make_shift(starts_at=self.now + timedelta(days=3))
        completed_shift = self.make_shift(starts_at=self.now + timedelta(days=2))
        cancelled_shift = self.make_shift(starts_at=self.now + timedelta(days=1))
        booked = self.book(booked_shift["id"])
        completed = self.book(completed_shift["id"])
        self.complete_shift(completed_shift["id"])
        cancelled = self.book(cancelled_shift["id"])
        cancel_key = str(uuid4())
        self.idempotency_keys.append(cancel_key)
        self.api.cancel_booking(
            cancelled["booking_id"],
            self.api.BookingCancelRequest(reason_code="schedule_conflict"),
            cancel_key,
            self.performer_principal(),
        )

        first = self.api.list_bookings(
            Response(), status=None, starts_at_from=None, starts_at_to=None,
            cursor=None, limit="2", order="desc", principal=self.performer_principal(),
        )
        self.assertEqual(len(first["items"]), 2)
        self.assertEqual([item["booking_id"] for item in first["items"]], [booked["booking_id"], completed["booking_id"]])
        response = Response()
        first_page = self.api.list_bookings(
            response, status=None, starts_at_from=None, starts_at_to=None,
            cursor=None, limit="2", order="desc", principal=self.performer_principal(),
        )
        cursor = response.headers.get("X-Next-Cursor")
        self.assertIsNotNone(cursor)
        second_response = Response()
        second_page = self.api.list_bookings(
            second_response, status=None, starts_at_from=None, starts_at_to=None,
            cursor=cursor, limit="2", order="desc", principal=self.performer_principal(),
        )
        self.assertEqual(len(first_page["items"]), 2)
        self.assertEqual([item["booking_id"] for item in second_page["items"]], [cancelled["booking_id"]])
        self.assertIsNone(second_response.headers.get("X-Next-Cursor"))

        filtered = self.api.list_bookings(
            Response(), status=["booked,completed"], starts_at_from=None, starts_at_to=None,
            cursor=None, limit="20", order="asc", principal=self.performer_principal(),
        )
        self.assertEqual(
            {item["status"] for item in filtered["items"]},
            {"booked", "completed"},
        )
        self.assertEqual([item["booking_id"] for item in filtered["items"]], [completed["booking_id"], booked["booking_id"]])

        item = next(item for item in filtered["items"] if item["booking_id"] == completed["booking_id"])
        self.assertEqual(item["client"], {"name": "ООО Ромашка", "object_name": "Кофейня на Ленина"})
        self.assertEqual(item["location"], {"address": "Москва, ул. Ленина, 1", "city": "Москва"})
        self.assertEqual(item["timezone"], "Europe/Moscow")
        self.assertEqual(item["pay"], {"rate": "400.00", "currency": "RUB", "unit": "hour", "total": "3200.00"})
        self.assertIsNone(item["timesheet"])
        self.assertEqual(item["rating_status"], "pending")
        self.assertIsNone(item["rating_delta"])

        with self.assertRaises(HTTPException) as foreign:
            self.api.get_booking(completed["booking_id"], self.performer_principal(self.other_person_id))
        self.assertEqual(foreign.exception.status_code, 404)
        self.assertEqual(foreign.exception.detail["code"], "booking_not_found")

        detail = self.api.get_booking(completed["booking_id"], self.performer_principal())
        self.assertEqual(detail["booking_id"], completed["booking_id"])
        self.assertEqual(detail["status"], "completed")
        self.assertEqual(detail["shift"]["description"], "Описание смены")
        self.assertEqual(detail["shift"]["on_site_contact"], "Администратор объекта")
        self.assertEqual([event["type"] for event in detail["events"]], ["booked", "started", "completed"])
        self.assertNotIn("rating_pending", [event["type"] for event in detail["events"]])

    def test_history_validation_errors_and_cursor_mismatch(self):
        shift = self.make_shift()
        self.book(shift["id"])
        principal = self.performer_principal()
        for kwargs, code in (
            ({"status": ["unknown"]}, "validation_error"),
            ({"limit": "0"}, "validation_error"),
            ({"limit": "51"}, "validation_error"),
            ({"limit": "abc"}, "validation_error"),
            ({"order": "sideways"}, "validation_error"),
            ({"starts_at_from": "2026-01-01T00:00:00Z", "starts_at_to": "2027-06-01T00:00:00Z"}, "invalid_period"),
            ({"starts_at_from": "2026-02-01T00:00:00Z", "starts_at_to": "2026-01-01T00:00:00Z"}, "invalid_period"),
            ({"starts_at_from": "bad-date"}, "validation_error"),
        ):
            params = {
                "status": None, "starts_at_from": None, "starts_at_to": None,
                "cursor": None, "limit": "20", "order": "desc",
            }
            params.update(kwargs)
            with self.assertRaises(HTTPException) as error:
                self.api.list_bookings(Response(), principal=principal, **params)
            self.assertEqual(error.exception.status_code, 422, kwargs)
            self.assertEqual(error.exception.detail["code"], code, kwargs)

        response = Response()
        self.make_shift(starts_at=self.now + timedelta(days=4))
        self.make_shift(starts_at=self.now + timedelta(days=5))
        self.book(self.shift_ids[-2])
        self.book(self.shift_ids[-1])
        self.api.list_bookings(
            response, status=None, starts_at_from=None, starts_at_to=None,
            cursor=None, limit="1", order="desc", principal=principal,
        )
        cursor = response.headers["X-Next-Cursor"]
        for bad_cursor in ("not-a-cursor", cursor[:-2] + "AA"):
            with self.assertRaises(HTTPException) as error:
                self.api.list_bookings(
                    Response(), status=None, starts_at_from=None, starts_at_to=None,
                    cursor=bad_cursor, limit="1", order="desc", principal=principal,
                )
            self.assertEqual(error.exception.detail["code"], "invalid_cursor")
        with self.assertRaises(HTTPException) as mismatch:
            self.api.list_bookings(
                Response(), status=["booked"], starts_at_from=None, starts_at_to=None,
                cursor=cursor, limit="1", order="desc", principal=principal,
            )
        self.assertEqual(mismatch.exception.detail["code"], "invalid_cursor")

    def test_history_period_boundary_limit_50_and_asc_equal_starts(self):
        principal = self.performer_principal()
        max_range = self.api.settings.booking_history_max_range_days
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        accepted = self.api.list_bookings(
            Response(), status=None,
            starts_at_from=self.api.utc_iso(base),
            starts_at_to=self.api.utc_iso(base + timedelta(days=max_range)),
            cursor=None, limit="50", order="desc", principal=principal,
        )
        self.assertEqual(accepted["items"], [])
        with self.assertRaises(HTTPException) as beyond:
            self.api.list_bookings(
                Response(), status=None,
                starts_at_from=self.api.utc_iso(base),
                starts_at_to=self.api.utc_iso(base + timedelta(days=max_range, seconds=1)),
                cursor=None, limit="50", order="desc", principal=principal,
            )
        self.assertEqual(beyond.exception.detail["code"], "invalid_period")

        shared_start = self.now + timedelta(days=7)
        first_shift = self.make_shift(starts_at=shared_start)
        second_shift = self.make_shift(starts_at=shared_start, client_id=self.other_object_id)
        first_booking = self.book(first_shift["id"])["booking_id"]
        cancel_key = str(uuid4())
        self.idempotency_keys.append(cancel_key)
        self.api.cancel_booking(
            first_booking,
            self.api.BookingCancelRequest(reason_code="schedule_conflict"),
            cancel_key,
            principal,
        )
        second_booking = self.book(second_shift["id"])["booking_id"]

        response_one = Response()
        page_one = self.api.list_bookings(
            response_one, status=None, starts_at_from=None, starts_at_to=None,
            cursor=None, limit="1", order="asc", principal=principal,
        )
        self.assertEqual(len(page_one["items"]), 1)
        cursor = response_one.headers.get("X-Next-Cursor")
        self.assertIsNotNone(cursor)
        response_two = Response()
        page_two = self.api.list_bookings(
            response_two, status=None, starts_at_from=None, starts_at_to=None,
            cursor=cursor, limit="1", order="asc", principal=principal,
        )
        self.assertEqual(len(page_two["items"]), 1)
        self.assertIsNone(response_two.headers.get("X-Next-Cursor"))
        seen = [page_one["items"][0]["booking_id"], page_two["items"][0]["booking_id"]]
        self.assertEqual(seen, sorted([first_booking, second_booking]))
        self.assertEqual(sorted(seen), sorted([first_booking, second_booking]))

    def test_client_timesheet_missing_and_rating_projection_in_history(self):
        shift = self.make_shift(starts_at=self.now + timedelta(days=2))
        booking = self.book(shift["id"])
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
        with self.storage.connection() as connection:
            outbox = connection.execute(
                """
                SELECT event_id FROM operations_outbox
                WHERE assignment_id = %s AND topic = 'operations.shift.v1'
                  AND event_type = 'operations.shift.completed'
                """,
                (assignment_id,),
            ).fetchone()
            pending = connection.execute(
                """
                SELECT source_event_id, metadata FROM booking_events
                WHERE assignment_id = %s AND event_type = 'rating_pending'
                """,
                (assignment_id,),
            ).fetchone()
            shift_row = connection.execute("SELECT assigned_performer_id FROM shifts WHERE id = %s", (shift["id"],)).fetchone()
        self.assertIsNotNone(outbox)
        self.assertEqual(str(pending["source_event_id"]), str(outbox["event_id"]))
        self.assertEqual(pending["metadata"], {"reason": "completed"})
        self.assertIsNotNone(shift_row["assigned_performer_id"])

        before = self.api.list_bookings(
            Response(), status=None, starts_at_from=None, starts_at_to=None,
            cursor=None, limit="20", order="desc", principal=self.performer_principal(),
        )
        item_before = next(item for item in before["items"] if item["booking_id"] == assignment_id)
        self.assertEqual(item_before["status"], "completed")
        self.assertEqual(item_before["rating_status"], "pending")
        self.assertIsNone(item_before["rating_delta"])
        self.assertIsNotNone(item_before["completed_at"])

        event_id = str(uuid4())
        envelope = {
            "event_id": str(uuid4()),
            "event_type": "people.performer.rating_applied.v1",
            "schema_version": 1,
            "occurred_at": self.api.utc_iso(self.now),
            "aggregate_type": "assignment",
            "aggregate_id": assignment_id,
            "aggregate_version": 1,
            "payload": {
                "event_id": event_id,
                "source_event_id": str(outbox["event_id"]),
                "person_id": str(self.person_id),
                "assignment_id": assignment_id,
                "shift_id": shift["id"],
                "reason": "completed",
                "applied_delta": 0.2,
                "occurred_at": self.api.utc_iso(self.now),
                "aggregate_version": 1,
            },
        }
        self.assertEqual(self.storage.apply_rating_applied_event(envelope), "applied")
        self.assertEqual(self.storage.apply_rating_applied_event(envelope), "duplicate")
        detail = self.api.get_booking(assignment_id, self.performer_principal())
        self.assertEqual(detail["rating_status"], "applied")
        self.assertEqual(detail["rating_delta"], 0.2)
        self.assertNotIn("rating_applied", [event["type"] for event in detail["events"]])

    def test_rating_applied_before_timeline_completion_event_is_preserved(self):
        shift = self.make_shift(starts_at=self.now + timedelta(days=2))
        booking = self.book(shift["id"])
        assignment_id = booking["booking_id"]
        self.complete_shift(shift["id"])
        with self.storage.connection() as connection:
            outbox = connection.execute(
                """
                SELECT event_id FROM operations_outbox
                WHERE assignment_id = %s AND topic = 'operations.shift.v1'
                  AND event_type = 'operations.shift.completed'
                """,
                (assignment_id,),
            ).fetchone()
            connection.execute(
                """
                DELETE FROM booking_events
                WHERE assignment_id = %s::uuid AND event_type = 'completed'
                """,
                (assignment_id,),
            )
        envelope = {
            "event_id": str(uuid4()),
            "event_type": "people.performer.rating_applied.v1",
            "schema_version": 1,
            "occurred_at": self.api.utc_iso(self.now),
            "aggregate_type": "assignment",
            "aggregate_id": assignment_id,
            "aggregate_version": 1,
            "payload": {
                "event_id": str(uuid4()),
                "source_event_id": str(outbox["event_id"]),
                "person_id": str(self.person_id),
                "assignment_id": assignment_id,
                "shift_id": shift["id"],
                "reason": "completed",
                "applied_delta": 0.2,
                "occurred_at": self.api.utc_iso(self.now - timedelta(minutes=1)),
                "aggregate_version": 1,
            },
        }
        self.assertEqual(self.storage.apply_rating_applied_event(envelope), "applied")
        before_timeline = self.api.get_booking(assignment_id, self.performer_principal())
        self.assertEqual(before_timeline["rating_status"], "applied")
        self.assertEqual(before_timeline["rating_delta"], 0.2)
        self.assertNotIn("completed", [event["type"] for event in before_timeline["events"]])

        with self.storage.connection() as connection:
            self.storage.insert_timeline_event(
                connection,
                assignment_id=assignment_id,
                shift_id=shift["id"],
                person_id=self.person_id,
                event_type="completed",
                occurred_at=self.now + timedelta(seconds=30),
                metadata={},
            )
        after_timeline = self.api.get_booking(assignment_id, self.performer_principal())
        self.assertEqual(after_timeline["status"], "completed")
        self.assertEqual(after_timeline["rating_status"], "applied")
        self.assertEqual(after_timeline["rating_delta"], 0.2)
        self.assertEqual([event["type"] for event in after_timeline["events"]], ["booked", "started", "completed"])

    def test_timesheets_snapshot_pay_and_timeline_cancel_metadata(self):
        shift = self.make_shift(starts_at=self.now + timedelta(hours=1))
        booking = self.book(shift["id"])
        assignment_id = booking["booking_id"]
        with self.storage.connection() as connection:
            connection.execute(
                "UPDATE shifts SET pay_rate = 999.00, description = 'changed', on_site_contact = 'changed' WHERE id = %s",
                (shift["id"],),
            )
        created_base = self.now - timedelta(hours=2)
        self.storage.create_timesheet({
            "id": str(uuid4()), "performer_id": self.performer_id, "shift_id": shift["id"],
            "work_date": self.now.date(), "hours": 4.0, "status": "submitted",
            "created_at": created_base,
        })
        self.storage.create_timesheet({
            "id": str(uuid4()), "performer_id": self.performer_id, "shift_id": shift["id"],
            "work_date": (self.now + timedelta(days=1)).date(), "hours": 4.5, "status": "approved",
            "created_at": created_base + timedelta(minutes=5),
        })
        cancel_key = str(uuid4())
        self.idempotency_keys.append(cancel_key)
        result = self.api.cancel_booking(
            assignment_id,
            self.api.BookingCancelRequest(reason_code="illness"),
            cancel_key,
            self.performer_principal(),
        )
        self.assertTrue(result["rating_impact"]["late_cancellation"])
        item = self.api.get_booking(assignment_id, self.performer_principal())
        self.assertEqual(item["status"], "cancelled")
        self.assertEqual(item["cancel_reason_code"], "illness")
        self.assertEqual(item["cancel_initiator"], "performer")
        self.assertIsNotNone(item["cancelled_at"])
        self.assertEqual(item["pay"]["rate"], "400.00")
        self.assertEqual(item["pay"]["total"], "3200.00")
        self.assertEqual(item["timesheet"], {"status": "approved", "hours": 8.5})
        self.assertEqual(item["rating_status"], "pending")
        self.assertIsNone(item["rating_delta"])
        cancelled_event = next(event for event in item["events"] if event["type"] == "cancelled")
        self.assertEqual(cancelled_event["metadata"], {"cancel_reason_code": "illness", "cancelled_by": "performer"})
        with self.storage.connection() as connection:
            outbox = connection.execute(
                """
                SELECT event_id FROM operations_outbox
                WHERE assignment_id = %s AND topic = 'operations.shift.v1'
                  AND event_type = 'operations.shift.assignment_cancelled'
                """,
                (assignment_id,),
            ).fetchone()
            pending = connection.execute(
                """
                SELECT source_event_id, metadata FROM booking_events
                WHERE assignment_id = %s AND event_type = 'rating_pending'
                """,
                (assignment_id,),
            ).fetchone()
        self.assertEqual(str(pending["source_event_id"]), str(outbox["event_id"]))
        self.assertEqual(pending["metadata"], {"reason": "late_cancel"})


if __name__ == "__main__":
    unittest.main()
