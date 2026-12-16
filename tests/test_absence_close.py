import os
import unittest
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from fastapi import HTTPException


DATABASE_URL = os.getenv("OMS5_TEST_DATABASE_URL")


@unittest.skipUnless(DATABASE_URL, "OMS5_TEST_DATABASE_URL is required")
class AbsenceCloseAndOutcomeTest(unittest.TestCase):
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
        self.storage.sync_performer({
            "id": self.performer_id, "person_id": self.person_id, "display_name": "Performer",
            "email": None, "phone": None, "status": "active", "source_version": 1,
            "synced_at": self.now, "engagement_type": "self_employed",
            "engagement_type_validation_status": "verified", "funnel_stage": "PERFORMER_READY_FOOD",
            "medical_book_status": "food", "completed_shifts_count": 0, "documents_status": "verified",
        }, created=True)

    def tearDown(self):
        with self.storage.connection() as connection:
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

    def assign(self, shift_id: str) -> dict:
        return self.storage.assign_shift(
            shift_id, performer_id=self.performer_id, source="catalog", person_id=self.person_id
        )

    def make_due(self, shift: dict, assignment_id: str, *, starts_at=None) -> tuple[datetime, datetime]:
        old_start = starts_at or (self.now - timedelta(days=100))
        old_end = old_start + timedelta(hours=8)
        with self.storage.connection() as connection:
            connection.execute("UPDATE shifts SET starts_at = %s, ends_at = %s, publish_at = %s WHERE id = %s", (
                old_start, old_end, old_start - timedelta(hours=1), shift["id"],
            ))
            connection.execute("UPDATE shift_assignments SET starts_at = %s, ends_at = %s WHERE id = %s", (
                old_start, old_end, assignment_id,
            ))
        self.shift_ids.append(shift["id"])
        return old_start, old_end

    def admin_principal(self, roles=None) -> dict:
        return {
            "user_id": str(uuid4()), "person_id": str(self.person_id + 900000),
            "display_name": "Operator", "roles": roles or ["administrator"], "type": "user",
        }

    def test_client_timesheet_missing_closes_completed_with_payable(self):
        shift = self.make_shift()
        result = self.assign(shift["id"])
        assignment_id = result["assignment"]["id"]
        _, ends_at = self.make_due(shift, assignment_id)
        closed, events = self.storage.auto_close_unfilled(self.now)
        self.assertIn(shift["id"], closed)
        self.assertEqual(events[0]["reason"], "client_timesheet_missing")
        with self.storage.connection() as connection:
            shift_row = connection.execute("SELECT * FROM shifts WHERE id = %s", (shift["id"],)).fetchone()
            assignment = connection.execute("SELECT * FROM shift_assignments WHERE id = %s", (assignment_id,)).fetchone()
            payable = connection.execute("SELECT * FROM performer_payables WHERE assignment_id = %s", (assignment_id,)).fetchone()
            outbox = connection.execute(
                """
                SELECT topic, event_type, aggregate_version, payload
                FROM operations_outbox WHERE assignment_id = %s AND event_type = 'operations.shift.completed'
                ORDER BY topic
                """,
                (assignment_id,),
            ).fetchall()
            forbidden = connection.execute(
                """
                SELECT count(*) AS count FROM operations_outbox
                WHERE assignment_id = %s AND event_type IN ('operations.shift.no_show', 'operations.shift.absence_pending_review')
                """,
                (assignment_id,),
            ).fetchone()["count"]
        self.assertEqual(shift_row["status"], "A80_CLOSED")
        self.assertEqual(shift_row["close_reason"], "failed")
        self.assertEqual(shift_row["failure_reason"], "client_timesheet_missing")
        self.assertTrue(shift_row["auto_closed"])
        self.assertEqual(shift_row["auto_close_reason"], "client_timesheet_missing")
        self.assertEqual(shift_row["rating_effect"], "completed")
        self.assertFalse(shift_row["verification_required"])
        self.assertIsNone(shift_row["verification_reason"])
        self.assertEqual(shift_row["assigned_performer_id"], self.performer_id)
        self.assertEqual(shift_row["assigned_performer_person_id"], self.person_id)
        self.assertEqual(assignment["status"], "completed")
        self.assertEqual(assignment["completed_at"], ends_at)
        self.assertIsNone(assignment["removed_at"])
        self.assertIsNone(assignment["cancelled_at"])
        self.assertEqual(assignment["cancelled_by"], None)
        self.assertIsNotNone(payable)
        self.assertEqual(payable["status"], "owed")
        self.assertEqual(str(payable["amount"]), "3200.00")
        self.assertEqual(payable["reason"], "client_timesheet_missing")
        self.assertEqual(forbidden, 0)
        shift_completed = next(row for row in outbox if row["topic"] == "operations.shift.v1")
        payload = shift_completed["payload"]["payload"]
        self.assertEqual(payload["completion_basis"], "client_timesheet_missing")
        self.assertEqual(payload["close_reason"], "failed")
        self.assertEqual(payload["failure_reason"], "client_timesheet_missing")
        self.assertTrue(any(row["topic"] == "operations.performer.v1" for row in outbox))

        closed_again, events_again = self.storage.auto_close_unfilled(self.now)
        self.assertNotIn(shift["id"], closed_again)
        with self.storage.connection() as connection:
            count = connection.execute("SELECT count(*) AS count FROM performer_payables WHERE assignment_id = %s", (assignment_id,)).fetchone()["count"]
            event_count = connection.execute(
                "SELECT count(*) AS count FROM operations_outbox WHERE assignment_id = %s AND event_type = 'operations.shift.completed'",
                (assignment_id,),
            ).fetchone()["count"]
        self.assertEqual(count, 1)
        self.assertEqual(event_count, 2)

    def test_before_deadline_and_unassigned_due_shift(self):
        shift = self.make_shift()
        result = self.assign(shift["id"])
        assignment_id = result["assignment"]["id"]
        current_month_start = self.now.replace(day=1, hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
        self.make_due(shift, assignment_id, starts_at=current_month_start)
        deadline = self.storage.reporting_period_deadline(current_month_start)
        closed, _ = self.storage.auto_close_unfilled(self.now)
        self.assertNotIn(shift["id"], closed)
        closed_before, _ = self.storage.auto_close_unfilled(deadline - timedelta(seconds=1))
        self.assertNotIn(shift["id"], closed_before)

        unassigned = self.make_shift(client_id=self.other_object_id)
        old_start = self.now - timedelta(days=120)
        with self.storage.connection() as connection:
            connection.execute("UPDATE shifts SET starts_at = %s, ends_at = %s WHERE id = %s", (
                old_start, old_start + timedelta(hours=8), unassigned["id"],
            ))
        closed, events = self.storage.auto_close_unfilled(self.now)
        self.assertIn(unassigned["id"], closed)
        with self.storage.connection() as connection:
            row = connection.execute("SELECT * FROM shifts WHERE id = %s", (unassigned["id"],)).fetchone()
            payable_count = connection.execute("SELECT count(*) AS count FROM performer_payables WHERE shift_id = %s", (unassigned["id"],)).fetchone()["count"]
            outbox_count = connection.execute("SELECT count(*) AS count FROM operations_outbox WHERE payload->'payload'->>'shift_id' = %s", (unassigned["id"],)).fetchone()["count"]
        self.assertEqual(row["failure_reason"], "no_performer_found")
        self.assertEqual(row["close_reason"], "failed")
        self.assertTrue(row["auto_closed"])
        self.assertEqual(payable_count, 0)
        self.assertEqual(outbox_count, 0)

    def test_invalid_timesheet_requires_verification_without_payable(self):
        shift = self.make_shift()
        result = self.assign(shift["id"])
        assignment_id = result["assignment"]["id"]
        old_start, _ = self.make_due(shift, assignment_id)
        with self.storage.connection() as connection:
            constraint = connection.execute(
                """
                SELECT conname, pg_get_constraintdef(oid) AS definition
                FROM pg_constraint
                WHERE conrelid = 'timesheets'::regclass AND contype = 'c' AND pg_get_constraintdef(oid) LIKE '%hours%'
                LIMIT 1
                """
            ).fetchone()
        try:
            if constraint is not None:
                with self.storage.connection() as connection:
                    connection.execute(f'ALTER TABLE timesheets DROP CONSTRAINT "{constraint["conname"]}"')
            with self.storage.connection() as connection:
                connection.execute(
                    """
                    INSERT INTO timesheets (id, performer_id, shift_id, work_date, hours, status, created_at)
                    VALUES (%s, %s, %s, %s, 30, 'submitted', now())
                    """,
                    (str(uuid4()), self.performer_id, shift["id"], old_start.date()),
                )
            closed, events = self.storage.auto_close_unfilled(self.now)
            self.assertIn(shift["id"], closed)
            with self.storage.connection() as connection:
                row = connection.execute("SELECT * FROM shifts WHERE id = %s", (shift["id"],)).fetchone()
                payable_count = connection.execute("SELECT count(*) AS count FROM performer_payables WHERE assignment_id = %s", (assignment_id,)).fetchone()["count"]
            self.assertEqual(row["failure_reason"], "timesheet_invalid")
            self.assertEqual(row["close_reason"], "failed")
            self.assertTrue(row["verification_required"])
            self.assertEqual(row["verification_reason"], "timesheet_invalid")
            self.assertEqual(payable_count, 0)
        finally:
            with self.storage.connection() as connection:
                connection.execute("DELETE FROM timesheets WHERE shift_id = %s", (shift["id"],))
            if constraint is not None:
                with self.storage.connection() as connection:
                    connection.execute(f'ALTER TABLE timesheets ADD CONSTRAINT "{constraint["conname"]}" CHECK (hours > 0 AND hours <= 24)')

    def test_absence_decisions_and_conflict_idempotency(self):
        shift = self.make_shift()
        result = self.assign(shift["id"])
        assignment_id = result["assignment"]["id"]
        # Close normally first then correct to explicit absence.
        self.api.transition_shift(
            shift["id"], self.api.ShiftTransition(new_status="A80_CLOSED", close_reason="paid"),
            principal=self.admin_principal(),
        )
        with self.assertRaises(HTTPException) as not_required:
            self.api.absence_decision(shift["id"], self.api.AbsenceDecisionRequest(decision="confirmed"), self.admin_principal())
        self.assertEqual(not_required.exception.status_code, 409)
        self.assertEqual(not_required.exception.detail["code"], "absence_decision_not_required")
        corrected = self.api.outcome_correction(
            shift["id"],
            self.api.OutcomeCorrectionRequest(close_reason="failed", failure_reason="absence", reason="manual review"),
            self.admin_principal(),
        )
        self.assertEqual(corrected["revision"], 1)
        self.assertTrue(corrected["verification_required"])
        with self.assertRaises(HTTPException) as supervisor:
            self.api.absence_decision(
                shift["id"], self.api.AbsenceDecisionRequest(decision="confirmed"), self.admin_principal(["supervisor"])
            )
        self.assertEqual(supervisor.exception.status_code, 403)
        confirmed = self.api.absence_decision(
            shift["id"], self.api.AbsenceDecisionRequest(decision="confirmed", comment="absent"), self.admin_principal(["manager"])
        )
        self.assertEqual(confirmed, {"decision": "confirmed", "verification_required": False})
        repeated = self.api.absence_decision(
            shift["id"], self.api.AbsenceDecisionRequest(decision="confirmed"), self.admin_principal()
        )
        self.assertEqual(repeated, {"decision": "confirmed", "verification_required": False})
        with self.assertRaises(HTTPException) as conflict:
            self.api.absence_decision(shift["id"], self.api.AbsenceDecisionRequest(decision="rejected"), self.admin_principal())
        self.assertEqual(conflict.exception.status_code, 409)
        self.assertEqual(conflict.exception.detail["code"], "absence_decision_conflict")
        with self.storage.connection() as connection:
            shift_row = connection.execute("SELECT rating_effect, verification_required, outcome_revision FROM shifts WHERE id = %s", (shift["id"],)).fetchone()
            payable = connection.execute("SELECT status FROM performer_payables WHERE assignment_id = %s", (assignment_id,)).fetchone()
            no_show_events = connection.execute(
                "SELECT count(*) AS count FROM operations_outbox WHERE assignment_id = %s AND event_type = 'operations.shift.no_show'",
                (assignment_id,),
            ).fetchone()["count"]
            no_show = connection.execute(
                "SELECT payload FROM operations_outbox WHERE assignment_id = %s AND event_type = 'operations.shift.no_show'",
                (assignment_id,),
            ).fetchone()
        self.assertEqual(shift_row["rating_effect"], "no_show")
        self.assertFalse(shift_row["verification_required"])
        self.assertEqual(payable["status"], "cancelled")
        self.assertEqual(no_show_events, 1)
        self.assertEqual(no_show["payload"]["payload"]["revision"], 1)
        self.assertIn("deadline_at", no_show["payload"]["payload"])

        correction2 = self.api.outcome_correction(
            shift["id"],
            self.api.OutcomeCorrectionRequest(close_reason="failed", failure_reason="absence", reason="new revision"),
            self.admin_principal(),
        )
        self.assertEqual(correction2["revision"], 2)
        rejected = self.api.absence_decision(
            shift["id"], self.api.AbsenceDecisionRequest(decision="rejected", comment="not absent"), self.admin_principal()
        )
        self.assertEqual(rejected, {"decision": "rejected", "verification_required": False})
        rejected_again = self.api.absence_decision(
            shift["id"], self.api.AbsenceDecisionRequest(decision="rejected", comment="not absent"), self.admin_principal()
        )
        self.assertEqual(rejected_again, {"decision": "rejected", "verification_required": False})
        with self.storage.connection() as connection:
            shift_row = connection.execute("SELECT close_reason, failure_reason, rating_effect, outcome_revision, verification_required FROM shifts WHERE id = %s", (shift["id"],)).fetchone()
            payable = connection.execute("SELECT status, reason FROM performer_payables WHERE assignment_id = %s", (assignment_id,)).fetchone()
            corrected_events = connection.execute(
                "SELECT payload FROM operations_outbox WHERE assignment_id = %s AND event_type = 'operations.shift.outcome_corrected' ORDER BY aggregate_version",
                (assignment_id,),
            ).fetchall()
        self.assertEqual(shift_row["close_reason"], "paid")
        self.assertIsNone(shift_row["failure_reason"])
        self.assertEqual(shift_row["rating_effect"], "none")
        self.assertEqual(shift_row["outcome_revision"], 3)
        self.assertFalse(shift_row["verification_required"])
        self.assertEqual(payable["status"], "owed")
        self.assertEqual(payable["reason"], "shift_completed")
        self.assertEqual(len(corrected_events), 3)
        last_payload = corrected_events[-1]["payload"]["payload"]
        self.assertEqual(last_payload["previous_close_reason"], "failed")
        self.assertEqual(last_payload["previous_failure_reason"], "absence")
        self.assertEqual(last_payload["close_reason"], "paid")
        self.assertEqual(last_payload["rating_effect"], "none")

    def test_outcome_corrections_for_other_failures_do_not_create_payable(self):
        shift = self.make_shift()
        principal = self.admin_principal()
        self.api.transition_shift(
            shift["id"],
            self.api.ShiftTransition(new_status="A80_CLOSED", close_reason="failed", failure_reason="client_rejected"),
            principal,
        )
        corrected = self.api.outcome_correction(
            shift["id"],
            self.api.OutcomeCorrectionRequest(
                close_reason="failed", failure_reason="manual_admin_decision", reason="manual decision"
            ),
            principal,
        )
        self.assertEqual(corrected["rating_effect"], "none")
        self.assertFalse(corrected["verification_required"])
        with self.storage.connection() as connection:
            payable_count = connection.execute(
                "SELECT count(*) AS count FROM performer_payables WHERE shift_id = %s", (shift["id"],)
            ).fetchone()["count"]
            events = connection.execute(
                "SELECT payload FROM operations_outbox WHERE payload->'payload'->>'shift_id' = %s AND event_type = 'operations.shift.outcome_corrected'",
                (shift["id"],),
            ).fetchall()
        self.assertEqual(payable_count, 0)
        self.assertEqual(len(events), 1)
        payload = events[0]["payload"]["payload"]
        self.assertEqual(payload["previous_failure_reason"], "client_rejected")
        self.assertEqual(payload["failure_reason"], "manual_admin_decision")
        self.assertEqual(payload["rating_effect"], "none")

    def test_outcome_correction_validation_and_archive(self):
        shift = self.make_shift()
        self.assign(shift["id"])
        self.api.transition_shift(
            shift["id"], self.api.ShiftTransition(new_status="A80_CLOSED", close_reason="paid"),
            principal=self.admin_principal(),
        )
        with self.assertRaises(HTTPException) as manager:
            self.api.outcome_correction(
                shift["id"],
                self.api.OutcomeCorrectionRequest(close_reason="failed", failure_reason="absence", reason="x"),
                self.admin_principal(["manager"]),
            )
        self.assertEqual(manager.exception.status_code, 403)
        with self.assertRaises(HTTPException) as invalid:
            self.api.outcome_correction(
                shift["id"],
                self.api.OutcomeCorrectionRequest(close_reason="paid", failure_reason="absence", reason="x"),
                self.admin_principal(),
            )
        self.assertEqual(invalid.exception.status_code, 422)
        self.assertEqual(invalid.exception.detail["code"], "invalid_outcome")
        corrected = self.api.outcome_correction(
            shift["id"],
            self.api.OutcomeCorrectionRequest(close_reason="failed", failure_reason="absence", reason="absent"),
            self.admin_principal(),
        )
        self.assertEqual(corrected["rating_effect"], "none")
        with self.storage.connection() as connection:
            events = connection.execute(
                "SELECT event_type, aggregate_version FROM operations_outbox WHERE payload->'payload'->>'shift_id' = %s AND topic = 'operations.shift.v1' ORDER BY aggregate_version",
                (shift["id"],),
            ).fetchall()
        event_types = [row["event_type"] for row in events]
        self.assertIn("operations.shift.absence_pending_review", event_types)
        self.assertEqual(events[-1]["event_type"], "operations.shift.absence_pending_review")
        with self.storage.connection() as connection:
            connection.execute("UPDATE shifts SET status = 'A90_ARCHIVE' WHERE id = %s", (shift["id"],))
        with self.assertRaises(HTTPException) as archived:
            self.api.outcome_correction(
                shift["id"],
                self.api.OutcomeCorrectionRequest(close_reason="paid", reason="archive"),
                self.admin_principal(),
            )
        self.assertEqual(archived.exception.status_code, 409)
        self.assertEqual(archived.exception.detail["code"], "shift_archived")


if __name__ == "__main__":
    unittest.main()
