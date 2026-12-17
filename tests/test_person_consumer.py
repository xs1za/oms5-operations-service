import json
import os
import unittest
from datetime import datetime, timezone
from threading import Event
from unittest.mock import patch
from uuid import uuid4


DATABASE_URL = os.getenv("OMS5_TEST_DATABASE_URL")


class FakeMessage:
    def __init__(self, value: bytes, partition: int = 0, offset: int = 0):
        self._value = value
        self._partition = partition
        self._offset = offset

    def error(self):
        return None

    def topic(self):
        return "people.performer.v1"

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def value(self):
        return self._value


@unittest.skipUnless(DATABASE_URL, "OMS5_TEST_DATABASE_URL is required")
class PersonConsumerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from app import person_consumer
        from app.settings import settings
        from app.storage import storage

        settings.database_url = DATABASE_URL
        storage.migrate()
        cls.storage = storage
        cls.person_consumer = person_consumer

    def setUp(self):
        self.created_person_ids: list[int] = []
        self.failed_event_ids: list[str] = []

    def tearDown(self):
        if self.created_person_ids:
            with self.storage.connection() as connection:
                connection.execute(
                    "DELETE FROM person_event_inbox WHERE aggregate_id = ANY(%s)", (self.created_person_ids,)
                )
                connection.execute(
                    "DELETE FROM person_consumer_state WHERE aggregate_id = ANY(%s)", (self.created_person_ids,)
                )
                connection.execute(
                    "DELETE FROM performer_booking_locks WHERE performer_id IN (SELECT id FROM performers WHERE person_id = ANY(%s))",
                    (self.created_person_ids,),
                )
                connection.execute("DELETE FROM performers WHERE person_id = ANY(%s)", (self.created_person_ids,))
        if self.failed_event_ids:
            with self.storage.connection() as connection:
                connection.execute("DELETE FROM person_event_failed WHERE event_id = ANY(%s)", (self.failed_event_ids,))

    def envelope(self, aggregate_id: int, version: int, payload: dict, event_type="people.performer_profile.changed") -> dict:
        return {
            "event_id": str(uuid4()),
            "event_type": event_type,
            "schema_version": 1,
            "occurred_at": datetime.now(timezone.utc).isoformat(),
            "aggregate_type": "person",
            "aggregate_id": str(aggregate_id),
            "aggregate_version": version,
            "payload": {"person_id": str(aggregate_id), **payload},
        }

    def run_with_messages(self, messages: list[FakeMessage], stop_event: Event | None = None):
        stop = stop_event or Event()
        committed: list[tuple[int, int]] = []
        seeks: list[tuple[int, int]] = []
        closed = {"value": False}

        class FakeConsumer:
            def __init__(self, config):
                self.config = config
                self.queue = list(messages)

            def subscribe(self, topics):
                self.topics = topics

            def poll(self, timeout):
                if self.queue:
                    return self.queue.pop(0)
                stop.set()
                return None

            def commit(self, message=None, asynchronous=False):
                committed.append((message.partition(), message.offset()))

            def seek(self, partition):
                seeks.append((int(partition.partition), int(partition.offset)))

            def close(self):
                closed["value"] = True

        with (
            patch.object(self.person_consumer, "Consumer", FakeConsumer),
            patch.object(self.person_consumer, "RETRY_DELAY_SECONDS", 0.01),
        ):
            self.person_consumer.run_person_consumer(stop_event=stop)
        return committed, seeks, closed["value"]

    def test_gap_beyond_limit_is_fixed_and_next_message_processed(self):
        from app.settings import settings

        original_attempts = settings.person_consumer_max_attempts
        settings.person_consumer_max_attempts = 2
        gap_person_id = int(uuid4().int % 900000000) + 1
        good_person_id = int(uuid4().int % 900000000) + 1
        self.created_person_ids.extend([gap_person_id, good_person_id])
        gap_event = self.envelope(gap_person_id, 2, {"profile_status": "active", "display_name": "Gap"})
        good_event = self.envelope(
            good_person_id,
            1,
            {
                "profile_status": "active",
                "display_name": "Good Person",
                "engagement_type": "self_employed",
                "engagement_type_validation_status": "verified",
                "funnel_stage": "PERFORMER_READY_FOOD",
                "medical_book_status": "food",
            },
        )
        self.failed_event_ids.append(gap_event["event_id"])
        try:
            committed, seeks, closed = self.run_with_messages([
                FakeMessage(json.dumps(gap_event).encode(), offset=10),
                FakeMessage(json.dumps(good_event).encode(), offset=11),
            ])
        finally:
            settings.person_consumer_max_attempts = original_attempts
        self.assertTrue(closed)
        self.assertEqual(seeks, [])
        self.assertEqual(committed, [(0, 10), (0, 11)])
        with self.storage.connection() as connection:
            failed = connection.execute(
                "SELECT * FROM person_event_failed WHERE event_id = %s::uuid", (gap_event["event_id"],)
            ).fetchone()
        self.assertEqual(failed["error_code"], "person_event_version_gap")
        self.assertEqual(failed["attempts"], 2)
        performer = self.storage.get_performer_by_person_id(good_person_id)
        self.assertIsNotNone(performer)
        self.assertEqual(performer["display_name"], "Good Person")

    def test_invalid_json_is_fixed_as_failed_and_offset_advances(self):
        committed, seeks, closed = self.run_with_messages([FakeMessage(b"{broken json", offset=7)])
        self.assertTrue(closed)
        self.assertEqual(seeks, [])
        self.assertEqual(committed, [(0, 7)])
        with self.storage.connection() as connection:
            failed = connection.execute(
                """
                SELECT * FROM person_event_failed
                WHERE topic = 'people.performer.v1' AND "offset" = 7 AND error_code = 'invalid_json'
                """,
            ).fetchone()
        self.assertIsNotNone(failed)
        self.failed_event_ids.append(str(failed["event_id"]))

    def test_db_error_is_retried_and_then_committed(self):
        person_id = int(uuid4().int % 900000000) + 1
        self.created_person_ids.append(person_id)
        event = self.envelope(
            person_id,
            1,
            {
                "profile_status": "active",
                "display_name": "Retry Person",
                "engagement_type": "self_employed",
                "engagement_type_validation_status": "verified",
                "funnel_stage": "PERFORMER_READY_FOOD",
                "medical_book_status": "food",
            },
        )
        original_apply = self.storage.apply_person_event
        calls = {"count": 0}

        def flaky_apply(payload):
            calls["count"] += 1
            if calls["count"] == 1:
                raise RuntimeError("simulated database outage")
            return original_apply(payload)

        with patch.object(self.storage, "apply_person_event", side_effect=flaky_apply):
            committed, seeks, closed = self.run_with_messages([
                FakeMessage(json.dumps(event).encode(), offset=3),
            ])
        self.assertTrue(closed)
        self.assertEqual(seeks, [])
        self.assertEqual(committed, [(0, 3)])
        self.assertEqual(calls["count"], 2)
        performer = self.storage.get_performer_by_person_id(person_id)
        self.assertIsNotNone(performer)
        self.assertEqual(performer["display_name"], "Retry Person")

    def test_invalid_json_storage_failure_seeks_without_committing(self):
        with patch.object(
            self.storage,
            "record_person_event_failed",
            side_effect=RuntimeError("simulated database outage"),
        ):
            committed, seeks, closed = self.run_with_messages([FakeMessage(b"{broken json 2", offset=9)])
        self.assertTrue(closed)
        self.assertEqual(committed, [])
        self.assertEqual(seeks, [(0, 9)])

    def test_unsupported_event_type_is_fixed_as_failed(self):
        person_id = int(uuid4().int % 900000000) + 1
        self.created_person_ids.append(person_id)
        event = self.envelope(
            person_id,
            1,
            {"display_name": "Should Not Apply", "profile_status": "active"},
            event_type="people.performer.deleted.v1",
        )
        self.failed_event_ids.append(event["event_id"])
        committed, seeks, closed = self.run_with_messages([
            FakeMessage(json.dumps(event).encode(), offset=4),
        ])
        self.assertTrue(closed)
        self.assertEqual(seeks, [])
        self.assertEqual(committed, [(0, 4)])
        with self.storage.connection() as connection:
            failed = connection.execute(
                "SELECT error_code FROM person_event_failed WHERE event_id = %s::uuid",
                (event["event_id"],),
            ).fetchone()
        self.assertEqual(failed["error_code"], "unsupported_event_type")
        self.assertIsNone(self.storage.get_performer_by_person_id(person_id))

    def test_resolved_failed_event_is_no_longer_active(self):
        event_id = str(uuid4())
        self.failed_event_ids.append(event_id)
        inserted = self.storage.record_person_event_failed(
            event_id=event_id,
            topic="people.performer.v1",
            partition=0,
            offset=100,
            payload={"event_id": event_id},
            error_code="person_event_invalid",
        )
        self.assertTrue(inserted)
        self.assertTrue(self.storage.is_person_event_failed(event_id))
        with self.storage.connection() as connection:
            connection.execute(
                "UPDATE person_event_failed SET resolved_at = now() WHERE event_id = %s::uuid",
                (event_id,),
            )
        self.assertFalse(self.storage.is_person_event_failed(event_id))

    def test_stop_event_closes_consumer_without_new_work(self):
        stop = Event()
        stop.set()
        committed, seeks, closed = self.run_with_messages([], stop_event=stop)
        self.assertEqual(committed, [])
        self.assertEqual(seeks, [])
        self.assertTrue(closed)

    def test_performer_projection_rating_blocked_documents_and_merge(self):
        from app.eligibility import evaluate_performer_eligibility

        person_id = int(uuid4().int % 900000000) + 1
        duplicate_id = int(uuid4().int % 900000000) + 1
        canonical_id = int(uuid4().int % 900000000) + 1
        self.created_person_ids.extend([person_id, duplicate_id, canonical_id])
        events = [
            self.envelope(person_id, 1, {
                "profile_status": "active",
                "display_name": "Rating Person",
                "engagement_type": "self_employed",
                "engagement_type_validation_status": "verified",
                "funnel_stage": "PERFORMER_READY_FOOD",
                "medical_book_status": "food",
                "rating": 3.80,
                "booking_blocked": True,
                "block_reason": "rating_zero",
                "documents_status": "verified",
            }),
            self.envelope(person_id, 2, {"profile_status": "active", "display_name": "Rating Person"}),
        ]
        self.assertEqual(self.storage.apply_person_event(events[0]), "applied")
        performer = self.storage.get_performer_by_person_id(person_id)
        self.assertEqual(str(performer["rating"]), "3.80")
        self.assertTrue(performer["booking_blocked"])
        self.assertEqual(performer["block_reason"], "rating_zero")
        self.assertEqual(performer["documents_status"], "verified")
        eligibility = evaluate_performer_eligibility(
            performer,
            {"required_engagement_type": None, "required_medical_book_status": None},
            datetime.now(timezone.utc),
        )
        self.assertFalse(eligibility["can_book"])
        self.assertIn("rating_blocked", eligibility["reasons"])

        self.assertEqual(self.storage.apply_person_event(events[1]), "applied")
        performer = self.storage.get_performer_by_person_id(person_id)
        self.assertEqual(str(performer["rating"]), "3.80")
        self.assertTrue(performer["booking_blocked"])
        self.assertEqual(performer["block_reason"], "rating_zero")
        self.assertEqual(performer["documents_status"], "verified")

        self.storage.apply_person_event(self.envelope(duplicate_id, 1, {
            "profile_status": "active", "display_name": "Duplicate",
            "rating": 2.0, "booking_blocked": True, "block_reason": "rating_zero",
        }))
        self.storage.apply_person_event(self.envelope(canonical_id, 1, {
            "profile_status": "active", "display_name": "Canonical",
            "rating": 4.50, "booking_blocked": False, "block_reason": None,
            "documents_status": "verified",
        }))
        merge = self.envelope(
            duplicate_id, 2,
            {
                "duplicate_person_id": str(duplicate_id),
                "canonical_person_id": str(canonical_id),
                "merged_at": datetime.now(timezone.utc).isoformat(),
                "reason_code": "verified_identifier_match",
            },
            event_type="people.merged",
        )
        self.assertEqual(self.storage.apply_person_event(merge), "applied")
        canonical = self.storage.get_performer_by_person_id(canonical_id)
        self.assertEqual(str(canonical["rating"]), "4.50")
        self.assertFalse(canonical["booking_blocked"])
        self.assertEqual(canonical["documents_status"], "verified")

        self.assertEqual(
            self.storage.apply_person_event(self.envelope(duplicate_id, 3, {
                "profile_status": "active", "display_name": "Duplicate After Merge",
                "rating": 1.00, "booking_blocked": True, "block_reason": "rating_zero",
            })),
            "applied",
        )
        canonical_after = self.storage.get_performer_by_person_id(canonical_id)
        self.assertEqual(str(canonical_after["rating"]), "4.50")
        self.assertFalse(canonical_after["booking_blocked"])
        with self.storage.connection() as connection:
            duplicate_rows = connection.execute(
                "SELECT count(*) AS count FROM performers WHERE person_id = %s", (duplicate_id,)
            ).fetchone()["count"]
        self.assertEqual(duplicate_rows, 1)


if __name__ == "__main__":
    unittest.main()
