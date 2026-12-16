import json
import os
import time
import unittest
from datetime import datetime, timezone
from threading import Event, Thread
from unittest.mock import patch
from uuid import uuid4

from app import outbox
from app.settings import settings


DATABASE_URL = os.getenv("OMS5_TEST_DATABASE_URL")


@unittest.skipUnless(DATABASE_URL, "OMS5_TEST_DATABASE_URL is required")
class OutboxPublisherTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from app import funnel_outbox
        from app.storage import storage

        settings.database_url = DATABASE_URL
        storage.migrate()
        cls.storage = storage
        cls.publisher = funnel_outbox

    def setUp(self):
        self.aggregate_ids: list[str] = []

    def tearDown(self):
        if self.aggregate_ids:
            with self.storage.connection() as connection:
                connection.execute("DELETE FROM operations_outbox WHERE aggregate_id = ANY(%s)", (self.aggregate_ids,))
                connection.execute("DELETE FROM operations_aggregate_versions WHERE aggregate_id = ANY(%s)", (self.aggregate_ids,))

    def insert_outbox(self, aggregate_id: str, version: int, *, event_type="operations.shift.test", topic="operations.shift.v1", occurred_at=None) -> None:
        self.aggregate_ids.append(aggregate_id)
        with self.storage.connection() as connection:
            outbox.insert_event(
                connection,
                event_type=event_type,
                topic=topic,
                aggregate_type="shift",
                aggregate_id=aggregate_id,
                aggregate_version=version,
                payload={"shift_id": aggregate_id, "version": version},
                occurred_at=occurred_at or datetime.now(timezone.utc),
            )

    @staticmethod
    def recording_producer(messages: list, fail: Exception | None = None):
        class Producer:
            def produce(self, topic, key=None, value=None, on_delivery=None):
                if fail is not None:
                    raise fail
                messages.append((topic, key, json.loads(value)))
                if on_delivery is not None:
                    on_delivery(None, None)

            def flush(self, timeout=None):
                return 0

        return Producer

    def test_publishes_in_aggregate_version_order(self):
        aggregate_id = str(uuid4())
        self.insert_outbox(aggregate_id, 2, occurred_at=datetime.now(timezone.utc))
        self.insert_outbox(aggregate_id, 1, occurred_at=datetime.now(timezone.utc))
        messages: list = []
        self.publisher.dispatch_outbox_once(batch_size=100, producer_factory=self.recording_producer(messages))
        first_versions = [value["aggregate_version"] for _topic, _key, value in messages if value.get("aggregate_id") == aggregate_id]
        self.assertEqual(first_versions, [1])
        self.publisher.dispatch_outbox_once(batch_size=100, producer_factory=self.recording_producer(messages))
        all_versions = [value["aggregate_version"] for _topic, _key, value in messages if value.get("aggregate_id") == aggregate_id]
        self.assertEqual(all_versions, [1, 2])
        for topic, key, value in messages:
            if value.get("aggregate_id") == aggregate_id:
                self.assertEqual(topic, "operations.shift.v1")
                self.assertEqual(key, aggregate_id.encode("utf-8"))
                self.assertEqual(value["payload"]["version"], value["aggregate_version"])

    def test_failed_rows_become_dead_after_max_attempts_and_unblock_next_version(self):
        original_max = settings.outbox_max_attempts
        settings.outbox_max_attempts = 2
        try:
            aggregate_id = str(uuid4())
            self.insert_outbox(aggregate_id, 1)
            self.insert_outbox(aggregate_id, 2)
            messages: list = []
            failing = lambda: self.recording_producer(messages, fail=RuntimeError("kafka down"))
            self.publisher.dispatch_outbox_once(batch_size=100, producer_factory=failing)
            with self.storage.connection() as connection:
                row = connection.execute("SELECT attempts, dead FROM operations_outbox WHERE aggregate_id = %s AND aggregate_version = 1", (aggregate_id,)).fetchone()
            self.assertEqual(row["attempts"], 1)
            self.assertFalse(row["dead"])
            self.publisher.dispatch_outbox_once(batch_size=100, producer_factory=failing)
            with self.storage.connection() as connection:
                row = connection.execute("SELECT attempts, dead, published_at FROM operations_outbox WHERE aggregate_id = %s AND aggregate_version = 1", (aggregate_id,)).fetchone()
            self.assertEqual(row["attempts"], 2)
            self.assertTrue(row["dead"])
            self.assertIsNone(row["published_at"])
            self.publisher.dispatch_outbox_once(batch_size=100, producer_factory=self.recording_producer(messages))
            versions = [value["aggregate_version"] for _topic, _key, value in messages if value.get("aggregate_id") == aggregate_id]
            self.assertEqual(versions, [2])
        finally:
            settings.outbox_max_attempts = original_max

    def test_publisher_stops_gracefully_on_stop_event(self):
        stop = Event()
        stop.set()
        started = time.monotonic()
        self.publisher.run_funnel_outbox(poll_interval=0.1, stop_event=stop)
        self.assertLess(time.monotonic() - started, 3.0)

        stop2 = Event()
        from threading import Thread

        thread = Thread(target=self.publisher.run_funnel_outbox, kwargs={"poll_interval": 0.05, "stop_event": stop2})
        thread.start()
        time.sleep(0.2)
        stop2.set()
        thread.join(timeout=5.0)
        self.assertFalse(thread.is_alive())


class OutboxLeaderReconnectTest(unittest.TestCase):
    def test_leader_reacquires_advisory_lock_after_connection_drop(self):
        from app import funnel_outbox

        connections = []
        lock_attempts = []
        dispatch_calls = []
        stop = Event()

        class Cursor:
            def __init__(self, row):
                self._row = row

            def fetchone(self):
                return self._row

        class FakeConnection:
            def __init__(self, index):
                self.index = index
                self.closed = False

            def execute(self, query, params=None):
                if "pg_try_advisory_lock" in query:
                    lock_attempts.append(self.index)
                    return Cursor((True,))
                return Cursor(None)

            def close(self):
                self.closed = True

        def fake_connect(*args, **kwargs):
            connection = FakeConnection(len(connections) + 1)
            connections.append(connection)
            return connection

        def fake_dispatch(*args, **kwargs):
            dispatch_calls.append(len(connections))
            if len(dispatch_calls) == 1:
                connections[0].closed = True
            else:
                stop.set()
            return 1

        with (
            patch.object(funnel_outbox.psycopg, "connect", side_effect=fake_connect),
            patch.object(funnel_outbox, "dispatch_outbox_once", side_effect=fake_dispatch),
        ):
            thread = Thread(
                target=funnel_outbox.run_funnel_outbox,
                kwargs={"poll_interval": 0.01, "stop_event": stop},
            )
            thread.start()
            thread.join(timeout=5.0)
        self.assertFalse(thread.is_alive())
        self.assertEqual(len(connections), 2)
        self.assertEqual(lock_attempts, [1, 2])
        self.assertEqual(dispatch_calls, [1, 2])


if __name__ == "__main__":
    unittest.main()
