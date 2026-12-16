import os
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from uuid import uuid4

from app.storage import BookingError


DATABASE_URL = os.getenv("OMS5_TEST_DATABASE_URL")


@unittest.skipUnless(DATABASE_URL, "OMS5_TEST_DATABASE_URL is required")
class IdempotencyStorageTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from app.settings import settings
        from app.storage import storage

        settings.database_url = DATABASE_URL
        storage.migrate()
        cls.storage = storage

    def setUp(self):
        self.keys: list[str] = []

    def tearDown(self):
        if self.keys:
            with self.storage.connection() as connection:
                connection.execute("DELETE FROM api_idempotency_records WHERE key = ANY(%s)", (self.keys,))

    def key(self) -> str:
        value = str(uuid4())
        self.keys.append(value)
        return value

    def test_parallel_same_key_with_different_body_returns_reuse(self):
        key = self.key()
        started = Event()

        def first():
            def operation(connection):
                started.set()
                time.sleep(0.6)
                return 201, {"booking_id": "first"}

            return self.storage.run_idempotent_tx("scope", key, "hash-1", operation)

        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(first)
            self.assertTrue(started.wait(timeout=5))
            with self.assertRaises(BookingError) as reuse:
                self.storage.run_idempotent_tx("scope", key, "hash-2", lambda connection: (201, {"booking_id": "second"}))
            self.assertEqual(reuse.exception.code, "idempotency_key_reuse")
            result = future.result(timeout=5)
        self.assertEqual(result["body"], {"booking_id": "first"})

    def test_parallel_same_key_with_same_body_waits_for_saved_response(self):
        key = self.key()
        started = Event()

        def first():
            def operation(connection):
                started.set()
                time.sleep(0.5)
                return 201, {"booking_id": "first"}

            return self.storage.run_idempotent_tx("scope", key, "hash-1", operation)

        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(first)
            self.assertTrue(started.wait(timeout=5))
            replay = self.storage.run_idempotent_tx("scope", key, "hash-1", lambda connection: (201, {"booking_id": "duplicate"}))
            result = future.result(timeout=5)
        self.assertTrue(replay["replay"])
        self.assertEqual(replay["body"], {"booking_id": "first"})
        self.assertFalse(result["replay"])

    def test_failed_operation_releases_reservation(self):
        key = self.key()

        def broken(connection):
            raise RuntimeError("business failure")

        with self.assertRaises(RuntimeError):
            self.storage.run_idempotent_tx("scope", key, "hash-1", broken)
        with self.storage.connection() as connection:
            count = connection.execute(
                "SELECT count(*) AS count FROM api_idempotency_records WHERE scope = 'scope' AND key = %s",
                (key,),
            ).fetchone()["count"]
        self.assertEqual(count, 0)
        result = self.storage.run_idempotent_tx("scope", key, "hash-2", lambda connection: (200, {"ok": True}))
        self.assertFalse(result["replay"])
        self.assertEqual(result["body"], {"ok": True})

    def test_committed_in_progress_row_blocks_and_rejects_other_body(self):
        key = self.key()
        with self.storage.connection() as connection:
            connection.execute(
                """
                INSERT INTO api_idempotency_records
                    (id, scope, key, request_hash, status, created_at, expires_at)
                VALUES (%s, 'scope', %s, 'hash-1', 'in_progress', now(), now() + interval '1 hour')
                """,
                (str(uuid4()), key),
            )
        with self.assertRaises(BookingError) as reuse:
            self.storage.run_idempotent_tx("scope", key, "hash-2", lambda connection: (200, {}))
        self.assertEqual(reuse.exception.code, "idempotency_key_reuse")
        with self.assertRaises(BookingError) as in_progress:
            self.storage.check_idempotency_existing("scope", key, "hash-1", wait_seconds=0.0)
        self.assertEqual(in_progress.exception.code, "idempotency_in_progress")


if __name__ == "__main__":
    unittest.main()
