import os
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb


DATABASE_URL = os.getenv("OMS5_TEST_DATABASE_URL")
MIGRATIONS = Path(__file__).resolve().parents[1] / "app" / "migrations"


@unittest.skipUnless(DATABASE_URL, "OMS5_TEST_DATABASE_URL is required")
class MigrationBackfillTest(unittest.TestCase):
    def test_migration_004_backfills_assignments_and_outbox_versions(self):
        schema = "migration_backfill_test"
        now = datetime.now(timezone.utc)
        try:
            with psycopg.connect(DATABASE_URL, row_factory=dict_row) as connection:
                connection.execute("CREATE EXTENSION IF NOT EXISTS btree_gist")
                connection.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
                connection.execute(f"CREATE SCHEMA {schema}")
                connection.execute(f"SET search_path TO {schema}, public")
                for name in (
                    "001_create_operational_state.sql",
                    "002_performer_funnel_and_outbox.sql",
                    "003_pay_rate_cards_and_catalog.sql",
                ):
                    connection.execute((MIGRATIONS / name).read_text(encoding="utf-8"))

                client_id = str(uuid4())
                performer_id = str(uuid4())
                shift_id = str(uuid4())
                campaign_id = str(uuid4())
                offer_id = str(uuid4())
                assignment_id = str(uuid4())
                starts_at = now + timedelta(days=2)
                ends_at = starts_at + timedelta(hours=8)
                connection.execute(
                    "INSERT INTO clients (id, name, client_type_code, created_at) VALUES (%s, 'c', 'object', %s)",
                    (client_id, now),
                )
                connection.execute(
                    "INSERT INTO performers (id, person_id, display_name, status, source_version, synced_at) VALUES (%s, 12345, 'p', 'active', 1, %s)",
                    (performer_id, now),
                )
                connection.execute(
                    """
                    INSERT INTO shifts
                        (id, client_id, starts_at, ends_at, status, created_at, updated_at,
                         pay_rate, pay_currency, pay_unit, version)
                    VALUES (%s, %s, %s, %s, 'A30_CHOICE', %s, %s, 400.00, 'RUB', 'hour', 0)
                    """,
                    (shift_id, client_id, starts_at, ends_at, now, now),
                )
                connection.execute(
                    "INSERT INTO offer_campaigns (id, shift_id, status, created_at) VALUES (%s, %s, 'closed', %s)",
                    (campaign_id, shift_id, now),
                )
                connection.execute(
                    """
                    INSERT INTO shift_offers
                        (id, campaign_id, shift_id, performer_id, status, token_hash, expires_at, sent_at)
                    VALUES (%s, %s, %s, %s, 'won', %s, %s, %s)
                    """,
                    (offer_id, campaign_id, shift_id, performer_id, uuid4().hex.ljust(64, "0"), ends_at, now),
                )
                connection.execute(
                    """
                    INSERT INTO shift_assignments
                        (id, shift_id, performer_id, offer_id, status, assigned_at, engagement_type)
                    VALUES (%s, %s, %s, %s, 'assigned', %s, 'self_employed')
                    """,
                    (assignment_id, shift_id, performer_id, offer_id, now),
                )
                for index in range(2):
                    connection.execute(
                        """
                        INSERT INTO operations_outbox
                            (id, event_id, event_type, aggregate_type, aggregate_id, person_id, payload, created_at)
                        VALUES (%s, %s, 'operations.shift.assigned', 'performer', '12345', 12345, %s, %s)
                        """,
                        (
                            str(uuid4()),
                            str(uuid4()),
                            Jsonb({"event_type": "operations.shift.assigned", "payload": {}}),
                            now + timedelta(seconds=index),
                        ),
                    )

                connection.execute((MIGRATIONS / "004_booking_offers_and_outbox.sql").read_text(encoding="utf-8"))
                assignment = connection.execute(
                    """
                    SELECT source, status, starts_at, ends_at, pay_rate, pay_currency, pay_unit, pay_total
                    FROM shift_assignments WHERE id = %s
                    """,
                    (assignment_id,),
                ).fetchone()
                outbox = connection.execute(
                    """
                    SELECT aggregate_version, payload->>'topic' AS topic, payload->>'aggregate_version' AS envelope_version
                    FROM operations_outbox
                    ORDER BY aggregate_version
                    """
                ).fetchall()
                aggregate_version = connection.execute(
                    "SELECT version FROM operations_aggregate_versions WHERE topic = 'operations.performer.v1' AND aggregate_id = '12345'"
                ).fetchone()
                connection.commit()

            self.assertEqual(assignment["source"], "offer")
            self.assertEqual(assignment["starts_at"], starts_at)
            self.assertEqual(assignment["ends_at"], ends_at)
            self.assertEqual(assignment["pay_rate"], Decimal("400.00"))
            self.assertEqual(assignment["pay_currency"].strip(), "RUB")
            self.assertEqual(assignment["pay_unit"], "hour")
            self.assertEqual(assignment["pay_total"], Decimal("3200.00"))
            self.assertEqual([row["aggregate_version"] for row in outbox], [1, 2])
            self.assertTrue(all(row["topic"] == "operations.performer.v1" for row in outbox))
            self.assertEqual([int(row["envelope_version"]) for row in outbox], [1, 2])
            self.assertEqual(aggregate_version["version"], 2)
        finally:
            with psycopg.connect(DATABASE_URL, row_factory=dict_row) as connection:
                connection.execute("SET search_path TO public")
                connection.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
                connection.commit()


if __name__ == "__main__":
    unittest.main()
