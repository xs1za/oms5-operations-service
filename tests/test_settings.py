import os
import unittest
from unittest.mock import patch

from app.settings import Settings
from pydantic import ValidationError


class SettingsValidationTest(unittest.TestCase):
    def test_valid_settings_accept_documented_defaults(self):
        value = Settings(
            _env_file=None,
            rating_projection_group_id="oms5.rating-projection",
            person_consumer_max_attempts=5,
            offer_sweep_interval_seconds=60,
            offer_sweep_batch_size=100,
            booking_history_max_range_days=366,
        )
        self.assertEqual(value.rating_projection_group_id, "oms5.rating-projection")
        self.assertEqual(value.person_consumer_max_attempts, 5)
        self.assertEqual(value.offer_sweep_interval_seconds, 60.0)
        self.assertEqual(value.offer_sweep_batch_size, 100)
        self.assertEqual(value.booking_history_max_range_days, 366)

    def test_invalid_settings_values_are_rejected(self):
        invalid_values = (
            {"rating_projection_group_id": ""},
            {"rating_projection_group_id": "   "},
            {"person_consumer_max_attempts": 0},
            {"person_consumer_max_attempts": -1},
            {"offer_sweep_interval_seconds": 0},
            {"offer_sweep_interval_seconds": -5},
            {"offer_sweep_interval_seconds": "not-a-number"},
            {"offer_sweep_batch_size": 0},
            {"booking_history_max_range_days": 0},
        )
        for overrides in invalid_values:
            with self.subTest(overrides=overrides), self.assertRaises(ValidationError):
                Settings(_env_file=None, **overrides)

    def test_invalid_environment_values_prevent_startup(self):
        for environment in (
            {"PERSON_CONSUMER_MAX_ATTEMPTS": "0"},
            {"BOOKING_HISTORY_MAX_RANGE_DAYS": "0"},
            {"OFFER_SWEEP_INTERVAL_SECONDS": "0"},
            {"OFFER_SWEEP_BATCH_SIZE": "0"},
            {"RATING_PROJECTION_GROUP_ID": "   "},
        ):
            with self.subTest(environment=environment):
                with patch.dict(os.environ, environment), self.assertRaises(ValidationError):
                    Settings(_env_file=None)


if __name__ == "__main__":
    unittest.main()
