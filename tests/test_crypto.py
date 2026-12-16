import base64
import unittest
from unittest.mock import patch

from app import crypto
from app.settings import settings


def _key(seed: bytes) -> str:
    return base64.urlsafe_b64encode(seed).decode("ascii")


class OfferUrlCryptoTest(unittest.TestCase):
    def setUp(self):
        self.original = {
            "app_env": settings.app_env,
            "offer_url_encryption_key": settings.offer_url_encryption_key,
            "offer_url_encryption_key_previous": settings.offer_url_encryption_key_previous,
        }

    def tearDown(self):
        for name, value in self.original.items():
            setattr(settings, name, value)

    def test_missing_key_is_rejected_in_production_and_invalid_key_always_rejected(self):
        with patch.object(settings, "app_env", "production"), patch.object(settings, "offer_url_encryption_key", ""):
            with self.assertRaises(RuntimeError):
                crypto.encryption_key()
        with patch.object(settings, "app_env", "dev"), patch.object(settings, "offer_url_encryption_key", "not-a-key"):
            with self.assertRaises(RuntimeError):
                crypto.encryption_key()

    def test_key_rotation_decrypts_with_previous_key(self):
        old_key = _key(b"a" * 32)
        new_key = _key(b"b" * 32)
        settings.app_env = "dev"
        settings.offer_url_encryption_key = old_key
        settings.offer_url_encryption_key_previous = ""
        encrypted = crypto.encrypt_value("https://api.oms.test/v1/shift-offers/token")
        settings.offer_url_encryption_key = new_key
        settings.offer_url_encryption_key_previous = old_key
        self.assertEqual(crypto.decrypt_value(encrypted), "https://api.oms.test/v1/shift-offers/token")


if __name__ == "__main__":
    unittest.main()
