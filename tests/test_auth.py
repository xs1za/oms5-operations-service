import unittest

from fastapi import HTTPException

from app import auth
from app.settings import settings


class AuthTest(unittest.TestCase):
    def test_internal_token_is_required(self):
        original = settings.oms5_internal_service_secret
        settings.oms5_internal_service_secret = "internal-secret"
        try:
            self.assertIsNone(auth.require_internal_token("internal-secret"))
            with self.assertRaises(HTTPException) as context:
                auth.require_internal_token("wrong")
        finally:
            settings.oms5_internal_service_secret = original
        self.assertEqual(context.exception.status_code, 401)
        self.assertEqual(context.exception.detail["code"], "internal_service_token_required")

    def test_operator_role_is_required(self):
        principal = {"type": "user", "roles": ["manager"]}
        self.assertEqual(auth.require_operator(principal), principal)
        with self.assertRaises(HTTPException) as context:
            auth.require_operator({"type": "user", "roles": ["external_user"]})
        self.assertEqual(context.exception.status_code, 403)
        self.assertEqual(context.exception.detail["code"], "operator_role_required")


if __name__ == "__main__":
    unittest.main()
