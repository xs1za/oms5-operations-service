import json
import unittest
from datetime import UTC, datetime, timedelta
from unittest.mock import patch
from urllib.error import URLError
from uuid import uuid4

import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import HTTPException
from jwt.algorithms import RSAAlgorithm

from app import auth
from app.settings import settings


def _response(payload: dict):
    class _FakeResponse:
        def read(self) -> bytes:
            return json.dumps(payload).encode("utf-8")

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

    return _FakeResponse()


def _jwks(private_key: rsa.RSAPrivateKey, kid: str) -> dict:
    public_jwk = json.loads(RSAAlgorithm.to_jwk(private_key.public_key()))
    public_jwk.update({"kid": kid, "use": "sig", "alg": "RS256"})
    return {"keys": [public_jwk]}


class LocalJwtValidationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        cls.other_private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        cls.kid = "oms1-test-key-1"
        cls.jwks = _jwks(cls.private_key, cls.kid)

    def setUp(self):
        self.original_settings = {
            "oms1_auth_base_url": settings.oms1_auth_base_url,
            "oms1_jwks_url": settings.oms1_jwks_url,
            "jwt_issuer": settings.jwt_issuer,
            "jwt_audience": settings.jwt_audience,
            "jwt_leeway_seconds": settings.jwt_leeway_seconds,
            "jwks_cache_ttl_seconds": settings.jwks_cache_ttl_seconds,
        }
        settings.oms1_auth_base_url = "http://oms1.test"
        settings.oms1_jwks_url = ""
        settings.jwt_issuer = "urn:it-spectr:oms1"
        settings.jwt_audience = "oms-api"
        settings.jwt_leeway_seconds = 30
        settings.jwks_cache_ttl_seconds = 300
        auth.reset_jwks_cache()

    def tearDown(self):
        for name, value in self.original_settings.items():
            setattr(settings, name, value)
        auth.reset_jwks_cache()

    def make_token(self, private_key=None, kid=None, **overrides) -> str:
        now = datetime.now(UTC)
        claims = {
            "iss": settings.jwt_issuer,
            "aud": settings.jwt_audience,
            "typ": "user",
            "sub": "qa.operator",
            "uid": str(uuid4()),
            "roles": ["manager"],
            "scopes": ["operations.read"],
            "iat": now,
            "exp": now + timedelta(minutes=5),
            "jti": uuid4().hex,
        }
        for name in overrides.pop("_drop", []):
            claims.pop(name, None)
        claims.update(overrides)
        return jwt.encode(
            claims,
            private_key or self.private_key,
            algorithm="RS256",
            headers={"kid": kid or self.kid},
        )

    def verify(self, token: str) -> dict:
        with patch.object(auth, "_fetch_jwks", return_value=self.jwks):
            return auth.require_principal(f"Bearer {token}")

    def test_valid_user_token_is_verified_locally(self):
        token = self.make_token(person_id="1042", organization_id=str(uuid4()))
        with patch.object(auth, "_fetch_jwks", return_value=self.jwks) as fetch:
            principal = auth.require_principal(f"Bearer {token}")

        self.assertEqual(fetch.call_count, 1)
        self.assertEqual(principal["type"], "user")
        self.assertEqual(principal["person_id"], "1042")
        self.assertEqual(principal["roles"], ["manager"])
        self.assertEqual(principal["scopes"], ["operations.read"])
        self.assertEqual(principal["subject"], "qa.operator")
        self.assertTrue(principal["user_id"])

    def test_user_request_does_not_call_auth_verify(self):
        token = self.make_token()
        with patch("app.auth.urllib.request.urlopen", return_value=_response(self.jwks)) as urlopen:
            auth.require_principal(f"Bearer {token}")

        urls = [call.args[0].full_url for call in urlopen.call_args_list]
        self.assertEqual(urls, ["http://oms1.test/.well-known/jwks.json"])
        self.assertFalse(any("/auth/verify" in url for url in urls))

    def test_configured_jwks_url_wins(self):
        settings.oms1_jwks_url = "http://keys.test/jwks.json"
        token = self.make_token()
        with patch("app.auth.urllib.request.urlopen", return_value=_response(self.jwks)) as urlopen:
            auth.require_principal(f"Bearer {token}")
        self.assertEqual(urlopen.call_args.args[0].full_url, "http://keys.test/jwks.json")

    def test_missing_or_malformed_header_is_rejected(self):
        for value in (None, "Basic token", "Bearer"):
            with self.subTest(value=value):
                with self.assertRaises(HTTPException) as context:
                    auth.require_principal(value)
                self.assertEqual(context.exception.status_code, 401)
                self.assertEqual(context.exception.detail["code"], "invalid_token")

    def test_expired_token_is_rejected(self):
        token = self.make_token(exp=datetime.now(UTC) - timedelta(minutes=10))
        with self.assertRaises(HTTPException) as context:
            self.verify(token)
        self.assertEqual(context.exception.status_code, 401)
        self.assertEqual(context.exception.detail["code"], "invalid_token")

    def test_wrong_audience_is_rejected(self):
        token = self.make_token(aud="another-service")
        with self.assertRaises(HTTPException) as context:
            self.verify(token)
        self.assertEqual(context.exception.status_code, 401)

    def test_wrong_issuer_is_rejected(self):
        token = self.make_token(iss="urn:it-spectr:oms2")
        with self.assertRaises(HTTPException) as context:
            self.verify(token)
        self.assertEqual(context.exception.status_code, 401)

    def test_service_token_is_not_accepted_as_user_token(self):
        token = self.make_token(typ="service")
        with self.assertRaises(HTTPException) as context:
            self.verify(token)
        self.assertEqual(context.exception.status_code, 401)

    def test_missing_uid_is_rejected(self):
        token = self.make_token(_drop=["uid"])
        with self.assertRaises(HTTPException) as context:
            self.verify(token)
        self.assertEqual(context.exception.status_code, 401)

    def test_invalid_roles_or_scopes_are_rejected(self):
        for overrides in ({"roles": "manager"}, {"scopes": None}):
            with self.subTest(overrides=overrides):
                token = self.make_token(**overrides)
                with self.assertRaises(HTTPException) as context:
                    self.verify(token)
                self.assertEqual(context.exception.status_code, 401)

    def test_hs256_fallback_is_not_accepted(self):
        now = datetime.now(UTC)
        token = jwt.encode(
            {
                "iss": settings.jwt_issuer,
                "aud": settings.jwt_audience,
                "typ": "user",
                "sub": "qa",
                "uid": str(uuid4()),
                "roles": ["manager"],
                "scopes": [],
                "iat": now,
                "exp": now + timedelta(minutes=5),
            },
            "shared-secret",
            algorithm="HS256",
            headers={"kid": self.kid},
        )
        with (
            patch.object(auth, "_fetch_jwks", return_value=self.jwks) as fetch,
            self.assertRaises(HTTPException) as context,
        ):
            auth.require_principal(f"Bearer {token}")
        self.assertEqual(context.exception.status_code, 401)
        self.assertEqual(fetch.call_count, 0)

    def test_invalid_signature_is_rejected(self):
        token = self.make_token(private_key=self.other_private_key)
        with self.assertRaises(HTTPException) as context:
            self.verify(token)
        self.assertEqual(context.exception.status_code, 401)

    def test_unknown_key_after_refresh_is_rejected(self):
        token = self.make_token(kid="unknown-key")
        with (
            patch.object(auth, "_fetch_jwks", return_value=self.jwks) as fetch,
            self.assertRaises(HTTPException) as context,
        ):
            auth.require_principal(f"Bearer {token}")
        self.assertEqual(context.exception.status_code, 401)
        self.assertEqual(fetch.call_count, 1)

    def test_cold_jwks_outage_returns_503(self):
        token = self.make_token()
        with (
            patch.object(auth, "_fetch_jwks", side_effect=URLError("oms1 down")),
            self.assertRaises(HTTPException) as context,
        ):
            auth.require_principal(f"Bearer {token}")
        self.assertEqual(context.exception.status_code, 503)
        self.assertEqual(context.exception.detail["code"], "auth_keys_unavailable")

    def test_warm_cache_survives_issuer_outage(self):
        token = self.make_token()
        with patch.object(auth, "_fetch_jwks", return_value=self.jwks):
            auth.require_principal(f"Bearer {token}")

        settings.jwks_cache_ttl_seconds = 0
        with patch.object(auth, "_fetch_jwks", side_effect=URLError("oms1 down")):
            principal = auth.require_principal(f"Bearer {token}")
        self.assertEqual(principal["type"], "user")

    def test_key_rotation_is_picked_up(self):
        old_token = self.make_token()
        with patch.object(auth, "_fetch_jwks", return_value=self.jwks):
            auth.require_principal(f"Bearer {old_token}")

        new_kid = "oms1-test-key-2"
        new_jwks = _jwks(self.other_private_key, new_kid)
        rotated_token = self.make_token(private_key=self.other_private_key, kid=new_kid)

        settings.jwks_cache_ttl_seconds = 0
        with patch.object(auth, "_fetch_jwks", return_value=new_jwks):
            principal = auth.require_principal(f"Bearer {rotated_token}")
        self.assertEqual(principal["type"], "user")

        with patch.object(auth, "_fetch_jwks", side_effect=URLError("oms1 down")):
            self.assertEqual(auth.require_principal(f"Bearer {rotated_token}")["type"], "user")

    def test_operator_roles_matrix(self):
        for role in ("manager", "supervisor", "administrator"):
            with self.subTest(role=role):
                token = self.make_token(roles=[role])
                with patch.object(auth, "_fetch_jwks", return_value=self.jwks):
                    principal = auth.require_principal(f"Bearer {token}")
                self.assertEqual(auth.require_operator(principal), principal)

        token = self.make_token(roles=["external_user"])
        with patch.object(auth, "_fetch_jwks", return_value=self.jwks):
            principal = auth.require_principal(f"Bearer {token}")
        with self.assertRaises(HTTPException) as context:
            auth.require_operator(principal)
        self.assertEqual(context.exception.status_code, 403)
        self.assertEqual(context.exception.detail["code"], "operator_role_required")

    def test_stale_key_is_dropped_after_successful_refresh(self):
        old_token = self.make_token()
        with patch.object(auth, "_fetch_jwks", return_value=self.jwks):
            auth.require_principal(f"Bearer {old_token}")

        new_kid = "oms1-test-key-2"
        new_jwks = _jwks(self.other_private_key, new_kid)
        settings.jwks_cache_ttl_seconds = 0
        with (
            patch.object(auth, "_fetch_jwks", return_value=new_jwks),
            self.assertRaises(HTTPException) as context,
        ):
            auth.require_principal(f"Bearer {old_token}")
        self.assertEqual(context.exception.status_code, 401)


class ServiceTokenGuardTest(unittest.TestCase):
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

    def test_oms2_service_token_is_unchanged(self):
        original = settings.oms2_service_secret
        settings.oms2_service_secret = "service-secret"
        try:
            self.assertIsNone(auth.require_service_token("service-secret"))
            for token in (None, "wrong"):
                with self.assertRaises(HTTPException) as context:
                    auth.require_service_token(token)
                self.assertEqual(context.exception.status_code, 401)
                self.assertEqual(context.exception.detail["code"], "service_token_required")
        finally:
            settings.oms2_service_secret = original

    def test_user_jwt_is_not_a_service_token(self):
        original = settings.oms2_service_secret
        settings.oms2_service_secret = "service-secret"
        try:
            with self.assertRaises(HTTPException) as context:
                auth.require_service_token("header.payload.signature")
        finally:
            settings.oms2_service_secret = original
        self.assertEqual(context.exception.status_code, 401)
        self.assertEqual(context.exception.detail["code"], "service_token_required")


if __name__ == "__main__":
    unittest.main()
