import json
import unittest
import urllib.error
from unittest.mock import patch

from app import booking_state
from app.settings import settings

_ORIGINAL_GET_BOOKING_STATE = booking_state.get_booking_state


class _Response:
    def __init__(self, payload: dict):
        self._raw = json.dumps(payload).encode("utf-8")

    def read(self) -> bytes:
        return self._raw

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class BookingStateClientTest(unittest.TestCase):
    def setUp(self):
        booking_state.reset_booking_state_cache()
        booking_state.get_booking_state = _ORIGINAL_GET_BOOKING_STATE
        self.original = {
            "oms1_auth_base_url": settings.oms1_auth_base_url,
            "oms2_internal_base_url": settings.oms2_internal_base_url,
            "service_client_id": settings.service_client_id,
            "service_client_secret": settings.service_client_secret,
            "oms2_booking_cache_ttl_seconds": settings.oms2_booking_cache_ttl_seconds,
        }
        settings.oms1_auth_base_url = "http://oms1.test"
        settings.oms2_internal_base_url = "http://oms2.test"
        settings.service_client_id = "OMS5"
        settings.service_client_secret = "secret"
        settings.oms2_booking_cache_ttl_seconds = 5.0

    def tearDown(self):
        for key, value in self.original.items():
            setattr(settings, key, value)
        booking_state.reset_booking_state_cache()

    def test_token_and_state_are_cached(self):
        calls = []

        def fake_urlopen(request, timeout=None):
            calls.append(request.full_url)
            if "/auth/service-token" in request.full_url:
                return _Response({"access_token": "svc-token", "expires_at": "2099-01-01T00:00:00Z"})
            return _Response({"person_id": "42", "booking_blocked": False, "rating": 4.5, "block_reason": None})

        with patch.object(booking_state.urllib.request, "urlopen", side_effect=fake_urlopen):
            first = booking_state.get_booking_state(42)
            second = booking_state.get_booking_state(42)
        self.assertEqual(first["person_id"], "42")
        self.assertEqual(second["rating"], 4.5)
        self.assertEqual(
            calls,
            [
                "http://oms1.test/auth/service-token",
                "http://oms2.test/api/v1/internal/people/42/booking-state",
            ],
        )

    def test_fresh_cache_survives_outage_and_stale_cache_fails_closed(self):
        clock = [100.0]
        failure = urllib.error.URLError("oms2 down")

        def fake_urlopen(request, timeout=None):
            if "/auth/service-token" in request.full_url:
                return _Response({"access_token": "svc-token", "expires_at": "2099-01-01T00:00:00Z"})
            return _Response({"person_id": "7", "booking_blocked": False, "rating": 4.0, "block_reason": None})

        with patch.object(booking_state, "monotonic", side_effect=lambda: clock[0]):
            with patch.object(booking_state.urllib.request, "urlopen", side_effect=fake_urlopen):
                state = booking_state.get_booking_state(7)
            self.assertFalse(state["booking_blocked"])
            clock[0] = 103.0
            with patch.object(booking_state.urllib.request, "urlopen", side_effect=failure):
                cached = booking_state.get_booking_state(7)
            self.assertEqual(cached["person_id"], "7")
            clock[0] = 106.0
            with patch.object(booking_state.urllib.request, "urlopen", side_effect=failure):
                with self.assertRaises(booking_state.PerformerBookingServiceUnavailable):
                    booking_state.get_booking_state(7)

    def test_404_means_profile_is_not_ready(self):
        def fake_urlopen(request, timeout=None):
            if "/auth/service-token" in request.full_url:
                return _Response({"access_token": "svc-token", "expires_at": "2099-01-01T00:00:00Z"})
            raise urllib.error.HTTPError(request.full_url, 404, "Not Found", {}, None)

        with patch.object(booking_state.urllib.request, "urlopen", side_effect=fake_urlopen):
            with self.assertRaises(booking_state.PerformerBookingProfileNotFound):
                booking_state.get_booking_state(404)

    def test_service_token_failure_is_unavailable(self):
        with patch.object(booking_state.urllib.request, "urlopen", side_effect=urllib.error.URLError("oms1 down")):
            with self.assertRaises(booking_state.PerformerBookingServiceUnavailable):
                booking_state.get_booking_state(1)


if __name__ == "__main__":
    unittest.main()
