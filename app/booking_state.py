from __future__ import annotations

import json
import logging
import urllib.error
import urllib.request
from datetime import datetime, timezone
from threading import Lock
from time import monotonic
from typing import Any

from app.settings import settings

logger = logging.getLogger(settings.service_name)

_state_cache: dict[int, tuple[float, dict[str, Any]]] = {}
_state_lock = Lock()
_service_token_cache: dict[tuple[str, str, str], tuple[str, float]] = {}


class PerformerBookingServiceUnavailable(Exception):
    pass


class PerformerBookingProfileNotFound(Exception):
    pass


def reset_booking_state_cache() -> None:
    with _state_lock:
        _state_cache.clear()
        _service_token_cache.clear()


def _parse_iso(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _service_token() -> str:
    base_url = settings.oms1_auth_base_url.rstrip("/")
    client_id = settings.service_client_id or "OMS5"
    secret = settings.service_client_secret or settings.oms5_internal_service_secret
    cache_key = (base_url, client_id, secret)
    now = monotonic()
    cached = _service_token_cache.get(cache_key)
    if cached is not None and cached[1] > now:
        return cached[0]

    request = urllib.request.Request(
        f"{base_url}/auth/service-token",
        data=json.dumps({"client_id": client_id, "client_secret": secret}).encode("utf-8"),
        headers={"Content-Type": "application/json", "Accept": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=settings.oms2_request_timeout_seconds) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except Exception as exc:  # noqa: BLE001 - surfaced as fail-closed 503
        raise PerformerBookingServiceUnavailable("OMS1 service token is unavailable") from exc

    token = payload.get("access_token") if isinstance(payload, dict) else None
    if not isinstance(token, str) or not token:
        raise PerformerBookingServiceUnavailable("OMS1 service token response is invalid")
    expires_at = _parse_iso(payload.get("expires_at"))
    if expires_at is None:
        ttl = 60.0
    else:
        ttl = max(0.0, (expires_at - datetime.now(timezone.utc)).total_seconds() - 15.0)
    if ttl > 0:
        _service_token_cache[cache_key] = (token, now + ttl)
    return token


def _fetch_booking_state(person_id: int) -> dict[str, Any]:
    token = _service_token()
    base_url = settings.oms2_internal_base_url.rstrip("/")
    request = urllib.request.Request(
        f"{base_url}/api/v1/internal/people/{person_id}/booking-state",
        headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
        method="GET",
    )
    try:
        with urllib.request.urlopen(request, timeout=settings.oms2_request_timeout_seconds) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            raise PerformerBookingProfileNotFound(
                "OMS2 performer profile is not available for booking-state"
            ) from exc
        raise PerformerBookingServiceUnavailable(f"OMS2 booking-state failed with HTTP {exc.code}") from exc
    except Exception as exc:  # noqa: BLE001 - surfaced as fail-closed 503
        raise PerformerBookingServiceUnavailable("OMS2 booking-state is unavailable") from exc
    if not isinstance(payload, dict):
        raise PerformerBookingServiceUnavailable("OMS2 booking-state response is invalid")
    return payload


def get_booking_state(person_id: int) -> dict[str, Any]:
    """Return cached OMS2 booking-state (TTL 5s); fail closed on stale outage."""
    now = monotonic()
    with _state_lock:
        cached = _state_cache.get(person_id)
        if cached is not None and now - cached[0] <= settings.oms2_booking_cache_ttl_seconds:
            return cached[1]
    try:
        state = _fetch_booking_state(person_id)
    except PerformerBookingServiceUnavailable:
        failure_now = monotonic()
        with _state_lock:
            cached = _state_cache.get(person_id)
            if cached is not None and failure_now - cached[0] <= settings.oms2_booking_cache_ttl_seconds:
                return cached[1]
        raise
    with _state_lock:
        _state_cache[person_id] = (monotonic(), state)
    return state


def check_performer_not_blocked(person_id: int) -> dict[str, Any]:
    state = get_booking_state(person_id)
    if bool(state.get("booking_blocked")):
        raise_blocked(state)
    return state


class PerformerBlockedError(Exception):
    def __init__(self, rating: Any, block_reason: Any) -> None:
        super().__init__("performer_blocked")
        self.rating = rating
        self.block_reason = block_reason


def raise_blocked(state: dict[str, Any]) -> None:
    raise PerformerBlockedError(state.get("rating"), state.get("block_reason"))
