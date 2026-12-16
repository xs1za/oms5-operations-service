from __future__ import annotations

import json
import logging
import urllib.request
from threading import Lock
from time import monotonic
from typing import Any

import jwt
from fastapi import Header, HTTPException, status
from jwt.algorithms import RSAAlgorithm

from app.settings import settings

logger = logging.getLogger(settings.service_name)

OPS_ROLES = {"manager", "supervisor", "administrator"}

# Cached public keys from OMS1 JWKS, keyed by `kid`. The cache survives an
# issuer outage: a token with a known cached `kid` keeps working even when a
# background refresh fails.
_jwks_keys: dict[str, Any] = {}
_jwks_fetched_at: float = 0.0
_jwks_lock = Lock()


def jwks_url() -> str:
    configured = settings.oms1_jwks_url.strip()
    if configured:
        return configured
    return f"{settings.oms1_auth_base_url.rstrip('/')}/.well-known/jwks.json"


def reset_jwks_cache() -> None:
    """Clear cached keys. Used by tests and after a configuration change."""
    global _jwks_keys, _jwks_fetched_at
    with _jwks_lock:
        _jwks_keys = {}
        _jwks_fetched_at = 0.0


def _invalid_token(message: str = "Invalid user token") -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail={"code": "invalid_token", "message": message},
    )


def _auth_keys_unavailable() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail={
            "code": "auth_keys_unavailable",
            "message": "OMS1 public signing keys are unavailable",
        },
    )


def _fetch_jwks() -> dict[str, Any]:
    request = urllib.request.Request(
        jwks_url(),
        headers={"Accept": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=settings.jwks_timeout_seconds) as response:
        data = json.loads(response.read().decode("utf-8"))
    if not isinstance(data, dict) or not isinstance(data.get("keys"), list):
        raise TypeError("JWKS response has no keys")
    return data


def _parse_jwks(document: dict[str, Any]) -> dict[str, Any]:
    keys: dict[str, Any] = {}
    for jwk in document.get("keys", []):
        if not isinstance(jwk, dict):
            continue
        kid = jwk.get("kid")
        if not kid or jwk.get("kty") != "RSA":
            continue
        if jwk.get("use") not in (None, "sig"):
            continue
        if jwk.get("alg") not in (None, "RS256"):
            continue
        keys[str(kid)] = RSAAlgorithm.from_jwk(jwk)
    if not keys:
        raise ValueError("JWKS has no usable signing keys")
    return keys


def _cache_is_fresh() -> bool:
    if not _jwks_keys:
        return False
    return monotonic() - _jwks_fetched_at < settings.jwks_cache_ttl_seconds


def _get_signing_key(kid: str) -> Any:
    global _jwks_keys, _jwks_fetched_at

    with _jwks_lock:
        if _cache_is_fresh() and kid in _jwks_keys:
            return _jwks_keys[kid]

        try:
            refreshed = _parse_jwks(_fetch_jwks())
        except Exception:
            logger.warning("OMS1 JWKS refresh failed", exc_info=True)
            if not _jwks_keys:
                raise _auth_keys_unavailable() from None
            # Issuer outage with a warm cache: keep using keys that are already
            # trusted. An unknown `kid` is still rejected below.
            refreshed = None

        if refreshed is not None:
            _jwks_keys = refreshed
            _jwks_fetched_at = monotonic()

        key = _jwks_keys.get(kid)
        if key is None:
            raise _invalid_token("Unknown signing key")
        return key


def verify_oms1_token(token: str) -> dict[str, Any]:
    """Validate an OMS1 user JWT locally against cached RS256 JWKS keys."""
    try:
        header = jwt.get_unverified_header(token)
    except jwt.PyJWTError as exc:
        raise _invalid_token("Malformed bearer token") from exc

    if header.get("alg") != "RS256":
        raise _invalid_token("Unsupported token algorithm")
    kid = header.get("kid")
    if not kid:
        raise _invalid_token("Token has no key id")

    key = _get_signing_key(str(kid))

    try:
        claims = jwt.decode(
            token,
            key,
            algorithms=["RS256"],
            audience=settings.jwt_audience,
            issuer=settings.jwt_issuer,
            leeway=settings.jwt_leeway_seconds,
            options={"require": ["exp", "iat", "iss", "aud", "sub", "uid", "typ"]},
        )
    except jwt.PyJWTError as exc:
        logger.info("User token validation failed", extra={"reason": type(exc).__name__})
        raise _invalid_token() from exc

    if claims.get("typ") != "user":
        raise _invalid_token("A human user token is required")

    user_id = claims.get("uid")
    if not isinstance(user_id, str) or not user_id.strip():
        raise _invalid_token("Token has no user id")

    roles = claims.get("roles")
    scopes = claims.get("scopes")
    if not isinstance(roles, list) or not all(isinstance(role, str) for role in roles):
        raise _invalid_token("Token has no valid roles")
    if not isinstance(scopes, list) or not all(isinstance(scope, str) for scope in scopes):
        raise _invalid_token("Token has no valid scopes")

    return {
        "type": "user",
        "user_id": user_id,
        "subject": claims.get("sub"),
        "person_id": claims.get("person_id"),
        "display_name": claims.get("display_name"),
        "roles": roles,
        "scopes": scopes,
        "organization_id": claims.get("organization_id"),
        "auth_version": claims.get("auth_version"),
        "claims": claims,
    }


def require_principal(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={"code": "invalid_token", "message": "Missing or malformed bearer token"},
        )
    return verify_oms1_token(authorization[len("Bearer "):])


def require_operator(principal: dict[str, Any] | None = None) -> dict[str, Any]:
    if principal is None:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail={"code": "invalid_token"})
    roles = set(principal.get("roles") or [])
    if not roles.intersection(OPS_ROLES):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": "operator_role_required", "message": "An operator role is required"},
        )
    return principal


def principal_person_id(principal: dict[str, Any]) -> int | None:
    value = principal.get("person_id")
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def require_performer(principal: dict[str, Any] | None = None) -> dict[str, Any]:
    if principal is None:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail={"code": "invalid_token"})
    roles = set(principal.get("roles") or [])
    if "performer" not in roles:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": "performer_role_required", "message": "A performer role is required"},
        )
    if principal_person_id(principal) is None:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": "performer_account_not_linked", "message": "Performer account is not linked to person_id"},
        )
    return principal


def require_service_token(x_service_token: str | None = Header(default=None, alias="X-Service-Token")) -> None:
    """Internal endpoint guard: OMS2 presents its shared service token."""
    expected = settings.oms2_service_secret
    if not expected or x_service_token != expected:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={"code": "service_token_required", "message": "A valid service token is required"},
        )


def require_internal_token(x_service_token: str | None = Header(default=None, alias="X-Service-Token")) -> None:
    """Internal endpoint guard for OMS3 -> OMS5 report reads and maintenance."""
    expected = settings.oms5_internal_service_secret
    if not expected or x_service_token != expected:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={"code": "internal_service_token_required", "message": "A valid internal service token is required"},
        )

def _decode_rs256(token: str, *, audience: str, require_uid: bool) -> dict[str, Any]:
    try:
        header = jwt.get_unverified_header(token)
    except jwt.PyJWTError as exc:
        raise _invalid_token("Malformed bearer token") from exc
    if header.get("alg") != "RS256":
        raise _invalid_token("Unsupported token algorithm")
    kid = header.get("kid")
    if not kid:
        raise _invalid_token("Token has no key id")
    key = _get_signing_key(str(kid))
    required = ["exp", "iat", "iss", "aud", "sub", "typ"]
    if require_uid:
        required.append("uid")
    try:
        return jwt.decode(
            token,
            key,
            algorithms=["RS256"],
            audience=audience,
            issuer=settings.jwt_issuer,
            leeway=settings.jwt_leeway_seconds,
            options={"require": required},
        )
    except jwt.PyJWTError as exc:
        logger.info("Token validation failed", extra={"reason": type(exc).__name__})
        raise _invalid_token() from exc


def verify_service_token(token: str, *, audience: str, subject: str, required_scope: str) -> dict[str, Any]:
    """Validate an OMS1-issued service JWT locally and enforce subject/scope."""
    claims = _decode_rs256(token, audience=audience, require_uid=False)
    if claims.get("typ") != "service":
        raise _invalid_token("A service token is required")
    if claims.get("sub") != subject:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": "scope_required", "message": f"Required service {subject}"},
        )
    scopes_value = claims.get("scopes")
    if isinstance(scopes_value, str):
        scopes = scopes_value.split()
    elif isinstance(scopes_value, list):
        scopes = [str(scope) for scope in scopes_value]
    else:
        raise _invalid_token("Token has no valid scopes")
    if required_scope not in scopes:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": "scope_required", "message": f"Required scope: {required_scope}"},
        )
    return {
        "type": "service",
        "subject": claims.get("sub"),
        "scopes": scopes,
        "audience": claims.get("aud"),
        "claims": claims,
    }


def require_oms4_delivery_token(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={"code": "invalid_token", "message": "Missing or malformed bearer token"},
        )
    return verify_service_token(
        authorization[len("Bearer "):],
        audience="OMS4",
        subject="OMS4",
        required_scope="offers:delivery",
    )
