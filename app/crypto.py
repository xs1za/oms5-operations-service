from __future__ import annotations

import base64
import binascii
import hashlib
import logging
import os

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from app.settings import settings

logger = logging.getLogger(settings.service_name)
_fallback_warned = False


def _decode_key(raw: str) -> bytes | None:
    raw = raw.strip()
    if not raw:
        return None
    candidates: list[bytes] = []
    padded = raw + "=" * (-len(raw) % 4)
    for decoder in (base64.urlsafe_b64decode, base64.b64decode):
        try:
            candidates.append(decoder(padded.encode("ascii")))
        except (ValueError, binascii.Error, UnicodeEncodeError):
            pass
    if len(raw) == 64:
        try:
            candidates.append(bytes.fromhex(raw))
        except ValueError:
            pass
    raw_bytes = raw.encode("utf-8")
    if len(raw_bytes) == 32:
        candidates.append(raw_bytes)
    for candidate in candidates:
        if len(candidate) == 32:
            return candidate
    return None


def _fallback_key() -> bytes:
    # Development/test fallback. Production deployments must configure
    # OFFER_URL_ENCRYPTION_KEY in the OMS5 Secret.
    return hashlib.sha256(b"oms5-offer-url-development-key").digest()


def _is_production() -> bool:
    return settings.app_env.strip().lower() in {"production", "prod"}


def encryption_key() -> bytes:
    global _fallback_warned
    raw = settings.offer_url_encryption_key.strip()
    if raw:
        decoded = _decode_key(raw)
        if decoded is None:
            raise RuntimeError("OFFER_URL_ENCRYPTION_KEY must encode 32 bytes")
        return decoded
    if _is_production():
        raise RuntimeError("OFFER_URL_ENCRYPTION_KEY is required in production")
    if not _fallback_warned:
        logger.warning(
            "OFFER_URL_ENCRYPTION_KEY is not configured; using development fallback key",
            extra={"error_code": "offer_url_encryption_key_missing"},
        )
        _fallback_warned = True
    return _fallback_key()


def previous_encryption_key() -> bytes | None:
    raw = settings.offer_url_encryption_key_previous.strip()
    if not raw:
        return None
    decoded = _decode_key(raw)
    if decoded is None:
        raise RuntimeError("OFFER_URL_ENCRYPTION_KEY_PREVIOUS must encode 32 bytes")
    return decoded


def validate_offer_url_encryption_key() -> None:
    encryption_key()
    previous_encryption_key()


def encrypt_value(value: str) -> str:
    nonce = os.urandom(12)
    ciphertext = AESGCM(encryption_key()).encrypt(nonce, value.encode("utf-8"), None)
    return base64.urlsafe_b64encode(nonce + ciphertext).decode("ascii")


def decrypt_value(token: str) -> str:
    raw = base64.urlsafe_b64decode(token.encode("ascii"))
    if len(raw) < 29:
        raise ValueError("Encrypted value is too short")
    nonce, ciphertext = raw[:12], raw[12:]
    keys = [encryption_key()]
    previous = previous_encryption_key()
    if previous is not None:
        keys.append(previous)
    last_error: Exception | None = None
    for key in keys:
        try:
            plaintext = AESGCM(key).decrypt(nonce, ciphertext, None)
            return plaintext.decode("utf-8")
        except Exception as exc:  # noqa: BLE001 - try rotation keys in order
            last_error = exc
    raise ValueError("Unable to decrypt offer URL") from last_error
