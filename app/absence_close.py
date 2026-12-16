from __future__ import annotations

import logging
import sys
from datetime import datetime, timedelta, timezone

from app.crypto import validate_offer_url_encryption_key
from app.settings import settings
from app.storage import storage

logger = logging.getLogger(settings.service_name)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def main() -> int:
    logging.basicConfig(level=logging.INFO)
    now = utcnow()
    try:
        validate_offer_url_encryption_key()
        closed, events = storage.auto_close_unfilled(now)
        cleared = storage.clear_expired_offer_urls(now)
        stale_locks = storage.cleanup_stale_booking_locks(now - timedelta(days=30))
        reasons: dict[str, int] = {}
        for event in events:
            reason = event.get("reason") or "unknown"
            reasons[reason] = reasons.get(reason, 0) + 1
        logger.info(
            "OMS5 reporting period closure finished",
            extra={
                "closed": len(closed),
                "reasons": reasons,
                "cleared_offer_urls": cleared,
                "stale_booking_locks": stale_locks,
            },
        )
        return 0
    except Exception:
        logger.exception("OMS5 reporting period closure failed", extra={"error_code": "absence_close_failed"})
        return 1


if __name__ == "__main__":
    sys.exit(main())
