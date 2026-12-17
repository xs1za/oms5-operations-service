from __future__ import annotations

import logging
from datetime import datetime
from threading import Event

from app import metrics
from app.settings import settings
from app.storage import storage

logger = logging.getLogger(settings.service_name)


def sweep_expired_offers_once(
    *,
    now: datetime | None = None,
    batch_size: int | None = None,
) -> int:
    return storage.sweep_expired_offers_once(now=now, batch_size=batch_size)


def sweep_expired_offers(
    *,
    now: datetime | None = None,
    batch_size: int | None = None,
    stop_event: Event | None = None,
    use_lock: bool = True,
) -> int:
    return storage.sweep_expired_offers(
        now=now,
        batch_size=batch_size,
        stop_event=stop_event,
        use_lock=use_lock,
    )


def run_offer_sweep(
    stop_event: Event | None = None,
    poll_interval: float | None = None,
) -> None:
    stop = stop_event or Event()
    interval = (
        float(settings.offer_sweep_interval_seconds)
        if poll_interval is None
        else float(poll_interval)
    )
    logger.info(
        "Started offer sweep worker",
        extra={"interval": interval, "batch_size": int(settings.offer_sweep_batch_size)},
    )
    try:
        while not stop.is_set():
            try:
                swept = sweep_expired_offers(stop_event=stop)
                logger.info(
                    "Offer sweep iteration finished",
                    extra={"expired": swept, "result": "ok"},
                )
            except Exception:
                metrics.record_offer_sweep("failed")
                logger.exception(
                    "Offer sweep iteration failed",
                    extra={"result": "failed", "error_code": "offer_sweep_failed", "alert": "offer_sweep_failed"},
                )
            if stop.wait(interval):
                break
    finally:
        logger.info("Stopped offer sweep worker")
