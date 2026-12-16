from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

METRICS_REGISTRY = CollectorRegistry()

CATALOG_REQUESTS = Counter(
    "oms5_catalog_requests",
    "OMS5 performer catalog request results.",
    ["result"],
    registry=METRICS_REGISTRY,
)
CATALOG_QUERY_DURATION = Histogram(
    "oms5_catalog_query_duration_seconds",
    "OMS5 performer catalog database query duration.",
    registry=METRICS_REGISTRY,
)
RATE_CARD_CHANGES = Counter(
    "oms5_rate_card_changes",
    "OMS5 client rate card changes by operation.",
    ["operation"],
    registry=METRICS_REGISTRY,
)
SETTINGS_UPDATES = Counter(
    "oms5_settings_updates",
    "OMS5 global operations settings updates.",
    registry=METRICS_REGISTRY,
)
BOOKING_TOTAL = Counter(
    "oms5_booking_total",
    "OMS5 booking attempts by result.",
    ["result"],
    registry=METRICS_REGISTRY,
)
BOOKING_CANCEL_TOTAL = Counter(
    "oms5_booking_cancel_total",
    "OMS5 booking cancellations by late flag.",
    ["late"],
    registry=METRICS_REGISTRY,
)
OUTBOX_PENDING = Gauge(
    "oms5_outbox_pending",
    "Pending OMS5 outbox rows.",
    registry=METRICS_REGISTRY,
)
OUTBOX_PUBLISHED_TOTAL = Counter(
    "oms5_outbox_published_total",
    "Published OMS5 outbox rows by topic.",
    ["topic"],
    registry=METRICS_REGISTRY,
)
OUTBOX_DEAD_TOTAL = Counter(
    "oms5_outbox_dead_total",
    "Dead OMS5 outbox rows.",
    registry=METRICS_REGISTRY,
)
ASSIGN_CONFLICT_TOTAL = Counter(
    "oms5_assign_conflict_total",
    "OMS5 assignment conflicts by reason.",
    ["reason"],
    registry=METRICS_REGISTRY,
)
ABSENCE_CLOSE_TOTAL = Counter(
    "oms5_absence_close_total",
    "OMS5 reporting period closures by reason.",
    ["reason"],
    registry=METRICS_REGISTRY,
)
PAYABLE_OWED_TOTAL = Counter(
    "oms5_payable_owed_total",
    "OMS5 performer payables moved to owed by reason.",
    ["reason"],
    registry=METRICS_REGISTRY,
)
PAYABLE_CANCELLED_TOTAL = Counter(
    "oms5_payable_cancelled_total",
    "OMS5 performer payables cancelled.",
    registry=METRICS_REGISTRY,
)


def record_catalog_request(result: str) -> None:
    CATALOG_REQUESTS.labels(result=result).inc()


def record_catalog_query_duration(seconds: float) -> None:
    CATALOG_QUERY_DURATION.observe(max(seconds, 0.0))


def record_rate_card_change(operation: str) -> None:
    RATE_CARD_CHANGES.labels(operation=operation).inc()


def record_settings_update() -> None:
    SETTINGS_UPDATES.inc()


def record_booking(result: str) -> None:
    BOOKING_TOTAL.labels(result=result).inc()


def record_booking_cancel(late: bool) -> None:
    BOOKING_CANCEL_TOTAL.labels(late="true" if late else "false").inc()


def record_outbox_published(topic: str) -> None:
    OUTBOX_PUBLISHED_TOTAL.labels(topic=topic).inc()


def record_outbox_dead() -> None:
    OUTBOX_DEAD_TOTAL.inc()


def set_outbox_pending(count: int) -> None:
    OUTBOX_PENDING.set(max(int(count), 0))


def record_assign_conflict(reason: str) -> None:
    ASSIGN_CONFLICT_TOTAL.labels(reason=reason).inc()


def record_absence_close(reason: str) -> None:
    ABSENCE_CLOSE_TOTAL.labels(reason=reason).inc()


def record_payable_owed(reason: str) -> None:
    PAYABLE_OWED_TOTAL.labels(reason=reason).inc()


def record_payable_cancelled() -> None:
    PAYABLE_CANCELLED_TOTAL.inc()
