from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Histogram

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


def record_catalog_request(result: str) -> None:
    CATALOG_REQUESTS.labels(result=result).inc()


def record_catalog_query_duration(seconds: float) -> None:
    CATALOG_QUERY_DURATION.observe(max(seconds, 0.0))


def record_rate_card_change(operation: str) -> None:
    RATE_CARD_CHANGES.labels(operation=operation).inc()


def record_settings_update() -> None:
    SETTINGS_UPDATES.inc()
