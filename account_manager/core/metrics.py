"""AccountManager Prometheus 指标。"""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

SERVICE = "account_manager"

account_pool_total = Gauge(
    "account_pool_total",
    "Account count by status",
    ["service", "status"],
)

account_acquire_total = Counter(
    "account_acquire_total",
    "Total account acquire requests",
    ["service", "result"],
)

account_release_total = Counter(
    "account_release_total",
    "Total account releases",
    ["service"],
)

account_cooling_events_total = Counter(
    "account_cooling_events_total",
    "Total account cooling events",
    ["service"],
)

account_invalid_events_total = Counter(
    "account_invalid_events_total",
    "Total account invalidation events",
    ["service"],
)

account_acquire_duration_seconds = Histogram(
    "account_acquire_duration_seconds",
    "Account acquire duration in seconds",
    ["service"],
)
