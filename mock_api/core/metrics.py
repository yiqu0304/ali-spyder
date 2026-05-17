"""MockAPI Prometheus 指标。"""

from __future__ import annotations

from prometheus_client import Counter, Histogram

SERVICE = "mock_api"

mockapi_requests_total = Counter(
    "mockapi_requests_total",
    "Total MockAPI requests",
    ["service", "endpoint", "method", "status_code"],
)

mockapi_request_duration_seconds = Histogram(
    "mockapi_request_duration_seconds",
    "MockAPI request duration in seconds",
    ["service", "endpoint", "method"],
)

mockapi_simulated_errors_total = Counter(
    "mockapi_simulated_errors_total",
    "Total simulated errors triggered",
    ["service", "error_type"],
)
