"""Prometheus metrics.

HTTP request metrics use the same names/labeling scheme SFEOS exposes
(`http_requests_total`, `http_request_duration_seconds`,
`http_requests_inprogress`) and are emitted by RequestLogMiddleware.
Exporter-specific metrics track job outcomes, durations, sizes, and queue
depth. Labels are deliberately low-cardinality — route templates, ``format``,
and job ``state`` only; never ``query_hash``.
"""

from __future__ import annotations

from fastapi import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from starlette.types import Scope

HTTP_REQUESTS_TOTAL = Counter(
    "http_requests_total",
    "HTTP requests by method, handler, and status class",
    ["method", "handler", "status"],
)
HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "http_request_duration_seconds",
    "HTTP request duration in seconds",
    ["method", "handler"],
)
HTTP_REQUESTS_INPROGRESS = Gauge(
    "http_requests_inprogress",
    "HTTP requests currently in progress",
    ["method"],
)

EXPORT_JOBS_TOTAL = Counter(
    "export_jobs_total",
    "Export jobs by terminal state",
    ["format", "state"],
)
EXPORT_DURATION_SECONDS = Histogram(
    "export_duration_seconds",
    "Export build duration in seconds",
    ["format", "state"],
    buckets=(1, 5, 15, 30, 60, 120, 300, 600, 1200, 2400, 3600),
)
EXPORT_ITEMS_TOTAL = Counter(
    "export_items_total",
    "STAC items written to export files",
    ["format"],
)
EXPORT_FILE_BYTES = Histogram(
    "export_file_size_bytes",
    "Export file size in bytes",
    ["format"],
    buckets=(1e4, 1e5, 1e6, 1e7, 5e7, 1e8, 5e8, 1e9, 5e9, 1e10),
)
EXPORT_ACTIVE_JOBS = Gauge(
    "export_active_jobs",
    "Export jobs currently queued or running",
    ["state"],
)

DB_REQUEST_DURATION_SECONDS = Histogram(
    "db_request_duration_seconds",
    "Elasticsearch/OpenSearch request duration in seconds",
    ["operation", "status"],
    buckets=(0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60),
)


def handler_label(scope: Scope) -> str:
    """Resolve the matched route template (``/exports/{filename}``), or ``none``
    for requests that matched no route."""
    route = scope.get("route")
    return route.path if route is not None else "none"


def metrics_response() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
