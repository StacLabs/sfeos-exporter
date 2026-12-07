"""Logging configuration, request correlation, and access logging.

Emits either human-readable text or single-line JSON (``LOG_FORMAT=json``)
suited to log aggregation. Every record carries a ``request_id`` propagated
from the caller's ``X-Request-ID`` header (or generated per request), so an
upstream SFEOS call can be traced through this service and its export jobs.
"""

from __future__ import annotations

import contextvars
import logging
import re
import time
import uuid
from datetime import UTC, datetime

import orjson
from starlette.responses import PlainTextResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from .metrics import (
    HTTP_REQUEST_DURATION_SECONDS,
    HTTP_REQUESTS_INPROGRESS,
    HTTP_REQUESTS_TOTAL,
    handler_label,
)

request_id_ctx: contextvars.ContextVar[str] = contextvars.ContextVar("request_id", default="-")

_METRICS_SKIP_PATHS = frozenset({"/healthz", "/metrics"})

# Caller-supplied request IDs must be printable non-space ASCII, capped in
# length — anything else is discarded for a generated ID so a malformed or
# oversized header can't bloat or corrupt log lines.
_REQUEST_ID_RE = re.compile(rb"[\x21-\x7e]{1,128}")

_RECORD_ATTRS = set(logging.makeLogRecord({}).__dict__) | {
    "message",
    "asctime",
    "request_id",
    "taskName",
}


def _utc_iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class _RequestIdFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.request_id = request_id_ctx.get()
        return True


class _UtcIsoFormatter(logging.Formatter):
    def formatTime(self, record: logging.LogRecord, datefmt: str | None = None) -> str:
        return _utc_iso(record.created)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict = {
            "ts": _utc_iso(record.created),
            "level": record.levelname.lower(),
            "logger": record.name,
            "msg": record.getMessage(),
            "request_id": getattr(record, "request_id", "-"),
        }
        payload.update(
            {
                key: value
                for key, value in record.__dict__.items()
                if key not in _RECORD_ATTRS and key not in payload and not key.startswith("_")
            }
        )
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        elif record.exc_text:
            payload["exception"] = record.exc_text
        if record.stack_info:
            payload["stack"] = record.stack_info
        return orjson.dumps(payload, default=str).decode("utf-8")


def configure_logging(log_level: str = "INFO", log_format: str = "text") -> None:
    handler = logging.StreamHandler()
    handler.addFilter(_RequestIdFilter())
    if log_format == "json":
        handler.setFormatter(JsonFormatter())
    else:
        handler.setFormatter(_UtcIsoFormatter("%(asctime)s %(levelname)-5s %(name)s [req=%(request_id)s] %(message)s"))

    root = logging.getLogger()
    # NOTE: this replaces every root handler each time the app lifespan runs.
    # That's the intent for a single-process service, but be aware it detaches
    # handlers installed by an embedding process or test harness (e.g. pytest's
    # caplog) partway through a run.
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(log_level.upper())

    # Route uvicorn's own loggers through the same handler/format. The access
    # logger is silenced — RequestLogMiddleware emits richer request lines.
    for name in ("uvicorn", "uvicorn.error"):
        uv_logger = logging.getLogger(name)
        uv_logger.handlers.clear()
        uv_logger.propagate = True
    access_logger = logging.getLogger("uvicorn.access")
    access_logger.handlers.clear()
    access_logger.propagate = False


class RequestLogMiddleware:
    """ASGI middleware: per-request correlation ID + access log line.

    Logs ``method path -> status`` with duration and client host once the
    response has finished streaming. The ``request_id`` contextvar is visible
    to the route handler and to any tasks it spawns, so export-job logs carry
    the same ID as the request that created them.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        headers = dict(scope.get("headers") or [])
        raw_id = headers.get(b"x-request-id")
        request_id = raw_id.decode("latin-1") if raw_id and _REQUEST_ID_RE.fullmatch(raw_id) else uuid.uuid4().hex[:12]
        token = request_id_ctx.set(request_id)
        start = time.perf_counter()
        status_code = 500
        response_started = False

        async def send_wrapper(message: Message) -> None:
            nonlocal status_code, response_started
            if message["type"] == "http.response.start":
                response_started = True
                status_code = message["status"]
                message.setdefault("headers", []).append((b"x-request-id", request_id.encode("latin-1")))
            await send(message)

        skip = scope["path"] in _METRICS_SKIP_PATHS
        if not skip:
            HTTP_REQUESTS_INPROGRESS.labels(scope["method"]).inc()
        try:
            try:
                await self.app(scope, receive, send_wrapper)
            except Exception:
                if not response_started:
                    # ServerErrorMiddleware skips its own response once one has
                    # started — emit a minimal 500 here so the response still
                    # carries X-Request-ID, then re-raise for traceback logging.
                    status_code = 500
                    await PlainTextResponse("Internal Server Error", status_code=500)(scope, receive, send_wrapper)
                raise
        finally:
            if not skip:
                HTTP_REQUESTS_INPROGRESS.labels(scope["method"]).dec()
                duration_s = time.perf_counter() - start
                handler = handler_label(scope)
                status = f"{status_code // 100}xx"
                HTTP_REQUESTS_TOTAL.labels(scope["method"], handler, status).inc()
                HTTP_REQUEST_DURATION_SECONDS.labels(scope["method"], handler).observe(duration_s)

                duration_ms = round(duration_s * 1000, 1)
                client = scope.get("client")
                logging.getLogger("sfeos_exporter.access").info(
                    "%s %s -> %d (%.1fms)",
                    scope["method"],
                    scope["path"],
                    status_code,
                    duration_ms,
                    extra={
                        "method": scope["method"],
                        "path": scope["path"],
                        "status_code": status_code,
                        "client": client[0] if client else None,
                        "duration_ms": duration_ms,
                    },
                )
            request_id_ctx.reset(token)
