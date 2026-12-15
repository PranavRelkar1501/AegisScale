"""Request IDs, HTTP metrics and structured access logs for the API.

``RequestContextMiddleware`` is plain ASGI (not BaseHTTPMiddleware, which
buffers streaming responses and breaks contextvars propagation). Per
request it:

1. takes the caller's ``X-Request-ID`` if it is well formed, otherwise
   generates one, binds it to the log context (so every log line written
   while serving the request carries it) and echoes it in the response;
2. records Prometheus counters and a latency histogram labelled by the
   route *template* (``/api/v1/events``, not the raw URL), so label values
   are a fixed set no matter what clients send;
3. writes one structured access-log line.
"""

from __future__ import annotations

import logging
import re
import time
import uuid

from prometheus_client import Counter, Histogram
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from common.logs import log_context

REQUEST_ID_HEADER = "X-Request-ID"

# Accept only short, plain ids from callers: an arbitrary header value
# would otherwise flow into logs (log injection) and response headers.
_VALID_REQUEST_ID = re.compile(r"[A-Za-z0-9._-]{1,64}")

# Probes hit these every few seconds; counting them is useful, logging
# each hit is noise.
_QUIET_PATHS = frozenset({"/api/v1/health", "/metrics"})

HTTP_REQUESTS = Counter(
    "aegis_http_requests_total",
    "HTTP requests handled",
    ["method", "route", "status"],
)
HTTP_LATENCY = Histogram(
    "aegis_http_request_duration_seconds",
    "HTTP request latency",
    ["method", "route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)

access_log = logging.getLogger("aegis_api.access")


def request_id_from(scope: Scope) -> str:
    for name, value in scope.get("headers", []):
        if name == b"x-request-id":
            candidate: str = value.decode("latin-1")
            if _VALID_REQUEST_ID.fullmatch(candidate):
                return candidate
            break
    return uuid.uuid4().hex


def route_template(scope: Scope) -> str:
    """The matched route's path template; one shared label for 404s."""
    path = getattr(scope.get("route"), "path", None)
    return path if isinstance(path, str) else "unmatched"


class RequestContextMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        request_id = request_id_from(scope)
        status = 500  # if the app raises before responding

        async def send_with_id(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                MutableHeaders(scope=message).append(REQUEST_ID_HEADER, request_id)
            await send(message)

        started = time.perf_counter()
        with log_context(request_id=request_id):
            try:
                await self.app(scope, receive, send_with_id)
            finally:
                elapsed = time.perf_counter() - started
                method, route = scope["method"], route_template(scope)
                HTTP_REQUESTS.labels(method, route, str(status)).inc()
                HTTP_LATENCY.labels(method, route).observe(elapsed)
                if scope["path"] not in _QUIET_PATHS:
                    access_log.info(
                        "request completed",
                        extra={
                            "method": method,
                            "path": scope["path"],  # no query string: it may carry data
                            "route": route,
                            "status": status,
                            "duration_ms": round(elapsed * 1000, 1),
                        },
                    )
