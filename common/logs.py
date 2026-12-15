"""Structured single-line JSON logging, identical across services.

Besides the message, a line carries:

* context fields bound with ``log_context(...)``: e.g. the API binds
  ``request_id`` for the duration of a request, so every line logged while
  serving it (including from worker threads) can be correlated;
* structured fields passed as ``logger.info("...", extra={...})``, emitted
  as JSON keys rather than interpolated into the message, so log tooling
  can filter on them.
"""

from __future__ import annotations

import json
import logging
import sys
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Any

_log_context: ContextVar[dict[str, Any] | None] = ContextVar("log_context", default=None)

# Attributes every LogRecord has; anything else on a record came from `extra=`.
_RESERVED = frozenset(logging.LogRecord("", 0, "", 0, "", None, None).__dict__) | {
    "message",
    "asctime",
    "taskName",
}


@contextmanager
def log_context(**fields: Any) -> Iterator[None]:
    """Add ``fields`` to every log line emitted inside the block.

    Backed by a ContextVar, so it is per-request under asyncio and is
    copied into ``asyncio.to_thread`` workers.
    """
    token = _log_context.set({**(_log_context.get() or {}), **fields})
    try:
        yield
    finally:
        _log_context.reset(token)


class JsonLogFormatter(logging.Formatter):
    """One JSON object per line: ts, level, logger, message, context, extras.

    Built with json.dumps, so quotes and newlines in messages or tracebacks
    are escaped correctly.
    """

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        payload.update(_log_context.get() or {})
        payload.update(
            (key, value) for key, value in record.__dict__.items() if key not in _RESERVED
        )
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def json_stream_handler() -> logging.Handler:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonLogFormatter())
    return handler


def configure_logging(
    name: str, *, quiet: Iterable[str] = (), adopt: Iterable[str] = ()
) -> logging.Logger:
    """Route all logging (root logger) through the JSON formatter.

    For the long-running services that own their process. ``quiet`` names
    chatty third-party loggers to raise to WARNING. ``adopt`` names loggers
    that a framework gave their own handlers (e.g. uvicorn's): those are
    removed and the records propagate to the JSON root handler instead.
    """
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(json_stream_handler())
    root.setLevel(logging.INFO)
    for noisy in quiet:
        logging.getLogger(noisy).setLevel(logging.WARNING)
    for framework_logger in adopt:
        adopted = logging.getLogger(framework_logger)
        adopted.handlers.clear()
        adopted.propagate = True
    return logging.getLogger(name)
