"""Structured single-line JSON logging, identical across services."""

from __future__ import annotations

import json
import logging
import sys
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any


class JsonLogFormatter(logging.Formatter):
    """One JSON object per line: ts, level, logger, message (+ exception).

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
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload)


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
