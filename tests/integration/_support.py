"""Shared helpers for the end-to-end suite (conftest holds only fixtures)."""

from __future__ import annotations

import os
import time
from collections.abc import Callable
from typing import TypeVar

import httpx
import pytest

T = TypeVar("T")

API_URL = os.environ.get("AEGIS_API_URL", "http://localhost:8000")
DASHBOARD_URL = os.environ.get("AEGIS_DASHBOARD_URL", "http://localhost:8501")
PROMETHEUS_URL = os.environ.get("AEGIS_PROMETHEUS_URL", "http://localhost:9090")


def eventually(
    probe: Callable[[], T | None], *, timeout: float = 180.0, interval: float = 3.0, what: str
) -> T:
    """Poll ``probe`` until it returns a truthy value, or fail after ``timeout``.

    The system is asynchronous (1 s telemetry ticks, 5 s prediction ticks,
    a 2 s mock actuation delay), so assertions wait for a condition to
    become true instead of sleeping for a fixed time.
    """
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            result = probe()
            if result:
                return result
        except (httpx.HTTPError, KeyError, ValueError) as exc:
            last_error = exc
        time.sleep(interval)
    detail = f" (last error: {last_error!r})" if last_error else ""
    pytest.fail(f"timed out after {timeout:.0f}s waiting for {what}{detail}")
