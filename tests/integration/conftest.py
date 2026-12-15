"""Fixtures for the end-to-end suite, which runs against a live stack.

    cp .env.example .env
    docker compose --profile observability up -d --build --wait
    set -a; source .env; set +a
    pytest -m integration

Unlike the unit tests, nothing here is faked: telemetry flows through
Redpanda, the daemon forecasts with scikit-learn, and results are read
back from InfluxDB through the API, exactly as an operator would see them.
The suite only reads, except for operator controls, which it restores.
"""

from __future__ import annotations

import os
from collections.abc import Iterator

import httpx
import pytest

from ._support import API_URL, PROMETHEUS_URL, eventually


@pytest.fixture(scope="session")
def api_key() -> str:
    key = os.environ.get("API_KEY")
    if not key:
        pytest.fail("API_KEY is not set: run `set -a; source .env; set +a` first")
    return key


@pytest.fixture(scope="session")
def api(api_key: str) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, headers={"X-API-Key": api_key}, timeout=10.0) as client:
        eventually(
            lambda: client.get("/api/v1/health").status_code == 200,
            timeout=120,
            what=f"the API at {API_URL} to report healthy",
        )
        yield client


@pytest.fixture(scope="session")
def prometheus() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=PROMETHEUS_URL, timeout=10.0) as client:
        try:
            client.get("/-/ready")
        except httpx.HTTPError:
            pytest.skip("Prometheus not running (start with --profile observability)")
        yield client
