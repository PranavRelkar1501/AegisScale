"""Unit tests for the FastAPI REST layer in api/main.py.

The app's ``lifespan`` opens a real InfluxDB connection on startup, so tests
never enter the TestClient as a context manager (which is what triggers
lifespan) and instead override the ``get_influx`` dependency directly.
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

import api_main


class _FakeInflux:
    def __init__(self, healthy: bool = True) -> None:
        self._healthy = healthy

    def ping(self) -> bool:
        return self._healthy


@pytest.fixture
def client():
    api_main.app.dependency_overrides[api_main.get_influx] = lambda: _FakeInflux()
    yield TestClient(api_main.app)
    api_main.app.dependency_overrides.clear()


# --------------------------------------------------------------------------
# GET /api/v1/health
# --------------------------------------------------------------------------
def test_health_reports_healthy_when_influx_pings_ok(client):
    response = client.get("/api/v1/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "healthy"
    assert body["services"]["influxdb"] == "up"


def test_health_reports_degraded_when_influx_ping_fails():
    api_main.app.dependency_overrides[api_main.get_influx] = lambda: _FakeInflux(healthy=False)
    try:
        response = TestClient(api_main.app).get("/api/v1/health")
    finally:
        api_main.app.dependency_overrides.clear()
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "degraded"
    assert body["services"]["influxdb"] == "down"
