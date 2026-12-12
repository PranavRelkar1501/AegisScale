"""Unit tests for the FastAPI REST layer in api/main.py.

The app's ``lifespan`` opens a real InfluxDB connection on startup, so tests
never enter the TestClient as a context manager (which is what triggers
lifespan) and instead override the ``get_influx`` dependency directly.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any

import pytest
from fastapi.testclient import TestClient

import api_main


class _FakeInflux:
    def __init__(self, healthy: bool = True) -> None:
        self._healthy = healthy

    def ping(self) -> bool:
        return self._healthy


@contextmanager
def _make_client(headers: dict[str, str] | None = None):
    """A TestClient with get_influx faked out and the given request headers."""
    api_main.app.dependency_overrides[api_main.get_influx] = lambda: _FakeInflux()
    try:
        yield TestClient(api_main.app, headers=headers)
    finally:
        api_main.app.dependency_overrides.clear()


@pytest.fixture
def client():
    with _make_client(headers={api_main.API_KEY_HEADER: api_main.API_KEY}) as authed_client:
        yield authed_client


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
    # 503, not 200: probes and load balancers only look at the status code.
    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "degraded"
    assert body["services"]["influxdb"] == "down"


# --------------------------------------------------------------------------
# GET /api/v1/telemetry
# --------------------------------------------------------------------------
def test_telemetry_returns_records_from_query(client, monkeypatch):
    sample_time = datetime(2026, 7, 19, 12, 0, 0, tzinfo=timezone.utc)

    async def fake_query_records(influx, flux):
        assert 'r._measurement == "telemetry"' in flux
        return [
            {
                "time": sample_time,
                "service_name": "auth-service",
                "cpu_percentage": 42.0,
                "ram_percentage": 55.0,
                "requests_per_second": 120.0,
                "current_replicas": 2,
            }
        ]

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/telemetry")
    assert response.status_code == 200
    body = response.json()
    assert len(body) == 1
    assert body[0]["service_name"] == "auth-service"
    assert body[0]["cpu_percentage"] == 42.0


def test_telemetry_returns_empty_list_when_no_data(client, monkeypatch):
    async def fake_query_records(influx, flux):
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/telemetry")
    assert response.status_code == 200
    assert response.json() == []


def test_telemetry_filters_by_known_service(client, monkeypatch):
    captured: dict[str, str] = {}

    async def fake_query_records(influx, flux):
        captured["flux"] = flux
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/telemetry", params={"service": "order-api"})
    assert response.status_code == 200
    assert 'r.service_name == "order-api"' in captured["flux"]


def test_telemetry_rejects_unknown_service(client, monkeypatch):
    async def fake_query_records(influx, flux):
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/telemetry", params={"service": "not-a-real-service"})
    assert response.status_code == 422


def test_telemetry_rejects_out_of_range_window(client, monkeypatch):
    async def fake_query_records(influx, flux):
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/telemetry", params={"window_minutes": 5000})
    assert response.status_code == 422


# --------------------------------------------------------------------------
# GET /api/v1/forecasts
# --------------------------------------------------------------------------
def test_forecasts_returns_latest_record_per_service(client, monkeypatch):
    sample_time = datetime(2026, 7, 19, 12, 5, 0, tzinfo=timezone.utc)

    async def fake_query_records(influx, flux):
        assert 'r._measurement == "forecast"' in flux
        # last() defaults to checking the _value column, which pivot()
        # removes; regression guard for the "no column _value exists"
        # Flux runtime error this must call last(column: "_time") instead.
        assert 'last(column: "_time")' in flux
        return [
            {
                "time": sample_time,
                "service_name": "order-api",
                "cpu_forecast": 88.5,
                "cpu_confidence": 0.91,
                "horizon_seconds": 900.0,
            }
        ]

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/forecasts")
    assert response.status_code == 200
    body = response.json()
    assert len(body) == 1
    assert body[0]["service_name"] == "order-api"
    assert body[0]["cpu_forecast"] == 88.5


def test_forecasts_returns_empty_list_when_no_data(client, monkeypatch):
    async def fake_query_records(influx, flux):
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/forecasts")
    assert response.status_code == 200
    assert response.json() == []


def test_forecasts_filters_by_known_service(client, monkeypatch):
    captured: dict[str, str] = {}

    async def fake_query_records(influx, flux):
        captured["flux"] = flux
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/forecasts", params={"service": "auth-service"})
    assert response.status_code == 200
    assert 'r.service_name == "auth-service"' in captured["flux"]


def test_forecasts_rejects_unknown_service(client, monkeypatch):
    async def fake_query_records(influx, flux):
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/forecasts", params={"service": "not-a-real-service"})
    assert response.status_code == 422


# --------------------------------------------------------------------------
# GET /api/v1/replicas
# --------------------------------------------------------------------------
def test_replicas_returns_latest_count_per_service(client, monkeypatch):
    sample_time = datetime(2026, 7, 19, 12, 10, 0, tzinfo=timezone.utc)

    async def fake_query_records(influx, flux):
        assert 'r._measurement == "replica_state"' in flux
        assert 'last(column: "_time")' in flux
        return [
            {
                "time": sample_time,
                "service_name": "payment-gateway",
                "active_replica_count": 5,
            }
        ]

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/replicas")
    assert response.status_code == 200
    body = response.json()
    assert len(body) == 1
    assert body[0]["service_name"] == "payment-gateway"
    assert body[0]["active_replica_count"] == 5


def test_replicas_returns_empty_list_when_no_data(client, monkeypatch):
    async def fake_query_records(influx, flux):
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/replicas")
    assert response.status_code == 200
    assert response.json() == []


def test_replicas_filters_by_known_service(client, monkeypatch):
    captured: dict[str, str] = {}

    async def fake_query_records(influx, flux):
        captured["flux"] = flux
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/replicas", params={"service": "auth-service"})
    assert response.status_code == 200
    assert 'r.service_name == "auth-service"' in captured["flux"]


def test_replicas_rejects_unknown_service(client, monkeypatch):
    async def fake_query_records(influx, flux):
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/replicas", params={"service": "not-a-real-service"})
    assert response.status_code == 422


# --------------------------------------------------------------------------
# GET /api/v1/events
# --------------------------------------------------------------------------
def test_events_returns_records_from_query(client, monkeypatch):
    sample_time = datetime(2026, 7, 19, 12, 15, 0, tzinfo=timezone.utc)

    async def fake_query_records(influx, flux):
        assert 'r._measurement == "scaling_event"' in flux
        return [
            {
                "time": sample_time,
                "event_id": "evt_1234_scale_out",
                "target_service": "order-api",
                "scaling_action": "SCALE_OUT",
                "trigger_timestamp": sample_time.isoformat(),
                "predicted_breach_time": sample_time.isoformat(),
                "metric_context": "RPS projected at 950, exceeding threshold 900",
                "replicas_before": 2,
                "replicas_after": 5,
                "system_status": "EXECUTED_SUCCESSFULLY",
            }
        ]

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/events")
    assert response.status_code == 200
    body = response.json()
    assert len(body) == 1
    assert body[0]["event_id"] == "evt_1234_scale_out"
    assert body[0]["system_status"] == "EXECUTED_SUCCESSFULLY"


def test_events_returns_empty_list_when_no_data(client, monkeypatch):
    async def fake_query_records(influx, flux):
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/events")
    assert response.status_code == 200
    assert response.json() == []


def test_events_filters_by_known_service(client, monkeypatch):
    captured: dict[str, str] = {}

    async def fake_query_records(influx, flux):
        captured["flux"] = flux
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/events", params={"service": "order-api"})
    assert response.status_code == 200
    assert 'r.target_service == "order-api"' in captured["flux"]


def test_events_rejects_unknown_service(client, monkeypatch):
    async def fake_query_records(influx, flux):
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/events", params={"service": "not-a-real-service"})
    assert response.status_code == 422


def test_events_rejects_out_of_range_window(client, monkeypatch):
    async def fake_query_records(influx, flux):
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/events", params={"window_minutes": 999999})
    assert response.status_code == 422


def test_events_default_window_is_two_hours(client, monkeypatch):
    captured: dict[str, str] = {}

    async def fake_query_records(influx, flux):
        captured["flux"] = flux
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/events")
    assert response.status_code == 200
    assert "range(start: -120m)" in captured["flux"]


def test_events_applies_default_limit_and_offset(client, monkeypatch):
    captured: dict[str, str] = {}

    async def fake_query_records(influx, flux):
        captured["flux"] = flux
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/events")
    assert response.status_code == 200
    flux = captured["flux"]
    assert "limit(n: 50, offset: 0)" in flux
    # limit()/sort() operate per Flux table (i.e. per target_service +
    # scaling_action group) unless the stream is first collapsed into one
    # table with group() — otherwise "limit=N" silently returns up to N
    # rows *per group*, not N total. Regression guard for that.
    assert "|> group()" in flux
    assert flux.index("|> group()") < flux.index("|> limit(")


def test_events_applies_custom_limit_and_offset(client, monkeypatch):
    captured: dict[str, str] = {}

    async def fake_query_records(influx, flux):
        captured["flux"] = flux
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/events", params={"limit": 10, "offset": 20})
    assert response.status_code == 200
    assert "limit(n: 10, offset: 20)" in captured["flux"]


def test_events_rejects_limit_out_of_range(client, monkeypatch):
    async def fake_query_records(influx, flux):
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/events", params={"limit": 0})
    assert response.status_code == 422

    response = client.get("/api/v1/events", params={"limit": 501})
    assert response.status_code == 422


def test_events_rejects_negative_offset(client, monkeypatch):
    async def fake_query_records(influx, flux):
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/events", params={"offset": -1})
    assert response.status_code == 422


def test_events_filters_by_status_after_pivot(client, monkeypatch):
    captured: dict[str, str] = {}

    async def fake_query_records(influx, flux):
        captured["flux"] = flux
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/events", params={"status": "EXECUTED_SUCCESSFULLY"})
    assert response.status_code == 200
    flux = captured["flux"]
    assert 'r.system_status == "EXECUTED_SUCCESSFULLY"' in flux
    # system_status is a Flux _field_, not a tag: it only exists as its own
    # column after pivot() runs, so the filter must come after it (same
    # lesson as the last()-after-pivot bug fixed earlier).
    assert flux.index("pivot(") < flux.index("system_status")


def test_events_rejects_unknown_status(client, monkeypatch):
    async def fake_query_records(influx, flux):
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/events", params={"status": "NOT_A_REAL_STATUS"})
    assert response.status_code == 422


# --------------------------------------------------------------------------
# GET /api/v1/controls
# --------------------------------------------------------------------------
def test_get_controls_returns_latest_written_values(client, monkeypatch):
    sample_time = datetime(2026, 7, 19, 12, 20, 0, tzinfo=timezone.utc)

    async def fake_query_records(influx, flux):
        assert 'r._measurement == "operator_controls"' in flux
        return [{"time": sample_time, "alpha": 0.45, "auto_scaling": False}]

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/controls")
    assert response.status_code == 200
    body = response.json()
    assert body["alpha"] == 0.45
    assert body["auto_scaling"] is False


def test_get_controls_falls_back_per_field_when_one_is_missing(client, monkeypatch):
    # Regression: a record with only one field raised KeyError -> 500.
    sample_time = datetime(2026, 7, 19, 12, 20, 0, tzinfo=timezone.utc)

    async def fake_query_records(influx, flux):
        return [{"time": sample_time, "alpha": 0.45}]

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/controls")
    assert response.status_code == 200
    body = response.json()
    assert body["alpha"] == 0.45
    assert body["auto_scaling"] == api_main.DEFAULT_AUTO_SCALING


def test_get_controls_merges_fields_written_at_different_times(client, monkeypatch):
    # Fields written separately come back as one pivoted row per field.
    older = datetime(2026, 7, 19, 12, 0, 0, tzinfo=timezone.utc)
    newer = datetime(2026, 7, 19, 12, 30, 0, tzinfo=timezone.utc)

    async def fake_query_records(influx, flux):
        return [
            {"time": older, "alpha": None, "auto_scaling": False},
            {"time": newer, "alpha": 0.7, "auto_scaling": None},
        ]

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    body = client.get("/api/v1/controls").json()
    assert body["alpha"] == 0.7
    assert body["auto_scaling"] is False
    assert body["updated_at"].startswith("2026-07-19T12:30")


def test_get_controls_returns_defaults_when_none_written(client, monkeypatch):
    async def fake_query_records(influx, flux):
        return []

    monkeypatch.setattr(api_main, "query_records", fake_query_records)

    response = client.get("/api/v1/controls")
    assert response.status_code == 200
    body = response.json()
    assert body["alpha"] == api_main.DEFAULT_ALPHA
    assert body["auto_scaling"] == api_main.DEFAULT_AUTO_SCALING


# --------------------------------------------------------------------------
# PUT /api/v1/controls
# --------------------------------------------------------------------------
def test_put_controls_writes_point_and_returns_updated_values(client, monkeypatch):
    captured: dict[str, Any] = {}

    async def fake_write_operator_controls(influx, alpha, auto_scaling, ts):
        captured["alpha"] = alpha
        captured["auto_scaling"] = auto_scaling

    monkeypatch.setattr(api_main, "write_operator_controls", fake_write_operator_controls)

    response = client.put("/api/v1/controls", json={"alpha": 0.5, "auto_scaling": False})
    assert response.status_code == 200
    body = response.json()
    assert body["alpha"] == 0.5
    assert body["auto_scaling"] is False
    assert captured == {"alpha": 0.5, "auto_scaling": False}


def test_put_controls_rejects_alpha_out_of_range(client, monkeypatch):
    async def fake_write_operator_controls(influx, alpha, auto_scaling, ts):
        raise AssertionError("should not be called for invalid input")

    monkeypatch.setattr(api_main, "write_operator_controls", fake_write_operator_controls)

    response = client.put("/api/v1/controls", json={"alpha": 1.5, "auto_scaling": True})
    assert response.status_code == 422


def test_put_controls_requires_auto_scaling_field(client, monkeypatch):
    async def fake_write_operator_controls(influx, alpha, auto_scaling, ts):
        raise AssertionError("should not be called for invalid input")

    monkeypatch.setattr(api_main, "write_operator_controls", fake_write_operator_controls)

    response = client.put("/api/v1/controls", json={"alpha": 0.5})
    assert response.status_code == 422


# --------------------------------------------------------------------------
# API key auth
# --------------------------------------------------------------------------
PROTECTED_ENDPOINTS: list[tuple[str, str]] = [
    ("GET", "/api/v1/telemetry"),
    ("GET", "/api/v1/forecasts"),
    ("GET", "/api/v1/replicas"),
    ("GET", "/api/v1/events"),
    ("GET", "/api/v1/controls"),
    ("PUT", "/api/v1/controls"),
]


def _request(test_client, method: str, path: str):
    if method == "PUT":
        return test_client.put(path, json={"alpha": 0.5, "auto_scaling": True})
    return test_client.get(path)


@pytest.mark.parametrize("method, path", PROTECTED_ENDPOINTS)
def test_protected_endpoint_rejects_missing_api_key(method, path):
    with _make_client(headers=None) as unauthed:
        response = _request(unauthed, method, path)
    assert response.status_code == 401


@pytest.mark.parametrize("method, path", PROTECTED_ENDPOINTS)
def test_protected_endpoint_rejects_wrong_api_key(method, path):
    with _make_client(headers={api_main.API_KEY_HEADER: "not-the-real-key"}) as unauthed:
        response = _request(unauthed, method, path)
    assert response.status_code == 401


def test_health_does_not_require_api_key():
    with _make_client(headers=None) as unauthed:
        response = unauthed.get("/api/v1/health")
    assert response.status_code == 200


def test_non_ascii_api_key_is_rejected_not_a_server_error():
    # Regression: secrets.compare_digest raises TypeError on non-ASCII str,
    # which turned this header into a 500.
    with _make_client(headers={api_main.API_KEY_HEADER: "caf\xe9".encode("latin-1")}) as c:
        response = c.get("/api/v1/controls")
    assert response.status_code == 401


def test_protected_endpoints_fail_closed_without_a_configured_key(monkeypatch):
    monkeypatch.setattr(api_main, "API_KEY", "")
    with _make_client(headers={api_main.API_KEY_HEADER: ""}) as c:
        response = c.get("/api/v1/controls")
    assert response.status_code == 503


def test_app_refuses_to_start_without_an_api_key(monkeypatch):
    monkeypatch.setattr(api_main, "API_KEY", "")
    with pytest.raises(RuntimeError, match="API_KEY is not set"):
        with TestClient(api_main.app):  # entering runs the lifespan
            pass
