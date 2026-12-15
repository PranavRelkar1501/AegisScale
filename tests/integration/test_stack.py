"""End-to-end: the whole pipeline, observed from the outside.

Ordered roughly by the path data takes: streamer -> Redpanda -> daemon ->
InfluxDB -> API/dashboard, then the scaling decisions it produces, then
the operational surfaces (auth, request ids, metrics).
"""

from __future__ import annotations

from typing import Any

import httpx
import pandas as pd
import pytest

from api_client import ApiClient
from common.constants import (
    SERVICES,
    STATUS_ANOMALY_LOGGED,
    STATUS_EXECUTED,
    STATUS_PENDING_SCALE_OUT,
)

from ._support import API_URL, DASHBOARD_URL, eventually

pytestmark = pytest.mark.integration


def _rows(api: httpx.Client, path: str, **params: Any) -> list[dict[str, Any]]:
    response = api.get(path, params=params)
    response.raise_for_status()
    rows: list[dict[str, Any]] = response.json()
    return rows


# --------------------------------------------------------------------------
# Data flow
# --------------------------------------------------------------------------
def test_telemetry_for_every_service_reaches_influxdb(api):
    def services_seen() -> set[str] | None:
        seen = {r["service_name"] for r in _rows(api, "/api/v1/telemetry", window_minutes=2)}
        return seen if seen == set(SERVICES) else None

    eventually(services_seen, timeout=90, what="telemetry from all three services")
    sample = _rows(api, "/api/v1/telemetry", service="order-api", window_minutes=2)[-1]
    assert 0 <= sample["cpu_percentage"] <= 100
    assert sample["requests_per_second"] >= 0


def test_daemon_publishes_forecasts_for_every_service(api):
    def forecasts() -> list[dict[str, Any]] | None:
        rows = _rows(api, "/api/v1/forecasts")
        return rows if {r["service_name"] for r in rows} == set(SERVICES) else None

    rows = eventually(forecasts, timeout=120, what="a forecast for every service")
    for row in rows:
        assert row["horizon_seconds"] == 900
        assert 0 <= row["cpu_confidence"] <= 1


# --------------------------------------------------------------------------
# Decisions
# --------------------------------------------------------------------------
def test_flash_sale_triggers_a_scale_out_that_completes(api):
    # order-api's flash sale covers the first 60 s of every 5-minute cycle.
    def completed_scale_out() -> str | None:
        events = _rows(api, "/api/v1/events", service="order-api", window_minutes=30, limit=100)
        statuses: dict[str, set[str]] = {}
        for e in events:
            if e["scaling_action"] == "SCALE_OUT":
                statuses.setdefault(e["event_id"], set()).add(e["system_status"])
        done = [
            eid for eid, s in statuses.items() if {STATUS_PENDING_SCALE_OUT, STATUS_EXECUTED} <= s
        ]
        return done[0] if done else None

    event_id = eventually(
        completed_scale_out, timeout=240, what="an order-api scale-out to be PENDING then EXECUTED"
    )
    assert event_id.startswith("evt_") and event_id.endswith("_scale_out")

    replicas = {
        r["service_name"]: r["active_replica_count"] for r in _rows(api, "/api/v1/replicas")
    }
    assert replicas["order-api"] > 2, "the registry should reflect the scale-out"


def test_memory_leak_raises_an_alert_without_scaling(api):
    # auth-service leaks memory for the first 5 minutes of every 7.
    def leak_alert() -> dict[str, Any] | None:
        events = _rows(api, "/api/v1/events", service="auth-service", window_minutes=30)
        alerts = [e for e in events if e["scaling_action"] == "ALERT_MEMORY_PRESSURE"]
        return alerts[0] if alerts else None

    alert = eventually(leak_alert, timeout=240, what="an auth-service memory-pressure alert")
    assert alert["system_status"] == STATUS_ANOMALY_LOGGED
    assert alert["replicas_before"] == alert["replicas_after"]


# --------------------------------------------------------------------------
# Operator controls
# --------------------------------------------------------------------------
def test_operator_controls_round_trip(api):
    original = api.get("/api/v1/controls").json()
    try:
        updated = api.put("/api/v1/controls", json={"alpha": 0.42, "auto_scaling": False})
        assert updated.status_code == 200
        read_back = api.get("/api/v1/controls").json()
        assert (read_back["alpha"], read_back["auto_scaling"]) == (0.42, False)
    finally:
        api.put(
            "/api/v1/controls",
            json={"alpha": original["alpha"], "auto_scaling": original["auto_scaling"]},
        )


def test_patching_one_knob_leaves_the_other_alone(api):
    # The dashboard's write path: a PATCH for alpha must not touch
    # auto_scaling, even right after someone else changed it.
    original = api.get("/api/v1/controls").json()
    try:
        api.put("/api/v1/controls", json={"alpha": 0.30, "auto_scaling": False})
        patched = api.patch("/api/v1/controls", json={"alpha": 0.61})
        assert patched.status_code == 200
        assert (patched.json()["alpha"], patched.json()["auto_scaling"]) == (0.61, False)
        read_back = api.get("/api/v1/controls").json()
        assert (read_back["alpha"], read_back["auto_scaling"]) == (0.61, False)
    finally:
        api.put(
            "/api/v1/controls",
            json={"alpha": original["alpha"], "auto_scaling": original["auto_scaling"]},
        )


# --------------------------------------------------------------------------
# Operational surfaces
# --------------------------------------------------------------------------
def test_api_rejects_requests_without_a_key():
    response = httpx.get(f"{API_URL}/api/v1/replicas", timeout=10)
    assert response.status_code == 401


def test_request_id_is_echoed(api):
    response = api.get("/api/v1/health", headers={"X-Request-ID": "integration-1"})
    assert response.headers["X-Request-ID"] == "integration-1"


def test_dashboard_is_serving():
    response = httpx.get(f"{DASHBOARD_URL}/_stcore/health", timeout=10)
    assert response.status_code == 200
    assert response.text == "ok"


def test_dashboard_client_reads_the_live_api(api_key):
    # The dashboard's own client, against real InfluxDB data via the API:
    # catches shape drift (timestamps, nullable fields) a fake can't.
    client = ApiClient(API_URL, api_key, timeout_s=10)

    def telemetry() -> list[pd.DataFrame] | None:
        # Wrapped in a list: eventually() tests truthiness, which a
        # DataFrame refuses to have.
        frame = client.telemetry(window_minutes=2)
        ok = frame is not None and set(frame["service_name"]) == set(SERVICES)
        return [frame] if ok else None

    (frame,) = eventually(telemetry, timeout=90, what="telemetry for every service via the client")
    assert str(frame["time"].dt.tz) == "UTC"
    for read in (client.forecasts, client.replicas):
        assert read() is not None
    events = client.events(window_minutes=30, limit=100)
    assert events is not None
    assert client.controls() is not None


def test_prometheus_scrapes_every_service(prometheus):
    def all_up() -> dict[str, str] | None:
        targets = prometheus.get("/api/v1/targets").json()["data"]["activeTargets"]
        health = {t["labels"]["job"]: t["health"] for t in targets}
        return health if health and set(health.values()) == {"up"} else None

    health = eventually(all_up, timeout=60, what="all Prometheus targets up")
    assert set(health) == {"api", "daemon", "streamer"}

    def daemon_ticks() -> float | None:
        result = prometheus.get(
            "/api/v1/query", params={"query": "aegis_daemon_prediction_tick_seconds_count"}
        ).json()["data"]["result"]
        return float(result[0]["value"][1]) if result else None

    assert eventually(daemon_ticks, timeout=60, what="daemon tick metrics") > 0
