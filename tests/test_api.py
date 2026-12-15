"""HTTP-level tests for the REST API (api/aegis_api).

Each test builds an app with ``create_app`` around an in-memory repository:
no InfluxDB, no monkeypatching of module globals. Flux query shapes are
tested separately, as pure functions, in test_api_repository.py.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from pydantic import SecretStr

from aegis_api.app import create_app
from aegis_api.controls import ControlsRow
from aegis_api.dependencies import get_now
from aegis_api.repository import EventQuery
from aegis_api.schemas import (
    ForecastPoint,
    OperatorControls,
    ReplicaState,
    ScalingEvent,
    ServiceName,
    TelemetryPoint,
)
from aegis_api.security import API_KEY_HEADER
from common.constants import DEFAULT_ALPHA, DEFAULT_AUTO_SCALING
from common.logs import JsonLogFormatter
from common.settings import ApiSettings

KEY = "test-api-key"
T0 = datetime(2026, 7, 19, 12, 0, tzinfo=UTC)


class FakeRepository:
    def __init__(self) -> None:
        self.healthy = True
        self.telemetry_rows: list[TelemetryPoint] = []
        self.forecast_rows: list[ForecastPoint] = []
        self.replica_rows: list[ReplicaState] = []
        self.event_rows: list[ScalingEvent] = []
        self.controls: list[ControlsRow] = []
        self.calls: list[tuple[str, Any]] = []
        self.written: list[OperatorControls] = []
        self.closed = False

    async def ping(self) -> bool:
        return self.healthy

    async def telemetry(self, service, window_minutes):
        self.calls.append(("telemetry", (service, window_minutes)))
        return self.telemetry_rows

    async def latest_forecasts(self, service):
        self.calls.append(("forecasts", service))
        return self.forecast_rows

    async def latest_replicas(self, service):
        self.calls.append(("replicas", service))
        return self.replica_rows

    async def events(self, query: EventQuery):
        self.calls.append(("events", query))
        return self.event_rows

    async def controls_rows(self):
        return self.controls

    async def write_controls(self, controls: OperatorControls) -> None:
        self.written.append(controls)

    async def close(self) -> None:
        self.closed = True


def _settings(api_key: str = KEY) -> ApiSettings:
    # model_construct skips validation, so a test can build the empty-key
    # config that ApiSettings() itself rejects.
    return ApiSettings.model_construct(
        influx_url="http://unused",
        influx_token=SecretStr("unused"),
        influx_org="o",
        raw_bucket="raw",
        events_bucket="events",
        api_key=SecretStr(api_key),
    )


@pytest.fixture
def repo() -> FakeRepository:
    return FakeRepository()


MakeClient = Callable[..., TestClient]


@pytest.fixture
def make_client() -> Iterator[MakeClient]:
    """Build clients around an app with a fake repository and a fixed clock.

    Every client is closed at teardown: an unclosed TestClient leaks anyio
    streams, which surfaces later as a ResourceWarning in an unrelated test.
    """
    clients: list[TestClient] = []

    def build(
        repo: FakeRepository, *, headers: dict[str, Any] | None = None, api_key: str = KEY
    ) -> TestClient:
        app = create_app(_settings(api_key), repository=repo)
        app.dependency_overrides[get_now] = lambda: T0
        clients.append(TestClient(app, headers=headers))
        return clients[-1]

    yield build
    for c in clients:
        c.close()


@pytest.fixture
def client(repo: FakeRepository, make_client: MakeClient) -> TestClient:
    return make_client(repo, headers={API_KEY_HEADER: KEY})


# --------------------------------------------------------------------------
# Health
# --------------------------------------------------------------------------
def test_health_reports_healthy(client):
    response = client.get("/api/v1/health")
    assert response.status_code == 200
    assert response.json() == {"status": "healthy", "services": {"influxdb": "up"}}


def test_health_is_503_when_degraded(repo, make_client):
    repo.healthy = False
    response = make_client(repo).get("/api/v1/health")
    # 503, not 200: probes and load balancers only look at the status code.
    assert response.status_code == 503
    assert response.json() == {"status": "degraded", "services": {"influxdb": "down"}}


def test_health_does_not_require_api_key(repo, make_client):
    assert make_client(repo).get("/api/v1/health").status_code == 200


# --------------------------------------------------------------------------
# Data endpoints
# --------------------------------------------------------------------------
def test_telemetry_returns_repository_rows(client, repo):
    repo.telemetry_rows = [
        TelemetryPoint(
            time=T0,
            service_name="auth-service",
            cpu_percentage=42.0,
            ram_percentage=55.0,
            requests_per_second=120.0,
            current_replicas=2,
        )
    ]
    body = client.get("/api/v1/telemetry").json()
    assert body[0]["service_name"] == "auth-service"
    assert body[0]["cpu_percentage"] == 42.0
    assert repo.calls == [("telemetry", (None, 5))]  # default 5-minute window


def test_telemetry_passes_service_and_window(client, repo):
    response = client.get(
        "/api/v1/telemetry", params={"service": "order-api", "window_minutes": 30}
    )
    assert response.status_code == 200
    assert repo.calls == [("telemetry", (ServiceName("order-api"), 30))]


@pytest.mark.parametrize("path", ["/api/v1/forecasts", "/api/v1/replicas", "/api/v1/events"])
def test_endpoints_return_empty_list_when_no_data(client, path):
    response = client.get(path)
    assert response.status_code == 200
    assert response.json() == []


def test_forecasts_returns_latest_per_service(client, repo):
    repo.forecast_rows = [
        ForecastPoint(
            time=T0,
            service_name="order-api",
            cpu_forecast=88.5,
            cpu_confidence=0.91,
            horizon_seconds=900.0,
        )
    ]
    body = client.get("/api/v1/forecasts", params={"service": "order-api"}).json()
    assert body[0]["cpu_forecast"] == 88.5
    assert repo.calls == [("forecasts", ServiceName("order-api"))]


def test_replicas_returns_latest_per_service(client, repo):
    repo.replica_rows = [
        ReplicaState(time=T0, service_name="payment-gateway", active_replica_count=5)
    ]
    body = client.get("/api/v1/replicas").json()
    assert body == [
        {
            "time": "2026-07-19T12:00:00Z",
            "service_name": "payment-gateway",
            "active_replica_count": 5,
        }
    ]


def test_events_defaults(client, repo):
    client.get("/api/v1/events")
    assert repo.calls == [("events", EventQuery())]
    assert EventQuery() == EventQuery(None, None, 120, 50, 0)  # 2 h window, 50 per page


def test_events_passes_filters_and_pagination(client, repo):
    repo.event_rows = [
        ScalingEvent(
            time=T0,
            event_id="evt_1234_scale_out",
            target_service="order-api",
            scaling_action="SCALE_OUT",
            trigger_timestamp=T0.isoformat(),
            predicted_breach_time=T0.isoformat(),
            metric_context="RPS projected at 950",
            replicas_before=2,
            replicas_after=5,
            system_status="EXECUTED_SUCCESSFULLY",
        )
    ]
    response = client.get(
        "/api/v1/events",
        params={
            "service": "order-api",
            "status": "EXECUTED_SUCCESSFULLY",
            "limit": 10,
            "offset": 20,
        },
    )
    assert response.json()[0]["event_id"] == "evt_1234_scale_out"
    ((_, query),) = repo.calls
    assert (query.service, query.status, query.limit, query.offset) == (
        "order-api",
        "EXECUTED_SUCCESSFULLY",
        10,
        20,
    )


@pytest.mark.parametrize(
    ("path", "params"),
    [
        ("/api/v1/telemetry", {"service": "not-a-real-service"}),
        ("/api/v1/telemetry", {"window_minutes": 5000}),
        ("/api/v1/telemetry", {"window_minutes": 0}),
        ("/api/v1/forecasts", {"service": "not-a-real-service"}),
        ("/api/v1/replicas", {"service": "not-a-real-service"}),
        ("/api/v1/events", {"service": "not-a-real-service"}),
        ("/api/v1/events", {"status": "NOT_A_REAL_STATUS"}),
        ("/api/v1/events", {"window_minutes": 999_999}),
        ("/api/v1/events", {"limit": 0}),
        ("/api/v1/events", {"limit": 501}),
        ("/api/v1/events", {"offset": -1}),
    ],
)
def test_invalid_query_params_are_422_and_never_reach_the_repository(client, repo, path, params):
    # Validation at the boundary is also what keeps Flux injection out:
    # only enum members and range-checked ints reach the query builders.
    assert client.get(path, params=params).status_code == 422
    assert repo.calls == []


def test_openapi_documents_allowed_services(make_client):
    schema = make_client(FakeRepository()).get("/openapi.json").json()
    service_enum = schema["components"]["schemas"]["ServiceName"]["enum"]
    assert set(service_enum) == {"auth-service", "payment-gateway", "order-api"}


# --------------------------------------------------------------------------
# Operator controls
# --------------------------------------------------------------------------
def test_get_controls_returns_defaults_when_none_written(client):
    body = client.get("/api/v1/controls").json()
    assert body == {
        "alpha": DEFAULT_ALPHA,
        "auto_scaling": DEFAULT_AUTO_SCALING,
        "updated_at": "2026-07-19T12:00:00Z",
    }


def test_get_controls_merges_fields_written_at_different_times(client, repo):
    older, newer = T0, T0.replace(minute=30)
    repo.controls = [
        ControlsRow(time=newer, alpha=0.7),
        ControlsRow(time=older, auto_scaling=False),
    ]
    body = client.get("/api/v1/controls").json()
    assert body["alpha"] == 0.7
    assert body["auto_scaling"] is False
    assert body["updated_at"].startswith("2026-07-19T12:30")


def test_put_controls_writes_both_fields_and_echoes_them(client, repo):
    response = client.put("/api/v1/controls", json={"alpha": 0.5, "auto_scaling": False})
    assert response.status_code == 200
    assert response.json() == {
        "alpha": 0.5,
        "auto_scaling": False,
        "updated_at": "2026-07-19T12:00:00Z",
    }
    assert repo.written == [OperatorControls(alpha=0.5, auto_scaling=False, updated_at=T0)]


@pytest.mark.parametrize("body", [{"alpha": 1.5, "auto_scaling": True}, {"alpha": 0.5}])
def test_put_controls_rejects_invalid_bodies_without_writing(client, repo, body):
    assert client.put("/api/v1/controls", json=body).status_code == 422
    assert repo.written == []


# --------------------------------------------------------------------------
# API key auth
# --------------------------------------------------------------------------
PROTECTED = [
    ("GET", "/api/v1/telemetry"),
    ("GET", "/api/v1/forecasts"),
    ("GET", "/api/v1/replicas"),
    ("GET", "/api/v1/events"),
    ("GET", "/api/v1/controls"),
    ("PUT", "/api/v1/controls"),
]


def _call(c: TestClient, method: str, path: str):
    if method == "PUT":
        return c.put(path, json={"alpha": 0.5, "auto_scaling": True})
    return c.get(path)


@pytest.mark.parametrize(("method", "path"), PROTECTED)
@pytest.mark.parametrize("headers", [None, {API_KEY_HEADER: "not-the-real-key"}])
def test_protected_endpoints_reject_missing_or_wrong_key(repo, make_client, method, path, headers):
    assert _call(make_client(repo, headers=headers), method, path).status_code == 401
    assert repo.calls == [] and repo.written == []


def test_non_ascii_api_key_is_rejected_not_a_server_error(repo, make_client):
    # Regression: secrets.compare_digest raises TypeError on non-ASCII str,
    # which turned this header into a 500.
    c = make_client(repo, headers={API_KEY_HEADER: "caf\xe9".encode("latin-1")})
    assert c.get("/api/v1/controls").status_code == 401


def test_protected_endpoints_fail_closed_without_a_configured_key(repo, make_client):
    c = make_client(repo, headers={API_KEY_HEADER: ""}, api_key="")
    assert c.get("/api/v1/controls").status_code == 503


def test_app_refuses_to_start_without_an_api_key(repo, make_client):
    # Entering the client runs the lifespan.
    with pytest.raises(RuntimeError, match="API_KEY is not set"), make_client(repo, api_key=""):
        pass


def test_lifespan_closes_the_repository_on_shutdown(repo, make_client):
    with make_client(repo):
        assert not repo.closed
    assert repo.closed


# --------------------------------------------------------------------------
# Observability: request ids, metrics, access logs
# --------------------------------------------------------------------------
class _JsonCapture(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.setFormatter(JsonLogFormatter())
        self.lines: list[dict[str, Any]] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(json.loads(self.format(record)))


@pytest.fixture
def json_logs() -> Iterator[_JsonCapture]:
    handler = _JsonCapture()
    root = logging.getLogger()
    root.addHandler(handler)
    old_level = root.level
    root.setLevel(logging.INFO)
    yield handler
    root.removeHandler(handler)
    root.setLevel(old_level)


def test_every_response_carries_a_generated_request_id(client):
    request_id = client.get("/api/v1/replicas").headers["X-Request-ID"]
    assert re.fullmatch(r"[0-9a-f]{32}", request_id)


def test_a_well_formed_caller_request_id_is_propagated(client):
    response = client.get("/api/v1/replicas", headers={"X-Request-ID": "trace-42.abc"})
    assert response.headers["X-Request-ID"] == "trace-42.abc"


@pytest.mark.parametrize("bad", ["x" * 65, "evil value", "a;b", "line\tbreak"])
def test_malformed_caller_request_ids_are_replaced(client, bad):
    # Caller-controlled text must not flow into logs and headers verbatim.
    assert (
        client.get("/api/v1/replicas", headers={"X-Request-ID": bad}).headers["X-Request-ID"] != bad
    )


def test_logs_written_while_serving_a_request_carry_its_id(client, repo, json_logs):
    async def telemetry_with_log(service, window_minutes):
        logging.getLogger("aegis_api.repository").info("querying telemetry")
        return []

    repo.telemetry = telemetry_with_log
    response = client.get("/api/v1/telemetry?window_minutes=10", headers={"X-Request-ID": "req-1"})
    by_message = {line["message"]: line for line in json_logs.lines}
    assert by_message["querying telemetry"]["request_id"] == "req-1"
    access = by_message["request completed"]
    assert response.status_code == 200
    assert access["request_id"] == "req-1"
    assert (access["method"], access["path"], access["route"], access["status"]) == (
        "GET",
        "/api/v1/telemetry",
        "/api/v1/telemetry",
        200,
    )
    assert "window_minutes" not in json.dumps(access)  # query strings aren't logged


def test_health_probes_are_not_access_logged(client, json_logs):
    client.get("/api/v1/health")
    assert not [line for line in json_logs.lines if line["message"] == "request completed"]


def _requests_total(**labels: str) -> float:
    return REGISTRY.get_sample_value("aegis_http_requests_total", labels) or 0.0


def test_metrics_are_labelled_by_route_template_and_status(client, make_client, repo):
    ok = {"method": "GET", "route": "/api/v1/events", "status": "200"}
    denied = {"method": "GET", "route": "/api/v1/events", "status": "401"}
    missing = {"method": "GET", "route": "unmatched", "status": "404"}
    before = [_requests_total(**ok), _requests_total(**denied), _requests_total(**missing)]

    client.get("/api/v1/events?limit=5&offset=10")
    make_client(repo).get("/api/v1/events")  # no key
    client.get("/api/v1/no-such-thing/123")

    after = [_requests_total(**ok), _requests_total(**denied), _requests_total(**missing)]
    assert [a - b for a, b in zip(after, before, strict=True)] == [1, 1, 1]


def test_metrics_endpoint_is_open_and_in_prometheus_format(make_client, repo):
    response = make_client(repo).get("/metrics")  # no API key
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    assert "aegis_http_request_duration_seconds_bucket" in response.text
    assert "/metrics" not in make_client(repo).get("/openapi.json").json()["paths"]
