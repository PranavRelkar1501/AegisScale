"""The dashboard's API client (app/api_client.py).

The client talks to the real API app (routes, schemas, auth) around an
in-memory repository, through FastAPI's TestClient, so these are contract
tests: if the API's shapes change, the dashboard's side fails here.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import pandas as pd
import pytest
import requests
from api_fakes import KEY, FakeRepository, build_app
from fastapi.testclient import TestClient

from aegis_api.controls import ControlsRow
from aegis_api.repository import EventQuery
from aegis_api.schemas import EventStatus, ScalingEvent, TelemetryPoint
from api_client import ApiClient

T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


@pytest.fixture
def repo() -> FakeRepository:
    return FakeRepository()


@pytest.fixture
def http(repo: FakeRepository) -> Iterator[TestClient]:
    client = TestClient(build_app(repo, now=T0))
    yield client
    client.close()


@pytest.fixture
def client(http: TestClient) -> ApiClient:
    # Trailing slash on purpose: the client must not build "//api/v1".
    return ApiClient("http://testserver/", KEY, session=http)


class _ListHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.WARNING)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@pytest.fixture
def warnings_logged() -> Iterator[list[logging.LogRecord]]:
    # The dashboard logger doesn't propagate once ui.py has configured it,
    # so capture on it directly.
    logger, handler = logging.getLogger("dashboard"), _ListHandler()
    logger.addHandler(handler)
    yield handler.records
    logger.removeHandler(handler)


def _event(event_id: str, status: str) -> ScalingEvent:
    return ScalingEvent(
        time=T0,
        event_id=event_id,
        target_service="order-api",
        scaling_action="SCALE_OUT",
        trigger_timestamp=T0.isoformat(),
        predicted_breach_time=T0.isoformat(),
        metric_context="RPS projected at 990",
        replicas_before=2,
        replicas_after=5,
        system_status=status,
    )


def test_telemetry_is_a_frame_with_utc_times(client, repo):
    repo.telemetry_rows = [
        TelemetryPoint(
            time=T0,
            service_name="order-api",
            cpu_percentage=40.0,
            ram_percentage=50.0,
            requests_per_second=300.0,
        )
    ]
    frame = client.telemetry(window_minutes=5)
    assert frame is not None
    assert list(frame["service_name"]) == ["order-api"]
    assert frame["time"].iloc[0] == pd.Timestamp(T0)
    assert str(frame["time"].dt.tz) == "UTC"
    assert repo.calls == [("telemetry", (None, 5))]


def test_no_data_is_an_empty_frame_not_a_failure(client):
    frame = client.replicas()
    assert frame is not None and frame.empty


def test_events_are_filtered_by_the_api(client, repo):
    repo.event_rows = [_event("evt_1", "PENDING_MOCK_SCALE_OUT")]
    frame = client.events(window_minutes=1, limit=7, status="PENDING_MOCK_SCALE_OUT")
    assert frame is not None and list(frame["event_id"]) == ["evt_1"]
    assert repo.calls == [
        (
            "events",
            EventQuery(status=EventStatus("PENDING_MOCK_SCALE_OUT"), window_minutes=1, limit=7),
        )
    ]


def test_controls_reads_what_the_api_merges(client, repo):
    repo.controls = [
        ControlsRow(time=T0.replace(hour=9), alpha=0.55),
        ControlsRow(time=T0.replace(hour=8), auto_scaling=False),
    ]
    assert client.controls() == (0.55, False)


def test_update_controls_patches_only_the_given_knob(client, repo):
    repo.controls = [ControlsRow(time=T0.replace(hour=9), alpha=0.3, auto_scaling=False)]
    assert client.update_controls(alpha=0.7) == (0.7, False)
    assert repo.written == [ControlsRow(time=T0, alpha=0.7, auto_scaling=None)]


def test_update_controls_with_nothing_to_change_writes_nothing(client, repo):
    assert client.update_controls() == (0.30, True)
    assert repo.written == []


def test_wrong_key_is_reported_as_unavailable_without_leaking_the_key(http, repo, warnings_logged):
    client = ApiClient("http://testserver", "not-the-key", session=http)
    assert client.telemetry() is None
    assert client.update_controls(alpha=0.9) is None
    assert repo.calls == [] and repo.written == []
    assert [r.path for r in warnings_logged] == ["/telemetry", "/controls"]  # type: ignore[attr-defined]
    assert all("401" in r.error for r in warnings_logged)  # type: ignore[attr-defined]
    assert not any("not-the-key" in r.getMessage() + r.error for r in warnings_logged)  # type: ignore[attr-defined]


def test_unreachable_api_returns_none_instead_of_raising(warnings_logged):
    class _Down:
        def get(self, url: str, **_: Any) -> Any:
            raise requests.ConnectionError(f"cannot connect to {url}")

        patch = get

    client = ApiClient("http://api:8000", KEY, session=_Down())
    assert client.forecasts() is None
    assert client.controls() is None
    assert client.update_controls(auto_scaling=False) is None
    assert len(warnings_logged) == 3


def test_unexpected_payload_is_unavailable_not_a_crash():
    class _Response:
        def raise_for_status(self) -> None:
            pass

        def json(self) -> Any:
            return {"detail": "not a list"}

    class _Odd:
        def get(self, url: str, **_: Any) -> _Response:
            return _Response()

        patch = get

    client = ApiClient("http://api:8000", KEY, session=_Odd())
    assert client.telemetry() is None
    assert client.controls() is None


def test_requests_carry_the_key_and_identify_the_dashboard():
    seen: list[dict[str, Any]] = []

    class _Recorder:
        def get(self, url: str, **kwargs: Any) -> Any:
            seen.append({"url": url, **kwargs})
            raise requests.Timeout("slow")

        patch = get

    ApiClient("http://api:8000/", "k3y", timeout_s=2.5, session=_Recorder()).forecasts()
    (call,) = seen
    assert call["url"] == "http://api:8000/api/v1/forecasts"
    assert call["headers"]["X-API-Key"] == "k3y"
    assert call["headers"]["User-Agent"] == "aegis-dashboard"
    assert call["timeout"] == 2.5
