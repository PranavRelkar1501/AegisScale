"""An in-memory Repository and API settings, shared by the API and dashboard tests.

The dashboard tests run the real API app around this fake, so the
dashboard's client is checked against the actual routes and schemas.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from fastapi import FastAPI
from pydantic import SecretStr

from aegis_api.app import create_app
from aegis_api.controls import ControlsRow
from aegis_api.dependencies import get_now
from aegis_api.repository import EventQuery
from aegis_api.schemas import ForecastPoint, ReplicaState, ScalingEvent, TelemetryPoint
from common.settings import ApiSettings

KEY = "test-api-key"


class FakeRepository:
    def __init__(self) -> None:
        self.healthy = True
        self.telemetry_rows: list[TelemetryPoint] = []
        self.forecast_rows: list[ForecastPoint] = []
        self.replica_rows: list[ReplicaState] = []
        self.event_rows: list[ScalingEvent] = []
        self.controls: list[ControlsRow] = []
        self.calls: list[tuple[str, Any]] = []
        self.written: list[ControlsRow] = []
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

    async def write_controls(self, *, at, alpha=None, auto_scaling=None) -> None:
        self.written.append(ControlsRow(time=at, alpha=alpha, auto_scaling=auto_scaling))

    async def close(self) -> None:
        self.closed = True


def api_settings(api_key: str = KEY) -> ApiSettings:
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


def build_app(repo: FakeRepository, *, now: datetime, api_key: str = KEY) -> FastAPI:
    """The real API app around ``repo``, with a fixed request clock."""
    app = create_app(api_settings(api_key), repository=repo)
    app.dependency_overrides[get_now] = lambda: now
    return app
