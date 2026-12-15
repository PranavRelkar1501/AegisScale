"""Tests for the Streamlit dashboard in app/ui.py.

Uses Streamlit's AppTest harness, which runs the real script headlessly.
The dashboard's HTTP session is replaced by FastAPI's TestClient around the
real API app with an in-memory repository, so each test runs the whole
path the dashboard depends on: ui.py -> api_client.py -> API routes,
schemas and auth -> repository. No network, no database.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import patch

import pytest
import requests
import streamlit as st
from api_fakes import FakeRepository, build_app
from conftest import REPO_ROOT
from fastapi.testclient import TestClient
from streamlit.testing.v1 import AppTest

from aegis_api.controls import ControlsRow
from aegis_api.schemas import ReplicaState, ScalingEvent, TelemetryPoint

UI_SCRIPT = str(REPO_ROOT / "app" / "ui.py")
T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


class _Down:
    """An HTTP session for an API that can't be reached."""

    def get(self, url: str, **_: Any) -> Any:
        raise requests.ConnectionError(f"cannot connect to {url}")

    patch = get


@pytest.fixture(autouse=True)
def _clear_streamlit_cache():
    # api() is st.cache_resource'd; don't leak a session between tests.
    st.cache_resource.clear()
    yield
    st.cache_resource.clear()


@pytest.fixture
def repo() -> FakeRepository:
    return FakeRepository()


@pytest.fixture
def http(repo: FakeRepository) -> Iterator[TestClient]:
    client = TestClient(build_app(repo, now=T0))
    yield client
    client.close()


@contextmanager
def dashboard(session: Any) -> Iterator[AppTest]:
    """The dashboard script, its API calls served by ``session``."""
    with patch("requests.Session", return_value=session):
        yield AppTest.from_file(UI_SCRIPT, default_timeout=30)


def _run(session: Any) -> AppTest:
    with dashboard(session) as at:
        at.run()
    assert not at.exception
    return at


# --------------------------------------------------------------------------
# Operator controls
# --------------------------------------------------------------------------
def test_opening_dashboard_does_not_write_controls(http, repo):
    # Regression: every new browser session used to write the widget
    # defaults (alpha=0.30, auto=True), clobbering values set via the API.
    repo.controls = [ControlsRow(time=T0, alpha=0.65, auto_scaling=False)]
    _run(http)
    assert repo.written == []


def test_widgets_are_seeded_from_stored_controls(http, repo):
    repo.controls = [ControlsRow(time=T0, alpha=0.65, auto_scaling=False)]
    at = _run(http)
    assert at.slider(key="alpha").value == pytest.approx(0.65)
    assert at.toggle(key="auto_scaling").value is False


def test_widgets_fall_back_to_defaults_when_nothing_stored(http, repo):
    at = _run(http)
    assert at.slider(key="alpha").value == pytest.approx(0.30)
    assert at.toggle(key="auto_scaling").value is True
    assert repo.written == []


def test_widgets_merge_fields_written_at_different_times(http, repo):
    # After per-field writes, the latest alpha and the latest auto_scaling
    # sit on different rows; the API merges them field by field.
    repo.controls = [
        ControlsRow(time=T0, auto_scaling=False),
        ControlsRow(time=T0 + timedelta(hours=1), alpha=0.55),
    ]
    at = _run(http)
    assert at.slider(key="alpha").value == pytest.approx(0.55)
    assert at.toggle(key="auto_scaling").value is False


def test_moving_the_slider_patches_only_alpha_once(http, repo):
    repo.controls = [ControlsRow(time=T0, alpha=0.65, auto_scaling=False)]
    with dashboard(http) as at:
        at.run()
        at.slider(key="alpha").set_value(0.9).run()
        at.run()  # an unrelated rerun must not write again
    assert not at.exception
    # Regression: writing both fields let a stale tab revert auto_scaling
    # after someone else changed it.
    assert repo.written == [ControlsRow(time=T0, alpha=0.9, auto_scaling=None)]


def test_flipping_the_toggle_patches_only_auto_scaling(http, repo):
    repo.controls = [ControlsRow(time=T0, alpha=0.65, auto_scaling=False)]
    with dashboard(http) as at:
        at.run()
        at.toggle(key="auto_scaling").set_value(True).run()
    assert not at.exception
    assert repo.written == [ControlsRow(time=T0, alpha=None, auto_scaling=True)]


# --------------------------------------------------------------------------
# Panels
# --------------------------------------------------------------------------
def test_panels_render_data_served_by_the_api(http, repo):
    repo.telemetry_rows = [
        TelemetryPoint(
            time=T0 + timedelta(seconds=s),
            service_name="order-api",
            cpu_percentage=40.0 + s,
            ram_percentage=50.0,
            requests_per_second=300.0,
        )
        for s in range(3)
    ]
    repo.replica_rows = [ReplicaState(time=T0, service_name="order-api", active_replica_count=5)]
    repo.event_rows = [
        ScalingEvent(
            time=T0,
            event_id="evt_flash_sale",
            target_service="order-api",
            scaling_action="SCALE_OUT",
            trigger_timestamp=T0.isoformat(),
            predicted_breach_time=T0.isoformat(),
            metric_context="RPS projected at 990, exceeding threshold 901",
            replicas_before=2,
            replicas_after=5,
            system_status="EXECUTED_SUCCESSFULLY",
        )
    ]
    at = _run(http)
    markdown = "\n".join(m.value for m in at.markdown)
    assert "🟩" * 5 in markdown  # replica card for order-api
    assert "evt_flash_sale" in markdown  # root-cause feed
    assert "Waiting for telemetry" not in "\n".join(i.value for i in at.info)
    assert not at.warning
    # The panels read through the API, filtered server side.
    assert ("telemetry", (None, 5)) in repo.calls
    statuses = {call[1].status for call in repo.calls if call[0] == "events"}
    assert {None, "PENDING_MOCK_SCALE_OUT"} <= statuses


def test_unreachable_api_degrades_instead_of_crashing():
    at = _run(_Down())
    # Defaults are shown, flagged as such, and each panel says why it's empty.
    assert at.slider(key="alpha").value == pytest.approx(0.30)
    assert any("default knobs" in c.value for c in at.sidebar.caption)
    assert any("Can't reach the AegisScale API" in w.value for w in at.warning)


def test_controls_are_seeded_once_the_api_comes_back(http, repo):
    repo.controls = [ControlsRow(time=T0, alpha=0.65, auto_scaling=False)]
    session = _Down()
    with dashboard(session) as at:
        at.run()
        assert at.slider(key="alpha").value == pytest.approx(0.30)
        # The cached client holds this session; bring "the API" back.
        session.get = http.get  # type: ignore[method-assign]
        at.run()
    assert not at.exception
    assert at.slider(key="alpha").value == pytest.approx(0.65)
    assert not any("default knobs" in c.value for c in at.sidebar.caption)


def test_a_failed_save_is_reported_to_the_operator(http, repo):
    with dashboard(http) as at:
        at.run()
        http.patch = _Down().patch  # type: ignore[method-assign]
        at.slider(key="alpha").set_value(0.9).run()
    assert not at.exception
    assert repo.written == []
    assert any("not saved" in t.value for t in at.toast)


# --------------------------------------------------------------------------
# Logging
# --------------------------------------------------------------------------
def test_dashboard_logs_are_valid_json_even_with_quotes(http):
    # Regression: the old %-format template broke on quotes in messages.
    with dashboard(http) as at:
        at.run()
        at.run()  # a rerun must not attach a second handler
    logger = logging.getLogger("dashboard")
    assert len(logger.handlers) == 1

    record = logger.makeRecord(
        "dashboard",
        logging.ERROR,
        __file__,
        1,
        'API request failed: unexpected token "}"\nat line 3',
        None,
        None,
    )
    parsed = json.loads(logger.handlers[0].format(record))
    assert parsed["message"] == 'API request failed: unexpected token "}"\nat line 3'
    assert parsed["level"] == "ERROR"
