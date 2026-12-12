"""Tests for the Streamlit dashboard in app/ui.py.

Uses Streamlit's AppTest harness, which runs the real script headlessly.
InfluxDBClient is replaced with an in-memory fake, so no database is needed.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from unittest.mock import patch

import pandas as pd
import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from conftest import REPO_ROOT

UI_SCRIPT = str(REPO_ROOT / "app" / "ui.py")


class _FakeInflux:
    """Answers operator_controls queries from ``stored``; everything else is empty.

    ``stored`` is one row (dict) or several pivoted rows (list of dicts, each
    with its own ``_time``), mirroring what last() |> pivot() returns.
    """

    def __init__(self, stored: dict[str, Any] | list[dict[str, Any]] | None) -> None:
        self.stored = stored
        self.writes: list[Any] = []

    # InfluxDBClient(url=..., token=..., ...) -> this instance
    def __call__(self, *args: Any, **kwargs: Any) -> "_FakeInflux":
        return self

    def query_api(self) -> "_FakeInflux":
        return self

    def write_api(self, *args: Any, **kwargs: Any) -> "_FakeInflux":
        return self

    def query_data_frame(self, flux: str) -> pd.DataFrame:
        if "operator_controls" in flux and self.stored is not None:
            if isinstance(self.stored, list):
                return pd.DataFrame(self.stored)
            return pd.DataFrame(
                [{"_time": datetime(2026, 12, 1, tzinfo=timezone.utc), **self.stored}]
            )
        return pd.DataFrame()

    def write(self, *, bucket: str, record: Any) -> None:
        self.writes.append(record)


@pytest.fixture(autouse=True)
def _clear_streamlit_cache():
    # influx_client() is st.cache_resource'd; don't leak a fake between tests.
    st.cache_resource.clear()
    yield
    st.cache_resource.clear()


def _run(fake: _FakeInflux) -> AppTest:
    with patch("influxdb_client.InfluxDBClient", fake):
        at = AppTest.from_file(UI_SCRIPT, default_timeout=30).run()
    assert not at.exception
    return at


def test_opening_dashboard_does_not_write_controls():
    # Regression: every new browser session used to write the widget
    # defaults (alpha=0.30, auto=True), clobbering values set via the API.
    fake = _FakeInflux(stored={"alpha": 0.65, "auto_scaling": False})
    _run(fake)
    assert fake.writes == []


def test_widgets_are_seeded_from_stored_controls():
    fake = _FakeInflux(stored={"alpha": 0.65, "auto_scaling": False})
    at = _run(fake)
    assert at.slider(key="alpha").value == pytest.approx(0.65)
    assert at.toggle(key="auto_scaling").value is False


def test_widgets_fall_back_to_defaults_when_nothing_stored():
    fake = _FakeInflux(stored=None)
    at = _run(fake)
    assert at.slider(key="alpha").value == pytest.approx(0.30)
    assert at.toggle(key="auto_scaling").value is True
    assert fake.writes == []


def test_moving_the_slider_writes_only_alpha_once():
    fake = _FakeInflux(stored={"alpha": 0.65, "auto_scaling": False})
    with patch("influxdb_client.InfluxDBClient", fake):
        at = AppTest.from_file(UI_SCRIPT, default_timeout=30).run()
        at.slider(key="alpha").set_value(0.9).run()
        at.run()  # an unrelated rerun must not write again
    assert not at.exception
    assert len(fake.writes) == 1
    line = fake.writes[0].to_line_protocol()
    assert "alpha=0.9" in line
    # Regression: writing both fields let a stale tab revert auto_scaling
    # after someone else changed it.
    assert "auto_scaling" not in line


def test_flipping_the_toggle_writes_only_auto_scaling():
    fake = _FakeInflux(stored={"alpha": 0.65, "auto_scaling": False})
    with patch("influxdb_client.InfluxDBClient", fake):
        at = AppTest.from_file(UI_SCRIPT, default_timeout=30).run()
        at.toggle(key="auto_scaling").set_value(True).run()
    assert not at.exception
    assert len(fake.writes) == 1
    line = fake.writes[0].to_line_protocol()
    assert "auto_scaling=true" in line
    assert "alpha" not in line


def test_widgets_merge_fields_written_at_different_times():
    # After per-field writes, last() |> pivot() returns one row per field.
    fake = _FakeInflux(
        stored=[
            {"_time": datetime(2026, 12, 1, 10, tzinfo=timezone.utc),
             "alpha": None, "auto_scaling": False},
            {"_time": datetime(2026, 12, 1, 11, tzinfo=timezone.utc),
             "alpha": 0.55, "auto_scaling": None},
        ]
    )
    at = _run(fake)
    assert at.slider(key="alpha").value == pytest.approx(0.55)
    assert at.toggle(key="auto_scaling").value is False


def test_dashboard_logs_are_valid_json_even_with_quotes():
    # Regression: the old %-format template broke on quotes in messages.
    import json
    import logging

    fake = _FakeInflux(stored=None)
    with patch("influxdb_client.InfluxDBClient", fake):
        at = AppTest.from_file(UI_SCRIPT, default_timeout=30).run()
        at.run()  # a rerun must not attach a second handler
    logger = logging.getLogger("dashboard")
    assert len(logger.handlers) == 1

    record = logger.makeRecord(
        "dashboard", logging.ERROR, __file__, 1,
        'Flux query failed: unexpected token "}"\nat line 3', None, None,
    )
    parsed = json.loads(logger.handlers[0].format(record))
    assert parsed["message"] == 'Flux query failed: unexpected token "}"\nat line 3'
    assert parsed["level"] == "ERROR"
