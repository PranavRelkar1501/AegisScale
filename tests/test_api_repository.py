"""Data-access tests: Flux query shapes, row mapping and controls merging.

Each Flux assertion pins a bug that was fixed earlier; they run as pure
functions, without HTTP or InfluxDB.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any

import pytest

from aegis_api.controls import ControlsRow, merge_controls
from aegis_api.repository import (
    EventQuery,
    InfluxRepository,
    controls_flux,
    events_flux,
    forecasts_flux,
    replicas_flux,
    rows_from_tables,
    telemetry_flux,
)
from aegis_api.schemas import EventStatus, OperatorControls, ServiceName
from common.constants import ALPHA_MAX, DEFAULT_ALPHA, DEFAULT_AUTO_SCALING

NOW = datetime(2026, 12, 15, 12, tzinfo=UTC)
ORDER_API = ServiceName("order-api")


# --------------------------------------------------------------------------
# Flux builders
# --------------------------------------------------------------------------
def test_telemetry_flux_window_and_service_filter():
    flux = telemetry_flux("raw", ORDER_API, 30)
    assert 'from(bucket: "raw")' in flux
    assert "range(start: -30m)" in flux
    assert 'r._measurement == "telemetry"' in flux
    assert 'r.service_name == "order-api"' in flux


def test_no_service_means_no_filter():
    assert "service_name ==" not in telemetry_flux("raw", None, 5)


@pytest.mark.parametrize(
    ("build", "measurement"),
    [(forecasts_flux, "forecast"), (replicas_flux, "replica_state")],
)
def test_latest_per_service_queries_use_last_on_time_after_pivot(build, measurement):
    flux = build("b", ORDER_API)
    assert f'r._measurement == "{measurement}"' in flux
    # last() defaults to _value, which pivot() removes: "no column _value
    # exists" at runtime. Regression guard.
    assert 'last(column: "_time")' in flux
    assert flux.index("pivot(") < flux.index("last(")


def test_events_flux_groups_before_sort_and_limit():
    flux = events_flux("events", EventQuery(limit=10, offset=20))
    # Without group(), limit=N returns N rows *per (service, action) table*.
    assert "|> group()" in flux
    assert flux.index("|> group()") < flux.index("|> sort(") < flux.index("|> limit(")
    assert "limit(n: 10, offset: 20)" in flux
    assert "range(start: -120m)" in flux


def test_events_flux_filters_status_after_pivot_and_service_before():
    flux = events_flux(
        "events", EventQuery(service=ORDER_API, status=EventStatus("EXECUTED_SUCCESSFULLY"))
    )
    assert 'r.target_service == "order-api"' in flux
    assert 'r.system_status == "EXECUTED_SUCCESSFULLY"' in flux
    # target_service is a tag (exists pre-pivot); system_status is a field
    # and only becomes a column after pivot().
    assert flux.index("target_service") < flux.index("pivot(") < flux.index("system_status")


def test_controls_flux_reads_last_value_per_field():
    flux = controls_flux("events")
    assert 'r._measurement == "operator_controls"' in flux
    assert flux.index("last()") < flux.index("pivot(")


# --------------------------------------------------------------------------
# Row mapping
# --------------------------------------------------------------------------
class _Record:
    def __init__(self, **values: Any) -> None:
        self.values = values


class _Table:
    def __init__(self, *records: _Record) -> None:
        self.records = list(records)


def test_rows_from_tables_drops_flux_internals_and_renames_time():
    tables = [
        _Table(
            _Record(
                result="_result",
                table=0,
                _start=1,
                _stop=2,
                _measurement="m",
                _time=NOW,
                service_name="order-api",
                active_replica_count=4,
            )
        )
    ]
    assert rows_from_tables(tables) == [
        {"time": NOW, "service_name": "order-api", "active_replica_count": 4}
    ]


def test_influx_repository_maps_rows_to_models_and_writes_controls():
    written: list[tuple[str, str]] = []

    class _Client:
        def query_api(self):
            return self

        def write_api(self, **_: Any):
            return self

        def query(self, flux: str):
            return [_Table(_Record(_time=NOW, service_name="order-api", active_replica_count=4))]

        def write(self, *, bucket: str, record: Any) -> None:
            written.append((bucket, record.to_line_protocol()))

    repo = InfluxRepository(_Client(), raw_bucket="raw", events_bucket="events")  # type: ignore[arg-type]

    async def scenario():
        replicas = await repo.latest_replicas(None)
        await repo.write_controls(at=NOW, alpha=0.4, auto_scaling=True)
        await repo.write_controls(at=NOW, auto_scaling=False)
        await repo.write_controls(at=NOW)  # nothing given: nothing written
        return replicas

    replicas = asyncio.run(scenario())
    assert replicas[0].active_replica_count == 4
    assert [bucket for bucket, _ in written] == ["events", "events"]
    both, toggle_only = (line for _, line in written)
    assert both.startswith("operator_controls alpha=0.4,auto_scaling=true ")
    assert toggle_only.startswith("operator_controls auto_scaling=false ")


def test_ping_failure_reports_unhealthy_instead_of_raising():
    class _Client:
        def query_api(self):
            return self

        def write_api(self, **_: Any):
            return self

        def ping(self) -> bool:
            raise ConnectionError("down")

    repo = InfluxRepository(_Client(), raw_bucket="r", events_bucket="e")  # type: ignore[arg-type]
    assert asyncio.run(repo.ping()) is False


# --------------------------------------------------------------------------
# Controls merge
# --------------------------------------------------------------------------
def test_merge_defaults_when_nothing_stored():
    assert merge_controls([], now=NOW) == OperatorControls(
        alpha=DEFAULT_ALPHA, auto_scaling=DEFAULT_AUTO_SCALING, updated_at=NOW
    )


def test_merge_takes_newest_value_per_field_regardless_of_row_order():
    older, newer = NOW.replace(hour=10), NOW.replace(hour=11)
    rows = [
        ControlsRow(time=newer, alpha=0.7),
        ControlsRow(time=older, alpha=0.2, auto_scaling=False),
    ]
    merged = merge_controls(rows, now=NOW)
    assert (merged.alpha, merged.auto_scaling, merged.updated_at) == (0.7, False, newer)


def test_merge_falls_back_per_field_when_one_is_missing():
    # Regression: a row with only one field raised KeyError -> 500.
    merged = merge_controls([ControlsRow(time=NOW, alpha=0.45)], now=NOW)
    assert merged.alpha == 0.45 and merged.auto_scaling == DEFAULT_AUTO_SCALING


def test_merge_clamps_out_of_range_alpha_like_the_daemon():
    assert merge_controls([ControlsRow(time=NOW, alpha=7.0)], now=NOW).alpha == ALPHA_MAX
