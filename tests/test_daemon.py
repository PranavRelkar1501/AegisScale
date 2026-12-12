"""Tests for PredictorDaemon's async lifecycle (daemon/predictor.py).

Kafka and InfluxDB are replaced with in-memory fakes, so these run without
any infrastructure.
"""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from typing import Any

import pytest

import predictor


_STATUSES = (
    "PENDING_MOCK_SCALE_OUT",
    "EXECUTED_SUCCESSFULLY",
    "PENDING_MANUAL_APPROVAL",
    "ANOMALY_LOGGED",
)


class _SilentConsumer:
    """A Kafka consumer whose topic never delivers a message (e.g. streamer down)."""

    def __init__(self) -> None:
        self.stopped = False

    def __aiter__(self) -> "_SilentConsumer":
        return self

    async def __anext__(self) -> Any:
        await asyncio.Event().wait()  # blocks forever

    async def stop(self) -> None:
        self.stopped = True


class _CrashingConsumer(_SilentConsumer):
    async def __anext__(self) -> Any:
        raise RuntimeError("broker connection lost")


class _FakeInflux:
    def __init__(self) -> None:
        self.lines: list[str] = []
        self.closed = False

    def write_api(self, *args: Any, **kwargs: Any) -> "_FakeInflux":
        return self

    def query_api(self) -> "_FakeInflux":
        return self

    def query(self, flux: str) -> list[Any]:
        return []

    def write(self, *, bucket: str, record: Any) -> None:
        records = record if isinstance(record, list) else [record]
        self.lines.extend(r.to_line_protocol() for r in records)

    def close(self) -> None:
        self.closed = True

    def statuses(self) -> list[str]:
        return [
            status
            for line in self.lines
            for status in _STATUSES
            if f'system_status="{status}"' in line
        ]


def _rps_breach() -> predictor.Forecast:
    return predictor.Forecast(
        metric="rps", current_value=600.0, predicted_value=1400.0,
        confidence=0.97, slope_per_s=1.0,
    )


# --------------------------------------------------------------------------
# Shutdown
# --------------------------------------------------------------------------
def test_run_stops_promptly_when_no_messages_arrive():
    # Regression: run() used to wait for ingest_loop to notice the stop
    # flag, which only happens when the next message arrives. With no
    # traffic it hung until Docker's SIGKILL.
    async def scenario() -> tuple[float, _SilentConsumer, _FakeInflux]:
        consumer, influx = _SilentConsumer(), _FakeInflux()
        daemon = predictor.PredictorDaemon(consumer, influx)  # type: ignore[arg-type]
        run_task = asyncio.create_task(daemon.run())
        await asyncio.sleep(0.05)
        started = time.monotonic()
        daemon.request_stop()
        await asyncio.wait_for(run_task, timeout=2.0)
        return time.monotonic() - started, consumer, influx

    elapsed, consumer, influx = asyncio.run(scenario())
    assert elapsed < 1.0
    assert consumer.stopped
    assert influx.closed


def test_run_reraises_a_crashed_loop_and_still_cleans_up():
    # The process must exit non-zero so `restart: unless-stopped` restarts it.
    consumer, influx = _CrashingConsumer(), _FakeInflux()

    async def scenario() -> None:
        daemon = predictor.PredictorDaemon(consumer, influx)  # type: ignore[arg-type]
        await asyncio.wait_for(daemon.run(), timeout=2.0)

    with pytest.raises(RuntimeError, match="broker connection lost"):
        asyncio.run(scenario())
    assert consumer.stopped
    assert influx.closed


# --------------------------------------------------------------------------
# Scale-out confirmation
# --------------------------------------------------------------------------
def test_scale_out_confirmation_does_not_block_the_caller(monkeypatch):
    # Regression: the mock actuation delay was awaited inline, stalling the
    # prediction loop (forecasts for every service) for the whole delay.
    monkeypatch.setattr(predictor, "MOCK_ACTUATION_DELAY_S", 0.3)

    async def scenario() -> tuple[float, list[str], list[str]]:
        influx = _FakeInflux()
        daemon = predictor.PredictorDaemon(_SilentConsumer(), influx)  # type: ignore[arg-type]
        started = time.monotonic()
        await daemon._emit_scaling_event("order-api", _rps_breach())
        elapsed = time.monotonic() - started
        before_confirm = influx.statuses()
        await asyncio.sleep(0.5)
        return elapsed, before_confirm, influx.statuses()

    elapsed, before_confirm, after_confirm = asyncio.run(scenario())
    assert elapsed < 0.2
    assert before_confirm == ["PENDING_MOCK_SCALE_OUT"]
    assert after_confirm == ["PENDING_MOCK_SCALE_OUT", "EXECUTED_SUCCESSFULLY"]


def test_shutdown_waits_for_in_flight_confirmations(monkeypatch):
    # Stopping mid-actuation must not drop the EXECUTED record.
    monkeypatch.setattr(predictor, "MOCK_ACTUATION_DELAY_S", 0.3)

    async def scenario() -> _FakeInflux:
        influx = _FakeInflux()
        daemon = predictor.PredictorDaemon(_SilentConsumer(), influx)  # type: ignore[arg-type]
        run_task = asyncio.create_task(daemon.run())
        await daemon._emit_scaling_event("order-api", _rps_breach())
        daemon.request_stop()
        await asyncio.wait_for(run_task, timeout=2.0)
        return influx

    influx = asyncio.run(scenario())
    assert "EXECUTED_SUCCESSFULLY" in influx.statuses()
    assert influx.closed


def test_manual_mode_logs_without_scaling_or_confirming(monkeypatch):
    monkeypatch.setattr(predictor, "MOCK_ACTUATION_DELAY_S", 0.05)

    async def scenario() -> tuple[_FakeInflux, dict[str, int]]:
        influx = _FakeInflux()
        daemon = predictor.PredictorDaemon(_SilentConsumer(), influx)  # type: ignore[arg-type]
        daemon.controls.auto_scaling = False
        await daemon._emit_scaling_event("order-api", _rps_breach())
        await asyncio.sleep(0.15)
        return influx, await daemon.registry.snapshot()

    influx, replicas = asyncio.run(scenario())
    assert influx.statuses() == ["PENDING_MANUAL_APPROVAL"]
    assert replicas["order-api"] == predictor.MIN_REPLICAS


# --------------------------------------------------------------------------
# Operator controls
# --------------------------------------------------------------------------
class _Record:
    def __init__(self, time_: datetime, **values: Any) -> None:
        self._time, self.values = time_, values

    def get_time(self) -> datetime:
        return self._time


class _Table:
    def __init__(self, *records: _Record) -> None:
        self.records = list(records)


def test_refresh_controls_merges_fields_written_at_different_times():
    newer = datetime(2026, 12, 1, 11, tzinfo=timezone.utc)
    older = datetime(2026, 12, 1, 10, tzinfo=timezone.utc)

    class _Influx(_FakeInflux):
        def query(self, flux: str) -> list[Any]:
            # Newest row first: updated_at must still end up as the max.
            return [_Table(
                _Record(newer, alpha=0.6, auto_scaling=None),
                _Record(older, alpha=None, auto_scaling=False),
            )]

    async def scenario() -> predictor.OperatorControls:
        daemon = predictor.PredictorDaemon(_SilentConsumer(), _Influx())  # type: ignore[arg-type]
        daemon.controls.updated_at = datetime(2026, 1, 1, tzinfo=timezone.utc)
        await daemon.refresh_controls()
        return daemon.controls

    controls = asyncio.run(scenario())
    assert controls.alpha == pytest.approx(0.6)
    assert controls.auto_scaling is False
    assert controls.updated_at == newer
