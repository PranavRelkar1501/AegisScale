"""Tests for the engine's orchestration (daemon/autoscaler/service.py).

The ports are replaced with in-memory fakes, so these run without Kafka or
InfluxDB, and assert on domain objects rather than on line protocol.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Mapping
from datetime import datetime
from typing import Any

import pytest

from autoscaler.domain import (
    Action,
    ControlsUpdate,
    Forecast,
    Metric,
    Sample,
    ScalingEvent,
    TelemetryReading,
)
from autoscaler.service import EngineConfig, PredictorDaemon
from common.constants import (
    SERVICES,
    STATUS_ANOMALY_LOGGED,
    STATUS_EXECUTED,
    STATUS_PENDING_MANUAL,
    STATUS_PENDING_SCALE_OUT,
)


# --------------------------------------------------------------------------
# Fakes for the ports
# --------------------------------------------------------------------------
class SilentSource:
    """A topic that never delivers a message (e.g. the streamer is down)."""

    def __init__(self) -> None:
        self.stopped = False

    async def __aiter__(self) -> AsyncIterator[TelemetryReading]:
        await asyncio.Event().wait()  # blocks forever
        yield  # pragma: no cover  (makes this an async generator)

    async def stop(self) -> None:
        self.stopped = True


class CrashingSource(SilentSource):
    async def __aiter__(self) -> AsyncIterator[TelemetryReading]:
        raise RuntimeError("broker connection lost")
        yield  # pragma: no cover


class ListSource(SilentSource):
    def __init__(self, readings: list[TelemetryReading]) -> None:
        super().__init__()
        self._readings = readings

    async def __aiter__(self) -> AsyncIterator[TelemetryReading]:
        for reading in self._readings:
            yield reading


class MemoryStore:
    def __init__(self, controls: list[ControlsUpdate] | None = None) -> None:
        self.readings: list[TelemetryReading] = []
        self.forecasts: list[tuple[str, Mapping[Metric, Forecast]]] = []
        self.events: list[ScalingEvent] = []
        self.replica_states: list[Mapping[str, int]] = []
        self.controls = controls or []
        self.closed = False

    async def write_reading(self, reading: TelemetryReading) -> None:
        self.readings.append(reading)

    async def write_forecasts(
        self, service: str, forecasts: Mapping[Metric, Forecast], *, horizon_s: float, at: datetime
    ) -> None:
        self.forecasts.append((service, dict(forecasts)))

    async def write_event(self, event: ScalingEvent) -> None:
        self.events.append(event)

    async def write_replica_state(self, counts: Mapping[str, int], at: datetime) -> None:
        self.replica_states.append(dict(counts))

    async def read_controls(self) -> list[ControlsUpdate]:
        return self.controls

    async def close(self) -> None:
        self.closed = True

    def statuses(self) -> list[str]:
        return [e.status for e in self.events]


class FailingStore(MemoryStore):
    async def write_reading(self, reading: TelemetryReading) -> None:
        raise ConnectionError("influx down")

    async def read_controls(self) -> list[ControlsUpdate]:
        raise ConnectionError("influx down")


def make_daemon(source: Any = None, store: Any = None, **config: Any) -> PredictorDaemon:
    return PredictorDaemon(
        source or SilentSource(),
        store or MemoryStore(),
        services=SERVICES,
        config=EngineConfig(**config),
    )


def rps_breach() -> Forecast:
    return Forecast(
        metric="rps", current_value=600.0, predicted_value=1400.0, confidence=0.97, slope_per_s=1.0
    )


# --------------------------------------------------------------------------
# Shutdown
# --------------------------------------------------------------------------
def test_run_stops_promptly_when_no_messages_arrive():
    # Regression: run() used to wait for ingest_loop to notice the stop
    # flag, which only happens when the next message arrives. With no
    # traffic it hung until Docker's SIGKILL.
    source, store = SilentSource(), MemoryStore()

    async def scenario() -> float:
        daemon = make_daemon(source, store)
        run_task = asyncio.create_task(daemon.run())
        await asyncio.sleep(0.05)
        started = time.monotonic()
        daemon.request_stop()
        await asyncio.wait_for(run_task, timeout=2.0)
        return time.monotonic() - started

    assert asyncio.run(scenario()) < 1.0
    assert source.stopped and store.closed


def test_run_reraises_a_crashed_loop_and_still_cleans_up():
    # The process must exit non-zero so `restart: unless-stopped` restarts it.
    source, store = CrashingSource(), MemoryStore()

    with pytest.raises(RuntimeError, match="broker connection lost"):
        asyncio.run(asyncio.wait_for(make_daemon(source, store).run(), timeout=2.0))
    assert source.stopped and store.closed


# --------------------------------------------------------------------------
# Scale-out confirmation
# --------------------------------------------------------------------------
def test_scale_out_confirmation_does_not_block_the_caller():
    # Regression: the mock actuation delay was awaited inline, stalling the
    # prediction loop (forecasts for every service) for the whole delay.
    store = MemoryStore()

    async def scenario() -> tuple[float, list[str]]:
        daemon = make_daemon(store=store, actuation_delay_s=0.3)
        started = time.monotonic()
        await daemon.handle_breach("order-api", rps_breach())
        elapsed = time.monotonic() - started
        before_confirm = store.statuses()
        await asyncio.sleep(0.5)
        return elapsed, before_confirm

    elapsed, before_confirm = asyncio.run(scenario())
    assert elapsed < 0.2
    assert before_confirm == [STATUS_PENDING_SCALE_OUT]
    assert store.statuses() == [STATUS_PENDING_SCALE_OUT, STATUS_EXECUTED]
    pending, executed = store.events
    assert pending.event_id == executed.event_id  # the join key the dashboard uses
    assert (executed.replicas_before, executed.replicas_after) == (2, 5)


def test_shutdown_waits_for_in_flight_confirmations():
    # Stopping mid-actuation must not drop the EXECUTED record.
    store = MemoryStore()

    async def scenario() -> None:
        daemon = make_daemon(store=store, actuation_delay_s=0.3)
        run_task = asyncio.create_task(daemon.run())
        await daemon.handle_breach("order-api", rps_breach())
        daemon.request_stop()
        await asyncio.wait_for(run_task, timeout=2.0)

    asyncio.run(scenario())
    assert STATUS_EXECUTED in store.statuses()
    assert store.closed


def test_manual_mode_logs_without_scaling_or_confirming():
    store = MemoryStore()

    async def scenario() -> dict[str, int]:
        daemon = make_daemon(store=store, actuation_delay_s=0.05)
        daemon.controls.auto_scaling = False
        await daemon.handle_breach("order-api", rps_breach())
        await asyncio.sleep(0.15)
        return await daemon.registry.snapshot()

    replicas = asyncio.run(scenario())
    assert store.statuses() == [STATUS_PENDING_MANUAL]
    assert replicas["order-api"] == 2


# --------------------------------------------------------------------------
# End to end through the engine (fakes at the edges only)
# --------------------------------------------------------------------------
def _ramp(
    service: str, *, n: int = 30, cpu0: float = 40.0, cpu_slope: float = 1.0, ram: float = 50.0
) -> list[TelemetryReading]:
    return [
        TelemetryReading(
            service=service,
            sample=Sample(ts=1_000.0 + t, cpu=cpu0 + cpu_slope * t, ram=ram + 0.001 * t, rps=100.0),
            current_replicas=2,
        )
        for t in range(n)
    ]


def test_cpu_ramp_flows_from_telemetry_to_a_scale_out():
    store = MemoryStore()
    source = ListSource(_ramp("order-api"))

    async def scenario() -> dict[str, int]:
        daemon = make_daemon(source, store, actuation_delay_s=0.0)
        await daemon.ingest_loop()
        await daemon.predict_once()
        await asyncio.sleep(0.05)  # let the confirmation land
        return await daemon.registry.snapshot()

    replicas = asyncio.run(scenario())
    assert len(store.readings) == 30
    assert store.forecasts[0][0] == "order-api"
    assert [(e.action, e.status) for e in store.events] == [
        (Action.SCALE_OUT, STATUS_PENDING_SCALE_OUT),
        (Action.SCALE_OUT, STATUS_EXECUTED),
    ]
    assert replicas["order-api"] == 5
    assert store.replica_states[-1]["order-api"] == 5


def test_cooldown_suppresses_a_second_alert_for_the_same_service():
    store = MemoryStore()

    async def scenario() -> None:
        daemon = make_daemon(ListSource(_ramp("order-api")), store, actuation_delay_s=0.0)
        await daemon.ingest_loop()
        await daemon.predict_once()
        await daemon.predict_once()
        await asyncio.sleep(0.05)

    asyncio.run(scenario())
    assert store.statuses().count(STATUS_PENDING_SCALE_OUT) == 1


def test_memory_leak_alerts_without_scaling():
    store = MemoryStore()
    readings = [
        TelemetryReading(
            service="auth-service",
            sample=Sample(ts=1_000.0 + t, cpu=30.0 + 0.001 * t, ram=60.0 + 0.5 * t, rps=100.0),
            current_replicas=2,
        )
        for t in range(30)
    ]

    async def scenario() -> dict[str, int]:
        daemon = make_daemon(ListSource(readings), store)
        await daemon.ingest_loop()
        await daemon.predict_once()
        return await daemon.registry.snapshot()

    replicas = asyncio.run(scenario())
    assert [(e.action, e.status) for e in store.events] == [
        (Action.ALERT_MEMORY_PRESSURE, STATUS_ANOMALY_LOGGED)
    ]
    assert replicas["auth-service"] == 2


# --------------------------------------------------------------------------
# Failure containment
# --------------------------------------------------------------------------
def test_store_failures_do_not_stop_ingest_or_lose_controls():
    store = FailingStore()

    async def scenario() -> PredictorDaemon:
        daemon = make_daemon(ListSource(_ramp("order-api", n=5)), store)
        daemon.controls.alpha = 0.7
        await daemon.ingest_loop()  # every write fails, loop must survive
        await daemon.refresh_controls()  # read fails, keep previous values
        return daemon

    daemon = asyncio.run(scenario())
    assert len(daemon.windows["order-api"]) == 5
    assert daemon.controls.alpha == pytest.approx(0.7)


def test_refresh_controls_applies_stored_updates():
    store = MemoryStore(controls=[ControlsUpdate(at=None, alpha=0.6, auto_scaling=False)])

    async def scenario() -> PredictorDaemon:
        daemon = make_daemon(store=store)
        await daemon.refresh_controls()
        return daemon

    daemon = asyncio.run(scenario())
    assert daemon.controls.alpha == pytest.approx(0.6)
    assert daemon.controls.auto_scaling is False


def test_telemetry_for_unknown_services_is_stored_but_not_modelled():
    store = MemoryStore()

    async def scenario() -> PredictorDaemon:
        daemon = make_daemon(ListSource(_ramp("not-a-service", n=3)), store)
        await daemon.ingest_loop()
        return daemon

    daemon = asyncio.run(scenario())
    assert len(store.readings) == 3
    assert "not-a-service" not in daemon.windows


# --------------------------------------------------------------------------
# Metrics (EngineMetrics port)
# --------------------------------------------------------------------------
class RecordingMetrics:
    def __init__(self) -> None:
        self.ingested: list[str] = []
        self.dropped = 0
        self.forecasts: list[tuple[str, Metric]] = []
        self.events: list[tuple[str, str]] = []
        self.replicas: list[dict[str, int]] = []
        self.ticks: list[float] = []
        self.failures: list[str] = []

    def reading_ingested(self, service: str) -> None:
        self.ingested.append(service)

    def reading_dropped(self) -> None:
        self.dropped += 1

    def forecast_made(self, service: str, forecast: Forecast) -> None:
        self.forecasts.append((service, forecast.metric))

    def scaling_event(self, event: ScalingEvent) -> None:
        self.events.append((event.action.value, event.status))

    def replicas_observed(self, counts: Mapping[str, int]) -> None:
        self.replicas.append(dict(counts))

    def tick_completed(self, duration_s: float) -> None:
        self.ticks.append(duration_s)

    def store_write_failed(self, operation: str) -> None:
        self.failures.append(operation)


def test_engine_reports_its_activity_through_the_metrics_port():
    metrics = RecordingMetrics()

    async def scenario() -> None:
        daemon = PredictorDaemon(
            ListSource(_ramp("order-api")),
            MemoryStore(),
            services=SERVICES,
            config=EngineConfig(actuation_delay_s=0.0),
            metrics=metrics,
        )
        await daemon.ingest_loop()
        await daemon.predict_once()
        await asyncio.sleep(0.05)

    asyncio.run(scenario())
    assert metrics.ingested == ["order-api"] * 30
    assert ("order-api", "cpu") in metrics.forecasts
    assert metrics.events == [
        ("SCALE_OUT", STATUS_PENDING_SCALE_OUT),
        ("SCALE_OUT", STATUS_EXECUTED),
    ]
    assert metrics.replicas[-1]["order-api"] == 5
    assert len(metrics.ticks) == 1 and metrics.ticks[0] >= 0


def test_failed_store_writes_are_counted_by_operation():
    metrics = RecordingMetrics()

    async def scenario() -> None:
        daemon = PredictorDaemon(
            ListSource(_ramp("order-api", n=3)), FailingStore(), services=SERVICES, metrics=metrics
        )
        await daemon.ingest_loop()

    asyncio.run(scenario())
    assert metrics.failures == ["write_reading"] * 3


def test_a_tick_still_counts_when_there_is_no_telemetry():
    # The tick gauge is the daemon's liveness signal: it must advance even
    # when the streamer is down, or the healthcheck would flap.
    metrics = RecordingMetrics()

    async def scenario() -> None:
        daemon = PredictorDaemon(SilentSource(), MemoryStore(), services=SERVICES, metrics=metrics)
        await daemon.predict_once()

    asyncio.run(scenario())
    assert len(metrics.ticks) == 1
