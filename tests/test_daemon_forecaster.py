"""Which model decides (ADR-0015): Holt-Winters once it has found a season,
the linear model before that and as a safety net, and FORECASTER=linear to
turn Holt-Winters off."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import numpy as np
import pytest
from prometheus_client import CollectorRegistry

from autoscaler.adapters.influx import forecast_point
from autoscaler.adapters.prometheus import PrometheusMetrics
from autoscaler.domain import Forecast, Sample, TelemetryReading
from autoscaler.policy import Thresholds, decide, is_repeat_breach
from autoscaler.service import EngineConfig, PredictorDaemon
from common.constants import SERVICES, STATUS_PENDING_SCALE_OUT
from common.settings import DaemonSettings
from tests.test_daemon import ListSource, MemoryStore, make_daemon

T0 = 1_700_000_000.0


def flash_sales(seconds: int, *, seed: int = 0) -> list[TelemetryReading]:
    """order-api at 1 Hz: CPU ~30 %, ramping to ~92 % for the first 60 s of
    every 5 min (the streamer's flash sale)."""
    rng = np.random.default_rng(seed)
    readings = []
    for t in range(seconds):
        phase = t % 300
        cpu = 30.0 + 62.0 * phase / 60 + rng.normal(0, 1.5) if phase < 60 else rng.normal(30, 5)
        sample = Sample(ts=T0 + t, cpu=float(cpu), ram=45.0 + rng.normal(0, 3), rps=120.0)
        readings.append(TelemetryReading("order-api", sample, current_replicas=2))
    return readings


async def run_tick(daemon, readings) -> None:
    daemon.source = ListSource(readings)
    await daemon.ingest_loop()
    await daemon.predict_once()
    await asyncio.sleep(0)  # let the background confirmation start


def models_written(store: MemoryStore) -> set[str]:
    return {f.model for _, forecasts in store.forecasts for f in forecasts.values()}


# --------------------------------------------------------------------------
# Who decides
# --------------------------------------------------------------------------
def test_cold_start_uses_the_linear_model():
    async def scenario() -> None:
        store = MemoryStore()
        daemon = make_daemon(store=store, actuation_delay_s=0.0)
        await run_tick(daemon, flash_sales(120))  # 2 min: far too little for a season
        assert models_written(store) == {"linear"}

    asyncio.run(scenario())


def test_after_two_cycles_holt_winters_warns_before_the_ramp():
    async def scenario() -> None:
        # 20 min of history, ending 100 s after a sale: CPU is flat now, the next
        # sale starts in 140 s. A 60 s line sees nothing; Holt-Winters has seen
        # four sales and expects the fifth.
        store = MemoryStore()
        daemon = make_daemon(store=store, actuation_delay_s=0.0)
        await run_tick(daemon, flash_sales(1200 + 160))

        assert "holt_winters" in models_written(store)
        [event] = [e for e in store.events if e.service == "order-api"]
        assert "Holt-Winters" in event.metric_context
        assert event.replicas_after > event.replicas_before
        # It predicts the breach minutes ahead, not seconds.
        lead = (event.predicted_breach_time - event.trigger_ts).total_seconds()
        assert 120 <= lead <= 240, lead

    asyncio.run(scenario())


def test_forecaster_linear_never_uses_holt_winters():
    async def scenario() -> None:
        store = MemoryStore()
        daemon = make_daemon(store=store, actuation_delay_s=0.0, forecaster="linear")
        await run_tick(daemon, flash_sales(1200 + 160))
        assert daemon.history == {}  # not even the history is kept
        assert models_written(store) == {"linear"}
        assert store.events == []  # flat CPU now: a line has nothing to warn about

    asyncio.run(scenario())


def test_unconfident_holt_winters_does_not_hide_a_confident_linear_breach():
    async def scenario() -> None:
        # Regression: a seasonal breach below the gate used to win the
        # selection, then be rejected by the gate, silencing the linear alarm.
        store = MemoryStore()
        daemon = make_daemon(store=store, actuation_delay_s=0.0)
        unsure = Forecast(
            "cpu",
            60.0,
            90.0,
            confidence=0.55,
            slope_per_s=0.2,
            model="holt_winters",
            breach_in_s=150.0,
            lower=70.0,
            upper=110.0,
        )
        sure = Forecast("cpu", 70.0, 120.0, confidence=0.95, slope_per_s=0.5)
        daemon.seasonal_forecasts = lambda service, gate: {"cpu": unsure}  # type: ignore[method-assign]
        daemon.linear_forecasts = lambda service: {"cpu": sure}  # type: ignore[method-assign]
        daemon.windows["order-api"].append(Sample(T0, 70.0, 40.0, 100.0))
        for i in range(1, 20):
            daemon.windows["order-api"].append(Sample(T0 + i, 70.0 + i, 40.0, 100.0))
        await daemon.predict_once()
        await asyncio.sleep(0)
        [event] = [e for e in store.events if e.service == "order-api"]
        assert "confidence 0.95" in event.metric_context  # the linear alarm went out

    asyncio.run(scenario())


# --------------------------------------------------------------------------
# What an event says
# --------------------------------------------------------------------------
def test_holt_winters_event_explains_range_time_and_likelihood():
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    breach = Forecast(
        "cpu",
        31.0,
        91.0,
        confidence=0.91,
        slope_per_s=0.2,
        model="holt_winters",
        breach_in_s=290.0,
        lower=88.2,
        upper=95.4,
    )
    d = decide(breach, auto_scaling=True, thresholds=Thresholds(), horizon_s=900.0, now=now)
    assert d.metric_context == (
        "CPU 88-95 expected in 4m50s, over threshold 85 (91% likely, Holt-Winters)"
    )
    assert d.predicted_breach_time == now + timedelta(seconds=290)


def test_linear_event_text_is_unchanged():
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    breach = Forecast("cpu", 70.0, 92.0, confidence=0.93, slope_per_s=0.5)
    d = decide(breach, auto_scaling=True, thresholds=Thresholds(), horizon_s=900.0, now=now)
    assert d.metric_context == "CPU projected at 92, exceeding threshold 85 (confidence 0.93)"


# --------------------------------------------------------------------------
# Where it shows up
# --------------------------------------------------------------------------
def test_stored_forecast_carries_model_and_interval():
    hw = Forecast(
        "cpu",
        31.0,
        91.0,
        0.91,
        0.2,
        model="holt_winters",
        breach_in_s=290.0,
        lower=88.0,
        upper=95.0,
    )
    lin = Forecast("rps", 120.0, 130.0, 0.4, 0.01)
    line = forecast_point(
        "order-api", {"cpu": hw, "rps": lin}, horizon_s=900.0, at=datetime(2026, 12, 28, tzinfo=UTC)
    ).to_line_protocol()
    assert 'cpu_model="holt_winters"' in line
    assert "cpu_lower=88" in line and "cpu_upper=95" in line
    assert 'rps_model="linear"' in line
    assert "rps_lower" not in line  # the linear model has no interval


def test_forecast_counter_exists_at_zero_for_every_model():
    registry = CollectorRegistry()
    metrics = PrometheusMetrics(registry=registry)

    def value(model: str) -> float | None:
        return registry.get_sample_value(
            "aegis_daemon_forecasts_total", {"service": "order-api", "model": model}
        )

    assert value("linear") == 0.0
    assert value("holt_winters") == 0.0  # before any Holt-Winters forecast
    metrics.forecast_made("order-api", Forecast("cpu", 1, 2, 0.9, 0.1, model="holt_winters"))
    assert value("holt_winters") == 1.0


def test_forecaster_setting_is_validated(monkeypatch):
    monkeypatch.setenv("INFLUX_TOKEN", "t")
    monkeypatch.setenv("FORECASTER", "linear")
    assert DaemonSettings().forecaster == "linear"
    monkeypatch.setenv("FORECASTER", "magic")
    with pytest.raises(ValueError, match="forecaster"):
        DaemonSettings()


# --------------------------------------------------------------------------
# Scale once per predicted breach
# --------------------------------------------------------------------------
def test_is_repeat_breach():
    # Same breach, predicted again 2 s later: a repeat.
    assert is_repeat_breach(302.0, handled_s=300.0, now_s=100.0, tolerance_s=60.0)
    # A different breach (the next sale, 5 min later): act.
    assert not is_repeat_breach(600.0, handled_s=300.0, now_s=100.0, tolerance_s=60.0)
    # The handled breach is long over: a new prediction is a new breach.
    assert not is_repeat_breach(400.0, handled_s=300.0, now_s=370.0, tolerance_s=60.0)


def test_holt_winters_scales_once_per_predicted_breach():
    # The live run: Holt-Winters predicts the same sale (at t=300) on every
    # cycle; each alert past the 90 s cooldown used to add 3 more replicas.
    now = [0.0]
    store = MemoryStore()
    daemon = PredictorDaemon(
        ListSource([]),
        store,
        services=SERVICES,
        config=EngineConfig(actuation_delay_s=0.0),
        clock=lambda: now[0],
    )
    breach_at = [300.0]

    def seasonal(service, gate):
        if service != "order-api":
            return {}
        eta = breach_at[0] - now[0] + 1.0  # the estimate wobbles by a second
        return {
            "cpu": Forecast(
                "cpu",
                30.0,
                90.0,
                0.95,
                0.2,
                model="holt_winters",
                breach_in_s=eta,
                lower=86.0,
                upper=94.0,
            )
        }

    daemon.seasonal_forecasts = seasonal  # type: ignore[method-assign]
    daemon.linear_forecasts = lambda service: {}  # type: ignore[method-assign]
    for i in range(20):
        daemon.windows["order-api"].append(Sample(T0 + i, 30.0, 40.0, 100.0))

    async def cycle(at: float) -> None:
        now[0] = at
        await daemon.predict_once()
        await asyncio.sleep(0)

    def decisions() -> list[tuple[int, int]]:  # one per scale-out, not per status update
        pending = [e for e in store.events if e.status == STATUS_PENDING_SCALE_OUT]
        return [(e.replicas_before, e.replicas_after) for e in pending]

    async def scenario() -> None:
        for at in (10.0, 110.0, 210.0):  # three alerts' worth, one breach
            await cycle(at)
        assert decisions() == [(2, 5)]
        breach_at[0] = 600.0  # after the sale: the next one
        await cycle(400.0)
        assert decisions() == [(2, 5), (5, 8)]

    asyncio.run(scenario())
