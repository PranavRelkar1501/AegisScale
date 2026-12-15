"""Unit tests for the model and domain values (no I/O, no event loop)."""

from __future__ import annotations

import asyncio
import re
from datetime import UTC, datetime

import numpy as np
import pytest

from autoscaler.domain import (
    Action,
    ControlsUpdate,
    Forecast,
    OperatorControls,
    Sample,
    new_event_id,
)
from autoscaler.forecasting import (
    DEFAULT_CONFIDENCE_GATE,
    FORECAST_HORIZON_S,
    MIN_SAMPLES_FOR_FIT,
    SlidingWindow,
    confidence_gate,
    fit_forecast,
)
from autoscaler.registry import ReplicaLimits, ReplicaRegistry
from common.constants import ALPHA_MAX, ALPHA_MIN, DEFAULT_ALPHA, SERVICES


# --------------------------------------------------------------------------
# Confidence gate
# --------------------------------------------------------------------------
def test_confidence_gate_default_alpha_matches_spec():
    assert confidence_gate(DEFAULT_ALPHA) == pytest.approx(DEFAULT_CONFIDENCE_GATE)


def test_confidence_gate_higher_alpha_is_more_sensitive():
    assert confidence_gate(0.9) < confidence_gate(0.1)


def test_confidence_gate_clamped_to_bounds():
    assert confidence_gate(0.0) == pytest.approx(0.95)
    assert confidence_gate(5.0) == pytest.approx(0.50)


# --------------------------------------------------------------------------
# Event ids
# --------------------------------------------------------------------------
def test_new_event_id_format_reflects_action():
    assert re.fullmatch(r"evt_[0-9a-f]{12}_scale_out", new_event_id(Action.SCALE_OUT))
    assert new_event_id(Action.ALERT_MEMORY_PRESSURE).endswith("_alert_memory_pressure")


def test_new_event_id_does_not_collide():
    # The old evt_<4 random digits> scheme had a ~50% collision chance by
    # ~118 events; the dashboard dedupes on event_id, so a collision
    # silently hid a real event.
    ids = {new_event_id(Action.SCALE_OUT) for _ in range(10_000)}
    assert len(ids) == 10_000


# --------------------------------------------------------------------------
# Linear fit
# --------------------------------------------------------------------------
def test_fit_forecast_returns_none_below_min_samples():
    times = np.arange(MIN_SAMPLES_FOR_FIT - 1, dtype=np.float64)
    assert fit_forecast(times, times * 2.0, metric="cpu") is None


def test_fit_forecast_returns_none_for_flat_signal():
    times = np.arange(MIN_SAMPLES_FOR_FIT + 5, dtype=np.float64)
    assert fit_forecast(times, np.full_like(times, 42.0), metric="cpu") is None


def test_fit_forecast_projects_a_clean_linear_ramp():
    times = np.arange(30, dtype=np.float64)
    slope = 0.5
    values = 10.0 + slope * times
    forecast = fit_forecast(times, values, metric="cpu")
    assert forecast is not None
    assert forecast.confidence == pytest.approx(1.0, abs=1e-6)
    assert forecast.slope_per_s == pytest.approx(slope, abs=1e-6)
    expected = values[-1] + slope * FORECAST_HORIZON_S
    assert forecast.predicted_value == pytest.approx(expected, rel=1e-6)


def test_fit_forecast_noise_scores_low_confidence():
    rng = np.random.default_rng(7)
    times = np.arange(60, dtype=np.float64)
    forecast = fit_forecast(times, 50.0 + rng.normal(0, 5, 60), metric="cpu")
    assert forecast is not None
    assert forecast.confidence < DEFAULT_CONFIDENCE_GATE


# --------------------------------------------------------------------------
# Breach ETA
# --------------------------------------------------------------------------
def _cpu(current: float, slope: float) -> Forecast:
    return Forecast(
        metric="cpu",
        current_value=current,
        predicted_value=current,
        confidence=1.0,
        slope_per_s=slope,
    )


def test_breach_eta_already_over_threshold():
    assert _cpu(90.0, 1.0).breach_eta_s(threshold=85.0) == 0.0


def test_breach_eta_never_reached_when_flat_or_falling():
    assert _cpu(50.0, 0.0).breach_eta_s(threshold=85.0) is None
    assert _cpu(50.0, -1.0).breach_eta_s(threshold=85.0) is None


def test_breach_eta_computes_seconds_to_threshold():
    assert _cpu(50.0, 2.0).breach_eta_s(threshold=85.0) == pytest.approx(17.5)


# --------------------------------------------------------------------------
# Sliding window
# --------------------------------------------------------------------------
def test_sliding_window_trims_samples_outside_horizon():
    window = SlidingWindow(horizon_s=10.0)
    for t in range(20):
        window.append(Sample(ts=float(t), cpu=float(t), ram=0.0, rps=0.0))
    times, values = window.arrays("cpu")
    assert times.min() >= 19.0 - 10.0
    assert len(window) == len(times) == len(values)


# --------------------------------------------------------------------------
# Operator controls
# --------------------------------------------------------------------------
def test_controls_merge_per_field_and_keep_newest_time():
    newer = datetime(2026, 12, 1, 11, tzinfo=UTC)
    older = datetime(2026, 12, 1, 10, tzinfo=UTC)
    controls = OperatorControls(updated_at=datetime(2026, 1, 1, tzinfo=UTC))
    # Newest first: updated_at must still end up as the max.
    controls.apply(ControlsUpdate(at=newer, alpha=0.6))
    controls.apply(ControlsUpdate(at=older, auto_scaling=False))
    assert controls.alpha == pytest.approx(0.6)
    assert controls.auto_scaling is False
    assert controls.updated_at == newer


@pytest.mark.parametrize(("stored", "expected"), [(-3.0, ALPHA_MIN), (42.0, ALPHA_MAX)])
def test_controls_clamp_out_of_range_alpha(stored, expected):
    controls = OperatorControls()
    controls.apply(ControlsUpdate(at=None, alpha=stored))
    assert controls.alpha == expected


# --------------------------------------------------------------------------
# Replica registry
# --------------------------------------------------------------------------
class _Clock:
    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now


def test_replica_registry_scale_out_caps_at_max():
    async def scenario() -> list[tuple[int, int]]:
        registry = ReplicaRegistry(SERVICES)
        return [await registry.scale_out(SERVICES[0]) for _ in range(5)]

    steps = asyncio.run(scenario())
    assert steps[0] == (2, 5)
    assert steps[-1] == (10, 10)


def test_replica_registry_scales_in_one_step_only_after_idle_period():
    clock = _Clock()
    limits = ReplicaLimits(scale_in_idle_s=180.0)

    async def scenario() -> list[tuple[int, int] | None]:
        registry = ReplicaRegistry(SERVICES, limits, clock)
        await registry.scale_out(SERVICES[0])  # 2 -> 5
        results = [await registry.maybe_scale_in(SERVICES[0])]  # too soon
        clock.now += 181.0
        results.append(await registry.maybe_scale_in(SERVICES[0]))  # 5 -> 4
        results.append(await registry.maybe_scale_in(SERVICES[0]))  # idle timer reset
        return results

    assert asyncio.run(scenario()) == [None, (5, 4), None]


def test_replica_registry_never_scales_in_below_floor():
    clock = _Clock()

    async def scenario() -> tuple[int, int] | None:
        registry = ReplicaRegistry(SERVICES, clock=clock)
        clock.now += 10_000.0
        return await registry.maybe_scale_in(SERVICES[0])

    assert asyncio.run(scenario()) is None
