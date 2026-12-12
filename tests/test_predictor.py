"""Unit tests for the pure prediction/actuation logic in daemon/predictor.py."""

from __future__ import annotations

import asyncio
import re

import numpy as np
import pytest

import predictor


def test_confidence_gate_default_alpha_matches_spec():
    assert predictor.confidence_gate(predictor.DEFAULT_ALPHA) == pytest.approx(
        predictor.DEFAULT_CONFIDENCE_GATE
    )


def test_confidence_gate_higher_alpha_is_more_sensitive():
    assert predictor.confidence_gate(0.9) < predictor.confidence_gate(0.1)


def test_confidence_gate_clamped_to_bounds():
    assert predictor.confidence_gate(0.0) == pytest.approx(0.95)
    assert predictor.confidence_gate(5.0) == pytest.approx(0.50)


def test_new_event_id_format_reflects_action():
    event_id = predictor.new_event_id("SCALE_OUT")
    assert re.fullmatch(r"evt_[0-9a-f]{12}_scale_out", event_id)
    assert predictor.new_event_id("ALERT_MEMORY_PRESSURE").endswith("_alert_memory_pressure")


def test_new_event_id_does_not_collide():
    # The old evt_<4 random digits> scheme had a ~50% collision chance by
    # ~118 events; the dashboard dedupes on event_id, so a collision
    # silently hid a real event.
    ids = {predictor.new_event_id("SCALE_OUT") for _ in range(10_000)}
    assert len(ids) == 10_000


def test_fit_forecast_returns_none_below_min_samples():
    times = np.arange(predictor.MIN_SAMPLES_FOR_FIT - 1, dtype=np.float64)
    values = times * 2.0
    assert predictor.fit_forecast(times, values, metric="cpu") is None


def test_fit_forecast_returns_none_for_flat_signal():
    times = np.arange(predictor.MIN_SAMPLES_FOR_FIT + 5, dtype=np.float64)
    values = np.full_like(times, 42.0)
    assert predictor.fit_forecast(times, values, metric="cpu") is None


def test_fit_forecast_projects_a_clean_linear_ramp():
    times = np.arange(30, dtype=np.float64)
    slope = 0.5
    values = 10.0 + slope * times
    forecast = predictor.fit_forecast(times, values, metric="cpu")
    assert forecast is not None
    assert forecast.confidence == pytest.approx(1.0, abs=1e-6)
    assert forecast.slope_per_s == pytest.approx(slope, abs=1e-6)
    expected = values[-1] + slope * predictor.FORECAST_HORIZON_S
    assert forecast.predicted_value == pytest.approx(expected, rel=1e-6)


def test_breach_eta_already_over_threshold():
    forecast = predictor.Forecast(
        metric="cpu", current_value=90.0, predicted_value=95.0, confidence=1.0, slope_per_s=1.0
    )
    assert forecast.breach_eta_s(threshold=85.0) == 0.0


def test_breach_eta_never_reached_when_flat_or_falling():
    forecast = predictor.Forecast(
        metric="cpu", current_value=50.0, predicted_value=50.0, confidence=1.0, slope_per_s=0.0
    )
    assert forecast.breach_eta_s(threshold=85.0) is None


def test_breach_eta_computes_seconds_to_threshold():
    forecast = predictor.Forecast(
        metric="cpu", current_value=50.0, predicted_value=100.0, confidence=1.0, slope_per_s=2.0
    )
    assert forecast.breach_eta_s(threshold=85.0) == pytest.approx(17.5)


def test_sliding_window_trims_samples_outside_horizon():
    window = predictor.SlidingWindow(horizon_s=10.0)
    for t in range(20):
        window.append(predictor.Sample(ts=float(t), cpu=float(t), ram=0.0, rps=0.0))
    times, values = window.arrays("cpu")
    assert times.min() >= 19.0 - 10.0
    assert len(window) == len(times) == len(values)


def test_replica_registry_scale_out_caps_at_max():
    async def scenario():
        registry = predictor.ReplicaRegistry()
        service = predictor.SERVICES[0]
        for _ in range(5):
            before, after = await registry.scale_out(service)
        return before, after

    before, after = asyncio.run(scenario())
    assert after <= predictor.MAX_REPLICAS
    assert after > before or after == predictor.MAX_REPLICAS


def test_replica_registry_does_not_scale_in_before_idle_window():
    async def scenario():
        registry = predictor.ReplicaRegistry()
        service = predictor.SERVICES[0]
        await registry.scale_out(service)
        return await registry.maybe_scale_in(service)

    assert asyncio.run(scenario()) is None
