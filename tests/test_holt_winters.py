"""Holt-Winters: resampling, season detection, forecasts and intervals."""

from __future__ import annotations

import time

import numpy as np
import pytest

from autoscaler.holt_winters import (
    STEP_S,
    detect_period,
    fit_holt_winters,
    resample,
)


def _pulses(seconds: int, *, period_s: int = 300, width_s: int = 60, seed: int = 0):
    """1 Hz CPU-like series: baseline ~30 %, a ramp to ~92 % for the first
    ``width_s`` of every ``period_s`` (the streamer's flash-sale shape)."""
    rng = np.random.default_rng(seed)
    t = np.arange(seconds, dtype=np.float64)
    phase = t % period_s
    y = 30.0 + rng.normal(0.0, 5.0, t.size)
    ramp = phase < width_s
    y[ramp] = 30.0 + 62.0 * (phase[ramp] / width_s) + rng.normal(0.0, 1.5, ramp.sum())
    return t + 1_700_000_000.0, y


# --- resample ---------------------------------------------------------------


def test_resample_averages_each_bucket_ending_at_the_newest_sample():
    t = np.arange(10, dtype=np.float64)  # 0..9
    out = resample(t, t.copy(), step_s=5.0)
    # Buckets ending at t=9: (5..9] -> [5,6,7,8,9] and [0..4].
    assert out.tolist() == [2.0, 7.0]


def test_resample_repeats_the_last_value_across_a_gap():
    # Buckets are (end-5k-5, end-5k], counted back from t=20: t=1 and t=2
    # share (0, 5]; (5, 10] and (10, 15] are empty; t=20 is in (15, 20].
    t = np.array([1.0, 2.0, 20.0])
    out = resample(t, np.array([1.0, 3.0, 9.0]), step_s=5.0)
    assert out.tolist() == [2.0, 2.0, 2.0, 9.0]


# --- detect_period ----------------------------------------------------------


def test_detect_period_finds_the_flash_sale_cycle():
    t, y = _pulses(1200)
    steps = resample(t, y)
    assert detect_period(steps, min_lag=12, max_lag=120) == 300 / STEP_S


def test_detect_period_prefers_the_period_over_its_multiples():
    steps = np.sin(np.arange(400) * 2 * np.pi / 40)
    assert detect_period(steps, min_lag=5, max_lag=200) == 40


def test_detect_period_none_for_noise():
    rng = np.random.default_rng(1)
    assert detect_period(rng.normal(size=300), min_lag=12, max_lag=120) is None


def test_detect_period_needs_two_full_cycles():
    t, y = _pulses(450)  # 1.5 cycles of 300 s
    assert detect_period(resample(t, y), min_lag=12, max_lag=120) is None


# --- fit_holt_winters -------------------------------------------------------


def test_fit_none_for_short_or_flat_history():
    t = np.arange(60, dtype=np.float64)
    assert fit_holt_winters(t, np.full(60, 50.0)) is None  # too short
    t = np.arange(600, dtype=np.float64)
    assert fit_holt_winters(t, np.full(600, 50.0)) is None  # flat


def test_forecasts_the_next_flash_sale_before_it_starts():
    # History ends 100 s after a sale finished; the next one starts in 140 s
    # and passes 85 % about 53 s into it. A 60 s linear window sees only
    # flat baseline here, so it cannot predict this.
    t, y = _pulses(1200 + 160)
    f = fit_holt_winters(t, y)
    assert f is not None
    assert f.period_steps == 300 / STEP_S
    hit = f.first_breach(85.0, min_probability=0.80)  # the production gate
    assert hit is not None
    eta_s, prob = hit
    assert 140 + 40 <= eta_s <= 140 + 60, eta_s
    assert prob >= 0.80
    # And it is calm now: no breach in the next two minutes.
    assert f.breach_probability(85.0)[: int(120 / STEP_S)].max() < 0.05


def test_trend_without_season_is_damped():
    t = np.arange(600, dtype=np.float64)
    y = 20.0 + 0.05 * t + np.random.default_rng(2).normal(0.0, 0.5, t.size)
    f = fit_holt_winters(t, y, horizon_s=900.0)
    assert f is not None
    assert f.period_steps is None
    undamped = y[-1] + 0.05 * 900
    assert y[-1] < f.mean[-1] < undamped  # still rising, but less than a straight line


def test_ninety_percent_interval_covers_about_ninety_percent():
    # Stationary noise: the true next values should fall inside the 90 %
    # one-step interval about 90 % of the time across many fits.
    rng = np.random.default_rng(3)
    inside = 0
    trials = 200
    for _ in range(trials):
        y = 50.0 + rng.normal(0.0, 4.0, 400)
        f = fit_holt_winters(np.arange(395, dtype=np.float64) * STEP_S, y[:395], step_s=STEP_S)
        assert f is not None
        lo, hi = f.interval()
        inside += int(lo[0] <= y[395] <= hi[0])
    assert 0.84 <= inside / trials <= 0.96, inside / trials


def test_uncertainty_grows_with_distance():
    t, y = _pulses(1200)
    f = fit_holt_winters(t, y)
    assert f is not None
    assert f.std[-1] > f.std[0]
    assert np.all(np.diff(f.std) >= -1e-9)


def test_breach_probability_is_a_probability():
    t, y = _pulses(1200)
    f = fit_holt_winters(t, y)
    assert f is not None
    p = f.breach_probability(85.0)
    assert np.all((p >= 0.0) & (p <= 1.0))
    assert f.breach_probability(-1e6).min() == pytest.approx(1.0)
    assert f.breach_probability(1e6).max() == pytest.approx(0.0)


def test_fit_is_fast_enough_for_nine_series_every_tick():
    # The daemon fits 3 services x 3 metrics every 5 s.
    t, y = _pulses(1200)
    fit_holt_winters(t, y)  # warm up
    start = time.perf_counter()
    for _ in range(9):
        fit_holt_winters(t, y)
    assert time.perf_counter() - start < 1.0
