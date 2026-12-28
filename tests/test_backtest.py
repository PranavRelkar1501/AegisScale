"""The backtest's headline result, kept true: Holt-Winters warns minutes
ahead of the flash sale, the 60 s linear model only seconds ahead, and
neither raises alarms on a quiet service. A change to the model that loses
the early warning fails here, not in production."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "backtest_forecast.py"
_spec = importlib.util.spec_from_file_location("backtest_forecast", _SCRIPT)
assert _spec and _spec.loader
backtest = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = backtest  # before it runs: @dataclass needs it
_spec.loader.exec_module(backtest)


@pytest.fixture(scope="module")
def results():
    # 40 min: Holt-Winters needs two 5-min cycles to find the season, then
    # 15 min of horizon before a breach can be scored.
    rs = backtest.backtest(
        40 * 60, seed=7, series=(("order-api", "cpu"), ("payment-gateway", "cpu"))
    )
    return {(r.series, r.model): r for r in rs}


def test_holt_winters_catches_every_flash_sale_minutes_ahead(results):
    hw = results[("order-api cpu", "HW peak")]
    assert hw.scored >= 2
    assert hw.caught == hw.scored
    assert hw.median_lead_s >= 120
    # ...and right about *when*: within 30 s of the real start.
    assert hw.timing_error_s is not None and hw.timing_error_s <= 30


def test_linear_only_warns_seconds_ahead(results):
    lin = results[("order-api cpu", "linear (60s)")]
    hw = results[("order-api cpu", "HW peak")]
    assert lin.median_lead_s is not None
    assert lin.median_lead_s < 60 < hw.median_lead_s


def test_mean_buckets_hide_the_spike(results):
    # Why the model uses peak buckets: averaging hides a 7 s breach.
    assert results[("order-api cpu", "HW mean")].caught == 0


def test_no_false_alarms_on_a_quiet_service(results):
    for model in backtest.MODELS:
        assert results[("payment-gateway cpu", model)].false_alarms == 0, model


def test_intervals_are_roughly_calibrated(results):
    assert 0.8 <= results[("order-api cpu", "HW peak")].coverage <= 1.0


def test_holt_winters_is_more_accurate_fifteen_minutes_ahead(results):
    lin = results[("order-api cpu", "linear (60s)")].mae[900]
    hw = results[("order-api cpu", "HW peak")].mae[900]
    assert hw * 5 < lin
