"""The scaling policy as pure functions: plain values in, a decision out."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from autoscaler.domain import Action, Forecast, Metric
from autoscaler.policy import Thresholds, decide, select_breach, should_alert
from common.constants import (
    STATUS_ANOMALY_LOGGED,
    STATUS_PENDING_MANUAL,
    STATUS_PENDING_SCALE_OUT,
)

T = Thresholds()
NOW = datetime(2026, 12, 15, 12, tzinfo=UTC)


def fc(
    metric: Metric, predicted: float, *, conf: float = 0.9, slope: float = 1.0, current: float = 0.0
) -> Forecast:
    return Forecast(
        metric=metric,
        current_value=current,
        predicted_value=predicted,
        confidence=conf,
        slope_per_s=slope,
    )


# --------------------------------------------------------------------------
# select_breach
# --------------------------------------------------------------------------
def test_no_breach_when_every_projection_is_under_threshold():
    assert select_breach({"cpu": fc("cpu", 80.0), "rps": fc("rps", 500.0)}, T) is None


def test_falling_trend_is_not_a_breach_even_if_projected_high():
    assert select_breach({"cpu": fc("cpu", 95.0, slope=-0.1)}, T) is None


def test_most_confident_breach_wins():
    cpu, rps = fc("cpu", 95.0, conf=0.85), fc("rps", 1200.0, conf=0.97)
    assert select_breach({"cpu": cpu, "rps": rps}, T) is rps


def test_empty_forecasts_mean_no_breach():
    assert select_breach({}, T) is None


# --------------------------------------------------------------------------
# should_alert
# --------------------------------------------------------------------------
@pytest.mark.parametrize(
    ("conf", "since_last", "expected"),
    [
        (0.90, 1_000.0, True),  # confident, cooled down
        (0.70, 1_000.0, False),  # below the gate
        (0.90, 30.0, False),  # still in cooldown
    ],
)
def test_should_alert_requires_confidence_and_cooldown(conf, since_last, expected):
    breach = fc("cpu", 95.0, conf=conf)
    assert (
        should_alert(breach, gate=0.8, now_s=since_last, last_alert_s=0.0, cooldown_s=90.0)
        is expected
    )


# --------------------------------------------------------------------------
# decide
# --------------------------------------------------------------------------
def test_cpu_breach_with_auto_scaling_scales_out():
    d = decide(fc("cpu", 95.0), auto_scaling=True, thresholds=T, horizon_s=900, now=NOW)
    assert (d.action, d.status, d.scale_out) == (Action.SCALE_OUT, STATUS_PENDING_SCALE_OUT, True)
    assert d.metric_context == "CPU projected at 95, exceeding threshold 85 (confidence 0.90)"


def test_manual_mode_waits_for_an_operator():
    d = decide(fc("rps", 1200.0), auto_scaling=False, thresholds=T, horizon_s=900, now=NOW)
    assert (d.action, d.status, d.scale_out) == (Action.SCALE_OUT, STATUS_PENDING_MANUAL, False)


@pytest.mark.parametrize("auto_scaling", [True, False])
def test_memory_pressure_alerts_but_never_scales(auto_scaling):
    d = decide(fc("ram", 97.0), auto_scaling=auto_scaling, thresholds=T, horizon_s=900, now=NOW)
    assert (d.action, d.status, d.scale_out) == (
        Action.ALERT_MEMORY_PRESSURE,
        STATUS_ANOMALY_LOGGED,
        False,
    )


def test_breach_time_is_the_eta_capped_at_the_horizon():
    soon = decide(
        fc("cpu", 95.0, current=75.0, slope=2.0),
        auto_scaling=True,
        thresholds=T,
        horizon_s=900,
        now=NOW,
    )
    assert soon.predicted_breach_time == NOW + timedelta(seconds=5)  # (85-75)/2

    far = decide(
        fc("cpu", 95.0, current=10.0, slope=0.01),
        auto_scaling=True,
        thresholds=T,
        horizon_s=900,
        now=NOW,
    )
    assert far.predicted_breach_time == NOW + timedelta(seconds=900)
