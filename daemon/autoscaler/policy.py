"""Scaling decisions as pure functions: forecasts in, a decision out.

Nothing here touches a clock, a lock or a database, so every branch of the
policy is tested with plain values (tests/test_policy.py).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta

from common.constants import (
    STATUS_ANOMALY_LOGGED,
    STATUS_PENDING_MANUAL,
    STATUS_PENDING_SCALE_OUT,
)

from .domain import Action, Forecast, Metric

_METRIC_LABELS: dict[Metric, str] = {"cpu": "CPU", "rps": "RPS", "ram": "RAM"}

CPU_CAPACITY = 100.0
RPS_CAPACITY = 1060.0  # rated req/s per service


@dataclass(frozen=True)
class Thresholds:
    """Projected values that count as a breach, per metric."""

    cpu: float = 0.85 * CPU_CAPACITY  # 85.0
    rps: float = 0.85 * RPS_CAPACITY  # ~900
    ram: float = 90.0  # alert-only channel: memory pressure

    def for_metric(self, metric: Metric) -> float:
        return float(getattr(self, metric))


def select_breach(
    forecasts: Mapping[Metric, Forecast | None], thresholds: Thresholds
) -> Forecast | None:
    """The most confident rising forecast projected over its threshold."""
    candidates = [
        f
        for metric, f in forecasts.items()
        if f is not None
        and f.slope_per_s > 0
        and f.predicted_value >= thresholds.for_metric(metric)
    ]
    return max(candidates, key=lambda f: f.confidence, default=None)


def is_repeat_breach(
    predicted_s: float, *, handled_s: float, now_s: float, tolerance_s: float
) -> bool:
    """True if a breach predicted at ``predicted_s`` is the one already acted
    on (predicted at ``handled_s``): the two times agree within
    ``tolerance_s`` and that breach hasn't happened yet (allowing the same
    tolerance). Holt-Winters keeps seeing a breach it has already scaled for
    on every cycle; acting again would add replicas for the same spike.
    Once the breach has passed, a new prediction is a new breach."""
    return abs(predicted_s - handled_s) <= tolerance_s and now_s <= handled_s + tolerance_s


def should_alert(
    breach: Forecast | None, *, gate: float, now_s: float, last_alert_s: float, cooldown_s: float
) -> bool:
    """Act on a breach only if the model is confident and we're not in cooldown."""
    return breach is not None and breach.confidence >= gate and (now_s - last_alert_s) > cooldown_s


def _duration(seconds: float) -> str:
    """4m50s, 45s."""
    m, sec = divmod(round(seconds), 60)
    return f"{m}m{sec:02d}s" if m else f"{sec}s"


def _explain(breach: Forecast, threshold: float, lead_s: float) -> str:
    """The event's one-line reason, in the model's own terms."""
    label = _METRIC_LABELS[breach.metric]
    if breach.model == "holt_winters" and breach.lower is not None and breach.upper is not None:
        # e.g. "CPU 88-95 expected in 4m50s, over threshold 85 (91% likely, Holt-Winters)"
        return (
            f"{label} {breach.lower:.0f}-{breach.upper:.0f} expected in {_duration(lead_s)}, "
            f"over threshold {threshold:.0f} ({breach.confidence:.0%} likely, Holt-Winters)"
        )
    return (
        f"{label} projected at {breach.predicted_value:.0f}, "
        f"exceeding threshold {threshold:.0f} "
        f"(confidence {breach.confidence:.2f})"
    )


@dataclass(frozen=True)
class Decision:
    """What to do about a confident breach, before any side effect happens."""

    action: Action
    status: str
    scale_out: bool  # whether replicas change now
    predicted_breach_time: datetime
    metric_context: str


def decide(
    breach: Forecast,
    *,
    auto_scaling: bool,
    thresholds: Thresholds,
    horizon_s: float,
    now: datetime,
) -> Decision:
    """Turn a breach into an action.

    RAM -> memory-pressure alert only (scaling out doesn't fix a leak).
    CPU/RPS -> scale out, or wait for an operator when auto-scaling is off.
    """
    threshold = thresholds.for_metric(breach.metric)
    eta_s = breach.breach_eta_s(threshold)
    lead_s = horizon_s if eta_s is None else min(eta_s, horizon_s)
    context = _explain(breach, threshold, lead_s)

    if breach.metric == "ram":
        action, status, scale = Action.ALERT_MEMORY_PRESSURE, STATUS_ANOMALY_LOGGED, False
    elif not auto_scaling:
        action, status, scale = Action.SCALE_OUT, STATUS_PENDING_MANUAL, False
    else:
        action, status, scale = Action.SCALE_OUT, STATUS_PENDING_SCALE_OUT, True

    return Decision(
        action=action,
        status=status,
        scale_out=scale,
        predicted_breach_time=now + timedelta(seconds=lead_s),
        metric_context=context,
    )
