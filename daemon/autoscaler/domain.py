"""Value objects of the autoscaling domain. No I/O, no framework imports."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from enum import StrEnum
from typing import Literal

from common.constants import ALPHA_MAX, ALPHA_MIN, DEFAULT_ALPHA, DEFAULT_AUTO_SCALING

Metric = Literal["cpu", "rps", "ram"]
METRICS: tuple[Metric, ...] = ("cpu", "rps", "ram")


class Action(StrEnum):
    SCALE_OUT = "SCALE_OUT"
    # Memory pressure is a restart signature, not a reason to add replicas.
    ALERT_MEMORY_PRESSURE = "ALERT_MEMORY_PRESSURE"


@dataclass(frozen=True)
class Sample:
    ts: float  # unix epoch seconds
    cpu: float
    ram: float
    rps: float

    def value(self, metric: Metric) -> float:
        return float(getattr(self, metric))


@dataclass(frozen=True)
class TelemetryReading:
    """One validated telemetry message from a service."""

    service: str
    sample: Sample
    current_replicas: int


@dataclass(frozen=True)
class Forecast:
    metric: Metric
    current_value: float
    predicted_value: float
    confidence: float  # R² of the linear fit on the window
    slope_per_s: float

    def breach_eta_s(self, threshold: float) -> float | None:
        """Seconds until the fitted trajectory crosses ``threshold``.

        0.0 if already at or over it; None if the trend never gets there.
        """
        if self.current_value >= threshold:
            return 0.0
        if self.slope_per_s <= 0.0:
            return None
        return (threshold - self.current_value) / self.slope_per_s


def new_event_id(action: Action | str) -> str:
    """Unique, human-readable scaling-event id, e.g. ``evt_3f9a1c2b7d4e_scale_out``.

    The id is the join key between an event's PENDING and EXECUTED records,
    and the dashboard dedupes on it. 48 random bits (12 hex chars) of a
    UUID4 make a collision vanishingly unlikely: a 50% chance takes ~16
    million events. The old 4-digit random id reached that after ~118.
    """
    name = action.value if isinstance(action, Action) else action
    return f"evt_{uuid.uuid4().hex[:12]}_{name.lower()}"


@dataclass(frozen=True)
class ScalingEvent:
    """One record of a scaling event's lifecycle (PENDING -> EXECUTED)."""

    event_id: str
    service: str
    action: Action
    status: str
    trigger_ts: datetime
    predicted_breach_time: datetime
    metric_context: str
    replicas_before: int
    replicas_after: int

    def with_status(self, status: str, at: datetime) -> ScalingEvent:
        """The same event (same id) at a later stage of its lifecycle."""
        return replace(self, status=status, trigger_ts=at)


@dataclass(frozen=True)
class ControlsUpdate:
    """Operator-control values stored at one point in time.

    Fields are written independently (the dashboard's slider writes only
    alpha, its toggle only auto_scaling), so either may be absent.
    """

    at: datetime | None
    alpha: float | None = None
    auto_scaling: bool | None = None


@dataclass
class OperatorControls:
    alpha: float = DEFAULT_ALPHA
    auto_scaling: bool = DEFAULT_AUTO_SCALING
    updated_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    def apply(self, update: ControlsUpdate) -> None:
        """Merge one stored update field by field.

        A missing field keeps the current value, so applying updates in any
        order gives the same result; ``updated_at`` takes the newest time.
        alpha is clamped, so a bad stored value can't disable the gate.
        """
        if update.alpha is not None:
            self.alpha = min(ALPHA_MAX, max(ALPHA_MIN, float(update.alpha)))
        if update.auto_scaling is not None:
            self.auto_scaling = bool(update.auto_scaling)
        if update.at is not None and update.at > self.updated_at:
            self.updated_at = update.at
