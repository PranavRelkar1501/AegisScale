"""Operator-controls read model: merging stored rows is a pure function."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime

from common.constants import ALPHA_MAX, ALPHA_MIN, DEFAULT_ALPHA, DEFAULT_AUTO_SCALING

from .schemas import OperatorControls


@dataclass(frozen=True)
class ControlsRow:
    """One pivoted row of the operator_controls measurement."""

    time: datetime | None
    alpha: float | None = None
    auto_scaling: bool | None = None


def merge_controls(rows: Iterable[ControlsRow], *, now: datetime) -> OperatorControls:
    """Current controls from stored rows, field by field.

    Fields are written independently (the dashboard writes only the knob
    that moved), so the latest alpha and the latest auto_scaling can sit on
    different rows. Each field takes its newest stored value, or its default
    if none is stored; updated_at is the newest row's time. alpha is
    clamped to its bounds exactly as the daemon does, so the API reports
    the value actually in effect (and a bad stored value isn't a 500).
    """
    ordered = sorted(
        rows, key=lambda r: r.time or datetime.min.replace(tzinfo=now.tzinfo)
    )
    alpha, auto_scaling, updated_at = DEFAULT_ALPHA, DEFAULT_AUTO_SCALING, None
    for row in ordered:
        if row.alpha is not None:
            alpha = min(ALPHA_MAX, max(ALPHA_MIN, float(row.alpha)))
        if row.auto_scaling is not None:
            auto_scaling = row.auto_scaling
        if row.time is not None:
            updated_at = row.time
    return OperatorControls(
        alpha=alpha, auto_scaling=auto_scaling, updated_at=updated_at or now
    )
