"""HTTP contract: request/response models and the enums used in query params.

The enums are generated from common/constants.py, so the API can never
accept a service or status the rest of the system doesn't know, and the
allowed values are listed in the OpenAPI docs.
"""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, Field, model_validator

from common.constants import ALPHA_MAX, ALPHA_MIN, SCALING_EVENT_STATUSES, SERVICES

ServiceName = StrEnum("ServiceName", {s.upper().replace("-", "_"): s for s in SERVICES})  # type: ignore[misc]
EventStatus = StrEnum("EventStatus", {s: s for s in SCALING_EVENT_STATUSES})  # type: ignore[misc]


class OperatorControlsUpdate(BaseModel):
    alpha: float = Field(ge=ALPHA_MIN, le=ALPHA_MAX)
    auto_scaling: bool


class OperatorControls(OperatorControlsUpdate):
    updated_at: datetime


class OperatorControlsPatch(BaseModel):
    """A partial update: only the knobs present are written.

    Writing only what changed is what stops a client holding stale values
    (an old dashboard tab, say) from reverting a knob someone else moved.
    """

    alpha: float | None = Field(default=None, ge=ALPHA_MIN, le=ALPHA_MAX)
    auto_scaling: bool | None = None

    @model_validator(mode="after")
    def _not_empty(self) -> OperatorControlsPatch:
        if self.alpha is None and self.auto_scaling is None:
            raise ValueError("set at least one of alpha, auto_scaling")
        return self


class TelemetryPoint(BaseModel):
    time: datetime
    service_name: str
    cpu_percentage: float
    ram_percentage: float
    requests_per_second: float
    current_replicas: int | None = None


class ForecastPoint(BaseModel):
    time: datetime
    service_name: str
    cpu_forecast: float | None = None
    cpu_confidence: float | None = None
    rps_forecast: float | None = None
    rps_confidence: float | None = None
    ram_forecast: float | None = None
    ram_confidence: float | None = None
    horizon_seconds: float | None = None
    # Which model produced each forecast, and Holt-Winters' 90 % interval.
    # Absent on records written before ADR-0015 and for the linear model.
    cpu_model: str | None = None
    cpu_lower: float | None = None
    cpu_upper: float | None = None
    rps_model: str | None = None
    rps_lower: float | None = None
    rps_upper: float | None = None
    ram_model: str | None = None
    ram_lower: float | None = None
    ram_upper: float | None = None


class ReplicaState(BaseModel):
    time: datetime
    service_name: str
    active_replica_count: int


class ScalingEvent(BaseModel):
    time: datetime
    event_id: str
    target_service: str
    scaling_action: str
    trigger_timestamp: str
    predicted_breach_time: str
    metric_context: str
    replicas_before: int
    replicas_after: int
    system_status: str


class Health(BaseModel):
    status: str  # "healthy" | "degraded"
    services: dict[str, str]
