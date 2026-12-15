"""HTTP contract: request/response models and the enums used in query params.

The enums are generated from common/constants.py, so the API can never
accept a service or status the rest of the system doesn't know, and the
allowed values are listed in the OpenAPI docs.
"""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, Field

from common.constants import ALPHA_MAX, ALPHA_MIN, SCALING_EVENT_STATUSES, SERVICES

ServiceName = StrEnum("ServiceName", {s.upper().replace("-", "_"): s for s in SERVICES})  # type: ignore[misc]
EventStatus = StrEnum("EventStatus", {s: s for s in SCALING_EVENT_STATUSES})  # type: ignore[misc]


class OperatorControlsUpdate(BaseModel):
    alpha: float = Field(ge=ALPHA_MIN, le=ALPHA_MAX)
    auto_scaling: bool


class OperatorControls(OperatorControlsUpdate):
    updated_at: datetime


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
