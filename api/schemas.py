from pydantic import BaseModel, Field
from datetime import datetime


class OperatorControlsUpdate(BaseModel):
    alpha: float = Field(ge=0.01, le=1.0)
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