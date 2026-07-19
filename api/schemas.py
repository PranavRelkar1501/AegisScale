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