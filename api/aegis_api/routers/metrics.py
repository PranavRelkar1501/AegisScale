from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Query

from ..dependencies import RepositoryDep
from ..repository import EventQuery
from ..schemas import (
    EventStatus,
    ForecastPoint,
    ReplicaState,
    ScalingEvent,
    ServiceName,
    TelemetryPoint,
)

router = APIRouter(prefix="/api/v1", tags=["metrics"])

# Invalid values are rejected with 422 by FastAPI before a handler runs, and
# the constraints are published in the OpenAPI schema.
ServiceQuery = Annotated[ServiceName | None, Query(description="Filter to one service")]


@router.get("/telemetry", response_model=list[TelemetryPoint])
async def get_telemetry(
    repo: RepositoryDep,
    service: ServiceQuery = None,
    window_minutes: Annotated[int, Query(ge=1, le=1440)] = 5,
) -> list[TelemetryPoint]:
    return await repo.telemetry(service, window_minutes)


@router.get("/forecasts", response_model=list[ForecastPoint])
async def get_forecasts(repo: RepositoryDep, service: ServiceQuery = None) -> list[ForecastPoint]:
    """The latest T+15m forecast per service."""
    return await repo.latest_forecasts(service)


@router.get("/replicas", response_model=list[ReplicaState])
async def get_replicas(repo: RepositoryDep, service: ServiceQuery = None) -> list[ReplicaState]:
    """The latest replica count per service."""
    return await repo.latest_replicas(service)


@router.get("/events", response_model=list[ScalingEvent])
async def get_events(
    repo: RepositoryDep,
    service: ServiceQuery = None,
    status: Annotated[EventStatus | None, Query()] = None,
    window_minutes: Annotated[int, Query(ge=1, le=10_080)] = 120,
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> list[ScalingEvent]:
    """Scaling events, newest first, paginated."""
    return await repo.events(
        EventQuery(
            service=service,
            status=status,
            window_minutes=window_minutes,
            limit=limit,
            offset=offset,
        )
    )
