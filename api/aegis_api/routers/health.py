from __future__ import annotations

from fastapi import APIRouter, Response, status
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from ..dependencies import RepositoryDep
from ..schemas import Health

# Mounted without auth: probes and the Prometheus scraper carry no
# credentials. Neither endpoint exposes business data.
router = APIRouter(tags=["operations"])


@router.get(
    "/api/v1/health",
    response_model=Health,
    responses={503: {"model": Health, "description": "InfluxDB unreachable"}},
)
async def health(response: Response, repo: RepositoryDep) -> Health:
    ok = await repo.ping()
    # Probes and load balancers read the status code, not the body: a
    # degraded instance has to say so with 503 to be taken out of rotation.
    if not ok:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return Health(
        status="healthy" if ok else "degraded",
        services={"influxdb": "up" if ok else "down"},
    )


@router.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    """Prometheus exposition of this process's metrics."""
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
