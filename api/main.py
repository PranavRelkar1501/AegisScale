"""FastAPI REST API layer.

Reads telemetry, forecasts, replica state, scaling events, and operator
controls from InfluxDB and exposes them over HTTP with OpenAPI docs.
"""

from __future__ import annotations

import asyncio

import json
import logging
import os
import secrets
import sys
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Final

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request, Response, Security
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import APIKeyHeader
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from urllib3.exceptions import HTTPError as Urllib3HTTPError

from schemas import (
    ForecastPoint,
    OperatorControls,
    OperatorControlsUpdate,
    ReplicaState,
    ScalingEvent,
    TelemetryPoint,
)

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
INFLUX_URL: Final[str] = os.getenv("INFLUX_URL", "http://influxdb:8086")
INFLUX_TOKEN: Final[str] = os.getenv("INFLUX_TOKEN", "local-dev-super-secret-token")
INFLUX_ORG: Final[str] = os.getenv("INFLUX_ORG", "autoscaler-org")
RAW_BUCKET: Final[str] = os.getenv("RAW_BUCKET", "telemetry_raw")
EVENTS_BUCKET: Final[str] = os.getenv("EVENTS_BUCKET", "autoscaling_events")

# No default on purpose: a missing API_KEY must not silently fall back to a
# well-known value (fail closed). The app refuses to start without one.
API_KEY: Final[str] = os.getenv("API_KEY", "")
API_KEY_HEADER: Final[str] = "X-API-Key"

SERVICES: Final[tuple[str, ...]] = ("auth-service", "payment-gateway", "order-api")

# Mirrors the system_status values daemon/predictor.py actually writes
# (see also app/ui.py's STATUS_BADGES, which keys off the same set).
SCALING_EVENT_STATUSES: Final[tuple[str, ...]] = (
    "PENDING_MOCK_SCALE_OUT",
    "EXECUTED_SUCCESSFULLY",
    "PENDING_MANUAL_APPROVAL",
    "ANOMALY_LOGGED",
)

# Mirrors daemon/predictor.py's OperatorControls defaults, returned by
# GET /api/v1/controls before any operator has ever written a value.
DEFAULT_ALPHA: Final[float] = 0.30
DEFAULT_AUTO_SCALING: Final[bool] = True

RETRY_DELAYS_S: Final[tuple[float, ...]] = (1.0, 2.0, 4.0, 8.0)
MAX_ATTEMPTS: Final[int] = 5


class JsonLogFormatter(logging.Formatter):
    """Structured single-line JSON log records for console consumption."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload)


def configure_logging() -> logging.Logger:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonLogFormatter())
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(logging.INFO)
    return logging.getLogger("api")


logger = configure_logging()


# --------------------------------------------------------------------------
# InfluxDB connection bootstrap with exponential backoff
# --------------------------------------------------------------------------
async def connect_influx() -> InfluxDBClient:
    last_error: Exception | None = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG, timeout=10_000)
        try:
            healthy = await asyncio.to_thread(client.ping)
            if not healthy:
                raise ConnectionError("InfluxDB ping returned unhealthy")
            logger.info("Connected to InfluxDB at %s (attempt %d)", INFLUX_URL, attempt)
            return client
        except (ConnectionError, OSError, Urllib3HTTPError, Exception) as exc:  # noqa: BLE001
            last_error = exc
            client.close()
            if attempt == MAX_ATTEMPTS:
                break
            delay = RETRY_DELAYS_S[min(attempt - 1, len(RETRY_DELAYS_S) - 1)]
            logger.warning(
                "InfluxDB unavailable (attempt %d/%d): %s — retrying in %.0fs",
                attempt, MAX_ATTEMPTS, exc, delay,
            )
            await asyncio.sleep(delay)
    raise SystemExit(f"FATAL: could not reach InfluxDB after {MAX_ATTEMPTS} attempts: {last_error}")


# --------------------------------------------------------------------------
# App lifespan
# --------------------------------------------------------------------------
@asynccontextmanager
async def lifespan(app: FastAPI):
    if not API_KEY:
        raise RuntimeError("API_KEY is not set; refusing to start with auth disabled")
    app.state.influx = await connect_influx()
    yield
    app.state.influx.close()
    logger.info("API stopped cleanly")


app = FastAPI(
    title="AegisScale API",
    description="REST API over the predictive autoscaler's InfluxDB telemetry, forecasts, and scaling events.",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# --------------------------------------------------------------------------
# Shared dependency
# --------------------------------------------------------------------------
def get_influx(request: Request) -> InfluxDBClient:
    return request.app.state.influx


# --------------------------------------------------------------------------
# API key auth
# --------------------------------------------------------------------------
_api_key_header = APIKeyHeader(name=API_KEY_HEADER, auto_error=False)


async def require_api_key(key: str | None = Security(_api_key_header)) -> None:
    if not API_KEY:
        # Defence in depth: lifespan already refuses to start without a key.
        raise HTTPException(status_code=503, detail="API key auth is not configured")
    # Compare bytes: compare_digest raises TypeError on non-ASCII str, which
    # turned a malformed header into a 500 instead of a 401. It still runs in
    # constant time, so response timing doesn't leak how much of a guess matched.
    if key is None or not secrets.compare_digest(
        key.encode("utf-8", "surrogateescape"), API_KEY.encode("utf-8")
    ):
        raise HTTPException(status_code=401, detail="Invalid or missing API key")


# All data endpoints require an API key; /health stays on the bare app so
# container/orchestrator health probes don't need credentials.
router = APIRouter(dependencies=[Depends(require_api_key)])


# --------------------------------------------------------------------------
# Flux query helper
# --------------------------------------------------------------------------
_INTERNAL_KEYS: Final[frozenset[str]] = frozenset(
    {"result", "table", "_start", "_stop", "_measurement", "_field", "_value"}
)


def _records_from_tables(tables: Any) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for table in tables:
        for record in table.records:
            values = {k: v for k, v in record.values.items() if k not in _INTERNAL_KEYS}
            if "_time" in values:
                values["time"] = values.pop("_time")
            records.append(values)
    return records


async def query_records(influx: InfluxDBClient, flux: str) -> list[dict[str, Any]]:
    """Run a Flux query off the event loop and normalize it to plain dicts."""
    tables = await asyncio.to_thread(influx.query_api().query, flux)
    return _records_from_tables(tables)


async def write_operator_controls(
    influx: InfluxDBClient, alpha: float, auto_scaling: bool, ts: datetime
) -> None:
    """Persist an operator controls update, read back by the daemon and dashboard."""
    point = (
        Point("operator_controls")
        .field("alpha", alpha)
        .field("auto_scaling", auto_scaling)
        .time(ts, WritePrecision.MS)
    )
    await asyncio.to_thread(
        influx.write_api(write_options=SYNCHRONOUS).write, bucket=EVENTS_BUCKET, record=point
    )


# --------------------------------------------------------------------------
# Health
# --------------------------------------------------------------------------
@app.get("/api/v1/health")
async def health(
    response: Response, influx: InfluxDBClient = Depends(get_influx)
) -> dict[str, Any]:
    try:
        ok = await asyncio.to_thread(influx.ping)
    except Exception:  # noqa: BLE001
        ok = False
    # Probes and load balancers read the status code, not the body: a
    # degraded instance has to say so with 503 to be taken out of rotation.
    if not ok:
        response.status_code = 503
    return {
        "status": "healthy" if ok else "degraded",
        "services": {"influxdb": "up" if ok else "down"},
    }


# --------------------------------------------------------------------------
# Telemetry
# --------------------------------------------------------------------------
@router.get("/api/v1/telemetry", response_model=list[TelemetryPoint])
async def get_telemetry(
    service: str | None = None,
    window_minutes: int = 5,
    influx: InfluxDBClient = Depends(get_influx),
) -> list[dict[str, Any]]:
    if service is not None and service not in SERVICES:
        raise HTTPException(status_code=422, detail=f"Unknown service '{service}'")
    if not 1 <= window_minutes <= 1440:
        raise HTTPException(status_code=422, detail="window_minutes must be between 1 and 1440")

    # ``service`` is validated against the SERVICES whitelist above before
    # interpolation, so this cannot be used for Flux injection.
    service_filter = f'|> filter(fn: (r) => r.service_name == "{service}")' if service else ""
    flux = f'''
        from(bucket: "{RAW_BUCKET}")
          |> range(start: -{window_minutes}m)
          |> filter(fn: (r) => r._measurement == "telemetry")
          {service_filter}
          |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
          |> sort(columns: ["_time"])
    '''
    return await query_records(influx, flux)


# --------------------------------------------------------------------------
# Forecasts
# --------------------------------------------------------------------------
@router.get("/api/v1/forecasts", response_model=list[ForecastPoint])
async def get_forecasts(
    service: str | None = None,
    influx: InfluxDBClient = Depends(get_influx),
) -> list[dict[str, Any]]:
    if service is not None and service not in SERVICES:
        raise HTTPException(status_code=422, detail=f"Unknown service '{service}'")

    service_filter = f'|> filter(fn: (r) => r.service_name == "{service}")' if service else ""
    flux = f'''
        from(bucket: "{RAW_BUCKET}")
          |> range(start: -2m)
          |> filter(fn: (r) => r._measurement == "forecast")
          {service_filter}
          |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
          |> group(columns: ["service_name"])
          |> sort(columns: ["_time"])
          |> last(column: "_time")
    '''
    return await query_records(influx, flux)


# --------------------------------------------------------------------------
# Scaling events
# --------------------------------------------------------------------------
@router.get("/api/v1/events", response_model=list[ScalingEvent])
async def get_events(
    service: str | None = None,
    status: str | None = None,
    window_minutes: int = 120,
    limit: int = 50,
    offset: int = 0,
    influx: InfluxDBClient = Depends(get_influx),
) -> list[dict[str, Any]]:
    if service is not None and service not in SERVICES:
        raise HTTPException(status_code=422, detail=f"Unknown service '{service}'")
    if status is not None and status not in SCALING_EVENT_STATUSES:
        raise HTTPException(status_code=422, detail=f"Unknown status '{status}'")
    if not 1 <= window_minutes <= 10_080:
        raise HTTPException(status_code=422, detail="window_minutes must be between 1 and 10080")
    if not 1 <= limit <= 500:
        raise HTTPException(status_code=422, detail="limit must be between 1 and 500")
    if offset < 0:
        raise HTTPException(status_code=422, detail="offset must be >= 0")

    service_filter = f'|> filter(fn: (r) => r.target_service == "{service}")' if service else ""
    # system_status is a Flux _field_, not a tag, so it only exists as its
    # own column after pivot() — this filter has to run after that, unlike
    # service_filter above (target_service is a tag present pre-pivot).
    status_filter = f'|> filter(fn: (r) => r.system_status == "{status}")' if status else ""
    flux = f'''
        from(bucket: "{EVENTS_BUCKET}")
          |> range(start: -{window_minutes}m)
          |> filter(fn: (r) => r._measurement == "scaling_event")
          {service_filter}
          |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
          |> group()
          {status_filter}
          |> sort(columns: ["_time"], desc: true)
          |> limit(n: {limit}, offset: {offset})
    '''
    return await query_records(influx, flux)


# --------------------------------------------------------------------------
# Replicas
# --------------------------------------------------------------------------
@router.get("/api/v1/replicas", response_model=list[ReplicaState])
async def get_replicas(
    service: str | None = None,
    influx: InfluxDBClient = Depends(get_influx),
) -> list[dict[str, Any]]:
    if service is not None and service not in SERVICES:
        raise HTTPException(status_code=422, detail=f"Unknown service '{service}'")

    service_filter = f'|> filter(fn: (r) => r.service_name == "{service}")' if service else ""
    flux = f'''
        from(bucket: "{EVENTS_BUCKET}")
          |> range(start: -15m)
          |> filter(fn: (r) => r._measurement == "replica_state")
          {service_filter}
          |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
          |> group(columns: ["service_name"])
          |> sort(columns: ["_time"])
          |> last(column: "_time")
    '''
    return await query_records(influx, flux)


# --------------------------------------------------------------------------
# Operator controls
# --------------------------------------------------------------------------
@router.get("/api/v1/controls", response_model=OperatorControls)
async def get_controls(influx: InfluxDBClient = Depends(get_influx)) -> dict[str, Any]:
    flux = f'''
        from(bucket: "{EVENTS_BUCKET}")
          |> range(start: -24h)
          |> filter(fn: (r) => r._measurement == "operator_controls")
          |> last()
          |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
          |> sort(columns: ["_time"])
    '''
    records = await query_records(influx, flux)
    if not records:
        return {
            "alpha": DEFAULT_ALPHA,
            "auto_scaling": DEFAULT_AUTO_SCALING,
            "updated_at": datetime.now(timezone.utc),
        }
    # Fields can be written independently (the dashboard writes only the
    # knob that moved), so last() can return them at different timestamps,
    # i.e. on different pivoted rows. Merge rows oldest -> newest so each
    # field takes its latest value; a field absent in the window falls back
    # to its default.
    merged: dict[str, Any] = {}
    for record in records:
        merged.update({k: v for k, v in record.items() if v is not None})
    alpha = merged.get("alpha")
    auto_scaling = merged.get("auto_scaling")
    return {
        "alpha": DEFAULT_ALPHA if alpha is None else alpha,
        "auto_scaling": DEFAULT_AUTO_SCALING if auto_scaling is None else auto_scaling,
        "updated_at": merged.get("time", datetime.now(timezone.utc)),
    }


@router.put("/api/v1/controls", response_model=OperatorControls)
async def put_controls(
    update: OperatorControlsUpdate,
    influx: InfluxDBClient = Depends(get_influx),
) -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    await write_operator_controls(influx, update.alpha, update.auto_scaling, now)
    return {"alpha": update.alpha, "auto_scaling": update.auto_scaling, "updated_at": now}


app.include_router(router)
