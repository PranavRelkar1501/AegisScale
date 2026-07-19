"""FastAPI REST API layer.

Reads telemetry, forecasts, replica state, scaling events, and operator
controls from InfluxDB and exposes them over HTTP with OpenAPI docs.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Final

from fastapi import Depends, FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from influxdb_client import InfluxDBClient
from urllib3.exceptions import HTTPError as Urllib3HTTPError

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
INFLUX_URL: Final[str] = os.getenv("INFLUX_URL", "http://influxdb:8086")
INFLUX_TOKEN: Final[str] = os.getenv("INFLUX_TOKEN", "local-dev-super-secret-token")
INFLUX_ORG: Final[str] = os.getenv("INFLUX_ORG", "autoscaler-org")
RAW_BUCKET: Final[str] = os.getenv("RAW_BUCKET", "telemetry_raw")
EVENTS_BUCKET: Final[str] = os.getenv("EVENTS_BUCKET", "autoscaling_events")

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
# Health
# --------------------------------------------------------------------------
@app.get("/api/v1/health")
async def health(influx: InfluxDBClient = Depends(get_influx)) -> dict[str, Any]:
    try:
        ok = await asyncio.to_thread(influx.ping)
    except Exception:  # noqa: BLE001
        ok = False
    return {
        "status": "healthy" if ok else "degraded",
        "services": {"influxdb": "up" if ok else "down"},
    }
