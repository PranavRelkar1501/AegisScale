"""Application factory.

``create_app`` takes its configuration and (optionally) its repository as
arguments instead of reading globals, so tests build an app around an
in-memory repository and production builds one around InfluxDB, with the
same code path in between.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI
from fastapi.middleware.cors import CORSMiddleware

from common.influx import connect_influx, ensure_bucket
from common.settings import ApiSettings

from .observability import REQUEST_ID_HEADER, RequestContextMiddleware
from .repository import InfluxRepository, Repository
from .routers import controls, health, metrics
from .security import api_key_guard

logger = logging.getLogger(__name__)


def create_app(settings: ApiSettings, *, repository: Repository | None = None) -> FastAPI:
    api_key = settings.api_key.get_secret_value()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if not api_key:
            raise RuntimeError("API_KEY is not set; refusing to start with auth disabled")
        if getattr(app.state, "repository", None) is None:
            client = await connect_influx(
                url=settings.influx_url,
                token=settings.influx_token.get_secret_value(),
                org=settings.influx_org,
                logger=logger,
            )
            # Don't depend on the daemon having created it (fresh install).
            await ensure_bucket(
                client, org=settings.influx_org, name=settings.events_bucket, logger=logger
            )
            app.state.repository = InfluxRepository(
                client, raw_bucket=settings.raw_bucket, events_bucket=settings.events_bucket
            )
        try:
            yield
        finally:
            await app.state.repository.close()
            logger.info("API stopped cleanly")

    app = FastAPI(
        title="AegisScale API",
        description="REST API over the predictive autoscaler's telemetry, forecasts, "
        "replica state, scaling events and operator controls.",
        version="1.2.0",
        lifespan=lifespan,
    )
    app.state.repository = repository
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
        expose_headers=[REQUEST_ID_HEADER],
    )
    # Added last, so it runs outermost: the request id and timing cover
    # CORS handling and auth failures too.
    app.add_middleware(RequestContextMiddleware)

    # Every data route requires the key; /health stays open for probes.
    auth = [Depends(api_key_guard(api_key))]
    app.include_router(health.router)
    app.include_router(metrics.router, dependencies=auth)
    app.include_router(controls.router, dependencies=auth)
    return app
