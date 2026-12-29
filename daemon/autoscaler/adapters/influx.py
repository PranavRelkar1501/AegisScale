"""InfluxDB implementation of the engine's ``Store`` port.

The influxdb_client API is synchronous; each call runs in a worker thread
so it never blocks the event loop. The measurement and field names here are
the contract with the API and dashboard, which read the same buckets.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

from ..domain import ControlsUpdate, Forecast, Metric, ScalingEvent, TelemetryReading

logger = logging.getLogger(__name__)


def reading_point(reading: TelemetryReading) -> Point:
    s = reading.sample
    return (
        Point("telemetry")
        .tag("service_name", reading.service)
        .field("cpu_percentage", s.cpu)
        .field("ram_percentage", s.ram)
        .field("requests_per_second", s.rps)
        .field("current_replicas", reading.current_replicas)
        .time(round(s.ts * 1000), WritePrecision.MS)  # epoch ms
    )


def forecast_point(
    service: str, forecasts: Mapping[Metric, Forecast], *, horizon_s: float, at: datetime
) -> Point:
    point = Point("forecast").tag("service_name", service).time(at, WritePrecision.MS)
    for metric, f in forecasts.items():
        point = point.field(f"{metric}_forecast", f.predicted_value)
        point = point.field(f"{metric}_confidence", f.confidence)
        point = point.field(f"{metric}_model", f.model)
        if f.lower is not None and f.upper is not None:
            point = point.field(f"{metric}_lower", f.lower)
            point = point.field(f"{metric}_upper", f.upper)
    return point.field("horizon_seconds", float(horizon_s))


def event_point(event: ScalingEvent) -> Point:
    return (
        Point("scaling_event")
        .tag("target_service", event.service)
        .tag("scaling_action", event.action.value)
        .field("event_id", event.event_id)
        .field("trigger_timestamp", event.trigger_ts.isoformat())
        .field("predicted_breach_time", event.predicted_breach_time.isoformat())
        .field("metric_context", event.metric_context)
        .field("replicas_before", event.replicas_before)
        .field("replicas_after", event.replicas_after)
        .field("system_status", event.status)
        .time(event.trigger_ts, WritePrecision.MS)
    )


def controls_flux(bucket: str) -> str:
    # last() yields one record per field. Fields written separately have
    # different timestamps, so they land on separate pivoted rows; each row
    # carries only the field(s) written at that time.
    return f'''
        from(bucket: "{bucket}")
          |> range(start: -24h)
          |> filter(fn: (r) => r._measurement == "operator_controls")
          |> last()
          |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
    '''


def controls_updates(tables: Any) -> list[ControlsUpdate]:
    updates: list[ControlsUpdate] = []
    for table in tables:
        for record in table.records:
            alpha = record.values.get("alpha")
            auto = record.values.get("auto_scaling")
            updates.append(
                ControlsUpdate(
                    at=record.get_time(),
                    alpha=None if alpha is None else float(alpha),
                    auto_scaling=None if auto is None else bool(auto),
                )
            )
    return updates


class InfluxStore:
    """``Store`` over one InfluxDB client: raw/forecast data and events."""

    def __init__(
        self, client: InfluxDBClient, *, org: str, raw_bucket: str, events_bucket: str
    ) -> None:
        self._client = client
        self._org = org
        self._raw_bucket = raw_bucket
        self._events_bucket = events_bucket
        self._write_api = client.write_api(write_options=SYNCHRONOUS)
        self._query_api = client.query_api()

    async def _write(self, bucket: str, record: Point | list[Point]) -> None:
        await asyncio.to_thread(self._write_api.write, bucket=bucket, record=record)

    async def write_reading(self, reading: TelemetryReading) -> None:
        await self._write(self._raw_bucket, reading_point(reading))

    async def write_forecasts(
        self,
        service: str,
        forecasts: Mapping[Metric, Forecast],
        *,
        horizon_s: float,
        at: datetime,
    ) -> None:
        if forecasts:
            await self._write(
                self._raw_bucket, forecast_point(service, forecasts, horizon_s=horizon_s, at=at)
            )

    async def write_event(self, event: ScalingEvent) -> None:
        await self._write(self._events_bucket, event_point(event))

    async def write_replica_state(self, counts: Mapping[str, int], at: datetime) -> None:
        points = [
            Point("replica_state")
            .tag("service_name", svc)
            .field("active_replica_count", count)
            .time(at, WritePrecision.MS)
            for svc, count in counts.items()
        ]
        await self._write(self._events_bucket, points)

    async def read_controls(self) -> list[ControlsUpdate]:
        tables = await asyncio.to_thread(self._query_api.query, controls_flux(self._events_bucket))
        return controls_updates(tables)

    async def ensure_bucket(self, name: str) -> None:
        """Create the bucket if the InfluxDB bootstrap did not (idempotent)."""

        def _ensure() -> None:
            buckets_api = self._client.buckets_api()
            if buckets_api.find_bucket_by_name(name) is None:
                org = self._client.organizations_api().find_organizations(org=self._org)[0]
                buckets_api.create_bucket(bucket_name=name, org_id=org.id)
                logger.info("Created InfluxDB bucket '%s'", name)

        await asyncio.to_thread(_ensure)

    async def close(self) -> None:
        self._client.close()
