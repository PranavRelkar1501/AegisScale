"""Data access: the ``Repository`` port and its InfluxDB implementation.

Routers depend on the Protocol only; tests substitute an in-memory fake.
The Flux query builders are pure functions, so each query's shape (filter
placement, grouping, limits) is unit-tested without a database.

Injection safety: every value interpolated into Flux is either an enum
member validated at the HTTP boundary (ServiceName, EventStatus), an int
range-checked there, or a bucket name from server config.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol

from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

from .controls import ControlsRow
from .schemas import (
    EventStatus,
    ForecastPoint,
    ReplicaState,
    ScalingEvent,
    ServiceName,
    TelemetryPoint,
)


@dataclass(frozen=True)
class EventQuery:
    service: ServiceName | None = None
    status: EventStatus | None = None
    window_minutes: int = 120
    limit: int = 50
    offset: int = 0


class Repository(Protocol):
    async def ping(self) -> bool: ...

    async def telemetry(
        self, service: ServiceName | None, window_minutes: int
    ) -> list[TelemetryPoint]: ...

    async def latest_forecasts(self, service: ServiceName | None) -> list[ForecastPoint]: ...

    async def latest_replicas(self, service: ServiceName | None) -> list[ReplicaState]: ...

    async def events(self, query: EventQuery) -> list[ScalingEvent]: ...

    async def controls_rows(self) -> list[ControlsRow]: ...

    async def write_controls(
        self, *, at: datetime, alpha: float | None = None, auto_scaling: bool | None = None
    ) -> None:
        """Write only the fields given (None means "leave as is")."""
        ...

    async def close(self) -> None: ...


# --------------------------------------------------------------------------
# Flux builders (pure)
# --------------------------------------------------------------------------
def _tag_filter(tag: str, value: ServiceName | EventStatus | None) -> str:
    return f'|> filter(fn: (r) => r.{tag} == "{value.value}")' if value is not None else ""


def telemetry_flux(bucket: str, service: ServiceName | None, window_minutes: int) -> str:
    return f'''
        from(bucket: "{bucket}")
          |> range(start: -{int(window_minutes)}m)
          |> filter(fn: (r) => r._measurement == "telemetry")
          {_tag_filter("service_name", service)}
          |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
          |> sort(columns: ["_time"])
    '''


def _latest_per_service_flux(
    bucket: str, measurement: str, lookback: str, service: ServiceName | None
) -> str:
    # last() defaults to the _value column, which pivot() removes ("no
    # column _value exists"); after pivot it must be last(column: "_time").
    return f'''
        from(bucket: "{bucket}")
          |> range(start: -{lookback})
          |> filter(fn: (r) => r._measurement == "{measurement}")
          {_tag_filter("service_name", service)}
          |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
          |> group(columns: ["service_name"])
          |> sort(columns: ["_time"])
          |> last(column: "_time")
    '''


def forecasts_flux(bucket: str, service: ServiceName | None) -> str:
    return _latest_per_service_flux(bucket, "forecast", "2m", service)


def replicas_flux(bucket: str, service: ServiceName | None) -> str:
    return _latest_per_service_flux(bucket, "replica_state", "15m", service)


def events_flux(bucket: str, q: EventQuery) -> str:
    # target_service is a tag, so it can be filtered before pivot();
    # system_status is a _field_ and only exists as a column *after* it.
    # group() collapses the per-(service, action) tables first, or sort()
    # and limit() would apply per table: limit=N returning N rows per group.
    return f'''
        from(bucket: "{bucket}")
          |> range(start: -{int(q.window_minutes)}m)
          |> filter(fn: (r) => r._measurement == "scaling_event")
          {_tag_filter("target_service", q.service)}
          |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
          |> group()
          {_tag_filter("system_status", q.status)}
          |> sort(columns: ["_time"], desc: true)
          |> limit(n: {int(q.limit)}, offset: {int(q.offset)})
    '''


def controls_flux(bucket: str) -> str:
    # last() yields one record per field; fields written at different times
    # land on different pivoted rows (merged by controls.merge_controls).
    return f'''
        from(bucket: "{bucket}")
          |> range(start: -24h)
          |> filter(fn: (r) => r._measurement == "operator_controls")
          |> last()
          |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
          |> sort(columns: ["_time"])
    '''


_INTERNAL_KEYS = frozenset(
    {"result", "table", "_start", "_stop", "_measurement", "_field", "_value"}
)


def rows_from_tables(tables: Any) -> list[dict[str, Any]]:
    """Flatten Flux tables to plain dicts, renaming _time to time."""
    rows: list[dict[str, Any]] = []
    for table in tables:
        for record in table.records:
            row = {k: v for k, v in record.values.items() if k not in _INTERNAL_KEYS}
            if "_time" in row:
                row["time"] = row.pop("_time")
            rows.append(row)
    return rows


# --------------------------------------------------------------------------
# InfluxDB implementation
# --------------------------------------------------------------------------
class InfluxRepository:
    def __init__(self, client: InfluxDBClient, *, raw_bucket: str, events_bucket: str) -> None:
        self._client = client
        self._raw = raw_bucket
        self._events = events_bucket
        self._query_api = client.query_api()
        self._write_api = client.write_api(write_options=SYNCHRONOUS)

    async def _rows(self, flux: str) -> list[dict[str, Any]]:
        # influxdb_client is synchronous: run it off the event loop.
        return rows_from_tables(await asyncio.to_thread(self._query_api.query, flux))

    async def ping(self) -> bool:
        try:
            return bool(await asyncio.to_thread(self._client.ping))
        except Exception:  # noqa: BLE001  any failure means "not healthy"
            return False

    async def telemetry(
        self, service: ServiceName | None, window_minutes: int
    ) -> list[TelemetryPoint]:
        rows = await self._rows(telemetry_flux(self._raw, service, window_minutes))
        return [TelemetryPoint.model_validate(r) for r in rows]

    async def latest_forecasts(self, service: ServiceName | None) -> list[ForecastPoint]:
        rows = await self._rows(forecasts_flux(self._raw, service))
        return [ForecastPoint.model_validate(r) for r in rows]

    async def latest_replicas(self, service: ServiceName | None) -> list[ReplicaState]:
        rows = await self._rows(replicas_flux(self._events, service))
        return [ReplicaState.model_validate(r) for r in rows]

    async def events(self, query: EventQuery) -> list[ScalingEvent]:
        rows = await self._rows(events_flux(self._events, query))
        return [ScalingEvent.model_validate(r) for r in rows]

    async def controls_rows(self) -> list[ControlsRow]:
        rows = await self._rows(controls_flux(self._events))
        return [
            ControlsRow(
                time=r.get("time"), alpha=r.get("alpha"), auto_scaling=r.get("auto_scaling")
            )
            for r in rows
        ]

    async def write_controls(
        self, *, at: datetime, alpha: float | None = None, auto_scaling: bool | None = None
    ) -> None:
        if alpha is None and auto_scaling is None:
            return  # nothing to write; a point with no fields is invalid
        point = Point("operator_controls").time(at, WritePrecision.MS)
        if alpha is not None:
            point = point.field("alpha", float(alpha))
        if auto_scaling is not None:
            point = point.field("auto_scaling", bool(auto_scaling))
        await asyncio.to_thread(self._write_api.write, bucket=self._events, record=point)

    async def close(self) -> None:
        self._client.close()
