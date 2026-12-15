"""What the engine needs from the outside world, as structural Protocols.

The service depends on these, never on aiokafka or influxdb_client. The
real implementations live in ``adapters/``; tests pass in-memory fakes.
Swapping InfluxDB for Prometheus/Postgres, or Kafka for another broker,
means writing one adapter and changing the composition root, not the engine.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping
from datetime import datetime
from typing import Protocol

from .domain import ControlsUpdate, Forecast, Metric, ScalingEvent, TelemetryReading


class TelemetrySource(Protocol):
    """A stream of validated readings (malformed messages already dropped)."""

    def __aiter__(self) -> AsyncIterator[TelemetryReading]: ...

    async def stop(self) -> None: ...


class TelemetryStore(Protocol):
    async def write_reading(self, reading: TelemetryReading) -> None: ...

    async def write_forecasts(
        self,
        service: str,
        forecasts: Mapping[Metric, Forecast],
        *,
        horizon_s: float,
        at: datetime,
    ) -> None: ...


class EventStore(Protocol):
    async def write_event(self, event: ScalingEvent) -> None: ...

    async def write_replica_state(self, counts: Mapping[str, int], at: datetime) -> None: ...


class ControlsSource(Protocol):
    async def read_controls(self) -> list[ControlsUpdate]: ...


class Store(TelemetryStore, EventStore, ControlsSource, Protocol):
    """Everything the engine persists or reads; one backend may provide all."""

    async def close(self) -> None: ...
