"""What the engine needs from the outside world, as structural Protocols.

The service depends on these, never on aiokafka or influxdb_client. The
real implementations live in ``adapters/``; tests pass in-memory fakes.
Swapping InfluxDB for Prometheus/Postgres, or Kafka for another broker,
means writing one adapter and changing the composition root, not the engine.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping, Sequence
from datetime import datetime
from typing import Literal, Protocol

from .domain import ControlsUpdate, Forecast, Metric, ScalingEvent, TelemetryReading

# Every store write the engine makes. A closed set, so a typo is a type error
# and the metrics adapter can create each failure counter at zero up front.
StoreOperation = Literal["write_reading", "write_forecasts", "write_replica_state", "write_event"]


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


class ActuationError(Exception):
    """The replica change was not applied (refused, timed out, unreachable)."""


class Actuator(Protocol):
    """Applies replica decisions to something real.

    The engine decides and keeps the bookkeeping (``ReplicaRegistry``); the
    actuator only carries a decision out. Implementations: a simulation for
    Docker Compose and tests, and the Kubernetes API (``adapters/kubernetes.py``).
    """

    async def current_replicas(self, services: Sequence[str]) -> dict[str, int]:
        """Actual counts, for reconciling the registry at startup. Services the
        actuator doesn't know are left out."""
        ...

    async def set_replicas(self, service: str, replicas: int) -> None:
        """Apply the count, or raise ``ActuationError``. Idempotent."""
        ...


class EngineMetrics(Protocol):
    """What the engine reports about itself (observability as a port).

    The engine calls these at the points that matter operationally; it never
    imports a metrics library. ``adapters/prometheus.py`` exports them, and
    tests assert on them with a recording fake.
    """

    def reading_ingested(self, service: str) -> None: ...

    def reading_dropped(self) -> None: ...

    def forecast_made(self, service: str, forecast: Forecast) -> None: ...

    def scaling_event(self, event: ScalingEvent) -> None: ...

    def replicas_observed(self, counts: Mapping[str, int]) -> None: ...

    def tick_completed(self, duration_s: float) -> None: ...

    def store_write_failed(self, operation: StoreOperation) -> None: ...


class NullMetrics:
    """The default ``EngineMetrics``: records nothing."""

    def reading_ingested(self, service: str) -> None:
        pass

    def reading_dropped(self) -> None:
        pass

    def forecast_made(self, service: str, forecast: Forecast) -> None:
        pass

    def scaling_event(self, event: ScalingEvent) -> None:
        pass

    def replicas_observed(self, counts: Mapping[str, int]) -> None:
        pass

    def tick_completed(self, duration_s: float) -> None:
        pass

    def store_write_failed(self, operation: StoreOperation) -> None:
        pass
