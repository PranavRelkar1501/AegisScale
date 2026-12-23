"""In-memory replica bookkeeping: what the engine believes each service runs.

Applying the counts is the ``Actuator``'s job (see ``ports.py``)."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass


@dataclass(frozen=True)
class ReplicaLimits:
    min_replicas: int = 2
    max_replicas: int = 10
    scale_out_step: int = 3
    scale_in_idle_s: float = 180.0


class ReplicaRegistry:
    """Replica counts per service, guarded by an asyncio lock.

    ``clock`` is injectable (monotonic seconds) so the scale-in idle period
    can be tested without sleeping.
    """

    def __init__(
        self,
        services: Iterable[str],
        limits: ReplicaLimits = ReplicaLimits(),
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.limits = limits
        self._clock = clock
        self._lock = asyncio.Lock()
        self._counts = dict.fromkeys(services, limits.min_replicas)
        self._last_change = {svc: float("-inf") for svc in self._counts}

    async def scale_out(self, service: str) -> tuple[int, int]:
        async with self._lock:
            before = self._counts[service]
            after = min(self.limits.max_replicas, before + self.limits.scale_out_step)
            self._counts[service] = after
            self._last_change[service] = self._clock()
            return before, after

    async def maybe_scale_in(self, service: str) -> tuple[int, int] | None:
        """Drop one replica after a quiet period, back toward the floor."""
        async with self._lock:
            before = self._counts[service]
            idle = self._clock() - self._last_change[service]
            if before > self.limits.min_replicas and idle > self.limits.scale_in_idle_s:
                self._counts[service] = before - 1
                self._last_change[service] = self._clock()
                return before, before - 1
            return None

    async def restore(self, service: str, *, expected: int, count: int) -> bool:
        """Undo a change the actuator failed to apply, so the registry never
        claims replicas that don't exist. Compare-and-set: if the count moved
        on since (another decision landed), that newer decision wins."""
        async with self._lock:
            if self._counts[service] != expected:
                return False
            self._counts[service] = count
            return True

    async def seed(self, counts: dict[str, int]) -> None:
        """Adopt actual counts at startup (clamped to the limits), so a
        restarted daemon doesn't forget a scale-out it made earlier."""
        async with self._lock:
            for service, count in counts.items():
                if service in self._counts:
                    lo, hi = self.limits.min_replicas, self.limits.max_replicas
                    self._counts[service] = max(lo, min(hi, count))

    async def count(self, service: str) -> int:
        async with self._lock:
            return self._counts[service]

    async def snapshot(self) -> dict[str, int]:
        async with self._lock:
            return dict(self._counts)
