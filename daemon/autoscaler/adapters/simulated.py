"""The ``Actuator`` for Docker Compose and tests: nothing to scale, so it
waits a moment (a real rollout takes time) and reports success."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence


class SimulatedActuator:
    def __init__(self, delay_s: float = 2.0) -> None:
        self.delay_s = delay_s
        self.applied: dict[str, int] = {}

    async def current_replicas(self, services: Sequence[str]) -> dict[str, int]:
        return {}  # nothing real to read: the registry keeps its defaults

    async def set_replicas(self, service: str, replicas: int) -> None:
        await asyncio.sleep(self.delay_s)
        self.applied[service] = replicas
