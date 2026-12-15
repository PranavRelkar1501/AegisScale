"""Asynchronous telemetry streamer.

Simulates a live three-service cluster (auth-service, payment-gateway,
order-api) and pushes one telemetry payload per service per second into the
Redpanda topic ``system-telemetry``.

Anomaly schedule:
  * order-api     — every 5 minutes a flash-sale window: RPS ramps
                    exponentially toward 1200 while CPU climbs linearly to 92%.
  * auth-service  — every 7 minutes a memory-leak cycle: RAM rises
                    monotonically until 95%, then hard-resets (simulated
                    crash/restart).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
import random
import signal
import time
from collections.abc import Awaitable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from prometheus_client import Counter, Gauge, start_http_server

from common.constants import SERVICES as SERVICE_NAMES
from common.logs import configure_logging
from common.retry import retry_with_backoff
from common.settings import StreamerSettings

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
settings = StreamerSettings()
KAFKA_BOOTSTRAP: Final[str] = settings.kafka_bootstrap_servers
TELEMETRY_TOPIC: Final[str] = settings.telemetry_topic
TICK_INTERVAL_S: Final[float] = 1.0

FLASH_SALE_PERIOD_S: Final[float] = 300.0  # every 5 minutes
FLASH_SALE_DURATION_S: Final[float] = 60.0
FLASH_SALE_PEAK_RPS: Final[float] = 1200.0
FLASH_SALE_PEAK_CPU: Final[float] = 92.0
FLASH_SALE_EXP_K: Final[float] = 4.0  # steepness of the exponential ramp

MEMORY_LEAK_PERIOD_S: Final[float] = 420.0  # every 7 minutes
MEMORY_LEAK_CEILING: Final[float] = 95.0
MEMORY_LEAK_RATE_PCT_S: Final[float] = (MEMORY_LEAK_CEILING - 45.0) / 300.0

logger = configure_logging("streamer")

# Prometheus metrics (served on settings.metrics_port).
PUBLISHED = Counter("aegis_streamer_published_total", "Telemetry payloads published", ["service"])
PUBLISH_FAILURES = Counter(
    "aegis_streamer_publish_failures_total", "Telemetry batches that failed to publish"
)
LAST_PUBLISH_METRIC: Final[str] = "aegis_streamer_last_publish_timestamp_seconds"
LAST_PUBLISH = Gauge(LAST_PUBLISH_METRIC, "Unix time of the last successful batch (liveness)")


# --------------------------------------------------------------------------
# Service load profiles
# --------------------------------------------------------------------------
@dataclass(frozen=True)
class ServiceProfile:
    name: str
    cpu_mean: float = 30.0
    cpu_std: float = 5.0
    ram_mean: float = 45.0
    ram_std: float = 3.0
    rps_mean: float = 120.0
    rps_std: float = 15.0
    replicas: int = 2


SERVICES: Final[tuple[ServiceProfile, ...]] = tuple(
    ServiceProfile(name=name) for name in SERVICE_NAMES
)


def _clamp(value: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, value))


def sample_metrics(profile: ServiceProfile, elapsed_s: float) -> dict[str, float | int]:
    """Sample one telemetry point, layering anomaly profiles on the baseline."""
    cpu = random.gauss(profile.cpu_mean, profile.cpu_std)
    ram = random.gauss(profile.ram_mean, profile.ram_std)
    rps = random.gauss(profile.rps_mean, profile.rps_std)

    if profile.name == "order-api":
        phase = elapsed_s % FLASH_SALE_PERIOD_S
        if phase < FLASH_SALE_DURATION_S:
            progress = phase / FLASH_SALE_DURATION_S
            exp_ramp = (math.exp(FLASH_SALE_EXP_K * progress) - 1.0) / (
                math.exp(FLASH_SALE_EXP_K) - 1.0
            )
            rps = profile.rps_mean + (FLASH_SALE_PEAK_RPS - profile.rps_mean) * exp_ramp
            rps += random.gauss(0.0, profile.rps_std)
            cpu = profile.cpu_mean + (FLASH_SALE_PEAK_CPU - profile.cpu_mean) * progress
            cpu += random.gauss(0.0, 1.5)

    if profile.name == "auth-service":
        phase = elapsed_s % MEMORY_LEAK_PERIOD_S
        leaked = profile.ram_mean + MEMORY_LEAK_RATE_PCT_S * phase
        if leaked <= MEMORY_LEAK_CEILING:
            # Deterministic ramp keeps the leak strictly monotonic.
            ram = leaked
        # Past the ceiling the service has "crashed and restarted": fall back
        # to the noisy baseline sampled above.

    return {
        "cpu_percentage": round(_clamp(cpu, 0.0, 100.0), 2),
        "ram_percentage": round(_clamp(ram, 0.0, 100.0), 2),
        "requests_per_second": int(_clamp(rps, 0.0, FLASH_SALE_PEAK_RPS * 1.2)),
    }


def build_payload(profile: ServiceProfile, elapsed_s: float) -> dict[str, Any]:
    return {
        "timestamp": datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "service_name": profile.name,
        "metrics": sample_metrics(profile, elapsed_s),
        "current_replicas": profile.replicas,
    }


def utf8_serializer(value: str) -> bytes:
    return value.encode("utf-8")


def json_serializer(value: dict[str, Any]) -> bytes:
    return json.dumps(value).encode("utf-8")


# --------------------------------------------------------------------------
# Kafka connectivity with exponential backoff
# --------------------------------------------------------------------------
async def connect_producer() -> AIOKafkaProducer:
    """Connect to Redpanda, retrying with 1s/2s/4s/8s backoff (5 attempts)."""

    async def attempt() -> AIOKafkaProducer:
        producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=json_serializer,
            key_serializer=utf8_serializer,
            acks=1,
            linger_ms=5,
        )
        try:
            await producer.start()
        except BaseException:
            await producer.stop()
            raise
        return producer

    return await retry_with_backoff(
        attempt,
        target=f"Redpanda at {KAFKA_BOOTSTRAP}",
        logger=logger,
        retry_on=(KafkaError, OSError),  # KafkaConnectionError is a KafkaError
    )


# --------------------------------------------------------------------------
# Main streaming loop
# --------------------------------------------------------------------------
async def stream_forever(stop_event: asyncio.Event) -> None:
    producer = await connect_producer()
    start_monotonic = time.monotonic()
    tick = 0
    try:
        while not stop_event.is_set():
            elapsed = time.monotonic() - start_monotonic
            payloads = [build_payload(profile, elapsed) for profile in SERVICES]
            try:
                # Build an explicit list of coroutines so type checkers can
                # determine the argument types for asyncio.gather.
                # Explicitly annotate the list as Awaitable[Any] to help type
                # checkers reason about the heterogeneous coroutine return type.
                coros: list[Awaitable[Any]] = [
                    producer.send_and_wait(
                        TELEMETRY_TOPIC, value=payload, key=payload["service_name"]
                    )
                    for payload in payloads
                ]
                await asyncio.gather(*coros)
            except KafkaError:
                PUBLISH_FAILURES.inc()
                logger.exception("Failed to publish telemetry batch; will retry next tick")
            else:
                for payload in payloads:
                    PUBLISHED.labels(payload["service_name"]).inc()
                LAST_PUBLISH.set_to_current_time()

            tick += 1
            if tick % 30 == 0:
                logger.info(
                    "Published %d telemetry batches (last order-api rps=%s)",
                    tick,
                    payloads[-1]["metrics"]["requests_per_second"],
                )

            # Sleep to the next absolute tick boundary to avoid drift.
            next_deadline = start_monotonic + tick * TICK_INTERVAL_S
            sleep_for = max(0.0, next_deadline - time.monotonic())
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=sleep_for)
    finally:
        await producer.stop()
        logger.info("Producer stopped cleanly")


async def main() -> None:
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)
    start_http_server(settings.metrics_port)
    logger.info(
        "Telemetry streamer starting: topic=%s services=%s",
        TELEMETRY_TOPIC,
        [profile.name for profile in SERVICES],
    )
    await stream_forever(stop_event)


if __name__ == "__main__":
    asyncio.run(main())
