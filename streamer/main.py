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
import json
import logging
import math
import os
import random
import signal
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Final, Awaitable

from aiokafka import AIOKafkaProducer  # type: ignore[import]
from aiokafka.errors import KafkaConnectionError, KafkaError  # type: ignore[import]

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
KAFKA_BOOTSTRAP: Final[str] = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:29092")
TELEMETRY_TOPIC: Final[str] = os.getenv("TELEMETRY_TOPIC", "system-telemetry")
TICK_INTERVAL_S: Final[float] = 1.0

FLASH_SALE_PERIOD_S: Final[float] = 300.0   # every 5 minutes
FLASH_SALE_DURATION_S: Final[float] = 60.0
FLASH_SALE_PEAK_RPS: Final[float] = 1200.0
FLASH_SALE_PEAK_CPU: Final[float] = 92.0
FLASH_SALE_EXP_K: Final[float] = 4.0        # steepness of the exponential ramp

MEMORY_LEAK_PERIOD_S: Final[float] = 420.0  # every 7 minutes
MEMORY_LEAK_CEILING: Final[float] = 95.0
MEMORY_LEAK_RATE_PCT_S: Final[float] = (MEMORY_LEAK_CEILING - 45.0) / 300.0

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
    return logging.getLogger("streamer")


logger = configure_logging()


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


SERVICES: Final[tuple[ServiceProfile, ...]] = (
    ServiceProfile(name="auth-service"),
    ServiceProfile(name="payment-gateway"),
    ServiceProfile(name="order-api"),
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
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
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
    last_error: Exception | None = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=json_serializer,
            key_serializer=utf8_serializer,
            acks=1,
            linger_ms=5,
        )
        try:
            await producer.start()
            logger.info("Connected to Redpanda at %s (attempt %d)", KAFKA_BOOTSTRAP, attempt)
            return producer
        except (KafkaConnectionError, KafkaError, OSError) as exc:
            last_error = exc
            await producer.stop()
            if attempt == MAX_ATTEMPTS:
                break
            delay = RETRY_DELAYS_S[min(attempt - 1, len(RETRY_DELAYS_S) - 1)]
            logger.warning(
                "Redpanda unavailable (attempt %d/%d): %s — retrying in %.0fs",
                attempt, MAX_ATTEMPTS, exc, delay,
            )
            await asyncio.sleep(delay)
    raise SystemExit(f"FATAL: could not reach Redpanda after {MAX_ATTEMPTS} attempts: {last_error}")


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
                    producer.send_and_wait(  # type: ignore[misc]
                        TELEMETRY_TOPIC, value=payload, key=payload["service_name"]
                    )
                    for payload in payloads
                ]
                await asyncio.gather(*coros)
            except KafkaError:
                logger.exception("Failed to publish telemetry batch; will retry next tick")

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
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=sleep_for)
            except asyncio.TimeoutError:
                pass
    finally:
        await producer.stop()
        logger.info("Producer stopped cleanly")


async def main() -> None:
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)
    logger.info(
        "Telemetry streamer starting: topic=%s services=%s",
        TELEMETRY_TOPIC,
        [profile.name for profile in SERVICES],
    )
    await stream_forever(stop_event)


if __name__ == "__main__":
    asyncio.run(main())
