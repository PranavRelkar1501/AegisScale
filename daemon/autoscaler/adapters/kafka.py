"""Telemetry from Redpanda/Kafka, parsed into domain readings."""

from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator
from datetime import datetime
from typing import Any

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaError

from common.retry import retry_with_backoff

from ..domain import Sample, TelemetryReading
from ..ports import EngineMetrics, NullMetrics

logger = logging.getLogger(__name__)

CONSUMER_GROUP = "predictor-daemon"


def parse_reading(payload: Any, *, default_replicas: int) -> TelemetryReading | None:
    """Validate one telemetry message; None if it is malformed.

    The boundary is where untrusted input becomes typed domain data, so
    nothing past this point has to handle missing keys or bad types.
    """
    try:
        metrics = payload["metrics"]
        ts = datetime.fromisoformat(str(payload["timestamp"]).replace("Z", "+00:00"))
        return TelemetryReading(
            service=str(payload["service_name"]),
            sample=Sample(
                ts=ts.timestamp(),
                cpu=float(metrics["cpu_percentage"]),
                ram=float(metrics["ram_percentage"]),
                rps=float(metrics["requests_per_second"]),
            ),
            current_replicas=int(payload.get("current_replicas", default_replicas)),
        )
    except (KeyError, TypeError, ValueError, AttributeError):
        return None


class KafkaTelemetrySource:
    """``TelemetrySource`` over an aiokafka consumer."""

    def __init__(
        self,
        consumer: AIOKafkaConsumer,
        *,
        default_replicas: int,
        metrics: EngineMetrics | None = None,
    ) -> None:
        self._consumer = consumer
        self._default_replicas = default_replicas
        self._metrics: EngineMetrics = metrics or NullMetrics()

    async def __aiter__(self) -> AsyncIterator[TelemetryReading]:
        async for message in self._consumer:
            reading = parse_reading(message.value, default_replicas=self._default_replicas)
            if reading is None:
                self._metrics.reading_dropped()
                logger.warning("Dropping malformed telemetry payload: %s", message.value)
                continue
            yield reading

    async def stop(self) -> None:
        await self._consumer.stop()

    @classmethod
    async def connect(
        cls,
        *,
        bootstrap_servers: str,
        topic: str,
        default_replicas: int,
        metrics: EngineMetrics | None = None,
    ) -> KafkaTelemetrySource:
        """Start a consumer, retrying with backoff while the broker boots."""

        async def attempt() -> AIOKafkaConsumer:
            consumer = AIOKafkaConsumer(
                topic,
                bootstrap_servers=bootstrap_servers,
                group_id=CONSUMER_GROUP,
                value_deserializer=_decode_json,
                auto_offset_reset="latest",
                enable_auto_commit=True,
            )
            try:
                await consumer.start()
            except BaseException:
                await consumer.stop()
                raise
            return consumer

        consumer = await retry_with_backoff(
            attempt,
            target=f"Redpanda at {bootstrap_servers}",
            logger=logger,
            retry_on=(KafkaError, OSError),  # KafkaConnectionError is a KafkaError
        )
        return cls(consumer, default_replicas=default_replicas, metrics=metrics)


def _decode_json(raw: bytes) -> Any:
    # A non-JSON message must be dropped, not crash the consumer loop:
    # deserializer errors would surface from `async for` and kill ingest.
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
