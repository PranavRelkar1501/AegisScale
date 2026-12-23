"""Adapter tests: the Kafka parsing boundary and the InfluxDB record contract.

The InfluxDB measurement/field names are a contract with the API and the
dashboard, which query the same buckets, so they are pinned here.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any

import pytest
from prometheus_client import CollectorRegistry, generate_latest

from autoscaler.adapters.influx import (
    InfluxStore,
    controls_updates,
    event_point,
    forecast_point,
    reading_point,
)
from autoscaler.adapters.kafka import KafkaTelemetrySource, _decode_json, parse_reading
from autoscaler.adapters.prometheus import LAST_TICK_METRIC, PrometheusMetrics
from autoscaler.domain import Action, Forecast, Sample, ScalingEvent, TelemetryReading
from common.constants import STATUS_PENDING_SCALE_OUT

VALID = {
    "timestamp": "2026-12-15T12:00:00.250Z",
    "service_name": "order-api",
    "metrics": {"cpu_percentage": 41.5, "ram_percentage": 60, "requests_per_second": 512},
    "current_replicas": 4,
}


# --------------------------------------------------------------------------
# Kafka boundary
# --------------------------------------------------------------------------
def test_parse_reading_builds_typed_domain_data():
    reading = parse_reading(VALID, default_replicas=2)
    assert reading == TelemetryReading(
        service="order-api",
        sample=Sample(
            ts=datetime(2026, 12, 15, 12, 0, 0, 250_000, tzinfo=UTC).timestamp(),
            cpu=41.5,
            ram=60.0,
            rps=512.0,
        ),
        current_replicas=4,
    )


def test_parse_reading_defaults_missing_replica_count():
    payload = {k: v for k, v in VALID.items() if k != "current_replicas"}
    reading = parse_reading(payload, default_replicas=2)
    assert reading is not None and reading.current_replicas == 2


@pytest.mark.parametrize(
    "payload",
    [
        None,  # undecodable message
        "not a dict",
        {**VALID, "metrics": {"cpu_percentage": 1}},  # missing fields
        {**VALID, "timestamp": "yesterday"},
        {**VALID, "metrics": {**VALID["metrics"], "cpu_percentage": "high"}},
    ],
)
def test_parse_reading_rejects_malformed_payloads(payload):
    assert parse_reading(payload, default_replicas=2) is None


def test_non_json_bytes_decode_to_none_instead_of_raising():
    # A deserializer exception surfaces from `async for` and would kill ingest.
    assert _decode_json(b"\xff\xfe not json") is None
    assert _decode_json(b'{"a": 1}') == {"a": 1}


def test_kafka_source_skips_malformed_messages():
    class _Msg:
        def __init__(self, value: Any) -> None:
            self.value = value

    class _Consumer:
        async def __aiter__(self):
            for value in (None, VALID, {"junk": True}):
                yield _Msg(value)

    async def collect() -> list[TelemetryReading]:
        source = KafkaTelemetrySource(_Consumer(), default_replicas=2)  # type: ignore[arg-type]
        return [r async for r in source]

    readings = asyncio.run(collect())
    assert [r.service for r in readings] == ["order-api"]


# --------------------------------------------------------------------------
# InfluxDB contract
# --------------------------------------------------------------------------
def test_reading_point_line_protocol():
    reading = parse_reading(VALID, default_replicas=2)
    assert reading is not None
    line = reading_point(reading).to_line_protocol()
    assert line.startswith("telemetry,service_name=order-api ")
    for field in (
        "cpu_percentage=41.5",
        "ram_percentage=60",
        "requests_per_second=512",
        "current_replicas=4i",
    ):
        assert field in line
    assert line.endswith(" 1797336000250")  # epoch ms, no float rounding loss


def test_forecast_point_has_a_value_and_confidence_per_metric():
    forecast = Forecast(
        metric="cpu", current_value=50, predicted_value=91.0, confidence=0.88, slope_per_s=0.1
    )
    line = forecast_point(
        "order-api", {"cpu": forecast}, horizon_s=900, at=datetime(2026, 12, 15, tzinfo=UTC)
    ).to_line_protocol()
    assert line.startswith("forecast,service_name=order-api ")
    assert "cpu_forecast=91" in line and "cpu_confidence=0.88" in line
    assert "horizon_seconds=900" in line


def test_event_point_fields_match_what_api_and_dashboard_read():
    at = datetime(2026, 12, 15, 12, tzinfo=UTC)
    event = ScalingEvent(
        event_id="evt_0123456789ab_scale_out",
        service="order-api",
        action=Action.SCALE_OUT,
        status=STATUS_PENDING_SCALE_OUT,
        trigger_ts=at,
        predicted_breach_time=at,
        metric_context="RPS projected",
        replicas_before=2,
        replicas_after=5,
    )
    line = event_point(event).to_line_protocol()
    assert line.startswith("scaling_event,scaling_action=SCALE_OUT,target_service=order-api ")
    for field in (
        'event_id="evt_0123456789ab_scale_out"',
        'system_status="PENDING_MOCK_SCALE_OUT"',
        "replicas_before=2i",
        "replicas_after=5i",
        'metric_context="RPS projected"',
    ):
        assert field in line


def test_controls_updates_parse_pivoted_rows_with_missing_fields():
    t = datetime(2026, 12, 15, tzinfo=UTC)

    class _Record:
        def __init__(self, **values: Any) -> None:
            self.values = values

        def get_time(self) -> datetime:
            return t

    class _Table:
        records = (_Record(alpha=0.4, auto_scaling=None), _Record(alpha=None, auto_scaling=True))

    updates = controls_updates([_Table()])
    assert [(u.alpha, u.auto_scaling) for u in updates] == [(0.4, None), (None, True)]


def test_influx_store_routes_records_to_the_right_buckets():
    written: list[tuple[str, Any]] = []

    class _Client:
        def write_api(self, **_: Any) -> Any:
            return self

        def query_api(self) -> Any:
            return self

        def write(self, *, bucket: str, record: Any) -> None:
            written.append((bucket, record))

    store = InfluxStore(_Client(), org="o", raw_bucket="raw", events_bucket="events")  # type: ignore[arg-type]
    reading = parse_reading(VALID, default_replicas=2)
    assert reading is not None

    async def scenario() -> None:
        await store.write_reading(reading)
        await store.write_forecasts("order-api", {}, horizon_s=900, at=datetime.now(UTC))
        await store.write_replica_state({"order-api": 3}, datetime.now(UTC))

    asyncio.run(scenario())
    # Empty forecasts are skipped rather than written as a field-less point.
    assert [bucket for bucket, _ in written] == ["raw", "events"]


# --------------------------------------------------------------------------
# Prometheus metrics adapter
# --------------------------------------------------------------------------
def test_actuation_failure_counters_exist_at_zero_for_every_service():
    registry = CollectorRegistry()
    PrometheusMetrics(registry)
    for service in ("auth-service", "payment-gateway", "order-api"):
        labels = {"service": service, "action": "SCALE_OUT", "status": "ACTUATION_FAILED"}
        assert registry.get_sample_value("aegis_daemon_scaling_events_total", labels) == 0


def test_store_failure_counters_exist_at_zero_before_any_failure():
    # Otherwise the first failure creates the series at 1, increase() sees one
    # sample, and the AegisStoreWritesFailing alert never fires for it.
    registry = CollectorRegistry()
    PrometheusMetrics(registry)
    for operation in ("write_reading", "write_forecasts", "write_replica_state", "write_event"):
        value = registry.get_sample_value(
            "aegis_daemon_store_write_failures_total", {"operation": operation}
        )
        assert value == 0, operation


def test_prometheus_metrics_export_engine_activity():
    registry = CollectorRegistry()  # isolated from the process-wide default
    m = PrometheusMetrics(registry)
    at = datetime(2026, 12, 15, 12, tzinfo=UTC)
    m.reading_ingested("order-api")
    m.reading_ingested("order-api")
    m.reading_dropped()
    m.forecast_made("order-api", Forecast("cpu", 50, 91.0, 0.88, 0.1))
    m.scaling_event(
        ScalingEvent(
            event_id="evt_x_scale_out",
            service="order-api",
            action=Action.SCALE_OUT,
            status=STATUS_PENDING_SCALE_OUT,
            trigger_ts=at,
            predicted_breach_time=at,
            metric_context="",
            replicas_before=2,
            replicas_after=5,
        )
    )
    m.replicas_observed({"order-api": 5})
    m.tick_completed(0.02)
    m.store_write_failed("write_event")

    def value(name: str, **labels: str) -> float | None:
        return registry.get_sample_value(name, labels)

    assert value("aegis_daemon_readings_total", service="order-api") == 2
    assert value("aegis_daemon_readings_dropped_total") == 1
    assert value("aegis_daemon_forecast_value", service="order-api", metric="cpu") == 91.0
    assert value("aegis_daemon_forecast_confidence", service="order-api", metric="cpu") == 0.88
    assert (
        value(
            "aegis_daemon_scaling_events_total",
            service="order-api",
            action="SCALE_OUT",
            status=STATUS_PENDING_SCALE_OUT,
        )
        == 1
    )
    assert value("aegis_daemon_replicas", service="order-api") == 5
    assert value("aegis_daemon_prediction_tick_seconds_count") == 1
    assert value("aegis_daemon_store_write_failures_total", operation="write_event") == 1
    assert (value(LAST_TICK_METRIC) or 0) > 0
    # Event ids never become label values (unbounded cardinality).
    assert b"evt_x_scale_out" not in generate_latest(registry)


def test_kafka_source_counts_dropped_messages():
    class _Msg:
        def __init__(self, value: Any) -> None:
            self.value = value

    class _Consumer:
        async def __aiter__(self):
            for value in (None, VALID, {"junk": True}):
                yield _Msg(value)

    class _Metrics:
        dropped = 0

        def reading_dropped(self) -> None:
            self.dropped += 1

    metrics = _Metrics()

    async def collect() -> None:
        source = KafkaTelemetrySource(_Consumer(), default_replicas=2, metrics=metrics)  # type: ignore[arg-type]
        _ = [r async for r in source]

    asyncio.run(collect())
    assert metrics.dropped == 2
