"""Prometheus implementation of the ``EngineMetrics`` port.

Labels are bounded sets (service names, metric names, actions, statuses,
store operations), never ids or free text, so the series count stays fixed.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import get_args

from prometheus_client import REGISTRY, CollectorRegistry, Counter, Gauge, Histogram
from prometheus_client import start_http_server as _start_http_server

from common.constants import SERVICES, STATUS_ACTUATION_FAILED

from ..domain import FORECAST_MODELS, Action, Forecast, ScalingEvent
from ..ports import StoreOperation

LAST_TICK_METRIC = "aegis_daemon_last_tick_timestamp_seconds"


class PrometheusMetrics:
    def __init__(self, registry: CollectorRegistry = REGISTRY) -> None:
        self.registry = registry
        self.readings = Counter(
            "aegis_daemon_readings_total",
            "Telemetry readings ingested",
            ["service"],
            registry=registry,
        )
        self.dropped = Counter(
            "aegis_daemon_readings_dropped_total",
            "Malformed telemetry messages dropped at the Kafka boundary",
            registry=registry,
        )
        self.forecast_value = Gauge(
            "aegis_daemon_forecast_value",
            "Latest T+horizon forecast",
            ["service", "metric"],
            registry=registry,
        )
        self.forecast_confidence = Gauge(
            "aegis_daemon_forecast_confidence",
            "Confidence of the latest forecast (0-1): R² (linear) or P(breach) (Holt-Winters)",
            ["service", "metric"],
            registry=registry,
        )
        self.forecasts = Counter(
            "aegis_daemon_forecasts_total",
            "Forecasts made, by the model that made them",
            ["service", "model"],
            registry=registry,
        )
        # At zero from the start: a series that doesn't exist yet can't show
        # the moment the daemon switches from linear to Holt-Winters.
        for service in SERVICES:
            for model in FORECAST_MODELS:
                self.forecasts.labels(service, model)
        self.events = Counter(
            "aegis_daemon_scaling_events_total",
            "Scaling event records written, by lifecycle status",
            ["service", "action", "status"],
            registry=registry,
        )
        # At zero from the start, so the first refused scale-out fires its alert
        # (same reason as the store-failure counters below).
        for service in SERVICES:
            self.events.labels(service, Action.SCALE_OUT.value, STATUS_ACTUATION_FAILED)
        self.replicas = Gauge(
            "aegis_daemon_replicas",
            "Current replica count (mock registry)",
            ["service"],
            registry=registry,
        )
        self.tick_seconds = Histogram(
            "aegis_daemon_prediction_tick_seconds",
            "Duration of one prediction tick (all services)",
            buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
            registry=registry,
        )
        self.last_tick = Gauge(
            LAST_TICK_METRIC,
            "Unix time the last prediction tick completed (liveness)",
            registry=registry,
        )
        self.store_failures = Counter(
            "aegis_daemon_store_write_failures_total",
            "Writes to the store that failed and were skipped",
            ["operation"],
            registry=registry,
        )
        # A labelled counter doesn't exist until its first inc(), and increase()
        # needs two samples: the first failure would never fire the alert or
        # show on the dashboard. Exporting every operation at 0 from the start
        # fixes both.
        for operation in get_args(StoreOperation):
            self.store_failures.labels(operation)

    def reading_ingested(self, service: str) -> None:
        self.readings.labels(service).inc()

    def reading_dropped(self) -> None:
        self.dropped.inc()

    def forecast_made(self, service: str, forecast: Forecast) -> None:
        self.forecast_value.labels(service, forecast.metric).set(forecast.predicted_value)
        self.forecast_confidence.labels(service, forecast.metric).set(forecast.confidence)
        self.forecasts.labels(service, forecast.model).inc()

    def scaling_event(self, event: ScalingEvent) -> None:
        self.events.labels(event.service, event.action.value, event.status).inc()

    def replicas_observed(self, counts: Mapping[str, int]) -> None:
        for service, count in counts.items():
            self.replicas.labels(service).set(count)

    def tick_completed(self, duration_s: float) -> None:
        self.tick_seconds.observe(duration_s)
        self.last_tick.set_to_current_time()

    def store_write_failed(self, operation: StoreOperation) -> None:
        self.store_failures.labels(operation).inc()

    def serve(self, port: int) -> None:
        """Expose /metrics on ``port`` from a daemon thread."""
        _start_http_server(port, registry=self.registry)
