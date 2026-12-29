"""Predictive autoscaling daemon: composition root.

Consumes telemetry from Redpanda, keeps a trailing 60 s window per service,
and every 5 s fits a linear model per metric to forecast T+15 minutes.
Confident projected breaches (R² above the operator-tunable gate) become
scaling events in InfluxDB, applied by an actuator: simulated by default,
or real Deployments through the Kubernetes API (ACTUATOR=kubernetes).

The engine lives in the ``autoscaler`` package (see its __init__ for the
layers). This file is the only place that reads configuration and picks
concrete adapters, then hands them to the engine and handles signals.
"""

from __future__ import annotations

import asyncio
import signal

from autoscaler.adapters.influx import InfluxStore
from autoscaler.adapters.kafka import KafkaTelemetrySource
from autoscaler.adapters.prometheus import PrometheusMetrics
from autoscaler.adapters.simulated import SimulatedActuator
from autoscaler.ports import Actuator
from autoscaler.service import EngineConfig, PredictorDaemon
from common.constants import SERVICES
from common.influx import connect_influx
from common.logs import configure_logging
from common.settings import DaemonSettings

logger = configure_logging("predictor", quiet=("aiokafka",))


async def main() -> None:
    settings = DaemonSettings()
    config = EngineConfig(forecaster=settings.forecaster)
    metrics = PrometheusMetrics()
    # Up first, so the endpoint (and the healthcheck reading it) is
    # available while connections are still being retried.
    metrics.serve(settings.metrics_port)

    client = await connect_influx(
        url=settings.influx_url,
        token=settings.influx_token.get_secret_value(),
        org=settings.influx_org,
        logger=logger,
    )
    store = InfluxStore(
        client,
        org=settings.influx_org,
        raw_bucket=settings.raw_bucket,
        events_bucket=settings.events_bucket,
    )
    await store.ensure_bucket(settings.events_bucket)
    source = await KafkaTelemetrySource.connect(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.telemetry_topic,
        default_replicas=config.replicas.min_replicas,
        metrics=metrics,
    )

    actuator: Actuator
    if settings.actuator == "kubernetes":
        from autoscaler.adapters.kubernetes import KubernetesActuator

        actuator = KubernetesActuator(settings.k8s_namespace)
        logger.info("Actuator: Kubernetes Deployments in namespace %s", settings.k8s_namespace)
    else:
        actuator = SimulatedActuator(config.actuation_delay_s)

    daemon = PredictorDaemon(
        source, store, services=SERVICES, config=config, metrics=metrics, actuator=actuator
    )
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, daemon.request_stop)

    logger.info(
        "Predictor daemon online: window=%.0fs horizon=%.0fs cpu_gate=%.1f rps_gate=%.0f",
        config.window_s,
        config.horizon_s,
        config.thresholds.cpu,
        config.thresholds.rps,
    )
    await daemon.run()


if __name__ == "__main__":
    asyncio.run(main())
