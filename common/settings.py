"""Typed, validated configuration from environment variables.

Each service instantiates exactly one class below, so it only sees the
settings it needs (least privilege): only the daemon and the API receive
the InfluxDB token; the dashboard reaches data through the API, with the
API key, and the streamer receives neither.

Field names map to environment variables case-insensitively:
``influx_token`` <- ``INFLUX_TOKEN``. Values are validated once at startup,
so a bad config fails fast with a message naming the variable, instead of
surfacing later as a confusing connection error.

Secrets have no defaults (fail closed) and are ``SecretStr``: they print as
``**********`` in reprs, logs and tracebacks; call ``.get_secret_value()``
only where the raw value is handed to a client library.
"""

from __future__ import annotations

from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class _Base(BaseSettings):
    # extra="ignore": containers also carry PATH, HOSTNAME, etc.
    model_config = SettingsConfigDict(extra="ignore")


class KafkaSettings(_Base):
    kafka_bootstrap_servers: str = "redpanda:29092"
    telemetry_topic: str = "system-telemetry"


class InfluxSettings(_Base):
    influx_url: str = "http://influxdb:8086"
    influx_token: SecretStr = Field(min_length=1)  # required
    influx_org: str = "autoscaler-org"
    raw_bucket: str = "telemetry_raw"
    events_bucket: str = "autoscaling_events"


class MetricsSettings(_Base):
    # Prometheus endpoint for services that have no HTTP API of their own.
    metrics_port: int = Field(default=9100, ge=1, le=65535)


class StreamerSettings(KafkaSettings, MetricsSettings):
    pass


class DaemonSettings(KafkaSettings, InfluxSettings, MetricsSettings):
    # Where scaling decisions go: "simulated" (Docker Compose, tests) or
    # "kubernetes" (scale one Deployment per service via the API server,
    # using the pod's service account). Unknown values are rejected at startup.
    actuator: Literal["simulated", "kubernetes"] = "simulated"
    # Which model decides: "auto" = Holt-Winters once it has found a season,
    # linear before that and as a safety net; "linear" = the linear model
    # only, a one-setting fallback (ADR-0015).
    forecaster: Literal["auto", "linear"] = "auto"
    k8s_namespace: str = Field(
        default="aegis-workloads", pattern=r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
    )


class DashboardSettings(_Base):
    # The dashboard is an API client: no database credentials.
    api_url: str = "http://api:8000"
    api_key: SecretStr = Field(min_length=1)  # required
    api_timeout_s: float = Field(default=5.0, gt=0, le=60)


class ApiSettings(InfluxSettings):
    api_key: SecretStr = Field(min_length=1)  # required; empty is rejected too
