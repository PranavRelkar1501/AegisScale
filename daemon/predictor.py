"""Predictive AI analytics engine.

Consumes raw telemetry from the ``system-telemetry`` Redpanda topic, persists
every point into the ``telemetry_raw`` InfluxDB bucket, maintains a trailing
60-second sliding window per microservice, and every 5 seconds fits a
scikit-learn linear model on the first-order rate of change of CPU / RPS to
forecast T+15 minutes. Projected breaches of 85% capacity with model
confidence (R²) above the operator-tunable gate emit predictive scaling
events into the ``autoscaling_events`` bucket and mutate an in-memory
replica registry (mock scale-out).
"""

from __future__ import annotations

import asyncio
import json
import logging
import signal
import sys
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Coroutine, Final, cast

import numpy as np
from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaConnectionError, KafkaError
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from sklearn.linear_model import LinearRegression
from urllib3.exceptions import HTTPError as Urllib3HTTPError

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
import os

KAFKA_BOOTSTRAP: Final[str] = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:29092")
TELEMETRY_TOPIC: Final[str] = os.getenv("TELEMETRY_TOPIC", "system-telemetry")
INFLUX_URL: Final[str] = os.getenv("INFLUX_URL", "http://influxdb:8086")
INFLUX_TOKEN: Final[str] = os.getenv("INFLUX_TOKEN", "local-dev-super-secret-token")
INFLUX_ORG: Final[str] = os.getenv("INFLUX_ORG", "autoscaler-org")
RAW_BUCKET: Final[str] = os.getenv("RAW_BUCKET", "telemetry_raw")
EVENTS_BUCKET: Final[str] = os.getenv("EVENTS_BUCKET", "autoscaling_events")

SERVICES: Final[tuple[str, ...]] = ("auth-service", "payment-gateway", "order-api")

WINDOW_SECONDS: Final[float] = 60.0
PREDICTION_INTERVAL_S: Final[float] = 5.0
FORECAST_HORIZON_S: Final[float] = 900.0          # T + 15 minutes
MIN_SAMPLES_FOR_FIT: Final[int] = 12

CPU_CAPACITY: Final[float] = 100.0
RPS_CAPACITY: Final[float] = 1060.0               # rated req/s per service
CPU_BREACH_THRESHOLD: Final[float] = 0.85 * CPU_CAPACITY   # 85.0
RPS_BREACH_THRESHOLD: Final[float] = 0.85 * RPS_CAPACITY   # ~900
RAM_PRESSURE_THRESHOLD: Final[float] = 90.0       # anomaly-only alert channel

DEFAULT_ALPHA: Final[float] = 0.30
DEFAULT_CONFIDENCE_GATE: Final[float] = 0.80

MIN_REPLICAS: Final[int] = 2
MAX_REPLICAS: Final[int] = 10
SCALE_OUT_STEP: Final[int] = 3
ALERT_COOLDOWN_S: Final[float] = 90.0
SCALE_IN_IDLE_S: Final[float] = 180.0
MOCK_ACTUATION_DELAY_S: Final[float] = 2.0     # PENDING -> EXECUTED latency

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
    logging.getLogger("aiokafka").setLevel(logging.WARNING)
    return logging.getLogger("predictor")


logger = configure_logging()


# --------------------------------------------------------------------------
# Data structures
# --------------------------------------------------------------------------
@dataclass(frozen=True)
class Sample:
    ts: float          # unix epoch seconds
    cpu: float
    ram: float
    rps: float


@dataclass(frozen=True)
class Forecast:
    metric: str
    current_value: float
    predicted_value: float
    confidence: float           # R² of the linear fit on the window
    slope_per_s: float

    def breach_eta_s(self, threshold: float) -> float | None:
        """Seconds until the fitted trajectory crosses ``threshold``."""
        if self.slope_per_s <= 0.0 or self.current_value >= threshold:
            return 0.0 if self.current_value >= threshold else None
        return (threshold - self.current_value) / self.slope_per_s


class SlidingWindow:
    """Trailing time-bounded window of samples for one microservice.

    All mutation happens on the event loop; reads used by the sync Influx
    query thread copy the deque first, so operations stay race-free.
    """

    def __init__(self, horizon_s: float = WINDOW_SECONDS) -> None:
        self._horizon_s = horizon_s
        self._samples: deque[Sample] = deque(maxlen=int(horizon_s * 2))

    def append(self, sample: Sample) -> None:
        self._samples.append(sample)
        cutoff = sample.ts - self._horizon_s
        while self._samples and self._samples[0].ts < cutoff:
            self._samples.popleft()

    def arrays(self, metric: str) -> tuple[np.ndarray[Any, Any], np.ndarray[Any, Any]]:
        snapshot = list(self._samples)
        times = np.array([s.ts for s in snapshot], dtype=np.float64)
        values = np.array([getattr(s, metric) for s in snapshot], dtype=np.float64)
        return times, values

    def __len__(self) -> int:
        return len(self._samples)


class ReplicaRegistry:
    """Mock replica database guarded by an asyncio lock."""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._counts: dict[str, int] = {svc: MIN_REPLICAS for svc in SERVICES}
        self._last_scale_out: dict[str, float] = {svc: 0.0 for svc in SERVICES}

    async def scale_out(self, service: str) -> tuple[int, int]:
        async with self._lock:
            before = self._counts[service]
            after = min(MAX_REPLICAS, before + SCALE_OUT_STEP)
            self._counts[service] = after
            self._last_scale_out[service] = time.monotonic()
            return before, after

    async def maybe_scale_in(self, service: str) -> tuple[int, int] | None:
        """Drop one replica after a quiet period, back toward the floor."""
        async with self._lock:
            before = self._counts[service]
            idle = time.monotonic() - self._last_scale_out[service]
            if before > MIN_REPLICAS and idle > SCALE_IN_IDLE_S:
                self._counts[service] = before - 1
                self._last_scale_out[service] = time.monotonic()
                return before, before - 1
            return None

    async def snapshot(self) -> dict[str, int]:
        async with self._lock:
            return dict(self._counts)


# --------------------------------------------------------------------------
# Connection bootstrap with exponential backoff
# --------------------------------------------------------------------------
async def connect_consumer() -> AIOKafkaConsumer:
    last_error: Exception | None = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        consumer = AIOKafkaConsumer(
            TELEMETRY_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            group_id="predictor-daemon",
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            auto_offset_reset="latest",
            enable_auto_commit=True,
        )
        try:
            await consumer.start()
            logger.info("Connected Kafka consumer to %s (attempt %d)", KAFKA_BOOTSTRAP, attempt)
            return consumer
        except (KafkaConnectionError, KafkaError, OSError) as exc:
            last_error = exc
            await consumer.stop()
            if attempt == MAX_ATTEMPTS:
                break
            delay = RETRY_DELAYS_S[min(attempt - 1, len(RETRY_DELAYS_S) - 1)]
            logger.warning(
                "Redpanda unavailable (attempt %d/%d): %s — retrying in %.0fs",
                attempt, MAX_ATTEMPTS, exc, delay,
            )
            await asyncio.sleep(delay)
    raise SystemExit(f"FATAL: could not reach Redpanda after {MAX_ATTEMPTS} attempts: {last_error}")


async def connect_influx() -> InfluxDBClient:
    last_error: Exception | None = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG, timeout=10_000)
        try:
            healthy = await asyncio.to_thread(client.ping)
            if not healthy:
                raise ConnectionError("InfluxDB ping returned unhealthy")
            logger.info("Connected to InfluxDB at %s (attempt %d)", INFLUX_URL, attempt)
            return client
        except (ConnectionError, OSError, Urllib3HTTPError, Exception) as exc:  # noqa: BLE001
            last_error = exc
            client.close()
            if attempt == MAX_ATTEMPTS:
                break
            delay = RETRY_DELAYS_S[min(attempt - 1, len(RETRY_DELAYS_S) - 1)]
            logger.warning(
                "InfluxDB unavailable (attempt %d/%d): %s — retrying in %.0fs",
                attempt, MAX_ATTEMPTS, exc, delay,
            )
            await asyncio.sleep(delay)
    raise SystemExit(f"FATAL: could not reach InfluxDB after {MAX_ATTEMPTS} attempts: {last_error}")


async def ensure_bucket(client: InfluxDBClient, bucket_name: str) -> None:
    """Create the bucket if the bootstrap setup did not (idempotent)."""

    def _ensure() -> None:
        buckets_api = client.buckets_api()
        if buckets_api.find_bucket_by_name(bucket_name) is None:
            org = client.organizations_api().find_organizations(org=INFLUX_ORG)[0]
            buckets_api.create_bucket(bucket_name=bucket_name, org_id=org.id)
            logger.info("Created InfluxDB bucket '%s'", bucket_name)

    await asyncio.to_thread(_ensure)


# --------------------------------------------------------------------------
# Model layer
# --------------------------------------------------------------------------
def fit_forecast(times: np.ndarray[Any, Any], values: np.ndarray[Any, Any], metric: str) -> Forecast | None:
    """Fit a linear model on the trailing window and project T+15m.

    The fitted slope is the first-order derivative (rate of change) of the
    metric; R² of the fit acts as the model confidence interval proxy —
    a steady directional trend scores near 1.0, stationary noise near 0.0.
    """
    if times.size < MIN_SAMPLES_FOR_FIT or float(np.std(values)) < 1e-9:
        return None
    x = (times - times[-1]).reshape(-1, 1)  # seconds relative to "now"
    model = LinearRegression()
    model.fit(x, values)
    confidence = float(model.score(x, values))
    predicted = float(model.predict(np.array([[FORECAST_HORIZON_S]]))[0])
    return Forecast(
        metric=metric,
        current_value=float(values[-1]),
        predicted_value=predicted,
        confidence=max(0.0, min(1.0, confidence)),
        slope_per_s=float(model.coef_[0]),
    )


def confidence_gate(alpha: float) -> float:
    """Map operator sensitivity alpha (0.01–1.0) to the required R² gate.

    Higher alpha = more sensitive = a lower confidence bar. The default
    alpha of 0.30 reproduces the specified 0.80 gate.
    """
    return float(np.clip(0.95 - 0.5 * alpha, 0.50, 0.95))


def new_event_id(action: str) -> str:
    """Unique, human-readable scaling-event id, e.g. ``evt_3f9a1c2b7d4e_scale_out``.

    The id is the join key between an event's PENDING and EXECUTED records,
    and the dashboard dedupes on it. 48 random bits (12 hex chars) of a
    UUID4 make a collision vanishingly unlikely: a 50% chance takes ~16
    million events. The old 4-digit random id reached that after ~118.
    """
    return f"evt_{uuid.uuid4().hex[:12]}_{action.lower()}"


# --------------------------------------------------------------------------
# Daemon
# --------------------------------------------------------------------------
@dataclass
class OperatorControls:
    alpha: float = DEFAULT_ALPHA
    auto_scaling: bool = True
    updated_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class PredictorDaemon:
    def __init__(self, consumer: AIOKafkaConsumer, influx: InfluxDBClient) -> None:
        self.consumer = consumer
        self.influx = influx
        self.write_api = influx.write_api(write_options=SYNCHRONOUS)
        self.query_api = influx.query_api()
        self.windows: dict[str, SlidingWindow] = {svc: SlidingWindow() for svc in SERVICES}
        self.registry = ReplicaRegistry()
        self.controls = OperatorControls()
        self._last_alert_at: dict[str, float] = {svc: 0.0 for svc in SERVICES}
        self._stop = asyncio.Event()
        self._background: set[asyncio.Task[None]] = set()

    # ---------------------------------------------------------------- ingest
    async def ingest_loop(self) -> None:
        """Consume telemetry, feed the sliding windows, persist raw points."""
        async for message in self.consumer:
            if self._stop.is_set():
                break
            payload: dict[str, Any] = cast("dict[str, Any]", message.value)
            try:
                service: str = payload["service_name"]
                metrics: dict[str, Any] = payload["metrics"]
                ts = datetime.fromisoformat(payload["timestamp"].replace("Z", "+00:00"))
                cpu = float(metrics["cpu_percentage"])
                ram = float(metrics["ram_percentage"])
                rps = float(metrics["requests_per_second"])
            except (KeyError, TypeError, ValueError):
                logger.warning("Dropping malformed telemetry payload: %s", payload)
                continue

            if service in self.windows:
                self.windows[service].append(Sample(ts=ts.timestamp(), cpu=cpu, ram=ram, rps=rps))

            point = (
                Point("telemetry")
                .tag("service_name", service)
                .field("cpu_percentage", cpu)
                .field("ram_percentage", ram)
                .field("requests_per_second", rps)
                .field("current_replicas", int(payload.get("current_replicas", MIN_REPLICAS)))
                .time(ts, WritePrecision.MS)
            )
            try:
                await asyncio.to_thread(
                    self.write_api.write, bucket=RAW_BUCKET, record=point
                )
            except Exception:  # noqa: BLE001
                logger.exception("Failed writing raw telemetry point to InfluxDB")

    # -------------------------------------------------------------- controls
    async def refresh_controls(self) -> None:
        """Pull the latest operator knob values written by the dashboard."""
        flux = f'''
            from(bucket: "{EVENTS_BUCKET}")
              |> range(start: -24h)
              |> filter(fn: (r) => r._measurement == "operator_controls")
              |> last()
              |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
        '''
        try:
            tables = await asyncio.to_thread(self.query_api.query, flux)
        except Exception:  # noqa: BLE001
            logger.exception("Failed reading operator controls; keeping previous values")
            return
        # last() yields one record per field. Fields written separately have
        # different timestamps, so they land on separate pivoted rows; each
        # row sets only the field(s) it carries.
        for table in tables:
            for record in table.records:
                alpha = record.values.get("alpha")
                auto = record.values.get("auto_scaling")
                if alpha is not None:
                    self.controls.alpha = float(np.clip(float(alpha), 0.01, 1.0))
                if auto is not None:
                    self.controls.auto_scaling = bool(auto)
                record_time = record.get_time()
                if record_time is not None and record_time > self.controls.updated_at:
                    self.controls.updated_at = record_time

    # ------------------------------------------------------------- inference
    async def prediction_loop(self) -> None:
        """Every 5 seconds: fit, forecast T+15m, and actuate on breaches."""
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=PREDICTION_INTERVAL_S)
                break
            except asyncio.TimeoutError:
                pass

            await self.refresh_controls()
            gate = confidence_gate(self.controls.alpha)
            now_mono = time.monotonic()

            for service in SERVICES:
                window = self.windows[service]
                if len(window) < MIN_SAMPLES_FOR_FIT:
                    continue

                forecasts: dict[str, Forecast | None] = {
                    "cpu": fit_forecast(*window.arrays("cpu"), metric="cpu"),
                    "rps": fit_forecast(*window.arrays("rps"), metric="rps"),
                    "ram": fit_forecast(*window.arrays("ram"), metric="ram"),
                }
                await self._write_forecast_points(service, forecasts)

                breach = self._select_breach(forecasts)
                cooled_down = (now_mono - self._last_alert_at[service]) > ALERT_COOLDOWN_S

                if breach is not None and breach.confidence >= gate and cooled_down:
                    self._last_alert_at[service] = now_mono
                    await self._emit_scaling_event(service, breach)
                elif breach is None:
                    scale_in = await self.registry.maybe_scale_in(service)
                    if scale_in is not None:
                        logger.info(
                            "Scale-in %s: %d -> %d replicas after quiet period",
                            service, scale_in[0], scale_in[1],
                        )

            await self._write_replica_state()

    @staticmethod
    def _select_breach(forecasts: dict[str, Forecast | None]) -> Forecast | None:
        """Pick the most confident forecast projected to breach capacity."""
        candidates: list[Forecast] = []
        cpu, rps, ram = forecasts["cpu"], forecasts["rps"], forecasts["ram"]
        if cpu is not None and cpu.predicted_value >= CPU_BREACH_THRESHOLD and cpu.slope_per_s > 0:
            candidates.append(cpu)
        if rps is not None and rps.predicted_value >= RPS_BREACH_THRESHOLD and rps.slope_per_s > 0:
            candidates.append(rps)
        if ram is not None and ram.predicted_value >= RAM_PRESSURE_THRESHOLD and ram.slope_per_s > 0:
            candidates.append(ram)
        if not candidates:
            return None
        return max(candidates, key=lambda f: f.confidence)

    async def _write_forecast_points(
        self, service: str, forecasts: dict[str, Forecast | None]
    ) -> None:
        point = Point("forecast").tag("service_name", service).time(
            datetime.now(timezone.utc), WritePrecision.MS
        )
        has_fields = False
        for name, forecast in forecasts.items():
            if forecast is None:
                continue
            point = point.field(f"{name}_forecast", forecast.predicted_value)
            point = point.field(f"{name}_confidence", forecast.confidence)
            has_fields = True
        if not has_fields:
            return
        point = point.field("horizon_seconds", float(FORECAST_HORIZON_S))
        try:
            await asyncio.to_thread(self.write_api.write, bucket=RAW_BUCKET, record=point)
        except Exception:  # noqa: BLE001
            logger.exception("Failed writing forecast point")

    async def _emit_scaling_event(self, service: str, breach: Forecast) -> None:
        now = datetime.now(timezone.utc)
        eta_s = breach.breach_eta_s(
            {
                "cpu": CPU_BREACH_THRESHOLD,
                "rps": RPS_BREACH_THRESHOLD,
                "ram": RAM_PRESSURE_THRESHOLD,
            }[breach.metric]
        )
        breach_time = now + timedelta(seconds=min(eta_s if eta_s is not None else FORECAST_HORIZON_S, FORECAST_HORIZON_S))

        threshold = {
            "cpu": CPU_BREACH_THRESHOLD,
            "rps": RPS_BREACH_THRESHOLD,
            "ram": RAM_PRESSURE_THRESHOLD,
        }[breach.metric]
        metric_label = {"cpu": "CPU", "rps": "RPS", "ram": "RAM"}[breach.metric]
        metric_context = (
            f"{metric_label} projected at {breach.predicted_value:.0f}, "
            f"exceeding threshold {threshold:.0f} "
            f"(confidence {breach.confidence:.2f})"
        )

        if breach.metric == "ram":
            # Memory pressure is a restart signature, not horizontal scaling.
            snapshot = await self.registry.snapshot()
            before = after = snapshot[service]
            action, status = "ALERT_MEMORY_PRESSURE", "ANOMALY_LOGGED"
        elif not self.controls.auto_scaling:
            snapshot = await self.registry.snapshot()
            before = after = snapshot[service]
            action, status = "SCALE_OUT", "PENDING_MANUAL_APPROVAL"
        else:
            action = "SCALE_OUT"
            status = "PENDING_MOCK_SCALE_OUT"
            before, after = await self.registry.scale_out(service)

        event_id = new_event_id(action)
        await self._write_event(
            event_id=event_id,
            trigger_ts=now,
            service=service,
            breach_time=breach_time,
            metric_context=metric_context,
            action=action,
            before=before,
            after=after,
            status=status,
        )
        logger.info(
            "Predictive alert %s: service=%s %s replicas %d->%d status=%s",
            event_id, service, metric_context, before, after, status,
        )

        if status == "PENDING_MOCK_SCALE_OUT":
            # Confirm in the background: awaiting the mock actuation delay
            # here would stall the prediction loop, i.e. forecasting for
            # *every* service, for the whole delay.
            self._spawn_background(
                self._confirm_execution(
                    event_id=event_id,
                    service=service,
                    breach_time=breach_time,
                    metric_context=metric_context,
                    action=action,
                    before=before,
                    after=after,
                ),
                name=f"confirm-{event_id}",
            )

    async def _confirm_execution(
        self,
        *,
        event_id: str,
        service: str,
        breach_time: datetime,
        metric_context: str,
        action: str,
        before: int,
        after: int,
    ) -> None:
        """Mock actuation latency, then record the scale-out as executed."""
        await asyncio.sleep(MOCK_ACTUATION_DELAY_S)
        await self._write_event(
            event_id=event_id,
            trigger_ts=datetime.now(timezone.utc),
            service=service,
            breach_time=breach_time,
            metric_context=metric_context,
            action=action,
            before=before,
            after=after,
            status="EXECUTED_SUCCESSFULLY",
        )

    def _spawn_background(self, coro: Coroutine[Any, Any, None], *, name: str) -> None:
        # The event loop keeps only a weak reference to tasks, so an
        # unreferenced task can be garbage-collected mid-flight. Hold a
        # strong reference until it finishes.
        task = asyncio.create_task(coro, name=name)
        self._background.add(task)
        task.add_done_callback(self._background.discard)

    async def _drain_background(self) -> None:
        """Let in-flight confirmations finish so EXECUTED records aren't lost."""
        if not self._background:
            return
        _, pending = await asyncio.wait(
            set(self._background), timeout=MOCK_ACTUATION_DELAY_S + 5.0
        )
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)

    async def _write_event(
        self,
        *,
        event_id: str,
        trigger_ts: datetime,
        service: str,
        breach_time: datetime,
        metric_context: str,
        action: str,
        before: int,
        after: int,
        status: str,
    ) -> None:
        point = (
            Point("scaling_event")
            .tag("target_service", service)
            .tag("scaling_action", action)
            .field("event_id", event_id)
            .field("trigger_timestamp", trigger_ts.isoformat())
            .field("predicted_breach_time", breach_time.isoformat())
            .field("metric_context", metric_context)
            .field("replicas_before", before)
            .field("replicas_after", after)
            .field("system_status", status)
            .time(trigger_ts, WritePrecision.MS)
        )
        try:
            await asyncio.to_thread(self.write_api.write, bucket=EVENTS_BUCKET, record=point)
        except Exception:  # noqa: BLE001
            logger.exception("Failed writing scaling event %s", event_id)

    async def _write_replica_state(self) -> None:
        snapshot = await self.registry.snapshot()
        now = datetime.now(timezone.utc)
        points = [
            Point("replica_state")
            .tag("service_name", svc)
            .field("active_replica_count", count)
            .time(now, WritePrecision.MS)
            for svc, count in snapshot.items()
        ]
        try:
            await asyncio.to_thread(self.write_api.write, bucket=EVENTS_BUCKET, record=points)
        except Exception:  # noqa: BLE001
            logger.exception("Failed writing replica state")

    # ------------------------------------------------------------- lifecycle
    def request_stop(self) -> None:
        self._stop.set()

    async def run(self) -> None:
        """Run until a stop is requested or either loop fails.

        Waiting on the stop event itself, rather than on both loops to end,
        matters: ingest_loop sits inside ``async for message in consumer``
        and only sees the stop flag when the *next* message arrives. With
        the streamer down that never happens, and shutdown hung until
        Docker's SIGKILL.
        """
        tasks = [
            asyncio.create_task(self.ingest_loop(), name="ingest"),
            asyncio.create_task(self.prediction_loop(), name="predict"),
        ]
        stop_waiter = asyncio.create_task(self._stop.wait(), name="stop")
        try:
            done, _ = await asyncio.wait(
                {*tasks, stop_waiter}, return_when=asyncio.FIRST_COMPLETED
            )
            # A loop that crashed is re-raised so the process exits non-zero
            # and `restart: unless-stopped` brings the daemon back.
            for task in done:
                if task is not stop_waiter and not task.cancelled() and task.exception():
                    raise cast(BaseException, task.exception())
        finally:
            for task in (*tasks, stop_waiter):
                task.cancel()
            await asyncio.gather(*tasks, stop_waiter, return_exceptions=True)
            await self._drain_background()
            await self.consumer.stop()
            self.influx.close()
            logger.info("Predictor daemon stopped")


async def main() -> None:
    influx = await connect_influx()
    await ensure_bucket(influx, EVENTS_BUCKET)
    consumer = await connect_consumer()

    daemon = PredictorDaemon(consumer, influx)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, daemon.request_stop)

    logger.info(
        "Predictor daemon online: window=%.0fs horizon=%.0fs cpu_gate=%.1f rps_gate=%.0f",
        WINDOW_SECONDS, FORECAST_HORIZON_S, CPU_BREACH_THRESHOLD, RPS_BREACH_THRESHOLD,
    )
    await daemon.run()


if __name__ == "__main__":
    asyncio.run(main())
