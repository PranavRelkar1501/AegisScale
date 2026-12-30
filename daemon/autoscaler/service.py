"""Orchestration: the ingest and prediction loops, and their lifecycle.

Every decision is delegated to ``forecasting`` and ``policy``; every side
effect goes through a port. This module owns only *when* things happen,
how failures are contained, and shutdown.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Coroutine, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal

from common.constants import STATUS_ACTUATION_FAILED, STATUS_EXECUTED, STATUS_PENDING_SCALE_OUT

from .adapters.simulated import SimulatedActuator
from .domain import METRICS, Forecast, Metric, OperatorControls, ScalingEvent, new_event_id
from .forecasting import (
    DEFAULT_CONFIDENCE_GATE,
    FORECAST_HORIZON_S,
    MIN_SAMPLES_FOR_FIT,
    WINDOW_SECONDS,
    SlidingWindow,
    confidence_gate,
    fit_forecast,
    fit_seasonal_forecast,
)
from .holt_winters import HISTORY_S
from .policy import Thresholds, decide, is_repeat_breach, select_breach, should_alert
from .ports import (
    ActuationError,
    Actuator,
    EngineMetrics,
    NullMetrics,
    Store,
    StoreOperation,
    TelemetrySource,
)
from .registry import ReplicaLimits, ReplicaRegistry

logger = logging.getLogger(__name__)


Forecaster = Literal["auto", "linear"]


@dataclass(frozen=True)
class EngineConfig:
    # "auto": Holt-Winters once it has found a season in the history, the
    # linear model before that (cold start) and as a safety net for ramps the
    # season didn't predict. "linear": the linear model only (ADR-0015).
    forecaster: Forecaster = "auto"
    history_s: float = HISTORY_S
    window_s: float = WINDOW_SECONDS
    prediction_interval_s: float = 5.0
    horizon_s: float = FORECAST_HORIZON_S
    min_samples: int = MIN_SAMPLES_FOR_FIT
    alert_cooldown_s: float = 90.0
    # Two predictions of a breach this close together are the same breach:
    # act once (ADR-0015). 60 s is the timing tolerance the backtest scores.
    same_breach_s: float = 60.0
    actuation_delay_s: float = 2.0  # SimulatedActuator's PENDING -> EXECUTED latency
    thresholds: Thresholds = field(default_factory=Thresholds)
    replicas: ReplicaLimits = field(default_factory=ReplicaLimits)


def _utcnow() -> datetime:
    return datetime.now(UTC)


class PredictorDaemon:
    def __init__(
        self,
        source: TelemetrySource,
        store: Store,
        *,
        services: Sequence[str],
        config: EngineConfig = EngineConfig(),
        clock: Callable[[], float] = time.monotonic,
        metrics: EngineMetrics | None = None,
        actuator: Actuator | None = None,
    ) -> None:
        self.source = source
        self.actuator: Actuator = actuator or SimulatedActuator(config.actuation_delay_s)
        self.store = store
        self.metrics: EngineMetrics = metrics or NullMetrics()
        self.services = tuple(services)
        self.config = config
        self._clock = clock
        self.windows = {svc: SlidingWindow(config.window_s) for svc in self.services}
        # Holt-Winters' longer history: only kept when it can be used.
        self.history = (
            {svc: SlidingWindow(config.history_s) for svc in self.services}
            if config.forecaster == "auto"
            else {}
        )
        self.registry = ReplicaRegistry(self.services, config.replicas, clock)
        self.controls = OperatorControls()
        self._last_alert_at = {svc: float("-inf") for svc in self.services}
        # When the breach we last acted on is expected (monotonic seconds),
        # per service and channel: scaling (cpu/rps) or memory alert (ram).
        self._handled_breach_at: dict[tuple[str, bool], float] = {}
        self._stop = asyncio.Event()
        self._background: set[asyncio.Task[None]] = set()

    # ---------------------------------------------------------------- ingest
    async def ingest_loop(self) -> None:
        """Feed the sliding windows and persist every raw reading."""
        async for reading in self.source:
            if self._stop.is_set():
                break
            window = self.windows.get(reading.service)
            if window is not None:
                window.append(reading.sample)
            history = self.history.get(reading.service)
            if history is not None:
                history.append(reading.sample)
            self.metrics.reading_ingested(reading.service)
            await self._best_effort(self.store.write_reading(reading), "write_reading")

    # -------------------------------------------------------------- controls
    async def refresh_controls(self) -> None:
        """Pull the latest operator knob values; keep the old ones on failure."""
        try:
            updates = await self.store.read_controls()
        except Exception:
            logger.exception("Failed reading operator controls; keeping previous values")
            return
        for update in updates:
            self.controls.apply(update)

    # ------------------------------------------------------------- inference
    async def prediction_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.config.prediction_interval_s)
                break
            except TimeoutError:
                pass
            await self.predict_once()

    async def predict_once(self) -> None:
        """One tick: refresh controls, forecast each service, act on breaches."""
        started = time.perf_counter()
        await self.refresh_controls()
        gate = confidence_gate(self.controls.alpha)
        for service in self.services:
            await self._evaluate(service, gate)
        replicas = await self.registry.snapshot()
        self.metrics.replicas_observed(replicas)
        await self._best_effort(
            self.store.write_replica_state(replicas, _utcnow()), "write_replica_state"
        )
        # Also the liveness signal: the healthcheck fails if ticks stop.
        self.metrics.tick_completed(time.perf_counter() - started)

    def linear_forecasts(self, service: str) -> dict[Metric, Forecast]:
        window = self.windows[service]
        forecasts: dict[Metric, Forecast] = {}
        for metric in METRICS:
            f = fit_forecast(
                *window.arrays(metric),
                metric=metric,
                horizon_s=self.config.horizon_s,
                min_samples=self.config.min_samples,
            )
            if f is not None:
                forecasts[metric] = f
        return forecasts

    def seasonal_forecasts(self, service: str, gate: float) -> dict[Metric, Forecast]:
        """Holt-Winters per metric, for metrics where it has found a season."""
        history = self.history.get(service)
        if history is None:
            return {}
        forecasts: dict[Metric, Forecast] = {}
        for metric in METRICS:
            f = fit_seasonal_forecast(
                *history.arrays(metric),
                metric=metric,
                threshold=self.config.thresholds.for_metric(metric),
                gate=gate,
                horizon_s=self.config.horizon_s,
            )
            if f is not None:
                forecasts[metric] = f
        return forecasts

    def forecast(
        self, service: str, gate: float = DEFAULT_CONFIDENCE_GATE
    ) -> dict[Metric, Forecast]:
        """The forecast the daemon reports per metric: Holt-Winters where it
        has a season, linear otherwise."""
        return {**self.linear_forecasts(service), **self.seasonal_forecasts(service, gate)}

    async def _evaluate(self, service: str, gate: float) -> None:
        if len(self.windows[service]) < self.config.min_samples:
            return
        linear = self.linear_forecasts(service)
        seasonal = self.seasonal_forecasts(service, gate)
        forecasts = {**linear, **seasonal}  # what gets reported and stored
        for forecast in forecasts.values():
            self.metrics.forecast_made(service, forecast)
        if forecasts:
            await self._best_effort(
                self.store.write_forecasts(
                    service, forecasts, horizon_s=self.config.horizon_s, at=_utcnow()
                ),
                "write_forecasts",
            )

        # Holt-Winters first: it predicts the spike before it starts. If it
        # isn't confident, the linear model is the safety net for a ramp the
        # season didn't predict (a low-confidence seasonal breach must not
        # hide a confident linear one). The cooldown stops double alerts.
        breach = select_breach(seasonal, self.config.thresholds)
        if breach is None or breach.confidence < gate:
            breach = select_breach(linear, self.config.thresholds) or breach
        now_s = self._clock()
        if (
            breach is not None
            and should_alert(
                breach,
                gate=gate,
                now_s=now_s,
                last_alert_s=self._last_alert_at[service],
                cooldown_s=self.config.alert_cooldown_s,
            )
            and not self._already_handled(service, breach, now_s)
        ):
            self._last_alert_at[service] = now_s
            await self.handle_breach(service, breach)
        elif breach is None:
            scale_in = await self.registry.maybe_scale_in(service)
            if scale_in is not None:
                logger.info(
                    "Scale-in %s: %d -> %d replicas after quiet period",
                    service,
                    scale_in[0],
                    scale_in[1],
                )
                self._spawn_background(
                    self._apply_scale_in(service, *scale_in), name=f"scale-in-{service}"
                )

    def _already_handled(self, service: str, breach: Forecast, now_s: float) -> bool:
        """Is this the breach we last acted on? If not, remember it as handled."""
        eta = breach.breach_eta_s(self.config.thresholds.for_metric(breach.metric))
        if eta is None:
            return False
        predicted_s = now_s + eta
        key = (service, breach.metric == "ram")
        handled_s = self._handled_breach_at.get(key)
        if handled_s is not None and is_repeat_breach(
            predicted_s, handled_s=handled_s, now_s=now_s, tolerance_s=self.config.same_breach_s
        ):
            logger.debug("%s: breach in %.0fs already handled; not acting again", service, eta)
            return True
        self._handled_breach_at[key] = predicted_s
        return False

    # ------------------------------------------------------------- actuation
    async def handle_breach(self, service: str, breach: Forecast) -> ScalingEvent:
        """Decide, apply the decision to the registry, and record the event."""
        now = _utcnow()
        decision = decide(
            breach,
            auto_scaling=self.controls.auto_scaling,
            thresholds=self.config.thresholds,
            horizon_s=self.config.horizon_s,
            now=now,
        )
        if decision.scale_out:
            before, after = await self.registry.scale_out(service)
        else:
            before = after = await self.registry.count(service)

        event = ScalingEvent(
            event_id=new_event_id(decision.action),
            service=service,
            action=decision.action,
            status=decision.status,
            trigger_ts=now,
            predicted_breach_time=decision.predicted_breach_time,
            metric_context=decision.metric_context,
            replicas_before=before,
            replicas_after=after,
        )
        self.metrics.scaling_event(event)
        await self._best_effort(self.store.write_event(event), "write_event")
        logger.info(
            "Predictive alert %s: service=%s %s replicas %d->%d status=%s",
            event.event_id,
            service,
            event.metric_context,
            before,
            after,
            event.status,
        )

        if event.status == STATUS_PENDING_SCALE_OUT:
            # Confirm in the background: awaiting the actuation delay here
            # would stall forecasting for *every* service for the whole delay.
            self._spawn_background(self._confirm(event), name=f"confirm-{event.event_id}")
        return event

    async def _confirm(self, event: ScalingEvent) -> None:
        """Apply the scale-out; record EXECUTED only once the actuator accepted it."""
        try:
            await self.actuator.set_replicas(event.service, event.replicas_after)
        except ActuationError as err:
            await self.registry.restore(
                event.service, expected=event.replicas_after, count=event.replicas_before
            )
            failed = event.with_status(STATUS_ACTUATION_FAILED, _utcnow())
            self.metrics.scaling_event(failed)
            await self._best_effort(self.store.write_event(failed), "write_event")
            logger.error("Scale-out %s not applied: %s", event.event_id, err)
            return
        executed = event.with_status(STATUS_EXECUTED, _utcnow())
        self.metrics.scaling_event(executed)
        await self._best_effort(self.store.write_event(executed), "write_event")

    async def _apply_scale_in(self, service: str, before: int, after: int) -> None:
        try:
            await self.actuator.set_replicas(service, after)
        except ActuationError as err:
            await self.registry.restore(service, expected=after, count=before)
            logger.warning(
                "Scale-in of %s not applied, keeping %d replicas: %s", service, before, err
            )

    async def reconcile(self) -> None:
        """Start from what is actually running, not from the defaults."""
        actual = await self.actuator.current_replicas(self.services)
        if actual:
            await self.registry.seed(actual)
            logger.info("Replica counts reconciled from the actuator: %s", actual)

    # ---------------------------------------------------------------- helpers
    async def _best_effort(self, write: Awaitable[None], operation: StoreOperation) -> None:
        """A failed write is logged, counted and skipped: one bad write to the
        store must not kill the loop that keeps forecasting for every service."""
        try:
            await write
        except Exception:
            self.metrics.store_write_failed(operation)
            logger.exception("Store write failed", extra={"operation": operation})

    def _spawn_background(self, coro: Coroutine[Any, Any, None], *, name: str) -> None:
        # The event loop keeps only a weak reference to tasks, so hold a
        # strong one until the task finishes or it may be GC'd mid-flight.
        task = asyncio.create_task(coro, name=name)
        self._background.add(task)
        task.add_done_callback(self._background.discard)

    async def _drain_background(self) -> None:
        """Let in-flight confirmations finish so EXECUTED records aren't lost."""
        if not self._background:
            return
        _, pending = await asyncio.wait(
            set(self._background), timeout=self.config.actuation_delay_s + 5.0
        )
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)

    # ------------------------------------------------------------- lifecycle
    def request_stop(self) -> None:
        self._stop.set()

    async def run(self) -> None:
        """Run until a stop is requested or either loop fails.

        Waiting on the stop event itself, rather than on both loops to end,
        matters: ingest_loop sits inside ``async for reading in source`` and
        only sees the stop flag when the *next* message arrives. With the
        streamer down that never happens, and shutdown hung until SIGKILL.
        """
        await self.reconcile()
        tasks = [
            asyncio.create_task(self.ingest_loop(), name="ingest"),
            asyncio.create_task(self.prediction_loop(), name="predict"),
        ]
        stop_waiter = asyncio.create_task(self._stop.wait(), name="stop")
        try:
            done, _ = await asyncio.wait({*tasks, stop_waiter}, return_when=asyncio.FIRST_COMPLETED)
            # Re-raise a crashed loop so the process exits non-zero and
            # `restart: unless-stopped` brings the daemon back.
            for task in done:
                if task is not stop_waiter and not task.cancelled():
                    exc = task.exception()
                    if exc is not None:
                        raise exc
        finally:
            for task in (*tasks, stop_waiter):
                task.cancel()
            await asyncio.gather(*tasks, stop_waiter, return_exceptions=True)
            await self._drain_background()
            await self.source.stop()
            await self.store.close()
            logger.info("Predictor daemon stopped")
