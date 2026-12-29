"""The forecasting models: a linear fit on a trailing window, and
Holt-Winters on a longer history once it has found a season (ADR-0015)."""

from __future__ import annotations

from collections import deque
from typing import Any, Final

import numpy as np
from sklearn.linear_model import LinearRegression

from .domain import Forecast, Metric, Sample
from .holt_winters import fit_holt_winters

WINDOW_SECONDS: Final[float] = 60.0
FORECAST_HORIZON_S: Final[float] = 900.0  # T + 15 minutes
MIN_SAMPLES_FOR_FIT: Final[int] = 12
DEFAULT_CONFIDENCE_GATE: Final[float] = 0.80

FloatArray = np.ndarray[Any, np.dtype[np.float64]]


class SlidingWindow:
    """Trailing, time-bounded window of samples for one service.

    Only the event loop mutates it; ``arrays`` copies before reading.
    """

    def __init__(self, horizon_s: float = WINDOW_SECONDS) -> None:
        self._horizon_s = horizon_s
        # Telemetry arrives at ~1 Hz; 2x the horizon bounds memory even if
        # timestamps arrive out of order.
        self._samples: deque[Sample] = deque(maxlen=int(horizon_s * 2))

    def append(self, sample: Sample) -> None:
        self._samples.append(sample)
        cutoff = sample.ts - self._horizon_s
        while self._samples and self._samples[0].ts < cutoff:
            self._samples.popleft()

    def arrays(self, metric: Metric) -> tuple[FloatArray, FloatArray]:
        snapshot = list(self._samples)
        times = np.array([s.ts for s in snapshot], dtype=np.float64)
        values = np.array([s.value(metric) for s in snapshot], dtype=np.float64)
        return times, values

    def __len__(self) -> int:
        return len(self._samples)


def fit_forecast(
    times: FloatArray,
    values: FloatArray,
    metric: Metric,
    *,
    horizon_s: float = FORECAST_HORIZON_S,
    min_samples: int = MIN_SAMPLES_FOR_FIT,
) -> Forecast | None:
    """Fit a linear model on the trailing window and project ``horizon_s`` ahead.

    The fitted slope is the first-order rate of change of the metric; R² of
    the fit is the confidence proxy: a steady directional trend scores near
    1.0, stationary noise near 0.0. Returns None when there is too little
    data or no variance to fit.
    """
    if times.size < min_samples or float(np.std(values)) < 1e-9:
        return None
    x = (times - times[-1]).reshape(-1, 1)  # seconds relative to "now"
    model = LinearRegression()
    model.fit(x, values)
    confidence = float(model.score(x, values))
    predicted = float(model.predict(np.array([[horizon_s]]))[0])
    return Forecast(
        metric=metric,
        current_value=float(values[-1]),
        predicted_value=predicted,
        confidence=max(0.0, min(1.0, confidence)),
        slope_per_s=float(model.coef_[0]),
    )


def fit_seasonal_forecast(
    times: FloatArray,
    values: FloatArray,
    metric: Metric,
    *,
    threshold: float,
    gate: float,
    horizon_s: float = FORECAST_HORIZON_S,
) -> Forecast | None:
    """Holt-Winters as a ``Forecast``, or None until it has found a season.

    None means "no seasonal view": too little history (two cycles needed),
    no repeating pattern, or a flat signal. The caller then uses the linear
    model. Otherwise it reports the first future moment where
    P(value > threshold) reaches ``gate``, or the riskiest moment if none
    does, with that probability as the confidence and the 90 % interval.
    """
    hw = fit_holt_winters(times, values, horizon_s=horizon_s)
    if hw is None or hw.period_steps is None:
        return None
    probs = hw.breach_probability(threshold)
    hits = np.flatnonzero(probs >= gate)
    i = int(hits[0]) if hits.size else int(np.argmax(probs))
    lower, upper = hw.interval()
    eta_s = float(hw.seconds_ahead()[i])
    current = float(values[-1])
    predicted = float(hw.mean[i])
    return Forecast(
        metric=metric,
        current_value=current,
        predicted_value=predicted,
        confidence=float(probs[i]),
        slope_per_s=(predicted - current) / eta_s,  # average rate to that moment
        model="holt_winters",
        breach_in_s=eta_s,
        lower=float(lower[i]),
        upper=float(upper[i]),
    )


def confidence_gate(alpha: float) -> float:
    """Map operator sensitivity alpha (0.01–1.0) to the required R² gate.

    Higher alpha = more sensitive = a lower confidence bar. The default
    alpha of 0.30 reproduces the specified 0.80 gate.
    """
    return float(np.clip(0.95 - 0.5 * alpha, 0.50, 0.95))
