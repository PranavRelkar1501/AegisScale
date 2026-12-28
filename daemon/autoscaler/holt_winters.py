"""Additive Holt-Winters forecasting with prediction intervals.

The linear model (``forecasting.fit_forecast``) only sees the last 60 s, so
it can react to a ramp but never anticipate one. Load that repeats (a flash
sale every few minutes, a leak that fills and resets) has a *season*: the
same shape at the same point in each cycle. Holt-Winters learns it and can
forecast the next spike before it starts.

Model: additive error, damped additive trend, additive season, written in
innovations (error-correction) form, one step = ``step_s`` seconds::

    forecast  ŷ_t   = l + φ·b + s[t-m]
    error     e_t   = y_t − ŷ_t
    level     l    ← l + φ·b + α·e
    trend     b    ← φ·b + β·e
    season    s[t] = s[t-m] + γ·e

h steps ahead: ŷ_{t+h} = l + (φ + … + φ^h)·b + s[t+h−m·k], k = ⌈h/m⌉.
Its variance (Hyndman & Athanasopoulos, *Forecasting: Principles and
Practice*, ETS(A,Ad,A)): σ²·(1 + Σ_{j=1}^{h−1} c_j²) with
c_j = α + β·(φ + … + φ^j) + γ·[j mod m = 0], where σ² is the variance of
the one-step errors.

α, β, γ are chosen by grid search on one-step squared error: every
combination runs in the same pass, as a vector, so fitting costs about as
much as a single run. φ is fixed below 1 so a trend fades over a 15-minute
horizon instead of compounding.

No new dependency: numpy only, so every line here can be read and tested.
"""

from __future__ import annotations

from dataclasses import dataclass
from itertools import product
from math import erf, sqrt
from typing import Any, Final

import numpy as np

FloatArray = np.ndarray[Any, np.dtype[np.float64]]

STEP_S: Final[float] = 5.0  # resample 1 Hz telemetry to 5 s buckets
HISTORY_S: Final[float] = 1200.0  # 20 min: two cycles of a period up to 10 min
MIN_PERIOD_S: Final[float] = 60.0
MAX_PERIOD_S: Final[float] = 600.0
MIN_SEASON_STRENGTH: Final[float] = 0.5  # autocorrelation needed to call it a season
DAMPING: Final[float] = 0.98

_ALPHAS = (0.1, 0.3, 0.5, 0.8)
_BETAS = (0.0, 0.02, 0.1)
_GAMMAS = (0.05, 0.2, 0.5)


@dataclass(frozen=True)
class SmoothingParams:
    alpha: float
    beta: float
    gamma: float
    phi: float


@dataclass(frozen=True)
class HoltWintersForecast:
    """Mean and standard deviation for each future step."""

    step_s: float
    period_steps: int | None  # None: no season found, trend-only (Holt)
    params: SmoothingParams
    mean: FloatArray  # mean[i] is the forecast i+1 steps ahead
    std: FloatArray

    def seconds_ahead(self) -> FloatArray:
        return np.arange(1, self.mean.size + 1, dtype=np.float64) * self.step_s

    def breach_probability(self, threshold: float) -> FloatArray:
        """P(value > threshold) at each future step, from the normal error model."""
        z = (threshold - self.mean) / np.maximum(self.std, 1e-9)
        return np.array([0.5 * (1.0 - erf(v / sqrt(2.0))) for v in z], dtype=np.float64)

    def first_breach(self, threshold: float, min_probability: float) -> tuple[float, float] | None:
        """(seconds ahead, probability) of the first step that is likely over threshold."""
        probs = self.breach_probability(threshold)
        hits = np.flatnonzero(probs >= min_probability)
        if hits.size == 0:
            return None
        i = int(hits[0])
        return float(self.seconds_ahead()[i]), float(probs[i])

    def interval(self, z: float = 1.645) -> tuple[FloatArray, FloatArray]:
        """Lower and upper bounds; z = 1.645 gives a 90 % interval."""
        return self.mean - z * self.std, self.mean + z * self.std


def resample(
    times: FloatArray, values: FloatArray, step_s: float = STEP_S, *, peak: bool = False
) -> FloatArray:
    """Fixed ``step_s`` buckets ending at the newest sample: the mean of each,
    or its maximum with ``peak=True``.

    Empty buckets (a gap in telemetry) repeat the previous bucket so the
    season stays aligned with the clock.
    """
    if times.size == 0:
        return np.empty(0, dtype=np.float64)
    end = float(times[-1])
    n = int((end - float(times[0])) // step_s) + 1
    idx = np.clip(((end - times) // step_s).astype(np.int64), 0, n - 1)
    idx = (n - 1) - idx  # oldest bucket first
    counts = np.bincount(idx, minlength=n)
    if peak:
        agg = np.full(n, -np.inf)
        np.maximum.at(agg, idx, values)
    else:
        agg = np.bincount(idx, weights=values, minlength=n) / np.maximum(counts, 1)
    out = np.empty(n, dtype=np.float64)
    last = float(values[0])
    for i in range(n):
        if counts[i]:
            last = float(agg[i])
        out[i] = last
    return out


def detect_period(
    y: FloatArray, min_lag: int, max_lag: int, min_strength: float = MIN_SEASON_STRENGTH
) -> int | None:
    """The season length in steps, from the autocorrelation function.

    Needs two full cycles. Among lags whose autocorrelation is a local peak
    above ``min_strength``, take the shortest one within 90 % of the
    strongest, so a multiple of the true period (which also correlates)
    doesn't win.
    """
    max_lag = min(max_lag, y.size // 2)
    if max_lag <= min_lag + 1:
        return None
    x = y - y.mean()
    denom = float(np.dot(x, x))
    if denom < 1e-12:
        return None
    acf = np.array([np.dot(x[:-k], x[k:]) / denom for k in range(1, max_lag + 2)])
    peaks = [
        k
        for k in range(max(min_lag, 2), max_lag + 1)
        if acf[k - 1] >= min_strength and acf[k - 1] >= acf[k - 2] and acf[k - 1] >= acf[k]
    ]
    if not peaks:
        return None
    best = max(float(acf[k - 1]) for k in peaks)
    return min(k for k in peaks if acf[k - 1] >= 0.9 * best)


def _grid(seasonal: bool) -> list[SmoothingParams]:
    gammas = _GAMMAS if seasonal else (0.0,)
    return [
        SmoothingParams(a, b, g, DAMPING)
        for a, b, g in product(_ALPHAS, _BETAS, gammas)
        # Keep the recursions stable: β ≤ α and γ ≤ 1 − α.
        if b <= a and g <= 1.0 - a
    ]


def _run(
    y: FloatArray, m: int | None, grid: list[SmoothingParams]
) -> tuple[FloatArray, FloatArray, FloatArray, FloatArray, int]:
    """Run every parameter set over ``y`` at once.

    Returns per-set: sum of squared one-step errors, final level, final
    trend, final season (shape [sets, m] or [sets, 0]), and the count of
    scored steps.
    """
    alpha = np.array([p.alpha for p in grid])
    beta = np.array([p.beta for p in grid])
    gamma = np.array([p.gamma for p in grid])
    phi = DAMPING
    k = len(grid)
    if m:
        first, second = y[:m], y[m : 2 * m]
        level = np.full(k, second.mean())
        trend = np.full(k, (second.mean() - first.mean()) / m)
        season = np.tile(second - second.mean(), (k, 1))
        start = 2 * m
    else:
        level = np.full(k, y[0])
        trend = np.full(k, y[1] - y[0])
        season = np.zeros((k, 0))
        start = 2
    sse = np.zeros(k)
    for t in range(start, y.size):
        s = season[:, t % m] if m else 0.0
        err = y[t] - (level + phi * trend + s)
        sse += err * err
        level = level + phi * trend + alpha * err
        trend = phi * trend + beta * err
        if m:
            season[:, t % m] = s + gamma * err
    return sse, level, trend, season, y.size - start


def fit_holt_winters(
    times: FloatArray,
    values: FloatArray,
    *,
    horizon_s: float = 900.0,
    step_s: float = STEP_S,
    min_period_s: float = MIN_PERIOD_S,
    max_period_s: float = MAX_PERIOD_S,
    peak: bool = True,
) -> HoltWintersForecast | None:
    """Fit on the history and forecast ``horizon_s`` ahead, with intervals.

    Uses a season when the history shows one (two full cycles needed),
    otherwise a damped trend only. Returns None with under 2 min of history
    or a flat signal.

    ``peak=True`` (the default) models each bucket's *maximum*: a breach is
    about the peak, and averaging 5 s buckets hid a 7 s CPU spike so well
    that the model caught 0 of 4 flash sales in the backtest (4 of 4 with
    peaks; scripts/backtest_forecast.py).
    """
    y = resample(times, values, step_s, peak=peak)
    if y.size < int(120 / step_s) or float(np.std(y)) < 1e-9:
        return None
    m = detect_period(y, int(min_period_s / step_s), int(max_period_s / step_s))
    grid = _grid(seasonal=m is not None)
    sse, level, trend, season, scored = _run(y, m, grid)
    best = int(np.argmin(sse))
    p = grid[best]
    sigma2 = float(sse[best]) / max(scored, 1)

    h = round(horizon_s / step_s)
    j = np.arange(1, h + 1)
    damp = np.cumsum(p.phi**j)  # φ + φ² + … + φ^j
    t_last = y.size - 1
    if m:
        seasonal_part = season[best][(t_last + j) % m]
        on_season = (j % m == 0).astype(np.float64)
    else:
        seasonal_part = np.zeros(h)
        on_season = np.zeros(h)
    mean = level[best] + damp * trend[best] + seasonal_part
    c = p.alpha + p.beta * damp + p.gamma * on_season
    # Variance of the (i+1)-step error: σ²·(1 + Σ_{j=1}^{i} c_j²).
    var = sigma2 * (1.0 + np.concatenate(([0.0], np.cumsum(c[:-1] ** 2))))
    return HoltWintersForecast(step_s=step_s, period_steps=m, params=p, mean=mean, std=np.sqrt(var))
