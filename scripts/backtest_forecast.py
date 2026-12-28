#!/usr/bin/env python3
"""Backtest the forecasting models on simulated telemetry.

    python scripts/backtest_forecast.py              # 45 min, seed 7
    python scripts/backtest_forecast.py --minutes 60 --seed 1

Replays the streamer's own signal generator (``streamer/main.py``,
``sample_metrics``) second by second and, every 5 s, asks each model what
the daemon asks: "will this metric cross its threshold within 15 minutes,
confidently enough to act?" All use the production gate (0.80): for the
linear model that is R², for Holt-Winters the breach probability.

Models: the linear fit on the last 60 s (today's daemon), and Holt-Winters
on the last 20 min with 5 s buckets of either the mean or the peak.

Per series:
  caught         breaches with an alert in the 15 min before them that
                 predicted the breach within 60 s of when it really started
                 (being right about *when*, not just *whether*); only
                 breaches the model was warmed up for are scored
  median lead    how long before the breach that first correct alert came
  timing error   median |predicted - actual| breach start, over those alerts
  false alarms   alerts with no breach under way or starting within 15 min
                 (payment-gateway has no anomalies: every alert there is
                 false; alerts in the last 15 min of data aren't judged)
  MAE            absolute error 1, 5 and 15 min ahead
  90% cover      how often the true value fell in Holt-Winters' 90 %
                 interval, 15 min ahead (should be close to 90 %)
"""

from __future__ import annotations

import argparse
import importlib.util
import random
import sys
from dataclasses import dataclass, field
from pathlib import Path
from types import ModuleType

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "daemon")]

from autoscaler.forecasting import (  # noqa: E402
    DEFAULT_CONFIDENCE_GATE,
    FORECAST_HORIZON_S,
    WINDOW_SECONDS,
    fit_forecast,
)
from autoscaler.holt_winters import HISTORY_S, fit_holt_winters  # noqa: E402
from autoscaler.policy import Thresholds  # noqa: E402

TICK_S = 5
TIMING_TOLERANCE_S = 60
HORIZONS_S = (60, 300, 900)
METRIC_KEYS = {"cpu": "cpu_percentage", "ram": "ram_percentage", "rps": "requests_per_second"}
SERIES = (
    ("order-api", "cpu"),  # flash sale every 5 min
    ("order-api", "rps"),
    ("auth-service", "ram"),  # memory leak every 7 min
    ("payment-gateway", "cpu"),  # no anomaly
)
MODELS = ("linear (60s)", "HW mean", "HW peak")


def _streamer() -> ModuleType:
    """streamer/main.py, loaded by path (``main`` is also the API's module
    name). Reuses it if already loaded: the tests' conftest loads it under
    the same name, and loading it twice would register its Prometheus
    metrics twice."""
    name = "streamer_main"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, ROOT / "streamer" / "main.py")
    if spec is None or spec.loader is None:
        raise ImportError("cannot load streamer/main.py")
    module = importlib.util.module_from_spec(spec)
    # Registered before it runs: @dataclass looks its module up in sys.modules.
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@dataclass
class Score:
    alerts: list[tuple[int, float]] = field(default_factory=list)  # (tick, predicted breach)
    errors: dict[int, list[float]] = field(default_factory=lambda: {h: [] for h in HORIZONS_S})
    covered: list[bool] = field(default_factory=list)  # 15 min ahead
    first_ready: int | None = None


@dataclass(frozen=True)
class Result:
    series: str
    model: str
    scored: int
    caught: int
    leads_s: tuple[int, ...]
    timing_error_s: float | None
    false_alarms: int
    mae: dict[int, float]
    coverage: float | None

    @property
    def median_lead_s(self) -> float | None:
        return float(np.median(self.leads_s)) if self.leads_s else None


def simulate(seconds: int, seed: int) -> dict[str, dict[str, np.ndarray]]:
    streamer = _streamer()
    random.seed(seed)
    out: dict[str, dict[str, list[float]]] = {
        p.name: {m: [] for m in METRIC_KEYS} for p in streamer.SERVICES
    }
    for t in range(seconds):
        for profile in streamer.SERVICES:
            sample = streamer.sample_metrics(profile, float(t))
            for m, key in METRIC_KEYS.items():
                out[profile.name][m].append(float(sample[key]))
    return {n: {m: np.array(v) for m, v in ms.items()} for n, ms in out.items()}


def breach_episodes(y: np.ndarray, threshold: float, min_gap_s: int = 30) -> list[tuple[int, int]]:
    """(start, end) seconds of each breach; over-threshold seconds at most
    ``min_gap_s`` apart belong to the same breach."""
    episodes: list[list[int]] = []
    for t, v in enumerate(y):
        if v >= threshold:
            if episodes and t - episodes[-1][1] <= min_gap_s:
                episodes[-1][1] = t
            else:
                episodes.append([t, t])
    return [(a, b) for a, b in episodes]


def _replay(y: np.ndarray, metric: str, threshold: float) -> dict[str, Score]:
    seconds = y.size
    times = np.arange(seconds, dtype=np.float64)
    gate = DEFAULT_CONFIDENCE_GATE
    scores = {m: Score() for m in MODELS}
    for now in range(int(WINDOW_SECONDS), seconds - 1, TICK_S):
        # Linear: the trailing 60 s, the daemon's current rule.
        lo = now + 1 - int(WINDOW_SECONDS)
        f = fit_forecast(times[lo : now + 1], y[lo : now + 1], metric)  # type: ignore[arg-type]
        lin = scores["linear (60s)"]
        if f is not None:
            if lin.first_ready is None:
                lin.first_ready = now
            if f.slope_per_s > 0 and f.predicted_value >= threshold and f.confidence >= gate:
                # The daemon's own estimate (policy.build_event): ETA, capped at the horizon.
                eta = f.breach_eta_s(threshold)
                lin.alerts.append(
                    (
                        now,
                        now
                        + min(eta if eta is not None else FORECAST_HORIZON_S, FORECAST_HORIZON_S),
                    )
                )
            for h in HORIZONS_S:
                if now + h < seconds:
                    pred = f.predicted_value - f.slope_per_s * (FORECAST_HORIZON_S - h)
                    lin.errors[h].append(abs(pred - y[now + h]))

        # Holt-Winters: the last 20 min, mean or peak buckets.
        lo = max(0, now + 1 - int(HISTORY_S))
        hist_t, hist_y = times[lo : now + 1], y[lo : now + 1]
        for name, g in (
            ("HW mean", fit_holt_winters(hist_t, hist_y, horizon_s=FORECAST_HORIZON_S, peak=False)),
            # Defaults, exactly as the daemon will call it (peak buckets).
            ("HW peak", fit_holt_winters(hist_t, hist_y, horizon_s=FORECAST_HORIZON_S)),
        ):
            s = scores[name]
            if g is None:
                continue
            if g.period_steps is not None and s.first_ready is None:
                s.first_ready = now  # warmed up once it has found the season
            hit = g.first_breach(threshold, gate)
            if hit is not None:
                s.alerts.append((now, now + hit[0]))
            low, high = g.interval()
            for h in HORIZONS_S:
                if now + h < seconds:
                    i = int(h / g.step_s) - 1
                    s.errors[h].append(abs(g.mean[i] - y[now + h]))
                    if h == HORIZONS_S[-1]:
                        s.covered.append(bool(low[i] <= y[now + h] <= high[i]))
    return scores


def _score(series: str, model: str, s: Score, episodes, seconds: int) -> Result:
    horizon = int(FORECAST_HORIZON_S)
    leads: list[int] = []
    timing: list[float] = []
    scored = caught = 0
    for start, _end in episodes:
        if s.first_ready is None or start - horizon < s.first_ready:
            continue  # the model wasn't warmed up 15 min before this breach
        scored += 1
        early = [
            (a, eta)
            for a, eta in s.alerts
            if start - horizon <= a <= start and abs(eta - start) <= TIMING_TOLERANCE_S
        ]
        if early:
            caught += 1
            leads.append(start - early[0][0])
            timing.append(float(np.median([abs(eta - start) for _, eta in early])))
    false = sum(
        1
        for a, _eta in s.alerts
        if a + horizon < seconds
        and not any(end >= a and start <= a + horizon for start, end in episodes)
    )
    return Result(
        series=series,
        model=model,
        scored=scored,
        caught=caught,
        leads_s=tuple(leads),
        timing_error_s=float(np.median(timing)) if timing else None,
        false_alarms=false,
        mae={h: float(np.mean(e)) for h, e in s.errors.items() if e},
        coverage=float(np.mean(s.covered)) if s.covered else None,
    )


def backtest(seconds: int, seed: int, series=SERIES) -> list[Result]:
    data = simulate(seconds, seed)
    thresholds = Thresholds()
    results = []
    for service, metric in series:
        y = data[service][metric]
        threshold = thresholds.for_metric(metric)  # type: ignore[arg-type]
        episodes = breach_episodes(y, threshold)
        for model, s in _replay(y, metric, threshold).items():
            results.append(_score(f"{service} {metric}", model, s, episodes, seconds))
    return results


def report(results: list[Result], seconds: int, seed: int) -> None:
    print(
        f"Backtest: {seconds // 60} min of simulated telemetry, seed {seed}, alert gate "
        f"{DEFAULT_CONFIDENCE_GATE:.2f}, horizon {FORECAST_HORIZON_S / 60:.0f} min\n"
    )
    header = (
        f"{'series':<22}{'model':<14}{'caught':>8}{'median lead':>13}{'timing err':>12}"
        f"{'false alarms':>14}"
        f"{'MAE +1m':>9}{'+5m':>8}{'+15m':>8}{'90% cover':>11}"
    )
    print(header)
    print("-" * len(header))
    last = None
    for r in results:
        if last is not None and r.series != last:
            print()
        last = r.series
        caught = f"{r.caught}/{r.scored}" if r.scored else "-"
        lead = f"{r.median_lead_s:.0f} s" if r.median_lead_s is not None else "-"
        timing = f"±{r.timing_error_s:.0f} s" if r.timing_error_s is not None else "-"
        mae = [f"{r.mae[h]:.1f}" if h in r.mae else "-" for h in HORIZONS_S]
        cover = f"{100 * r.coverage:.0f}%" if r.coverage is not None else ""
        print(
            f"{r.series:<22}{r.model:<14}{caught:>8}{lead:>13}{timing:>12}{r.false_alarms:>14}"
            f"{mae[0]:>9}{mae[1]:>8}{mae[2]:>8}{cover:>11}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("--minutes", type=int, default=45)
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()
    seconds = args.minutes * 60
    report(backtest(seconds, args.seed), seconds, args.seed)


if __name__ == "__main__":
    main()
