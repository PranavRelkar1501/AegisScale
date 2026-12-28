# 0015. Holt-Winters with peak buckets and prediction intervals

**Status:** Accepted (model and backtest). Wiring it into the daemon is the
next change; until then ADR-0003's linear model still decides.

## Context

ADR-0003's linear fit sees only the last 60 s. It can react to a ramp that
has started, but never anticipate one, and its confidence (R²) is not a
probability. The load it guards repeats: a flash sale on `order-api` every
5 min, a memory leak on `auth-service` that fills and resets every 7 min.
Pods take time to start, so warning *before* the ramp is the point.

## Decision

- **Additive Holt-Winters** (level, damped trend, season), written from the
  equations in numpy (`daemon/autoscaler/holt_winters.py`); no new
  dependency. α, β, γ are chosen by grid search on one-step error, all
  combinations in one vectorized pass (~5 ms per fit).
- **The season is detected, not configured:** the shortest strong
  autocorrelation peak between 1 and 10 min, needing two full cycles. With
  no season it falls back to a damped trend.
- **20 min of history in 5 s buckets.**
- **Buckets keep the peak, not the mean.** A breach is about the peak:
  CPU is over 85 % for only ~7 s of each sale, and mean buckets smoothed
  that away so completely that the model caught 0 of 4 sales.
- **Prediction intervals** from the ETS(A,Ad,A) variance formula
  (Hyndman & Athanasopoulos). Confidence becomes a real probability:
  P(value > threshold) at each future step; the model alerts at the first
  step where it reaches the gate (0.80).

## Evidence: `scripts/backtest_forecast.py`

Replays the streamer's own generator (45 min, seed 7) and asks every 5 s
"breach within 15 min, confidently enough to act?". An alert counts as a
catch only if it predicted the breach start within 60 s; a breach is scored
only if the model was warmed up 15 min before it.

| Series | Model | Caught | Median warning | Timing error | Error at +15 min | 90 % interval coverage |
|---|---|---|---|---|---|---|
| order-api CPU | linear (60 s) | 5/5 | 19 s | ±3 s | 230 | - |
| | HW, mean buckets | 0/4 | - | - | 11 | 87 % |
| | **HW, peak buckets** | **4/4** | **294 s** | **±6 s** | **12** | **92 %** |
| order-api RPS | linear | 5/5 | 6 s | ±12 s | 1961 | - |
| | **HW peak** | **4/4** | **296 s** | **±4 s** | **93** | **94 %** |
| auth-service RAM | linear | 4/4 | 218 s | ±0 s | 197 | - |
| | **HW peak** | **2/2** | **390 s** | **±10 s** | **11** | **80 %** |

No model raised a false alarm, including on `payment-gateway`, which has no
anomalies. Seeds 1-4 give the same picture (HW peak 4/4 on CPU and RPS
every time; linear RPS caught only 1-4 of 5). `tests/test_backtest.py`
re-runs a 40 min version on every PR, so losing the early warning fails CI.

## Consequences

- Warnings arrive about 5 min before a flash sale instead of 6-19 s, and
  the timing is right to within seconds.
- Forecasts are an order of magnitude more accurate 15 min out, and come
  with intervals that are roughly honest (80-94 % for a nominal 90 %).
- **Warm-up:** it needs two cycles (10 min for the sale, 14 min for the
  leak) before it can see a season. The linear model has to stay as the
  cold-start fallback.
- **Caveats:** the simulation is perfectly regular; real traffic is
  messier and its seasons are daily and weekly, which needs days of
  history at coarser steps. The 294 s warning is capped by the setup:
  sales are 5 min apart. Peak buckets bias forecasts slightly upwards
  (fine for "will it breach", worse for plain accuracy).
- The linear model does well on the leak, as it should: a leak *is* a
  straight line. What it can't do is see the next cycle coming.

## Alternatives considered

- **statsmodels `ExponentialSmoothing`:** the reference implementation,
  but a large dependency for ~150 lines of numpy, with an optimizer per
  fit that is slower than one vectorized grid.
- **ARIMA / Prophet / gradient boosting:** need longer history, training
  or tuning, and are harder to explain in an alert message.
- **A configured period per service:** simpler, but it would hard-code
  the simulator's schedule; detection works for any repeating load.
- **Mean buckets:** more accurate on average, and blind to short spikes:
  0 of 4 breaches caught.
