# 0003. Windowed linear regression, with R² as the confidence gate

**Status:** Superseded by [ADR-0015](0015-holt-winters-forecasting.md): Holt-Winters decides once it
has found a season; this linear model remains the cold-start fallback and safety net.

## Context

The daemon must decide, every 5 seconds and for every service and metric
(3 × 3 fits per tick), whether load is heading for a breach within 15
minutes. A wrong "yes" wastes capacity and a wrong "no" causes an outage,
so the system needs a way to act only on trends it believes in. Operators
must be able to understand and tune that belief. There is no historical
training data: the system starts cold.

## Decision

For each metric, fit a **least-squares line** (scikit-learn
`LinearRegression`) over the trailing **60 s window** (at least 12 samples)
and extrapolate to **T+15 min**. Use the fit's **R²** as the confidence
score: a steady ramp scores near 1, stationary noise near 0. Act only if
the projection crosses the threshold, the slope is rising, and R² clears a
gate that operators tune through a single knob, alpha:
`gate = clamp(0.95 − 0.5·α, 0.50, 0.95)` (α = 0.30 gives 0.80).

## Consequences

- **Cheap and explainable:** a fit takes microseconds, the p95 prediction
  tick for all services is ~70 ms in practice, and every event says why it
  fired ("CPU projected at 92, exceeding threshold 85 (confidence 0.92)").
- **Works from a cold start:** useful within ~12 seconds, with no
  training pipeline.
- **R² is not a probability.** It measures how well a line fits the
  window, not how likely the projection is. A clean but short-lived ramp
  scores high. The policy damps this with a per-service cooldown and slow
  scale-in (ADR-0005), and operators can raise the bar.
- **Aggressive extrapolation:** one minute of trend projected fifteen
  minutes ahead overreacts to bursts by design. That suits the flash-sale
  scenario but would need backtesting against real traffic before
  production use.
- The model sits behind `fit_forecast` in `forecasting.py`, so replacing
  it does not touch policy, orchestration or storage.

## Alternatives considered

- **ARIMA / Holt-Winters:** better on seasonal, autocorrelated series,
  but they need longer history and per-series tuning, and are harder to
  explain in an alert message.
- **Prophet / gradient boosting / LSTM:** need training data and a
  training and deployment pipeline that a cold-start demo doesn't have;
  heavier at 9 fits every 5 s.
- **Static thresholds (classic reactive autoscaling):** simple, but by
  definition reacts after the breach, which is the problem this project
  exists to avoid.
