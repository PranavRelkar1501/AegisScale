# 0005. Fast scale-out, slow scale-in, cooldown; alert on memory leaks

**Status:** Accepted

## Context

A forecaster that fires every 5 seconds will see the same trend many times
in a row and will sometimes be wrong. Without damping, the system would
emit an alert per tick, and noisy signals would make replica counts
oscillate (flapping), which in a real cluster means pods starting and
stopping constantly. Not every breach is a capacity problem either: a
memory leak grows with uptime, not with load.

## Decision

All policy lives in `daemon/autoscaler/policy.py` as pure functions:

- **Breach selection:** a forecast counts only if it is rising and
  projected past its threshold (CPU 85 %, RPS ≈901 = 85 % of the rated
  1,060, RAM 90 %). If several metrics breach, the most confident wins.
- **Act only when confident and cooled down:** R² must clear the operator
  gate, and each service has a **90 s cooldown** between alerts.
- **Asymmetric scaling:** scale out by **+3** at once (capped at 10);
  scale in by **−1**, only after **180 s** with no breach (floor 2), and
  each step restarts that clock. 5 → 2 takes about nine minutes.
- **RAM breaches alert, never scale** (`ALERT_MEMORY_PRESSURE`,
  `ANOMALY_LOGGED`): more replicas of a leaking service just leak in
  parallel; the right action is a restart.
- **Human override:** with auto-scaling off, a breach is recorded as
  `PENDING_MANUAL_APPROVAL` and nothing changes.

## Consequences

- Under-provisioning (an outage) is treated as worse than
  over-provisioning (some cost), so the system errs toward capacity.
- One alert per incident per service, not one per tick.
- Fixed thresholds and steps are simple and visible, but not tuned to any
  real service's capacity curve. They are defaults in `EngineConfig` and
  `Thresholds`, so tuning them is a configuration change.
- The policy has no memory across restarts (cooldowns and replica counts
  are in memory); see ARCHITECTURE.md §9.

## Alternatives considered

- **Symmetric scaling:** simpler, but flaps on noisy signals.
- **Proportional scaling** (replicas sized to the projected load):
  better, and the natural next step, but it needs a per-service capacity
  model this project doesn't have.
- **Treating every breach the same:** scaling on memory leaks wastes
  capacity and hides the real fault.
