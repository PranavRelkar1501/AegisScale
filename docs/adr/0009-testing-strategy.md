# 0009. Test pyramid aligned with the ports; integration suite on the real stack

**Status:** Accepted

## Context

The system is asynchronous and distributed: telemetry ticks every second,
predictions every 5 s, actuation completes 2 s later in a background task,
and services meet only through Kafka and InfluxDB. Tests that sleep for
fixed times are slow and flaky; tests that mock library internals break on
refactors; and unit tests alone can't prove the pieces agree on payloads,
Flux semantics or compose wiring.

## Decision

Test at the seams the architecture already has (ADR-0004):

| Level | What | How |
|---|---|---|
| Pure logic | policy, forecasting, controls merge, Flux builders | plain values in, values out |
| Orchestration | daemon loops, API routes, lifecycle and failure handling | in-memory fakes of the ports, injectable clock |
| Adapters | Kafka parsing, InfluxDB record shapes, Prometheus export | against the real libraries; pins the cross-service contract |
| Integration | the whole stack in compose | `tests/integration/`, run in CI on every PR |

Rules that apply throughout:
- **No fixed sleeps in assertions.** Async outcomes are awaited with
  `eventually(condition, timeout)`, which returns as soon as the system is
  ready and fails with a message naming what never happened.
- **Regression tests name the bug** they pin (for example "last() after
  pivot must use `_time`").
- **Warnings are errors** in pytest, so deprecations and resource leaks
  surface immediately. This caught real unclosed test clients.
- The integration suite **observes from outside** (API, dashboard,
  Prometheus) and leaves the stack as it found it.
- Every check is shown to be able to fail. For example, with the daemon
  stopped the telemetry test fails with a clear timeout.

## Consequences

- 168 unit and adapter tests run in seconds, without Docker.
- CI proves the real flow on every PR (flash sale → scale-out → EXECUTED,
  memory leak → alert) in about two minutes, including image builds. That
  also gates dependency and database upgrades: the InfluxDB 2.10 upgrade
  was verified with this suite.
- The integration suite depends on the simulator's anomaly schedule
  (both anomalies start at boot). That is a deliberate dependency, and it
  makes the end-to-end assertions about real behaviour, not just
  reachability.

## Alternatives considered

- **Mock-heavy unit tests only:** fast, but blind to contract and wiring
  bugs. Several of the bugs fixed in this project lived between services.
- **Testcontainers per test:** realistic, but slow, and it duplicates
  what compose already defines. One stack per CI run is enough.
- **Fixed sleeps:** simpler to write, but both slower and flakier than
  polling for a condition.
