# 0008. Metrics as a port, bounded labels, progress-based liveness, request ids

**Status:** Accepted

## Context

Logs were JSON but uncorrelated: nothing tied the lines of one API request
together. There were no metrics, so "is the daemon forecasting?" could
only be answered by reading logs. The daemon and streamer had no
healthcheck at all; Docker knew only whether the process existed, not
whether it was doing anything. A process stuck on a blocked event loop
looked healthy.

## Decision

- **Prometheus metrics** for the API, daemon and streamer, with an
  optional Prometheus server behind a compose profile.
- **In the daemon, metrics are a port** (`EngineMetrics`): the engine
  calls `scaling_event(...)`, `tick_completed(...)` and so on, and never
  imports a metrics library. A Prometheus adapter exports them, and tests
  assert on them with a recording fake (consistent with ADR-0004).
- **Bounded label sets only:** service, metric, action, status, route
  *template*, store operation. Never ids, raw URLs or free text, so the
  number of series is fixed whatever traffic arrives.
- **Liveness from progress:** services without an HTTP API publish a "last
  progress" timestamp (daemon: last prediction tick; streamer: last
  published batch), and `python -m common.healthcheck` fails when it is
  more than 30 s old.
- **Request ids:** API middleware accepts a caller's `X-Request-ID` only
  if it matches `[A-Za-z0-9._-]{1,64}` (anything else is replaced, to
  prevent log injection), echoes it, and binds it to a log context so
  every line written while serving the request carries it. Access logs
  are structured fields, not text.

## Consequences

- A stuck daemon is detected and reported, not only a dead one. The
  integration test shows the right asymmetry: with the broker down the
  streamer is unhealthy (it can't do its job) while the daemon stays
  healthy (its loop still runs), and both recover on their own.
- One request can be followed through the logs by its id.
- Choosing label sets up front means some questions (per-event,
  per-client) belong in logs, not metrics. That is a deliberate trade.
- `/metrics` is unauthenticated (like `/health`): it exposes operational
  counts, not business data, and the port is bound to localhost. In a
  shared network it would sit behind network policy or its own auth.

## Alternatives considered

- **OpenTelemetry tracing:** the natural next step for cross-service
  traces. With one synchronous hop (API → InfluxDB) and an async pipeline
  joined by Kafka, metrics plus request ids cover today's questions.
- **Liveness = "process is up" / "port is open":** misses the stuck case,
  which is exactly the one that matters for a loop-driven service.
- **Metrics calls directly in the core:** simpler, but couples the engine
  to a library and makes its behaviour harder to test.
