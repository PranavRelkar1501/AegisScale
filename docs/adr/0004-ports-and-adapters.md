# 0004. Ports and adapters in the daemon and API

**Status:** Accepted

## Context

The daemon began as one 650-line module mixing configuration, the model,
the scaling policy, Kafka parsing, InfluxDB line protocol and the async
lifecycle. Testing one policy branch meant faking `influxdb_client`
internals and monkeypatching module constants. The API had the same
problem on a smaller scale: settings, auth, Flux strings and routes in one
file, configured through globals. Both will change along infrastructure
lines (a real actuator, a different store, another broker) far more often
than along decision lines.

## Decision

Structure both as **ports and adapters** (hexagonal architecture):

- The core (domain values, forecasting, policy, orchestration) depends
  only on **ports**, small `typing.Protocol` interfaces
  (`TelemetrySource`, `Store`, `EngineMetrics`; in the API, `Repository`).
- **Adapters** implement them and are the only modules importing
  `aiokafka`, `influxdb_client` or `prometheus_client`.
- A **composition root** (`daemon/predictor.py`, `api/main.py`) is the
  only place that reads settings and wires real adapters. The API is
  built by a factory, `create_app(settings, repository=...)`.
- Decisions are **pure functions** (`policy.py`, `controls.py`, the Flux
  builders) wherever possible.

## Consequences

- Policy is tested with plain values; orchestration with in-memory fakes;
  adapters against their libraries. The daemon refactor alone took the
  suite from 97 to 133 tests and removed all monkeypatching of globals.
- Swapping infrastructure is one new adapter plus one line in the
  composition root. For example, the mock registry can become a
  Kubernetes actuator without touching the policy.
- `Protocol`s (structural typing) mean adapters and fakes don't inherit
  anything; mypy checks they fit.
- More files and one level of indirection. For code this size that is a
  real cost, accepted because the seams match how the system will change.

## Alternatives considered

- **Keep single modules, test with heavy mocking:** the starting point;
  tests coupled to library internals broke on refactors and couldn't
  express policy cases clearly.
- **Abstract base classes instead of Protocols:** adapters and test fakes
  would have to inherit from the core's classes; Protocols keep the
  dependency pointing inward without that.
- **A DI framework:** unnecessary; constructor arguments and FastAPI's
  `Depends` cover it.
