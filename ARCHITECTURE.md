# Architecture

AegisScale predicts capacity problems before they happen. A simulated
cluster streams telemetry; a daemon forecasts each service's load 15
minutes ahead and scales out *before* the breach, records every decision as
an auditable event, and exposes it all through a REST API, a live
dashboard and Prometheus metrics.

This document explains how the system is put together and why. Decisions
with real alternatives are recorded as ADRs in [`docs/adr/`](docs/adr/);
operational detail (running, configuring, troubleshooting) is in the
[README](README.md).

**Contents:** [System context](#1-system-context) ·
[Components](#2-components) · [Data flow](#3-data-flow) ·
[Inside the daemon](#4-inside-the-daemon) · [Inside the API](#5-inside-the-api) ·
[Data model](#6-data-model) · [Cross-cutting concerns](#7-cross-cutting-concerns) ·
[Quality gates](#8-quality-gates) · [Known limitations](#9-known-limitations-and-how-it-would-scale) ·
[Decision records](#10-decision-records)

---

## 1. System context

```mermaid
flowchart LR
    subgraph sim [Simulated cluster]
        S[streamer<br/>3 services, 1 Hz,<br/>scheduled anomalies]
    end

    S -- "system-telemetry<br/>(JSON, key = service)" --> RP[(Redpanda<br/>Kafka API)]
    RP --> D[predictor daemon<br/>forecast + decide + act]
    D -- "raw points, forecasts,<br/>scaling events, replica state" --> IX[(InfluxDB 2.7)]
    D -. "reads operator controls" .-> IX

    IX --> API[REST API<br/>FastAPI]
    API -. "writes operator controls" .-> IX
    UI[dashboard<br/>Streamlit] -- "X-API-Key<br/>reads, PATCH controls" --> API

    OP((operator)) --> UI
    CL((API client)) -- X-API-Key --> API

    PR[Prometheus<br/>optional profile] -. scrapes /metrics .-> API
    PR -. scrapes :9100 .-> D
    PR -. scrapes :9100 .-> S
```

Everything runs locally with `docker compose`; there is no cloud dependency.
The only thing simulated is the cluster itself. Kafka, the time-series
database, the model, the API and the metrics pipeline are all real.

## 2. Components

| Component | Responsibility | State | Talks to |
|---|---|---|---|
| **streamer** (`streamer/`) | Emits one telemetry payload per service per second, with a baseline plus two scheduled anomalies (flash sale on `order-api`, memory leak on `auth-service`) | none | Redpanda (produce) |
| **Redpanda** | Kafka-compatible log decoupling producer from consumer | topic `system-telemetry` | — |
| **daemon** (`daemon/`) | Ingests telemetry, keeps a 60 s window per service, fits a model per metric every 5 s, decides and executes (mock) scaling, records events | in memory: windows, replica registry, cooldowns | Redpanda (consume), InfluxDB (read/write) |
| **InfluxDB** | System of record for raw telemetry, forecasts, scaling events, replica state and operator controls | two buckets | — |
| **API** (`api/`) | Authenticated, validated read access plus operator controls; OpenAPI docs | stateless | InfluxDB |
| **dashboard** (`app/`) | Live operator console: telemetry with forecast vectors, topology, root-cause panel, operator knobs | stateless (session only) | API (an ordinary client; no database credentials) |
| **Prometheus** (optional) | Scrapes service metrics for operational monitoring | own TSDB | API, daemon, streamer |
| **`common/`** | Code every service shares: constants, typed settings, JSON logging, retry, healthcheck | — | — |

The services share no code paths at runtime, only `common/` at build time,
and they communicate only through Redpanda and InfluxDB. Any one of them can
restart without the others noticing beyond a gap in data.

## 3. Data flow

### The life of a scale-out

```mermaid
sequenceDiagram
    autonumber
    participant S as streamer
    participant K as Redpanda
    participant D as daemon
    participant DB as InfluxDB
    participant A as API (and dashboard via API)

    loop every second, per service
        S->>K: telemetry (cpu, ram, rps, replicas)
        K->>D: consume
        D->>D: append to 60 s window
        D->>DB: write raw point
    end

    loop every 5 seconds
        D->>DB: read operator controls (alpha, auto-scaling)
        D->>D: fit linear model per metric, project T+15 min
        D->>DB: write forecasts
        alt projected breach, R² ≥ gate, not in cooldown
            D->>D: scale registry 2 → 5
            D->>DB: scaling_event PENDING_MOCK_SCALE_OUT (event_id)
            Note over D: confirmation runs in a background task,<br/>so the loop never waits on actuation
            D->>DB: same event_id, EXECUTED_SUCCESSFULLY (~2 s later)
        end
        D->>DB: replica state
    end

    A->>DB: Flux queries (events, forecasts, replicas)
```

### Event lifecycle

A scaling event is not a row that gets updated. It is a short, append-only
sequence of records sharing an `event_id`, so the history of a decision
can't be overwritten:

```mermaid
stateDiagram-v2
    [*] --> PENDING_MOCK_SCALE_OUT: CPU/RPS breach, auto-scaling on
    PENDING_MOCK_SCALE_OUT --> EXECUTED_SUCCESSFULLY: actuator applied it
    PENDING_MOCK_SCALE_OUT --> ACTUATION_FAILED: actuator refused (registry rolled back)
    ACTUATION_FAILED --> [*]
    [*] --> PENDING_MANUAL_APPROVAL: CPU/RPS breach, auto-scaling off
    [*] --> ANOMALY_LOGGED: RAM breach (leak, no scaling)
    EXECUTED_SUCCESSFULLY --> [*]
    PENDING_MANUAL_APPROVAL --> [*]
    ANOMALY_LOGGED --> [*]
```

Why a memory leak is alerted, not scaled: a leak grows with uptime rather
than load, so more replicas would only leak in parallel. It is a restart
signature. See [ADR-0005](docs/adr/0005-scaling-policy.md).

## 4. Inside the daemon

The daemon is layered as *ports and adapters*
([ADR-0004](docs/adr/0004-ports-and-adapters.md)). Dependencies point
inward: nothing in the core imports Kafka, InfluxDB or Prometheus.

```mermaid
flowchart TB
    subgraph adapters [adapters/ — the only I/O]
        KA[KafkaTelemetrySource]
        IA[InfluxStore]
        PA[PrometheusMetrics]
    end
    subgraph ports [ports.py — Protocols]
        TS[TelemetrySource]
        ST[Store]
        EM[EngineMetrics]
    end
    subgraph core [core — no I/O]
        SVC[service.py<br/>loops, lifecycle,<br/>failure containment]
        POL[policy.py<br/>select_breach, should_alert, decide]
        FC[forecasting.py<br/>window, fit, confidence gate]
        REG[registry.py<br/>replica counts]
        DOM[domain.py<br/>Sample, Forecast, ScalingEvent]
    end
    ROOT[predictor.py<br/>composition root] --> SVC
    ROOT --> adapters
    KA -. implements .-> TS
    IA -. implements .-> ST
    PA -. implements .-> EM
    SVC --> ports
    SVC --> POL & FC & REG
    POL & FC & REG --> DOM
```

- **`policy.py`** holds every decision as a pure function: which forecast
  counts as a breach, whether to act (confidence gate and cooldown), and
  what to do (scale out, wait for approval, or alert). Each branch is
  unit-tested with plain values.
- **`service.py`** owns *when* things happen and *what happens when they
  fail*: a failed store write is counted, logged and skipped rather than
  killing the loop; a crashed loop is re-raised so the container exits and
  Docker restarts it; SIGTERM stops promptly but lets in-flight
  confirmations finish.
- **`predictor.py`** is the composition root, the only file that reads
  settings and chooses concrete adapters.

Concurrency is a single asyncio event loop with two tasks (ingest,
predict) plus short-lived confirmation tasks. Shared state is touched only
on the loop, the registry sits behind an `asyncio.Lock`, and the blocking
InfluxDB client runs in `asyncio.to_thread`, so a slow write never stalls
forecasting.

## 5. Inside the API

The API has the same shape: thin routers over a `Repository` port, built by
an application factory.

```mermaid
flowchart LR
    REQ((request)) --> MW[RequestContextMiddleware<br/>request id · metrics · access log]
    MW --> CORS[CORS] --> AUTH{API key<br/>guard}
    AUTH -- /health, /metrics --> H[health router]
    AUTH -- valid key --> R[metrics & controls routers<br/>validation via enums + ge/le]
    R --> REPO[Repository Protocol]
    REPO --> IR[InfluxRepository<br/>pure Flux builders]
    IR --> DB[(InfluxDB)]
```

- **Validation at the boundary:** service and status parameters are enums
  generated from `common/constants.py`, and numeric bounds are declared in
  the signature. Invalid input is a 422 before a handler runs, and only
  enum members and range-checked integers can reach a Flux query, so the
  queries are injection-safe by construction.
- **Auth fails closed:** no `API_KEY` means the app refuses to start; keys
  are compared in constant time, as bytes.
- **`create_app(settings, repository=...)`** lets tests build the real app
  around an in-memory repository, with no monkeypatching.

## 6. Data model

| Where | Name | Shape | Written by | Read by |
|---|---|---|---|---|
| Redpanda | topic `system-telemetry` | JSON, keyed by `service_name` (per-service ordering) | streamer | daemon (group `predictor-daemon`) |
| InfluxDB `telemetry_raw` | `telemetry` | tag `service_name`; cpu, ram, rps, replicas | daemon | API |
| | `forecast` | tag `service_name`; `<metric>_forecast`, `<metric>_confidence`, `horizon_seconds` | daemon | API |
| InfluxDB `autoscaling_events` | `scaling_event` | tags `target_service`, `scaling_action`; `event_id`, status, breach time, context, replicas before/after | daemon | API |
| | `replica_state` | tag `service_name`; `active_replica_count` | daemon | API |
| | `operator_controls` | `alpha`, `auto_scaling`, each written independently | API (PUT both, PATCH one) | daemon, API |

These names are a contract between services that don't share code at
runtime. The InfluxDB record shapes are pinned by adapter tests and
exercised end to end by the integration suite. Payload examples are in the
[README](README.md#payload-contracts). Storage choice:
[ADR-0002](docs/adr/0002-influxdb-time-series-store.md).

Operator controls are stored per field because two operators (or a stale
browser tab) changing different knobs must not overwrite each other.
Readers merge the newest value of each field.

## 7. Cross-cutting concerns

**Configuration and secrets** ([ADR-0006](docs/adr/0006-typed-configuration-and-secrets.md)).
One typed settings class per service, validated at startup, so a bad value
fails fast and names the variable. Each service receives only the settings
it needs: only the daemon and the API hold the InfluxDB token; the
dashboard is an API client with the API key. Secrets have no
defaults, live only in a gitignored `.env`, and are masked in reprs and
logs.

**Security** ([ADR-0007](docs/adr/0007-supply-chain-and-runtime-hardening.md)).

| Layer | Control |
|---|---|
| Dependencies | Every package, transitive included, pinned with hashes; installs enforce them |
| Images | Base and infrastructure images pinned by digest; multi-stage builds |
| Process | Non-root (uid 10001); source root-owned, so a process can't rewrite its own code |
| Runtime | Read-only root filesystem, `cap_drop: ALL`, `no-new-privileges`, memory limits |
| Network | Ports bound to `127.0.0.1`; data endpoints require an API key |
| Input | Enum and range validation; request ids sanitised before they reach logs |

**Observability** ([ADR-0008](docs/adr/0008-observability.md)).
Prometheus metrics with bounded labels; in the daemon, metrics are a port,
so the engine never imports a metrics library. Services without an HTTP
API publish a "last progress" timestamp, and their healthchecks fail when
it goes stale, which catches a *stuck* process, not only a dead one. API
requests carry an `X-Request-ID` that is bound to every log line written
while serving them. All logs are single-line JSON.

**Reliability.**

| Failure | Behaviour |
|---|---|
| Kafka or InfluxDB not up yet at boot | Retry with backoff (1, 2, 4, 8 s, 5 attempts), then exit non-zero; compose restarts the service, and healthchecks order the startup |
| InfluxDB write fails | Counted (`store_write_failures_total`), logged, skipped; forecasting continues |
| Malformed or non-JSON message | Dropped at the Kafka boundary and counted; never reaches the core |
| Redpanda goes down mid-run | Streamer turns unhealthy (can't publish); daemon stays healthy (still ticking, with nothing to consume); both recover on their own |
| API goes down | Dashboard panels say they can't reach the API, the sidebar flags that it shows default knobs, and a failed save is reported; everything recovers on the next refresh once the API is back. The dashboard's own healthcheck stays green, so it isn't restarted along with the API |
| A daemon loop crashes | Re-raised, so the container exits non-zero and restarts |
| SIGTERM during an actuation | Stop promptly; in-flight EXECUTED confirmations are written first |

## 8. Quality gates

```mermaid
flowchart LR
    C[commit] --> PC[pre-commit<br/>ruff · format · mypy · hygiene]
    PC --> PR[pull request]
    PR --> L[Lint & format<br/>+ locks up to date]
    PR --> T[Type check<br/>mypy, untyped defs disallowed]
    PR --> U[Unit tests<br/>warnings = errors]
    PR --> I[Images & integration<br/>build · non-root · full stack · e2e suite]
    L & T & U & I --> M[merge]
```

Testing follows the architecture ([ADR-0009](docs/adr/0009-testing-strategy.md)):

- **Pure logic** (policy, forecasting, controls merge, Flux builders) is
  tested with plain values.
- **Orchestration** (daemon loops, API routes) is tested with in-memory
  fakes of the ports: fast, deterministic, no containers.
- **Adapters** are tested against their libraries, pinning the record
  shapes other services depend on.
- **The integration suite** runs the real stack in CI and checks the
  outcomes an operator cares about: a flash sale produces a scale-out that
  completes, a memory leak produces an alert, and auth, request ids and
  metrics behave as specified.

## 9. Known limitations and how it would scale

This is a single-node demo, and some simplifications are deliberate. Each
one, and what would replace it:

| Today | Limitation | At scale |
|---|---|---|
| One daemon instance, one topic partition | Throughput is bounded by one process; it is a single point of failure for decisions | Partition the topic by service (already keyed that way) and run N daemons in one consumer group. Each owns its services' windows, so no shared state is needed |
| Windows and cooldowns live in memory | A restart rebuilds windows from fresh data (about 12 s) and forgets cooldowns. (Replica counts are reconciled from Kubernetes at startup.) | Keep cooldowns in a small store or derive them from the event log |
| Actuation is one direct API call | Under Docker Compose nothing real scales (simulated); on Kubernetes the daemon patches Deployments itself ([ADR-0013](docs/adr/0013-kubernetes-actuator.md)), so an HPA on the same Deployment would fight it | Emit a desired-replicas metric for KEDA or an HPA to act on, or a custom controller with a CRD, so the cluster owns reconciliation |
| Linear model on a 60 s window | Extrapolating one minute of trend 15 minutes ahead is aggressive, and R² is a fit measure, not a calibrated probability | Gate is tunable, cooldown and slow scale-in damp mistakes; next steps are seasonality-aware models and backtesting against recorded traffic ([ADR-0003](docs/adr/0003-linear-forecast-model.md)) |
| Auto-commit, `latest` offset | At-most-once: messages in flight during a crash are skipped | Acceptable for a rolling window that refills in seconds; durable consumers would commit after processing |
| Single shared API key | No per-client identity, rotation or scopes; the dashboard uses the same key as any client, which can also change controls | OIDC/JWT with scopes (read vs. control), or mTLS between services |
| JSON payloads without a registry | Producer and consumer agree by convention and tests | A schema registry (Redpanda ships one) with compatibility checks |

## 10. Decision records

| ADR | Decision |
|---|---|
| [0001](docs/adr/0001-redpanda-event-backbone.md) | Redpanda (Kafka API) as the event backbone |
| [0002](docs/adr/0002-influxdb-time-series-store.md) | InfluxDB 2.x as the system of record |
| [0003](docs/adr/0003-linear-forecast-model.md) | Windowed linear regression, with R² as the confidence gate |
| [0004](docs/adr/0004-ports-and-adapters.md) | Ports and adapters in the daemon and API |
| [0005](docs/adr/0005-scaling-policy.md) | Fast scale-out, slow scale-in, cooldown; alert on memory leaks |
| [0006](docs/adr/0006-typed-configuration-and-secrets.md) | Typed, per-service, fail-closed configuration |
| [0007](docs/adr/0007-supply-chain-and-runtime-hardening.md) | Hash-locked dependencies, digest-pinned images, non-root read-only containers |
| [0008](docs/adr/0008-observability.md) | Metrics as a port, bounded labels, progress-based liveness, request ids |
| [0009](docs/adr/0009-testing-strategy.md) | Test pyramid aligned with the ports; integration suite on the real stack |
| [0010](docs/adr/0010-dashboard-reads-influxdb-directly.md) | The dashboard reads InfluxDB directly (superseded by 0011) |
| [0011](docs/adr/0011-dashboard-reads-through-the-api.md) | The dashboard reads and writes through the API |
