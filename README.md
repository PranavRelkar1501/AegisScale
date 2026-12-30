# Predictive System Autoscaler & Interactive Monitoring Platform

A fully local, $0-cost, event-driven platform that simulates a live microservice
cluster, forecasts capacity breaches 15 minutes ahead (Holt-Winters with
prediction intervals, a linear model at cold start), scales before the
spike (simulated, or real Kubernetes Deployments), and streams everything
into an interactive operator console.

```
┌────────────┐  system-telemetry  ┌──────────────────┐  telemetry, forecasts,  ┌──────────────┐
│  streamer  │ ─────────────────▶ │ predictor daemon │  events, replicas       │   InfluxDB   │
│ (aiokafka) │      Redpanda      │ (sklearn, async) │ ──────────────────────▶ │    2.7.12    │
└────────────┘                    └──────────────────┘                         └──────┬───────┘
                                                                                      │ Flux
┌─────────────┐      X-API-Key: reads, PATCH /controls                         ┌──────▼──────┐
│  Streamlit  │ ─────────────────────────────────────────────────────────────▶ │ FastAPI API │
│  dashboard  │                                                                │  /api/v1/*  │
└─────────────┘                                                                └─────────────┘

   optional (profile "observability"): Prometheus scrapes /metrics on the API, daemon and streamer
```

**In short**

- **Forecasts before the spike.** Holt-Winters learns the repeating load
  shape and warns about a flash sale ~5 min ahead; the linear baseline
  manages ~20 s ([backtest](#how-much-better-is-holt-winters-backtest)).
  On the live stack it warned 3m50s ahead, 3 s off the real breach time.
- **Scales for real.** On Kubernetes it patches `deployments/scale` with a
  least-privilege service account; a kind cluster in CI proves the
  scale-out, the RBAC limits and zero restarts on every PR.
- **Explains itself.** "CPU 88-95 expected in 4m50s, over threshold 85
  (91% likely, Holt-Winters)", in events, the API, Prometheus and Grafana.
- **Run it:** `docker compose up --build` ([Quick start](#quick-start)) or
  `deploy/kind/up.sh` ([Kubernetes](#run-on-kubernetes-kind--helm)).

The design, its trade-offs and how it would scale are in
[ARCHITECTURE.md](ARCHITECTURE.md); the reasoning behind each major choice
is recorded in [docs/adr/](docs/adr/README.md).

## Prerequisites

Docker Engine 24+ and the Compose plugin. Nothing else — no local Python
environment, no Kafka, no InfluxDB install; everything runs in containers.

```bash
docker --version && docker compose version   # sanity check
```

If Docker isn't installed yet, follow the [official install guide](https://docs.docker.com/engine/install/)
for your platform, then on Linux add yourself to the `docker` group so you
can run it without `sudo`:

```bash
sudo usermod -aG docker $USER && newgrp docker
docker run hello-world   # should print "Hello from Docker!"
```

## Quick start

```bash
cp .env.example .env     # then change the secrets in .env
docker compose up --build
```

Secrets (InfluxDB admin password and token, API key) live only in `.env`,
which is gitignored. Compose refuses to start if one is missing.

Then open:

| Surface | URL | Credentials |
|---|---|---|
| Monitoring dashboard | http://localhost:8501 | — |
| InfluxDB UI (optional) | http://localhost:8086 | `INFLUX_ADMIN_USER` / `INFLUX_ADMIN_PASSWORD` from `.env` |
| REST API docs | http://localhost:8000/docs | `X-API-Key: <API_KEY from .env>` |

Both anomalies start as soon as the streamer boots: order-api's flash sale
covers the first 60 s of every 5-minute cycle, and auth-service's memory
leak climbs for the first 5 minutes of every 7-minute cycle. Expect live
telemetry, forecast vectors and the first scaling events within about a
minute. (Restarting the streamer restarts both schedules.)

## Run on Kubernetes (kind + Helm)

The same stack as a Helm chart (`deploy/helm/aegisscale`). Here the daemon
scales real Deployments: three stand-in workloads in the `aegis-workloads`
namespace. Needs `docker`, `kind`, `kubectl`, `helm`, and about 2 GB of free RAM.

```bash
deploy/kind/up.sh                                  # cluster, images, secrets, install, helm test
deploy/kind/e2e.sh                                 # prove it works: no restarts, real scale-out, RBAC
kubectl get deploy -n aegis-workloads -w           # watch replica counts change
kubectl logs -n aegisscale deploy/aegis-aegisscale-daemon -f
deploy/kind/down.sh                                # delete the cluster
```

`up.sh` generates the secrets inside the cluster (never on disk) and installs
with `secrets.existingSecret`. To install into another cluster, push the
images to a registry and set `image.registry`, `image.tag` and the secrets;
`values.yaml` documents every setting, and `values.schema.json` rejects typos.

CI checks the chart twice. Without a cluster, `scripts/check_chart.sh` lints
it, validates five configurations against the Kubernetes 1.37 schemas and
checks inputs it must refuse. Then the **Kubernetes e2e** job runs `up.sh` and
`e2e.sh` on a fresh kind cluster: every pod ready with zero restarts,
`order-api` really scaled and recorded as `EXECUTED_SUCCESSFULLY`, and the
daemon's RBAC limited to `deployments/scale`. Design: [ADR-0014](docs/adr/0014-helm-chart-and-kind.md).

## Services

| Service | Role | Tech |
|---|---|---|
| `redpanda` | Kafka-compatible event backbone (`redpanda:29092` in-network) | Redpanda v23.2.1 |
| `influxdb` | Time-series store: buckets `telemetry_raw` + `autoscaling_events` | InfluxDB 2.7.12 |
| `streamer` | Emits one telemetry payload per service per second with scheduled anomaly profiles | Python 3.11, `aiokafka`, `asyncio` |
| `daemon` | Consumes telemetry, persists raw points, forecasts T+15 min every 5 s (Holt-Winters on 20 min of history once it finds a season, a linear fit on the last 60 s before that), emits predictive scaling events, applies them through an actuator (simulated, or Kubernetes Deployments) | Python 3.11, `aiokafka`, `scikit-learn`, `numpy`, `influxdb-client` |
| `app` | Streamlit + Plotly operator console with background-refreshing fragments; an API client, with no database credentials | Streamlit 1.38, `requests` |
| `api` | REST API over InfluxDB: validated queries, API-key auth, request ids, Prometheus metrics; the dashboard's only data source | FastAPI, `influxdb-client` |

All services restart `unless-stopped`; Redpanda and InfluxDB persist state in
named Docker volumes; all containers share one isolated bridge network.

### Container security

| Layer | Control |
|---|---|
| Supply chain | Every Python dependency, transitive ones included, is pinned with hashes (`requirements.txt` locks, installed with `--require-hashes`). Base and infrastructure images are pinned by version **and** digest; Dependabot proposes digest and GitHub Actions updates. |
| Image | Multi-stage build: dependencies are installed into a venv in a `deps` stage, and the runtime stage receives only the venv and the source. |
| User | Each application image runs as an unprivileged user (uid 10001). Source files stay root-owned, so a compromised process can't modify its own code. CI fails if an image runs as root. |
| Runtime | `read_only` root filesystem with a small `/tmp` tmpfs, `cap_drop: [ALL]`, `no-new-privileges`, and a memory limit per service (`docker-compose.yml`, `x-hardened`). |
| Network | Published ports bind to `127.0.0.1`, so the dashboard, API and InfluxDB UI aren't reachable from the LAN. Remove the prefix in `docker-compose.yml` to expose one deliberately. |
| Health | Every service has a healthcheck; the daemon's and streamer's check that their loops are still making progress (see Observability). |

## REST API

A FastAPI service on http://localhost:8000 is the one way in to the data:
the dashboard reads and writes through it too. Interactive OpenAPI docs are at http://localhost:8000/docs.

| Endpoint | Purpose |
|---|---|
| `GET /api/v1/health` | InfluxDB reachability: `200` healthy, `503` degraded. No key needed, so probes can call it. |
| `GET /metrics` | Prometheus metrics for the API process. No key needed (no business data). |
| `GET /api/v1/telemetry` | Raw metrics (`service`, `window_minutes`) |
| `GET /api/v1/forecasts` | Latest T+15m forecast per service |
| `GET /api/v1/replicas` | Latest replica count per service |
| `GET /api/v1/events` | Scaling events (`service`, `status`, `window_minutes`, `limit`, `offset`) |
| `GET`/`PUT /api/v1/controls` | Read, or set both, operator knobs (alpha, automated scaling) |
| `PATCH /api/v1/controls` | Set only the knobs given; the others keep their stored values |

Every endpoint except `/health` requires an `X-API-Key` header:

```bash
set -a; source .env; set +a     # load API_KEY into this shell
curl -H "X-API-Key: $API_KEY" http://localhost:8000/api/v1/replicas
```

`API_KEY` has no built-in default: the service refuses to start without
one, so a missing variable can't silently fall back to a well-known key.

## Observability

**Metrics.** The API serves Prometheus metrics at `/metrics`; the daemon and
streamer serve theirs on port 9100 inside the network. Labels are bounded
sets (service, metric, route template, status), never ids or raw URLs.

| Metric | Meaning |
|---|---|
| `aegis_http_requests_total{method,route,status}` | API requests, by route *template* (`/api/v1/events`, 404s as `unmatched`) |
| `aegis_http_request_duration_seconds` | API latency histogram |
| `aegis_daemon_readings_total{service}` / `..._readings_dropped_total` | Telemetry ingested / rejected as malformed |
| `aegis_daemon_forecast_value{service,metric}` / `..._forecast_confidence` | Latest T+15m forecast and its R² |
| `aegis_daemon_scaling_events_total{service,action,status}` | Event records by lifecycle stage |
| `aegis_daemon_replicas{service}` | Current replica count |
| `aegis_daemon_prediction_tick_seconds` | Duration of a prediction tick (all services) |
| `aegis_daemon_store_write_failures_total{operation}` | InfluxDB writes that failed and were skipped |
| `aegis_streamer_published_total{service}` | Telemetry payloads published |

In the daemon, metrics are a port (`EngineMetrics` in `autoscaler/ports.py`):
the engine reports events, `adapters/prometheus.py` exports them, and tests
assert on them with a recording fake.

Store-failure counters are created at zero for every operation when the
daemon starts, so the first failure is a visible change (a labelled counter
that appears already at 1 is invisible to `increase()`).

**Dashboard and alerts.** The optional `observability` profile starts
Prometheus and Grafana:

```bash
docker compose --profile observability up -d   # Grafana http://localhost:3000, Prometheus http://localhost:9090
```

Grafana opens on the **AegisScale overview** dashboard (anonymous read-only;
log in as `admin` with `GRAFANA_ADMIN_PASSWORD` to explore): health at a
glance, scaling decisions (forecasts, R², replicas, events), the telemetry
pipeline (throughput, tick duration, failures) and the API (rate, p50/p95/p99).
Data source and dashboard are provisioned from `ops/grafana/`; the dashboard
JSON is generated by `scripts/build_dashboard.py`, and CI fails if they drift.

Prometheus evaluates eight alert rules (`ops/prometheus-rules.yml`, checked
by `promtool` in CI): a target down, the daemon or streamer stalled, a scale-out refused by the actuator, API
5xx ratio above 5%, API p95 above 500 ms, malformed telemetry dropped, and
store writes failing. Firing alerts show at http://localhost:9090/alerts and
on the dashboard; routing them to people is Alertmanager's job, not set up here.

**Liveness.** The daemon and streamer have no HTTP API, so each publishes a
"last progress" timestamp (`aegis_daemon_last_tick_timestamp_seconds`,
`aegis_streamer_last_publish_timestamp_seconds`). Their healthchecks
(`python -m common.healthcheck`) fail when it is more than 30 s old, which
catches a stuck process, not only a dead one. If Redpanda goes down the
streamer turns unhealthy (it can't publish) while the daemon stays healthy
(its loop still ticks), and both recover on their own.

**Request IDs and logs.** Every API response carries `X-Request-ID`: the
caller's, if it is a short id of `[A-Za-z0-9._-]`, otherwise a generated one
(arbitrary header text is never echoed into logs). The id is bound to the
log context, so every line written while serving the request carries it,
including the structured access log:

```json
{"logger": "aegis_api.access", "message": "request completed", "request_id": "3f9a…",
 "method": "GET", "path": "/api/v1/events", "route": "/api/v1/events", "status": 200, "duration_ms": 15.1}
```

## Simulated anomaly schedule

| Anomaly | Target | Cadence | Profile |
|---|---|---|---|
| Flash sale | `order-api` | every 5 min, 60 s window | RPS ramps exponentially to 1200; CPU climbs linearly to 92 % |
| Memory leak | `auth-service` | every 7 min | RAM rises monotonically to 95 %, then hard-resets (crash/restart cycle) |
| Baseline | all | continuous | CPU 30 ± 5 %, RAM 45 ± 3 %, RPS 120 ± 15 (Gaussian) |

## Prediction & actuation model

1. The daemon keeps two windows of samples per service: the last **60 s**
   (linear model) and the last **20 min** (Holt-Winters).
2. Every **5 seconds** it forecasts each metric **15 minutes ahead**
   ([ADR-0015](docs/adr/0015-holt-winters-forecasting.md)):
   - **Holt-Winters**, once it has found a season (the flash sale repeats
     every 5 min, the leak every 7 min; two cycles needed, so ~10-14 min
     after start). It learns level, trend and the repeating shape, so it
     expects the next spike *before* it starts. Confidence = the
     **probability of a breach**, from its prediction interval.
   - **Linear** (scikit-learn `LinearRegression` on the 60 s window) before
     that, and as a safety net when Holt-Winters isn't confident. Its
     confidence is the fit's **R²**.
   Both are compared with the same operator gate. `FORECASTER=linear` turns
   Holt-Winters off.
3. If CPU ≥ 85 % or RPS ≥ 900 (85 % of the 1,060 req/s rated capacity) is
   forecast **and** confidence clears the operator gate (0.80 at default
   alpha 0.30), the
   daemon writes a scaling event with status `PENDING_MOCK_SCALE_OUT`,
   bumps its replica registry (e.g. 2 → 5, capped at 10), and hands the new
   count to the **actuator** in a background task, so forecasting for other
   services never waits on it. Only when the actuator has applied it is
   `EXECUTED_SUCCESSFULLY` recorded; if it refuses, the event becomes
   `ACTUATION_FAILED` and the registry is rolled back.
   - `ACTUATOR=simulated` (default, Docker Compose): waits ~2 s and succeeds.
   - `ACTUATOR=kubernetes`: patches the `/scale` subresource of one
     Deployment per service in `K8S_NAMESPACE`, with the pod's service
     account. At startup the daemon reads the actual counts, so a restart
     doesn't forget a scale-out ([ADR-0013](docs/adr/0013-kubernetes-actuator.md)).
4. A monotonic RAM trend projected past 90 % raises an `ALERT_MEMORY_PRESSURE`
   anomaly record (restart signature — no horizontal scaling), which feeds the
   root-cause panel.
5. Scale-in is deliberately slower than scale-out. In a prediction cycle
   where no breach is projected, a service whose last replica change was
   more than 3 minutes ago drops **one** replica, which restarts that
   3-minute clock. So 5 → 2 takes about 9 minutes, down to the floor of 2.
   (Fast scale-out, slow scale-in avoids flapping: thrashing replicas up and
   down on a noisy signal.)

### Operator knobs (sidebar → daemon feedback loop)

The dashboard sends `PATCH /api/v1/controls` with only the knob that moved,
the API writes an `operator_controls` point into `autoscaling_events`, and
the daemon re-reads it every prediction cycle:

* **Model Anomaly Sensitivity Alpha** (0.01–1.0): mapped to the required
  confidence gate via `clamp(0.95 − 0.5·α, 0.50, 0.95)` — default α = 0.30
  reproduces the specified 0.80 gate; higher α = more sensitive.
* **Automated AI Scaling toggle**: when off (Manual Intervention Override
  Mode) alerts are logged as `PENDING_MANUAL_APPROVAL` and no replicas mutate.

### How much better is Holt-Winters? (backtest)

Replay the streamer's own simulated traffic through both models, with the
production gate:

```bash
python scripts/backtest_forecast.py            # 45 min, seed 7; --minutes, --seed
```

It warns about the flash sale ~5 minutes ahead (linear: ~20 s), within
seconds of the real start, and is ~20x more accurate 15 minutes out. Full
results and caveats: [ADR-0015](docs/adr/0015-holt-winters-forecasting.md).
`tests/test_backtest.py` keeps that result true on every PR.

## Payload contracts

Kafka topic `system-telemetry`:

```json
{
  "timestamp": "2026-07-03T17:00:00.123Z",
  "service_name": "order-api",
  "metrics": {
    "cpu_percentage": 45.2,
    "ram_percentage": 50.1,
    "requests_per_second": 142
  },
  "current_replicas": 2
}
```

InfluxDB `autoscaling_events` / measurement `scaling_event` (tags:
`target_service`, `scaling_action`; fields shown flattened):

```json
{
  "event_id": "evt_3f9a1c2b7d4e_scale_out",
  "trigger_timestamp": "2026-07-03T17:00:05.000Z",
  "target_service": "order-api",
  "predicted_breach_time": "2026-07-03T17:15:00.000Z",
  "metric_context": "RPS projected at 1350, exceeding threshold 900",
  "scaling_action": "SCALE_OUT",
  "replica_shift": { "before": 2, "after": 5 },
  "system_status": "EXECUTED_SUCCESSFULLY"
}
```

(`replica_shift.before/after` are stored as the integer fields
`replicas_before` / `replicas_after`, since Influx fields are scalar.)

`event_id` is `evt_<12 hex chars of a UUID4>_<scaling_action>`. It ties an
event's `PENDING_*` record to its `EXECUTED_SUCCESSFULLY` record, so it has to
be unique.

## Failure-mode engineering

* **Boot-order races**: every external connection (Redpanda, InfluxDB) is
  wrapped in an exponential-backoff loop — 1 s, 2 s, 4 s, 8 s — for up to
  5 attempts before raising a fatal crash; compose additionally gates the
  Python services on Redpanda/InfluxDB health checks.
* **Structured logging**: every Python service (streamer, daemon, API,
  dashboard) logs single-line JSON records via
  Python's native `logging` module — no `print` statements.
* **Thread safety**: the replica registry is guarded by an `asyncio.Lock`;
  sliding-window reads snapshot the deque; all blocking InfluxDB I/O is
  dispatched through `asyncio.to_thread` so the event loop never stalls.
* **Malformed payloads** are logged and dropped, never crash the consumer.
* **Graceful shutdown**: on SIGTERM the daemon stops immediately even if no
  telemetry is arriving, lets in-flight scale-out confirmations finish, then
  closes Kafka and InfluxDB. If either loop crashes, the error is re-raised
  so the container exits non-zero and Docker restarts it.

## Design notes / deliberate deviations

* **`influxdb-client` instead of `influxdb-client-3`**: the spec pairs the v3
  client with the `influxdb:2.7` server, but the v3 client speaks the
  InfluxDB 3.x (IOx/FlightSQL) API and cannot target a 2.7 instance. The
  official v2 client (`influxdb-client`) is used against the pinned 2.7 image.
* **UI stack**: Streamlit + Plotly was chosen over FastAPI/React for a
  single-file, zero-node-toolchain deployment; `st.fragment(run_every=…)`
  gives per-panel background streaming without full-page rerender lag.
* The `telemetry_raw` bucket is provisioned by the InfluxDB bootstrap
  container; the daemon idempotently creates `autoscaling_events` on startup.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `permission denied ... docker.sock` | Add yourself to the `docker` group (see Prerequisites) and re-login. |
| Port 8501 or 8086 already in use | Change the host port in `docker-compose.yml`, e.g. `"127.0.0.1:8502:8501"`. |
| Dashboard says "Can't reach the AegisScale API" | `docker compose ps api` and `docker compose logs api`: the dashboard reads everything through the API, so it starts after the API is healthy and recovers by itself once the API is back. |
| Dashboard says "Waiting for telemetry…" for > 2 min | `docker compose logs streamer daemon` — the backoff/retry logs identify which connection is failing. |
| `streamer`/`daemon` exit at boot | They crash-exit after 5 failed connection attempts by design; `restart: unless-stopped` relaunches them — this self-heals once Redpanda/InfluxDB finish booting. |
| `required variable ... is missing a value` | No `.env` yet: `cp .env.example .env`. |
| daemon/API log `unauthorized` from InfluxDB after editing `INFLUX_TOKEN` | InfluxDB only applies the token on first boot. Put the old value back, or reset the data with `docker compose down -v`. |
| Want a totally clean slate | `docker compose down -v && docker compose up --build` |

## Development

Runs entirely in containers, but the pure model/simulation logic (forecast
fitting, confidence gating, anomaly ramps) is unit-tested outside Docker:

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
pre-commit install          # run the checks below on every commit

ruff check . && ruff format --check .   # lint + formatting
mypy                                    # type check (files set in pyproject.toml)
pytest                                  # unit tests; warnings are errors
```

The **integration suite** (`tests/integration/`) runs against the real
stack: telemetry through Redpanda, forecasts from the daemon, results read
back from InfluxDB through the API, plus the dashboard and Prometheus. It
checks that a flash sale produces a scale-out that goes PENDING ->
EXECUTED, that the memory leak raises an alert without scaling, and the
auth, request-id and metrics surfaces. It is opt-in:

```bash
docker compose --profile observability up -d --build --wait
set -a; source .env; set +a
pytest -m integration            # ~15 s on a fresh stack; restores operator controls
```

Assertions poll for a condition (`eventually(...)`) rather than sleeping a
fixed time, so the suite is as fast as the system and fails with a message
naming what never happened. Point it elsewhere with `AEGIS_API_URL`,
`AEGIS_DASHBOARD_URL` and `AEGIS_PROMETHEUS_URL`.

Dependencies are declared in `requirements.in` files and locked into
`requirements.txt` with exact versions and hashes for every package,
transitive ones included. The root `requirements.in` is the dev
environment (all services plus ruff, mypy, pre-commit and uv); each
service's lock is what ships in its image, and is constrained to the root
lock, so tests run exactly the versions the images ship. To add or
upgrade a dependency:

```bash
# edit the relevant requirements.in, then:
scripts/lock.sh                          # re-lock; existing pins are kept
scripts/lock.sh --upgrade-package NAME   # deliberately move one package
```

CI fails if a lock is out of date. All tool configuration lives in
`pyproject.toml`.

CI (`.github/workflows/ci.yml`) runs four parallel jobs on every push and
pull request:

| Job | What it checks |
|---|---|
| Lint & format | `ruff check` (incl. bugbear, bandit, async pitfalls), `ruff format --check`, and that the dependency locks are current |
| Type check | `mypy` with `disallow_untyped_defs` and the pydantic plugin |
| Unit tests | `pytest`, with warnings treated as errors |
| Images & integration | `docker compose build`; imports each entrypoint inside its image as non-root; then starts the whole stack with `up --wait` and runs the integration suite against it (service logs are printed on failure) |

To make `git blame` skip the formatting-only commit locally, run
`git config blame.ignoreRevsFile .git-blame-ignore-revs` (GitHub does this automatically).

Code shared by every service lives in `common/`: the service list,
control defaults and event-status names (`constants.py`), JSON logging
(`logs.py`), connection retry with backoff (`retry.py`) and the InfluxDB
bootstrap (`influx.py`). Each image copies it next to its entrypoint, so
every service is built with the **repo root** as its Docker build context
(`.dockerignore` keeps `.venv`, `.git` and tests out of it).

To tune the simulation: anomaly cadence lives at the top of
`streamer/main.py` (`FLASH_SALE_PERIOD_S`, `MEMORY_LEAK_PERIOD_S`); model
thresholds and cooldowns are the defaults of `EngineConfig`
(`daemon/autoscaler/service.py`) and `Thresholds` (`daemon/autoscaler/policy.py`).

### Daemon layout

The daemon is layered so the decision logic never touches infrastructure.
Dependencies point inward: adapters → service → policy/forecasting → domain.

| Module (`daemon/autoscaler/`) | Responsibility | I/O? |
|---|---|---|
| `domain.py` | Value objects: `Sample`, `Forecast`, `ScalingEvent`, `OperatorControls` | no |
| `forecasting.py` | Sliding windows, linear fit, Holt-Winters as a `Forecast`, confidence gate | no |
| `holt_winters.py` | Holt-Winters: season detection, fit, prediction intervals (numpy only) | no |
| `policy.py` | Which forecast breaches, and what to do about it (pure functions) | no |
| `registry.py` | Replica counts the engine believes in, rollback and startup reconcile, injectable clock | no |
| `ports.py` | `Protocol`s the engine needs: `TelemetrySource`, `Store`, `Actuator`, `EngineMetrics` | no |
| `service.py` | Ingest/predict loops, failure containment, shutdown | via ports |
| `adapters/kafka.py`, `adapters/influx.py` | Redpanda and InfluxDB implementations of the ports | yes |
| `adapters/kubernetes.py`, `adapters/simulated.py` | Actuators: the Kubernetes `/scale` API, or a simulation | k8s: yes |

`daemon/predictor.py` is the composition root: it reads settings, builds
the real adapters and starts the service. Tests drive the service with
in-memory fakes of the ports and test the policy with plain values.

### API layout

The API follows the same shape: thin routers over a repository port.

| Module (`api/aegis_api/`) | Responsibility |
|---|---|
| `schemas.py` | HTTP contract; `ServiceName`/`EventStatus` enums generated from `common/constants.py` |
| `routers/` | `health`, `metrics`, `controls`: validate, call the repository, return models |
| `repository.py` | `Repository` Protocol, `InfluxRepository`, and the Flux builders as pure functions |
| `controls.py` | Per-field merge of stored operator controls (pure) |
| `security.py` | API-key dependency; the key is injected, not a global |
| `app.py` | `create_app(settings, repository=...)` application factory |

`api/main.py` is the composition root (`uvicorn main:app`). Query
parameters are validated declaratively (enums, `ge`/`le` bounds), so bad
input is a `422` before any handler runs, the allowed values appear in the
OpenAPI docs, and only enum members and range-checked integers ever reach
a Flux query. Tests build the app around an in-memory repository.

## Teardown

```bash
docker compose down          # keep volumes/state
docker compose down -v       # full reset including stored metrics
```
