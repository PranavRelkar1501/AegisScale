# 0012. Grafana dashboard and Prometheus alerts as code, alerting on symptoms

**Status:** Accepted

## Context

The services exported Prometheus metrics ([ADR-0008](0008-observability.md)),
but the only way to see them was typing PromQL into Prometheus, and nothing
told anyone when something broke. An operator needs one screen that answers
"is it healthy, and if not, where?", and a signal when it isn't.

## Decision

- **Grafana** in the existing `observability` Compose profile, next to
  Prometheus. Anonymous visitors get read-only access; the admin password
  comes from `.env` (fail-closed, like every other secret).
- **Everything provisioned from git.** The data source and dashboard are
  files under `ops/grafana/`, loaded at startup. Grafana's own database is a
  tmpfs, rebuilt on every start, and the container is read-only like the
  others ([ADR-0007](0007-supply-chain-and-runtime-hardening.md)). UI edits
  are disabled: a change is a pull request.
- **The dashboard is generated** by `scripts/build_dashboard.py` (standard
  library only), one short call per panel. A reviewer reads "p95 of API
  latency" instead of 1,000 lines of JSON; CI fails if the JSON drifts from
  the generator.
- **Layout follows the questions in order:** health at a glance (targets
  up, seconds since the last tick and the last publish, alerts firing, 5xx
  ratio, p95), then scaling decisions, the telemetry pipeline and the API.
  Shared crosshair, so a spike lines up across panels.
- **Seven alert rules on symptoms, each with a `for:` duration** and a
  description saying what to check: a target down; the daemon or streamer
  stalled (progress, not process, per ADR-0008); API 5xx ratio > 5%; API p95
  > 500 ms; malformed telemetry dropped; store writes failing. No alert on
  CPU of the services themselves: a high forecast is the system *working*.
  `promtool` validates the config and rules in CI.
- **Labelled failure counters are created at zero.** Building the dashboard
  showed the store-failure panel empty: a labelled counter doesn't exist
  until its first `inc()`, so the first failure appears already at 1 and
  `increase()` (which needs two samples) never sees it, so the alert would
  miss it. The operations are now a closed `StoreOperation` type, and the
  adapter registers each at 0 on startup.

## Consequences

- Dashboards and alerts are reviewed, versioned and identical in every
  environment; nobody can "fix" a panel in production and lose it.
- The trade-off: exploring in the UI can't be saved. Copy the panel's JSON
  into the generator instead.
- Alerts are visible (Prometheus UI, dashboard) but not delivered.
  Alertmanager with routing and silences is the next step for a real on-call.

## Alternatives considered

- **Build dashboards in the UI and export JSON.** Fastest for one dashboard;
  diffs are unreadable and drift is invisible.
- **Grafonnet / Jsonnet or the Grafana Terraform provider.** The standard
  for many dashboards across teams; a new language or tool for one dashboard.
- **Grafana-managed alerts.** One UI for everything; ties alerting to the
  dashboard tool. Prometheus rules keep alerting working if Grafana is down.
- **Alert on causes (CPU, memory, queue depth).** Noisy, and many causes
  aren't problems; symptom alerts page only when something users see is wrong.
