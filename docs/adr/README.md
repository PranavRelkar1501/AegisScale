# Architecture decision records

Each record captures one decision that had real alternatives: the
context, what was decided, what it costs, and what was rejected and why.
They are short on purpose. The overall design is in
[ARCHITECTURE.md](../../ARCHITECTURE.md).

These records were written down on 2026-12-15, after most of the
decisions had been made, while the project was being hardened. They
describe the reasoning behind the code as it stands, including trade-offs
that are accepted for now. A record that is replaced stays, marked
superseded, so the history of the reasoning is kept.

| # | Decision | Status |
|---|---|---|
| [0001](0001-redpanda-event-backbone.md) | Redpanda (Kafka API) as the event backbone | Accepted |
| [0002](0002-influxdb-time-series-store.md) | InfluxDB 2.x as the system of record | Accepted |
| [0003](0003-linear-forecast-model.md) | Windowed linear regression, with R² as the confidence gate | Superseded by 0015 |
| [0004](0004-ports-and-adapters.md) | Ports and adapters in the daemon and API | Accepted |
| [0005](0005-scaling-policy.md) | Fast scale-out, slow scale-in, cooldown; alert on memory leaks | Accepted |
| [0006](0006-typed-configuration-and-secrets.md) | Typed, per-service, fail-closed configuration | Accepted |
| [0007](0007-supply-chain-and-runtime-hardening.md) | Hash-locked dependencies, digest-pinned images, non-root read-only containers | Accepted |
| [0008](0008-observability.md) | Metrics as a port, bounded labels, progress-based liveness, request ids | Accepted |
| [0009](0009-testing-strategy.md) | Test pyramid aligned with the ports; integration suite on the real stack | Accepted |
| [0010](0010-dashboard-reads-influxdb-directly.md) | The dashboard reads InfluxDB directly | Superseded by 0011 |
| [0011](0011-dashboard-reads-through-the-api.md) | The dashboard reads and writes through the API | Accepted |
| [0012](0012-grafana-dashboards-and-alerts-as-code.md) | Grafana dashboard and Prometheus alerts as code, alerting on symptoms | Accepted |
| [0013](0013-kubernetes-actuator.md) | Scale real Deployments through the Kubernetes `/scale` API, behind an `Actuator` port | Accepted |
| [0014](0014-helm-chart-and-kind.md) | Ship the stack as one Helm chart, tested on a kind cluster | Accepted |
| [0015](0015-holt-winters-forecasting.md) | Holt-Winters with peak buckets and prediction intervals | Accepted |

## Template

```markdown
# NNNN. Title

**Status:** Proposed | Accepted | Superseded by NNNN

## Context
What forces are at play; what problem needs a decision.

## Decision
What we do.

## Consequences
What gets easier, what gets harder, what we now have to live with.

## Alternatives considered
What else was on the table, and why it lost.
```
