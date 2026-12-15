# 0002. InfluxDB 2.x as the system of record

**Status:** Accepted

## Context

Almost everything the system stores is timestamped: raw telemetry every
second, forecasts every 5 s, replica state, and scaling events. Reads are
time-windowed ("last 5 minutes", "latest per service", "events in the
last 2 hours"). Old raw data loses value quickly. The dashboard needs
these queries to be cheap enough to refresh every 2-5 s.

## Decision

Use **InfluxDB 2.x** (pinned by digest) with two buckets:
`telemetry_raw` (telemetry, forecasts) and `autoscaling_events` (scaling
events, replica state, operator controls). Use the official v2 Python
client (`influxdb-client`); the v3 client speaks the 3.x API and can't
target a 2.x server. Scaling events are stored as an append-only series of
records sharing an `event_id` (PENDING, then EXECUTED), never updated in
place.

## Consequences

- Windowed and "latest per group" queries are native (`range`, `last`,
  `pivot`), and retention is a bucket setting.
- Append-only events give a natural audit trail of every decision.
- **Flux has sharp edges**, and this project hit three: `last()` after
  `pivot()` must name `_time`; `limit()` applies per table unless the stream
  is `group()`ed first; and filters on *fields* (like `system_status`)
  only work after `pivot()`. Each is now a pure-function test of the query
  builders in `api/aegis_api/repository.py`.
- Operator controls (a tiny key-value need) also live here. That is
  convenient, but it is the reason per-field writes and merge-on-read
  logic exist.
- Upgrades can be one-way: 2.10 migrates token storage irreversibly (it
  keeps a backup), so database upgrades are verified with the integration
  suite rather than merged blind.

## Alternatives considered

- **PostgreSQL + TimescaleDB:** SQL, real updates and transactions, and
  one store for controls as well. A strong option, and the likely choice
  if relational data grew. It needs more schema and retention setup for
  the same result here.
- **Prometheus as the store:** ideal for operational metrics (and now
  used for exactly that, see ADR-0008), but it is pull-based, not meant
  for event records with string fields, and not a system of record.
- **InfluxDB 3:** a different API and client; the 2.x line is the stable,
  well-documented target for a self-hosted single node.
