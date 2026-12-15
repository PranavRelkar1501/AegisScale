# 0011. The dashboard reads and writes through the API

**Status:** Accepted; supersedes [0010](0010-dashboard-reads-influxdb-directly.md)

## Context

[ADR-0010](0010-dashboard-reads-influxdb-directly.md) accepted the
dashboard querying InfluxDB directly, and named the costs: it held a
database token with write access; its Flux queries duplicated the API's,
so a query bug had to be fixed twice; and its traffic bypassed the API's
validation, auth, metrics and request logs. The API already served
everything the dashboard shows except one thing: a partial update of the
operator controls. The dashboard deliberately writes only the knob that
moved, because writing both let a stale browser tab revert a value someone
else had changed, and `PUT /api/v1/controls` sets both.

## Decision

- The dashboard becomes an ordinary API client (`app/api_client.py`).
  It gets `API_URL` and `API_KEY` and no InfluxDB settings, and its image
  no longer contains the InfluxDB client.
- The API gains **`PATCH /api/v1/controls`**: only the fields present are
  written, and at least one is required. The response is the controls now
  in effect, merged from the rows read before the write plus the new
  values, so it doesn't rely on the store showing its own write at once.
  `PUT` keeps its "set both" meaning for clients that state both.
- **Failure is explicit.** The client returns `None` when the API can't be
  reached or answers with an error, and an empty frame when there is
  simply no data yet. Panels say "can't reach the API" rather than
  "waiting for telemetry". If the stored knobs can't be loaded, the
  sidebar shows the defaults, says so, and loads the stored values once
  the API is back. A save that fails is reported to the operator.
- Filtering moves to the server (for example, pending scale-outs in the
  last minute), so the dashboard no longer builds queries.

## Consequences

- **One access-controlled path to the data.** Only the daemon and the API
  hold the database token. Every dashboard read is validated,
  authenticated, counted in `aegis_http_requests_total` and logged with a
  request id.
- **One implementation of each query.** The Flux behaviour fixed in the
  API's repository (`last()` after `pivot()`, `group()` before `limit()`)
  is now the only copy.
- **Contract tests.** The dashboard's client is unit-tested against the
  real FastAPI app around an in-memory repository, so a change to the
  API's shapes fails the dashboard's tests. The Streamlit tests run the
  whole path: script, client, routes, auth, repository. The integration
  suite also runs the client against the live stack.
- **The dashboard now depends on the API being up.** Compose starts it
  after the API is healthy, and it degrades visibly while the API is down.
  Its liveness check is still Streamlit's own, so an API outage doesn't
  restart the dashboard as well.
- **One extra hop** per panel refresh (about 30-70 ms on the local stack),
  which is negligible at refresh intervals of 2-5 s.
- The dashboard uses the single shared API key, which can also change
  controls. Per-client keys or read/control scopes are the next step;
  see ARCHITECTURE.md §9.

## Alternatives considered

- **Keep the direct reads (ADR-0010):** no longer justified, now that the
  API covers every panel.
- **Make PUT accept partial bodies:** changes the meaning of an existing
  endpoint for current clients. PATCH is the standard verb for a partial
  update.
- **A separate read-only key for the dashboard:** better least privilege,
  but the dashboard needs to write controls too. Scoped keys belong in a
  proper auth change, not in this one.
