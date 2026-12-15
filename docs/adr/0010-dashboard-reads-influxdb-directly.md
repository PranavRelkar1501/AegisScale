# 0010. The dashboard reads InfluxDB directly

**Status:** Superseded by [0011](0011-dashboard-reads-through-the-api.md)

## Context

The Streamlit dashboard predates the REST API. It queries InfluxDB with
Flux (via `query_data_frame`, straight into pandas) and writes operator
controls there directly. The API now offers the same data with validation,
auth, request ids and metrics. There are two read paths into the same data.

## Decision

Keep the dashboard on InfluxDB for now, and record it as a known trade-off
rather than an accident.

## Consequences

- **For it:** the dashboard's panels need shapes the API doesn't expose
  yet (windowed history as DataFrames for plotting), and moving them would
  mean building API endpoints for a single consumer. It also keeps the
  dashboard working while the API is restarted or changed.
- **Against it:**
  - The dashboard holds the InfluxDB token (with write access) instead of
    a scoped API credential.
  - The query logic is duplicated. The tricky Flux behaviour fixed in the
    API's repository had to be fixed separately in the dashboard (the
    per-field controls merge).
  - Dashboard requests don't appear in API metrics or logs.
- **When to revisit:** as soon as there is more than one dashboard user
  to authenticate, or the store changes. The move is mechanical: add
  history endpoints to the API, then replace `query_frame()` with HTTP
  calls. The API's repository and validation are already in place.

## Alternatives considered

- **Route the dashboard through the API now:** the cleaner end state
  (one access-controlled path), deferred as above.
- **Expose InfluxDB to API clients as well:** rejected; the API exists to
  put validation and auth in front of the store.
