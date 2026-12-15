# 0006. Typed, per-service, fail-closed configuration

**Status:** Accepted

## Context

Services read configuration with scattered `os.getenv` calls. The InfluxDB
token, admin password and API key were committed in plain text in
`docker-compose.yml`, and the same well-known token was the code default
in four places. A missing API key silently fell back to a known value,
which means auth was effectively off. A typo in a variable name surfaced,
if at all, as a confusing connection error minutes later.

## Decision

- **One `pydantic-settings` class per service** (`common/settings.py`).
  Each service sees only what it needs: the streamer never receives the
  InfluxDB token, and only the API receives `API_KEY`.
- **Validate at startup:** a bad or missing value stops the process with
  a message naming the variable.
- **Secrets have no defaults** (fail closed) and are `SecretStr`, which
  prints as `**********` in reprs, logs and tracebacks.
- **Secrets live in `.env`** (gitignored, with a template in `.env.example`).
  Compose uses `${VAR:?message}`, so it refuses to start without them.

## Consequences

- Misconfiguration fails at boot, loudly, instead of at first use.
- No secret is in the repository or its history going forward, and none
  leaks into logs by accident.
- Least privilege between services is enforced by types rather than by
  convention.
- First-run setup needs one extra step (`cp .env.example .env`); the
  README and compose's error message both say so.
- InfluxDB applies its token only on first boot, so changing it later
  needs a volume reset. This is documented in `.env.example`.

## Alternatives considered

- **Plain `os.getenv` with checks:** what existed; validation and masking
  end up re-implemented per service.
- **A secrets manager (Vault, cloud KMS):** the right answer in
  production, and the settings classes would read from it unchanged
  (pydantic-settings supports custom sources). Out of scope for a local
  stack.
