# 0007. Hash-locked dependencies, digest-pinned images, non-root read-only containers

**Status:** Accepted

## Context

Only direct dependencies were pinned. Everything they pulled in floated,
which surfaced concretely: a new `anyio` release broke CI while every
local run passed. Base images were floating tags, so two builds of the
same commit could differ. Every application container ran as root, with a
writable filesystem, all default Linux capabilities, no memory limit, and
ports published on all interfaces.

## Decision

**Supply chain**
- Each service declares direct dependencies in `requirements.in`;
  `scripts/lock.sh` (uv) generates `requirements.txt` with **every**
  package pinned and **hashed**, and installs enforce the hashes.
- Service locks are constrained to the root (dev/CI) lock, so the tests
  run exactly the versions the images ship. CI fails if a lock is stale.
- Base and infrastructure images are pinned by **version and digest**;
  Dependabot proposes digest refreshes and Actions updates, but not Python
  minor upgrades (those change the runtime the locks were resolved for).

**Runtime**
- Multi-stage images: dependencies are installed into a venv in one
  stage, and the runtime stage receives only the venv and source.
- Run as **uid 10001**; source files stay root-owned, so a compromised
  process can't modify its own code. CI fails if an image runs as root.
- Compose applies `read_only` root filesystems (a small `/tmp` tmpfs is
  the only writable path), `cap_drop: [ALL]`, `no-new-privileges`, and a
  memory limit per service. Published ports bind to `127.0.0.1`.

## Consequences

- Builds are reproducible: same commit, same bytes. Upgrades are explicit
  diffs to review (`scripts/lock.sh --upgrade-package NAME`).
- A compromised dependency or process has far less to work with.
- Lock files are long (but generated), and adding a dependency is a
  two-step change.
- Ports on `127.0.0.1` mean the dashboard is not reachable from other
  machines unless the binding is deliberately changed.
- Verified on a full stack: every service runs as uid 10001 with a
  read-only `/srv`, well under its memory limit, and stops cleanly on
  SIGTERM.

## Alternatives considered

- **Pin direct dependencies only:** what existed; not reproducible.
- **Poetry / PDM projects:** they lock too, but the services ship as
  containers rather than an installable package, and `requirements.txt`
  locks keep the Dockerfiles plain `pip install`.
- **Distroless or Chainguard bases:** a smaller attack surface still, and
  a good next step. The pinned slim image was kept so that a shell exists
  for debugging and the healthchecks can use Python's standard library.
