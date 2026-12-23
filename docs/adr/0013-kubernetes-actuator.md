# 0013. Scale real Deployments through the Kubernetes `/scale` API, behind an `Actuator` port

**Status:** Accepted

## Context

The daemon decided scale-outs but only changed a counter in memory, then
recorded `EXECUTED_SUCCESSFULLY` after a fixed delay: "executed" meant
nothing had been checked. A restart also forgot every replica count.

## Decision

- **An `Actuator` port** (`ports.py`) with two methods: `set_replicas` and
  `current_replicas`. The engine still decides and keeps its bookkeeping in
  `ReplicaRegistry`; the actuator only carries a decision out.
  - `SimulatedActuator`: the old behaviour (wait ~2 s, succeed), the default,
    so Docker Compose, tests and the demo are unchanged.
  - `KubernetesActuator` (`ACTUATOR=kubernetes`): one Deployment per service
    in `K8S_NAMESPACE`, scaled with a **merge patch on the `/scale`
    subresource**. `/scale` changes only the replica count and needs only
    `get` and `patch` on `deployments/scale` in one namespace: the daemon
    can't change images, env or anything else.
- **`EXECUTED` means executed.** The event is confirmed only after the API
  server accepted the change. A refusal (RBAC, missing Deployment, timeout)
  records `ACTUATION_FAILED`, rolls the registry back, and fires the
  `AegisActuationFailing` alert. The rollback is compare-and-set: it never
  overwrites a newer decision made meanwhile.
- **Reconcile at startup.** The daemon reads each Deployment's replicas
  before its loops start (clamped to the limits), so a restart keeps a
  scale-out instead of dropping back to the floor.
- **In-cluster auth, no client library.** The API address comes from
  `KUBERNETES_SERVICE_HOST`/`_PORT`, the token and CA from the mounted
  service account. The token is **re-read on every call**: bound tokens
  rotate about hourly, and a cached one fails with 401 after an hour.
  urllib3 (already present via the InfluxDB client) in a worker thread, no
  retries hidden in the client: the engine decides what a failure means.

## Consequences

- The decision path is unchanged and still unit-tested without a cluster;
  the adapter is tested against a fake API server over real HTTP (path,
  verb, patch type, token rotation, error messages).
- The daemon is now a controller of those Deployments. Nothing else may
  scale them: an HPA on the same Deployment would fight it. Documented in
  the Helm chart.
- The status name `PENDING_MOCK_SCALE_OUT` is kept: it is stored data and
  an API filter value. Renaming it is a migration, not a refactor.

## Alternatives considered

- **Official `kubernetes` Python client.** Complete and typed; ~30 MB of
  generated code for two endpoints, and it hides the requests being made.
- **Patch the whole Deployment (`spec.replicas`).** Same effect, but needs
  `patch` on `deployments`, which also allows changing the image: far more
  power than scaling needs.
- **Emit a desired-replicas metric for an HPA or KEDA.** The cluster then
  owns reconciliation and nothing fights; the right design for a shared
  cluster. Here it would hide the actuation behind two more components; a
  good next step.
- **A custom controller with a CRD** (`kopf`, controller-runtime). The
  Kubernetes-native way to own reconciliation; much more machinery than
  three Deployments need today.
