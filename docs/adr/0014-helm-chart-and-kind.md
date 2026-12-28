# 0014. Ship the stack as one Helm chart, tested on a kind cluster

**Status:** Accepted

## Context

ADR-0013 lets the daemon scale real Deployments, but the stack itself only
ran under Docker Compose. Something has to describe it as Kubernetes objects:
the services, their probes and limits, the daemon's permissions, and the
Deployments it scales.

## Decision

- **One chart, `deploy/helm/aegisscale`**, for streamer, daemon, API,
  optional dashboard, Redpanda, InfluxDB and three stand-in workloads.
- **Redpanda and InfluxDB are StatefulSets with a volume each**, for a demo
  or dev cluster. Each can be switched off and pointed at an external
  service (`redpanda.externalBootstrap`, `influxdb.externalUrl`): in
  production they'd be a managed service or an operator, not this chart.
- **Probes say what they mean.** API readiness is `/api/v1/health`, which
  is 503 while InfluxDB is down; its liveness is only a TCP check, because
  restarting the API wouldn't fix the database. The daemon and streamer have
  no HTTP API, so liveness checks *progress*: the last tick / last publish
  timestamp they export must be under 30 s old.
- **No crash loops while dependencies start.** The first kind install showed
  Redpanda taking ~90 s; streamer, daemon and API gave up first and restarted
  (2-4 times each), and liveness killed the daemon while it was only waiting,
  because the startup probe passed as soon as `/metrics` answered. Now an
  init container waits until Redpanda / InfluxDB accept connections, and the
  startup probe requires the first real tick / publish (up to 5 min) before
  liveness starts. A clean reinstall: zero restarts. The apps keep their own
  retries, for dependencies that drop out later.
- **Least privilege.** Only the daemon's pod gets a ServiceAccount token. Its
  Role, in the workloads namespace, allows `get` and `patch` on
  `deployments/scale` for the three named Deployments, nothing else. With
  `daemon.actuator=simulated` the Role isn't rendered at all.
- **One daemon, `Recreate` strategy.** It's a controller: two copies would
  scale the same Deployments. A rolling update briefly runs two.
- **The chart doesn't fight the autoscaler over `spec.replicas`.** Found by
  the e2e test: once the daemon scaled `order-api`, every `helm upgrade`
  failed, because Helm 4's server-side apply saw the daemon owning
  `.spec.replicas` and the chart asserting a different value (Helm 3's
  merge would instead have reset the count silently). The workload
  templates now render the live replica count (`lookup`) when the
  Deployment exists; `initialReplicas` applies only on first install.
  `--force-conflicts` was rejected: it would undo every scale-out on each
  deploy. Real services scaled by AegisScale need the same rule in their
  own charts, as with an HPA.
- **Hardened pods.** Non-root, read-only root filesystem, all capabilities
  dropped, RuntimeDefault seccomp; the workloads namespace enforces the
  `restricted` Pod Security Standard.
- **Secrets fail closed.** No defaults: install fails unless the three
  secrets are given or `secrets.existingSecret` names a Secret managed
  elsewhere. A checksum annotation rolls pods when the chart's Secret changes.
- **Typos fail.** `values.schema.json` rejects unknown keys and bad values.
- **Checked in CI without a cluster** (`scripts/check_chart.sh`): `helm lint
  --strict`; five configurations rendered and validated with
  `kubeconform -strict` against the Kubernetes 1.37 schemas; and four inputs
  the chart must refuse.
- **Run locally on kind** (`deploy/kind/up.sh`): one node, image pinned by
  digest, images loaded with `kind load`, secrets generated inside the
  cluster, then `helm test`.
- **And in CI on kind** (`deploy/kind/e2e.sh`, job *Kubernetes e2e*): the
  same `up.sh`, then checks that the system *works*, not just installs:
  zero restarts, `order-api` scaled with its new pods ready, the scale-out
  recorded as `EXECUTED_SUCCESSFULLY` with no `ACTUATION_FAILED`, and
  `kubectl auth can-i` confirming the daemon's limits. The flash sale starts
  when the streamer does, so the scale-out is deterministic, not flaky.
  Tool versions live in one place, `scripts/install_k8s_tools.sh`.

## Consequences

- One command gets the whole system on Kubernetes, and the autoscaler is
  scaling real Deployments there.
- The chart is a second description of the stack next to
  `docker-compose.yml`; a new setting has to be added to both.
- The bundled Redpanda and InfluxDB are single replicas: fine for a demo,
  not for production.
- kind needs about 2 GB of free RAM.

## Alternatives considered

- **Plain manifests or Kustomize.** Fine for one environment, but the
  switches here (actuator, bundled vs external stores, optional dashboard)
  are exactly what Helm values and conditionals are for.
- **Upstream Redpanda and InfluxDB charts as dependencies.** Production
  grade, but far heavier (Redpanda's chart wants several GB of RAM) and
  much harder to review. A small chart of our own fits a laptop.
- **An HPA instead of the daemon.** The HPA reacts to current load; the
  point of this project is scaling *before* the breach. They must not both
  own `spec.replicas`, so the workloads carry an annotation saying who does.
- **minikube or k3d instead of kind.** All would work; kind runs the same
  way in GitHub Actions, so local and CI clusters match.
