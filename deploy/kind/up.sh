#!/usr/bin/env bash
# Create a local kind cluster and install AegisScale with Helm.
#
#   deploy/kind/up.sh          # create (or reuse) the cluster, build, load, install, test
#   deploy/kind/down.sh        # delete the cluster
#
# Needs docker, kind, kubectl and helm. Uses ~2 GB of RAM while running.
set -euo pipefail
cd "$(dirname "$0")/../.."

CLUSTER=aegisscale
NAMESPACE=aegisscale
RELEASE=aegis
TAG=dev
COMPONENTS=(streamer daemon api)

# Not `kind get clusters | grep -q`: with pipefail, grep exiting at the first
# match can SIGPIPE kind and make an existing cluster look missing.
if ! grep -qx "$CLUSTER" <<<"$(kind get clusters 2>/dev/null)"; then
  kind create cluster --config deploy/kind/cluster.yaml --wait 120s
fi
kubectl config use-context "kind-$CLUSTER" >/dev/null

# Build each image from the repo root (they COPY common/), then copy it into
# the kind node: the node has its own image store and can't see local images.
for c in "${COMPONENTS[@]}"; do
  docker build -q -t "aegisscale-$c:$TAG" -f "$c/Dockerfile" . >/dev/null
  kind load docker-image "aegisscale-$c:$TAG" --name "$CLUSTER"
done

# Secrets: generated once, kept in the cluster, never written to disk or git.
kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
if ! kubectl get secret aegis-secrets -n "$NAMESPACE" >/dev/null 2>&1; then
  kubectl create secret generic aegis-secrets -n "$NAMESPACE" \
    --from-literal=influx-admin-password="$(openssl rand -hex 16)" \
    --from-literal=influx-token="$(openssl rand -hex 32)" \
    --from-literal=api-key="$(openssl rand -hex 24)"
fi

helm upgrade --install "$RELEASE" deploy/helm/aegisscale \
  --namespace "$NAMESPACE" \
  --set secrets.existingSecret=aegis-secrets \
  --set image.tag="$TAG" \
  --wait --timeout 10m

helm test "$RELEASE" -n "$NAMESPACE" --logs
kubectl get pods -n "$NAMESPACE"
kubectl get deploy -n aegis-workloads
