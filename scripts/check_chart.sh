#!/usr/bin/env bash
# Validate the Helm chart without a cluster. Run locally or in CI:
#   scripts/check_chart.sh
# Needs helm and kubeconform on PATH.
set -euo pipefail
cd "$(dirname "$0")/.."

CHART=deploy/helm/aegisscale
K8S_VERSION=1.37.0          # matches the kind node image in deploy/kind/cluster.yaml
SECRETS=(--set secrets.influxAdminPassword=ci --set secrets.influxToken=ci --set secrets.apiKey=ci)

echo "== helm lint"
helm lint --strict "$CHART" "${SECRETS[@]}"

# Every supported shape of the chart must render to valid Kubernetes objects.
# -strict fails on unknown fields: a misspelled readinessProbe would otherwise
# be dropped silently and the pod would run with no probe at all.
variants=(
  ""
  "--set app.enabled=true"
  "--set daemon.actuator=simulated"
  "--set secrets.existingSecret=aegis-secrets"
  "--set redpanda.enabled=false --set redpanda.externalBootstrap=kafka:9092 --set influxdb.enabled=false --set influxdb.externalUrl=http://influx:8086"
)
for v in "${variants[@]}"; do
  echo "== render + kubeconform: ${v:-defaults}"
  # shellcheck disable=SC2086  # $v holds several flags on purpose
  helm template ci "$CHART" "${SECRETS[@]}" $v \
    | kubeconform -strict -summary -kubernetes-version "$K8S_VERSION" -
done

# The chart must refuse bad input instead of deploying something broken.
must_fail() {
  local why=$1; shift
  if helm template ci "$CHART" "$@" >/dev/null 2>&1; then
    echo "FAIL: chart accepted $why"; exit 1
  fi
  echo "ok: rejects $why"
}
echo "== negative cases"
must_fail "missing secrets"
must_fail "a misspelled value" "${SECRETS[@]}" --set daemon.actuatr=kubernetes
must_fail "an unknown actuator" "${SECRETS[@]}" --set daemon.actuator=magic
must_fail "an unknown forecaster" "${SECRETS[@]}" --set daemon.forecaster=magic
must_fail "an invalid namespace" "${SECRETS[@]}" --set workloads.namespace=Bad_Name
echo "chart OK"
