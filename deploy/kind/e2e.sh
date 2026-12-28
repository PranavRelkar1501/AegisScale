#!/usr/bin/env bash
# End-to-end checks against a cluster installed by deploy/kind/up.sh:
#   deploy/kind/e2e.sh
# Proves the system works, not just that it installed:
#   1. every pod is ready and none has restarted
#   2. the daemon scales a real Deployment (order-api's flash sale starts as
#      soon as the streamer does) and the new pods become ready
#   3. the API records that scale-out as EXECUTED_SUCCESSFULLY, with no
#      ACTUATION_FAILED events
#   4. the daemon's ServiceAccount can do what it needs and nothing more
#   5. a helm upgrade after the scale-out succeeds and keeps the daemon's
#      replica count (the chart must not fight the autoscaler)
set -euo pipefail

NAMESPACE=aegisscale
WORKLOADS=aegis-workloads
RELEASE=aegis
TARGET=order-api
TIMEOUT_S=${E2E_TIMEOUT_S:-240}
K=(kubectl --context kind-aegisscale)

fail() { echo "FAIL: $*" >&2; exit 1; }
pass() { echo "ok: $*"; }

echo "== 1. pods ready, zero restarts"
"${K[@]}" wait -n "$NAMESPACE" --for=condition=Ready pod \
  -l "app.kubernetes.io/instance=$RELEASE" --timeout=120s >/dev/null
restarts=$("${K[@]}" get pods -n "$NAMESPACE" -l "app.kubernetes.io/instance=$RELEASE" \
  -o jsonpath='{range .items[*]}{.metadata.name}={range .status.containerStatuses[*]}{.restartCount}{" "}{end}{"\n"}{end}')
echo "$restarts"
if grep -qE '=([0-9]+ )*[1-9]' <<<"$restarts"; then fail "a container restarted"; fi
pass "all pods ready, no restarts"

echo "== 2. $TARGET is scaled out for real"
initial=$(helm get values "$RELEASE" -n "$NAMESPACE" --all -o json \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["workloads"]["initialReplicas"])')
deadline=$((SECONDS + TIMEOUT_S))
while :; do
  read -r want ready < <("${K[@]}" get deploy "$TARGET" -n "$WORKLOADS" \
    -o jsonpath='{.spec.replicas} {.status.readyReplicas}{"\n"}')
  if [ "$want" -gt "$initial" ] && [ "${ready:-0}" -eq "$want" ]; then break; fi
  [ $SECONDS -lt $deadline ] || fail "$TARGET still at ${want} replicas (${ready:-0} ready) after ${TIMEOUT_S}s"
  sleep 5
done
pass "$TARGET scaled $initial -> $want, all $want pods ready"

echo "== 3. the API recorded it"
key=$("${K[@]}" get secret -n "$NAMESPACE" \
  "$(helm get values "$RELEASE" -n "$NAMESPACE" -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)["secrets"]["existingSecret"])')" \
  -o jsonpath='{.data.api-key}' | base64 -d)
"${K[@]}" port-forward -n "$NAMESPACE" "svc/$RELEASE-aegisscale-api" 18000:8000 >/dev/null 2>&1 &
pf=$!
trap 'kill $pf 2>/dev/null || true' EXIT
for _ in $(seq 20); do curl -sf localhost:18000/api/v1/health >/dev/null && break; sleep 1; done
curl -sf -H "X-API-Key: $key" localhost:18000/api/v1/events \
  | python3 -c '
import json, sys
target = sys.argv[1]
events = json.load(sys.stdin)
failed = [e for e in events if e["system_status"] == "ACTUATION_FAILED"]
assert not failed, f"actuation failed: {failed}"
done = [e for e in events if e["target_service"] == target
        and e["scaling_action"] == "SCALE_OUT"
        and e["system_status"] == "EXECUTED_SUCCESSFULLY"]
assert done, f"no EXECUTED_SUCCESSFULLY scale-out for {target} in {len(events)} events"
e = done[0]
print("ok: %s %s -> %s EXECUTED_SUCCESSFULLY at %s"
      % (target, e["replicas_before"], e["replicas_after"], e["time"]))
' "$TARGET"

echo "== 4. RBAC: only the replica count of the three workloads"
sa="system:serviceaccount:$NAMESPACE:$RELEASE-aegisscale-daemon"
can() { "${K[@]}" auth can-i --as="$sa" "$@" 2>/dev/null || true; }
expect() {
  local want=$1 what=$2; shift 2
  [ "$(can "$@")" = "$want" ] || fail "daemon can-i $what: expected $want"
  pass "daemon $( [ "$want" = yes ] && echo can || echo cannot ) $what"
}
expect yes "patch $TARGET/scale"       patch "deployments/$TARGET" --subresource=scale -n "$WORKLOADS"
expect no  "patch the Deployment spec" patch "deployments/$TARGET" -n "$WORKLOADS"
expect no  "scale other Deployments"   patch deployments/other --subresource=scale -n "$WORKLOADS"
expect no  "read Secrets"              get secrets -n "$NAMESPACE"
expect no  "delete pods"               delete pods -n "$WORKLOADS"

echo "== 5. helm upgrade after a scale-out keeps the daemon's decision"
before=$("${K[@]}" get deploy "$TARGET" -n "$WORKLOADS" -o jsonpath='{.spec.replicas}')
helm --kube-context kind-aegisscale upgrade "$RELEASE" "$(dirname "$0")/../helm/aegisscale" \
  -n "$NAMESPACE" --reuse-values --wait --timeout 5m >/dev/null \
  || fail "helm upgrade failed after the daemon scaled $TARGET"
after=$("${K[@]}" get deploy "$TARGET" -n "$WORKLOADS" -o jsonpath='{.spec.replicas}')
[ "$after" = "$before" ] || fail "helm upgrade reset $TARGET from $before to $after replicas"
pass "upgrade succeeded, $TARGET still at $after replicas"

echo "e2e OK"
