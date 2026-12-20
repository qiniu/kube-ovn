#!/usr/bin/env bash
# End-to-end GC test for standalone Ports. It temporarily lowers the
# controller GC interval, creates a Port-owned LSP and IPAM allocation whose
# Port CR disappears without finalizer cleanup, and verifies that the
# two-sweep LSP GC deletes the data plane before the address becomes reusable.
#
# Run with: make e2e-port-gc
set -Eeuo pipefail

NS=${NS:-port-e2e-gc}
SUBNET=${SUBNET:-port-e2e-gc-subnet}
SUBNET_CIDR=${SUBNET_CIDR:-10.81.0.0/24}
SUBNET_GW=${SUBNET_GW:-10.81.0.1}
ORPHAN_PORT=${ORPHAN_PORT:-port-e2e-gc-orphan}
REUSE_PORT=${REUSE_PORT:-port-e2e-gc-reuse}
GC_INTERVAL=${GC_INTERVAL:-5}
TIMEOUT=${TIMEOUT:-120}

fail() { echo "FAIL: $*" >&2; exit 1; }
step() { echo "== $*"; }

cleanup_resources() {
  kubectl delete port "$ORPHAN_PORT" "$REUSE_PORT" --ignore-not-found --timeout=60s >/dev/null 2>&1 || true
  kubectl delete ns "$NS" --ignore-not-found --timeout=60s >/dev/null 2>&1 || true
  kubectl delete subnet "$SUBNET" --ignore-not-found --timeout=60s >/dev/null 2>&1 || true
}

port_subnet_schema=$(kubectl get crd ports.kubeovn.io -o jsonpath='{.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.subnet}' 2>/dev/null || true)
if [ -z "$port_subnet_schema" ]; then
  echo "SKIP: ports.kubeovn.io CRD is not installed"
  exit 0
fi
controller_args=$(kubectl -n kube-system get deploy kube-ovn-controller -o jsonpath='{.spec.template.spec.containers[0].args[*]}' 2>/dev/null || true)
case " $controller_args " in
  *" --enable-port=true "*) ;;
  *)
    echo "SKIP: kube-ovn-controller was not started with --enable-port=true"
    exit 0
    ;;
esac
if kubectl get validatingwebhookconfiguration kube-ovn-webhook >/dev/null 2>&1; then
  echo "SKIP: GC E2E needs controlled invalid Port state while kube-ovn-webhook is installed"
  exit 0
fi

case "$GC_INTERVAL" in
  ''|*[!0-9]*) fail "GC_INTERVAL must be a positive integer: $GC_INTERVAL" ;;
esac
[ "$GC_INTERVAL" -gt 0 ] || fail "GC_INTERVAL must be greater than zero"

controller_json=$(kubectl -n kube-system get deploy kube-ovn-controller -o json)
gc_arg_index=$(jq -r 'first(.spec.template.spec.containers[0].args | to_entries[] | select(.value | startswith("--gc-interval=")) | .key) // empty' <<<"$controller_json")
[ -n "$gc_arg_index" ] || fail "kube-ovn-controller has no --gc-interval argument to adjust"
original_gc_arg=$(jq -r --argjson index "$gc_arg_index" '.spec.template.spec.containers[0].args[$index]' <<<"$controller_json")

set_gc_interval() {
  local value="$1"
  local payload
  payload=$(jq -nc --argjson index "$gc_arg_index" --arg value "$value" \
    '[{op:"replace",path:("/spec/template/spec/containers/0/args/" + ($index | tostring)),value:$value}]')
  kubectl -n kube-system patch deploy kube-ovn-controller --type=json -p "$payload" >/dev/null
  kubectl -n kube-system rollout status deploy/kube-ovn-controller --timeout=120s >/dev/null
}

cleanup() {
  cleanup_resources
  set_gc_interval "$original_gc_arg" || true
}
trap cleanup EXIT

waitFor() {
  local what="$1"; shift
  local deadline=$((SECONDS + TIMEOUT))
  until "$@"; do
    [ "$SECONDS" -lt "$deadline" ] || fail "timed out waiting for $what"
    sleep 2
  done
}

subnetReady() { [ "$(kubectl get subnet "$1" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null)" = "True" ]; }
portReady() {
  [ "$(kubectl get port "$1" -o jsonpath='{.status.phase}' 2>/dev/null)" = "Ready" ] || return 1
  [ "$(kubectl get port "$1" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null)" = "True" ]
}
portGone() { ! kubectl get port "$1" >/dev/null 2>&1; }
lspExists() {
  kubectl -n kube-system exec deploy/ovn-central -- ovn-nbctl --bare --columns=name find logical_switch_port "name=$1" 2>/dev/null | grep -qx "$1"
}
lspAbsent() { ! lspExists "$1"; }

cleanup_resources

step "lower controller GC interval to ${GC_INTERVAL}s"
set_gc_interval "--gc-interval=$GC_INTERVAL"

step "create namespace $NS, subnet $SUBNET, and an orphan candidate Port"
kubectl create ns "$NS" >/dev/null
kubectl apply -f - >/dev/null <<EOF
apiVersion: kubeovn.io/v1
kind: Subnet
metadata:
  name: $SUBNET
spec:
  protocol: IPv4
  cidrBlock: $SUBNET_CIDR
  gateway: $SUBNET_GW
  excludeIps:
  - $SUBNET_GW
EOF
waitFor "subnet $SUBNET to become ready" subnetReady "$SUBNET"
kubectl apply -f - >/dev/null <<EOF
apiVersion: kubeovn.io/v1
kind: Port
metadata:
  name: $ORPHAN_PORT
spec:
  subnet: $SUBNET
EOF
waitFor "port $ORPHAN_PORT to become ready" portReady "$ORPHAN_PORT"
orphan_ip=$(kubectl get port "$ORPHAN_PORT" -o jsonpath='{.status.v4IpAddress}')
[ -n "$orphan_ip" ] || fail "port $ORPHAN_PORT has no allocated address"
waitFor "LSP $ORPHAN_PORT" lspExists "$ORPHAN_PORT"

step "remove the Port CR without running its finalizer cleanup"
kubectl patch port "$ORPHAN_PORT" --type=merge -p '{"metadata":{"finalizers":[]},"spec":{"allowedAddressPairs":["not-an-ip"]}}' >/dev/null
kubectl delete port "$ORPHAN_PORT" --timeout=30s >/dev/null
waitFor "Port CR $ORPHAN_PORT deletion" portGone "$ORPHAN_PORT"
waitFor "orphan LSP $ORPHAN_PORT before GC" lspExists "$ORPHAN_PORT"

step "GC removes the orphan Port LSP before releasing its IPAM address"
waitFor "orphan LSP $ORPHAN_PORT cleanup" lspAbsent "$ORPHAN_PORT"

step "the GC-released address is reusable by a new Port"
kubectl apply -f - >/dev/null <<EOF
apiVersion: kubeovn.io/v1
kind: Port
metadata:
  name: $REUSE_PORT
spec:
  subnet: $SUBNET
  v4IpAddress: $orphan_ip
EOF
waitFor "released address reuse by port $REUSE_PORT" portReady "$REUSE_PORT"
[ "$(kubectl get port "$REUSE_PORT" -o jsonpath='{.status.v4IpAddress}')" = "$orphan_ip" ] || fail "port $REUSE_PORT did not receive the released address $orphan_ip"
kubectl delete port "$REUSE_PORT" --timeout=60s >/dev/null
waitFor "reuse port deletion" portGone "$REUSE_PORT"
waitFor "reuse port LSP cleanup" lspAbsent "$REUSE_PORT"
kubectl delete subnet "$SUBNET" --timeout=60s >/dev/null
waitFor "subnet deletion" bash -c "! kubectl get subnet '$SUBNET' >/dev/null 2>&1"

echo "PASS: orphan Port LSP and IPAM are reclaimed before the address is reused"
