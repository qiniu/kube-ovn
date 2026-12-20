#!/usr/bin/env bash
# End-to-end test of the Port CRD against a live cluster: independent IPAM
# allocation, one-to-one OVN LSP programming, restart recovery, IPAM reuse, and
# cleanup ordered as LSP -> IPAM -> finalizer.
#
# Preconditions:
#   - the ports.kubeovn.io CRD is installed
#   - kube-ovn-controller was started with --enable-port=true
#   - the default VPC accepts another IPv4 subnet
#
# Run with: make e2e-port
set -Eeuo pipefail

NS=${NS:-port-e2e}
SUBNET=${SUBNET:-port-e2e-subnet}
POOL=${POOL:-port-e2e-pool}
SUBNET_CIDR=${SUBNET_CIDR:-10.80.0.0/24}
SUBNET_GW=${SUBNET_GW:-10.80.0.1}
INVALID_PORT=${INVALID_PORT:-port-e2e-invalid}
DYNAMIC_PORT=${DYNAMIC_PORT:-port-e2e-dynamic}
STATIC_PORT=${STATIC_PORT:-port-e2e-static}
REUSE_PORT=${REUSE_PORT:-port-e2e-reuse}
POOL_PORT=${POOL_PORT:-port-e2e-pool-ip}
GATEWAY_PORT=${GATEWAY_PORT:-port-e2e-gateway}
CONFLICT_PORT=${CONFLICT_PORT:-port-e2e-conflict-ip}
POD=${POD:-port-e2e-pod}
CONFLICT_POD=${CONFLICT_POD:-port-e2e-conflict-pod}
CONFLICT_POD_PORT=${CONFLICT_POD_PORT:-$CONFLICT_POD.$NS}
STATIC_IP=${STATIC_IP:-10.80.0.10}
STATIC_MAC=${STATIC_MAC:-02:00:00:00:00:aa}
TIMEOUT=${TIMEOUT:-120}
TEST_IMAGE=${TEST_IMAGE:-$(kubectl -n kube-system get ds kube-ovn-cni -o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null || true)}

fail() { echo "FAIL: $*" >&2; exit 1; }
step() { echo "== $*"; }

cleanup() {
  kubectl delete port "$INVALID_PORT" "$DYNAMIC_PORT" "$STATIC_PORT" "$REUSE_PORT" "$POOL_PORT" "$GATEWAY_PORT" "$CONFLICT_PORT" "$CONFLICT_POD_PORT" --ignore-not-found --timeout=60s >/dev/null 2>&1 || true
  kubectl delete pod "$POD" "$CONFLICT_POD" -n "$NS" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  kubectl delete ippool "$POOL" --ignore-not-found --timeout=60s >/dev/null 2>&1 || true
  kubectl delete ns "$NS" --ignore-not-found --timeout=60s >/dev/null 2>&1 || true
  kubectl delete subnet "$SUBNET" --ignore-not-found --timeout=60s >/dev/null 2>&1 || true
}
trap cleanup EXIT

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
portError() { [ "$(kubectl get port "$1" -o jsonpath='{.status.phase}' 2>/dev/null)" = "Error" ]; }
portGone() { ! kubectl get port "$1" >/dev/null 2>&1; }
podGone() { ! kubectl get pod "$1" -n "$NS" >/dev/null 2>&1; }
poolReady() { [ "$(kubectl get ippool "$1" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null)" = "True" ]; }
subnetUsingIPs() { [ "$(kubectl get subnet "$SUBNET" -o jsonpath='{.status.v4usingIPs}' 2>/dev/null)" = "$1" ]; }
lspExists() {
  kubectl -n kube-system exec deploy/ovn-central -- ovn-nbctl --bare --columns=name find logical_switch_port "name=$1" 2>/dev/null | grep -qx "$1"
}
lspAbsent() { ! lspExists "$1"; }
podPortConflictEvent() {
  kubectl get events -n "$NS" --field-selector "involvedObject.name=$CONFLICT_POD,reason=CreateOVNPortFailed" -o name 2>/dev/null | grep -q .
}

cleanup

step "CRD schema rejects a Port without a subnet"
if invalid_output=$(kubectl apply -f - 2>&1 <<EOF
apiVersion: kubeovn.io/v1
kind: Port
metadata:
  name: $INVALID_PORT
spec: {}
EOF
); then
  fail "Port without spec.subnet was unexpectedly accepted"
else
  case "$invalid_output" in
    *subnet*) ;;
    *) fail "Port CRD validation failed with unexpected error: $invalid_output" ;;
  esac
fi

step "create namespace $NS and subnet $SUBNET ($SUBNET_CIDR)"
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

step "create a dynamic Port; it allocates independently and creates one LSP"
kubectl apply -f - >/dev/null <<EOF
apiVersion: kubeovn.io/v1
kind: Port
metadata:
  name: $DYNAMIC_PORT
spec:
  subnet: $SUBNET
  deviceOwner: kube-ovn/external
  deviceID: vm-e2e-1
  portSecurity: true
  allowedAddressPairs:
  - 10.80.0.250
EOF
waitFor "port $DYNAMIC_PORT to become ready" portReady "$DYNAMIC_PORT"
dynamic_ip=$(kubectl get port "$DYNAMIC_PORT" -o jsonpath='{.status.v4IpAddress}')
dynamic_mac=$(kubectl get port "$DYNAMIC_PORT" -o jsonpath='{.status.macAddress}')
[ -n "$dynamic_ip" ] || fail "port $DYNAMIC_PORT has no allocated IPv4 address"
[ "$dynamic_ip" != "$SUBNET_GW" ] || fail "port $DYNAMIC_PORT received the gateway address"
[ -n "$dynamic_mac" ] || fail "port $DYNAMIC_PORT has no allocated MAC address"
[ "$(kubectl get port "$DYNAMIC_PORT" -o jsonpath='{.status.logicalSwitchPort}')" = "$DYNAMIC_PORT" ] || fail "port status does not map to its OVN LSP"
[ "$(kubectl get port "$DYNAMIC_PORT" -o jsonpath='{.status.conditions[?(@.type=="Ready")].observedGeneration}')" = "$(kubectl get port "$DYNAMIC_PORT" -o jsonpath='{.metadata.generation}')" ] || fail "Ready condition does not observe the current Port generation"
if immutable_output=$(kubectl patch port "$DYNAMIC_PORT" --type=merge -p '{"spec":{"subnet":"port-e2e-forbidden"}}' 2>&1); then
  fail "Port subnet update unexpectedly succeeded"
fi
case "$immutable_output" in
  *immutable*) ;;
  *) fail "Port subnet immutability failed with unexpected error: $immutable_output" ;;
esac
waitFor "LSP $DYNAMIC_PORT" lspExists "$DYNAMIC_PORT"
lsp_addresses=$(kubectl -n kube-system exec deploy/ovn-central -- ovn-nbctl --bare --columns=addresses find logical_switch_port "name=$DYNAMIC_PORT" 2>/dev/null)
case "$lsp_addresses" in *"$dynamic_ip"*) ;;
  *) fail "LSP $DYNAMIC_PORT does not carry $dynamic_ip: $lsp_addresses" ;;
esac
lsp_external_ids=$(kubectl -n kube-system exec deploy/ovn-central -- ovn-nbctl --bare --columns=external_ids find logical_switch_port "name=$DYNAMIC_PORT" 2>/dev/null)
case "$lsp_external_ids" in *"port=$DYNAMIC_PORT"*) ;;
  *) fail "LSP $DYNAMIC_PORT is missing the Port ownership marker: $lsp_external_ids" ;;
esac
case "$lsp_external_ids" in *"vips=10.80.0.250"*) ;;
  *) fail "LSP $DYNAMIC_PORT is missing allowed address pair metadata: $lsp_external_ids" ;;
esac
lsp_port_security=$(kubectl -n kube-system exec deploy/ovn-central -- ovn-nbctl --bare --columns=port_security find logical_switch_port "name=$DYNAMIC_PORT" 2>/dev/null)
case "$lsp_port_security" in *"$dynamic_ip"*"10.80.0.250"*) ;;
  *) fail "LSP $DYNAMIC_PORT port_security does not contain the allocated and allowed addresses: $lsp_port_security" ;;
esac
if kubectl get ip "$DYNAMIC_PORT" >/dev/null 2>&1; then
  fail "an independent Port must not create an IP CR"
fi
if kubectl get vip "$DYNAMIC_PORT" >/dev/null 2>&1; then
  fail "an independent Port must not create a Vip CR"
fi
waitFor "subnet usage to count the dynamic port" subnetUsingIPs 1

step "a second Port cannot claim an address already owned by another Port"
kubectl apply -f - >/dev/null <<EOF
apiVersion: kubeovn.io/v1
kind: Port
metadata:
  name: $CONFLICT_PORT
spec:
  subnet: $SUBNET
  v4IpAddress: $dynamic_ip
EOF
waitFor "port $CONFLICT_PORT to reject the duplicate address" portError "$CONFLICT_PORT"
[ -z "$(kubectl get port "$CONFLICT_PORT" -o jsonpath='{.status.v4IpAddress}')" ] || fail "port $CONFLICT_PORT unexpectedly recorded the conflicting address"
waitFor "conflicting Port LSP absence" lspAbsent "$CONFLICT_PORT"
kubectl delete port "$CONFLICT_PORT" --timeout=60s >/dev/null

step "a pod shares IPAM with Ports but never receives a Port address"
kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: $POD
  namespace: $NS
  annotations:
    ovn.kubernetes.io/logical_switch: $SUBNET
spec:
  containers:
  - name: pause
    image: $TEST_IMAGE
    command: ["sleep", "3600"]
  terminationGracePeriodSeconds: 0
EOF
waitFor "pod $POD to get an address" bash -c "[ -n \"\$(kubectl get pod '$POD' -n '$NS' -o jsonpath='{.metadata.annotations.ovn\\.kubernetes\\.io/ip_address}' 2>/dev/null)\" ]"
pod_ip=$(kubectl get pod "$POD" -n "$NS" -o jsonpath='{.metadata.annotations.ovn\.kubernetes\.io/ip_address}')
[ "$pod_ip" != "$dynamic_ip" ] || fail "pod received the address held by port $DYNAMIC_PORT"
kubectl delete pod "$POD" -n "$NS" --timeout=60s >/dev/null
waitFor "pod $POD removal" podGone "$POD"
waitFor "subnet usage to return to one" subnetUsingIPs 1

step "a Port reserves its logical switch port name from Pods"
kubectl apply -f - >/dev/null <<EOF
apiVersion: kubeovn.io/v1
kind: Port
metadata:
  name: $CONFLICT_POD_PORT
spec:
  subnet: $SUBNET
EOF
waitFor "port $CONFLICT_POD_PORT to become ready" portReady "$CONFLICT_POD_PORT"
waitFor "subnet usage before conflicting pod" subnetUsingIPs 2
kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: $CONFLICT_POD
  namespace: $NS
  annotations:
    ovn.kubernetes.io/logical_switch: $SUBNET
spec:
  containers:
  - name: pause
    image: $TEST_IMAGE
    command: ["sleep", "3600"]
  terminationGracePeriodSeconds: 0
EOF
waitFor "Pod $CONFLICT_POD name conflict event" podPortConflictEvent
[ -z "$(kubectl get pod "$CONFLICT_POD" -n "$NS" -o jsonpath='{.metadata.annotations.ovn\.kubernetes\.io/ip_address}')" ] || fail "Pod received an address despite the Port name conflict"
if kubectl get ip "$CONFLICT_POD_PORT" >/dev/null 2>&1; then
  fail "a rejected Pod created IP CR $CONFLICT_POD_PORT"
fi
kubectl delete pod "$CONFLICT_POD" -n "$NS" --timeout=60s >/dev/null
waitFor "conflicting Pod removal" bash -c "! kubectl get pod '$CONFLICT_POD' -n '$NS' >/dev/null 2>&1"
kubectl delete port "$CONFLICT_POD_PORT" --timeout=60s >/dev/null
waitFor "conflicting Port removal" portGone "$CONFLICT_POD_PORT"
waitFor "conflicting Port LSP cleanup" lspAbsent "$CONFLICT_POD_PORT"
waitFor "subnet usage after conflicting pod" subnetUsingIPs 1

step "create a static Port with pinned IP and MAC"
kubectl apply -f - >/dev/null <<EOF
apiVersion: kubeovn.io/v1
kind: Port
metadata:
  name: $STATIC_PORT
spec:
  subnet: $SUBNET
  v4IpAddress: $STATIC_IP
  macAddress: $STATIC_MAC
  deviceOwner: kube-ovn/external
  deviceID: vm-e2e-2
EOF
waitFor "port $STATIC_PORT to become ready" portReady "$STATIC_PORT"
[ "$(kubectl get port "$STATIC_PORT" -o jsonpath='{.status.v4IpAddress}')" = "$STATIC_IP" ] || fail "static port did not receive $STATIC_IP"
[ "$(kubectl get port "$STATIC_PORT" -o jsonpath='{.status.macAddress}')" = "$STATIC_MAC" ] || fail "static port did not keep $STATIC_MAC"
static_lsp_addresses=$(kubectl -n kube-system exec deploy/ovn-central -- ovn-nbctl --bare --columns=addresses find logical_switch_port "name=$STATIC_PORT" 2>/dev/null)
case "$static_lsp_addresses" in *"$STATIC_MAC"*"$STATIC_IP"*) ;;
  *) fail "static LSP $STATIC_PORT has unexpected addresses: $static_lsp_addresses" ;;
esac
waitFor "subnet usage to count both ports" subnetUsingIPs 2

step "Port stays independent of IPPool: an IPPool address cannot be claimed as a new Port IP"
kubectl apply -f - >/dev/null <<EOF
apiVersion: kubeovn.io/v1
kind: IPPool
metadata:
  name: $POOL
spec:
  subnet: $SUBNET
  ips:
  - 10.80.0.20
EOF
waitFor "ippool $POOL to become ready" poolReady "$POOL"
kubectl apply -f - >/dev/null <<EOF
apiVersion: kubeovn.io/v1
kind: Port
metadata:
  name: $POOL_PORT
spec:
  subnet: $SUBNET
  v4IpAddress: 10.80.0.20
EOF
waitFor "port $POOL_PORT to reject the IPPool address" portError "$POOL_PORT"
[ -z "$(kubectl get port "$POOL_PORT" -o jsonpath='{.status.v4IpAddress}')" ] || fail "port $POOL_PORT unexpectedly claimed an IPPool address"
kubectl delete port "$POOL_PORT" --timeout=60s >/dev/null
kubectl delete ippool "$POOL" --timeout=60s >/dev/null

step "a static Port cannot claim the subnet gateway address"
if gateway_output=$(kubectl apply -f - 2>&1 <<EOF
apiVersion: kubeovn.io/v1
kind: Port
metadata:
  name: $GATEWAY_PORT
spec:
  subnet: $SUBNET
  v4IpAddress: $SUBNET_GW
EOF
); then
  waitFor "port $GATEWAY_PORT to reject the gateway address" portError "$GATEWAY_PORT"
  [ -z "$(kubectl get port "$GATEWAY_PORT" -o jsonpath='{.status.v4IpAddress}')" ] || fail "port $GATEWAY_PORT unexpectedly claimed the subnet gateway"
  kubectl delete port "$GATEWAY_PORT" --timeout=60s >/dev/null
else
  case "$gateway_output" in
    *gateway*) ;;
    *) fail "Port gateway rejection failed with unexpected error: $gateway_output" ;;
  esac
fi

step "controller restart keeps Port status and LSP data plane"
kubectl -n kube-system rollout restart deploy/kube-ovn-controller >/dev/null
kubectl -n kube-system rollout status deploy/kube-ovn-controller --timeout=120s >/dev/null
waitFor "dynamic port after restart" portReady "$DYNAMIC_PORT"
waitFor "static port after restart" portReady "$STATIC_PORT"
[ "$(kubectl get port "$DYNAMIC_PORT" -o jsonpath='{.status.v4IpAddress}')" = "$dynamic_ip" ] || fail "dynamic port address changed across restart"
[ "$(kubectl get port "$STATIC_PORT" -o jsonpath='{.status.v4IpAddress}')" = "$STATIC_IP" ] || fail "static port address changed across restart"
waitFor "dynamic LSP after restart" lspExists "$DYNAMIC_PORT"
waitFor "static LSP after restart" lspExists "$STATIC_PORT"
waitFor "subnet usage after restart" subnetUsingIPs 2

step "deleting a Port removes its LSP first and returns the address to IPAM"
kubectl delete port "$DYNAMIC_PORT" --timeout=60s >/dev/null
waitFor "port $DYNAMIC_PORT deletion" portGone "$DYNAMIC_PORT"
waitFor "dynamic LSP cleanup" lspAbsent "$DYNAMIC_PORT"
kubectl apply -f - >/dev/null <<EOF
apiVersion: kubeovn.io/v1
kind: Port
metadata:
  name: $REUSE_PORT
spec:
  subnet: $SUBNET
  v4IpAddress: $dynamic_ip
EOF
waitFor "released address to be reusable" portReady "$REUSE_PORT"
[ "$(kubectl get port "$REUSE_PORT" -o jsonpath='{.status.v4IpAddress}')" = "$dynamic_ip" ] || fail "released address $dynamic_ip was not reusable"
kubectl delete port "$REUSE_PORT" --timeout=60s >/dev/null
waitFor "reuse port deletion" portGone "$REUSE_PORT"
waitFor "reuse LSP cleanup" lspAbsent "$REUSE_PORT"

step "deleting the last Port releases subnet usage and allows subnet deletion"
kubectl delete subnet "$SUBNET" --wait=false >/dev/null
if kubectl wait --for=delete "subnet/$SUBNET" --timeout=5s >/dev/null 2>&1; then
  fail "subnet was released while active Port $STATIC_PORT still existed"
fi
kubectl delete port "$STATIC_PORT" --timeout=60s >/dev/null
waitFor "static port deletion" portGone "$STATIC_PORT"
waitFor "static LSP cleanup" lspAbsent "$STATIC_PORT"
waitFor "subnet deletion" bash -c "! kubectl get subnet '$SUBNET' >/dev/null 2>&1"

echo "PASS: Port allocation, conflict handling, LSP binding, restart recovery, IPAM reuse, and cleanup"
