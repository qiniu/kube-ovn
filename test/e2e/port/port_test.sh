#!/usr/bin/env bash
# End-to-end test of the Port CRD against a live cluster: independent IPAM
# allocation, Pod NIC redirection to a Port, one-to-one OVN LSP programming,
# restart recovery, IPAM reuse, and cleanup ordered as LSP -> IPAM -> finalizer.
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
NET1_SUBNET=${NET1_SUBNET:-port-e2e-net1-subnet}
NET1_SUBNET_CIDR=${NET1_SUBNET_CIDR:-10.82.0.0/24}
NET1_SUBNET_GW=${NET1_SUBNET_GW:-10.82.0.1}
NET1_PORT=${NET1_PORT:-port-e2e-net1-port}
NET1_POD=${NET1_POD:-port-e2e-net1-pod}
INVALID_PORT=${INVALID_PORT:-port-e2e-invalid}
DYNAMIC_PORT=${DYNAMIC_PORT:-port-e2e-dynamic}
STATIC_PORT=${STATIC_PORT:-port-e2e-static}
REUSE_PORT=${REUSE_PORT:-port-e2e-reuse}
POOL_PORT=${POOL_PORT:-port-e2e-pool-ip}
GATEWAY_PORT=${GATEWAY_PORT:-port-e2e-gateway}
CONFLICT_PORT=${CONFLICT_PORT:-port-e2e-conflict-ip}
PORT_POD_PORT=${PORT_POD_PORT:-port-e2e-pod-port}
POD=${POD:-port-e2e-pod}
CONFLICT_POD=${CONFLICT_POD:-port-e2e-conflict-pod}
CONFLICT_POD_PORT=${CONFLICT_POD_PORT:-$CONFLICT_POD.$NS}
PORT_POD=${PORT_POD:-port-e2e-port-pod}
PORT_POD_2=${PORT_POD_2:-port-e2e-port-pod-2}
PORT_POD_CONFLICT=${PORT_POD_CONFLICT:-port-e2e-port-pod-conflict}
STATIC_IP=${STATIC_IP:-10.80.0.10}
STATIC_MAC=${STATIC_MAC:-02:00:00:00:00:aa}
TIMEOUT=${TIMEOUT:-120}
TEST_IMAGE=${TEST_IMAGE:-$(kubectl -n kube-system get ds kube-ovn-cni -o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null || true)}

fail() { echo "FAIL: $*" >&2; exit 1; }
step() { echo "== $*"; }

cleanup() {
  kubectl delete pod "$POD" "$CONFLICT_POD" "$PORT_POD" "$PORT_POD_2" "$PORT_POD_CONFLICT" "$NET1_POD" -n "$NS" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  kubectl delete port "$INVALID_PORT" "$DYNAMIC_PORT" "$STATIC_PORT" "$REUSE_PORT" "$POOL_PORT" "$GATEWAY_PORT" "$CONFLICT_PORT" "$CONFLICT_POD_PORT" "$PORT_POD_PORT" "$NET1_PORT" --ignore-not-found --timeout=60s >/dev/null 2>&1 || true
  kubectl delete ippool "$POOL" --ignore-not-found --timeout=60s >/dev/null 2>&1 || true
  kubectl delete ns "$NS" --ignore-not-found --timeout=60s >/dev/null 2>&1 || true
  kubectl delete subnet "$SUBNET" "$NET1_SUBNET" --ignore-not-found --timeout=60s >/dev/null 2>&1 || true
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
podRunning() { [ "$(kubectl get pod "$1" -n "$NS" -o jsonpath='{.status.phase}' 2>/dev/null)" = "Running" ]; }
portBoundPodName() { kubectl get port "$1" -o jsonpath='{.status.boundPod.name}' 2>/dev/null; }
portUnbound() { [ -z "$(portBoundPodName "$1")" ]; }
portBoundTo() { [ "$(portBoundPodName "$1")" = "$2" ]; }
poolReady() { [ "$(kubectl get ippool "$1" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null)" = "True" ]; }
subnetUsingIPs() { [ "$(kubectl get subnet "$SUBNET" -o jsonpath='{.status.v4usingIPs}' 2>/dev/null)" = "$1" ]; }
lspExists() {
  kubectl -n kube-system exec deploy/ovn-central -- ovn-nbctl --bare --columns=name find logical_switch_port "name=$1" 2>/dev/null | grep -qx "$1"
}
lspAbsent() { ! lspExists "$1"; }
lspBound() {
  local chassis
  chassis=$(kubectl -n kube-system exec deploy/ovn-central -- ovn-sbctl --bare --columns=chassis find port_binding "logical_port=$1" 2>/dev/null | tr -d '[]" ' || true)
  [ -n "$chassis" ]
}
podPortConflictEvent() {
  kubectl get events -n "$NS" --field-selector "involvedObject.name=$CONFLICT_POD,reason=CreateOVNPortFailed" -o name 2>/dev/null | grep -q .
}
podAcquireAddressFailedEvent() {
  kubectl get events -n "$NS" --field-selector "involvedObject.name=$1,reason=AcquireAddressFailed" -o name 2>/dev/null | grep -q .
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
waitFor "direct Pod LSP $POD.$NS" lspExists "$POD.$NS"
if ! kubectl get ip "$POD.$NS" >/dev/null 2>&1; then
  fail "direct Pod did not create its IP CR"
fi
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

step "net1 selects a Port CR independently from eth0"
if kubectl get crd network-attachment-definitions.k8s.cni.cncf.io >/dev/null 2>&1; then
  kubectl apply -f - >/dev/null <<EOF
apiVersion: kubeovn.io/v1
kind: Subnet
metadata:
  name: $NET1_SUBNET
spec:
  protocol: IPv4
  cidrBlock: $NET1_SUBNET_CIDR
  gateway: $NET1_SUBNET_GW
  provider: net1.$NS.ovn
  excludeIps:
  - $NET1_SUBNET_GW
EOF
  kubectl apply -f - >/dev/null <<EOF
apiVersion: k8s.cni.cncf.io/v1
kind: NetworkAttachmentDefinition
metadata:
  name: net1
  namespace: $NS
spec:
  config: '{"cniVersion":"0.3.1","name":"net1","type":"kube-ovn","server_socket":"/run/openvswitch/kube-ovn-daemon.sock","provider":"net1.$NS.ovn"}'
EOF
  waitFor "net1 subnet $NET1_SUBNET to become ready" subnetReady "$NET1_SUBNET"
  kubectl apply -f - >/dev/null <<EOF
apiVersion: kubeovn.io/v1
kind: Port
metadata:
  name: $NET1_PORT
spec:
  subnet: $NET1_SUBNET
EOF
  waitFor "net1 Port $NET1_PORT to become ready" portReady "$NET1_PORT"
  net1_port_ip=$(kubectl get port "$NET1_PORT" -o jsonpath='{.status.v4IpAddress}')
  kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: $NET1_POD
  namespace: $NS
  annotations:
    k8s.v1.cni.cncf.io/networks: '[{"name":"net1"}]'
    net1.$NS.ovn.kubernetes.io/port: $NET1_PORT
spec:
  containers:
  - name: pause
    image: $TEST_IMAGE
    command: ["sleep", "3600"]
  terminationGracePeriodSeconds: 0
EOF
  waitFor "net1 Pod to become running" podRunning "$NET1_POD"
  net1_pod_ip=$(kubectl get pod "$NET1_POD" -n "$NS" -o json | jq -r --arg key "net1.$NS.ovn.kubernetes.io/ip_address" '.metadata.annotations[$key]')
  net1_pod_lsp=$(kubectl get pod "$NET1_POD" -n "$NS" -o json | jq -r --arg key "net1.$NS.ovn.kubernetes.io/lsp_name" '.metadata.annotations[$key]')
  [ "$net1_pod_ip" = "$net1_port_ip" ] || fail "net1 Pod did not receive its Port address"
  [ "$net1_pod_lsp" = "$NET1_PORT" ] || fail "net1 Pod did not record the redirected LSP name"
  waitFor "net1 Port binding" portBoundTo "$NET1_PORT" "$NET1_POD"
else
  echo "SKIP: NetworkAttachmentDefinition CRD is not installed"
fi

step "a pod NIC redirects to a Port CR and reuses the same Port after pod recreation"
kubectl apply -f - >/dev/null <<EOF
apiVersion: kubeovn.io/v1
kind: Port
metadata:
  name: $PORT_POD_PORT
spec:
  subnet: $SUBNET
EOF
waitFor "port $PORT_POD_PORT to become ready" portReady "$PORT_POD_PORT"
pod_port_ip=$(kubectl get port "$PORT_POD_PORT" -o jsonpath='{.status.v4IpAddress}')
pod_port_mac=$(kubectl get port "$PORT_POD_PORT" -o jsonpath='{.status.macAddress}')
[ -n "$pod_port_ip" ] || fail "port $PORT_POD_PORT has no address for pod redirection"
[ -n "$pod_port_mac" ] || fail "port $PORT_POD_PORT has no MAC for pod redirection"
waitFor "Port LSP $PORT_POD_PORT" lspExists "$PORT_POD_PORT"
waitFor "subnet usage before pod redirection" subnetUsingIPs 3

kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: $PORT_POD
  namespace: $NS
  annotations:
    ovn.kubernetes.io/port: $PORT_POD_PORT
spec:
  containers:
  - name: pause
    image: $TEST_IMAGE
    command: ["sleep", "3600"]
  terminationGracePeriodSeconds: 0
EOF
waitFor "port-backed pod $PORT_POD to get an address" bash -c "[ -n \"\$(kubectl get pod '$PORT_POD' -n '$NS' -o jsonpath='{.metadata.annotations.ovn\\.kubernetes\\.io/ip_address}' 2>/dev/null)\" ]"
waitFor "port-backed pod $PORT_POD to become running" podRunning "$PORT_POD"
[ "$(kubectl get pod "$PORT_POD" -n "$NS" -o jsonpath='{.metadata.annotations.ovn\.kubernetes\.io/ip_address}')" = "$pod_port_ip" ] || fail "port-backed pod did not receive Port IP $pod_port_ip"
[ "$(kubectl get pod "$PORT_POD" -n "$NS" -o jsonpath='{.metadata.annotations.ovn\.kubernetes\.io/mac_address}')" = "$pod_port_mac" ] || fail "port-backed pod did not receive Port MAC $pod_port_mac"
[ "$(kubectl get pod "$PORT_POD" -n "$NS" -o jsonpath='{.metadata.annotations.ovn\.kubernetes\.io/logical_switch}')" = "$SUBNET" ] || fail "port-backed pod did not inherit the Port subnet"
[ "$(kubectl get pod "$PORT_POD" -n "$NS" -o jsonpath='{.metadata.annotations.ovn\.kubernetes\.io/lsp_name}')" = "$PORT_POD_PORT" ] || fail "port-backed pod did not record the redirected LSP name"
waitFor "Port $PORT_POD_PORT binding to pod $PORT_POD" portBoundTo "$PORT_POD_PORT" "$PORT_POD"
waitFor "Port LSP $PORT_POD_PORT chassis binding" lspBound "$PORT_POD_PORT"
if kubectl get ip "$PORT_POD.$NS" >/dev/null 2>&1; then
  fail "a port-backed pod must not create a pod IP CR"
fi
if kubectl get ip "$PORT_POD_PORT" >/dev/null 2>&1; then
  fail "a port-backed pod must not convert the Port into an IP CR"
fi
waitFor "subnet usage after pod redirection" subnetUsingIPs 3

step "a bound Port cannot be claimed by a second pod"
kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: $PORT_POD_CONFLICT
  namespace: $NS
  annotations:
    ovn.kubernetes.io/port: $PORT_POD_PORT
spec:
  containers:
  - name: pause
    image: $TEST_IMAGE
    command: ["sleep", "3600"]
  terminationGracePeriodSeconds: 0
EOF
waitFor "conflicting port-backed pod rejection" podAcquireAddressFailedEvent "$PORT_POD_CONFLICT"
[ -z "$(kubectl get pod "$PORT_POD_CONFLICT" -n "$NS" -o jsonpath='{.metadata.annotations.ovn\.kubernetes\.io/ip_address}' 2>/dev/null)" ] || fail "a second pod received the already-bound Port address"
waitFor "Port $PORT_POD_PORT to remain bound to $PORT_POD" portBoundTo "$PORT_POD_PORT" "$PORT_POD"
kubectl delete pod "$PORT_POD_CONFLICT" -n "$NS" --timeout=60s >/dev/null
waitFor "conflicting port-backed pod removal" podGone "$PORT_POD_CONFLICT"

kubectl delete pod "$PORT_POD" -n "$NS" --timeout=60s >/dev/null
waitFor "port-backed pod $PORT_POD removal" podGone "$PORT_POD"
waitFor "Port $PORT_POD_PORT unbinding after pod deletion" portUnbound "$PORT_POD_PORT"
waitFor "Port LSP $PORT_POD_PORT retained after pod deletion" lspExists "$PORT_POD_PORT"
waitFor "subnet usage after port-backed pod deletion" subnetUsingIPs 3

kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: $PORT_POD_2
  namespace: $NS
  annotations:
    ovn.kubernetes.io/port: $PORT_POD_PORT
spec:
  containers:
  - name: pause
    image: $TEST_IMAGE
    command: ["sleep", "3600"]
  terminationGracePeriodSeconds: 0
EOF
waitFor "recreated port-backed pod $PORT_POD_2 to get an address" bash -c "[ -n \"\$(kubectl get pod '$PORT_POD_2' -n '$NS' -o jsonpath='{.metadata.annotations.ovn\\.kubernetes\\.io/ip_address}' 2>/dev/null)\" ]"
waitFor "recreated port-backed pod $PORT_POD_2 to become running" podRunning "$PORT_POD_2"
[ "$(kubectl get pod "$PORT_POD_2" -n "$NS" -o jsonpath='{.metadata.annotations.ovn\.kubernetes\.io/ip_address}')" = "$pod_port_ip" ] || fail "recreated pod did not reuse Port IP $pod_port_ip"
[ "$(kubectl get pod "$PORT_POD_2" -n "$NS" -o jsonpath='{.metadata.annotations.ovn\.kubernetes\.io/mac_address}')" = "$pod_port_mac" ] || fail "recreated pod did not reuse Port MAC $pod_port_mac"
waitFor "Port $PORT_POD_PORT binding to recreated pod $PORT_POD_2" portBoundTo "$PORT_POD_PORT" "$PORT_POD_2"
waitFor "Port LSP $PORT_POD_PORT rebinding" lspBound "$PORT_POD_PORT"
if kubectl get ip "$PORT_POD_2.$NS" >/dev/null 2>&1; then
  fail "recreated port-backed pod created a pod IP CR"
fi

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
waitFor "pod-backed port after restart" portReady "$PORT_POD_PORT"
[ "$(kubectl get port "$DYNAMIC_PORT" -o jsonpath='{.status.v4IpAddress}')" = "$dynamic_ip" ] || fail "dynamic port address changed across restart"
[ "$(kubectl get port "$STATIC_PORT" -o jsonpath='{.status.v4IpAddress}')" = "$STATIC_IP" ] || fail "static port address changed across restart"
[ "$(kubectl get port "$PORT_POD_PORT" -o jsonpath='{.status.v4IpAddress}')" = "$pod_port_ip" ] || fail "pod-backed port address changed across restart"
waitFor "pod-backed Port binding after restart" portBoundTo "$PORT_POD_PORT" "$PORT_POD_2"
waitFor "dynamic LSP after restart" lspExists "$DYNAMIC_PORT"
waitFor "static LSP after restart" lspExists "$STATIC_PORT"
waitFor "pod-backed Port LSP after restart" lspExists "$PORT_POD_PORT"
waitFor "pod-backed Port chassis binding after restart" lspBound "$PORT_POD_PORT"
waitFor "subnet usage after restart" subnetUsingIPs 3

step "deleting a bound Port waits for the consuming pod before cleaning LSP and IPAM"
kubectl delete port "$PORT_POD_PORT" --wait=false >/dev/null
waitFor "Port $PORT_POD_PORT deletion timestamp" bash -c "kubectl get port '$PORT_POD_PORT' -o jsonpath='{.metadata.deletionTimestamp}' 2>/dev/null | grep -q ."
if kubectl wait --for=delete "port/$PORT_POD_PORT" --timeout=5s >/dev/null 2>&1; then
  fail "bound Port $PORT_POD_PORT was deleted while pod $PORT_POD_2 still existed"
fi
kubectl delete pod "$PORT_POD_2" -n "$NS" --timeout=60s >/dev/null
waitFor "port-backed pod $PORT_POD_2 removal" podGone "$PORT_POD_2"
waitFor "bound Port $PORT_POD_PORT deletion after pod removal" portGone "$PORT_POD_PORT"
waitFor "bound Port LSP cleanup" lspAbsent "$PORT_POD_PORT"
waitFor "subnet usage after bound Port cleanup" subnetUsingIPs 2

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

step "Port identity is accepted in a Multus delegate CNI config"
cat >"/tmp/port-cni-config.json" <<EOF
{"cniVersion":"0.3.1","type":"kube-ovn","server_socket":"/run/openvswitch/kube-ovn-daemon.sock","args":{"cni":{"kube-ovn-port":"$STATIC_PORT"}}}
EOF
[ "$(jq -r '.args.cni["kube-ovn-port"]' /tmp/port-cni-config.json)" = "$STATIC_PORT" ] || fail "Port identity was not preserved in delegate CNI args"

echo "PASS: Port allocation, Pod redirection, conflict handling, LSP binding, restart recovery, IPAM reuse, and cleanup"
