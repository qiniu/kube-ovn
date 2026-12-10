#!/usr/bin/env bash
# Network interfaces configuration
#
# ============================================================================
# IMPORTANT: tc classid Format Notes (READ BEFORE MODIFYING QoS CODE!)
# ============================================================================
#
# tc uses "major:minor" format for classid (e.g., "1:100" or "1:0x64").
# The minor part interpretation varies depending on context:
#
# 1. CREATION (tc class add / tc filter add):
#    - "1:0x64" -> minor = 100 (0x64 interpreted as hex)
#    - "1:64"   -> minor = 64  (64 interpreted as decimal)
#    - ALWAYS use "1:0x..." format to ensure hex interpretation
#
# 2. DISPLAY (tc filter show / tc class show):
#    - Outputs WITHOUT 0x prefix: "flowid 1:64" (this is hex, not decimal!)
#    - "flowid 1:64" means minor = 0x64 = 100 (decimal)
#
# 3. DELETION (tc class del / tc filter del):
#    - Must match the internal representation
#    - Use "1:0x64" to delete a class created with "1:0x64"
#
# COMMON BUG PATTERN:
#   - Create class with: tc class add ... classid 1:0x64   (minor = 100)
#   - tc shows: flowid 1:64 (hex display without prefix)
#   - Wrong deletion: tc class del ... classid 1:64        (minor = 64, WRONG!)
#   - Correct deletion: tc class del ... classid 1:0x64    (minor = 100, CORRECT!)
#
# RULE: When extracting classid from tc output for deletion, ALWAYS add "0x" prefix!
#       old_classid=$(... | sed 's/flowid 1:/0x/')  # Correct!
#       Then use: tc class del ... classid 1:$old_classid
#
# ============================================================================

# Where the interface configuration is persisted. It lives in the container's
# writable layer, so a restarted vpc-nat-gw container starts without it and the
# init command has to write it again. NAT_GW_ENV_FILE only exists so that tests
# can keep the absolute system path untouched.
NAT_GW_ENV_FILE=${NAT_GW_ENV_FILE:-/etc/kube-ovn/nat-gateway.env}

# Read interfaces from persistent file
if [ -f "$NAT_GW_ENV_FILE" ]; then
    # shellcheck disable=SC1091
    source "$NAT_GW_ENV_FILE"
fi
# Default interfaces
VPC_INTERFACE=${VPC_INTERFACE:-"eth0"}
EXTERNAL_INTERFACE=${EXTERNAL_INTERFACE:-"net1"}
EXTERNAL_ATTACHMENT_MODE=${EXTERNAL_ATTACHMENT_MODE:-""}
ROUTED_VETH_EIP_LABEL="lo:ko-reip"
# Debug mode: set to "true" to enable verbose QoS debugging output
# In production, leave this as "false" to reduce log volume
QOS_DEBUG=${QOS_DEBUG:-"false"}

# Use the image's default iptables/iptables-save as-is. If you need iptables-legacy, change the
# system alternatives inside the container image (e.g. update-alternatives --set iptables
# /usr/sbin/iptables-legacy) rather than modifying this script; when the image has both backends
# installed, the default must stay, because the nft share-DNAT maps and the hairpin/SNAT rules
# below live in the same nftables backend -- pointing the iptables rules at the legacy backend
# would run the gateway as a split data plane.
iptables_cmd=$(which iptables 2>/dev/null || true)
iptables_save_cmd=$(which iptables-save 2>/dev/null || true)
NFT_TABLE=${NFT_TABLE:-"kube-ovn"}

function show_help() {
    echo "NAT Gateway Configuration Script"
    echo ""
    echo "Environment Variables:"
    echo "  VPC_INTERFACE       - Interface connecting to VPC (default: eth0)"
    echo "  EXTERNAL_INTERFACE  - Interface connecting to external network (default: net1)"
    echo "  QOS_DEBUG           - Enable verbose QoS debugging output (default: false)"
    echo ""
    echo "Usage: $0 [COMMAND] [ARGS...]"
    echo ""
    echo "Commands:"
    echo "  init                     - Initialize iptables chains"
    echo "  subnet-route-add         - Add VPC internal routes"
    echo "  subnet-route-del         - Delete VPC internal routes"
    echo "  eip-add                  - Add external IP"
    echo "  eip-del                  - Delete external IP"
    echo "  vip-addr-sync            - Hold exactly the given share-DNAT VIPs (Service ClusterIPs) on lo"
    echo "  floating-ip-add          - Add floating IP mapping"
    echo "  floating-ip-del          - Delete floating IP mapping"
    echo "  hairpin-snat-set         - Turn the lanIP fallback hairpin SNAT on/off: enable | disable"
    echo "  tcp-connlimit-set        - Set or clear TCP connlimit: <limit> [mode]"
    echo "  tcp-syn-limit-set        - Set or clear TCP SYN raw rate limit: [src_rate] [src_burst] [dst_rate] [dst_burst]"
    echo "  dnat-add                 - Add DNAT rule"
    echo "  dnat-del                 - Delete DNAT rule"
    echo "  nft-dnat-map-add         - Add nft map-based DNAT rule (Share type)"
    echo "  nft-dnat-map-del         - Delete nft map-based DNAT rule (Share type)"
    echo "  nft-lanvip-sync          - Reconcile lanIP-as-Service-VIP identities to exactly the given complete set (empty wipes them)"
    echo "  snat-add                 - Add SNAT rule"
    echo "  snat-del                 - Delete SNAT rule"
    echo "  stateless-init           - Initialize stateless IPv4 forwarding and TCP MSS clamping"
    echo "  stateless-fip-add/del    - Add/delete a bidirectional IPv4 FIP mapping"
    echo "  stateless-dnat-add/del   - Add/delete a bidirectional TCP/UDP port mapping"
    echo "  qos-add                  - Add QoS rule"
    echo "  qos-del                  - Delete QoS rule"
    echo "  eip-ingress-qos-add      - Add EIP ingress QoS"
    echo "  eip-egress-qos-add       - Add EIP egress QoS"
    echo "  eip-ingress-qos-del      - Delete EIP ingress QoS"
    echo "  eip-egress-qos-del       - Delete EIP egress QoS"
    echo "  get-iptables-version     - Show iptables version"
    echo ""
    echo "Examples:"
    echo "  # Use custom interfaces"
    echo "  $0 init net1, net2"
    echo ""
    echo "  # Use default interfaces (eth0,net1)"
    echo "  $0 init"
    echo ""
    echo "  # Environment variable override"
    echo "  VPC_INTERFACE=net1 EXTERNAL_INTERFACE=net2 $0 init"
}

function exec_cmd() {
    cmd=${@:1:${#}}
    $cmd
    ret=$?
    if [ $ret -ne 0 ]; then
        >&2 echo "failed to exec command \"$cmd\""
        exit $ret
    fi
}

function check_inited() {
    $iptables_save_cmd -t nat | grep SNAT_FILTER | grep SHARED_SNAT
    if [ $? -ne 0 ]; then
        >&2 echo "nat gateway not initialized"
        exit 1
    fi
}

function init() {
    interfaces=$1
    echo "init $interfaces"
    if [ -n "$interfaces" ]; then
        # First, remove all spaces around commas
        interfaces=$(echo "$interfaces" | sed 's/[[:space:]]*,[[:space:]]*/,/g')
        IFS=',' read -r -a interface_array <<< "$interfaces"
        if [ ${#interface_array[@]} -ne 2 ]; then
            >&2 echo "Error: Expected two interfaces separated by a comma (e.g., net1,net2)"
            exit 1
        fi

        # Trim any remaining leading and trailing whitespace
        VPC_INTERFACE=$(echo "${interface_array[0]}" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
        EXTERNAL_INTERFACE=$(echo "${interface_array[1]}" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')

        # Validate interface names are not empty after trimming
        if [ -z "$VPC_INTERFACE" ] || [ -z "$EXTERNAL_INTERFACE" ]; then
            >&2 echo "Error: Interface names cannot be empty"
            exit 1
        fi
    fi
    echo "using VPC interface: $VPC_INTERFACE"
    echo "using External interface: $EXTERNAL_INTERFACE"
    # check if interfaces exist
    if ! ip link show "$VPC_INTERFACE" >/dev/null 2>&1; then
        >&2 echo "Error: VPC interface '$VPC_INTERFACE' not found"
        exit 1
    fi
    if ! ip link show "$EXTERNAL_INTERFACE" >/dev/null 2>&1; then
        >&2 echo "Error: External interface '$EXTERNAL_INTERFACE' not found"
        exit 1
    fi
    # Store interfaces persistently
    mkdir -p "$(dirname "$NAT_GW_ENV_FILE")"
    echo "VPC_INTERFACE=$VPC_INTERFACE" > "$NAT_GW_ENV_FILE"
    echo "EXTERNAL_INTERFACE=$EXTERNAL_INTERFACE" >> "$NAT_GW_ENV_FILE"

    # The hairpin chain is rebuilt on every init so that a gateway initialized by an older
    # version converges onto it. This runs before the init-once guard.
    #
    # init converges the form of the chain, it does not decide policy, so the lanIP fallback
    # that is already in place is carried over: a hot-replaced script keeps whatever the gateway
    # was running with. Resetting it here instead would silently drop the return-path SNAT of
    # every non-FIP VIP the moment an operator reloads the script by hand, and the controller
    # would not notice, because its recorded state would still say enable. A fresh Pod has no
    # chain, so it starts without the fallback and the controller programs the state the spec
    # asks for (on unless it opts out) right after init, on the same code path.
    ensure_hairpin_fip
    ensure_hairpin_snat "$(current_hairpin_fallback_state)"
    ensure_exclusive_snat_oif

    # run once is enough
    $iptables_save_cmd | grep DNAT_FILTER && exit 0
    # add static chain
    # this also a flag to make sure init once
    $iptables_cmd -t nat -N DNAT_FILTER

    # add static chain
    $iptables_cmd -t nat -N SNAT_FILTER
    $iptables_cmd -t nat -N EXCLUSIVE_DNAT # floatingIp DNAT
    $iptables_cmd -t nat -N EXCLUSIVE_SNAT # floatingIp SNAT
    $iptables_cmd -t nat -N SHARED_DNAT
    $iptables_cmd -t nat -N SHARED_SNAT
    $iptables_cmd -t mangle -N VPC_MARK

    $iptables_cmd -t nat -A PREROUTING -j DNAT_FILTER
    $iptables_cmd -t nat -A DNAT_FILTER -j EXCLUSIVE_DNAT
    $iptables_cmd -t nat -A DNAT_FILTER -j SHARED_DNAT

    $iptables_cmd -t nat -A POSTROUTING -j SNAT_FILTER
    $iptables_cmd -t nat -A SNAT_FILTER -j EXCLUSIVE_SNAT
    $iptables_cmd -t nat -A SNAT_FILTER -j SHARED_SNAT
    $iptables_cmd -t nat -A SNAT_FILTER -j HAIRPIN_SNAT

    $iptables_cmd -t mangle -A PREROUTING -j VPC_MARK
    $iptables_cmd -t mangle -A VPC_MARK -i "$VPC_INTERFACE" -j MARK --set-xmark 0x1/0x1

    # Load IFB kernel module for ingress QoS traffic shaping
    # IFB (Intermediate Functional Block) is required for ingress rate limiting using HTB
    # Load it early in init to detect any issues before QoS rules are applied
    echo "Loading IFB kernel module for ingress QoS support..."
    if ! modprobe ifb 2>/dev/null; then
        # Check if IFB module is already loaded
        if lsmod | grep -q "^ifb "; then
            echo "IFB kernel module already loaded"
        else
            echo "WARNING: Failed to load IFB kernel module. Ingress QoS may not work correctly."
            echo "         This is expected in some container environments. The system will attempt"
            echo "         to create IFB devices directly, which may work if the module is built-in."
        fi
    else
        echo "IFB kernel module loaded successfully"
    fi

    # Send gratuitous ARP for all the IPs on the external network interface at initialization
    # This is especially useful to update the MAC of the nexthop we announce to the BGP speaker
    # Only send ARP if there are IP addresses on the external interface (skip in no-IPAM or routed-veth mode)
    if [ "$EXTERNAL_ATTACHMENT_MODE" = "routed-veth" ]; then
        echo "INFO: routed-veth mode enabled, skipping gratuitous ARP on $EXTERNAL_INTERFACE"
    else
        external_ips=$(ip -4 addr show dev $EXTERNAL_INTERFACE | awk '/inet /{print $2}' | cut -d/ -f1)
        if [ -n "$external_ips" ]; then
            echo "Sending gratuitous ARP for external IPs on $EXTERNAL_INTERFACE"
            echo "$external_ips" | xargs -n1 arping -I $EXTERNAL_INTERFACE -c 3 -U
            echo "Gratuitous ARP completed"
        else
            echo "INFO: No IP addresses on $EXTERNAL_INTERFACE, skipping gratuitous ARP (no-IPAM mode or waiting for EIP allocation)"
        fi
    fi

    # The controller records this Pod as initialized only after this command succeeds, so the
    # chains have to exist by then. The chain creation above does not go through exec_cmd, so
    # without this check a failed iptables call would still end the script with exit code 0.
    check_inited
}


function get_iptables_version() {
  exec_cmd "$iptables_cmd --version"
}

function add_vpc_internal_route() {
    # make sure inited
    check_inited
    for rule in $@
    do
        arr=(${rule//,/ })
        cidr=${arr[0]}
        nextHop=${arr[1]}

        exec_cmd "ip route replace $cidr via $nextHop dev $VPC_INTERFACE"
    done
}

function del_vpc_internal_route() {
    # make sure inited
    check_inited
    for rule in $@
    do
        arr=(${rule//,/ })
        cidr=${arr[0]}

        exec_cmd "ip route del $cidr dev $VPC_INTERFACE"
    done
}

function del_vpc_external_route() {
    # make sure inited
    check_inited
    # never do this, if deleted, will cause error

    # for rule in $@
    # do
    #     arr=(${rule//,/ })
    #     cidr=${arr[0]}
    #     exec_cmd "ip route del $cidr dev $EXTERNAL_INTERFACE"
    #     sleep 1
    #     exec_cmd "ip route del default dev $EXTERNAL_INTERFACE"
    # done
}

# These filter hooks see every packet, unlike the NAT chains. Keep the counters
# outside the share-DNAT table, whose rules are rebuilt on backend updates.
EIP_METRICS_TABLE="kube_ovn_eip_metrics"

function ensure_eip_metrics_table() {
    if nft list table ip "$EIP_METRICS_TABLE" >/dev/null 2>&1; then
        return
    fi
    if [[ ! "$EXTERNAL_INTERFACE" =~ ^[a-zA-Z0-9_.:-]+$ ]]; then
        echo "Invalid external interface for EIP metrics: $EXTERNAL_INTERFACE" >&2
        return 1
    fi
    nft -f - <<EOF
add table ip $EIP_METRICS_TABLE
add map ip $EIP_METRICS_TABLE ingress_eips { type ipv4_addr : counter; }
add map ip $EIP_METRICS_TABLE egress_eips { type ipv4_addr : counter; }
add chain ip $EIP_METRICS_TABLE ingress { type filter hook prerouting priority -151; policy accept; }
add chain ip $EIP_METRICS_TABLE egress { type filter hook postrouting priority 101; policy accept; }
add rule ip $EIP_METRICS_TABLE ingress iifname "$EXTERNAL_INTERFACE" counter name ip daddr map @ingress_eips
add rule ip $EIP_METRICS_TABLE egress oifname "$EXTERNAL_INTERFACE" counter name ip saddr map @egress_eips
EOF
}

function validate_eip_metric_identity() {
    if [[ ! "$1" =~ ^[a-zA-Z0-9_-]+,[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}$ ]]; then
        echo "Invalid EIP metric identity (expected UID,IPv4): $1" >&2
        return 1
    fi
}

function sync_eip_metrics() {
    local rule uid ip direction counter kind rest listing
    local -A existing=() desired=()
    local cmds=("flush map ip $EIP_METRICS_TABLE ingress_eips" "flush map ip $EIP_METRICS_TABLE egress_eips")
    check_inited >/dev/null || return 1
    for rule in "$@"; do
        validate_eip_metric_identity "$rule" || return 1
    done
    ensure_eip_metrics_table || return 1
    listing=$(nft list counters ip "$EIP_METRICS_TABLE") || return 1
    while read -r kind counter rest; do
        if [[ "$kind" == "counter" && "$counter" =~ ^(ingress|egress)_[a-zA-Z0-9_]+$ ]]; then
            existing["$counter"]=1
        fi
    done <<< "$listing"
    for rule in "$@"; do
        IFS=',' read -r uid ip <<< "$rule"
        for direction in ingress egress; do
            counter="${direction}_${uid//-/_}"
            desired["$counter"]=1
            if [[ -z "${existing[$counter]+present}" ]]; then
                cmds+=("add counter ip $EIP_METRICS_TABLE $counter")
            fi
            cmds+=("add element ip $EIP_METRICS_TABLE ${direction}_eips { $ip : \"$counter\" }")
        done
    done
    for counter in "${!existing[@]}"; do
        if [[ -z "${desired[$counter]+present}" ]]; then
            cmds+=("delete counter ip $EIP_METRICS_TABLE $counter")
        fi
    done
    # Replace both maps and remove stale UID counters in one transaction;
    # retained counters keep their values even when an EIP reuses an address.
    printf '%s\n' "${cmds[@]}" | nft -f - || return 1
    nft -j list counters ip "$EIP_METRICS_TABLE"
}

function add_eip() {
    # make sure inited
    check_inited
    if [ "$EXTERNAL_ATTACHMENT_MODE" = "routed-veth" ]; then
        for rule in $@
        do
            eip=${rule}
            eip_without_prefix=(${eip//\// })
            if ! ip -4 addr show dev lo label "$ROUTED_VETH_EIP_LABEL" | grep -qw "${eip_without_prefix}/32"; then
                exec_cmd "ip addr add ${eip_without_prefix}/32 dev lo label $ROUTED_VETH_EIP_LABEL"
            fi
        done
        return 0
    fi
    for rule in $@
    do
        eip=${rule}
        eip_without_prefix=(${eip//\// })
        exec_cmd "ip addr replace $eip dev $EXTERNAL_INTERFACE"
        exec_cmd "arping -I $EXTERNAL_INTERFACE -c 3 -U $eip_without_prefix"
    done

    # Use "onlink" to skip the kernel's "gateway must be directly reachable" check.
    # This allows EIPs from a different external subnet to share the NAT gateway's
    # default route, as long as the gateway is L2-reachable (same VLAN/broadcast domain).
    # When the gateway IS on the same subnet, "onlink" has no behavioral difference
    # from the non-onlink form — the forwarding path and ARP resolution are identical.
    if [ -n "$GATEWAY_V4" ]; then
        exec_cmd "ip route replace default via $GATEWAY_V4 dev $EXTERNAL_INTERFACE onlink"
    fi

    if [ -n "$GATEWAY_V6" ]; then
        exec_cmd "ip -6 route replace default via $GATEWAY_V6 dev $EXTERNAL_INTERFACE onlink"
    fi
}

function del_eip() {
    # Deletion is idempotent. A restarted gateway may not have initialized its
    # NAT chains yet, in which case the EIP is already absent.
    if [ "$EXTERNAL_ATTACHMENT_MODE" = "routed-veth" ]; then
        for rule in "$@"
        do
            arr=(${rule//,/ })
            eip=${arr[0]}
            eip_without_prefix=(${eip//\// })
            if ip -4 addr show dev lo label "$ROUTED_VETH_EIP_LABEL" | grep -qw "${eip_without_prefix}/32"; then
                exec_cmd "ip addr del ${eip_without_prefix}/32 dev lo label $ROUTED_VETH_EIP_LABEL"
            fi
        done
        return 0
    fi
    for rule in "$@"
    do
        arr=(${rule//,/ })
        eip=${arr[0]}
        eip_without_prefix=(${eip//\// })
        ipCidr=`ip addr show "$EXTERNAL_INTERFACE" | grep -w "$eip" | awk '{print $2 }'`
        if [ -n "$ipCidr" ]; then
            exec_cmd "ip addr del $ipCidr dev $EXTERNAL_INTERFACE"
        fi
    done
}

# ===== hairpin SNAT =====
#
# This covers traffic that this gateway DNAT'd and forwards back out the VPC interface, whether
# the client dialed from inside the VPC or from the external network. Without SNAT the backend
# answers the client directly, bypassing the gateway that holds the conntrack entry, and the
# client drops the reply because its source is the backend address instead of the VIP it dialed -
# unless the backend itself routes the reply back through this gateway. (DNAT to a
# gateway-local service takes INPUT instead and keeps the client address; nothing here applies.)
#
# A centralized gateway is what makes this necessary at all. kube-proxy DNATs on the client's own
# node, so the reply cannot avoid the conntrack entry and needs no SNAT for ClusterIP traffic; it
# masquerades NodePort/LoadBalancer traffic for the same reason this gateway does, because the
# node that accepted the connection may not be the one hosting the endpoint ("in case we cross
# nodes"). Here every DNAT happens on the gateway, so the reply has to be brought back to it,
# either by SNAT or by a route the backend owns.
#
# Two chains, and they do not overlap:
#
#   a FIP          -> HAIRPIN_FIP, owned by the FIP, always installed, not switchable.
#   anything else  -> the lanIP fallback, a single wildcard MASQUERADE. On by default, opt-out.
#
# HAIRPIN_FIP, maintained by add/del_floating_ip, two rules per FIP:
#
#   -A HAIRPIN_SNAT -o $VPC_INTERFACE -m conntrack --ctstate DNAT -j HAIRPIN_FIP
#   -A HAIRPIN_FIP -m conntrack --ctorigdst <eip> -m mark --mark 0x1/0x1 \
#      -j SNAT --to-source <eip> --random-fully
#   -A HAIRPIN_FIP -m conntrack --ctorigdst <eip> -j ACCEPT
#
# The match is the destination the client dialed before DNAT rewrote it. A client inside the VPC
# (the 0x1 mark is set by the mangle VPC_MARK rule on $VPC_INTERFACE) is SNAT'd to that same FIP,
# so reaching a FIP from inside the VPC looks to the backend exactly like reaching it from
# outside, which is what owning a FIP means. A client from the external network is left alone:
# a FIP is a 1:1 public address, its owner is supposed to see who dialed it. The second rule is
# what keeps that true once the fallback below is on - ACCEPT ends nat traversal, so external
# FIP traffic never reaches the wildcard rule. Both are part of the FIP, not a policy choice,
# so the switch does not apply to either. The reply addressed to the FIP returns through the VPC
# default route, the same route that makes FIP egress work, which assumes a single active
# gateway instance for the VPC.
#
# The lanIP fallback, switched by VpcNatGateway spec.enableLanIpAsHairpinSnat, on by default:
#
#   -A HAIRPIN_SNAT -o $VPC_INTERFACE -m conntrack --ctstate DNAT -j MASQUERADE --random-fully
#
# What reaches it is whatever HAIRPIN_FIP did not claim: a VIP that carries no FIP - a Service
# ClusterIP, the gateway's own lanIP as a Service VIP, a share-DNAT VIP, a port DNAT rule. One
# wildcard rule covers all of them in both directions, with no per-identity bookkeeping. The
# gateway is the unit: either every non-FIP VIP on it is masqueraded or none is, because the
# gateway cannot tell which of its IP resources a given client expects to be transparent.
#
#   off - no SNAT, the backend sees the real client address and is responsible for
#     routing its reply back through this gateway (an envoy/LB pod with a policy route to the
#     gateway lanIP, or a VPC policy route matched on the backend's own source address, which is
#     what a public cloud can express - the client addresses are not knowable in advance).
#     conntrack then un-DNATs the reply on the way out.
#   on (the default) - the source becomes the address the kernel picks for the output interface, i.e. this
#     instance's own VPC-side address, which guarantees the reply comes back to the instance
#     holding the conntrack entry without any cooperation from the backend. This is the
#     equivalent of kube-proxy's default Cluster traffic policy, which masquerades to the node
#     address for the same reason. It is the only source that achieves this: it is
#     instance-local (a VIP could be routed to a replica that knows nothing about the
#     connection), it needs no VPC default route to pull the reply back, and it follows the
#     interface, so an address change or a rescheduling needs no rule update.
#
# Source-address preservation and that return-path guarantee are mutually exclusive, which is why
# this is a switch and not a rule that is always there. DNAT and LB gateways share the one switch:
# either both use it or neither does.
#
# Egress is the mirror case and is deliberately untouched: packets leaving through
# $EXTERNAL_INTERFACE are matched by EXCLUSIVE_SNAT / SHARED_SNAT and must be SNAT'd to the EIP,
# that is what external networks accept. Source address follows output interface: VPC side the
# FIP or the lanIP as above, external side the EIP. FIP clients forwarded out the VPC interface
# without DNAT keep their original source instead of being SNAT'd to their EIP.

# The ensure_* functions below are the install path of these rules and, at the same time, the
# only way an already programmed gateway converges onto them. A Pod only ever runs init once
# (the controller gates it on the pod annotation ovn.kubernetes.io/vpc_nat_gw_init and patches
# it after a successful run), and a Pod that has no such annotation is a new Pod with an empty
# network namespace - so on an image upgrade there is nothing to migrate. The state they do
# find is the one of a gateway whose script was hot-replaced through natGwScriptHostPath and
# whose init was then run by hand: that deployment keeps its Pod, and with it the rules an
# older script installed. Rule updates affect new connections; existing conntrack mappings
# remain until they expire or are explicitly removed.

function current_hairpin_fallback_state() {
    # What init carries over: the lanIP fallback that is already installed, if any. A chain that
    # does not exist yet (a fresh Pod) reads as disabled, which is the default.
    if $iptables_cmd -t nat -S HAIRPIN_SNAT 2>/dev/null | grep -q -- '-j MASQUERADE'; then
        echo enable
    else
        echo disable
    fi
}

function ensure_hairpin_snat() {
    # Rebuilt from scratch: a gateway programmed by an older script carries the per-EIP and
    # per-identity hairpin rules of that version in this chain (and nft hairpin chains for the
    # lanVIP feature). They are dropped here; the per-FIP ones among them come back in
    # HAIRPIN_FIP, which ensure_hairpin_fip rebuilds from the FIP map.
    local state=${1:-disable}
    # No mark test here: the fallback covers both directions (see the block above). The mark is
    # tested inside HAIRPIN_FIP, which needs to tell them apart.
    local match="-o $VPC_INTERFACE -m conntrack --ctstate DNAT"
    $iptables_cmd -t nat -N HAIRPIN_SNAT >/dev/null 2>&1 || true
    # The jump target has to exist before the jump is added; creating it here (and not only in
    # ensure_hairpin_fip) is what lets a mode switch leave the per-FIP rules alone.
    $iptables_cmd -t nat -N HAIRPIN_FIP >/dev/null 2>&1 || true
    exec_cmd "$iptables_cmd -t nat -F HAIRPIN_SNAT"
    exec_cmd "$iptables_cmd -t nat -A HAIRPIN_SNAT $match -j HAIRPIN_FIP"
    if [ "$state" = "enable" ]; then
        exec_cmd "$iptables_cmd -t nat -A HAIRPIN_SNAT $match -j MASQUERADE --random-fully"
    fi
    nft_transaction_ignore_errors \
        "flush chain ip $NFT_TABLE $NFT_LEGACY_POSTROUTING_CHAIN" \
        "delete chain ip $NFT_TABLE $NFT_LEGACY_POSTROUTING_CHAIN" \
        "flush chain ip $NFT_TABLE $NFT_LEGACY_LANVIP_SNAT_CHAIN" \
        "delete chain ip $NFT_TABLE $NFT_LEGACY_LANVIP_SNAT_CHAIN"
}

function hairpin_snat_mode() {
    # Switches the lanIP fallback only; the per-FIP rules in HAIRPIN_FIP are always installed.
    # The controller sends the state whenever it differs from the one its status records, and at
    # init only when the fallback is wanted (init already leaves it off). Validate here too: the
    # chain content is the data plane of a whole gateway.
    local state=${1:-disable}
    case $state in
        enable|disable) ;;
        *)
            >&2 echo "Error: unknown lanIP fallback hairpin SNAT state '$state' (enable|disable)"
            exit 1
            ;;
    esac
    check_inited
    ensure_hairpin_snat "$state"
    echo "lanIP fallback hairpin SNAT: $state"
}

function is_stateless_active() {
    local mode=$1
    if [ "$mode" = "stateless-nft" ]; then
        return 0
    fi
    return 1
}

function flush_nft_chain_if_exists() {
    local table=$1
    local chain=$2
    if nft list chain ip "$table" "$chain" >/dev/null 2>&1; then
        if ! nft flush chain ip "$table" "$chain"; then
            echo "Failed to flush nftables chain $chain in table $table" >&2
            return 1
        fi
    fi
    return 0
}

function apply_nft_connlimit() {
    local limit=$1

    # If already configured with identical limit, avoid flushing to preserve connection accounting
    if nft list chain ip "$NFT_TABLE" conn-limit 2>/dev/null | grep -F -q -- "ct count over $limit drop"; then
        echo "TCP connlimit $limit is already installed in nftables, keeping existing accounting match"
    else
        local -a cmds=()
        if ! nft list table ip "$NFT_TABLE" >/dev/null 2>&1; then
            cmds+=("add table ip $NFT_TABLE")
        fi
        if ! nft list chain ip "$NFT_TABLE" conn-limit >/dev/null 2>&1; then
            cmds+=("add chain ip $NFT_TABLE conn-limit { type filter hook prerouting priority -150; policy accept; }")
        fi
        cmds+=(
            "flush chain ip $NFT_TABLE conn-limit"
            "add rule ip $NFT_TABLE conn-limit iifname != \"$EXTERNAL_INTERFACE\" return"
            "add rule ip $NFT_TABLE conn-limit tcp flags & (fin|syn|rst|ack) == syn ct count over $limit drop"
        )
        if ! nft_transaction "${cmds[@]}"; then
            echo "Failed to install nftables conn-limit rules" >&2
            flush_nft_chain_if_exists "$NFT_TABLE" "conn-limit" 2>/dev/null || true
            return 1
        fi
    fi

    return 0
}

function tcp_connlimit_set() {
    local limit=${1:-}
    local mode=${2:-stateful}

    check_inited

    # Validate limit: must be a non-negative decimal integer
    if [ -n "$limit" ] && ! [[ "$limit" =~ ^[0-9]+$ ]]; then
        echo "Error: invalid tcp connlimit value '$limit': must be an integer" >&2
        return 1
    fi

    # 1. Stateless NAT (full-link notrack): bypass conntrack entirely, skip & clean connlimit
    if is_stateless_active "$mode"; then
        echo "Stateless NAT is active (full-link NOTRACK), skipping stateful connlimit and cleaning up any existing connlimit rules"
        flush_nft_chain_if_exists "$NFT_TABLE" "conn-limit" || return 1
        return 0
    fi

    # 2. Disabled (0 or empty): clean connlimit rules
    if [ -z "$limit" ] || [ "$limit" = "0" ]; then
        echo "TCP connlimit is disabled (limit=$limit), clearing connlimit rules"
        flush_nft_chain_if_exists "$NFT_TABLE" "conn-limit" || return 1
        return 0
    fi

    echo "Applying TCP connlimit=$limit (mode=$mode)"
    apply_nft_connlimit "$limit"
}

function to_nft_rate() {
    local val=$1
    local num="${val%/*}"
    local unit="${val#*/}"
    case "$unit" in
        s|sec|second) echo "${num}/second" ;;
        *) return 1 ;;
    esac
}

function calc_bucket_expire_sec() {
    local rate=$1
    local burst=$2
    local num="${rate%/*}"

    if [ -z "$num" ] || ! [[ "$num" =~ ^[0-9]+$ ]] || [ "$num" -le 0 ]; then
        echo "10"
        return 0
    fi

    if [ -z "$burst" ] || ! [[ "$burst" =~ ^[0-9]+$ ]] || [ "$burst" -le 0 ]; then
        echo "10"
        return 0
    fi

    # Ensure idle expiry is at least the token refill period ceil(burst / num),
    # with a minimum baseline of 10s and an upper bound of 86400s (24h)
    # to prevent premature entry eviction or kernel parameter overflow.
    local refill_sec=$(( (burst + num - 1) / num ))
    if [ "$refill_sec" -lt 10 ]; then
        refill_sec=10
    elif [ "$refill_sec" -gt 86400 ]; then
        refill_sec=86400
    fi
    echo "$refill_sec"
}

function parse_syn_rate_burst() {
    local target=$1
    local rate=$2
    local burst=$3
    local rate_pattern="^[1-9][0-9]*/(s|sec|second)$"
    local num_pattern="^[0-9]+$"

    [[ "$rate" =~ ^[0-9]+$ ]] && rate="${rate}/s"
    if ! [[ "$rate" =~ $rate_pattern ]]; then
        echo "Error: invalid SYN ${target}_rate '$rate'" >&2
        return 1
    fi
    local nft_rate
    if ! nft_rate=$(to_nft_rate "$rate") || [ -z "$nft_rate" ]; then
        echo "Error: invalid SYN ${target}_rate unit in '$rate'" >&2
        return 1
    fi
    if ! [[ "$burst" =~ $num_pattern ]] || [ "$burst" -le 0 ]; then
        echo "Error: invalid SYN ${target}_burst '$burst'" >&2
        return 1
    fi
    local expire_sec
    expire_sec=$(calc_bucket_expire_sec "$rate" "$burst")
    echo "$nft_rate $expire_sec"
}

function is_syn_limit_disabled() {
    local val=$1
    case "$val" in
        0|0/s|0/sec|0/second|disable|disabled|none|off) return 0 ;;
        *) return 1 ;;
    esac
}

# apply_nft_syn_limit 真正创建并下发 nftables TCP SYN 前置限频规则。
# 参数说明：
#   $1 src_enabled:        是否启用源 IP 限流 (0/1)
#   $2 nft_src_rate:       nft 格式源 IP 限速 (如 1000/second)
#   $3 src_burst:          源 IP 突发容忍包数
#   $4 src_expire_sec:     源 IP 哈希表项空闲老化时间 (单位秒 s，写入 set timeout)
#                          当特定源 IP 静默超过此时间无新报文时，内核自动回收其哈希表项以释放内存
#   $5 dst_enabled:        是否启用目的 EIP 限流 (0/1)
#   $6 nft_dst_rate:       nft 格式目的 EIP 限速 (如 20000/second)
#   $7 dst_burst:          目的 EIP 突发容忍包数
#   $8 dst_expire_sec:     目的 EIP 哈希表项空闲老化时间 (单位秒 s)
#   $9 src_htable_max:     源 IP 哈希表容量上限 (写入 set size，限制最大同时跟踪的源 IP 数量，防内存爆表)
#  ${10} dst_htable_max:   目的 EIP 哈希表容量上限 (写入 set size)
function apply_nft_syn_limit() {
    local src_enabled=$1
    local nft_src_rate=$2
    local src_burst=$3
    local src_expire_sec=$4
    local dst_enabled=$5
    local nft_dst_rate=$6
    local dst_burst=$7
    local dst_expire_sec=$8
    local src_htable_max=$9
    local dst_htable_max=${10}

    # Flush chain to release references to existing meters, then delete old sets so new timeout takes effect.
    # Base chain is created only when missing because 'add chain' on an existing base chain returns EEXIST
    # on stricter nftables versions and rolls back the transaction.
    local -a init_cmds=()
    if ! nft list table ip "$NFT_TABLE" >/dev/null 2>&1; then
        init_cmds+=("add table ip $NFT_TABLE")
    fi
    if ! nft list chain ip "$NFT_TABLE" syn-limit >/dev/null 2>&1; then
        init_cmds+=("add chain ip $NFT_TABLE syn-limit { type filter hook prerouting priority -300; policy accept; }")
    fi
    init_cmds+=("flush chain ip $NFT_TABLE syn-limit")
    if ! nft_transaction "${init_cmds[@]}"; then
        echo "Failed to initialize nftables syn-limit chain" >&2
        return 1
    fi

    nft_transaction_ignore_errors "delete set ip $NFT_TABLE syn_src_meter"
    nft_transaction_ignore_errors "delete set ip $NFT_TABLE syn_dst_meter"

    local tx_cmds=()
    if [ "$src_enabled" -eq 1 ]; then
        [ "$src_expire_sec" -le 0 ] && src_expire_sec=10
        tx_cmds+=("add set ip $NFT_TABLE syn_src_meter { type ipv4_addr; flags dynamic, timeout; size $src_htable_max; timeout ${src_expire_sec}s; }")
    fi
    if [ "$dst_enabled" -eq 1 ]; then
        [ "$dst_expire_sec" -le 0 ] && dst_expire_sec=10
        tx_cmds+=("add set ip $NFT_TABLE syn_dst_meter { type ipv4_addr; flags dynamic, timeout; size $dst_htable_max; timeout ${dst_expire_sec}s; }")
    fi
    tx_cmds+=(
        "add rule ip $NFT_TABLE syn-limit iifname != \"$EXTERNAL_INTERFACE\" return"
    )
    if [ "$src_enabled" -eq 1 ]; then
        tx_cmds+=("add rule ip $NFT_TABLE syn-limit tcp flags & (fin|syn|rst|ack) == syn update @syn_src_meter { ip saddr limit rate over $nft_src_rate burst $src_burst packets } drop")
    fi
    if [ "$dst_enabled" -eq 1 ]; then
        tx_cmds+=("add rule ip $NFT_TABLE syn-limit tcp flags & (fin|syn|rst|ack) == syn update @syn_dst_meter { ip daddr limit rate over $nft_dst_rate burst $dst_burst packets } drop")
    fi

    if ! nft_transaction "${tx_cmds[@]}"; then
        echo "Failed to install nftables syn-limit sets and rules" >&2
        flush_nft_chain_if_exists "$NFT_TABLE" "syn-limit" 2>/dev/null || true
        return 1
    fi

    return 0
}

function tcp_syn_limit_set() {
    local src_rate=${1:-${TCP_SYN_SRC_RATE:-"1000/s"}}
    local src_burst=${2:-${TCP_SYN_SRC_BURST:-"2000"}}
    local dst_rate=${3:-${TCP_SYN_DST_RATE:-"20000/s"}}
    local dst_burst=${4:-${TCP_SYN_DST_BURST:-"40000"}}
    local src_htable_max=${TCP_SYN_SRC_HTABLE_MAX:-262144}
    local dst_htable_max=${TCP_SYN_DST_HTABLE_MAX:-2048}

    check_inited

    # Shorten nf_conntrack_tcp_timeout_syn_recv from Linux default 60s to 5s to mitigate conntrack table exhaustion
    if ! sysctl -w net.netfilter.nf_conntrack_tcp_timeout_syn_recv=5 >/dev/null 2>&1; then
        echo "Warning: failed to tune net.netfilter.nf_conntrack_tcp_timeout_syn_recv to 5s" >&2
    fi

    local src_enabled=1
    local dst_enabled=1
    is_syn_limit_disabled "$src_rate" && src_enabled=0
    is_syn_limit_disabled "$dst_rate" && dst_enabled=0

    # 0. Check if both layers are disabled
    if [ "$src_enabled" -eq 0 ] && [ "$dst_enabled" -eq 0 ]; then
        echo "TCP SYN rate limit is disabled (src_rate=$src_rate, dst_rate=$dst_rate), clearing raw syn limit rules"
        flush_nft_chain_if_exists "$NFT_TABLE" "syn-limit" || return 1
        if nft list table ip "$NFT_TABLE" >/dev/null 2>&1; then
            nft_transaction_ignore_errors "delete set ip $NFT_TABLE syn_src_meter"
            nft_transaction_ignore_errors "delete set ip $NFT_TABLE syn_dst_meter"
        fi
        return 0
    fi

    local nft_src_rate=""
    local src_expire_sec=10
    local nft_dst_rate=""
    local dst_expire_sec=10

    if [ "$src_enabled" -eq 1 ]; then
        local src_parsed
        if ! src_parsed=$(parse_syn_rate_burst "src" "$src_rate" "$src_burst"); then
            return 1
        fi
        read -r nft_src_rate src_expire_sec <<< "$src_parsed"
    fi

    if [ "$dst_enabled" -eq 1 ]; then
        local dst_parsed
        if ! dst_parsed=$(parse_syn_rate_burst "dst" "$dst_rate" "$dst_burst"); then
            return 1
        fi
        read -r nft_dst_rate dst_expire_sec <<< "$dst_parsed"
    fi

    echo "Applying TCP SYN pre-routing rate limit: src_rate=$src_rate (enabled=$src_enabled), src_burst=$src_burst, dst_rate=$dst_rate (enabled=$dst_enabled), dst_burst=$dst_burst"
    apply_nft_syn_limit \
        "$src_enabled" "$nft_src_rate" "$src_burst" "$src_expire_sec" \
        "$dst_enabled" "$nft_dst_rate" "$dst_burst" "$dst_expire_sec" \
        "$src_htable_max" "$dst_htable_max"
}

function ensure_hairpin_fip() {
    # HAIRPIN_FIP is derived state: EXCLUSIVE_DNAT holds the authoritative FIP map
    # (-d <eip>/32 -j DNAT --to-destination <internalIp>), so the chain can be rebuilt from it.
    # iptables-save prints a host address as /32 on both backends, which is also what the FIP
    # lookups in add/del_floating_ip match on, so the prefix is matched here and not optional.
    # That is how a gateway whose script was hot-replaced gets the chain at init without the
    # controller replaying every FIP.
    local eip
    $iptables_cmd -t nat -N HAIRPIN_FIP >/dev/null 2>&1 || true
    exec_cmd "$iptables_cmd -t nat -F HAIRPIN_FIP"
    while read -r eip
    do
        [ -z "$eip" ] && continue
        exec_cmd "$iptables_cmd -t nat -A HAIRPIN_FIP -m conntrack --ctorigdst $eip -m mark --mark 0x1/0x1 -j SNAT --to-source $eip --random-fully"
        exec_cmd "$iptables_cmd -t nat -A HAIRPIN_FIP -m conntrack --ctorigdst $eip -j ACCEPT"
    done <<< "$($iptables_save_cmd -t nat | sed -n 's#^-A EXCLUSIVE_DNAT .*-d \([0-9.]*\)/32 .*#\1#p')"
}

function add_hairpin_fip() {
    # Idempotent through -C, like the historical add_eip rule this replaces: add_floating_ip also
    # reaches here for a FIP that is already programmed.
    local eip=$1
    $iptables_cmd -t nat -N HAIRPIN_FIP >/dev/null 2>&1 || true
    if ! $iptables_cmd -t nat -C HAIRPIN_FIP -m conntrack --ctorigdst "$eip" -m mark --mark 0x1/0x1 -j SNAT --to-source "$eip" --random-fully >/dev/null 2>&1; then
        exec_cmd "$iptables_cmd -t nat -A HAIRPIN_FIP -m conntrack --ctorigdst $eip -m mark --mark 0x1/0x1 -j SNAT --to-source $eip --random-fully"
    fi
    $iptables_cmd -t nat -C HAIRPIN_FIP -m conntrack --ctorigdst "$eip" -j ACCEPT >/dev/null 2>&1 && return 0
    exec_cmd "$iptables_cmd -t nat -A HAIRPIN_FIP -m conntrack --ctorigdst $eip -j ACCEPT"
}

function del_hairpin_fip() {
    # Lenient, like del_floating_ip: identity is the EIP, absence means already deleted.
    local eip=$1
    if $iptables_cmd -t nat -C HAIRPIN_FIP -m conntrack --ctorigdst "$eip" -m mark --mark 0x1/0x1 -j SNAT --to-source "$eip" --random-fully >/dev/null 2>&1; then
        exec_cmd "$iptables_cmd -t nat -D HAIRPIN_FIP -m conntrack --ctorigdst $eip -m mark --mark 0x1/0x1 -j SNAT --to-source $eip --random-fully"
    fi
    $iptables_cmd -t nat -C HAIRPIN_FIP -m conntrack --ctorigdst "$eip" -j ACCEPT >/dev/null 2>&1 || return 0
    exec_cmd "$iptables_cmd -t nat -D HAIRPIN_FIP -m conntrack --ctorigdst $eip -j ACCEPT"
}

function ensure_exclusive_snat_oif() {
    # FIP egress SNAT must be scoped to the external interface. Rules written by an older script
    # carry no -o and therefore also match the VPC-bound hairpin traffic of their own client,
    # SNATing it to that client's EIP before HAIRPIN_SNAT is reached. add_floating_ip returns
    # early once the FIP's DNAT rule exists, so it never repairs them: rewrite them here.
    # FIP rules are 1:1 and non-overlapping, so moving one to the end of the chain changes
    # nothing.
    local saved_rule
    while IFS= read -r saved_rule
    do
        [ -z "$saved_rule" ] && continue
        saved_rule=${saved_rule#-A }
        exec_cmd "$iptables_cmd -t nat -D $saved_rule"
        exec_cmd "$iptables_cmd -t nat -A EXCLUSIVE_SNAT -o $EXTERNAL_INTERFACE ${saved_rule#EXCLUSIVE_SNAT }"
    done <<< "$($iptables_save_cmd -t nat | grep -- '-A EXCLUSIVE_SNAT ' | grep -v -- ' -o ' || true)"
}

# ===== share-DNAT VIPs (nftable LoadBalancer services) =====
#
# A Service handled by the nft share-DNAT feature is reachable from the VPC both through its EIP
# and through its ClusterIP. The ClusterIP is held on lo (/32) so the gateway owns the VIP
# locally; the hairpin SNAT above needs no per-VIP support. Reached through its EIP the traffic
# takes the per-FIP rule only if that EIP is a FIP; otherwise both paths land on the lanIP
# fallback, which is on by default.

function local_vpc_ipv4() {
    # The address the gateway uses to talk to the VPC, used to scope the lanVIP identities this
    # instance owns.
    local ip
    ip=$(ip -4 addr show dev "$VPC_INTERFACE" 2>/dev/null | awk '/inet /{print $2}' | cut -d/ -f1 | head -1)
    if [ -z "$ip" ]; then
        echo "Error: no IPv4 address on VPC interface $VPC_INTERFACE" >&2
        return 1
    fi
    echo "$ip"
}

# The label scopes the addresses this feature owns on lo, so the sync can release the ones no
# service needs any more without touching anything else the gateway holds there.
VIP_ADDR_LABEL="lo:ko-vip"

function vip_addr_sync() {
    check_inited
    local want=" $* "
    local vip addr ip
    for vip in "$@"
    do
        if ! [[ "$vip" =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}$ ]]; then
            echo "Error: invalid vip in vip-addr-sync: $vip" >&2
            exit 1
        fi
    done
    # Release what the controller no longer asks for. This is the only path that removes these
    # addresses, so a VIP whose service is gone cannot outlive the next sync of its gateway.
    for addr in $(ip -4 addr show dev lo label "$VIP_ADDR_LABEL" | awk '/inet /{print $2}')
    do
        ip=${addr%/*}
        if [[ "$want" != *" $ip "* ]]; then
            exec_cmd "ip addr del $addr dev lo"
        fi
    done
    for vip in "$@"
    do
        # /32 on lo keeps the VIP from claiming a whole ClusterIP range on the VPC interface.
        if ! ip -4 addr show dev lo label "$VIP_ADDR_LABEL" | grep -qw "$vip/32"; then
            exec_cmd "ip addr add $vip/32 dev lo label $VIP_ADDR_LABEL"
        fi
    done
}

function add_floating_ip() {
    # Strict validation before adding (FIP is 1:1, identity = EIP):
    # 1. If EIP rule does not exist -> create DNAT + SNAT rules
    # 2. If EIP rule exists and internalIp matches -> return success (idempotent)
    # 3. If EIP rule exists but internalIp mismatches -> return error (reject stale/conflicting data)
    #
    # iptables-save output format:
    #   -A EXCLUSIVE_DNAT -d <eip>/32 -j DNAT --to-destination <internalIp>
    #   -A EXCLUSIVE_SNAT -s <internalIp>/32 -o <ext_iface> -j SNAT --to-source <eip>
    # NOTE: Current FIP CRD/controller path sends one rule per invocation.
    # The for-loop is currently of limited practical value.
    # TODO: Consider removing the for-loop and avoid cache optimizations driven only by loop batching.
    # make sure inited
    check_inited
    for rule in "$@"
    do
        arr=(${rule//,/ })
        eip=(${arr[0]//\// })
        internalIp=${arr[1]}
        # check if DNAT rule already exists for this eip: match "-d <eip>/32"
        existingRule=$($iptables_save_cmd | grep EXCLUSIVE_DNAT | grep -w -- "-d $eip/32")
        if [ -n "$existingRule" ]; then
            # eip rule exists, check if internalIp matches: match "--to-destination <internalIp>"
            if echo "$existingRule" | grep -w -- "--to-destination $internalIp" > /dev/null 2>&1; then
                add_hairpin_fip "$eip"
                exit 0
            fi
            # eip exists but internalIp mismatch
            echo "eip $eip already bindTo rule: $existingRule, but expected internalIp $internalIp"
            exit 1
        fi
        exec_cmd "$iptables_cmd -t nat -A EXCLUSIVE_DNAT -d $eip -j DNAT --to-destination $internalIp"
        # -o scopes the SNAT to egress: without it the rule also rewrites the VPC-bound hairpin
        # traffic of this FIP's client, which belongs to HAIRPIN_FIP (keyed on the dialed EIP) or
        # to the lanIP fallback.
        exec_cmd "$iptables_cmd -t nat -A EXCLUSIVE_SNAT -o $EXTERNAL_INTERFACE -s $internalIp -j SNAT --to-source $eip"
        add_hairpin_fip "$eip"
    done
}

function del_floating_ip() {
    # Lenient deletion (FIP is 1:1, identity = EIP): match by EIP only.
    # If the rule exists -> extract the full rule from iptables-save and delete it
    # If the rule does not exist -> treat as already deleted (no error)
    #
    # iptables-save output format:
    #   -A EXCLUSIVE_DNAT -d <eip>/32 -j DNAT --to-destination <internalIp>
    #   -A EXCLUSIVE_SNAT -s <internalIp>/32 -o <ext_iface> -j SNAT --to-source <eip>
    # NOTE: Current FIP CRD/controller path sends one rule per invocation.
    # The for-loop is currently of limited practical value.
    # TODO: Consider removing the for-loop and avoid cache optimizations driven only by loop batching.
    # Deletion is idempotent. A restarted gateway may not have initialized its
    # NAT chains yet, in which case there is no FIP rule to remove.
    for eip in "$@"
    do
        eip="${eip%%,*}"
        # delete DNAT rule: match "-d <eip>/32" (/32 suffix prevents prefix match)
        # head -1: FIP is 1:1, at most one rule per EIP; guard against unexpected duplicates
        dnatRule=$($iptables_save_cmd | grep EXCLUSIVE_DNAT | grep -w -- "-d $eip/32" | head -1)
        if [ -n "$dnatRule" ]; then
            dnatRule=$(echo "$dnatRule" | sed 's/^-A //')
            exec_cmd "$iptables_cmd -t nat -D $dnatRule"
            conntrack -D -d "$eip" 2>/dev/null || true
        fi
        # delete SNAT rule: match "--to-source <eip>" (-w prevents prefix match,
        # e.g., 10.0.0.1 will not match 10.0.0.10)
        snatRule=$($iptables_save_cmd | grep EXCLUSIVE_SNAT | grep -w -- "--to-source $eip" | head -1)
        if [ -n "$snatRule" ]; then
            snatRule=$(echo "$snatRule" | sed 's/^-A //')
            exec_cmd "$iptables_cmd -t nat -D $snatRule"
        fi
        del_hairpin_fip "$eip"
    done
}

function add_snat() {
    # Validation before adding (SNAT identity = (EIP, InternalCIDR), 1:N model):
    # One EIP can serve multiple CIDRs, and one CIDR can have multiple EIPs
    # (for port exhaustion mitigation via --random-fully).
    # 1. If exact (eip, internalCIDR) pair does not exist -> create rule
    # 2. If exact (eip, internalCIDR) pair already exists -> return success (idempotent)
    #
    # iptables-save output format:
    #   -A SHARED_SNAT -s <internalCIDR> -o <ext_iface> -j SNAT --to-source <eip>
    # NOTE: Current SNAT CRD/controller path sends one rule per invocation.
    # The for-loop is currently of limited practical value.
    # TODO: Consider removing the for-loop and avoid cache optimizations driven only by loop batching.
    #
    # Ordering: iptables evaluates rules in a chain top-down (first-match wins).
    # When multiple SHARED_SNAT rules have overlapping CIDRs (e.g., 10.0.0.0/16 and
    # 10.0.1.0/24), the more specific rule must come first to honor longest-prefix
    # match. We therefore insert each new rule at the position right after all
    # existing rules whose prefix length is equal to or greater (more specific)
    # than the new rule's prefix, yielding a descending-prefix order in the chain.
    # make sure inited
    check_inited
    local all_shared_snat_rules
    all_shared_snat_rules=$($iptables_save_cmd -t nat | grep SHARED_SNAT)
    for rule in "$@"
    do
        arr=(${rule//,/ })
        eip=(${arr[0]//\// })
        internalCIDR=${arr[1]}
        randomFullyOption=${arr[2]}
        # check if exact (eip, internalCIDR) pair already exists (idempotent)
        ruleMatch=$(echo "$all_shared_snat_rules" | grep -w -- "-s $internalCIDR" | grep -E -- "--to-source $eip(\$| )")
        if [ -n "$ruleMatch" ]; then
            continue
        fi
        # Compute insert position: 1 + number of existing SHARED_SNAT rules whose
        # source CIDR prefix length is >= new rule's prefix length. This keeps the
        # chain sorted by descending prefix length so longer/more-specific matches
        # are evaluated first. The controller normalizes bare IPv4 inputs to
        # "<ip>/32" before sending (see normalizeSnatInternalCIDR), so every
        # internalCIDR here is guaranteed to carry an explicit prefix length.
        local new_prefix=${internalCIDR##*/}
        local pos
        pos=$(echo "$all_shared_snat_rules" | awk -v p="$new_prefix" '
            /^-A SHARED_SNAT / {
                if (match($0, /-s [0-9.]+\/[0-9]+/)) {
                    s = substr($0, RSTART, RLENGTH)
                    sub(/.*\//, "", s)
                    if (s + 0 >= p + 0) n++
                }
            }
            END { print n + 1 }
        ')
        exec_cmd "$iptables_cmd -t nat -I SHARED_SNAT $pos -o $EXTERNAL_INTERFACE -s $internalCIDR -j SNAT --to-source $eip $randomFullyOption"
        # Keep the local snapshot in sync so subsequent iterations in this
        # invocation compute position correctly.
        all_shared_snat_rules="$all_shared_snat_rules
-A SHARED_SNAT -o $EXTERNAL_INTERFACE -s $internalCIDR -j SNAT --to-source $eip $randomFullyOption"
    done
}
function del_snat() {
    # NOTE: Current SNAT CRD/controller path sends one rule per invocation.
    # The for-loop is currently of limited practical value.
    # TODO: Consider removing the for-loop and avoid cache optimizations driven only by loop batching.
    # make sure inited
    check_inited
    local all_shared_snat_rules
    all_shared_snat_rules=$($iptables_save_cmd -t nat | grep SHARED_SNAT)
    for rule in "$@"
    do
        arr=(${rule//,/ })
        eip=(${arr[0]//\// })
        internalCIDR=${arr[1]}
        # check if already exist
        ruleMatch=$(echo "$all_shared_snat_rules" | grep -w -- "-s $internalCIDR" | grep -E -- "--to-source $eip(\$| )" | head -1)
        if [ -n "$ruleMatch" ]; then
          ruleMatch=$(echo "$ruleMatch" | sed 's/^-A //')
          exec_cmd "$iptables_cmd -t nat -D $ruleMatch"
        fi
    done
}

# Hairpin: VM A reaching VM B's EIP/FIP from inside the VPC is handled by the single
# HAIRPIN_SNAT rule, see ensure_hairpin_snat.
function add_dnat() {
    # Strict validation before adding (DNAT identity = (EIP, ExternalPort, Protocol)):
    # 1. If identity does not exist -> create rule
    # 2. If identity exists and internalIp:internalPort matches -> return success (idempotent)
    # 3. If identity exists but internalIp:internalPort mismatches -> return error (reject stale/conflicting data)
    #
    # iptables-save output format:
    #   -A SHARED_DNAT -d <eip>/32 -p <protocol> -m <protocol> --dport <dport> -j DNAT --to-destination <internalIp>:<internalPort>
    # NOTE: Current DNAT CRD/controller path sends one rule per invocation.
    # The for-loop is currently of limited practical value.
    # TODO: Consider removing the for-loop and avoid cache optimizations driven only by loop batching.
    # make sure inited
    check_inited
    for rule in "$@"
    do
        arr=(${rule//,/ })
        eip=(${arr[0]//\// })
        dport=${arr[1]}
        protocol=${arr[2]}
        internalIp=${arr[3]}
        internalPort=${arr[4]}
        # check if identity triplet (eip, dport, protocol) already exists
        existingRule=$($iptables_save_cmd | grep SHARED_DNAT | grep -w -- "-d $eip/32" | grep -w -- "-p $protocol" | grep -w "dport $dport")
        if [ -n "$existingRule" ]; then
            # identity exists, check if internalIp:internalPort matches
            echo "$existingRule" | grep -w "destination $internalIp:$internalPort" > /dev/null 2>&1 && exit 0
            # identity exists but internalIp:internalPort mismatch
            echo "dnat ($eip, $dport, $protocol) already exists: $existingRule, but expected $internalIp:$internalPort"
            exit 1
        fi
        exec_cmd "$iptables_cmd -t nat -A SHARED_DNAT -p $protocol -d $eip --dport $dport -j DNAT --to-destination $internalIp:$internalPort"
    done
}


function del_dnat() {
    # Lenient deletion (DNAT identity = (EIP, ExternalPort, Protocol)):
    # Match by identity only, ignore internalIp:internalPort.
    # If the rule exists -> extract the full rule from iptables-save and delete it
    # If the rule does not exist -> treat as already deleted (no error)
    # NOTE: Current DNAT CRD/controller path sends one rule per invocation.
    # The for-loop is currently of limited practical value.
    # TODO: Consider removing the for-loop and avoid cache optimizations driven only by loop batching.
    # make sure inited
    check_inited
    for rule in "$@"
    do
        arr=(${rule//,/ })
        eip=(${arr[0]//\// })
        dport=${arr[1]}
        protocol=${arr[2]}
        # match by identity triplet; head -1 guards against unexpected duplicates
        existingRule=$($iptables_save_cmd | grep SHARED_DNAT | grep -w -- "-d $eip/32" | grep -w -- "-p $protocol" | grep -w "dport $dport" | head -1)
        if [ -n "$existingRule" ]; then
          existingRule=$(echo "$existingRule" | sed 's/^-A //')
          exec_cmd "$iptables_cmd -t nat -D $existingRule"
          conntrack -D -d "$eip" -p "$protocol" --dport "$dport" 2>/dev/null || true
        fi
    done
}

# ===== nftables share DNAT (follows kube-proxy nftables pattern) =====
#
# Architecture (two-layer dispatch, same as kube-proxy):
#   Table: kube-ovn
#   ├── Base chain: prerouting (type nat hook prerouting priority -150)
#   │   └── Rule: ip daddr . meta l4proto . th dport vmap @service-ips
#   ├── Named vmap: service-ips
#   │   └── Elements: { eip . protocol . port : goto dnat-XXXXX }  (element-level add/delete)
#   └── Per-identity chains: dnat-XXXXX (one per eip:port:protocol)
#       └── Rule: numgen random mod N dnat to ip addr . port map { backends }
#
# Protocols: tcp and udp for now. The transport protocol is just a key field of the service map
# (inet_proto) and the port is read from the transport header (th dport), exactly like kube-proxy's
# nftables proxier, so nothing here is protocol specific -- see the TODO on util.ValidateProtocol.
#
# Atomicity: all operations use `nft -f` (single netlink batch transaction).
# When backends change, only the per-identity chain is flushed + rebuilt.
# The vmap element is stable (only added/removed when an identity is created/destroyed).
#
# Naming conventions:
#   Shell variables: UPPER_CASE
#   nft object names: lower_case (Linux/nftables convention, case-sensitive)

NFT_SERVICES_MAP="service-ips"
# WARNING: this base chain is owned exclusively by the share-dnat feature. add_nft_dnat_map
# flushes it on every add/update and re-adds its single vmap dispatch rule, so any other rule
# injected into this chain would be silently wiped. Do NOT reuse NFT_PREROUTING_CHAIN for other
# components; add a separate chain (or a different priority hook) if new prerouting rules are needed.
NFT_PREROUTING_CHAIN="prerouting"
# Legacy chains of the per-identity lanVIP hairpin SNAT. These VIPs carry no FIP, so they are
# served by the lanIP fallback in HAIRPIN_SNAT now. Nothing creates these chains any more; the
# names survive only so ensure_hairpin_snat can remove the ones an older version left behind.
NFT_LEGACY_POSTROUTING_CHAIN="postrouting"
NFT_LEGACY_LANVIP_SNAT_CHAIN="lanvip-snat"

# Generate a per-identity chain name from eip:port:protocol.
# Uses md5 hash prefix for uniqueness (same idea as kube-proxy's hashAndTruncate).
# Tradeoff: only the first 12 hex chars (48 bits) of the md5 are used. Collision probability
# is negligible for the number of identities on a single gateway; a collision would make two
# identities share (and mutually flush) the same per-identity chain. Widen the prefix if the
# per-gateway identity count ever grows large enough for this to matter.
function nft_identity_chain_name() {
    local eip=$1 dport=$2 protocol=$3
    local hash
    hash=$(echo -n "${eip}:${dport}:${protocol}" | md5sum | cut -c1-12)
    echo "dnat-${hash}"
}

# Execute an atomic nft transaction. All arguments are nft commands (one per arg).
# Submitted as a single netlink batch via `nft -f`.
# Returns 0 on success, non-zero on failure.
function nft_transaction() {
    printf '%s\n' "$@" | nft -f -
}

# Same as nft_transaction but ignores errors (for idempotent cleanup).
function nft_transaction_ignore_errors() {
    printf '%s\n' "$@" | nft -f - 2>/dev/null || true
}

# Compute the identity hash (md5 prefix of eip:dport:protocol). This is the suffix used by
# the per-identity chain name (dnat-<idhash>) and the prefix of the per-endpoint affinity
# objects (ep-<idhash>-<bkhash>, aff-<idhash>-<bkhash>), which lets us enumerate and clean up
# only the affinity objects that belong to one identity.
function nft_identity_hash() {
    local eip=$1 dport=$2 protocol=$3
    echo -n "${eip}:${dport}:${protocol}" | md5sum | cut -c1-12
}

# Compute the per-endpoint hash (md5 prefix of ip:port). Combined with the identity hash it
# yields a stable per-backend name, so affinity state for a surviving backend is preserved
# when other backends are added or removed (kube-proxy names endpoint objects by endpoint,
# not by index, for the same reason). 16 hex chars (64 bits) keeps collisions negligible even
# for identities with thousands of backends, while still staying well under nft name limits.
function nft_backend_hash() {
    local ip=$1 port=$2
    echo -n "${ip}:${port}" | md5sum | cut -c1-16
}

# Remove per-endpoint affinity chains/sets of one identity that are no longer wanted.
# Args: idhash, keep (space-separated list of backend hashes to keep; empty removes all).
# Stale endpoint chains are unreferenced once the identity chain has been rebuilt, so they
# are safe to flush+delete here; all operations are best-effort (idempotent cleanup).
function cleanup_nft_affinity_objects() {
    local idhash=$1 keep=$2
    local obj bk

    # nft 1.0.x does not support `list chains ip <table>` or `list sets ip <table>`.
    # Enumerate the table once and select only objects owned by this identity.
    local table_dump
    table_dump=$(nft list table ip "$NFT_TABLE" 2>/dev/null || true)

    for obj in $(printf '%s\n' "$table_dump" | grep -oE "chain ep-${idhash}-[0-9a-f]+" | awk '{print $2}'); do
        bk=${obj#ep-${idhash}-}
        if ! printf ' %s ' $keep | grep -q " ${bk} "; then
            nft_transaction_ignore_errors \
                "flush chain ip $NFT_TABLE $obj" \
                "delete chain ip $NFT_TABLE $obj"
        fi
    done

    for obj in $(printf '%s\n' "$table_dump" | grep -oE "set aff-${idhash}-[0-9a-f]+" | awk '{print $2}'); do
        bk=${obj#aff-${idhash}-}
        if ! printf ' %s ' $keep | grep -q " ${bk} "; then
            nft_transaction_ignore_errors "delete set ip $NFT_TABLE $obj"
        fi
    done
}

function add_nft_dnat_map() {
    # Add or update share-type DNAT backends for a given identity.
    # Uses atomic nft transaction: ensure infrastructure + flush per-identity chain + re-add rule.
    # All nft add operations are idempotent (no-op if already exists).
    # Format: eip,dport,protocol,affinity,timeout,ip1:port1@ip2:port2@ip3:port3
    #   affinity: "none" (stateless numgen-random map) or "clientip" (per-backend affinity sets)
    #   timeout:  client-IP sticky window in seconds (only used when affinity=clientip)
    # Legacy format (eip,dport,protocol,backends) is still accepted for compatibility with an
    # older controller during a rolling upgrade; it is treated as affinity=none.
    # Backends are '@'-separated (not ';') because the rule is passed as a single argument
    # through pod-exec into a shell context, where ';' would act as a command separator.
    check_inited
    for rule in "$@"
    do
        # Detect the format by field count (backends never contain ',', they use '@'):
        # 4 fields = legacy (no affinity), 6 fields = new (affinity + timeout).
        local nfields affinity timeout
        nfields=$(awk -F',' '{print NF}' <<< "$rule")
        if [ "$nfields" -eq 4 ]; then
            IFS=',' read -r eip dport protocol backends <<< "$rule"
            affinity="none"
            timeout="0"
        elif [ "$nfields" -eq 6 ]; then
            IFS=',' read -r eip dport protocol affinity timeout backends <<< "$rule"
        else
            echo "Error: invalid nft-dnat-map rule (expected 4 or 6 fields): $rule"
            exit 1
        fi

        if [ -z "$eip" ] || [ -z "$dport" ] || [ -z "$protocol" ] || [ -z "$affinity" ] || [ -z "$backends" ]; then
            echo "Error: invalid nft-dnat-map rule: $rule"
            exit 1
        fi

        # Defense-in-depth format validation: the controller and webhook already validate
        # these fields, but the shell must not blindly interpolate values into the nft
        # transaction if an upstream check is ever bypassed (manual call / future call site).
        if ! [[ "$eip" =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}$ ]]; then
            echo "Error: invalid eip in nft-dnat-map rule: $eip"
            exit 1
        fi
        if ! [[ "$dport" =~ ^[0-9]+$ ]] || [ "$dport" -lt 1 ] || [ "$dport" -gt 65535 ]; then
            echo "Error: invalid external port in nft-dnat-map rule: $dport"
            exit 1
        fi
        protocol=$(echo "$protocol" | tr '[:upper:]' '[:lower:]')
        case "$protocol" in
            tcp|udp) ;;
            *)
                echo "Error: invalid protocol in nft-dnat-map rule: $protocol"
                exit 1
                ;;
        esac
        if [ "$affinity" != "none" ] && [ "$affinity" != "clientip" ]; then
            echo "Error: invalid affinity in nft-dnat-map rule: $affinity"
            exit 1
        fi
        if [ "$affinity" = "clientip" ]; then
            if ! [[ "$timeout" =~ ^[0-9]+$ ]] || [ "$timeout" -lt 1 ] || [ "$timeout" -gt 86400 ]; then
                echo "Error: invalid affinity timeout in nft-dnat-map rule: $timeout"
                exit 1
            fi
        fi

        # Parse backends and count them
        IFS='@' read -ra backend_list <<< "$backends"
        local count=${#backend_list[@]}

        if [ "$count" -eq 0 ]; then
            echo "Error: no backends specified in rule: $rule"
            exit 1
        fi

        # Map protocol name to nft inet_proto keyword (already normalized above)
        local nft_proto
        nft_proto=$protocol

        # Determine per-identity chain name and identity hash.
        # Both are computed from the protocol as the controller sent it, exactly as before (the
        # protocol is normalized to lower case earlier, for the whitelist above). A rule that
        # somehow carried an upper case protocol would previously hash differently than today, so
        # its old per-identity chain would be orphaned instead of reused; the webhook only accepts
        # the lower case names, so this is a note rather than a live concern.
        local identity_chain idhash
        identity_chain=$(nft_identity_chain_name "$eip" "$dport" "$protocol")
        idhash=$(nft_identity_hash "$eip" "$dport" "$protocol")

        # Validate backends up front (shared by both affinity modes)
        local i ip port
        for i in "${!backend_list[@]}"; do
            IFS=':' read -r ip port <<< "${backend_list[$i]}"
            if ! [[ "$ip" =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}$ ]]; then
                echo "Error: invalid backend ip in nft-dnat-map rule: $ip"
                exit 1
            fi
            if ! [[ "$port" =~ ^[0-9]+$ ]] || [ "$port" -lt 1 ] || [ "$port" -gt 65535 ]; then
                echo "Error: invalid backend port in nft-dnat-map rule: $port"
                exit 1
            fi
        done

        # Common infrastructure commands: table + service vmap keep a constant spec and stay
        # idempotent repeats; chains/sets are only created when missing because `add chain` on
        # an existing chain fails with EEXIST on stricter nftables builds and rolls back the
        # whole batch (an existing chain still gets flushed/rebuilt below, so set rebuilds
        # stay complete). The base chain is share-dnat-exclusive; flushing it wipes any other
        # rule in it (see NFT_PREROUTING_CHAIN).
        local -a cmds=(
            "add table ip $NFT_TABLE"
            "add map ip $NFT_TABLE $NFT_SERVICES_MAP { type ipv4_addr . inet_proto . inet_service : verdict ; }"
        )
        if ! nft list chain ip "$NFT_TABLE" "$NFT_PREROUTING_CHAIN" >/dev/null 2>&1; then
            cmds+=("add chain ip $NFT_TABLE $NFT_PREROUTING_CHAIN { type nat hook prerouting priority -150 ; }")
        fi
        cmds+=(
            "flush chain ip $NFT_TABLE $NFT_PREROUTING_CHAIN"
            "add rule ip $NFT_TABLE $NFT_PREROUTING_CHAIN ip daddr . meta l4proto . th dport vmap @$NFT_SERVICES_MAP"
        )
        if ! nft list chain ip "$NFT_TABLE" "$identity_chain" >/dev/null 2>&1; then
            cmds+=("add chain ip $NFT_TABLE $identity_chain")
        fi

        local keep_bkhashes=""

        if [ "$affinity" = "clientip" ]; then
            # Client-IP session affinity (kube-proxy nftables pattern):
            #   per-backend chain ep-<idhash>-<bkhash>:
            #       update @aff-<idhash>-<bkhash> { ip saddr }   # record/refresh source IP
            #       meta l4proto <proto> dnat to <ip>:<port>
            #   identity chain:
            #       ip saddr @aff-<...> goto ep-<...>            # pin known clients
            #       numgen random mod N vmap { i : goto ep-<...> }  # random for new clients
            # `add set`/`add chain` are idempotent, so surviving backends keep their affinity
            # state across backend changes; stale backends are cleaned up afterwards.
            local bkhash ep_chain aff_set
            local vmap_entries=""
            local -a ep_chains=()
            local -a bkhashes=()
            for i in "${!backend_list[@]}"; do
                IFS=':' read -r ip port <<< "${backend_list[$i]}"
                bkhash=$(nft_backend_hash "$ip" "$port")
                ep_chain="ep-${idhash}-${bkhash}"
                aff_set="aff-${idhash}-${bkhash}"
                ep_chains[$i]="$ep_chain"
                bkhashes[$i]="$bkhash"
                keep_bkhashes="$keep_bkhashes $bkhash"

                # create-only-when-missing (same EEXIST reasoning as above); an existing set
                # keeps its affinity state for surviving clients when the chain is flushed
                if ! nft list set ip "$NFT_TABLE" "$aff_set" >/dev/null 2>&1; then
                    cmds+=("add set ip $NFT_TABLE $aff_set { type ipv4_addr ; flags dynamic,timeout ; timeout ${timeout}s ; }")
                fi
                if ! nft list chain ip "$NFT_TABLE" "$ep_chain" >/dev/null 2>&1; then
                    cmds+=("add chain ip $NFT_TABLE $ep_chain")
                fi
                cmds+=("flush chain ip $NFT_TABLE $ep_chain")
                cmds+=("add rule ip $NFT_TABLE $ep_chain update @$aff_set { ip saddr }")
                cmds+=("add rule ip $NFT_TABLE $ep_chain meta l4proto $nft_proto dnat to ${ip}:${port}")
            done

            cmds+=("flush chain ip $NFT_TABLE $identity_chain")
            for i in "${!backend_list[@]}"; do
                cmds+=("add rule ip $NFT_TABLE $identity_chain ip saddr @aff-${idhash}-${bkhashes[$i]} goto ${ep_chains[$i]}")
                if [ -n "$vmap_entries" ]; then
                    vmap_entries="$vmap_entries, "
                fi
                vmap_entries="$vmap_entries$i : goto ${ep_chains[$i]}"
            done
            cmds+=("add rule ip $NFT_TABLE $identity_chain numgen random mod $count vmap { $vmap_entries }")
        else
            # Stateless: single per-identity rule with a numgen random dnat map.
            # (the `meta l4proto $nft_proto` match is technically redundant here, since a packet
            #  only reaches this chain via the vmap key that already selects by protocol; it is
            #  kept for parity with kube-proxy's per-service dnat rule and as an explicit guard)
            local map_entries=""
            for i in "${!backend_list[@]}"; do
                IFS=':' read -r ip port <<< "${backend_list[$i]}"
                if [ -n "$map_entries" ]; then
                    map_entries="$map_entries, "
                fi
                map_entries="$map_entries$i : $ip . $port"
            done
            cmds+=("flush chain ip $NFT_TABLE $identity_chain")
            cmds+=("add rule ip $NFT_TABLE $identity_chain meta l4proto $nft_proto dnat ip addr . port to numgen random mod $count map { $map_entries }")
        fi

        cmds+=("add element ip $NFT_TABLE $NFT_SERVICES_MAP { $eip . $nft_proto . $dport : goto $identity_chain }")

        if ! nft_transaction "${cmds[@]}"; then
            echo "Error: failed to update nft share dnat for $eip:$dport ($protocol)"
            exit 1
        fi

        # Remove affinity chains/sets for backends that no longer exist (or all of them when
        # affinity is disabled). Stale endpoint chains are unreferenced after the rebuild above.
        cleanup_nft_affinity_objects "$idhash" "$keep_bkhashes"

        echo "Updated nft share dnat: $eip:$dport ($protocol, affinity=$affinity) -> $backends (chain=$identity_chain)"
    done
}

function del_nft_dnat_map() {
    # Delete a share-type DNAT identity entirely.
    # Removes vmap element + flushes and deletes per-identity chain.
    # Format: eip,dport,protocol
    check_inited

    # Check if table exists (global precondition): if absent there is nothing to delete
    # for any rule, so return early. Kept outside the loop so a missing table does not
    # silently skip the remaining rules in a batch call.
    if ! nft list table ip $NFT_TABLE >/dev/null 2>&1; then
        echo "NFT table $NFT_TABLE does not exist, nothing to delete"
        return 0
    fi

    for rule in "$@"
    do
        IFS=',' read -r eip dport protocol <<< "$rule"

        if [ -z "$eip" ] || [ -z "$dport" ] || [ -z "$protocol" ]; then
            echo "Error: invalid nft-dnat-map identity: $rule"
            exit 1
        fi

        # Defense-in-depth format validation, matching add_nft_dnat_map: the shell must not
        # blindly interpolate values into nft delete element / conntrack if an upstream check
        # is ever bypassed (manual call / future call site).
        if ! [[ "$eip" =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}$ ]]; then
            echo "Error: invalid eip in nft-dnat-map identity: $eip"
            exit 1
        fi
        if ! [[ "$dport" =~ ^[0-9]+$ ]] || [ "$dport" -lt 1 ] || [ "$dport" -gt 65535 ]; then
            echo "Error: invalid external port in nft-dnat-map identity: $dport"
            exit 1
        fi
        protocol=$(echo "$protocol" | tr '[:upper:]' '[:lower:]')
        case "$protocol" in
            tcp|udp) ;;
            *)
                echo "Error: invalid protocol in nft-dnat-map identity: $protocol"
                exit 1
                ;;
        esac

        local identity_chain nft_proto idhash
        nft_proto=$protocol
        identity_chain=$(nft_identity_chain_name "$eip" "$dport" "$protocol")
        idhash=$(nft_identity_hash "$eip" "$dport" "$protocol")

        # Delete vmap element and per-identity chain.
        # These are separate operations because nft -f is transactional (all-or-nothing):
        # if the element doesn't exist, a single transaction would roll back and
        # leave the chain behind. By splitting, each step is independently idempotent.
        nft delete element ip $NFT_TABLE $NFT_SERVICES_MAP "{ $eip . $nft_proto . $dport }" 2>/dev/null || true
        nft_transaction_ignore_errors \
            "flush chain ip $NFT_TABLE $identity_chain" \
            "delete chain ip $NFT_TABLE $identity_chain"

        # Remove any per-backend client-IP affinity chains/sets belonging to this identity.
        cleanup_nft_affinity_objects "$idhash" ""

        # Clean up conntrack entries for this identity
        conntrack -D -d "$eip" -p "$nft_proto" --dport "$dport" 2>/dev/null || true

        echo "Deleted nft share dnat: $eip:$dport ($protocol) (chain=$identity_chain)"
    done
}


function sync_nft_lanvip() {
    # Reconcile the lanIP-as-Service-VIP partition of the share-DNAT data plane to exactly the
    # given complete identity set. Rules use the nft-dnat-map-add format (vip,port,protocol[,
    # affinity,timeout],backends); the controller derives them from the Services bound to this
    # gateway, with the gateway's lanIP as the VIP. Zero rules is a valid desired state: it
    # wipes the partition (feature disabled or no candidate Service). The partition is defined
    # by the VIP: only data-plane objects keyed by the gateway's own VPC address (or by a vip
    # named in the desired set) are touched; EIP/ClusterIP identities are never removed here.
    #
    # The DNAT maps live in the nft kube-ovn table; these VIPs carry no EIP, so their hairpin
    # SNAT is the lanIP fallback in HAIRPIN_SNAT, which is off unless the gateway asks for it
    # (see ensure_hairpin_snat).
    check_inited

    local local_ip
    local_ip=$(local_vpc_ipv4) || exit 1

    # Validate and parse every rule up front (defense in depth, same policy as add_nft_dnat_map).
    local rule nfields eip dport protocol affinity timeout backends bip bport bk i
    local -a r_vip=() r_port=() r_proto=() r_aff=() r_bk=()
    for rule in "$@"; do
        nfields=$(awk -F',' '{print NF}' <<< "$rule")
        if [ "$nfields" -eq 4 ]; then
            IFS=',' read -r eip dport protocol backends <<< "$rule"
            affinity="none"
            timeout="0"
        elif [ "$nfields" -eq 6 ]; then
            IFS=',' read -r eip dport protocol affinity timeout backends <<< "$rule"
        else
            echo "Error: invalid nft-lanvip rule (expected 4 or 6 fields): $rule"
            exit 1
        fi
        if [ -z "$eip" ] || [ -z "$dport" ] || [ -z "$protocol" ] || [ -z "$affinity" ] || [ -z "$backends" ]; then
            echo "Error: invalid nft-lanvip rule: $rule"
            exit 1
        fi
        if ! [[ "$eip" =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}$ ]]; then
            echo "Error: invalid vip in nft-lanvip rule: $eip"
            exit 1
        fi
        if ! [[ "$dport" =~ ^[0-9]+$ ]] || [ "$dport" -lt 1 ] || [ "$dport" -gt 65535 ]; then
            echo "Error: invalid external port in nft-lanvip rule: $dport"
            exit 1
        fi
        protocol=$(echo "$protocol" | tr '[:upper:]' '[:lower:]')
        case "$protocol" in
            tcp|udp) ;;
            *)
                echo "Error: invalid protocol in nft-lanvip rule: $protocol"
                exit 1
                ;;
        esac
        if [ "$affinity" != "none" ] && [ "$affinity" != "clientip" ]; then
            echo "Error: invalid affinity in nft-lanvip rule: $affinity"
            exit 1
        fi
        if [ "$affinity" = "clientip" ]; then
            if ! [[ "$timeout" =~ ^[0-9]+$ ]] || [ "$timeout" -lt 1 ] || [ "$timeout" -gt 86400 ]; then
                echo "Error: invalid affinity timeout in nft-lanvip rule: $timeout"
                exit 1
            fi
        fi
        IFS='@' read -ra _lanvip_bks <<< "$backends"
        for bk in "${_lanvip_bks[@]}"; do
            IFS=':' read -r bip bport <<< "$bk"
            if ! [[ "$bip" =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}$ ]]; then
                echo "Error: invalid backend ip in nft-lanvip rule: $bip"
                exit 1
            fi
            if ! [[ "$bport" =~ ^[0-9]+$ ]] || [ "$bport" -lt 1 ] || [ "$bport" -gt 65535 ]; then
                echo "Error: invalid backend port in nft-lanvip rule: $bport"
                exit 1
            fi
        done
        r_vip+=("$eip")
        r_port+=("$dport")
        r_proto+=("$protocol")
        r_aff+=("$affinity")
        r_bk+=("$backends")
    done
    local want_count=${#r_vip[@]}

    if ! nft list table ip "$NFT_TABLE" >/dev/null 2>&1; then
        if [ "$want_count" -eq 0 ]; then
            echo "NFT table $NFT_TABLE does not exist, nothing to sync"
            return 0
        fi
    fi

    # Drop stale partition identities: vmap elements whose address is the gateway's own VPC
    # address (or any vip the desired set names) and whose (vip, proto, port) is not wanted.
    if nft list table ip "$NFT_TABLE" >/dev/null 2>&1; then
        local map_dump el e_vip e_proto e_port wanted vip_scoped
        map_dump=$(nft list map ip "$NFT_TABLE" "$NFT_SERVICES_MAP" 2>/dev/null || true)
        while IFS= read -r el; do
            [ -z "$el" ] && continue
            e_vip=$(awk '{print $1}' <<< "$el")
            e_proto=$(awk '{print $3}' <<< "$el")
            e_port=$(awk '{print $5}' <<< "$el")
            wanted=false
            vip_scoped=false
            for ((i=0; i<want_count; i++)); do
                if [ "$e_vip" = "${r_vip[$i]}" ] && [ "$e_proto" = "${r_proto[$i]}" ] && [ "$e_port" = "${r_port[$i]}" ]; then
                    wanted=true
                fi
                if [ "$e_vip" = "${r_vip[$i]}" ]; then
                    vip_scoped=true
                fi
            done
            if [ "$wanted" = true ]; then
                continue
            fi
            # The partition is scoped to the instance's own VPC address (spec.lanIp), so
            # teardown also depends on local_vpc_ipv4 succeeding. Under HA the per-replica
            # partitions must be keyed by their own VPC addresses, and a replica whose address
            # lookup fails must skip the wipe rather than strand it.
            if [ "$e_vip" = "$local_ip" ] || [ "$vip_scoped" = true ]; then
                del_nft_dnat_map "$e_vip,$e_port,$e_proto"
            fi
        done <<< "$(printf '%s\n' "$map_dump" | grep -oE '[0-9]{1,3}(\.[0-9]{1,3}){3} \. (tcp|udp) \. [0-9]+ : goto dnat-[0-9a-f]+' || true)"
    fi

    # Program the desired identities (per-identity full rewrite, idempotent).
    if [ "$want_count" -gt 0 ]; then
        add_nft_dnat_map "$@"
    fi

    # Drop dnat-* chains no map element references any more (stale or crash-orphaned ones).
    # Affinity chains/sets of the removed identities go with them.
    if nft list table ip "$NFT_TABLE" >/dev/null 2>&1; then
        local table_dump referenced cname
        table_dump=$(nft list table ip "$NFT_TABLE" 2>/dev/null || true)
        referenced=$(printf '%s\n' "$table_dump" | grep -oE 'goto dnat-[0-9a-f]{12}' | awk '{print $2}' | sort -u || true)
        for cname in $(printf '%s\n' "$table_dump" | grep -oE 'chain dnat-[0-9a-f]{12}' | awk '{print $2}' | sort -u); do
            if ! printf '%s\n' "$referenced" | grep -qxF "$cname"; then
                nft_transaction_ignore_errors \
                    "flush chain ip $NFT_TABLE $cname" \
                    "delete chain ip $NFT_TABLE $cname"
                cleanup_nft_affinity_objects "${cname#dnat-}" ""
            fi
        done
    fi

    # These VIPs carry no EIP, so their hairpin SNAT is the lanIP fallback in HAIRPIN_SNAT,
    # which matches any DNAT'd flow going back to the VPC and is off unless the gateway asks for
    # it (see ensure_hairpin_snat). Either way this feature needs no SNAT rules of its own.

    echo "Synced nft lanVIP identities: $want_count (instance vpc address $local_ip)"
}

# Escape dots for grep regex matching (e.g., "192.168.1.1/32" -> "192\.168\.1\.1/32")
function escape_for_regex() {
    echo "$1" | sed 's/\./\\./g'
}

# Convert burst value (in MB, may be decimal like 1.5) to bytes for tc command
# tc has issues parsing decimal values with unit suffixes (e.g., "1.5m" for cburst)
# By converting to bytes (integer), we avoid these parsing issues
# Args: burst_mb (value in megabytes, can be decimal)
# Returns: burst in bytes (integer)
function burst_mb_to_bytes() {
    local burst_mb=$1
    # Convert MB to bytes: multiply by 1048576 (1024*1024)
    # Use awk for floating point arithmetic
    local burst_bytes
    burst_bytes=$(awk "BEGIN {printf \"%.0f\", $burst_mb * 1048576}")
    echo "$burst_bytes"
}

# ============================================================================
# QoS Debugging and Verification Functions
# ============================================================================

# Log debug message only if QOS_DEBUG is enabled
# Args: message
function qos_debug() {
    [ "$QOS_DEBUG" = "true" ] || return 0
    echo "DEBUG: $*" >&2
}

# Dump all tc QoS rules on a device for debugging
# Args: dev (device name), label (optional description)
# Only outputs when QOS_DEBUG=true
function dump_tc_qos_rules() {
    [ "$QOS_DEBUG" != "true" ] && return 0
    local dev=$1
    local label=${2:-""}
    echo "=== TC QoS Dump: $dev ${label:+($label)} ===" >&2
    echo "--- Qdisc ---" >&2
    tc qdisc show dev "$dev" 2>/dev/null || echo "(no qdisc)" >&2
    echo "--- Classes ---" >&2
    tc class show dev "$dev" 2>/dev/null || echo "(no classes)" >&2
    echo "--- Filters (with IP) ---" >&2
    tc -p filter show dev "$dev" parent 1: 2>/dev/null || echo "(no filters)" >&2
    echo "=== End of TC QoS Dump ===" >&2
}

# Verify a tc class exists with expected rate
# Args: dev, classid_hex (e.g., "0x4586"), expected_rate (e.g., "0.5" or "10")
# Returns: 0 if verified, 1 if failed
# Only outputs debug info when QOS_DEBUG=true
function verify_tc_class_exists() {
    local dev=$1
    local classid_hex=$2
    local expected_rate=$3

    local class_output
    class_output=$(tc class show dev "$dev" classid "1:$classid_hex" 2>/dev/null)

    if [ -z "$class_output" ]; then
        echo "ERROR: Class 1:$classid_hex not found on $dev" >&2
        return 1
    fi

    # Check if rate matches (tc shows rate in various formats)
    # tc may display rates as: "10Mbit", "0.5Mbit", "500Kbit", etc.
    # Convert expected_rate to Kbit for comparison: 0.5 Mbit = 500 Kbit
    local expected_kbit
    expected_kbit=$(awk "BEGIN {printf \"%.0f\", $expected_rate * 1000}")
    if echo "$class_output" | grep -qiE "rate ${expected_rate}[Mm]bit|rate ${expected_kbit}[Kk]bit"; then
        qos_debug "Verified class 1:$classid_hex exists with rate ~${expected_rate}Mbit on $dev"
        return 0
    else
        qos_debug "Class 1:$classid_hex exists but rate may not match expected ${expected_rate}Mbit"
        qos_debug "Actual class output: $class_output"
        return 0  # Still return success as class exists
    fi
}

# Verify a tc filter exists for a specific IP
# Args: dev, ip (e.g., "192.168.1.1"), match_direction (src/dst)
# Returns: 0 if found, 1 if not found
# Only outputs debug info when QOS_DEBUG=true
function verify_tc_filter_exists() {
    local dev=$1
    local ip=$2
    local match_direction=$3

    local ip_escaped
    ip_escaped=$(escape_for_regex "$ip/32")

    local filter_output
    filter_output=$(tc -p filter show dev "$dev" parent 1: 2>/dev/null)

    if echo "$filter_output" | grep -qiE "match ip $match_direction $ip_escaped"; then
        qos_debug "Verified filter for $ip ($match_direction) exists on $dev"
        return 0
    else
        echo "ERROR: Filter for $ip ($match_direction) NOT found on $dev" >&2
        return 1
    fi
}

# ============================================================================
# End of QoS Debugging and Verification Functions
# ============================================================================

# Generate a unique classid from IP address for HTB class
# Uses all 4 octets with weighted sum to minimize collision probability
# Range: 0x1-0x7ffe (1-32766). The shared default class 1:9999 is
# hexadecimal 0x9999, so it is outside this range.
# Note: Same IP will always produce same classid (deterministic)
# Collision probability is low for typical deployments (<100 EIPs)
#
# IMPORTANT: Returns classid WITH 0x prefix (e.g., "0x4586")
# - tc commands accept 0x prefix: tc class add ... classid 1:0x4586
# - tc filter show outputs WITHOUT prefix: flowid 1:4586
# - When grep'ing tc output, strip 0x prefix first: ${classid#0x}
function ip_to_classid() {
    local ip=$1
    # Validate IP format to prevent command injection in arithmetic expansion
    if ! [[ "$ip" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
        echo "WARNING: Invalid IP format '$ip' passed to ip_to_classid. Using default classid 0x1." >&2
        echo "0x1"  # Default classid for invalid IP
        return
    fi
    IFS='.' read -r -a octets <<< "$ip"
    # Weighted hash using prime multipliers for better distribution
    # Formula ensures different IPs get different classids in most cases
    local hash=$(( (octets[0] * 251 + octets[1] * 241 + octets[2] * 239 + octets[3] * 233) % 32766 ))
    # classid range: 0x1-0x7ffe (add 1 to avoid 0)
    printf "0x%x" $((hash + 1))
}

# Find an available classid, handling collision with different IP
# Args: dev, initial_classid (hex format), target_ip (the IP we want to assign this classid to), match_direction (src/dst)
# Returns: available classid in hex format (may be same as initial if no collision or collision with same IP)
function find_available_classid() {
    local dev=$1
    local classid_hex=$2
    local target_ip=$3
    local match_direction=$4

    # Convert hex to decimal for arithmetic
    local classid=$((classid_hex))
    # tc filter show outputs classid WITHOUT 0x prefix (e.g., "flowid 1:4586")
    # Strip 0x prefix for grep matching
    local classid_no_prefix=${classid_hex#0x}

    local filter_output
    filter_output=$(tc -p filter show dev "$dev" parent 1: 2>/dev/null)
    local class_pattern="flowid 1:$classid_no_prefix([^0-9a-fA-F]|$)"

    if echo "$filter_output" | grep -qE "$class_pattern"; then
        local target_ip_escaped
        target_ip_escaped=$(escape_for_regex "$target_ip/32")
        if echo "$filter_output" | awk -v class_pattern="$class_pattern" -v match_pattern="match ip $match_direction $target_ip_escaped([^0-9./]|$)" '
            /flowid/ { owns_class = $0 ~ class_pattern }
            tolower($0) ~ tolower(match_pattern) && owns_class { found = 1 }
            END { exit !found }
        '; then
            printf "0x%x" $classid
            return
        fi

        # Collision with different IP - find alternative classid.
        # Ten deterministic probes bound the script latency; widen this to a
        # preloaded full-range scan only if real gateways exhaust the chain.
        local attempts=0
        while [ $attempts -lt 10 ]; do
            classid=$((classid + 3571))  # Use prime offset for better distribution
            if [ $classid -gt 32766 ]; then
                classid=$((classid - 32766))
            fi
            if [ $classid -lt 1 ]; then
                classid=1
            fi
            local new_classid_hex
            new_classid_hex=$(printf "0x%x" $classid)
            local existing
            existing=$(tc class show dev "$dev" classid 1:$new_classid_hex 2>/dev/null)
            if [ -z "$existing" ]; then
                # Found available classid
                printf "0x%x" $classid
                return
            fi
            attempts=$((attempts + 1))
        done

        echo "ERROR: no available EIP QoS classid for IP '$target_ip' on dev '$dev'" >&2
        return 1
    fi

    printf "0x%x" $classid
}

# Delete existing HTB u32 filter and class
# Args: dev, ip_escaped, match_direction, class_range (eip/natgw), priority (optional)
function delete_htb_filter_and_class() {
    local dev=$1
    local ip_escaped=$2
    local match_direction=$3
    local class_range=$4
    local priority=${5:-}

    qos_debug "delete_htb_filter_and_class called: dev=$dev, ip_escaped=$ip_escaped, match_direction=$match_direction, class_range=$class_range"

    local filter_output
    # -p: use human-readable IP format (192.168.1.1 instead of hex c0a80101)
    if ! filter_output=$(tc -p filter show dev "$dev" parent 1:); then
        echo "ERROR: failed to list QoS filters on $dev" >&2
        return 1
    fi

    qos_debug "filter_output length: ${#filter_output}"

    # Use -i for case-insensitive match (tc output may use "IP" or "ip" depending on version)
    if echo "$filter_output" | grep -qiE "match ip $match_direction $ip_escaped"; then
        qos_debug "Found matching filter for $ip_escaped on $dev"
        # Keep the flowid immediately preceding the matching IP line. A fixed number
        # of preceding lines is unsafe when multiple filters share the same priority.
        local match_pattern="match ip $match_direction $ip_escaped([^0-9./]|$)"
        local class_pattern
        case "$class_range" in
            # EIP classes are 0x1-0x7ffe, NatGw classes 0x8000-0xfeff. tc prints classids without
            # leading zeros, so an EIP class can start with [89a-f] (e.g. 1:ab8): match the EIP
            # range by digit count, not by its first hex digit.
            eip) class_pattern='flowid 1:([0-9a-fA-F]|[0-9a-fA-F][0-9a-fA-F]|[0-9a-fA-F][0-9a-fA-F][0-9a-fA-F]|[0-7][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F])([^0-9a-fA-F]|$)' ;;
            natgw) class_pattern='flowid 1:[89a-fA-F][0-9a-fA-F][0-9a-fA-F][0-9a-fA-F]([^0-9a-fA-F]|$)' ;;
            *) echo "ERROR: unknown QoS class range '$class_range'" >&2; return 1 ;;
        esac
        local flowid_line
        flowid_line=$(echo "$filter_output" | awk -v pattern="$match_pattern" -v class_pattern="$class_pattern" -v priority="$priority" '
            /flowid/ {
                priority_pattern = "pref " priority "([^0-9]|$)"
                flowid = ($0 ~ class_pattern && (priority == "" || $0 ~ priority_pattern)) ? $0 : ""
            }
            tolower($0) ~ tolower(pattern) && flowid != "" { print flowid; exit }
        ')
        qos_debug "flowid_line: $flowid_line"
        # tc rewrites some requested priorities before storing them (a configured
        # priority 0 is stored as 49152), so a filter written before this
        # constraint may carry no pref matching the rule. Such a filter is only
        # accepted when it is the sole candidate for this identity, so a filter
        # belonging to a different rule is never picked up by accident.
        if [ -z "$flowid_line" ] && [ -n "$priority" ]; then
            local candidates
            candidates=$(echo "$filter_output" | awk -v pattern="$match_pattern" -v class_pattern="$class_pattern" '
                /flowid/ { flowid = ($0 ~ class_pattern) ? $0 : "" }
                tolower($0) ~ tolower(pattern) && flowid != "" { print flowid }
            ')
            if [ "$(printf '%s\n' "$candidates" | grep -c .)" -eq 1 ]; then
                flowid_line=$candidates
                qos_debug "Single filter matches this identity without a matching pref: $flowid_line"
            fi
        fi
        [ -n "$flowid_line" ] || return 0
        local old_handle old_prio old_classid
        old_handle=$(echo "$flowid_line" | grep -oE 'fh [0-9a-f:]+' | awk '{print $2}')
        old_prio=$(echo "$flowid_line" | grep -oE 'pref [0-9]+' | awk '{print $2}')
        # tc filter show outputs classid WITHOUT 0x prefix (e.g., "flowid 1:4586")
        # Add 0x prefix so tc class del interprets it as hex (tc accepts 0x prefix)
        old_classid=$(echo "$flowid_line" | grep -oE 'flowid 1:[0-9a-fA-F]+' | sed 's/flowid 1:/0x/')
        qos_debug "Extracted - old_handle=$old_handle, old_prio=$old_prio, old_classid=$old_classid"
        if [ -z "$old_handle" ] || [ -z "$old_prio" ] || [ -z "$old_classid" ]; then
            echo "ERROR: failed to parse QoS filter identity for $ip_escaped on $dev" >&2
            return 1
        fi
        qos_debug "Deleting filter: tc filter del dev $dev parent 1: prio $old_prio handle $old_handle u32"
        if ! tc filter del dev "$dev" parent 1: prio "$old_prio" handle "$old_handle" u32; then
            echo "ERROR: failed to delete QoS filter for $ip_escaped on $dev" >&2
            return 1
        fi
        qos_debug "Deleting class: tc class del dev $dev classid 1:$old_classid"
        if ! tc class del dev "$dev" classid 1:"$old_classid" 2>/dev/null; then
            echo "WARNING: failed to delete orphan QoS class 1:$old_classid on $dev" >&2
        fi

    else
        qos_debug "No matching filter found for pattern 'match ip $match_direction $ip_escaped' on $dev"
    fi
}

# Delete existing HTB matchall filter and class by its fixed target classid.
# Args:
#   dev: network device name
#   target_classid: classid of the matchall rule to delete
#
# Note: tc requires filter to be deleted BEFORE its associated class can be deleted.
#   This function first deletes the exact filter (if found), then the class.
function delete_htb_matchall_filter_and_class() {
    local dev=$1
    local target_classid=${2:-}
    if [ -z "$target_classid" ]; then
        qos_debug "delete_htb_matchall_filter_and_class called without a target classid on $dev; skipping"
        return
    fi

    local filter_output
    if ! filter_output=$(tc filter show dev "$dev" parent 1:); then
        echo "ERROR: failed to list matchall filters on $dev" >&2
        return 1
    fi

    local target_no_prefix=${target_classid#0x}
    local flowid_line
    # Multiple matchall filters can coexist on the same parent, so only the
    # filter whose flowid is exactly the requested classid may be removed.
    flowid_line=$(echo "$filter_output" | grep -iE "flowid 1:${target_no_prefix}([^0-9a-fA-F]|$)" | head -1)
    qos_debug "delete_htb_matchall_filter_and_class: target=$target_classid, flowid_line=$flowid_line"
    if [ -n "$flowid_line" ]; then
        local old_handle old_prio
        # matchall filter uses "handle 0xNNNN" format, not "fh" like u32 filters
        old_handle=$(echo "$flowid_line" | grep -oE 'handle 0x[0-9a-fA-F]+' | sed 's/handle //')
        old_prio=$(echo "$flowid_line" | grep -oE 'pref [0-9]+' | awk '{print $2}')
        if [ -z "$old_handle" ] || [ -z "$old_prio" ]; then
            echo "ERROR: failed to parse matchall filter identity for class $target_classid on $dev" >&2
            return 1
        fi
        qos_debug "Deleting matchall filter: tc filter del dev $dev parent 1: prio $old_prio handle $old_handle matchall"
        if ! tc filter del dev "$dev" parent 1: prio "$old_prio" handle "$old_handle" matchall; then
            echo "ERROR: failed to delete matchall filter for class $target_classid on $dev" >&2
            return 1
        fi
    fi

    local class_output
    if ! class_output=$(tc class show dev "$dev" classid 1:"$target_classid"); then
        echo "ERROR: failed to list matchall class $target_classid on $dev" >&2
        return 1
    fi
    if [ -n "$class_output" ] && ! tc class del dev "$dev" classid 1:"$target_classid"; then
        echo "ERROR: failed to delete matchall class $target_classid on $dev" >&2
        return 1
    fi
}

# Get or create the IFB device name for a given interface
# IFB (Intermediate Functional Block) allows ingress traffic shaping using HTB
# by redirecting ingress traffic to the IFB device and applying egress shaping there
function get_ifb_device() {
    local dev=$1
    echo "ifb-${dev}"
}

# Setup IFB device for ingress traffic shaping
# This creates the IFB device and sets up the redirect from the physical interface
function setup_ifb_device() {
    local dev=$1
    local ifb_dev
    ifb_dev=$(get_ifb_device "$dev")

    # IFB module should already be loaded during init phase
    # Create IFB device if it doesn't exist
    if ! ip link show "$ifb_dev" >/dev/null 2>&1; then
        if ! ip link add "$ifb_dev" type ifb; then
            >&2 echo "failed to create IFB device $ifb_dev (is IFB kernel module loaded?)"
            exit 1
        fi
    fi

    # Set txqueuelen to 1000 (same as physical interface) to prevent queue overflow
    # Default qlen=32 is too small and causes packet drops during traffic bursts
    # This is critical for ingress QoS to work properly
    ip link set "$ifb_dev" txqueuelen 1000

    # Bring up the IFB device
    if ! ip link set "$ifb_dev" up; then
        >&2 echo "failed to bring up IFB device $ifb_dev"
        exit 1
    fi

    # Setup ingress qdisc on the physical interface to redirect traffic to IFB
    tc qdisc add dev "$dev" ingress 2>/dev/null || true

    # The HTB root and the default class 1:9999 on the IFB device are owned by
    # ensure_qos_root, which every caller runs right after this function.

    # Add redirect action from physical interface ingress to IFB
    # Check if redirect filter already exists
    local existing_redirect
    existing_redirect=$(tc filter show dev "$dev" parent ffff: 2>/dev/null | grep -c "mirred" || true)
    if [ "$existing_redirect" -eq 0 ]; then
        # Redirect all ingress traffic to IFB device
        # Use lowest priority (65535, highest number = lowest priority) so it runs after all other filters
        if ! tc filter add dev "$dev" parent ffff: protocol all prio 65535 u32 match u32 0 0 action mirred egress redirect dev "$ifb_dev"; then
            >&2 echo "failed to add redirect filter from $dev to $ifb_dev"
            exit 1
        fi
    fi

    echo "$ifb_dev"
}

# Reconcile the HTB root qdisc and the default class 1:9999 on a device. Both
# are shared by every QoS rule on that device, so this only ever creates or
# refreshes them and never touches a per-rule class.
# Args: dev
function ensure_qos_root() {
    local dev=$1
    if ! tc qdisc show dev "$dev" | grep -q "htb 1:"; then
        exec_cmd "tc qdisc replace dev $dev root handle 1: htb default 9999"
    fi
    exec_cmd "tc class replace dev $dev parent 1: classid 1:9999 htb rate 10000mbit ceil 10000mbit"
}

# Delete IFB filter and class for a specific IP
# Args: ifb_dev, ip_escaped (regex-escaped IP/32), match_direction (src/dst)
function delete_ifb_filter_and_class() {
    local ifb_dev=$1
    local ip_escaped=$2
    local match_direction=$3

    # Reuse the HTB deletion logic since IFB uses HTB.
    delete_htb_filter_and_class "$ifb_dev" "$ip_escaped" "$match_direction" eip
}

# EIP-level ingress QoS using IFB + HTB (TCP-friendly, queues instead of drops)
# Caller: controller via execNatGwRules(gwPod, natGwEipIngressQoSAdd, rules)
# Flow: external --> $EXTERNAL_INTERFACE --> ingress redirect --> IFB --> HTB class --> internal
#
# Parameter count: 4 fields (comma-separated)
# Format: "ip,priority,rate,burst"
#
# Field definitions:
#   arr[0] ip       - pure IPv4 address without CIDR suffix (e.g., "192.168.1.1")
#   arr[1] priority - filter priority (lower = higher precedence)
#   arr[2] rate     - rate limit in Mbit/s (supports decimals, e.g., "1.5")
#   arr[3] burst    - burst size in MB (supports decimals, e.g., "1.5")
#
# Example: "172.21.0.23,2,25,25"
#
# Why IFB + HTB instead of police:
# - police drops packets exceeding the rate limit, which is very unfriendly to TCP
# - HTB queues packets and applies backpressure, allowing TCP to adapt smoothly
# - This results in actual throughput close to the configured rate limit
function eip_ingress_qos_add() {
    qos_debug "eip_ingress_qos_add called with args: $@"
    for rule in $@
    do
        arr=(${rule//,/ })
        local v4ip=${arr[0]}      # 172.21.0.23
        local priority=${arr[1]} # 2
        local rate=${arr[2]}     # Mbit/s
        local burst=${arr[3]}    # MB
        local dev="$EXTERNAL_INTERFACE"
        local matchDirection="dst"

        qos_debug "Processing ingress QoS rule - v4ip=$v4ip, priority=$priority, rate=$rate, burst=$burst, dev=$dev"

        local ifb_dev
        ifb_dev=$(setup_ifb_device "$dev")
        ensure_qos_root "$ifb_dev"
        qos_debug "IFB device = $ifb_dev"

        # Replace cannot update an existing u32 filter on all supported tc versions.
        local v4ip_escaped
        v4ip_escaped=$(escape_for_regex "$v4ip/32")
        delete_ifb_filter_and_class "$ifb_dev" "$v4ip_escaped" "$matchDirection" || return 1

        # Generate classid for this IP (reuse the same function as egress)
        local initial_classid
        initial_classid=$(ip_to_classid "$v4ip")
        local classid
        classid=$(find_available_classid "$ifb_dev" "$initial_classid" "$v4ip" "$matchDirection") || return 1
        qos_debug "classid for $v4ip = $classid (initial was $initial_classid)"

        # Convert burst from MB to bytes (handles decimal values like 1.5)
        local burst_bytes
        burst_bytes=$(burst_mb_to_bytes "$burst")
        qos_debug "burst_bytes = $burst_bytes (from burst=$burst MB)"

        # Dump tc state BEFORE creating new rules (helps diagnose if old rules were deleted)
        dump_tc_qos_rules "$ifb_dev" "BEFORE creating ingress QoS for $v4ip"

        # Create HTB class with rate limiting on IFB device
        # rate: guaranteed bandwidth, ceil: maximum bandwidth (same for hard limit)
        # burst/cburst: use bytes to avoid tc parsing issues with decimal MB values
        qos_debug "Creating class: tc class replace dev $ifb_dev parent 1: classid 1:$classid htb rate ${rate}mbit ceil ${rate}mbit burst ${burst_bytes} cburst ${burst_bytes}"
        exec_cmd "tc class replace dev $ifb_dev parent 1: classid 1:$classid htb rate ${rate}mbit ceil ${rate}mbit burst ${burst_bytes} cburst ${burst_bytes}"

        # Add fq_codel as leaf qdisc for better handling of bursty traffic
        # fq_codel provides:
        # 1. Fair queuing - prevents single flow from monopolizing bandwidth
        # 2. Active Queue Management (AQM) - drops/marks packets before queue is full
        # 3. Reduced bufferbloat - maintains low latency under load
        # This is critical for ingress QoS where traffic arrives at line rate (e.g., 36 Gbps)
        # and needs to be rate-limited to much lower speeds (e.g., 1.5 Mbps)
        # Without fq_codel, the default pfifo_fast queue fills instantly, causing massive packet loss
        # and TCP congestion collapse
        # Use 'replace' instead of 'add' to make this idempotent (avoid "Exclusivity flag" error)
        exec_cmd "tc qdisc replace dev $ifb_dev parent 1:$classid fq_codel"

        # Create filter to classify traffic matching dst IP (ingress to this EIP) to this class
        qos_debug "Creating filter: tc filter replace dev $ifb_dev parent 1: protocol ip prio $priority handle $classid u32 match ip $matchDirection $v4ip/32 flowid 1:$classid"
        exec_cmd "tc filter replace dev $ifb_dev parent 1: protocol ip prio $priority handle $classid u32 match ip $matchDirection $v4ip/32 flowid 1:$classid"

        # Verify the rules were created correctly
        qos_debug "Verifying ingress QoS rules for $v4ip..."
        if ! verify_tc_class_exists "$ifb_dev" "$classid" "$rate"; then
            echo "ERROR: Failed to verify ingress class for $v4ip on $ifb_dev" >&2
        fi
        if ! verify_tc_filter_exists "$ifb_dev" "$v4ip" "$matchDirection"; then
            echo "ERROR: Failed to verify ingress filter for $v4ip on $ifb_dev" >&2
        fi

        # Dump tc state AFTER creating new rules
        dump_tc_qos_rules "$ifb_dev" "AFTER creating ingress QoS for $v4ip"
    done
}

# EIP-level egress QoS using HTB class (TCP-friendly, queues instead of drops)
# Caller: controller via execNatGwRules(gwPod, natGwEipEgressQoSAdd, rules)
#
# Parameter count: 4 fields (comma-separated)
# Format: "ip,priority,rate,burst"
#
# Field definitions:
#   arr[0] ip       - pure IPv4 address without CIDR suffix (e.g., "192.168.1.1")
#   arr[1] priority - filter priority (lower = higher precedence)
#   arr[2] rate     - rate limit in Mbit/s (supports decimals, e.g., "1.5")
#   arr[3] burst    - burst size in MB (supports decimals, e.g., "1.5")
#
# Example: "172.21.0.23,2,25,25"
#
# Flow: internal --> $EXTERNAL_INTERFACE --> HTB class --> external
function eip_egress_qos_add() {
    qos_debug "eip_egress_qos_add called with args: $@"
    for rule in $@
    do
        arr=(${rule//,/ })
        local v4ip=${arr[0]}      # 172.21.0.23
        local priority=${arr[1]} # 2
        local rate=${arr[2]}     # Mbit/s
        local burst=${arr[3]}    # MB
        local dev="$EXTERNAL_INTERFACE"

        qos_debug "Processing egress QoS rule - v4ip=$v4ip, priority=$priority, rate=$rate, burst=$burst, dev=$dev"

        ensure_qos_root "$dev"

        # Replace cannot update an existing u32 filter on all supported tc versions.
        local v4ip_escaped
        v4ip_escaped=$(escape_for_regex "$v4ip/32")
        delete_htb_filter_and_class "$dev" "$v4ip_escaped" "src" eip || return 1

        # ip_to_classid returns classid WITH 0x prefix (e.g., "0x4586")
        # find_available_classid also returns WITH 0x prefix
        local initial_classid
        initial_classid=$(ip_to_classid "$v4ip")
        local classid
        classid=$(find_available_classid "$dev" "$initial_classid" "$v4ip" "src") || return 1
        qos_debug "classid for $v4ip = $classid (initial was $initial_classid)"

        # Convert burst from MB to bytes (handles decimal values like 1.5)
        local burst_bytes
        burst_bytes=$(burst_mb_to_bytes "$burst")
        qos_debug "burst_bytes = $burst_bytes (from burst=$burst MB)"

        # Dump tc state BEFORE creating new rules (helps diagnose if old rules were deleted)
        dump_tc_qos_rules "$dev" "BEFORE creating egress QoS for $v4ip"

        # Create HTB class with rate limiting
        # rate: guaranteed bandwidth, ceil: maximum bandwidth (same for hard limit)
        # burst/cburst: use bytes to avoid tc parsing issues with decimal MB values
        qos_debug "Creating class: tc class replace dev $dev parent 1: classid 1:$classid htb rate ${rate}mbit ceil ${rate}mbit burst ${burst_bytes} cburst ${burst_bytes}"
        exec_cmd "tc class replace dev $dev parent 1: classid 1:$classid htb rate ${rate}mbit ceil ${rate}mbit burst ${burst_bytes} cburst ${burst_bytes}"

        # Add fq_codel as leaf qdisc for better handling of bursty traffic
        # This provides fair queuing and active queue management for egress traffic
        # Use 'replace' instead of 'add' to make this idempotent
        exec_cmd "tc qdisc replace dev $dev parent 1:$classid fq_codel"

        # Create filter to classify traffic matching src IP to this class
        # tc u32 match requires CIDR format, so append /32 for single IP
        exec_cmd "tc filter replace dev $dev parent 1: protocol ip prio $priority handle $classid u32 match ip src $v4ip/32 flowid 1:$classid"

        # Verify the rules were created correctly
        qos_debug "Verifying egress QoS rules for $v4ip..."
        if ! verify_tc_class_exists "$dev" "$classid" "$rate"; then
            echo "ERROR: Failed to verify egress class for $v4ip on $dev" >&2
        fi
        if ! verify_tc_filter_exists "$dev" "$v4ip" "src"; then
            echo "ERROR: Failed to verify egress filter for $v4ip on $dev" >&2
        fi

        # Dump tc state AFTER creating new rules
        dump_tc_qos_rules "$dev" "AFTER creating egress QoS for $v4ip"
    done
}

# Generate a unique classid for qos_add egress HTB class
# Range: 0x8000-0xfffe (32768-65534) - reserved for NatGw-level QoS
# Uses hex format for tc compatibility and avoids collision with ip_to_classid (0x1-0x7fff)
#
# IMPORTANT: Returns classid WITH 0x prefix (e.g., "0x8000")
# - tc commands accept 0x prefix: tc class add ... classid 1:0x8000
# - tc filter show outputs WITHOUT prefix: flowid 1:8000
# - When grep'ing tc output, strip 0x prefix first: ${classid#0x}
function cidr_to_classid() {
    local cidr=$1
    local priority=$2
    # For matchall (empty cidr), use a fixed classid based on priority
    # Range: 0xff00-0xfffe (65280-65534, reserved for matchall rules)
    if [ -z "$cidr" ]; then
        local matchall_classid=$((65280 + (priority % 255)))
        printf "0x%x" $matchall_classid
        return
    fi
    local ip=${cidr%%/*}
    # Validate IP format to prevent command injection in arithmetic expansion
    if ! [[ "$ip" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
        echo "WARNING: Invalid IP format '$ip' in CIDR '$cidr' passed to cidr_to_classid. Using a default classid." >&2
        printf "0x%x" $((32768 + (priority % 255)))  # Default classid for invalid IP
        return
    fi
    IFS='.' read -r -a octets <<< "$ip"
    # Use weighted sum with different primes than ip_to_classid
    local hash=$(( (octets[0] * 11 + octets[1] * 13 + octets[2] * 17 + octets[3] * 19) % 32511 ))
    # Range: 0x8000-0xfeff, excluding shared default class 0x9999.
    local classid=$((hash + 32768))
    if [ "$classid" -eq $((0x9999)) ]; then
        classid=$((0xfeff))
    fi
    printf "0x%x" $classid
}

# Find an available classid for NatGw-level QoS, handling collision with different CIDR
# Args: dev, initial_classid, target_cidr, match_direction, priority
# Returns: available classid in hex format (may be the initial class for the same rule)
# Note: This function handles the 0x8000-0xfeff range (NatGw QoS)
function find_available_classid_for_cidr() {
    local dev=$1
    local classid_hex=$2
    local target_cidr=$3
    local match_direction=$4
    local priority=$5

    # Convert hex to decimal for arithmetic
    local classid=$((classid_hex))
    # tc filter show outputs classid WITHOUT 0x prefix (e.g., "flowid 1:8000")
    # Strip 0x prefix for grep matching
    local classid_no_prefix=${classid_hex#0x}

    local filter_output
    filter_output=$(tc -p filter show dev "$dev" parent 1: 2>/dev/null)
    local class_pattern="flowid 1:$classid_no_prefix([^0-9a-fA-F]|$)"

    if echo "$filter_output" | grep -qE "$class_pattern"; then
        local target_cidr_escaped
        target_cidr_escaped=$(escape_for_regex "$target_cidr")
        if echo "$filter_output" | awk -v class_pattern="$class_pattern" -v match_pattern="match ip $match_direction $target_cidr_escaped([^0-9./]|$)" -v priority="$priority" '
            /flowid/ {
                same_rule = $0 ~ class_pattern && $0 ~ ("pref " priority "([^0-9]|$)")
            }
            tolower($0) ~ tolower(match_pattern) && same_rule { found = 1 }
            END { exit !found }
        '; then
            printf "0x%x" $classid
            return
        fi

        # Collision with different CIDR - find alternative classid.
        # Range: 0x8000-0xfeff (32768-65279, avoids matchall range 0xff00-0xfffe).
        # Ten deterministic probes bound the script latency; widen this to a
        # preloaded full-range scan only if real gateways exhaust the chain.
        local attempts=0
        while [ $attempts -lt 10 ]; do
            classid=$((classid + 3571))  # Use prime offset for better distribution
            if [ $classid -gt 65279 ]; then
                classid=$((classid - 32512))  # Wrap around within range
            fi
            if [ $classid -lt 32768 ]; then
                classid=32768
            fi
            if [ "$classid" -eq $((0x9999)) ]; then
                classid=$((classid + 1))
            fi

            local new_classid_hex
            new_classid_hex=$(printf "0x%x" $classid)
            local existing
            existing=$(tc class show dev "$dev" classid 1:$new_classid_hex 2>/dev/null)
            if [ -z "$existing" ]; then
                # Found available classid
                printf "0x%x" $classid
                return
            fi
            attempts=$((attempts + 1))
        done

        echo "ERROR: no available NAT gateway QoS classid for CIDR '$target_cidr' on dev '$dev'" >&2
        return 1
    fi

    printf "0x%x" $classid
}

# NatGw-level QoS for interface or IP range
# Caller: controller via execNatGwRules(gwPod, QoSAdd, rules)
#
# Parameter count: 9 fields (comma-separated)
# Format: "direction,dev,priority,classifierType,matchType,matchDirection,cidr,rate,burst"
#
# Field definitions:
#   arr[0] direction       - "ingress" or "egress"
#   arr[1] dev             - network device name (e.g., "net1")
#   arr[2] priority        - filter priority (lower = higher precedence), also used for classid calculation
#   arr[3] classifierType  - "u32" (match specific IP) or "matchall" (all traffic on device)
#   arr[4] matchType       - always "ip" for u32, empty for matchall
#   arr[5] matchDirection  - "src" or "dst" for u32, empty for matchall
#   arr[6] cidr            - IP with /32 suffix (e.g., "192.168.1.1/32") for u32, empty for matchall
#   arr[7] rate            - rate limit in Mbit/s (supports decimals, e.g., "1.5")
#   arr[8] burst           - burst size in MB (supports decimals, e.g., "1.5")
#
# Examples:
#   u32 filter:     "egress,net1,2,u32,ip,dst,192.168.1.1/32,25,25"
#   matchall filter: "egress,net1,3,matchall,,,,30,30"
function qos_add() {
    for rule in $@
    do
        IFS=',' read -r -a arr <<< "$rule"
        local qdiscType=${arr[0]}        # ingress|egress
        local dev=${arr[1]}              # net1
        local priority=${arr[2]}         # 2, 3, etc.
        local classifierType=${arr[3]}   # u32|matchall
        local matchType=${arr[4]}        # ip (or empty for matchall)
        local matchDirection=${arr[5]}   # src|dst (or empty for matchall)
        local cidr=${arr[6]}             # 192.168.1.1/32 (or empty for matchall)
        local rate=${arr[7]}             # Mbit/s
        local burst=${arr[8]}            # MB

        if [ "$qdiscType" == "ingress" ]; then
            # Ingress: use IFB + HTB for TCP-friendly traffic shaping
            local ifb_dev
            ifb_dev=$(setup_ifb_device "$dev")
            ensure_qos_root "$ifb_dev"

            # cidr_to_classid returns classid WITH 0x prefix (e.g., "0x8000")
            local initial_classid=$(cidr_to_classid "$cidr" "$priority")
            local classid

            if [ "$classifierType" == "u32" ]; then
                local cidr_escaped
                cidr_escaped=$(escape_for_regex "$cidr")
                delete_htb_filter_and_class "$ifb_dev" "$cidr_escaped" "$matchDirection" natgw "$priority" || return 1
                classid=$(find_available_classid_for_cidr "$ifb_dev" "$initial_classid" "$cidr" "$matchDirection" "$priority") || return 1
            elif [ "$classifierType" == "matchall" ]; then
                classid=$initial_classid
                delete_htb_matchall_filter_and_class "$ifb_dev" "$classid" || return 1
            fi

            # Convert burst from MB to bytes (handles decimal values like 1.5)
            local burst_bytes
            burst_bytes=$(burst_mb_to_bytes "$burst")

            # Create HTB class on IFB
            exec_cmd "tc class replace dev $ifb_dev parent 1: classid 1:$classid htb rate ${rate}mbit ceil ${rate}mbit burst ${burst_bytes} cburst ${burst_bytes}"

            # Add fq_codel as leaf qdisc for better handling of bursty traffic
            # Use 'replace' instead of 'add' to make this idempotent
            exec_cmd "tc qdisc replace dev $ifb_dev parent 1:$classid fq_codel"

            # Create filter on IFB
            if [ "$classifierType" == "u32" ]; then
                exec_cmd "tc filter replace dev $ifb_dev parent 1: protocol ip prio $priority handle $classid u32 match $matchType $matchDirection $cidr flowid 1:$classid"
            elif [ "$classifierType" == "matchall" ]; then
                exec_cmd "tc filter replace dev $ifb_dev parent 1: protocol ip prio $priority handle $classid matchall flowid 1:$classid"
            fi

        elif [ "$qdiscType" == "egress" ]; then
            # Egress: use HTB class (queue packets instead of dropping)
            ensure_qos_root "$dev"

            # cidr_to_classid returns classid WITH 0x prefix (e.g., "0x8000")
            local initial_classid=$(cidr_to_classid "$cidr" "$priority")
            local classid

            if [ "$classifierType" == "u32" ]; then
                local cidr_escaped
                cidr_escaped=$(escape_for_regex "$cidr")
                delete_htb_filter_and_class "$dev" "$cidr_escaped" "$matchDirection" natgw "$priority" || return 1
                classid=$(find_available_classid_for_cidr "$dev" "$initial_classid" "$cidr" "$matchDirection" "$priority") || return 1
            elif [ "$classifierType" == "matchall" ]; then
                classid=$initial_classid
                delete_htb_matchall_filter_and_class "$dev" "$classid" || return 1
            fi

            # Convert burst from MB to bytes (handles decimal values like 1.5)
            local burst_bytes
            burst_bytes=$(burst_mb_to_bytes "$burst")

            # Create HTB class
            exec_cmd "tc class replace dev $dev parent 1: classid 1:$classid htb rate ${rate}mbit ceil ${rate}mbit burst ${burst_bytes} cburst ${burst_bytes}"

            # Add fq_codel as leaf qdisc for better handling of bursty traffic
            # Use 'replace' instead of 'add' to make this idempotent
            exec_cmd "tc qdisc replace dev $dev parent 1:$classid fq_codel"

            # Create filter
            if [ "$classifierType" == "u32" ]; then
                exec_cmd "tc filter replace dev $dev parent 1: protocol ip prio $priority handle $classid u32 match $matchType $matchDirection $cidr flowid 1:$classid"
            elif [ "$classifierType" == "matchall" ]; then
                exec_cmd "tc filter replace dev $dev parent 1: protocol ip prio $priority handle $classid matchall flowid 1:$classid"
            fi
        fi
    done
}

# Delete NatGw-level QoS rule
# Caller: controller via execNatGwRules(gwPod, QoSDel, rules)
#
# Parameter count: 7 fields (comma-separated)
# Format: "direction,dev,priority,classifierType,matchType,matchDirection,cidr"
#
# Field definitions:
#   arr[0] direction       - "ingress" or "egress"
#   arr[1] dev             - network device name (e.g., "net1")
#   arr[2] priority        - filter priority, used for classid calculation
#   arr[3] classifierType  - "u32" (match specific IP) or "matchall" (all traffic on device)
#   arr[4] matchType       - always "ip" for u32, empty for matchall (unused but kept for API compatibility)
#   arr[5] matchDirection  - "src" or "dst" for u32, empty for matchall
#   arr[6] cidr            - IP with /32 suffix (e.g., "192.168.1.1/32") for u32, empty for matchall
#
# Note: rate and burst are NOT needed for deletion (only 7 fields vs 9 for add)
#
# Examples:
#   u32 filter:     "egress,net1,2,u32,ip,dst,192.168.1.1/32"
#   matchall filter: "egress,net1,3,matchall,,,"
function qos_del() {
    for rule in $@
    do
        IFS=',' read -r -a arr <<< "$rule"
        local qdiscType=${arr[0]}        # ingress|egress
        local dev=${arr[1]}              # net1
        local priority=${arr[2]}         # 2, 3, etc.
        local classifierType=${arr[3]}   # u32|matchall
        # arr[4] matchType - always "ip" for u32, unused but kept for API compatibility
        local matchDirection=${arr[5]}   # src|dst (or empty for matchall)
        local cidr=${arr[6]}             # 192.168.1.1/32 (or empty for matchall)

        if [ "$qdiscType" == "ingress" ]; then
            # Ingress rules are on IFB device
            local ifb_dev
            ifb_dev=$(get_ifb_device "$dev")

            # Check if IFB device exists and has HTB qdisc
            if ! ip link show "$ifb_dev" >/dev/null 2>&1; then
                continue
            fi
            if ! tc qdisc show dev "$ifb_dev" | grep -q "htb 1:"; then
                continue
            fi

            if [ "$classifierType" == "u32" ]; then
                local cidr_escaped
                cidr_escaped=$(escape_for_regex "$cidr")
                delete_htb_filter_and_class "$ifb_dev" "$cidr_escaped" "$matchDirection" natgw "$priority" || return 1
            elif [ "$classifierType" == "matchall" ]; then
                delete_htb_matchall_filter_and_class "$ifb_dev" "$(cidr_to_classid "$cidr" "$priority")" || return 1
            fi
        elif [ "$qdiscType" == "egress" ]; then
            # Ensure HTB root qdisc exists
            if ! tc qdisc show dev "$dev" | grep -q "htb 1:"; then
                continue
            fi

            if [ "$classifierType" == "u32" ]; then
                local cidr_escaped
                cidr_escaped=$(escape_for_regex "$cidr")
                delete_htb_filter_and_class "$dev" "$cidr_escaped" "$matchDirection" natgw "$priority" || return 1
            elif [ "$classifierType" == "matchall" ]; then
                delete_htb_matchall_filter_and_class "$dev" "$(cidr_to_classid "$cidr" "$priority")" || return 1
            fi
        fi
    done
}

# Delete EIP-level ingress QoS rule
# Caller: controller via execNatGwRules(gwPod, natGwEipIngressQoSDel, rules)
#
# Parameter count: 1 field
# Format: "ip"
#
# Field definitions:
#   arr[0] ip - pure IPv4 address without CIDR suffix (e.g., "192.168.1.1")
#
# Example: "172.21.0.23"
#
# Note: Only IP is needed for deletion (rate/burst/priority not required)
function eip_ingress_qos_del() {
    for rule in $@
    do
        arr=(${rule//,/ })
        local v4ip=${arr[0]}  # 172.21.0.23
        local matchDirection="dst"
        local dev="$EXTERNAL_INTERFACE"
        local ifb_dev
        ifb_dev=$(get_ifb_device "$dev")

        # Check if IFB device exists and has HTB qdisc
        if ! ip link show "$ifb_dev" >/dev/null 2>&1; then
            continue
        fi
        if ! tc qdisc show dev "$ifb_dev" | grep -q "htb 1:"; then
            continue
        fi

        # Use helper function to delete HTB filter and class by IP match on IFB
        local v4ip_escaped
        v4ip_escaped=$(escape_for_regex "$v4ip/32")
        delete_ifb_filter_and_class "$ifb_dev" "$v4ip_escaped" "$matchDirection" || return 1
    done
}

# Delete EIP-level egress QoS rule
# Caller: controller via execNatGwRules(gwPod, natGwEipEgressQoSDel, rules)
#
# Parameter count: 1 field
# Format: "ip"
#
# Field definitions:
#   arr[0] ip - pure IPv4 address without CIDR suffix (e.g., "192.168.1.1")
#
# Example: "172.21.0.23"
#
# Note: Only IP is needed for deletion (rate/burst/priority not required)
function eip_egress_qos_del() {
    for rule in $@
    do
        arr=(${rule//,/ })
        local v4ip=${arr[0]}  # 172.21.0.23
        local dev="$EXTERNAL_INTERFACE"

        # Ensure HTB root qdisc exists before trying to delete
        if ! tc qdisc show dev "$dev" | grep -q "htb 1:"; then
            continue
        fi

        # Use helper function to delete HTB filter and class by IP match
        local v4ip_escaped
        v4ip_escaped=$(escape_for_regex "$v4ip/32")
        delete_htb_filter_and_class "$dev" "$v4ip_escaped" "src" eip || return 1
    done
}


# 无状态 NAT（notrack）核心数据面：单表加 Map 架构（O(1) 查找并避免 Hook 堆叠），双向地址与端口静态改写绕过 conntrack，发卡流量保留 iptables 处理。
# 注意：
# 1. 无状态 NAT 不对分片报文（IP fragments）重组（无连接跟踪状态），仅对首包（offset==0）能匹配到 4 层端口并改写。建议通过 TCP MSS 自动钳制与 PMTU 规避分片。
# 2. 入向 ICMP unreachable/frag-needed 差错报文会被 DNAT/FIP 改写外层目的 IP，但内嵌的原始 IP 头仍为 EIP，Pod socket 无法匹配。TCP 由 MSS 钳制兜底，UDP 大包在特定网络环境下可能产生黑洞。

# stateless_ipv4 校验输入是否为合法的标准 IPv4 点分十进制地址，拒绝非法前导零。
function stateless_ipv4() {
    local value=$1 octet
    [[ "$value" =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}$ ]] || return 1
    local octets
    IFS=. read -r -a octets <<< "$value"
    for octet in "${octets[@]}"; do
        [[ "$octet" == 0 || "$octet" != 0* ]] && ((10#$octet <= 255)) || return 1
    done
}

# stateless_port 校验输入是否为合法的 4 层传输层端口号（1-65535）。
function stateless_port() {
    [[ "$1" =~ ^[0-9]{1,5}$ ]] && ((10#$1 >= 1 && 10#$1 <= 65535))
}

function nft_del_safe() {
    local out
    out=$(nft "$@" 2>&1)
    local err=$?
    if [[ $err -eq 0 ]]; then
        return 0
    fi
    if grep -q "No such file or directory" <<< "$out"; then
        return 0
    fi
    echo "nft $* failed ($err): $out" >&2
    return "$err"
}


# stateless_init 初始化全局无状态表、Map 容器及基础 Hook 链，开销恒定为 1 对 Hook。
# - 入向 FIP 查 map 改写目的 IP 并打 notrack，DNAT vmap 分发至子链改写端口与 IP
# - 出向严格仅对已建立无状态映射（FIP/DNAT）的报文打 notrack，避免破坏有状态 Service/SNAT 回包
# - Forward 链执行 TCP MSS 自动钳制
# - 出向 FIP 查 map 改写源 IP，DNAT vmap 分发至子链反向改写端口与源 IP
function stateless_init() {
    check_inited
    nft -f - <<NFT
add table ip kube_ovn_stateless_nat
add chain ip kube_ovn_stateless_nat prerouting { type filter hook prerouting priority -250; policy accept; }
add chain ip kube_ovn_stateless_nat forward { type filter hook forward priority mangle; policy accept; }
add chain ip kube_ovn_stateless_nat postrouting { type filter hook postrouting priority 99; policy accept; }

add set ip kube_ovn_stateless_nat sl_notrack_ips { type ipv4_addr; }
add set ip kube_ovn_stateless_nat sl_notrack_tuples { type inet_proto . inet_service . ipv4_addr; }

add map ip kube_ovn_stateless_nat sl_fip_dnat { type ipv4_addr : verdict; }
add map ip kube_ovn_stateless_nat sl_fip_snat { type ipv4_addr : verdict; }
add map ip kube_ovn_stateless_nat sl_dnat_in  { type inet_proto . inet_service . ipv4_addr : verdict; }
add map ip kube_ovn_stateless_nat sl_dnat_out { type inet_proto . inet_service . ipv4_addr : verdict; }

flush chain ip kube_ovn_stateless_nat prerouting
flush chain ip kube_ovn_stateless_nat forward
flush chain ip kube_ovn_stateless_nat postrouting

add rule ip kube_ovn_stateless_nat prerouting iifname "$EXTERNAL_INTERFACE" ip daddr vmap @sl_fip_dnat
add rule ip kube_ovn_stateless_nat prerouting iifname "$EXTERNAL_INTERFACE" meta l4proto . th dport . ip daddr vmap @sl_dnat_in
add rule ip kube_ovn_stateless_nat prerouting iifname "$VPC_INTERFACE" fib daddr oifname "$EXTERNAL_INTERFACE" ip saddr @sl_notrack_ips notrack
add rule ip kube_ovn_stateless_nat prerouting iifname "$VPC_INTERFACE" fib daddr oifname "$EXTERNAL_INTERFACE" meta l4proto . th sport . ip saddr @sl_notrack_tuples notrack
add rule ip kube_ovn_stateless_nat forward ct state untracked tcp flags & (syn | rst) == syn tcp option maxseg size set rt mtu
add rule ip kube_ovn_stateless_nat postrouting iifname "$VPC_INTERFACE" oifname "$EXTERNAL_INTERFACE" ct state untracked ip saddr vmap @sl_fip_snat
add rule ip kube_ovn_stateless_nat postrouting iifname "$VPC_INTERFACE" oifname "$EXTERNAL_INTERFACE" ct state untracked meta l4proto . th sport . ip saddr vmap @sl_dnat_out
NFT
}

# stateless_fip_add_rule 添加单个双向无状态 FIP 映射规则。
function stateless_fip_add_rule() {
    check_inited
    local rule=$1 eip="" internal_ip="" extra=""
    IFS=, read -r eip internal_ip extra <<< "$rule"
    if [[ -n "$extra" ]] || ! stateless_ipv4 "$eip" || ! stateless_ipv4 "$internal_ip"; then
        echo "Invalid stateless fip IPv4 mapping: $rule" >&2
        return 1
    fi

    local in_chain="sl_fin_${eip//./_}"
    local out_chain="sl_fout_${eip//./_}"
    local prev_in_rules
    prev_in_rules=$(nft -nn list chain ip kube_ovn_stateless_nat "$in_chain" 2>/dev/null)
    if [[ -n "$prev_in_rules" ]]; then
        local prev_ip
        prev_ip=$(grep -oE 'ip daddr set [0-9.]+' <<< "$prev_in_rules" | awk '{print $4}' | head -n 1)
        if [[ -n "$prev_ip" && "$prev_ip" != "$internal_ip" ]]; then
            stateless_fip_del "$eip"
        fi
    fi

    if ! nft -f - <<NFT
add table ip kube_ovn_stateless_nat
add chain ip kube_ovn_stateless_nat $in_chain
flush chain ip kube_ovn_stateless_nat $in_chain
add rule ip kube_ovn_stateless_nat $in_chain notrack ip daddr set $internal_ip
add chain ip kube_ovn_stateless_nat $out_chain
flush chain ip kube_ovn_stateless_nat $out_chain
add rule ip kube_ovn_stateless_nat $out_chain ip saddr set $eip
add element ip kube_ovn_stateless_nat sl_fip_dnat { $eip : jump $in_chain }
add element ip kube_ovn_stateless_nat sl_fip_snat { $internal_ip : jump $out_chain }
add element ip kube_ovn_stateless_nat sl_notrack_ips { $internal_ip }
NFT
    then
        return 1
    fi
    (add_floating_ip "$rule") || return 1
}

function stateless_fip_add() {
    local rule
    for rule in "$@"; do
        stateless_fip_add_rule "$rule" || return 1
    done
}

# stateless_fip_del_rule 幂等删除单个无状态 FIP 映射及关联的发卡规则。
function stateless_fip_del_rule() {
    local rule=$1 eip="" internal_ip="" extra=""
    IFS=, read -r eip internal_ip extra <<< "$rule"
    if ! stateless_ipv4 "$eip" || [[ -n "$extra" ]]; then
        return 0
    fi

    local in_chain="sl_fin_${eip//./_}"
    local out_chain="sl_fout_${eip//./_}"
    local in_rules
    in_rules=$(nft -nn list chain ip kube_ovn_stateless_nat "$in_chain" 2>/dev/null)
    if [[ -n "$in_rules" ]]; then
        local int_ip
        int_ip=$(grep -oE 'ip daddr set [0-9.]+' <<< "$in_rules" | awk '{print $4}' | head -n 1)
        if [[ -n "$int_ip" ]]; then
            nft_del_safe "delete element ip kube_ovn_stateless_nat sl_fip_snat { $int_ip }" || return 1
            nft_del_safe "delete element ip kube_ovn_stateless_nat sl_notrack_ips { $int_ip }" || true
        fi
    fi
    if [[ -n "$internal_ip" ]] && stateless_ipv4 "$internal_ip"; then
        nft_del_safe "delete element ip kube_ovn_stateless_nat sl_fip_snat { $internal_ip }" || true
        nft_del_safe "delete element ip kube_ovn_stateless_nat sl_notrack_ips { $internal_ip }" || true
    fi
    nft_del_safe "delete element ip kube_ovn_stateless_nat sl_fip_dnat { $eip }" || return 1
    nft_del_safe "delete chain ip kube_ovn_stateless_nat $in_chain" || return 1
    nft_del_safe "delete chain ip kube_ovn_stateless_nat $out_chain" || return 1
    (del_floating_ip "$eip") || return 1
}

function stateless_fip_del() {
    local rule
    for rule in "$@"; do
        stateless_fip_del_rule "$rule" || return 1
    done
}

# 固定 Maglev 一致性哈希槽位总数（取质数 127 确保步长互质且表体积轻量）
STATELESS_HASH_SLOTS=127

# stateless_maglev_vmap_entries 根据排序后的后端列表生成固定 127 槽位的 Maglev 一致性哈希 vmap 映射。
# 标准输入每行格式为 "<ip>:<port> <ep_chain>"，输出 "0 : goto ..., ..., 126 : goto ..."。
function stateless_maglev_vmap_entries() {
    awk -v M="$STATELESS_HASH_SLOTS" '
    BEGIN {
        # POSIX / BusyBox awk 无内置 ord()，预先构造可打印 ASCII 字符查表字典
        for (i = 32; i < 127; i++) ord[sprintf("%c", i)] = i
        n = 0
    }
    {
        # 为每个后端 ip:port 计算两个独立哈希，决定 Maglev 起始偏移与探测步长
        key = $1
        chains[n] = $2
        h1 = 5381
        h2 = 0
        len = length(key)
        for (i = 1; i <= len; i++) {
            ch = ord[substr(key, i, 1)]
            h1 = int((h1 * 33 + ch) % 2147483647)
            h2 = int((h2 * 131 + ch + 17) % 2147483647)
        }
        # M 为质数，skip 取 [1, M-1] 必与 M 互质，保证遍历所有槽位不产生环路
        offset[n] = int(h1 % M)
        skip[n] = int(h2 % (M - 1)) + 1
        next_idx[n] = 0
        n++
    }
    END {
        if (n == 0) exit 0
        for (s = 0; s < M; s++) slot[s] = -1
        filled = 0
        # 轮询为各后端分配偏好序列中的空槽位，扩缩容时仅迁移约 1/N 槽位
        while (filled < M) {
            for (b = 0; b < n; b++) {
                c = int((offset[b] + next_idx[b] * skip[b]) % M)
                next_idx[b]++
                tries = 0
                while (slot[c] != -1 && tries < M) {
                    c = int((offset[b] + next_idx[b] * skip[b]) % M)
                    next_idx[b]++
                    tries++
                }
                if (slot[c] == -1) {
                    slot[c] = b
                    filled++
                }
                if (filled == M) break
            }
        }
        out = ""
        for (s = 0; s < M; s++) {
            if (s > 0) out = out ", "
            out = out s " : goto " chains[slot[s]]
        }
        print out
    }'
}

# stateless_dnat_collect_chain_tuples 从指定链规则文本中提取 "<ip>:<port>" 后端元组。
function stateless_dnat_collect_chain_tuples() {
    local chain_rules=$1 protocol=$2
    local ip port
    ip=$(grep -oE 'ip daddr set [0-9.]+' <<< "$chain_rules" | awk '{print $4}' | head -n 1)
    port=$(grep -oE "$protocol dport set [0-9]+" <<< "$chain_rules" | awk '{print $4}' | head -n 1)
    if [[ -n "$ip" && -n "$port" ]]; then
        echo "${ip}:${port}"
    fi
}

# stateless_dnat_add_rule 添加或更新无状态 DNAT 映射规则（支持单后端直通与多后端五元组一致性哈希）。
# 格式：
#   单后端：<eip>,<external_port>,<protocol>,<internal_ip>,<internal_port>
#   多后端：<eip>,<external_port>,<protocol>,<ip1:port1>@<ip2:port2>...
function stateless_dnat_add_rule() {
    check_inited
    local rule=$1 eip="" external_port="" protocol="" field4="" field5="" extra=""
    IFS=, read -r eip external_port protocol field4 field5 extra <<< "$rule"
    protocol=$(echo "$protocol" | tr '[:upper:]' '[:lower:]')
    if [[ "$protocol" != tcp && "$protocol" != udp ]] || ! stateless_port "$external_port"; then
        echo "Invalid stateless DNAT ports/protocol: $rule" >&2
        return 1
    fi
    if [[ -n "$extra" ]] || ! stateless_ipv4 "$eip"; then
        echo "Invalid stateless dnat IPv4 mapping: $rule" >&2
        return 1
    fi
    external_port=$((10#$external_port))

    local raw_backends=""
    if [[ -n "$field5" ]]; then
        if ! stateless_ipv4 "$field4" || ! stateless_port "$field5"; then
            echo "Invalid stateless DNAT backend: $rule" >&2
            return 1
        fi
        raw_backends="${field4}:$((10#$field5))"
    elif [[ -n "$field4" ]]; then
        raw_backends="$field4"
    else
        echo "Invalid stateless DNAT rule (missing backends): $rule" >&2
        return 1
    fi

    local -a backend_list=() raw_list=()
    local -A wanted_backends=()
    local item b_ip b_port
    IFS='@' read -ra raw_list <<< "$raw_backends"
    for item in "${raw_list[@]}"; do
        IFS=':' read -r b_ip b_port extra <<< "$item"
        if [[ -n "$extra" ]] || ! stateless_ipv4 "$b_ip" || ! stateless_port "$b_port"; then
            echo "Invalid stateless DNAT backend entry '$item' in: $rule" >&2
            return 1
        fi
        b_port=$((10#$b_port))
        local norm="${b_ip}:${b_port}"
        if [[ -z "${wanted_backends[$norm]:-}" ]]; then
            wanted_backends["$norm"]=1
            backend_list+=("$norm")
        fi
    done

    local count=${#backend_list[@]}
    if [[ $count -eq 0 ]]; then
        echo "No valid backends in stateless DNAT rule: $rule" >&2
        return 1
    fi
    if (( count > STATELESS_HASH_SLOTS )); then
        echo "Too many backends ($count > $STATELESS_HASH_SLOTS) in stateless DNAT rule: $rule" >&2
        return 1
    fi
    if [[ $count -gt 1 ]]; then
        mapfile -t backend_list < <(printf '%s\n' "${backend_list[@]}" | sort -u)
    fi

    local in_chain="sl_din_${protocol}_${eip//./_}_${external_port}"
    local out_chain="sl_dout_${protocol}_${eip//./_}_${external_port}"

    # 收集当前线上已编程的旧后端与子链，用于在同一原子事务中精确移除已下线后端
    local prev_in_rules prev_ep_chains="" ep_chain
    local -a stale_ep_chains=()
    local -a prev_tuples=()
    local -A wanted_ep_chains=()
    prev_in_rules=$(nft -nn list chain ip kube_ovn_stateless_nat "$in_chain" 2>/dev/null || true)
    if [[ -n "$prev_in_rules" ]]; then
        prev_ep_chains=$(grep -oE "${in_chain}_ep_[0-9a-f]+" <<< "$prev_in_rules" | sort -u || true)
        if [[ -n "$prev_ep_chains" ]]; then
            while IFS= read -r ep_chain; do
                [[ -z "$ep_chain" ]] && continue
                local ep_rules ep_tuple
                ep_rules=$(nft -nn list chain ip kube_ovn_stateless_nat "$ep_chain" 2>/dev/null || true)
                ep_tuple=$(stateless_dnat_collect_chain_tuples "$ep_rules" "$protocol")
                if [[ -n "$ep_tuple" ]]; then
                    prev_tuples+=("$ep_tuple")
                fi
                stale_ep_chains+=("$ep_chain")
            done <<< "$prev_ep_chains"
        else
            local single_tuple
            single_tuple=$(stateless_dnat_collect_chain_tuples "$prev_in_rules" "$protocol")
            if [[ -n "$single_tuple" ]]; then
                prev_tuples+=("$single_tuple")
            fi
        fi
    fi

    local -a cmds=("add table ip kube_ovn_stateless_nat")

    if [[ $count -eq 1 ]]; then
        IFS=':' read -r b_ip b_port <<< "${backend_list[0]}"
        cmds+=(
            "add chain ip kube_ovn_stateless_nat $in_chain"
            "flush chain ip kube_ovn_stateless_nat $in_chain"
            "add rule ip kube_ovn_stateless_nat $in_chain notrack ip daddr set $b_ip $protocol dport set $b_port"
        )
    else
        local maglev_input="" bkhash
        for item in "${backend_list[@]}"; do
            IFS=':' read -r b_ip b_port <<< "$item"
            bkhash=$(nft_backend_hash "$b_ip" "$b_port")
            ep_chain="${in_chain}_ep_${bkhash}"
            wanted_ep_chains["$ep_chain"]=1
            cmds+=(
                "add chain ip kube_ovn_stateless_nat $ep_chain"
                "flush chain ip kube_ovn_stateless_nat $ep_chain"
                "add rule ip kube_ovn_stateless_nat $ep_chain notrack ip daddr set $b_ip $protocol dport set $b_port"
            )
            maglev_input+="${item} ${ep_chain}"$'\n'
        done
        local vmap_entries
        vmap_entries=$(printf '%s' "$maglev_input" | stateless_maglev_vmap_entries)
        local hash_seed
        hash_seed="0x$(echo -n "$in_chain" | md5sum | cut -c1-8)"
        cmds+=(
            "add chain ip kube_ovn_stateless_nat $in_chain"
            "flush chain ip kube_ovn_stateless_nat $in_chain"
            "add rule ip kube_ovn_stateless_nat $in_chain jhash ip saddr . ip daddr . meta l4proto . th sport . th dport mod $STATELESS_HASH_SLOTS seed $hash_seed vmap { $vmap_entries }"
        )
    fi

    cmds+=(
        "add chain ip kube_ovn_stateless_nat $out_chain"
        "flush chain ip kube_ovn_stateless_nat $out_chain"
        "add rule ip kube_ovn_stateless_nat $out_chain ip saddr set $eip $protocol sport set $external_port"
        "add element ip kube_ovn_stateless_nat sl_dnat_in { $protocol . $external_port . $eip : jump $in_chain }"
    )
    for item in "${backend_list[@]}"; do
        IFS=':' read -r b_ip b_port <<< "$item"
        cmds+=(
            "add element ip kube_ovn_stateless_nat sl_dnat_out { $protocol . $b_port . $b_ip : jump $out_chain }"
            "add element ip kube_ovn_stateless_nat sl_notrack_tuples { $protocol . $b_port . $b_ip }"
        )
    done

    if ! nft_transaction "${cmds[@]}"; then
        return 1
    fi

    # 主链已原子切换，安全清理不再被引用的旧端点子链与已下线后端的出向元素
    for ep_chain in "${stale_ep_chains[@]}"; do
        if [[ -z "${wanted_ep_chains[$ep_chain]:-}" ]]; then
            nft_del_safe "delete chain ip kube_ovn_stateless_nat $ep_chain" || true
        fi
    done

    local tuple
    for tuple in "${prev_tuples[@]}"; do
        if [[ -z "${wanted_backends[$tuple]:-}" ]]; then
            IFS=':' read -r b_ip b_port <<< "$tuple"
            nft_del_safe "delete element ip kube_ovn_stateless_nat sl_dnat_out { $protocol . $b_port . $b_ip }" || true
            nft_del_safe "delete element ip kube_ovn_stateless_nat sl_notrack_tuples { $protocol . $b_port . $b_ip }" || true
        fi
    done

    # Hairpin 兜底分两路：单后端靠 iptables SHARED_DNAT，多后端靠 table ip kube-ovn；
    # 在曾为单后端或线上状态未知（prev_tuples <= 1）时清理 SHARED_DNAT，确认稳态多后端时跳过 iptables-save。
    if [[ $count -eq 1 ]]; then
        local target_tuple="${backend_list[0]}"
        if [[ ${#prev_tuples[@]} -ne 1 || "${prev_tuples[0]}" != "$target_tuple" ]]; then
            (del_dnat "$eip,$external_port,$protocol") || return 1
        fi
        IFS=':' read -r b_ip b_port <<< "$target_tuple"
        (add_dnat "$eip,$external_port,$protocol,$b_ip,$b_port") || return 1
    elif [[ ${#prev_tuples[@]} -le 1 ]]; then
        (del_dnat "$eip,$external_port,$protocol") || return 1
    fi
}

function stateless_dnat_add() {
    local rule
    for rule in "$@"; do
        stateless_dnat_add_rule "$rule" || return 1
    done
}

# stateless_dnat_del_rule 幂等删除单个无状态 DNAT 映射及关联的端点子链与发卡规则。
function stateless_dnat_del_rule() {
    local rule=$1 eip="" port="" protocol="" internal_ip="" internal_port="" extra=""
    IFS=, read -r eip port protocol internal_ip internal_port extra <<< "$rule"
    protocol=$(echo "$protocol" | tr '[:upper:]' '[:lower:]')
    if [[ "$protocol" != tcp && "$protocol" != udp ]] || ! stateless_port "$port"; then
        return 0
    fi
    if ! stateless_ipv4 "$eip" || [[ -n "$extra" ]]; then
        return 0
    fi
    port=$((10#$port))

    local in_chain="sl_din_${protocol}_${eip//./_}_${port}"
    local out_chain="sl_dout_${protocol}_${eip//./_}_${port}"
    local in_rules ep_chains ep_chain
    local -a del_tuples=()
    local -a del_ep_chains=()

    in_rules=$(nft -nn list chain ip kube_ovn_stateless_nat "$in_chain" 2>/dev/null || true)
    if [[ -n "$in_rules" ]]; then
        ep_chains=$(grep -oE "${in_chain}_ep_[0-9a-f]+" <<< "$in_rules" | sort -u || true)
        if [[ -n "$ep_chains" ]]; then
            while IFS= read -r ep_chain; do
                [[ -z "$ep_chain" ]] && continue
                local ep_rules ep_tuple
                ep_rules=$(nft -nn list chain ip kube_ovn_stateless_nat "$ep_chain" 2>/dev/null || true)
                ep_tuple=$(stateless_dnat_collect_chain_tuples "$ep_rules" "$protocol")
                if [[ -n "$ep_tuple" ]]; then
                    del_tuples+=("$ep_tuple")
                fi
                del_ep_chains+=("$ep_chain")
            done <<< "$ep_chains"
        else
            local single_tuple
            single_tuple=$(stateless_dnat_collect_chain_tuples "$in_rules" "$protocol")
            if [[ -n "$single_tuple" ]]; then
                del_tuples+=("$single_tuple")
            fi
        fi
    fi

    nft_del_safe "delete element ip kube_ovn_stateless_nat sl_dnat_in { $protocol . $port . $eip }" || return 1

    # 先清理反向出向映射再删发现链（in_chain/ep_chain），避免中途失败重试时丢失后端元组导致 out_chain 无法删除
    local tuple b_ip b_port
    for tuple in "${del_tuples[@]}"; do
        IFS=':' read -r b_ip b_port <<< "$tuple"
        nft_del_safe "delete element ip kube_ovn_stateless_nat sl_dnat_out { $protocol . $b_port . $b_ip }" || return 1
        nft_del_safe "delete element ip kube_ovn_stateless_nat sl_notrack_tuples { $protocol . $b_port . $b_ip }" || true
    done
    if [[ -n "$internal_ip" && -n "$internal_port" ]] && stateless_ipv4 "$internal_ip" && stateless_port "$internal_port"; then
        internal_port=$((10#$internal_port))
        nft_del_safe "delete element ip kube_ovn_stateless_nat sl_dnat_out { $protocol . $internal_port . $internal_ip }" || return 1
        nft_del_safe "delete element ip kube_ovn_stateless_nat sl_notrack_tuples { $protocol . $internal_port . $internal_ip }" || true
    fi

    nft_del_safe "delete chain ip kube_ovn_stateless_nat $in_chain" || return 1
    for ep_chain in "${del_ep_chains[@]}"; do
        nft_del_safe "delete chain ip kube_ovn_stateless_nat $ep_chain" || return 1
    done
    nft_del_safe "delete chain ip kube_ovn_stateless_nat $out_chain" || return 1
    (del_dnat "$rule") || return 1
}

function stateless_dnat_del() {
    local rule
    for rule in "$@"; do
        stateless_dnat_del_rule "$rule" || return 1
    done
}

opt=$1
shift
case $opt in
    stateless-init) stateless_init "$@" ;;
    stateless-fip-add) stateless_fip_add "$@" ;;
    stateless-fip-del) stateless_fip_del "$@" ;;
    stateless-dnat-add) stateless_dnat_add "$@" ;;
    stateless-dnat-del) stateless_dnat_del "$@" ;;
    init)
        # get user interfaces if provided from input
        # Use "$*" so manual invocations like `init net1, net2` (with whitespace
        # after the comma, as documented in show_help) get re-joined into a single
        # comma-separated argument. Controller-driven calls always pass a single
        # pre-joined arg, so behavior is unchanged for them.
        init "$*"
        ;;
    subnet-route-add)
        echo "subnet-route-add $*"
        add_vpc_internal_route "$@"
        ;;
    subnet-route-del)
        echo "subnet-route-del $*"
        del_vpc_internal_route "$@"
        ;;
    eip-add)
        echo "eip-add $*"
        add_eip "$@"
        ;;
    eip-del)
        echo "eip-del $*"
        del_eip "$@"
        ;;
    eip-metrics-sync)
        sync_eip_metrics "$@"
        ;;
    eip-metrics-get)
        nft -j list counters ip "$EIP_METRICS_TABLE"
        ;;
    vip-addr-sync)
        echo "vip-addr-sync $*"
        vip_addr_sync "$@"
        ;;
    dnat-add)
        echo "dnat-add $*"
        add_dnat "$@"
        ;;
    dnat-del)
        echo "dnat-del $*"
        del_dnat "$@"
        ;;
    nft-dnat-map-add)
        echo "nft-dnat-map-add $*"
        add_nft_dnat_map "$@"
        ;;
    nft-dnat-map-del)
        echo "nft-dnat-map-del $*"
        del_nft_dnat_map "$@"
        ;;
    nft-lanvip-sync)
        echo "nft-lanvip-sync $*"
        sync_nft_lanvip "$@"
        ;;
    snat-add)
        echo "snat-add $*"
        add_snat "$@"
        ;;
    snat-del)
        echo "snat-del $*"
        del_snat "$@"
        ;;
    floating-ip-add)
        echo "floating-ip-add $*"
        add_floating_ip "$@"
        ;;
    floating-ip-del)
        echo "floating-ip-del $*"
        del_floating_ip "$@"
        ;;
    hairpin-snat-set)
        echo "hairpin-snat-set $*"
        hairpin_snat_mode "$@"
        ;;
    tcp-connlimit-set)
        echo "tcp-connlimit-set $*"
        tcp_connlimit_set "$@"
        ;;
    tcp-syn-limit-set)
        echo "tcp-syn-limit-set $*"
        tcp_syn_limit_set "$@"
        ;;
    get-iptables-version)
        echo "get-iptables-version $*"
        get_iptables_version "$@"
        ;;
    check-inited)
        # Exit status is the answer: 0 when this Pod holds the chains the data plane needs.
        check_inited
        ;;
    help|--help|-h)
        show_help
        ;;
    eip-ingress-qos-add)
        echo "eip-ingress-qos-add $*"
        eip_ingress_qos_add "$@"
        ;;
    eip-egress-qos-add)
        echo "eip-egress-qos-add $*"
        eip_egress_qos_add "$@"
        ;;
    eip-ingress-qos-del)
        echo "eip-ingress-qos-del $*"
        eip_ingress_qos_del "$@"
        ;;
    eip-egress-qos-del)
        echo "eip-egress-qos-del $*"
        eip_egress_qos_del "$@"
        ;;
    qos-add)
        echo "qos-add $*"
        qos_add "$@"
        ;;
    qos-del)
        echo "qos-del $*"
        qos_del "$@"
        ;;
    *)
        echo "Unknown command: $opt"
        echo ""
        show_help
        exit 1
        ;;
esac
