#!/usr/bin/env bash
set -euo pipefail

# Reproduce a Linux kernel bug that corrupts the outer UDP checksum of Geneve
# packets, and check the two configuration workarounds.
#
# Trigger: a TCP stream is received with GRO (the aggregate overflows into
# frag_list), forwarded into a Geneve tunnel with outer UDP checksum (the
# kube-ovn default, --encap-checksum=true) and sent through a bond. The bond
# splits the frag_list skb into GSO skbs that still need segmentation, the
# slave segments them again, and __skb_udp_tunnel_segment() mistakes the
# checksum written by the first pass for a pseudo-header seed. The receiver
# drops the packets as UdpInCsumErrors.
#
# Workarounds checked:
#   - ethtool -K bond0 tx-udp_tnl-csum-segmentation off
#   - no outer UDP checksum (--encap-checksum=false), which also keeps
#     segmentation offloaded to the slave
#   - tx off on the geneve device (--set-geneve-tx-off=true)
#
# Topology, all in throwaway network namespaces (host config is not touched,
# only the bonding/geneve/veth modules get loaded):
#   src --veth--> rtr [GRO in, geneve0 over bond0(r_sl)] --veth--> wire(bridge) --veth--> dst
#
# Limits: veth stands in for the NIC (second pass is full software GSO, not
# partial GSO) and a kernel geneve device stands in for OVS/OVN.
#
# Usage: sudo hack/test-geneve-gso-csum.sh
# Runs all eight on/off combinations of the three settings. Exits non-zero if
# any combination other than the default (all on) shows checksum errors.

for tool in ip ethtool tcpdump nstat socat; do
  command -v "$tool" >/dev/null || { echo "missing tool: $tool" >&2; exit 2; }
done
[ "$(id -u)" -eq 0 ] || { echo "must run as root" >&2; exit 2; }

NS="src rtr wire dst"
TMP=$(mktemp -d)
cleanup() {
  for n in $NS; do ip netns del "gc_$n" 2>/dev/null || true; done
  rm -rf "$TMP"
}
trap cleanup EXIT
cleanup; mkdir -p "$TMP"
for n in $NS; do ip netns add "gc_$n"; ip -n "gc_$n" link set lo up; done
X() { local n=$1; shift; ip netns exec "gc_$n" "$@"; }

ip link add s0 netns gc_src type veth peer name r_in netns gc_rtr
ip link add r_sl netns gc_rtr type veth peer name w0 netns gc_wire
ip link add w1 netns gc_wire type veth peer name d_ul netns gc_dst

# src: emit MSS-sized packets so the router's GRO has something to merge
X src ip addr add 10.1.0.2/24 dev s0
X src ip link set s0 up
X src ip route add default via 10.1.0.1
X src ethtool -K s0 tso off gso off >/dev/null

# rtr: GRO on ingress, a bond that cannot send frag_list, geneve on top
X rtr ip addr add 10.1.0.1/24 dev r_in
X rtr ip link set r_in up
X rtr ethtool -K r_in gro on >/dev/null
X rtr sysctl -qw net.ipv4.ip_forward=1
X rtr ip link add bond0 type bond mode active-backup miimon 100
X rtr ip link set r_sl master bond0
X rtr ip link set bond0 mtu 1700 up
X rtr ip addr add 192.168.96.3/24 dev bond0
X rtr ethtool -K bond0 tx-scatter-gather-fraglist off >/dev/null
# The slave cannot take tunnel-csum GSO skbs as they are, so the kernel
# segments a second time there, like on NICs that only do partial GSO.
X rtr ethtool -K r_sl tx-udp_tnl-csum-segmentation off >/dev/null

# wire: plain L2. w1 has no tx checksum offload, so packets leave fully
# checksummed and dst really verifies the outer UDP checksum.
X wire ip link add br0 type bridge
for d in w0 w1; do X wire ip link set "$d" mtu 1700 master br0 up; done
X wire ip link set br0 mtu 1700 up
X wire ethtool -K w1 tx off >/dev/null

X dst ip link set d_ul mtu 1700 up
X dst ip addr add 192.168.96.2/24 dev d_ul

mk_geneve() { # $1 = udpcsum|noudpcsum
  X rtr ip link del geneve0 2>/dev/null || true
  X dst ip link del geneve0 2>/dev/null || true
  X rtr ip link add geneve0 type geneve id 100 remote 192.168.96.2 "$1"
  X dst ip link add geneve0 type geneve id 100 remote 192.168.96.3 "$1"
  X rtr ip addr add 10.2.0.1/24 dev geneve0
  X rtr ip link set geneve0 up
  X dst ip addr add 10.2.0.2/24 dev geneve0
  X dst ip link set geneve0 up
  X dst ip route replace 10.1.0.0/24 via 10.2.0.1
}
cnt() { X "$1" nstat -az "$2" | awk -v k="$2" '$1==k{print $2}'; }

SIZE=$((64 * 1024 * 1024))
ERRS=0
run_case() { # $1 geneve csum option, $2 bond0 tnl-csum-segmentation on|off, $3 geneve tx on|off
  mk_geneve "$1"
  X rtr ethtool -K bond0 tx-udp_tnl-csum-segmentation "$2" >/dev/null
  X rtr ethtool -K geneve0 tx "$3" >/dev/null
  sleep 2
  X src ping -c1 -W2 10.2.0.2 >/dev/null
  local e0 cap rcv
  e0=$(cnt dst UdpInCsumErrors)
  # Largest frame handed to the slave: above the MTU means segmentation is
  # left to the "NIC". ip netns does not isolate PIDs, so kill by PID only
  # (no X here: a backgrounded shell function would hide tcpdump's PID).
  ip netns exec gc_rtr tcpdump -i r_sl -nn -q 'udp port 6081' >"$TMP/cap" 2>/dev/null &
  cap=$!
  X dst sh -c "timeout 30 socat -u TCP-LISTEN:5001,reuseaddr - | wc -c" >"$TMP/rx" &
  rcv=$!
  sleep 1
  X src sh -c "head -c $SIZE /dev/zero | timeout 30 socat -u - TCP:10.2.0.2:5001" || true
  wait "$rcv" || true
  kill "$cap" 2>/dev/null || true
  wait "$cap" 2>/dev/null || true
  ERRS=$(($(cnt dst UdpInCsumErrors) - e0))
  printf 'encap-csum=%-3s bond-csum-seg=%-3s geneve-tx=%-3s rx=%-9s UdpInCsumErrors=%-6s max_frame_to_slave=%s\n' \
    "$([ "$1" = udpcsum ] && echo on || echo off)" "$2" "$3" \
    "$(cat "$TMP/rx")" "$ERRS" "$(awk '{l=$NF} l>m{m=l} END{print m+0}' "$TMP/cap")"
}

echo "kernel $(uname -r), $SIZE bytes per case"
affected=no
failed=0
# Only the default combination (all on) hits the bug; every other one must be clean.
for _ in 1 2 3; do
  for csum in udpcsum noudpcsum; do
    for bond in on off; do
      for tx in on off; do
        run_case "$csum" "$bond" "$tx"
        if [ "$csum$bond$tx" = udpcsumonon ]; then
          [ "$ERRS" -eq 0 ] || affected=yes
        else
          [ "$ERRS" -eq 0 ] || failed=1
        fi
      done
    done
  done
done
echo "kernel affected: $affected"
[ "$failed" -eq 0 ] || { echo "FAIL: a non-default combination shows checksum errors" >&2; exit 1; }
