# Geneve outer UDP checksum errors with GRO, forwarding and bonding

A Linux kernel bug can make a node send Geneve packets with a wrong outer UDP
checksum. The peer drops them and counts `UdpInCsumErrors`; TCP throughput of
the affected flows collapses. Kube-OVN enables the outer checksum by default
(`ovn-encap-csum=true`), so the default configuration is exposed.

## When it happens

All of these must hold on the sending node:

- The traffic is forwarded, not locally generated: TCP packets are received
  with GRO and the aggregate overflows into `frag_list` (more than
  `MAX_SKB_FRAGS`, 17 by default, segments).
- The packets are encapsulated in a tunnel with outer UDP checksum.
- The tunnel underlay is a device that cannot send `frag_list` skbs but
  advertises `tx-udp_tnl-csum-segmentation`, typically a bond.
- The device below it cannot take the resulting GSO packets as they are, for
  example a NIC that supports `tx-udp_tnl-csum-segmentation` only through
  partial GSO.

It was observed on Ubuntu 24.04 `6.8.0-151-generic` with traffic entering
through a VLAN on the bond and leaving through Geneve on the same bond. Locally
generated traffic on the same nodes was not affected.

## Cause

The bond splits the `frag_list` packet into several large packets that still
need segmentation, and the kernel segments them again on the slave. Both passes
run `__skb_udp_tunnel_segment()`. It expects the UDP checksum field to hold a
pseudo-header seed on entry, but writes a complete checksum on exit, also for
packets that are going to be segmented again. The second pass therefore starts
from a wrong seed, and every final segment carries a checksum that is off by a
constant.

The same code is present in upstream `v6.8` and `v7.4-rc1`.

## Diagnose

On the receiving node the counter grows while the flow is running:

```bash
nstat -az UdpInCsumErrors
```

In a capture taken on the receiving node, the dropped packets have a correct
inner TCP checksum and a wrong outer UDP checksum.

## Workarounds

Pick one. All three were checked with the reproduction script below; the first
one was also verified on the affected production nodes.

| Workaround | Where | Cost |
| --- | --- | --- |
| Segment completely on the bond | host | software segmentation of tunnel traffic with outer checksum |
| Disable the outer UDP checksum | Kube-OVN | inner checksum validation on the receiver; segmentation stays offloaded |
| Disable tx offload on the tunnel device | Kube-OVN | software segmentation and checksumming of all tunnel traffic |

### Segment completely on the bond

```bash
ethtool -K bond0 tx-udp_tnl-csum-segmentation off
```

The bond then segments the packets down to the MSS in one pass. All tunnel
traffic with outer checksum is segmented in software on that node, which costs
CPU. The setting is lost on reboot unless it is made persistent in the host
network configuration.

### Disable the outer UDP checksum

| Install method | Setting |
| --- | --- |
| `install.sh` | `ENCAP_CHECKSUM=false` |
| `charts/kube-ovn` | `func.ENCAP_CHECKSUM=false` |
| `charts/kube-ovn-v2` | `features.enableEncapChecksum=false` |

This sets `--encap-checksum=false` on `kube-ovn-cni`, which writes
`ovn-encap-csum=false` to Open vSwitch on every start. Changing the value by
hand with `ovs-vsctl` does not survive a `kube-ovn-cni` restart.

The bond and NIC offload settings stay as they are. Without the outer
checksum the tunnel packets no longer need `tx-udp_tnl-csum-segmentation`; the
NIC segments them with `tx-udp_tnl-segmentation`, which must be `on`:

```bash
ethtool -k <bond slave> | grep tx-udp_tnl-segmentation
```

The setting applies to the packets a node receives, not to the packets it
sends: `ovn-encap-csum` is published in the chassis encap options, and the
other nodes use it to configure their tunnel port towards this node. To stop
the errors in one direction, change the receiving node; all directions are
covered once every node has the new value. With an IPv4 underlay, nodes with
different values interoperate, because a receiver accepts both.

Consider before disabling:

- Without the outer checksum the receiver has to validate the inner checksum.
  NICs that do not offload this for Geneve do it in software, which costs CPU
  on the receiving node. This cost has not been measured.
- The Geneve and outer UDP headers are no longer covered by a checksum. The
  inner TCP/UDP checksum still covers the payload.
- With an IPv6 underlay the receiver must accept zero checksums. OVS enables
  this when it creates the tunnel device through netlink; check with
  `ip -d link show genev_sys_6081 | grep udp6zerocsumrx`. Not tested.
- Whether peers briefly interrupt traffic while they update the tunnel port
  option has not been checked.

### Disable tx offload on the tunnel device

| Install method | Setting |
| --- | --- |
| `install.sh` | `SET_GENEVE_TX_OFF=true` |
| `charts/kube-ovn` | `func.SET_GENEVE_TX_OFF=true` |
| `charts/kube-ovn-v2` | `features.SET_GENEVE_TX_OFF=true` |

`kube-ovn-cni` then runs `ethtool -K genev_sys_6081 tx off` once on start. If
the device does not exist yet, the step is skipped without an error, and the
setting is not reapplied when the device is recreated; check with
`ethtool -k genev_sys_6081 | grep tx-checksumming`. Packets are segmented on
the tunnel device before encapsulation, so the bug is not triggered, but every
tunnel packet is segmented and checksummed in software. It is the most
expensive of the three; use it only if the other two are not possible.

## Reproduce

`hack/test-geneve-gso-csum.sh` rebuilds the packet path with network
namespaces, veth, a bond and a kernel geneve device. It needs root and does not
change the host network configuration.

```bash
sudo hack/test-geneve-gso-csum.sh
```

It runs all eight on/off combinations of the three settings three times and
exits non-zero if any combination other than the default shows checksum
errors. One round on `7.0.0-44-generic`:

```text
encap-csum=on  bond-csum-seg=on  geneve-tx=on  rx=67108864  UdpInCsumErrors=249    max_frame_to_slave=1522
encap-csum=on  bond-csum-seg=on  geneve-tx=off rx=67108864  UdpInCsumErrors=0      max_frame_to_slave=1522
encap-csum=on  bond-csum-seg=off geneve-tx=on  rx=67108864  UdpInCsumErrors=0      max_frame_to_slave=1522
encap-csum=on  bond-csum-seg=off geneve-tx=off rx=67108864  UdpInCsumErrors=0      max_frame_to_slave=1522
encap-csum=off bond-csum-seg=on  geneve-tx=on  rx=67108864  UdpInCsumErrors=0      max_frame_to_slave=24690
encap-csum=off bond-csum-seg=on  geneve-tx=off rx=67108864  UdpInCsumErrors=0      max_frame_to_slave=1522
encap-csum=off bond-csum-seg=off geneve-tx=on  rx=67108864  UdpInCsumErrors=0      max_frame_to_slave=24690
encap-csum=off bond-csum-seg=off geneve-tx=off rx=67108864  UdpInCsumErrors=0      max_frame_to_slave=1522
```

`encap-csum` is `--encap-checksum`, `bond-csum-seg` is the bond's
`tx-udp_tnl-csum-segmentation`, and `geneve-tx` is the inverse of
`--set-geneve-tx-off`. Only the default, all on, shows errors. With
`encap-csum=off` the bond setting makes no difference, so a node that already
has the bond workaround can switch without touching it.

`max_frame_to_slave` above the MTU means the bond passed large packets down and
left segmentation to the lower device.

The script uses veth instead of a NIC, so the second segmentation is full
software GSO rather than partial GSO, and a kernel geneve device instead of
OVS/OVN. The number of errors varies between runs, and a single round of the
bug case occasionally shows none.
