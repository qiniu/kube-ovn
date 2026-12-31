package controller

import (
	"fmt"
	"maps"
	"slices"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	set "k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"

	kubeovnv1lister "github.com/kubeovn/kube-ovn/pkg/client/listers/kubeovn/v1"
	"github.com/kubeovn/kube-ovn/pkg/ovsdb/ovnnb"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

var (
	// Default resource requirements for gateway containers

	gwConntrackdResourceCPU    = resource.MustParse("100m")
	gwConntrackdResourceMemory = resource.MustParse("100Mi")
	gwResourceEphemeralStorage = resource.MustParse("1Gi")
)

type gatewayBFDClient interface {
	FindBFD(externalIDs map[string]string) ([]ovnnb.BFD, error)
	CreateBFD(lrpName, dstIP string, minRx, minTx, detectMult int, externalIDs map[string]string) (*ovnnb.BFD, error)
	UpdateBFD(bfd *ovnnb.BFD, fields ...any) error
	DeleteBFD(uuid string) error
}

type gatewayPolicyClient interface {
	ListLogicalRouterPolicies(lrName string, priority int, externalIDs map[string]string, ignoreExtIDEmptyValue bool) ([]*ovnnb.LogicalRouterPolicy, error)
	UpdateLogicalRouterPolicy(policy *ovnnb.LogicalRouterPolicy, fields ...any) error
	DeleteLogicalRouterPolicyByUUID(lrName, uuid string) error
	DeleteLogicalRouterPolicies(lrName string, priority int, externalIDs map[string]string) error
	AddLogicalRouterPolicy(lrName string, priority int, match, action string, nextHops, bfdSessions []string, externalIDs map[string]string) error
}

// natGwConntrackSyncInterface is the NAT gateway interface attached to the gateway subnet, the
// only network every replica of a gateway shares. Conntrack entries are synchronized over it.
const natGwConntrackSyncInterface = "eth0"

// genNatGwConntrackdContainer creates a conntrackd container for HA NAT gateways. The daemon
// multicasts the conntrack entries of its own Pod to the other replicas and writes the entries it
// receives straight into the kernel table, so that any replica can translate a flow NATed by
// another one.
//
// Only the IPv4 TCP, UDP and ICMP entries are synchronized, over an IPv4 channel: these are the
// flows the gateway translates.
//
// The container shares the Pod network namespace, and therefore the conntrack table, with the
// vpc-nat-gw container. It runs from the NAT gateway image, which is the one shipping
// conntrack-tools.
//
// Parameters:
//   - image: NAT gateway container image
//   - group: IPv4 multicast group used to synchronize entries
//   - port: UDP port used to synchronize entries
//
// Returns a container specification ready to be added to a pod template.
func genNatGwConntrackdContainer(image, group string, port int32) corev1.Container {
	return corev1.Container{
		Name:            "conntrackd",
		Image:           image,
		ImagePullPolicy: corev1.PullIfNotPresent,
		Command:         []string{"bash", "/kube-ovn/start-conntrackd.sh"},
		Env: []corev1.EnvVar{
			{
				// Addresses conntrackd picks the source of the multicast socket from. They are
				// the ones of the gateway subnet interface, never an EIP: EIPs move between
				// replicas. The script keeps the IPv4 one, which a dual-stack subnet does not
				// necessarily list first.
				Name: "POD_IPS",
				ValueFrom: &corev1.EnvVarSource{
					FieldRef: &corev1.ObjectFieldSelector{
						FieldPath: "status.podIPs",
					},
				},
			},
			{
				Name:  "CONNTRACK_SYNC_INTERFACE",
				Value: natGwConntrackSyncInterface,
			},
			{
				Name:  "CONNTRACK_SYNC_GROUP",
				Value: group,
			},
			{
				Name:  "CONNTRACK_SYNC_PORT",
				Value: strconv.Itoa(int(port)),
			},
		},
		ReadinessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{
				// conntrackd -s only answers once the daemon is running and its socket is up.
				Command: []string{"conntrackd", "-s"},
			}},
			InitialDelaySeconds: 3,
			PeriodSeconds:       3,
			TimeoutSeconds:      10,
			FailureThreshold:    1,
		},
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    gwConntrackdResourceCPU,
				corev1.ResourceMemory: gwConntrackdResourceMemory,
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:              gwConntrackdResourceCPU,
				corev1.ResourceMemory:           gwConntrackdResourceMemory,
				corev1.ResourceEphemeralStorage: gwResourceEphemeralStorage,
			},
		},
		// conntrackd writes entries into the Pod conntrack table and tunes the netfilter sysctls
		// of the network namespace it shares with the gateway container.
		SecurityContext: &corev1.SecurityContext{
			Privileged:               new(true),
			AllowPrivilegeEscalation: new(true),
		},
	}
}

// resolveInternalCIDRs returns the IPv4 and IPv6 CIDRs of the named subnets and lists any missing subnets.
func resolveInternalCIDRs(subnetLister kubeovnv1lister.SubnetLister, subnetNames []string) (cidrs, missing []string, err error) {
	cidrs = make([]string, 0, len(subnetNames))
	for _, subnetName := range subnetNames {
		subnet, err := subnetLister.Get(subnetName)
		if k8serrors.IsNotFound(err) {
			missing = append(missing, subnetName)
			continue
		}
		if err != nil {
			return nil, nil, fmt.Errorf("read internal subnet %s: %w", subnetName, err)
		}
		if !subnet.DeletionTimestamp.IsZero() {
			continue
		}
		if subnet.Spec.CIDRBlock != "" {
			v4CIDR, v6CIDR := util.SplitStringIP(subnet.Spec.CIDRBlock)
			if v4CIDR != "" {
				cidrs = append(cidrs, v4CIDR)
			}
			if v6CIDR != "" {
				cidrs = append(cidrs, v6CIDR)
			}
		}
	}
	return cidrs, missing, nil
}

// reconcileGatewayBFD reconciles OVN BFD entries for a gateway.
// It creates BFD sessions for new nexthops, identifies stale sessions for cleanup,
// and returns the mapping of nexthop IPs to BFD UUIDs.
//
// Parameters:
//   - ovnClient: OVN northbound client for BFD operations
//   - bfdIP: BFD port IP (empty string disables BFD)
//   - lrpName: Logical router port name for BFD sessions
//   - nextHops: Set of nexthop IPs
//   - minTX, minRX, multiplier: BFD timing parameters
//   - externalIDs: External IDs for tagging BFD sessions
//
// Returns:
//   - bfdIDs: Set of active BFD UUIDs
//   - bfdMap: Map of nexthop IP to BFD UUID
//   - staleBFDIDs: Set of stale BFD UUIDs to delete
func reconcileGatewayBFD(
	ovnClient gatewayBFDClient,
	bfdIP string,
	lrpName string,
	nextHops set.Set[string],
	minTX, minRX, multiplier int32,
	externalIDs map[string]string,
) (bfdIDs set.Set[string], bfdMap map[string]string, staleBFDIDs set.Set[string], err error) {
	bfdList, err := ovnClient.FindBFD(externalIDs)
	if err != nil {
		klog.Error(err)
		return nil, nil, nil, err
	}

	bfdIDs = set.New[string]()
	staleBFDIDs = set.New[string]()
	bfdDstIPs := nextHops.Clone()
	bfdMap = make(map[string]string, bfdDstIPs.Len())

	// OVN receives at the Pod's transmit interval and transmits at the Pod's receive interval.
	ovnMinRx, ovnMinTx, detectMult := int(minTX), int(minRX), int(multiplier)

	// Process existing BFD sessions
	for i := range bfdList {
		bfd := &bfdList[i]
		if bfdIP == "" || bfd.LogicalPort != lrpName || !bfdDstIPs.Has(bfd.DstIP) {
			// Mark stale: either BFD disabled, wrong port, or nexthop no longer exists
			staleBFDIDs.Insert(bfd.UUID)
			continue
		}
		if !ptr.Equal(bfd.MinRx, &ovnMinRx) || !ptr.Equal(bfd.MinTx, &ovnMinTx) || !ptr.Equal(bfd.DetectMult, &detectMult) {
			bfd.MinRx, bfd.MinTx, bfd.DetectMult = &ovnMinRx, &ovnMinTx, &detectMult
			if err := ovnClient.UpdateBFD(bfd, &bfd.MinRx, &bfd.MinTx, &bfd.DetectMult); err != nil {
				klog.Errorf("failed to update BFD %s on port %s for peer %s, external IDs %v, min_rx=%d min_tx=%d detect_mult=%d: %v",
					bfd.UUID, lrpName, bfd.DstIP, externalIDs, ovnMinRx, ovnMinTx, detectMult, err)
				return nil, nil, nil, err
			}
		}
		bfdIDs.Insert(bfd.UUID)
		bfdMap[bfd.DstIP] = bfd.UUID
		bfdDstIPs.Delete(bfd.DstIP)
	}

	// Create BFD sessions for new nexthops
	if bfdIP != "" {
		for _, dstIP := range bfdDstIPs.UnsortedList() {
			bfd, err := ovnClient.CreateBFD(lrpName, dstIP, ovnMinRx, ovnMinTx, detectMult, externalIDs)
			if err != nil {
				klog.Error(err)
				return nil, nil, nil, err
			}
			klog.V(3).Infof("created BFD session for nexthop %s: UUID %s", dstIP, bfd.UUID)
			bfdIDs.Insert(bfd.UUID)
			bfdMap[bfd.DstIP] = bfd.UUID
		}
	}

	return bfdIDs, bfdMap, staleBFDIDs, nil
}

// cleanupStaleBFD deletes stale BFD sessions that are no longer needed.
func cleanupStaleBFD(ovnClient gatewayBFDClient, staleBFDIDs set.Set[string]) error {
	for _, bfdID := range staleBFDIDs.UnsortedList() {
		if err := ovnClient.DeleteBFD(bfdID); err != nil {
			klog.Errorf("failed to delete bfd %s: %v", bfdID, err)
			return err
		}
		klog.V(3).Infof("deleted stale BFD session %s", bfdID)
	}
	return nil
}

// reconcileGatewayBFDWithCleanup reconciles OVN BFD sessions for a gateway and cleans up stale sessions.
// This is a convenience wrapper around reconcileGatewayBFD that also handles cleanup.
//
// Parameters:
//   - ovnClient: OVN northbound client for BFD operations
//   - bfdIP: BFD port IP (empty string disables BFD)
//   - lrpName: Logical router port name for BFD sessions
//   - nextHops: Set of nexthop IPs
//   - minTX, minRX, multiplier: BFD timing parameters
//   - externalIDs: External IDs for tagging BFD sessions (should include gateway-specific identifiers)
//
// Returns:
//   - bfdIDs: Set of active BFD UUIDs
//   - error: Any error encountered during reconciliation or cleanup
func reconcileGatewayBFDWithCleanup(
	ovnClient gatewayBFDClient,
	bfdIP string,
	lrpName string,
	nextHops set.Set[string],
	minTX, minRX, multiplier int32,
	externalIDs map[string]string,
) (set.Set[string], error) {
	// Reconcile OVN BFD entries
	bfdIDs, _, staleBFDIDs, err := reconcileGatewayBFD(
		ovnClient,
		bfdIP,
		lrpName,
		nextHops,
		minTX,
		minRX,
		multiplier,
		externalIDs,
	)
	if err != nil {
		return nil, err
	}

	// Cleanup stale BFD sessions
	if err = cleanupStaleBFD(ovnClient, staleBFDIDs); err != nil {
		return nil, err
	}

	return bfdIDs, nil
}

// reconcileNatGatewayPolicies reconciles OVN logical router policies for NAT gateway routing.
// Uses policy-based routing with BFD sessions for automatic failover.
//
// Parameters:
//   - ovnClient: OVN northbound client for policy operations
//   - gwName: NAT gateway name (for logging)
//   - lrName: Logical router name
//   - af: Address family (4 for IPv4, 6 for IPv6)
//   - bfdEnabled: Whether BFD is enabled
//   - bfdIDs: Set of active BFD UUIDs
//   - internalCIDRs: List of internal CIDRs to route to the gateway
//   - nextHops: Map of node names to nexthop IPs
//   - externalIDs: External IDs for tagging policies
//
// Returns error if any OVN operation fails.
func reconcileNatGatewayPolicies(
	ovnClient gatewayPolicyClient,
	gwName string,
	lrName string,
	af int,
	bfdEnabled bool,
	bfdIDs set.Set[string],
	internalCIDRs []string,
	nextHops map[string]string,
	externalIDs map[string]string,
) error {
	// Install the fallback before removing the last usable reroute policy.
	if err := reconcileNatGatewayDropPolicies(ovnClient, gwName, lrName, af, bfdEnabled, internalCIDRs, externalIDs); err != nil {
		klog.Errorf("failed to reconcile drop policies for NAT gateway %s on %s (IPv%d): %v", gwName, lrName, af, err)
		return err
	}
	if len(internalCIDRs) == 0 || len(nextHops) == 0 {
		return ovnClient.DeleteLogicalRouterPolicies(lrName, util.NatGatewayPolicyPriority, externalIDs)
	}

	// Get existing main policies
	policies, err := ovnClient.ListLogicalRouterPolicies(lrName, util.NatGatewayPolicyPriority, externalIDs, false)
	if err != nil {
		klog.Error(err)
		return err
	}

	// Build match expressions for each internal CIDR
	matches := set.New[string]()
	for _, cidr := range internalCIDRs {
		matches.Insert(fmt.Sprintf("ip%d.src == %s", af, cidr))
	}

	bfdIPs := set.New(slices.Collect(maps.Values(nextHops))...)
	bfdSessions := bfdIDs.UnsortedList()

	// Update existing policies or mark for deletion
	for _, policy := range policies {
		if matches.Has(policy.Match) {
			// Policy exists, check if nexthops or BFD sessions need updating
			if !bfdIPs.Equal(set.New(policy.Nexthops...)) || !bfdIDs.Equal(set.New(policy.BFDSessions...)) {
				policy.Nexthops, policy.BFDSessions = bfdIPs.UnsortedList(), bfdSessions
				if err = ovnClient.UpdateLogicalRouterPolicy(policy, &policy.Nexthops, &policy.BFDSessions); err != nil {
					err = fmt.Errorf("failed to update bfd sessions of logical router policy %s: %w", policy.UUID, err)
					klog.Error(err)
					return err
				}
				klog.V(3).Infof("updated policy for NAT gateway %s: match %s, nexthops %v, bfdSessions %v", gwName, policy.Match, policy.Nexthops, policy.BFDSessions)
			}
			matches.Delete(policy.Match)
			continue
		}
		// Stale policy, delete it
		if err = ovnClient.DeleteLogicalRouterPolicyByUUID(lrName, policy.UUID); err != nil {
			err = fmt.Errorf("failed to delete ovn lr policy %q: %w", policy.Match, err)
			klog.Error(err)
			return err
		}
		klog.V(3).Infof("deleted policy for NAT gateway %s: match %s", gwName, policy.Match)
	}

	// Create missing policies
	for _, match := range matches.UnsortedList() {
		if err = ovnClient.AddLogicalRouterPolicy(lrName, util.NatGatewayPolicyPriority, match,
			ovnnb.LogicalRouterPolicyActionReroute, bfdIPs.UnsortedList(), bfdSessions, externalIDs); err != nil {
			klog.Error(err)
			return err
		}
		klog.V(3).Infof("added policy for NAT gateway %s: match %s, nexthops %v, bfdSessions %v", gwName, match, bfdIPs.UnsortedList(), bfdSessions)
	}

	return nil
}

func reconcileNatGatewayDropPolicies(ovnClient gatewayPolicyClient, gwName, lrName string, af int, bfdEnabled bool, internalCIDRs []string, externalIDs map[string]string) error {
	if !bfdEnabled || len(internalCIDRs) == 0 {
		return ovnClient.DeleteLogicalRouterPolicies(lrName, util.NatGatewayDropPolicyPriority, externalIDs)
	}
	// drop traffic if no nexthop is available
	policies, err := ovnClient.ListLogicalRouterPolicies(lrName, util.NatGatewayDropPolicyPriority, externalIDs, false)
	if err != nil {
		klog.Error(err)
		return err
	}
	matches := set.New[string]()
	for _, cidr := range internalCIDRs {
		matches.Insert(fmt.Sprintf("ip%d.src == %s", af, cidr))
	}
	for _, policy := range policies {
		if matches.Has(policy.Match) {
			matches.Delete(policy.Match)
			continue
		}
		if err = ovnClient.DeleteLogicalRouterPolicyByUUID(lrName, policy.UUID); err != nil {
			err = fmt.Errorf("failed to delete ovn lr policy %q: %w", policy.Match, err)
			klog.Error(err)
			return err
		}
		klog.V(3).Infof("deleted drop policy for NAT gateway %s: match %s", gwName, policy.Match)
	}
	for _, match := range matches.UnsortedList() {
		if err = ovnClient.AddLogicalRouterPolicy(lrName, util.NatGatewayDropPolicyPriority, match,
			ovnnb.LogicalRouterPolicyActionDrop, nil, nil, externalIDs); err != nil {
			klog.Error(err)
			return err
		}
		klog.V(3).Infof("added drop policy for NAT gateway %s: match %s", gwName, match)
	}
	return nil
}

// reconcileNatGatewayProbePolicy keeps the probe next hops referenced without
// forwarding any packet to them. Its match includes a gateway Pod IP so two
// gateways on the same logical router do not claim the same priority/match.
func reconcileNatGatewayProbePolicy(
	ovnClient gatewayPolicyClient, gwName, lrName string, af int, bfdIDs set.Set[string],
	probeHops, externalIDs map[string]string,
) error {
	if len(probeHops) == 0 {
		return ovnClient.DeleteLogicalRouterPolicies(lrName, util.NatGatewayStandbyPolicyPriority, externalIDs)
	}

	policies, err := ovnClient.ListLogicalRouterPolicies(lrName, util.NatGatewayStandbyPolicyPriority, externalIDs, false)
	if err != nil {
		klog.Error(err)
		return err
	}

	nextHops := set.New(slices.Collect(maps.Values(probeHops))...)
	ip := slices.Min(slices.Collect(maps.Values(probeHops)))
	match := fmt.Sprintf("ip%[1]d.src == %[2]s && ip%[1]d.src != %[2]s", af, ip)
	found := false
	for _, policy := range policies {
		if found || policy.Match != match {
			if err = ovnClient.DeleteLogicalRouterPolicyByUUID(lrName, policy.UUID); err != nil {
				err = fmt.Errorf("failed to delete ovn lr policy %q: %w", policy.Match, err)
				klog.Error(err)
				return err
			}
			klog.V(3).Infof("deleted standby policy for NAT gateway %s: match %s", gwName, policy.Match)
			continue
		}
		found = true
		if nextHops.Equal(set.New(policy.Nexthops...)) && bfdIDs.Equal(set.New(policy.BFDSessions...)) {
			continue
		}
		policy.Nexthops, policy.BFDSessions = nextHops.UnsortedList(), bfdIDs.UnsortedList()
		if err = ovnClient.UpdateLogicalRouterPolicy(policy, &policy.Nexthops, &policy.BFDSessions); err != nil {
			err = fmt.Errorf("failed to update standby logical router policy %s: %w", policy.UUID, err)
			klog.Error(err)
			return err
		}
		klog.V(3).Infof("updated standby policy for NAT gateway %s: match %s, nexthops %v", gwName, policy.Match, policy.Nexthops)
	}

	if !found {
		if err = ovnClient.AddLogicalRouterPolicy(lrName, util.NatGatewayStandbyPolicyPriority, match,
			ovnnb.LogicalRouterPolicyActionReroute, nextHops.UnsortedList(), bfdIDs.UnsortedList(), externalIDs); err != nil {
			klog.Error(err)
			return err
		}
		klog.V(3).Infof("added standby policy for NAT gateway %s: match %s, nexthops %v", gwName, match, nextHops.UnsortedList())
	}
	return nil
}
