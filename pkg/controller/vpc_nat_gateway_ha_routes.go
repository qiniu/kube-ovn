package controller

import (
	"fmt"
	"maps"
	"slices"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	set "k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
	"github.com/kubeovn/kube-ovn/pkg/ovs"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

// reconcileNatGwHA elects the active replica of an HA gateway, routes the traffic to it and
// takes the EIPs from the other replicas, under the role lock of the gateway, so that an EIP
// added meanwhile goes to the replica that is active once this returns.
func (c *Controller) reconcileNatGwHA(gw *kubeovnv1.VpcNatGateway, pods []*corev1.Pod) error {
	return c.withNatGwRoleLock(gw.Name, func() error {
		// Elect the active replica first in ActiveBackup mode, the routes point to it alone
		active, err := c.reconcileNatGwActiveBackup(gw, pods)
		if err != nil {
			klog.Errorf("failed to elect the active instance of nat gw %s: %v", gw.Name, err)
			return err
		}
		// Reconcile routes to the NAT gateways so that the traffic from internal subnets is routed to it
		if err = c.reconcileVpcNatGatewayOVNRoutes(gw, pods, active); err != nil {
			klog.Errorf("failed to reconcile OVN routes for nat gw %s: %v", gw.Name, err)
			return err
		}
		if c.gwNftableLbSvcEnabled() {
			desired, _, err := c.desiredNatGwVipState(gw.Name, nil)
			if err != nil {
				return err
			}
			vipPods := pods
			if util.IsNatGwActiveBackup(gw) {
				vipPods = nil
				if active != nil {
					vipPods = []*corev1.Pod{active}
				}
			}
			if err := c.applyNatGwVipRoutes(gw, desired, vipPods); err != nil {
				klog.Errorf("failed to reconcile VIP routes for NAT gateway %s: %v", gw.Name, err)
				return err
			}
		}
		return nil
	})
}

// reconcileVpcNatGatewayOVNRoutes reconciles OVN routing policies for VPC NAT Gateways.
// It creates policy-based routes for traffic from specified internal CIDRs,
// directing them to NAT gateway instances (with BFD-based automatic failover if enabled).
// Stale routes (and stale BFD entries) are removed during the reconciliation process.
// pods must be the freshly read gateway Pods, see Controller.listNatGwPods. In ActiveBackup mode,
// active is the only replica the traffic is routed to.
func (c *Controller) reconcileVpcNatGatewayOVNRoutes(gw *kubeovnv1.VpcNatGateway, pods []*corev1.Pod, active *corev1.Pod) error {
	internalCIDRs, missing, err := resolveInternalCIDRs(c.subnetsLister, gw.Spec.InternalSubnets)
	if err != nil {
		return err
	}
	var missingSubnetErr error
	if len(missing) != 0 {
		// Reconcile with the CIDRs that still exist before retrying. A deleted subnet must
		// stop contributing its old reroute/drop policy even while another selector is absent.
		missingSubnetErr = fmt.Errorf("NAT gateway %s waiting for internal subnets %v", gw.Name, missing)
	}

	// Retrieve the VPC in which the gateway is running
	vpc, err := c.vpcsLister.Get(gw.Spec.Vpc)
	if err != nil {
		klog.Errorf("failed to get vpc %s: %v", gw.Spec.Vpc, err)
		return err
	}

	// Collect the BFD IP(s) if it's enabled on the NAT gateway
	var bfdIP string
	if gw.Spec.BFD.Enabled {
		bfdIP = vpc.Status.BFDPort.IP
	}

	// Split the BFD IP into IPv4 and IPv6 components
	bfdIPv4, bfdIPv6 := util.SplitStringIP(bfdIP)
	bfdIPs := map[int]string{4: bfdIPv4, 6: bfdIPv6}

	// Collect nexthop IPs from running gateway pods
	nextHops := natGwHANextHops(gw, pods)

	// Group internal CIDRs and nexthops by address family
	cidrsByAF, nextHopsByAF := util.GroupInternalCIDRsAndNextHops(internalCIDRs, nextHops)
	_, policyNextHopsByAF := util.GroupInternalCIDRsAndNextHops(internalCIDRs, natGwPolicyNextHops(gw, nextHops, active))

	// Process each address family
	for _, af := range []int{4, 6} {
		if err := c.reconcileVpcNatGatewayOVNRoutesAF(gw, af, vpc.Status.BFDPort.Name, bfdIPs[af], cidrsByAF[af], nextHopsByAF[af], policyNextHopsByAF[af]); err != nil {
			return err
		}
	}
	return missingSubnetErr
}

func natGwHANextHops(gw *kubeovnv1.VpcNatGateway, pods []*corev1.Pod) map[string]string {
	hops := map[string]string{}
	if !gw.DeletionTimestamp.IsZero() || !util.IsNatGwHAMode(gw) {
		return hops
	}
	for _, pod := range pods {
		if pod.Status.Phase != corev1.PodRunning || pod.DeletionTimestamp != nil {
			continue
		}
		if natGwPodNeedsActiveActiveConntrackRollout(gw, pod) {
			continue
		}
		if natGwPodPendingInit(pod) || (!gw.Spec.BFD.Enabled && !podReady(pod)) {
			continue
		}
		for _, address := range pod.Status.PodIPs {
			hops[address.IP] = address.IP
		}
	}
	return hops
}

func natGwPolicyNextHops(gw *kubeovnv1.VpcNatGateway, nextHops map[string]string, active *corev1.Pod) map[string]string {
	if !util.IsNatGwActiveBackup(gw) {
		return nextHops
	}
	if active == nil {
		return nil
	}
	hops := map[string]string{}
	for _, address := range active.Status.PodIPs {
		if ip, ok := nextHops[address.IP]; ok {
			hops[ip] = ip
		}
	}
	return hops
}

// reconcileVpcNatGatewayOVNRoutesAF reconciles OVN routing policies and BFD sessions for a specific address family.
// BFD sessions are kept with every replica in nextHopsAF, so that a standby replica is known healthy
// before it is elected, while the traffic is routed to policyNextHopsAF only.
func (c *Controller) reconcileVpcNatGatewayOVNRoutesAF(gw *kubeovnv1.VpcNatGateway, af int, bfdLrp, bfdIP string, internalCIDRsAF []string, nextHopsAF, policyNextHopsAF map[string]string) error {
	externalIDs := map[string]string{
		ovs.ExternalIDVendor:        util.CniTypeName,
		ovs.ExternalIDVpcNatGateway: gw.Name,
		"af":                        strconv.Itoa(af),
	}

	// Reconcile BFD sessions for this address family
	bfdIDs, err := reconcileGatewayBFDWithCleanup(c.OVNNbClient,
		bfdIP, bfdLrp,
		set.New(slices.Collect(maps.Values(nextHopsAF))...),
		gw.Spec.BFD.MinTX, gw.Spec.BFD.MinRX, gw.Spec.BFD.Multiplier, externalIDs,
	)
	if err != nil {
		klog.Errorf("failed to reconcile BFD for nat gw %s af %d: %v", gw.Name, af, err)
		return err
	}

	// Keep BFD up even before the first election and on gateways that only serve
	// EIPs. The probe policy references the sessions but cannot match traffic.
	probeHops := natGwStandbyNextHops(nextHopsAF, policyNextHopsAF)
	if len(internalCIDRsAF) == 0 {
		probeHops = nextHopsAF
	}
	if bfdIP == "" {
		probeHops = nil
	}
	if err := reconcileNatGatewayProbePolicy(c.OVNNbClient, gw.Name, gw.Spec.Vpc, af, bfdIDs, probeHops, externalIDs); err != nil {
		klog.Errorf("failed to reconcile probe policy for NAT gateway %s IPv%d: %v", gw.Name, af, err)
		return err
	}

	// Reconcile the OVN policy routes for this address family
	bfdEnabled := gw.Spec.BFD.Enabled && util.IsNatGwHAMode(gw) && gw.DeletionTimestamp.IsZero()
	if err := reconcileNatGatewayPolicies(c.OVNNbClient,
		gw.Name, gw.Spec.Vpc, af, bfdEnabled, bfdIDs, internalCIDRsAF, policyNextHopsAF, externalIDs,
	); err != nil {
		klog.Errorf("failed to reconcile policies for nat gw %s af %d: %v", gw.Name, af, err)
		return err
	}

	return nil
}

// natGwStandbyNextHops returns the next hops of nextHops the traffic is not routed to.
func natGwStandbyNextHops(nextHops, policyNextHops map[string]string) map[string]string {
	standby := make(map[string]string)
	for node, ip := range nextHops {
		if _, ok := policyNextHops[node]; !ok {
			standby[node] = ip
		}
	}
	return standby
}
