//go:build linux

package daemon

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/containernetworking/plugins/pkg/ns"
	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/klog/v2"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
	"github.com/kubeovn/kube-ovn/pkg/ovs"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

const (
	// routedVethNetlinkProtocol is a dedicated rtnetlink protocol identifier
	// outside standard reserved rt_protos, used to tag kernel policy rules and
	// routes managed by routed-veth so stateless reconciliation never touches manual rules.
	routedVethNetlinkProtocol = 198

	// Policy rule priority constants for routed-veth WAN tables (e.g. bond0.2000..2009).
	routedVethMainLookupPriority    = 1 // After local, before host ISP source rules.
	routedVethRulePriorityBase      = 10000
	routedVethRulePriorityVlanBase  = 2000
	routedVethRulePriorityRange     = 10
	routedVethLinuxMainRulePriority = 32766
)

type routedVethSubnetConfig struct {
	subnetName string
	cidr       *net.IPNet
	device     string
	gateway    net.IP
	table      int
	priority   int
}

type routedVethRuleKey struct {
	src               string
	dst               string
	table             int
	priority          int
	suppressPrefixlen int
}

type routedVethDefaultRouteKey struct {
	table   int
	ifindex int
	gw      string
}

type routedVethMainRouteKey struct {
	dst     string
	ifindex int
	gw      string
}

func (c *Controller) reconcileNatGwRoutedVeth() {
	c.reconcileRoutedVethSubnets()
	c.reconcileRoutedVethPods()
}

func (c *Controller) reconcileRoutedVethSubnets() {
	if c.subnetsLister == nil {
		return
	}
	subnets, err := c.subnetsLister.List(labels.SelectorFromSet(labels.Set{
		util.NadMacvlanTypeLabel: "true",
	}))
	if err != nil {
		klog.Errorf("routed-veth: failed to list subnets on node %s: %v", c.config.NodeName, err)
		return
	}
	sort.Slice(subnets, func(i, j int) bool {
		return subnets[i].Name < subnets[j].Name
	})

	desiredRules := make(map[routedVethRuleKey]*netlink.Rule)
	desiredRoutes := make(map[routedVethDefaultRouteKey]*netlink.Route)
	tableOwners := make(map[int]routedVethSubnetConfig)
	hadTransientError := false

	for _, subnet := range subnets {
		cfg, managed, err := resolveMacvlanSubnetRoutedVethConfig(subnet)
		if err != nil {
			klog.Errorf("routed-veth: invalid config for subnet %s on node %s: %v", subnet.Name, c.config.NodeName, err)
			continue
		}
		if !managed || cfg == nil {
			continue
		}

		wanLink, err := netlink.LinkByName(cfg.device)
		if err != nil {
			var linkNotFound netlink.LinkNotFoundError
			if !errors.As(err, &linkNotFound) && !isNetlinkNotExist(err) {
				klog.Errorf("routed-veth: lookup WAN device %s for subnet %s: %v", cfg.device, cfg.subnetName, err)
				hadTransientError = true
			}
			continue
		}

		if existing, conflict := tableOwners[cfg.table]; conflict {
			if existing.device != cfg.device || !existing.gateway.Equal(cfg.gateway) {
				klog.Errorf("routed-veth: subnet %s (device=%s, gw=%s) conflicts with subnet %s (device=%s, gw=%s) on table %d; set %s explicitly",
					cfg.subnetName, cfg.device, cfg.gateway.String(),
					existing.subnetName, existing.device, existing.gateway.String(),
					cfg.table, util.VpcNatGatewayWanTableAnnotation)
				continue
			}
		} else {
			tableOwners[cfg.table] = *cfg
		}

		if err := ensureRoutedVethSysctls("", cfg.device); err != nil {
			klog.Errorf("routed-veth: failed to configure sysctls on %s for subnet %s: %v", cfg.device, cfg.subnetName, err)
			hadTransientError = true
			continue
		}

		hasNonRoutedVeth, err := hasNonRoutedVethDefaultRoute(cfg.table)
		if err != nil {
			klog.Errorf("routed-veth: failed to inspect default routes in table %d for subnet %s: %v", cfg.table, cfg.subnetName, err)
			hadTransientError = true
			continue
		}
		if hasNonRoutedVeth {
			klog.Errorf("routed-veth: table %d already has a non-proto-%d default route, skipping subnet %s", cfg.table, routedVethNetlinkProtocol, cfg.subnetName)
			continue
		}

		if err := ensureRoutedVethDefaultRoute(wanLink.Attrs().Index, cfg); err != nil {
			klog.Errorf("routed-veth: failed to ensure default route for subnet %s (table=%d, dev=%s, gw=%s): %v",
				cfg.subnetName, cfg.table, cfg.device, cfg.gateway.String(), err)
			hadTransientError = true
			continue
		}

		desiredRoutes[routedVethDefaultRouteKey{
			table:   cfg.table,
			ifindex: wanLink.Attrs().Index,
			gw:      cfg.gateway.String(),
		}] = newRoutedVethDefaultRoute(wanLink.Attrs().Index, cfg)

		suppressRule := newRoutedVethSuppressMainRule(cfg.cidr)
		tableRule := newRoutedVethSubnetRule(cfg.cidr, cfg.table, cfg.priority)
		for _, rule := range []*netlink.Rule{suppressRule, tableRule} {
			if err := ensureRoutedVethRule(rule); err != nil {
				klog.Errorf("routed-veth: failed to ensure policy rule for subnet %s (src=%s, table=%d, pref=%d): %v",
					cfg.subnetName, cfg.cidr.String(), rule.Table, rule.Priority, err)
				hadTransientError = true
				continue
			}
			desiredRules[ruleKeyFromNetlink(rule)] = rule
		}
	}

	if hadTransientError {
		return
	}

	cleanupStaleRoutedVethSubnetState(desiredRules, desiredRoutes)
}

func (c *Controller) reconcileRoutedVethPods() {
	pods, err := c.podsLister.List(labels.SelectorFromSet(labels.Set{
		util.VpcNatGatewayLabel: "true",
	}))
	if err != nil {
		klog.Errorf("routed-veth: failed to list NAT gateway pods on node %s: %v", c.config.NodeName, err)
		return
	}

	eips, err := c.iptablesEipsLister.List(labels.Everything())
	if err != nil {
		klog.Errorf("routed-veth: failed to list iptables-eips on node %s: %v", c.config.NodeName, err)
		return
	}

	eipsByGw := make(map[string][]string)
	for _, eip := range eips {
		if eip.Spec.NatGwDp == "" || eip.Spec.V4ip == "" || !eip.Status.Ready {
			continue
		}
		eipsByGw[eip.Spec.NatGwDp] = append(eipsByGw[eip.Spec.NatGwDp], eip.Spec.V4ip)
	}

	desiredMainRoutes := make(map[routedVethMainRouteKey]struct{})
	// A draining Pod must not write routes over its replacement. Protect only
	// already-installed EIP routes on the old Pod UID's host veth.
	drainingRoutes := make(map[string]map[string]bool)
	hadTransientError := false

	for _, pod := range pods {
		if pod.Spec.NodeName == c.config.NodeName && util.IsNatGwDraining(pod) {
			ips := make(map[string]bool)
			for _, ip := range eipsByGw[pod.Labels[util.VpcNatGatewayNameLabel]] {
				ips[ip] = true
			}
			drainingRoutes[util.GenNatGwHostVethAlias(string(pod.UID), util.NatGwExternalInterface)] = ips
			continue
		}
		if pod.Spec.NodeName != c.config.NodeName || pod.Status.Phase != corev1.PodRunning || pod.DeletionTimestamp != nil {
			continue
		}
		if !util.IsNatGwRoutedVethMode(pod.Annotations) {
			c.setRoutedVethPodExternalReady(pod, false)
			continue
		}
		natGwName := pod.Labels[util.VpcNatGatewayNameLabel]
		if natGwName == "" {
			klog.Errorf("routed-veth: NAT GW pod %s/%s missing label %s", pod.Namespace, pod.Name, util.VpcNatGatewayNameLabel)
			hadTransientError = true
			continue
		}

		gwEIPs := eipsByGw[natGwName]
		routes, err := c.reconcileRoutedVethPod(pod, gwEIPs)
		if err != nil {
			klog.Errorf("routed-veth: failed to reconcile pod %s/%s (gw=%s): %v", pod.Namespace, pod.Name, natGwName, err)
			c.setRoutedVethPodExternalReady(pod, false)
			hadTransientError = true
			continue
		}
		c.setRoutedVethPodExternalReady(pod, true)
		for _, rk := range routes {
			desiredMainRoutes[rk] = struct{}{}
		}
	}

	if hadTransientError {
		return
	}

	cleanupStaleRoutedVethMainRoutes(desiredMainRoutes, drainingRoutes)
}

func (c *Controller) setRoutedVethPodExternalReady(pod *corev1.Pod, ready bool) {
	if pod.Annotations[util.VpcNatGatewayExternalReadyAnnotation] == strconv.FormatBool(ready) {
		return
	}
	patch := util.KVPatch{util.VpcNatGatewayExternalReadyAnnotation: strconv.FormatBool(ready)}
	if err := util.PatchAnnotations(c.config.KubeClient.CoreV1().Pods(pod.Namespace), pod.Name, patch); err != nil {
		klog.Errorf("routed-veth: failed to set external readiness for pod %s/%s to %t: %v", pod.Namespace, pod.Name, ready, err)
	}
}

func resolveMacvlanSubnetRoutedVethConfig(subnet *kubeovnv1.Subnet) (*routedVethSubnetConfig, bool, error) {
	if subnet == nil {
		return nil, false, nil
	}
	device := strings.TrimSpace(subnet.Annotations[util.NadMacvlanMasterAnnotation])
	if device == "" {
		return nil, false, nil
	}

	cidr, err := extractIPv4CIDR(subnet.Spec.CIDRBlock)
	if err != nil {
		return nil, false, nil
	}
	gwIP := extractIPv4Gateway(subnet.Spec.Gateway)
	if gwIP == nil {
		return nil, true, fmt.Errorf("invalid IPv4 gateway %q", subnet.Spec.Gateway)
	}

	var table int
	if tableStr := strings.TrimSpace(subnet.Annotations[util.VpcNatGatewayWanTableAnnotation]); tableStr != "" {
		parsed, err := strconv.Atoi(tableStr)
		if err != nil || !util.IsValidRoutedVethWanTable(parsed) {
			return nil, true, fmt.Errorf("invalid %s=%q", util.VpcNatGatewayWanTableAnnotation, tableStr)
		}
		table = parsed
	} else {
		parsed, ok := util.ParseRoutedVethWanTableFromDevice(device)
		if !ok {
			return nil, false, nil
		}
		table = parsed
	}

	return &routedVethSubnetConfig{
		subnetName: subnet.Name,
		cidr:       cidr,
		device:     device,
		gateway:    gwIP,
		table:      table,
		priority:   routedVethRulePriority(table),
	}, true, nil
}

func extractIPv4CIDR(cidrBlock string) (*net.IPNet, error) {
	for _, part := range strings.Split(cidrBlock, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		_, ipNet, err := net.ParseCIDR(part)
		if err == nil && ipNet.IP.To4() != nil {
			ipNet.IP = ipNet.IP.Mask(ipNet.Mask)
			return ipNet, nil
		}
	}
	return nil, errors.New("no IPv4 CIDR found")
}

func extractIPv4Gateway(gateway string) net.IP {
	for _, part := range strings.Split(gateway, ",") {
		part = strings.TrimSpace(part)
		if ip := net.ParseIP(part).To4(); ip != nil {
			return ip
		}
	}
	return nil
}

func routedVethRulePriority(table int) int {
	if table >= routedVethRulePriorityVlanBase && table < routedVethRulePriorityVlanBase+routedVethRulePriorityRange {
		return routedVethRulePriorityBase + table
	}
	if table+routedVethRulePriorityBase < routedVethLinuxMainRulePriority {
		return routedVethRulePriorityBase + table
	}
	return routedVethRulePriorityBase + routedVethRulePriorityVlanBase + (table % routedVethRulePriorityRange)
}

func inferPodEth0Provider(pod *corev1.Pod) string {
	defaultNet := strings.TrimSpace(pod.Annotations[util.DefaultNetworkAnnotation])
	if defaultNet == "" {
		return util.OvnProvider
	}
	parts := strings.Split(defaultNet, "/")
	if len(parts) == 2 && parts[0] != "" && parts[1] != "" {
		return fmt.Sprintf("%s.%s.%s", parts[1], parts[0], util.OvnProvider)
	}
	return util.OvnProvider
}

func inspectPodNet1(podNetns string) (peerIfindex int, net1IP net.IP, err error) {
	podNS, err := ns.GetNS(podNetns)
	if err != nil {
		return 0, nil, fmt.Errorf("open netns %q: %w", podNetns, err)
	}
	defer podNS.Close()

	err = podNS.Do(func(_ ns.NetNS) error {
		link, err := netlink.LinkByName(util.NatGwExternalInterface)
		if err != nil {
			return fmt.Errorf("find %s in netns %q: %w", util.NatGwExternalInterface, podNetns, err)
		}
		veth, ok := link.(*netlink.Veth)
		if !ok {
			return fmt.Errorf("interface %s in netns %q is not a veth", util.NatGwExternalInterface, podNetns)
		}
		if veth.ParentIndex <= 0 {
			return fmt.Errorf("interface %s in netns %q has invalid peer index %d", util.NatGwExternalInterface, podNetns, veth.ParentIndex)
		}
		peerIfindex = veth.ParentIndex

		addrs, err := netlink.AddrList(link, netlink.FAMILY_V4)
		if err != nil {
			return fmt.Errorf("list IPv4 addresses on %s: %w", util.NatGwExternalInterface, err)
		}
		for _, addr := range addrs {
			if ip4 := addr.IP.To4(); ip4 != nil && !ip4.IsLoopback() {
				net1IP = ip4
				break
			}
		}
		return nil
	})
	if err != nil {
		return 0, nil, err
	}
	return peerIfindex, net1IP, nil
}

// deriveRoutedVethTransportPair deterministically derives a host-unique /30 link-local
// point-to-point pair from 169.254.192.0/18 based on the host veth ifindex.
func deriveRoutedVethTransportPair(hostIfindex int) (hostIP, podIP net.IP) {
	slot := (hostIfindex % 4095) + 1
	octet3 := byte((192 + (slot >> 6)) & 0xff)
	octet4 := byte(((slot & 0x3f) << 2) & 0xff)
	hostIP = net.IPv4(169, 254, octet3, octet4+1).To4()
	podIP = net.IPv4(169, 254, octet3, octet4+2).To4()
	return hostIP, podIP
}

func ensureRoutedVethPointToPoint(podNetns string, hostVeth *netlink.Veth, hostIP, podIP net.IP) error {
	mask := net.CIDRMask(30, 32)
	hostAddr := &netlink.Addr{IPNet: &net.IPNet{IP: hostIP, Mask: mask}}
	if err := netlink.AddrReplace(hostVeth, hostAddr); err != nil {
		return fmt.Errorf("replace host transport addr %s on %s: %w", hostAddr.String(), hostVeth.Attrs().Name, err)
	}

	podNS, err := ns.GetNS(podNetns)
	if err != nil {
		return fmt.Errorf("open netns %q: %w", podNetns, err)
	}
	defer podNS.Close()

	return podNS.Do(func(_ ns.NetNS) error {
		link, err := netlink.LinkByName(util.NatGwExternalInterface)
		if err != nil {
			return fmt.Errorf("find %s in netns %q: %w", util.NatGwExternalInterface, podNetns, err)
		}
		podAddr := &netlink.Addr{IPNet: &net.IPNet{IP: podIP, Mask: mask}}
		if err := netlink.AddrReplace(link, podAddr); err != nil {
			return fmt.Errorf("replace pod transport addr %s on %s: %w", podAddr.String(), util.NatGwExternalInterface, err)
		}
		defaultRoute := &netlink.Route{
			LinkIndex: link.Attrs().Index,
			Dst:       &net.IPNet{IP: net.IPv4zero, Mask: net.CIDRMask(0, 32)},
			Gw:        hostIP,
		}
		if err := netlink.RouteReplace(defaultRoute); err != nil {
			return fmt.Errorf("replace pod default route via %s dev %s: %w", hostIP.String(), util.NatGwExternalInterface, err)
		}
		return nil
	})
}

func (c *Controller) reconcileRoutedVethPod(pod *corev1.Pod, eips []string) ([]routedVethMainRouteKey, error) {
	eth0Provider := inferPodEth0Provider(pod)
	portName := ovs.PodNameToPortName(pod.Name, pod.Namespace, eth0Provider)
	podNetns, err := ovs.GetInterfacePodNs(portName)
	if err != nil {
		return nil, fmt.Errorf("get pod netns for %s: %w", portName, err)
	}
	if podNetns == "" {
		return nil, fmt.Errorf("empty pod netns for %s", portName)
	}

	peerIfindex, net1IP, err := inspectPodNet1(podNetns)
	if err != nil {
		return nil, err
	}

	hostLink, err := netlink.LinkByIndex(peerIfindex)
	if err != nil {
		return nil, fmt.Errorf("lookup host peer ifindex %d: %w", peerIfindex, err)
	}
	hostVeth, ok := hostLink.(*netlink.Veth)
	if !ok {
		return nil, fmt.Errorf("host peer %s (ifindex %d) is not a veth", hostLink.Attrs().Name, peerIfindex)
	}
	if hostVeth.Attrs().MasterIndex != 0 {
		return nil, fmt.Errorf("host peer %s is attached to master index %d, expected unbridged routed-veth", hostVeth.Attrs().Name, hostVeth.Attrs().MasterIndex)
	}

	hostIP, derivedPodIP := deriveRoutedVethTransportPair(hostVeth.Index)
	if net1IP == nil || net1IP.Equal(derivedPodIP) {
		if err := ensureRoutedVethPointToPoint(podNetns, hostVeth, hostIP, derivedPodIP); err != nil {
			return nil, err
		}
		net1IP = derivedPodIP
	}

	if err := ensureRoutedVethSysctls(hostVeth.Attrs().Name, ""); err != nil {
		return nil, err
	}

	var mainRoutes []routedVethMainRouteKey
	for _, eipStr := range eips {
		eip := net.ParseIP(eipStr).To4()
		if eip == nil {
			klog.Errorf("routed-veth: invalid IPv4 EIP %q for pod %s/%s", eipStr, pod.Namespace, pod.Name)
			continue
		}
		eipDst := &net.IPNet{IP: eip, Mask: net.CIDRMask(32, 32)}
		route := &netlink.Route{
			LinkIndex: hostVeth.Index,
			Dst:       eipDst,
			Gw:        net1IP,
			Table:     unix.RT_TABLE_MAIN,
			Protocol:  netlink.RouteProtocol(routedVethNetlinkProtocol),
		}
		if err := netlink.RouteReplace(route); err != nil {
			return nil, fmt.Errorf("replace main EIP route %s via %s dev %s: %w", eipDst.String(), net1IP.String(), hostVeth.Attrs().Name, err)
		}
		mainRoutes = append(mainRoutes, routedVethMainRouteKey{
			dst:     eipDst.String(),
			ifindex: hostVeth.Index,
			gw:      net1IP.String(),
		})
	}

	// Write ifalias last: speaker treats its presence as the readiness signal that
	// host return routes are already in place.
	desiredAlias := util.GenNatGwHostVethAlias(string(pod.UID), util.NatGwExternalInterface)
	if desiredAlias != "" && hostVeth.Attrs().Alias != desiredAlias {
		if err := netlink.LinkSetAlias(hostVeth, desiredAlias); err != nil {
			return nil, fmt.Errorf("set alias %q on %s: %w", desiredAlias, hostVeth.Attrs().Name, err)
		}
		klog.Infof("routed-veth: set ifalias %q on host peer %s for pod %s/%s", desiredAlias, hostVeth.Attrs().Name, pod.Namespace, pod.Name)
	}
	return mainRoutes, nil
}

func ensureRoutedVethSysctls(hostVethName, wanDevice string) error {
	ipForwardPath := "/proc/sys/net/ipv4/ip_forward"
	if cur, err := os.ReadFile(ipForwardPath); err != nil {
		klog.Warningf("routed-veth: failed to read %s: %v", ipForwardPath, err)
	} else if strings.TrimSpace(string(cur)) != "1" {
		if err := writeSysctl(ipForwardPath, "1"); err != nil {
			return fmt.Errorf("enable ip_forward: %w", err)
		}
	}
	for _, dev := range []string{hostVethName, wanDevice} {
		if dev == "" {
			continue
		}
		path := filepath.Join("/proc/sys/net/ipv4/conf", dev, "rp_filter")
		cur, err := os.ReadFile(path) // #nosec G304 - dev is a validated netlink device name
		if err != nil {
			klog.Warningf("routed-veth: failed to read %s: %v", path, err)
			continue
		}
		if strings.TrimSpace(string(cur)) == "1" {
			if err := writeSysctl(path, "2"); err != nil {
				klog.Warningf("routed-veth: cannot set %s from 1 to 2 (read-only /proc/sys?): %v", path, err)
			}
		}
	}
	return nil
}

func writeSysctl(path, value string) error {
	return os.WriteFile(path, []byte(value), 0o600)
}

func hasNonRoutedVethDefaultRoute(table int) (bool, error) {
	routes, err := netlink.RouteListFiltered(netlink.FAMILY_V4, &netlink.Route{
		Table: table,
	}, netlink.RT_FILTER_TABLE)
	if err != nil {
		return false, err
	}
	for i := range routes {
		rt := routes[i]
		if rt.Dst == nil || rt.Dst.String() == "0.0.0.0/0" {
			if rt.Protocol != netlink.RouteProtocol(routedVethNetlinkProtocol) {
				return true, nil
			}
		}
	}
	return false, nil
}

func newRoutedVethDefaultRoute(wanIfindex int, cfg *routedVethSubnetConfig) *netlink.Route {
	return &netlink.Route{
		LinkIndex: wanIfindex,
		Dst:       &net.IPNet{IP: net.IPv4zero, Mask: net.CIDRMask(0, 32)},
		Gw:        cfg.gateway,
		Table:     cfg.table,
		Flags:     int(netlink.FLAG_ONLINK),
		Protocol:  netlink.RouteProtocol(routedVethNetlinkProtocol),
	}
}

func ensureRoutedVethDefaultRoute(wanIfindex int, cfg *routedVethSubnetConfig) error {
	route := newRoutedVethDefaultRoute(wanIfindex, cfg)
	if err := netlink.RouteReplace(route); err != nil {
		return fmt.Errorf("replace default route via %s in table %d: %w", cfg.gateway.String(), cfg.table, err)
	}
	return nil
}

func newRoutedVethSuppressMainRule(cidr *net.IPNet) *netlink.Rule {
	rule := netlink.NewRule()
	rule.Family = netlink.FAMILY_V4
	rule.Src = cidr
	rule.Table = unix.RT_TABLE_MAIN
	rule.SuppressPrefixlen = 0
	rule.Priority = routedVethMainLookupPriority
	rule.Protocol = routedVethNetlinkProtocol
	return rule
}

func newRoutedVethSubnetRule(cidr *net.IPNet, wanTable, priority int) *netlink.Rule {
	rule := netlink.NewRule()
	rule.Family = netlink.FAMILY_V4
	rule.Src = cidr
	rule.Table = wanTable
	rule.Priority = priority
	rule.Protocol = routedVethNetlinkProtocol
	return rule
}

func ruleKeyFromNetlink(r *netlink.Rule) routedVethRuleKey {
	src := ""
	if r.Src != nil {
		src = r.Src.String()
	}
	dst := ""
	if r.Dst != nil {
		dst = r.Dst.String()
	}
	return routedVethRuleKey{
		src:               src,
		dst:               dst,
		table:             r.Table,
		priority:          r.Priority,
		suppressPrefixlen: r.SuppressPrefixlen,
	}
}

func ensureRoutedVethRule(rule *netlink.Rule) error {
	existing, err := netlink.RuleListFiltered(netlink.FAMILY_V4, &netlink.Rule{
		Priority: rule.Priority,
	}, netlink.RT_FILTER_PRIORITY)
	if err != nil {
		return fmt.Errorf("list policy rules at priority %d: %w", rule.Priority, err)
	}
	wantKey := ruleKeyFromNetlink(rule)
	for i := range existing {
		r := existing[i]
		if r.Protocol == routedVethNetlinkProtocol && ruleKeyFromNetlink(&r) == wantKey {
			return nil
		}
	}
	if err := netlink.RuleAdd(rule); err != nil {
		return fmt.Errorf("add policy rule from %s lookup %d pref %d proto %d: %w", wantKey.src, rule.Table, rule.Priority, routedVethNetlinkProtocol, err)
	}
	return nil
}

func cleanupStaleRoutedVethSubnetState(desiredRules map[routedVethRuleKey]*netlink.Rule, desiredRoutes map[routedVethDefaultRouteKey]*netlink.Route) {
	rules, err := netlink.RuleList(netlink.FAMILY_V4)
	if err != nil {
		klog.Errorf("routed-veth: failed to list IPv4 policy rules for cleanup: %v", err)
	} else {
		for i := range rules {
			r := rules[i]
			if r.Protocol != routedVethNetlinkProtocol {
				continue
			}
			key := ruleKeyFromNetlink(&r)
			if _, keep := desiredRules[key]; keep {
				continue
			}
			if err := netlink.RuleDel(&r); err != nil && !isNetlinkNotExist(err) {
				klog.Errorf("routed-veth: failed to delete stale rule from %s lookup %d pref %d proto %d: %v",
					key.src, r.Table, r.Priority, routedVethNetlinkProtocol, err)
			}
		}
	}

	routes, err := netlink.RouteListFiltered(netlink.FAMILY_V4, &netlink.Route{
		Table:    unix.RT_TABLE_UNSPEC,
		Protocol: netlink.RouteProtocol(routedVethNetlinkProtocol),
	}, netlink.RT_FILTER_TABLE|netlink.RT_FILTER_PROTOCOL)
	if err != nil {
		klog.Errorf("routed-veth: failed to list proto %d routes for cleanup: %v", routedVethNetlinkProtocol, err)
		return
	}
	for i := range routes {
		rt := routes[i]
		if rt.Table == unix.RT_TABLE_MAIN {
			continue
		}
		if rt.Dst == nil || rt.Dst.String() == "0.0.0.0/0" {
			gw := ""
			if rt.Gw != nil {
				gw = rt.Gw.String()
			}
			key := routedVethDefaultRouteKey{
				table:   rt.Table,
				ifindex: rt.LinkIndex,
				gw:      gw,
			}
			if _, keep := desiredRoutes[key]; keep {
				continue
			}
		}
		if err := netlink.RouteDel(&rt); err != nil && !isNetlinkNotExist(err) {
			klog.Errorf("routed-veth: failed to delete stale default route in table %d proto %d: %v",
				rt.Table, routedVethNetlinkProtocol, err)
		}
	}
}

func cleanupStaleRoutedVethMainRoutes(desiredMainRoutes map[routedVethMainRouteKey]struct{}, drainingRoutes map[string]map[string]bool) {
	routes, err := netlink.RouteListFiltered(netlink.FAMILY_V4, &netlink.Route{
		Table:    unix.RT_TABLE_MAIN,
		Protocol: netlink.RouteProtocol(routedVethNetlinkProtocol),
	}, netlink.RT_FILTER_TABLE|netlink.RT_FILTER_PROTOCOL)
	if err != nil {
		klog.Errorf("routed-veth: failed to list main table proto %d routes for cleanup: %v", routedVethNetlinkProtocol, err)
		return
	}
	for i := range routes {
		rt := routes[i]
		if rt.Dst == nil || rt.Dst.IP.To4() == nil {
			continue
		}
		ones, bits := rt.Dst.Mask.Size()
		if ones != 32 || bits != 32 {
			continue
		}
		gw := ""
		if rt.Gw != nil {
			gw = rt.Gw.String()
		}
		key := routedVethMainRouteKey{
			dst:     rt.Dst.String(),
			ifindex: rt.LinkIndex,
			gw:      gw,
		}
		if _, keep := desiredMainRoutes[key]; keep {
			continue
		}
		if len(drainingRoutes) != 0 {
			link, err := netlink.LinkByIndex(rt.LinkIndex)
			if err != nil {
				klog.Errorf("routed-veth: cannot verify draining veth %d for route %s: %v", rt.LinkIndex, rt.Dst, err)
				continue
			}
			if drainingRoutes[link.Attrs().Alias][rt.Dst.IP.String()] {
				continue
			}
		}
		if err := netlink.RouteDel(&rt); err != nil && !isNetlinkNotExist(err) {
			klog.Errorf("routed-veth: failed to delete stale main route %s proto %d: %v",
				rt.Dst.String(), routedVethNetlinkProtocol, err)
		}
	}
}

func isNetlinkNotExist(err error) bool {
	return os.IsNotExist(err) || errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ESRCH)
}
