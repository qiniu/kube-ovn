//go:build linux

package daemon

import (
	"errors"
	"net"
	"strings"
	"testing"

	"github.com/containernetworking/plugins/pkg/ns"
	"github.com/containernetworking/plugins/pkg/testutils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
	kubeovnlister "github.com/kubeovn/kube-ovn/pkg/client/listers/kubeovn/v1"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

func isNetnsPermissionErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, unix.EPERM) || errors.Is(err, unix.EACCES) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "operation not permitted") || strings.Contains(msg, "permission denied")
}

func TestDeriveRoutedVethTransportPair(t *testing.T) {
	seen := make(map[string]int)
	for ifindex := 1; ifindex <= 500; ifindex++ {
		hostIP, podIP := deriveRoutedVethTransportPair(ifindex)
		if hostIP == nil || podIP == nil {
			t.Fatalf("ifindex=%d returned nil IP", ifindex)
		}
		if hostIP.Equal(podIP) {
			t.Fatalf("ifindex=%d: hostIP and podIP must differ (%s)", ifindex, hostIP)
		}
		if prev, exists := seen[hostIP.String()]; exists {
			t.Fatalf("ifindex=%d collided with ifindex=%d on hostIP %s", ifindex, prev, hostIP)
		}
		seen[hostIP.String()] = ifindex
		_, subnet, err := net.ParseCIDR(hostIP.String() + "/30")
		if err != nil {
			t.Fatalf("ifindex=%d: parse CIDR: %v", ifindex, err)
		}
		if !subnet.Contains(podIP) {
			t.Fatalf("ifindex=%d: %s and %s not in same /30", ifindex, hostIP, podIP)
		}
	}
}

func TestRoutedVethRulePriority(t *testing.T) {
	cases := []struct {
		table int
		want  int
	}{
		{table: 2000, want: 12000},
		{table: 2001, want: 12002},
		{table: 2002, want: 12004},
		{table: 2009, want: 12018},
		{table: 1, want: 12020},
		{table: 100, want: 12218},
		{table: 10373, want: 32764},
		{table: 10374, want: 12020},
		{table: 50000, want: 29034},
		{table: 50003, want: 29040},
	}
	for _, tc := range cases {
		if got := routedVethMainRulePriority(tc.table); got != tc.want {
			t.Fatalf("routedVethMainRulePriority(%d) = %d, want %d", tc.table, got, tc.want)
		}
	}
}

func TestResolveMacvlanSubnetRoutedVethConfig(t *testing.T) {
	t.Run("macvlan vlan subinterface derives device, gateway, cidr and table", func(t *testing.T) {
		subnet := &kubeovnv1.Subnet{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "ext-vlan2000",
				Labels: map[string]string{util.NadMacvlanTypeLabel: "true"},
				Annotations: map[string]string{
					util.NadMacvlanMasterAnnotation: "bond0.2000",
				},
			},
			Spec: kubeovnv1.SubnetSpec{
				CIDRBlock: "198.51.100.0/24",
				Gateway:   "198.51.100.1",
			},
		}
		cfg, managed, err := resolveMacvlanSubnetRoutedVethConfig(subnet)
		require.NoError(t, err)
		require.True(t, managed)
		require.NotNil(t, cfg)
		assert.Equal(t, "bond0.2000", cfg.device)
		assert.Equal(t, "198.51.100.0/24", cfg.cidr.String())
		assert.Equal(t, "198.51.100.1", cfg.gateway.String())
		assert.Equal(t, 2000, cfg.table)
		assert.Equal(t, 12000, cfg.mainPriority)
	})

	t.Run("explicit wan table overrides vlan suffix", func(t *testing.T) {
		subnet := &kubeovnv1.Subnet{
			ObjectMeta: metav1.ObjectMeta{
				Name: "ext-explicit",
				Annotations: map[string]string{
					util.NadMacvlanMasterAnnotation:      "eth1",
					util.VpcNatGatewayWanTableAnnotation: "2050",
				},
			},
			Spec: kubeovnv1.SubnetSpec{
				CIDRBlock: "192.0.2.0/24",
				Gateway:   "192.0.2.1",
			},
		}
		cfg, managed, err := resolveMacvlanSubnetRoutedVethConfig(subnet)
		require.NoError(t, err)
		require.True(t, managed)
		assert.Equal(t, 2050, cfg.table)
		assert.Equal(t, 16118, cfg.mainPriority)
	})

	t.Run("non-macvlan subnet is ignored", func(t *testing.T) {
		subnet := &kubeovnv1.Subnet{
			ObjectMeta: metav1.ObjectMeta{Name: "ovn-default"},
			Spec: kubeovnv1.SubnetSpec{
				CIDRBlock: "10.16.0.0/16",
				Gateway:   "10.16.0.1",
			},
		}
		cfg, managed, err := resolveMacvlanSubnetRoutedVethConfig(subnet)
		require.NoError(t, err)
		assert.False(t, managed)
		assert.Nil(t, cfg)
	})
}

func TestRoutedVethStatelessSubnetNetns(t *testing.T) {
	hasRule := func(rules []netlink.Rule, src, dst string, table, priority, suppress int, proto uint8) bool {
		for _, r := range rules {
			rSrc := ""
			if r.Src != nil {
				rSrc = r.Src.String()
			}
			rDst := ""
			if r.Dst != nil {
				rDst = r.Dst.String()
			}
			if rSrc == src && rDst == dst && r.Table == table && r.Priority == priority && r.SuppressPrefixlen == suppress && r.Protocol == proto {
				return true
			}
		}
		return false
	}

	testNS, err := testutils.NewNS()
	if isNetnsPermissionErr(err) {
		t.Skipf("skipping isolated netns test without mount/namespace privileges: %v", err)
	}
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = testNS.Close()
		_ = testutils.UnmountNS(testNS)
	})

	err = testNS.Do(func(_ ns.NetNS) error {
		wanLink := &netlink.Dummy{LinkAttrs: netlink.LinkAttrs{Name: "bond0.2000"}}
		if err := netlink.LinkAdd(wanLink); err != nil {
			if isNetnsPermissionErr(err) {
				t.Skipf("skipping isolated netns test without CAP_NET_ADMIN: %v", err)
			}
			require.NoError(t, err)
		}
		require.NoError(t, netlink.LinkSetUp(wanLink))

		// 手工规则与旧前置规则使用同一优先级，用于验证清理时会检查协议号。
		manualRule := netlink.NewRule()
		manualRule.Family = netlink.FAMILY_V4
		manualRule.Src = &net.IPNet{IP: net.ParseIP("117.149.249.75"), Mask: net.CIDRMask(32, 32)}
		manualRule.Table = 20173
		manualRule.Priority = 11999
		require.NoError(t, netlink.RuleAdd(manualRule))

		subnetIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
		extSubnet := &kubeovnv1.Subnet{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "ext-vlan2000",
				Labels: map[string]string{util.NadMacvlanTypeLabel: "true"},
				Annotations: map[string]string{
					util.NadMacvlanMasterAnnotation: "bond0.2000",
				},
			},
			Spec: kubeovnv1.SubnetSpec{
				CIDRBlock: "198.51.100.0/24",
				Gateway:   "198.51.100.1",
			},
		}
		require.NoError(t, subnetIndexer.Add(extSubnet))

		c := &Controller{
			config:        &Configuration{NodeName: "test-node"},
			subnetsLister: kubeovnlister.NewSubnetLister(subnetIndexer),
		}

		// 模拟从旧版本升级：网卡带有本机地址，内核已有旧的 11999/12000 规则。
		addr, err := netlink.ParseAddr("198.51.100.2/24")
		require.NoError(t, err)
		require.NoError(t, netlink.AddrAdd(wanLink, addr))
		_, cidr, err := net.ParseCIDR(extSubnet.Spec.CIDRBlock)
		require.NoError(t, err)
		require.NoError(t, netlink.RuleAdd(newRoutedVethSuppressMainRule(cidr, 11999)))
		require.NoError(t, netlink.RuleAdd(newRoutedVethSubnetRule(cidr, 2000, 12000)))
		c.reconcileRoutedVethSubnets()

		rules, err := netlink.RuleList(netlink.FAMILY_V4)
		require.NoError(t, err)
		assert.False(t, hasRule(rules, cidr.String(), cidr.String(), unix.RT_TABLE_MAIN, 11999, 31, routedVethNetlinkProtocol))
		assert.False(t, hasRule(rules, cidr.String(), "", 2000, 12000, -1, routedVethNetlinkProtocol))
		assert.True(t, hasRule(rules, "198.51.100.0/24", "198.51.100.0/24", unix.RT_TABLE_MAIN, 12000, 31, routedVethNetlinkProtocol))
		assert.True(t, hasRule(rules, "198.51.100.0/24", "", 2000, 12001, -1, routedVethNetlinkProtocol))
		assert.True(t, hasRule(rules, "117.149.249.75/32", "", 20173, 11999, -1, unix.RTPROT_UNSPEC))

		routes2000, err := netlink.RouteListFiltered(netlink.FAMILY_V4, &netlink.Route{Table: 2000}, netlink.RT_FILTER_TABLE)
		require.NoError(t, err)
		require.Len(t, routes2000, 1)
		assert.Equal(t, "198.51.100.1", routes2000[0].Gw.String())
		assert.Equal(t, netlink.RouteProtocol(routedVethNetlinkProtocol), routes2000[0].Protocol)

		// 删除子网后回收新规则和默认路由，同优先级的手工规则继续保留。
		require.NoError(t, subnetIndexer.Delete(extSubnet))
		c.reconcileRoutedVethSubnets()

		rulesAfter, err := netlink.RuleList(netlink.FAMILY_V4)
		require.NoError(t, err)
		assert.False(t, hasRule(rulesAfter, "198.51.100.0/24", "198.51.100.0/24", unix.RT_TABLE_MAIN, 12000, 31, routedVethNetlinkProtocol))
		assert.False(t, hasRule(rulesAfter, "198.51.100.0/24", "", 2000, 12001, -1, routedVethNetlinkProtocol))
		assert.True(t, hasRule(rulesAfter, "117.149.249.75/32", "", 20173, 11999, -1, unix.RTPROT_UNSPEC))

		routes2000After, err := netlink.RouteListFiltered(netlink.FAMILY_V4, &netlink.Route{Table: 2000}, netlink.RT_FILTER_TABLE)
		require.NoError(t, err)
		assert.Empty(t, routes2000After)
		return nil
	})
	require.NoError(t, err)
}

func TestDrainingNatGwRetainsOnlyItsOwnRoutes(t *testing.T) {
	testNS, err := testutils.NewNS()
	if isNetnsPermissionErr(err) {
		t.Skipf("isolated netns unavailable: %v", err)
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = testNS.Close(); _ = testutils.UnmountNS(testNS) })
	require.NoError(t, testNS.Do(func(_ ns.NetNS) error {
		const keep = "192.0.2.11"
		const stale = "192.0.2.12"
		alias := util.GenNatGwHostVethAlias("old-uid", util.NatGwExternalInterface)
		link := &netlink.Veth{LinkAttrs: netlink.LinkAttrs{Name: "drain0"}, PeerName: "drain1"}
		if err := netlink.LinkAdd(link); err != nil {
			return err
		}
		if err := netlink.LinkSetAlias(link, alias); err != nil {
			return err
		}
		peer, err := netlink.LinkByName("drain1")
		if err != nil {
			return err
		}
		if err := netlink.LinkSetUp(peer); err != nil {
			return err
		}
		if err := netlink.LinkSetUp(link); err != nil {
			return err
		}
		for _, ip := range []string{keep, stale} {
			r := netlink.Route{Dst: &net.IPNet{IP: net.ParseIP(ip).To4(), Mask: net.CIDRMask(32, 32)}, LinkIndex: link.Index, Table: unix.RT_TABLE_MAIN, Protocol: routedVethNetlinkProtocol, Scope: netlink.SCOPE_LINK}
			if err := netlink.RouteAdd(&r); err != nil {
				return err
			}
		}
		list := func() []netlink.Route {
			routes, err := netlink.RouteListFiltered(netlink.FAMILY_V4, &netlink.Route{Table: unix.RT_TABLE_MAIN, Protocol: routedVethNetlinkProtocol}, netlink.RT_FILTER_TABLE|netlink.RT_FILTER_PROTOCOL)
			require.NoError(t, err)
			return routes
		}
		require.Len(t, list(), 2)
		cleanupStaleRoutedVethMainRoutes(nil, map[string]map[string]bool{alias: {keep: true}, "other-uid": {stale: true}})
		routes := list()
		require.Len(t, routes, 1)
		require.Equal(t, keep+"/32", routes[0].Dst.String())
		cleanupStaleRoutedVethMainRoutes(nil, nil)
		require.Empty(t, list())
		return nil
	}))
}
