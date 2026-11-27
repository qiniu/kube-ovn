package controller

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	nadv1 "github.com/k8snetworkplumbingwg/network-attachment-definition-client/pkg/apis/k8s.cni.cncf.io/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
	"github.com/kubeovn/kube-ovn/pkg/ovs"
	"github.com/kubeovn/kube-ovn/pkg/ovsdb/ovnnb"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

func TestSubnetSpecFieldsCoveredByEnqueueUpdateSubnetClassification(t *testing.T) {
	t.Parallel()

	whitelist := map[string]struct{}{
		"Private":                {},
		"CIDRBlock":              {},
		"AllowSubnets":           {},
		"Namespaces":             {},
		"GatewayType":            {},
		"U2OFeatures":            {},
		"GatewayNode":            {},
		"GatewayNodeSelectors":   {},
		"LogicalGateway":         {},
		"Gateway":                {},
		"ExcludeIps":             {},
		"Vips":                   {},
		"Vlan":                   {},
		"EnableDHCP":             {},
		"DHCPv4Options":          {},
		"DHCPv6Options":          {},
		"EnableIPv6RA":           {},
		"IPv6RAConfigs":          {},
		"Protocol":               {},
		"EnableLb":               {},
		"EnableEcmp":             {},
		"Acls":                   {},
		"AllowEWTraffic":         {},
		"U2OInterconnection":     {},
		"RouteTable":             {},
		"Vpc":                    {},
		"NatOutgoing":            {},
		"EnableMulticastSnoop":   {},
		"NatOutgoingPolicyRules": {},
		"NamespaceSelectors":     {},
		"U2OInterconnectionIP":   {},
	}
	excluded := map[string]struct{}{
		"Default":                 {},
		"Provider":                {},
		"ExternalEgressGateway":   {},
		"PolicyRoutingPriority":   {},
		"PolicyRoutingTableID":    {},
		"Mtu":                     {},
		"DisableGatewayCheck":     {},
		"DisableInterConnection":  {},
		"EnableExternalLBAddress": {},
		"NodeNetwork":             {},
	}

	covered := make(map[string]string, len(whitelist)+len(excluded))
	for field := range whitelist {
		covered[field] = "whitelist"
	}
	for field := range excluded {
		if prev, ok := covered[field]; ok {
			t.Fatalf("SubnetSpec field %s is classified twice: %s and excluded", field, prev)
		}
		covered[field] = "excluded"
	}

	specType := reflect.TypeOf(kubeovnv1.SubnetSpec{})
	actual := make(map[string]struct{}, specType.NumField())
	for i := 0; i < specType.NumField(); i++ {
		field := specType.Field(i)
		if !field.IsExported() {
			continue
		}
		actual[field.Name] = struct{}{}
		if _, ok := covered[field.Name]; !ok {
			t.Fatalf("SubnetSpec field %s is not classified for enqueueUpdateSubnet", field.Name)
		}
	}

	for field := range covered {
		if _, ok := actual[field]; !ok {
			t.Fatalf("classified field %s does not exist in SubnetSpec", field)
		}
	}
	require.Len(t, covered, len(actual))
}

func TestAddPolicyRouteForU2OInterconn_OverlayOnlyRouting(t *testing.T) {
	t.Parallel()

	const (
		subnetName  = "subnet-a"
		overlayName = "overlay-a"
		vlanName    = "vlan1"
		cidr        = "10.16.1.0/24"
		overlayCIDR = "10.244.0.0/16"
		gateway     = "10.16.1.1"
	)

	subnet := &kubeovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{Name: subnetName},
		Spec: kubeovnv1.SubnetSpec{
			Vpc:                util.DefaultVpc,
			Vlan:               vlanName,
			CIDRBlock:          cidr,
			Gateway:            gateway,
			U2OInterconnection: true,
			U2OFeatures: kubeovnv1.U2OFeatures{
				OverlayOnlyRouting: true,
			},
		},
		Status: kubeovnv1.SubnetStatus{
			U2OInterconnectionVPC: util.DefaultVpc,
		},
	}
	overlaySubnet := &kubeovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{Name: overlayName},
		Spec: kubeovnv1.SubnetSpec{
			Vpc:       util.DefaultVpc,
			CIDRBlock: overlayCIDR,
		},
	}

	fc := newFakeController(t)
	ctrl := fc.fakeController
	mockOvnClient := fc.mockOvnClient
	require.NoError(t, fc.fakeInformers.subnetInformer.Informer().GetStore().Add(subnet))
	require.NoError(t, fc.fakeInformers.subnetInformer.Informer().GetStore().Add(overlaySubnet))

	u2oExcludeIP4Ag := strings.ReplaceAll(fmt.Sprintf(util.U2OExcludeIPAg, subnet.Name, "ip4"), "-", ".")
	u2oExcludeIP6Ag := strings.ReplaceAll(fmt.Sprintf(util.U2OExcludeIPAg, subnet.Name, "ip6"), "-", ".")
	overlayCIDRs4Ag, overlayCIDRs6Ag := u2oOverlayCIDRsAddressSetNames(subnet.Spec.Vpc)
	overlayExternalIDs := u2oOverlayCIDRsAddressSetExternalIDs(subnet.Spec.Vpc)
	overlayPolicyExternalIDs := map[string]string{
		"vendor":                      util.CniTypeName,
		"subnet":                      subnet.Name,
		"isU2ORoutePolicy":            "true",
		"isU2OOverlayOnlyRoutePolicy": "true",
	}
	routeExternalIDs := map[string]string{
		"vendor":           util.CniTypeName,
		"subnet":           subnet.Name,
		"isU2ORoutePolicy": "true",
	}

	mockOvnClient.EXPECT().CreateAddressSet(u2oExcludeIP4Ag, routeExternalIDs).Return(nil)
	mockOvnClient.EXPECT().CreateAddressSet(u2oExcludeIP6Ag, routeExternalIDs).Return(nil)
	mockOvnClient.EXPECT().CreateAddressSet(overlayCIDRs4Ag, overlayExternalIDs).Return(nil)
	mockOvnClient.EXPECT().CreateAddressSet(overlayCIDRs6Ag, overlayExternalIDs).Return(nil)
	mockOvnClient.EXPECT().AddressSetUpdateAddress(overlayCIDRs4Ag, overlayCIDR).Return(nil)
	mockOvnClient.EXPECT().AddressSetUpdateAddress(overlayCIDRs6Ag).Return(nil)
	mockOvnClient.EXPECT().AddLogicalRouterPolicy(util.DefaultVpc, util.U2OSubnetPolicyPriority, fmt.Sprintf("ip4.src == $%s && ip4.dst == %s", overlayCIDRs4Ag, cidr), string(kubeovnv1.PolicyRouteActionAllow), ([]string)(nil), ([]string)(nil), overlayPolicyExternalIDs).Return(nil)
	mockOvnClient.EXPECT().AddLogicalRouterPolicy(util.DefaultVpc, util.SubnetRouterPolicyPriority, fmt.Sprintf("ip4.dst == $%s && ip4.src == %s", u2oExcludeIP4Ag, cidr), string(kubeovnv1.PolicyRouteActionReroute), []string{gateway}, ([]string)(nil), overlayPolicyExternalIDs).Return(nil)
	mockOvnClient.EXPECT().AddLogicalRouterPolicy(util.DefaultVpc, util.U2OSameSubnetPolicyPriority, fmt.Sprintf("ip4.src == %s && ip4.dst == %s", cidr, cidr), string(kubeovnv1.PolicyRouteActionAllow), ([]string)(nil), ([]string)(nil), overlayPolicyExternalIDs).Return(nil)
	mockOvnClient.EXPECT().AddLogicalRouterPolicy(util.DefaultVpc, util.U2OPhysicalGatewayPolicyPriority, fmt.Sprintf("ip4.src == %s", cidr), string(kubeovnv1.PolicyRouteActionReroute), []string{gateway}, ([]string)(nil), routeExternalIDs).Return(nil)
	mockOvnClient.EXPECT().GetLogicalRouter(util.DefaultVpc, true).Return(&ovnnb.LogicalRouter{Name: util.DefaultVpc}, nil)
	mockOvnClient.EXPECT().ListLogicalRouterPolicies(util.DefaultVpc, -1, map[string]string{
		"isU2ORoutePolicy": "true",
		"vendor":           util.CniTypeName,
		"subnet":           subnet.Name,
	}, true).Return(nil, nil)

	err := ctrl.addPolicyRouteForU2OInterconn(subnet)
	require.NoError(t, err)
}

func TestSyncU2OOverlayCIDRsAddressSet_UpdatesAfterOverlaySubnetDeletion(t *testing.T) {
	t.Parallel()

	const (
		vpcName      = util.DefaultVpc
		overlayAName = "overlay-a"
		overlayBName = "overlay-b"
		underlayName = "underlay-a"
		overlayAV4   = "10.244.0.0/16"
		overlayAV6   = "fd00:244::/64"
		overlayBV4   = "10.245.0.0/16"
		overlayBV6   = "fd00:245::/64"
		underlayCIDR = "10.16.1.0/24"
		underlayVlan = "vlan1"
	)

	overlayA := &kubeovnv1.Subnet{ObjectMeta: metav1.ObjectMeta{Name: overlayAName}, Spec: kubeovnv1.SubnetSpec{Vpc: vpcName, CIDRBlock: overlayAV4 + "," + overlayAV6}}
	overlayB := &kubeovnv1.Subnet{ObjectMeta: metav1.ObjectMeta{Name: overlayBName}, Spec: kubeovnv1.SubnetSpec{Vpc: vpcName, CIDRBlock: overlayBV4 + "," + overlayBV6}}
	underlay := &kubeovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{Name: underlayName},
		Spec: kubeovnv1.SubnetSpec{
			Vpc:                vpcName,
			Vlan:               underlayVlan,
			CIDRBlock:          underlayCIDR,
			U2OInterconnection: true,
			U2OFeatures: kubeovnv1.U2OFeatures{
				OverlayOnlyRouting: true,
			},
		},
	}

	fc := newFakeController(t)
	ctrl := fc.fakeController
	mockOvnClient := fc.mockOvnClient
	require.NoError(t, fc.fakeInformers.subnetInformer.Informer().GetStore().Add(overlayA))
	require.NoError(t, fc.fakeInformers.subnetInformer.Informer().GetStore().Add(overlayB))
	require.NoError(t, fc.fakeInformers.subnetInformer.Informer().GetStore().Add(underlay))

	overlayCIDRs4Ag, overlayCIDRs6Ag := u2oOverlayCIDRsAddressSetNames(vpcName)
	overlayExternalIDs := u2oOverlayCIDRsAddressSetExternalIDs(vpcName)

	mockOvnClient.EXPECT().CreateAddressSet(overlayCIDRs4Ag, overlayExternalIDs).Return(nil).Times(2)
	mockOvnClient.EXPECT().CreateAddressSet(overlayCIDRs6Ag, overlayExternalIDs).Return(nil).Times(2)
	mockOvnClient.EXPECT().AddressSetUpdateAddress(overlayCIDRs4Ag, gomock.Any(), gomock.Any()).DoAndReturn(func(_ string, addresses ...string) error {
		require.ElementsMatch(t, []string{overlayAV4, overlayBV4}, addresses)
		return nil
	})
	mockOvnClient.EXPECT().AddressSetUpdateAddress(overlayCIDRs6Ag, gomock.Any(), gomock.Any()).DoAndReturn(func(_ string, addresses ...string) error {
		require.ElementsMatch(t, []string{overlayAV6, overlayBV6}, addresses)
		return nil
	})
	mockOvnClient.EXPECT().AddressSetUpdateAddress(overlayCIDRs4Ag, overlayAV4).Return(nil)
	mockOvnClient.EXPECT().AddressSetUpdateAddress(overlayCIDRs6Ag, overlayAV6).Return(nil)

	v4CIDRs, v6CIDRs, err := ctrl.syncU2OOverlayCIDRsAddressSet(vpcName, "")
	require.NoError(t, err)
	require.ElementsMatch(t, []string{overlayAV4, overlayBV4}, v4CIDRs)
	require.ElementsMatch(t, []string{overlayAV6, overlayBV6}, v6CIDRs)

	require.NoError(t, fc.fakeInformers.subnetInformer.Informer().GetStore().Delete(overlayB))
	v4CIDRs, v6CIDRs, err = ctrl.syncU2OOverlayCIDRsAddressSet(vpcName, "")
	require.NoError(t, err)
	require.Equal(t, []string{overlayAV4}, v4CIDRs)
	require.Equal(t, []string{overlayAV6}, v6CIDRs)

	require.NoError(t, fc.fakeInformers.subnetInformer.Informer().GetStore().Delete(overlayA))
	mockOvnClient.EXPECT().DeleteAddressSet(overlayCIDRs4Ag, overlayCIDRs6Ag).Return(nil)
	v4CIDRs, v6CIDRs, err = ctrl.syncU2OOverlayCIDRsAddressSet(vpcName, "")
	require.NoError(t, err)
	require.Nil(t, v4CIDRs)
	require.Nil(t, v6CIDRs)
}

func TestAddPolicyRouteForU2OInterconn_DisablesOverlayOnlyRoutingCleansStalePolicies(t *testing.T) {
	t.Parallel()

	const (
		subnetName  = "subnet-a"
		vlanName    = "vlan1"
		cidr        = "10.16.1.0/24"
		overlayCIDR = "10.244.0.0/16"
		gateway     = "10.16.1.1"
	)

	subnet := &kubeovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{Name: subnetName},
		Spec: kubeovnv1.SubnetSpec{
			Vpc:                util.DefaultVpc,
			Vlan:               vlanName,
			CIDRBlock:          cidr,
			Gateway:            gateway,
			U2OInterconnection: true,
		},
		Status: kubeovnv1.SubnetStatus{
			U2OInterconnectionVPC: util.DefaultVpc,
		},
	}
	overlaySubnet := &kubeovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{Name: "overlay-a"},
		Spec: kubeovnv1.SubnetSpec{
			Vpc:       util.DefaultVpc,
			CIDRBlock: overlayCIDR,
		},
	}

	fc := newFakeController(t)
	ctrl := fc.fakeController
	mockOvnClient := fc.mockOvnClient
	require.NoError(t, fc.fakeInformers.subnetInformer.Informer().GetStore().Add(subnet))
	require.NoError(t, fc.fakeInformers.subnetInformer.Informer().GetStore().Add(overlaySubnet))

	u2oExcludeIP4Ag := strings.ReplaceAll(fmt.Sprintf(util.U2OExcludeIPAg, subnet.Name, "ip4"), "-", ".")
	u2oExcludeIP6Ag := strings.ReplaceAll(fmt.Sprintf(util.U2OExcludeIPAg, subnet.Name, "ip6"), "-", ".")
	overlayCIDRs4Ag, overlayCIDRs6Ag := u2oOverlayCIDRsAddressSetNames(subnet.Spec.Vpc)
	routeExternalIDs := map[string]string{
		"vendor":           util.CniTypeName,
		"subnet":           subnet.Name,
		"isU2ORoutePolicy": "true",
	}

	match1 := fmt.Sprintf("ip4.dst == %s", cidr)
	match2 := fmt.Sprintf("ip4.dst == $%s && ip4.src == %s", u2oExcludeIP4Ag, cidr)
	match3 := fmt.Sprintf("ip4.src == %s", cidr)
	matchSameSubnet := fmt.Sprintf("ip4.src == %s && ip4.dst == %s", cidr, cidr)
	matchOverlayToUnderlay := fmt.Sprintf("ip4.src == $%s && ip4.dst == %s", overlayCIDRs4Ag, cidr)

	mockOvnClient.EXPECT().CreateAddressSet(u2oExcludeIP4Ag, routeExternalIDs).Return(nil)
	mockOvnClient.EXPECT().CreateAddressSet(u2oExcludeIP6Ag, routeExternalIDs).Return(nil)
	mockOvnClient.EXPECT().DeleteAddressSet(overlayCIDRs4Ag, overlayCIDRs6Ag).Return(nil)
	mockOvnClient.EXPECT().AddLogicalRouterPolicy(util.DefaultVpc, util.U2OSubnetPolicyPriority, match1, string(kubeovnv1.PolicyRouteActionAllow), ([]string)(nil), ([]string)(nil), routeExternalIDs).Return(nil)
	mockOvnClient.EXPECT().AddLogicalRouterPolicy(util.DefaultVpc, util.SubnetRouterPolicyPriority, match2, string(kubeovnv1.PolicyRouteActionReroute), []string{gateway}, ([]string)(nil), routeExternalIDs).Return(nil)
	mockOvnClient.EXPECT().AddLogicalRouterPolicy(util.DefaultVpc, util.GatewayRouterPolicyPriority, match3, string(kubeovnv1.PolicyRouteActionReroute), []string{gateway}, ([]string)(nil), routeExternalIDs).Return(nil)
	mockOvnClient.EXPECT().GetLogicalRouter(util.DefaultVpc, true).Return(&ovnnb.LogicalRouter{Name: util.DefaultVpc}, nil)
	mockOvnClient.EXPECT().ListLogicalRouterPolicies(util.DefaultVpc, -1, map[string]string{
		"isU2ORoutePolicy": "true",
		"vendor":           util.CniTypeName,
		"subnet":           subnet.Name,
	}, true).Return([]*ovnnb.LogicalRouterPolicy{
		{UUID: "overlay-allow", Priority: util.U2OSubnetPolicyPriority, Match: matchOverlayToUnderlay},
		{UUID: "overlay-same-subnet", Priority: util.U2OSameSubnetPolicyPriority, Match: matchSameSubnet},
		{UUID: "overlay-gw", Priority: util.U2OPhysicalGatewayPolicyPriority, Match: match3},
	}, nil)
	mockOvnClient.EXPECT().DeleteLogicalRouterPolicyByUUID(util.DefaultVpc, "overlay-allow").Return(nil)
	mockOvnClient.EXPECT().DeleteLogicalRouterPolicyByUUID(util.DefaultVpc, "overlay-same-subnet").Return(nil)
	mockOvnClient.EXPECT().DeleteLogicalRouterPolicyByUUID(util.DefaultVpc, "overlay-gw").Return(nil)

	err := ctrl.addPolicyRouteForU2OInterconn(subnet)
	require.NoError(t, err)
}

func Test_reconcileVips(t *testing.T) {
	t.Parallel()

	fakeController := newFakeController(t)
	ctrl := fakeController.fakeController
	mockOvnClient := fakeController.mockOvnClient

	lspNamePrefix := "reconcile-vip-lsp"

	subnet := &kubeovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ovn-test",
		},
		Spec: kubeovnv1.SubnetSpec{
			Vips: []string{"192.168.123.10", "192.168.123.11", "192.168.123.12", "192.168.123.13"},
		},
	}

	mockLsp := func(lsName, lspName, vip string) ovnnb.LogicalSwitchPort {
		return ovnnb.LogicalSwitchPort{
			Name: lspName,
			ExternalIDs: map[string]string{
				"ls": lsName,
			},
			Options: map[string]string{
				"virtual-ip": vip,
			},
		}
	}

	lsps := []ovnnb.LogicalSwitchPort{
		mockLsp("", lspNamePrefix+"-0", "192.168.123.8"),
		mockLsp("", lspNamePrefix+"-1", "192.168.123.9"),
		mockLsp("", lspNamePrefix+"-2", "192.168.123.10"),
	}

	t.Run("existent vips and new vips has intersection", func(t *testing.T) {
		mockOvnClient.EXPECT().ListLogicalSwitchPorts(true, gomock.Any(), gomock.Any()).Return(lsps, nil)
		mockOvnClient.EXPECT().DeleteLogicalSwitchPort(lspNamePrefix + "-0").Return(nil)
		mockOvnClient.EXPECT().DeleteLogicalSwitchPort(lspNamePrefix + "-1").Return(nil)
		mockOvnClient.EXPECT().CreateVirtualLogicalSwitchPorts(subnet.Name, "192.168.123.11", "192.168.123.12", "192.168.123.13").Return(nil)

		err := ctrl.reconcileVips(subnet)
		require.NoError(t, err)
	})

	t.Run("existent vips is empty", func(t *testing.T) {
		mockOvnClient.EXPECT().ListLogicalSwitchPorts(true, gomock.Any(), gomock.Any()).Return(nil, nil)
		mockOvnClient.EXPECT().CreateVirtualLogicalSwitchPorts(subnet.Name, "192.168.123.10", "192.168.123.11", "192.168.123.12", "192.168.123.13").Return(nil)

		err := ctrl.reconcileVips(subnet)
		require.NoError(t, err)
	})

	t.Run("new vips is empty", func(t *testing.T) {
		subnet := &kubeovnv1.Subnet{
			ObjectMeta: metav1.ObjectMeta{
				Name: "ovn-test",
			},
		}

		mockOvnClient.EXPECT().ListLogicalSwitchPorts(true, gomock.Any(), gomock.Any()).Return(lsps, nil)
		mockOvnClient.EXPECT().DeleteLogicalSwitchPort(lspNamePrefix + "-0").Return(nil)
		mockOvnClient.EXPECT().DeleteLogicalSwitchPort(lspNamePrefix + "-1").Return(nil)
		mockOvnClient.EXPECT().DeleteLogicalSwitchPort(lspNamePrefix + "-2").Return(nil)
		mockOvnClient.EXPECT().CreateVirtualLogicalSwitchPorts(subnet.Name).Return(nil)

		err := ctrl.reconcileVips(subnet)
		require.NoError(t, err)
	})
}

func Test_syncVirtualPort(t *testing.T) {
	t.Parallel()

	fakeController := newFakeController(t)
	ctrl := fakeController.fakeController
	fakeinformers := fakeController.fakeInformers
	mockOvnClient := fakeController.mockOvnClient

	lspNamePrefix := "sync-virt-lsp"

	subnet := &kubeovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ovn-test",
		},
		Spec: kubeovnv1.SubnetSpec{
			CIDRBlock: "192.168.123.0/24",
			Vips:      []string{"192.168.123.10", "192.168.123.11", "192.168.123.12", "192.168.123.13"},
		},
	}

	err := fakeinformers.subnetInformer.Informer().GetStore().Add(subnet)
	require.NoError(t, err)

	mockLsp := func(lsName, lspName, vips string) ovnnb.LogicalSwitchPort {
		return ovnnb.LogicalSwitchPort{
			Name: lspName,
			ExternalIDs: map[string]string{
				"ls":   lsName,
				"vips": vips,
			},
		}
	}

	lsps := []ovnnb.LogicalSwitchPort{
		mockLsp("", lspNamePrefix+"-0", "192.168.123.10,192.168.123.11"),
		mockLsp("", lspNamePrefix+"-1", "192.168.123.10,192.168.123.11"),
	}

	mockOvnClient.EXPECT().ListNormalLogicalSwitchPorts(true, gomock.Any()).Return(lsps, nil)
	virtualParents := fmt.Sprintf("%s,%s", lspNamePrefix+"-0", lspNamePrefix+"-1")
	mockOvnClient.EXPECT().SetLogicalSwitchPortVirtualParents(subnet.Name, virtualParents, "192.168.123.10").Return(nil)
	mockOvnClient.EXPECT().SetLogicalSwitchPortVirtualParents(subnet.Name, virtualParents, "192.168.123.11").Return(nil)

	err = ctrl.syncVirtualPort(subnet.Name)
	require.NoError(t, err)
}

func Test_syncVirtualPort_noSubstringMatch(t *testing.T) {
	t.Parallel()

	fakeController := newFakeController(t)
	ctrl := fakeController.fakeController
	fakeinformers := fakeController.fakeInformers
	mockOvnClient := fakeController.mockOvnClient

	subnet := &kubeovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ovn-test",
		},
		Spec: kubeovnv1.SubnetSpec{
			CIDRBlock: "10.0.0.0/24",
			Vips:      []string{"10.0.0.1"},
		},
	}

	err := fakeinformers.subnetInformer.Informer().GetStore().Add(subnet)
	require.NoError(t, err)

	// LSP has vip "10.0.0.10" which contains "10.0.0.1" as a substring
	// but should NOT match the vip "10.0.0.1"
	lsps := []ovnnb.LogicalSwitchPort{
		{
			Name: "lsp-no-match",
			ExternalIDs: map[string]string{
				"ls":   "",
				"vips": "10.0.0.10,10.0.0.2",
			},
		},
		{
			Name: "lsp-match",
			ExternalIDs: map[string]string{
				"ls":   "",
				"vips": "10.0.0.1,10.0.0.3",
			},
		},
	}

	mockOvnClient.EXPECT().ListNormalLogicalSwitchPorts(true, gomock.Any()).Return(lsps, nil)
	// Only "lsp-match" should be a virtual parent, not "lsp-no-match"
	mockOvnClient.EXPECT().SetLogicalSwitchPortVirtualParents(subnet.Name, "lsp-match", "10.0.0.1").Return(nil)

	err = ctrl.syncVirtualPort(subnet.Name)
	require.NoError(t, err)
}

func Test_formatSubnet(t *testing.T) {
	t.Parallel()

	fakeController := newFakeController(t)
	ctrl := fakeController.fakeController
	// enable := true
	disable := false

	tests := map[string]struct {
		input  *kubeovnv1.Subnet
		output *kubeovnv1.Subnet
	}{
		"simple subnet with cidr block only": {
			input: &kubeovnv1.Subnet{
				ObjectMeta: metav1.ObjectMeta{
					Name: "simple",
				},
				Spec: kubeovnv1.SubnetSpec{
					CIDRBlock: "192.168.0.1/24",
				},
			},
			output: &kubeovnv1.Subnet{
				ObjectMeta: metav1.ObjectMeta{
					Name: "simple",
				},
				Spec: kubeovnv1.SubnetSpec{
					CIDRBlock:   "192.168.0.0/24",
					Protocol:    kubeovnv1.ProtocolIPv4,
					Gateway:     "192.168.0.1",
					Vpc:         ctrl.config.ClusterRouter,
					ExcludeIps:  []string{"192.168.0.1"},
					Provider:    "ovn",
					GatewayType: kubeovnv1.GWDistributedType,
					EnableLb:    &ctrl.config.EnableOvnLB,
				},
			},
		},
		"complete subnet that do not need to be formatted": {
			input: &kubeovnv1.Subnet{
				ObjectMeta: metav1.ObjectMeta{
					Name: "complete",
				},
				Spec: kubeovnv1.SubnetSpec{
					CIDRBlock:   "192.168.0.0/24",
					Protocol:    kubeovnv1.ProtocolIPv4,
					Gateway:     "192.168.0.255",
					Vpc:         "test-vpc",
					ExcludeIps:  []string{"192.168.0.1", "192.168.0.255"},
					Provider:    "ovn.test-provider",
					GatewayType: kubeovnv1.GWCentralizedType,
					EnableLb:    &disable,
				},
			},
			output: &kubeovnv1.Subnet{
				ObjectMeta: metav1.ObjectMeta{
					Name: "complete",
				},
				Spec: kubeovnv1.SubnetSpec{
					CIDRBlock:   "192.168.0.0/24",
					Protocol:    kubeovnv1.ProtocolIPv4,
					Gateway:     "192.168.0.255",
					Vpc:         "test-vpc",
					ExcludeIps:  []string{"192.168.0.1", "192.168.0.255"},
					Provider:    "ovn.test-provider",
					GatewayType: kubeovnv1.GWCentralizedType,
					EnableLb:    &disable,
				},
			},
		},
		"do not format gatewayType for custom VPC subnet": {
			input: &kubeovnv1.Subnet{
				ObjectMeta: metav1.ObjectMeta{
					Name: "custom-vpc",
				},
				Spec: kubeovnv1.SubnetSpec{
					CIDRBlock:  "192.168.0.0/24",
					Protocol:   kubeovnv1.ProtocolIPv4,
					Gateway:    "192.168.0.255",
					Vpc:        "test-vpc",
					ExcludeIps: []string{"192.168.0.1", "192.168.0.255"},
					Provider:   "ovn.test-provider",
					EnableLb:   &disable,
				},
			},
			output: &kubeovnv1.Subnet{
				ObjectMeta: metav1.ObjectMeta{
					Name: "custom-vpc",
				},
				Spec: kubeovnv1.SubnetSpec{
					CIDRBlock:  "192.168.0.0/24",
					Protocol:   kubeovnv1.ProtocolIPv4,
					Gateway:    "192.168.0.255",
					Vpc:        "test-vpc",
					ExcludeIps: []string{"192.168.0.1", "192.168.0.255"},
					Provider:   "ovn.test-provider",
					EnableLb:   &disable,
				},
			},
		},
		"do not format gatewayType for non ovn subnet": {
			input: &kubeovnv1.Subnet{
				ObjectMeta: metav1.ObjectMeta{
					Name: "external",
				},
				Spec: kubeovnv1.SubnetSpec{
					CIDRBlock:  "192.168.0.0/24",
					Protocol:   kubeovnv1.ProtocolIPv4,
					Gateway:    "192.168.0.255",
					ExcludeIps: []string{"192.168.0.1", "192.168.0.255"},
					Provider:   "test-provider",
					EnableLb:   &disable,
				},
			},
			output: &kubeovnv1.Subnet{
				ObjectMeta: metav1.ObjectMeta{
					Name: "external",
				},
				Spec: kubeovnv1.SubnetSpec{
					CIDRBlock:  "192.168.0.0/24",
					Protocol:   kubeovnv1.ProtocolIPv4,
					Gateway:    "192.168.0.255",
					ExcludeIps: []string{"192.168.0.1", "192.168.0.255"},
					Provider:   "test-provider",
					EnableLb:   &disable,
				},
			},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := ctrl.config.KubeOvnClient.KubeovnV1().Subnets().Create(context.Background(), tc.input, metav1.CreateOptions{})
			require.NoError(t, err)
			formattedSubnet, err := ctrl.formatSubnet(tc.input)
			require.NoError(t, err)
			require.Equal(t, tc.output, formattedSubnet)
			err = ctrl.config.KubeOvnClient.KubeovnV1().Subnets().Delete(context.Background(), tc.input.Name, metav1.DeleteOptions{})
			require.NoError(t, err)
		})
	}
}

func Test_handleAddOrUpdateSubnet_vlanValidationError(t *testing.T) {
	t.Parallel()

	// Create a subnet that references a non-existent vlan
	subnet := &kubeovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-underlay",
		},
		Spec: kubeovnv1.SubnetSpec{
			CIDRBlock: "10.0.0.0/24",
			Gateway:   "10.0.0.1",
			Vlan:      "non-existent-vlan",
		},
	}

	fakeController, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets: []*kubeovnv1.Subnet{subnet},
	})
	require.NoError(t, err)
	ctrl := fakeController.fakeController

	// handleAddOrUpdateSubnet should return an error when the vlan does not exist,
	// so that the work queue retries the item instead of forgetting it
	err = ctrl.handleAddOrUpdateSubnet("test-underlay")
	require.Error(t, err)
	require.Contains(t, err.Error(), "failed to validate vlan")
}

func Test_syncSubnetTunnelKey(t *testing.T) {
	t.Parallel()

	subnet := &kubeovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{Name: "test-ovn-subnet"},
		Spec:       kubeovnv1.SubnetSpec{CIDRBlock: "10.10.0.0/24", Gateway: "10.10.0.1"},
	}

	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets: []*kubeovnv1.Subnet{subnet},
	})
	require.NoError(t, err)
	ctrl := fc.fakeController

	t.Run("patches TunnelKey from OVN SB", func(t *testing.T) {
		fc.mockOvnSbClient.EXPECT().GetLogicalSwitchTunnelKey("test-ovn-subnet").Return(99, nil)

		err := ctrl.syncSubnetTunnelKey(subnet)
		require.NoError(t, err)

		updated, err := ctrl.config.KubeOvnClient.KubeovnV1().Subnets().Get(
			context.Background(), "test-ovn-subnet", metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, 99, updated.Status.TunnelKey)
	})

	t.Run("returns error when SB client fails", func(t *testing.T) {
		fc.mockOvnSbClient.EXPECT().GetLogicalSwitchTunnelKey("test-ovn-subnet").
			Return(0, errors.New("sb unavailable"))

		err := ctrl.syncSubnetTunnelKey(subnet)
		require.Error(t, err)
		require.Contains(t, err.Error(), "sb unavailable")
	})

	for _, tunnelKey := range []int{0, -1, util.MaxTunnelKey + 1} {
		t.Run(fmt.Sprintf("rejects invalid tunnel key %d", tunnelKey), func(t *testing.T) {
			fc.mockOvnSbClient.EXPECT().GetLogicalSwitchTunnelKey("test-ovn-subnet").
				Return(tunnelKey, nil)

			err := ctrl.syncSubnetTunnelKey(subnet)
			require.Error(t, err)
			require.Contains(t, err.Error(), "invalid tunnel key")
		})
	}
}

func Test_reconcileSubnetTunnelKey(t *testing.T) {
	tests := []struct {
		name       string
		subnet     *kubeovnv1.Subnet
		sbKey      *int
		wantStatus int
	}{
		{
			name: "syncs invalid OVN VPC key",
			subnet: &kubeovnv1.Subnet{
				ObjectMeta: metav1.ObjectMeta{Name: "vpc-subnet"},
				Spec:       kubeovnv1.SubnetSpec{Provider: util.OvnProvider},
			},
			sbKey:      ptr.To(77),
			wantStatus: 77,
		},
		{
			name: "keeps valid OVN VPC key",
			subnet: &kubeovnv1.Subnet{
				ObjectMeta: metav1.ObjectMeta{Name: "vpc-subnet"},
				Spec:       kubeovnv1.SubnetSpec{Provider: util.OvnProvider},
				Status:     kubeovnv1.SubnetStatus{TunnelKey: 88},
			},
			wantStatus: 88,
		},
		{
			name: "clears OVN vlan underlay key",
			subnet: &kubeovnv1.Subnet{
				ObjectMeta: metav1.ObjectMeta{Name: "vlan-subnet"},
				Spec:       kubeovnv1.SubnetSpec{Provider: util.OvnProvider, Vlan: "vlan-a"},
				Status:     kubeovnv1.SubnetStatus{TunnelKey: 99},
			},
			wantStatus: 0,
		},
		{
			name: "clears non-OVN provider key",
			subnet: &kubeovnv1.Subnet{
				ObjectMeta: metav1.ObjectMeta{Name: "ipam-only-subnet"},
				Spec:       kubeovnv1.SubnetSpec{Provider: "net1.default"},
				Status:     kubeovnv1.SubnetStatus{TunnelKey: 99},
			},
			wantStatus: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
				Subnets: []*kubeovnv1.Subnet{tt.subnet},
			})
			require.NoError(t, err)
			if tt.sbKey != nil {
				fc.mockOvnSbClient.EXPECT().GetLogicalSwitchTunnelKey(tt.subnet.Name).
					Return(*tt.sbKey, nil)
			}

			err = fc.fakeController.reconcileSubnetTunnelKey(tt.subnet)
			require.NoError(t, err)
			require.Equal(t, tt.wantStatus, tt.subnet.Status.TunnelKey)

			updated, err := fc.fakeController.config.KubeOvnClient.KubeovnV1().Subnets().Get(
				context.Background(), tt.subnet.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, tt.wantStatus, updated.Status.TunnelKey)
		})
	}
}

func TestSyncDistributedSubnetPortGroupMembers(t *testing.T) {
	const subnetName = "test-subnet"
	const portUUID = "port-uuid"
	source := getOverlaySubnetsPortGroupName(subnetName, "node-a")
	target := getOverlaySubnetsPortGroupName(subnetName, "node-c")
	port := ovs.PodNameToPortName("test-pod", "default", util.OvnProvider)
	addErr := errors.New("OVN write failed")
	for _, tc := range []struct {
		name               string
		inSource, inTarget bool
		wantRemove         bool
		noLSP              bool
		addErr             error
		removeErr          error
	}{
		{name: "reassert cached target", inTarget: true},
		{name: "move", inSource: true, wantRemove: true},
		{name: "duplicate", inSource: true, inTarget: true, wantRemove: true},
		{name: "missing membership"},
		{name: "missing lsp", noLSP: true},
		{name: "retry after add fails", inSource: true, wantRemove: true, addErr: addErr},
		{name: "remove fails", inSource: true, wantRemove: true, removeErr: addErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			subnet := &kubeovnv1.Subnet{
				ObjectMeta: metav1.ObjectMeta{Name: subnetName},
				Spec:       kubeovnv1.SubnetSpec{Vpc: util.DefaultVpc},
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: "test-pod", Namespace: "default",
					Annotations: map[string]string{
						util.LogicalSwitchAnnotation: subnetName,
						util.IPAddressAnnotation:     "10.0.0.2",
					},
				},
				Spec: corev1.PodSpec{NodeName: "node-c"},
			}
			fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
				Subnets: []*kubeovnv1.Subnet{subnet}, Pods: []*corev1.Pod{pod},
			})
			require.NoError(t, err)

			groups := []ovnnb.PortGroup{{Name: source, Ports: []string{"unrelated-port"}}, {Name: target}}
			if tc.inSource {
				groups[0].Ports = append(groups[0].Ports, portUUID)
			}
			if tc.inTarget {
				groups[1].Ports = []string{portUUID}
			}
			nb := fc.mockOvnClient.EXPECT()
			scope := map[string]string{"subnet": subnetName, "node": "", networkPolicyKey: ""}
			steps := []any{nb.ListPortGroups(scope).Return(groups, nil)}
			if tc.noLSP {
				// a missing LSP is skipped without any port group write
				steps = append(steps, nb.GetLogicalSwitchPort(port, true).Return(nil, nil))
				gomock.InOrder(steps...)
				require.NoError(t, fc.fakeController.reconcileDistributedSubnetRouteInDefaultVpc(subnet))
				return
			}
			steps = append(steps, nb.GetLogicalSwitchPort(port, true).Return(&ovnnb.LogicalSwitchPort{UUID: portUUID}, nil))
			if tc.wantRemove {
				steps = append(steps, nb.PortGroupRemovePorts(source, port).Return(tc.removeErr))
			}
			if tc.removeErr != nil {
				// a failed remove must not be followed by the target add
				gomock.InOrder(steps...)
				require.ErrorIs(t, fc.fakeController.reconcileDistributedSubnetRouteInDefaultVpc(subnet), tc.removeErr)
				return
			}
			steps = append(steps, nb.PortGroupAddPorts(target, port).Return(tc.addErr))
			if tc.addErr == nil {
				gomock.InOrder(steps...)
				require.NoError(t, fc.fakeController.reconcileDistributedSubnetRouteInDefaultVpc(subnet))
				return
			}
			steps = append(steps,
				nb.ListPortGroups(scope).Return([]ovnnb.PortGroup{{Name: source, Ports: []string{"unrelated-port"}}, {Name: target}}, nil),
				nb.GetLogicalSwitchPort(port, true).Return(&ovnnb.LogicalSwitchPort{UUID: portUUID}, nil),
				nb.PortGroupAddPorts(target, port).Return(nil),
			)
			gomock.InOrder(steps...)
			require.ErrorIs(t, fc.fakeController.reconcileDistributedSubnetRouteInDefaultVpc(subnet), addErr)
			require.NoError(t, fc.fakeController.reconcileDistributedSubnetRouteInDefaultVpc(subnet))
		})
	}
}

func TestSyncDistributedSubnetPortGroupMembersGroupsPodPorts(t *testing.T) {
	const subnet = "test-subnet"
	const provider = "net1.default.ovn"
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-pod", Namespace: "default",
			Annotations: map[string]string{
				util.LogicalSwitchAnnotation:                                subnet,
				util.IPAddressAnnotation:                                    "10.0.0.2",
				nadv1.NetworkAttachmentAnnot:                                "net1",
				fmt.Sprintf(util.LogicalSwitchAnnotationTemplate, provider): subnet,
				fmt.Sprintf(util.IPAddressAnnotationTemplate, provider):     "10.0.0.3",
			},
		},
		Spec: corev1.PodSpec{NodeName: "node-c"},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets: []*kubeovnv1.Subnet{{
			ObjectMeta: metav1.ObjectMeta{Name: subnet},
			Spec:       kubeovnv1.SubnetSpec{Vpc: util.DefaultVpc},
		}},
		Pods: []*corev1.Pod{pod},
		NetworkAttachments: []*nadv1.NetworkAttachmentDefinition{{
			ObjectMeta: metav1.ObjectMeta{Name: "net1", Namespace: "default"},
			Spec:       nadv1.NetworkAttachmentDefinitionSpec{Config: `{"cniVersion":"0.3.1","name":"net1","type":"kube-ovn"}`},
		}},
	})
	require.NoError(t, err)

	primary := ovs.PodNameToPortName(pod.Name, pod.Namespace, util.OvnProvider)
	secondary := ovs.PodNameToPortName(pod.Name, pod.Namespace, provider)
	source := getOverlaySubnetsPortGroupName(subnet, "node-a")
	unrelated := getOverlaySubnetsPortGroupName(subnet, "node-b")
	target := getOverlaySubnetsPortGroupName(subnet, "node-c")
	nb := fc.mockOvnClient.EXPECT()
	gomock.InOrder(
		nb.ListPortGroups(map[string]string{"subnet": subnet, "node": "", networkPolicyKey: ""}).Return([]ovnnb.PortGroup{
			{Name: source, Ports: []string{"primary-uuid", "secondary-uuid"}},
			{Name: unrelated, Ports: []string{"other-uuid"}},
			{Name: target},
		}, nil),
		nb.GetLogicalSwitchPort(secondary, true).Return(&ovnnb.LogicalSwitchPort{UUID: "secondary-uuid"}, nil),
		nb.GetLogicalSwitchPort(primary, true).Return(&ovnnb.LogicalSwitchPort{UUID: "primary-uuid"}, nil),
		nb.PortGroupRemovePorts(source, secondary, primary).Return(nil),
		nb.PortGroupAddPorts(target, secondary, primary).Return(nil),
	)
	require.NoError(t, fc.fakeController.syncDistributedSubnetPortGroupMembers(subnet))
}

// Two alive virt-launcher Pods of one VMI (live migration) share an LSP. Whichever Pod the
// lister yields last must win, and the LSP must end up in exactly one port group.
func TestSyncDistributedSubnetPortGroupMembersSharedLSP(t *testing.T) {
	const subnet, otherSubnet, portUUID = "test-subnet", "other-subnet", "vm-uuid"
	launcher := func(vmi, name, node, ls string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: "default",
				Annotations: map[string]string{util.LogicalSwitchAnnotation: ls, util.IPAddressAnnotation: "10.0.0.2"},
				OwnerReferences: []metav1.OwnerReference{{
					Kind: util.KindVirtualMachineInstance, APIVersion: "kubevirt.io/v1", Name: vmi,
				}},
			},
			Spec: corev1.PodSpec{NodeName: node},
		}
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets: []*kubeovnv1.Subnet{
			{ObjectMeta: metav1.ObjectMeta{Name: subnet}, Spec: kubeovnv1.SubnetSpec{Vpc: util.DefaultVpc}},
			{ObjectMeta: metav1.ObjectMeta{Name: otherSubnet}, Spec: kubeovnv1.SubnetSpec{Vpc: util.DefaultVpc}},
		},
		Pods: []*corev1.Pod{
			launcher("vm1", "vm1-src", "node-b", subnet),
			launcher("vm1", "vm1-dst", "node-c", subnet),
			// belongs to another subnet: any NB call for its port fails the mock
			launcher("vm2", "vm2-src", "node-b", otherSubnet),
		},
	})
	require.NoError(t, err)
	fc.fakeController.config.EnableKeepVMIP = true

	port := ovs.PodNameToPortName("vm1", "default", util.OvnProvider)
	stale := getOverlaySubnetsPortGroupName(subnet, "node-a")
	members := map[string]bool{stale: true}
	nb := fc.mockOvnClient.EXPECT()
	nb.ListPortGroups(gomock.Any()).Return([]ovnnb.PortGroup{{Name: stale, Ports: []string{portUUID}}}, nil)
	nb.GetLogicalSwitchPort(port, true).Return(&ovnnb.LogicalSwitchPort{UUID: portUUID}, nil).Times(2)
	nb.PortGroupRemovePorts(gomock.Any(), port).DoAndReturn(func(group string, _ ...string) error {
		delete(members, group)
		return nil
	}).Times(2)
	nb.PortGroupAddPorts(gomock.Any(), port).DoAndReturn(func(group string, _ ...string) error {
		members[group] = true
		return nil
	}).Times(2)

	require.NoError(t, fc.fakeController.syncDistributedSubnetPortGroupMembers(subnet))
	require.Len(t, members, 1)
	require.NotContains(t, members, stale)
}

func Test_isOvnSubnet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		subnet *kubeovnv1.Subnet
		want   bool
	}{
		{
			name:   "nil subnet returns false",
			subnet: nil,
			want:   false,
		},
		{
			name: "empty provider defaults to OVN",
			subnet: &kubeovnv1.Subnet{
				Spec: kubeovnv1.SubnetSpec{Provider: ""},
			},
			want: true,
		},
		{
			name: "explicit OVN provider",
			subnet: &kubeovnv1.Subnet{
				Spec: kubeovnv1.SubnetSpec{Provider: util.OvnProvider},
			},
			want: true,
		},
		{
			name: "non-OVN provider",
			subnet: &kubeovnv1.Subnet{
				Spec: kubeovnv1.SubnetSpec{Provider: "external.provider"},
			},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isOvnSubnet(tc.subnet))
		})
	}
}
