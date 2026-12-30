package controller

import (
	"context"
	"errors"
	"testing"

	"github.com/scylladb/go-set/strset"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
	ovnipam "github.com/kubeovn/kube-ovn/pkg/ipam"
	"github.com/kubeovn/kube-ovn/pkg/ovs"
	"github.com/kubeovn/kube-ovn/pkg/ovsdb/ovnnb"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

func readyPortTestSubnet(name, cidr, gateway string) *kubeovnv1.Subnet {
	return &kubeovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: kubeovnv1.SubnetSpec{
			CIDRBlock:  cidr,
			Gateway:    gateway,
			Protocol:   util.CheckProtocol(cidr),
			Provider:   util.OvnProvider,
			Vpc:        "ovn-cluster",
			ExcludeIps: []string{gateway},
			EnableDHCP: true,
		},
		Status: kubeovnv1.SubnetStatus{
			Conditions: []kubeovnv1.Condition{{
				Type:   kubeovnv1.Ready,
				Status: corev1.ConditionTrue,
			}},
		},
	}
}

func addPortTestIPAM(t *testing.T, c *Controller, subnet *kubeovnv1.Subnet) {
	t.Helper()
	require.NoError(t, c.ipam.AddOrUpdateSubnet(subnet.Name, subnet.Spec.CIDRBlock, subnet.Spec.Gateway, subnet.Spec.ExcludeIps))
}

func TestHandleAddOrUpdatePortAllocatesAndBinds(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "vm-port", Generation: 2},
		Spec: kubeovnv1.PortSpec{
			Subnet:      subnet.Name,
			DeviceID:    "vm-1",
			DeviceOwner: "kube-ovn/external",
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)

	fc.mockOvnClient.EXPECT().GetLogicalSwitchPort(p.Name, true).Return(nil, nil)
	fc.mockOvnClient.EXPECT().CreateLogicalSwitchPort(
		subnet.Name, p.Name, "10.0.0.2", gomock.Any(), p.Name, "", false, "", "", true, gomock.Any(), subnet.Spec.Vpc,
	).Return(nil)

	require.NoError(t, c.handleAddOrUpdatePort(p.Name))
	got, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), p.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Contains(t, got.Finalizers, util.KubeOVNControllerFinalizer)
	require.Equal(t, subnet.Name, got.Labels[util.SubnetNameLabel])
	require.Equal(t, kubeovnv1.PortPhaseReady, got.Status.Phase)
	require.Equal(t, "10.0.0.2", got.Status.V4IPAddress)
	require.Equal(t, "10.0.0.2", got.Status.IPAddress)
	require.NotEmpty(t, got.Status.MACAddress)
	require.Equal(t, p.Name, got.Status.LogicalSwitchPort)
	require.True(t, got.Status.IsReady())
	readyCondition := got.Status.GetCondition(kubeovnv1.Ready)
	require.NotNil(t, readyCondition)
	require.Equal(t, got.Generation, readyCondition.ObservedGeneration)
	require.Equal(t, 1, c.updateSubnetStatusQueue.Len())

	addresses := c.ipam.GetPodAddress(portAllocationKey(p.Name))
	require.Len(t, addresses, 1)
	require.Equal(t, "10.0.0.2", addresses[0].IP)
}

func TestEnqueueUpdatePortWakesSubnetStatusOnIPChange(t *testing.T) {
	c := &Controller{
		updateSubnetStatusQueue: newTypedRateLimitingQueue[string]("UpdateSubnetStatus", nil),
		addOrUpdatePortQueue:    newTypedRateLimitingQueue[string]("AddOrUpdatePort", nil),
	}
	t.Cleanup(func() {
		c.updateSubnetStatusQueue.ShutDown()
		c.addOrUpdatePortQueue.ShutDown()
	})

	oldPort := &kubeovnv1.Port{ObjectMeta: metav1.ObjectMeta{Name: "port-a"}, Spec: kubeovnv1.PortSpec{Subnet: "subnet-a"}}
	newPort := oldPort.DeepCopy()
	newPort.Status.IPAddress = "10.0.0.2"
	c.enqueueUpdatePort(oldPort, newPort)
	require.Equal(t, 1, c.updateSubnetStatusQueue.Len())
	require.Zero(t, c.addOrUpdatePortQueue.Len(), "status-only changes must not re-run the Port reconciler")
}

func TestEnqueueAddPortWakesSubnetStatusForRestoredPort(t *testing.T) {
	c := &Controller{
		updateSubnetStatusQueue: newTypedRateLimitingQueue[string]("UpdateSubnetStatus", nil),
		addOrUpdatePortQueue:    newTypedRateLimitingQueue[string]("AddOrUpdatePort", nil),
	}
	t.Cleanup(func() {
		c.updateSubnetStatusQueue.ShutDown()
		c.addOrUpdatePortQueue.ShutDown()
	})

	restored := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "restored-port"},
		Spec:       kubeovnv1.PortSpec{Subnet: "subnet-a"},
		Status:     kubeovnv1.PortStatus{IPAddress: "10.0.0.2"},
	}
	c.enqueueAddPort(restored)
	require.Equal(t, 1, c.updateSubnetStatusQueue.Len(), "a restored Port must refresh subnet accounting")
	require.Equal(t, 1, c.addOrUpdatePortQueue.Len())

	c.enqueueAddPort(&kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "pending-port"},
		Spec:       kubeovnv1.PortSpec{Subnet: "subnet-a"},
	})
	require.Equal(t, 1, c.updateSubnetStatusQueue.Len(), "a Pending Port without an address must not wake subnet accounting")
	require.Equal(t, 2, c.addOrUpdatePortQueue.Len())
}

func TestHandleAddOrUpdatePortUsesRequestedIPAndMAC(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	const mac = "02:00:00:00:00:aa"
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "static-port"},
		Spec: kubeovnv1.PortSpec{
			Subnet:      subnet.Name,
			V4IPAddress: "10.0.0.10",
			MACAddress:  mac,
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)

	fc.mockOvnClient.EXPECT().GetLogicalSwitchPort(p.Name, true).Return(nil, nil)
	fc.mockOvnClient.EXPECT().CreateLogicalSwitchPort(
		subnet.Name, p.Name, "10.0.0.10", mac, p.Name, "", false, "", "", true, gomock.Any(), subnet.Spec.Vpc,
	).Return(nil)
	require.NoError(t, c.handleAddOrUpdatePort(p.Name))
	got, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), p.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "10.0.0.10", got.Status.IPAddress)
	require.Equal(t, mac, got.Status.MACAddress)
}

func TestHandleAddOrUpdatePortDualStackStatic(t *testing.T) {
	subnet := readyPortTestSubnet("dual-port-subnet", "10.0.0.0/24,fd00::/64", "10.0.0.1,fd00::1")
	const mac = "02:00:00:00:00:aa"
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "dual-port"},
		Spec: kubeovnv1.PortSpec{
			Subnet:      subnet.Name,
			V4IPAddress: "10.0.0.10",
			V6IPAddress: "fd00::10",
			MACAddress:  mac,
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)

	fc.mockOvnClient.EXPECT().GetLogicalSwitchPort(p.Name, true).Return(nil, nil)
	fc.mockOvnClient.EXPECT().CreateLogicalSwitchPort(
		subnet.Name, p.Name, "10.0.0.10,fd00::10", mac, p.Name, "", false, "", "", true, gomock.Any(), subnet.Spec.Vpc,
	).Return(nil)

	require.NoError(t, c.handleAddOrUpdatePort(p.Name))
	got, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), p.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, kubeovnv1.PortPhaseReady, got.Status.Phase)
	require.Equal(t, "10.0.0.10", got.Status.V4IPAddress)
	require.Equal(t, "fd00::10", got.Status.V6IPAddress)
	require.Equal(t, "10.0.0.10,fd00::10", got.Status.IPAddress)
	require.Equal(t, p.Name, got.Status.LogicalSwitchPort)
}

func TestHandleAddOrUpdatePortNonOVN(t *testing.T) {
	subnet := readyPortTestSubnet("ipam-port-subnet", "10.0.0.0/24", "10.0.0.1")
	subnet.Spec.Provider = "non-ovn"
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "ipam-port"},
		Spec:       kubeovnv1.PortSpec{Subnet: subnet.Name},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)

	require.NoError(t, c.handleAddOrUpdatePort(p.Name))
	got, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), p.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, kubeovnv1.PortPhaseReady, got.Status.Phase)
	require.Equal(t, "10.0.0.2", got.Status.IPAddress)
	require.Empty(t, got.Status.MACAddress, "non-OVN Port must not allocate a MAC address")
	require.Empty(t, got.Status.LogicalSwitchPort, "non-OVN Port must not report a logical switch port")
	require.True(t, got.Status.IsReady())
}

func TestHandleAddOrUpdatePortReconcilesExistingOwnedLSP(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	const (
		ip  = "10.0.0.2"
		mac = "02:00:00:00:00:bb"
	)
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "existing-port"},
		Spec: kubeovnv1.PortSpec{
			Subnet:              subnet.Name,
			PortSecurity:        true,
			SecurityGroups:      []string{"sg-a"},
			AllowedAddressPairs: []string{"10.0.0.99"},
			EnableDHCP:          ptrTo(false),
		},
		Status: kubeovnv1.PortStatus{
			Phase:             kubeovnv1.PortPhaseReady,
			V4IPAddress:       ip,
			IPAddress:         ip,
			MACAddress:        mac,
			LogicalSwitchPort: "existing-port",
			Conditions: []kubeovnv1.Condition{{
				Type:   kubeovnv1.Ready,
				Status: corev1.ConditionTrue,
			}},
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)
	_, _, _, err = c.ipam.GetStaticAddress(portAllocationKey(p.Name), p.Name, ip, ptrTo(mac), subnet.Name, true)
	require.NoError(t, err)

	fc.mockOvnClient.EXPECT().GetLogicalSwitchPort(p.Name, true).Return(&ovnnb.LogicalSwitchPort{
		Name: p.Name,
		ExternalIDs: map[string]string{
			ovs.LogicalSwitchKey: subnet.Name,
			ovs.PortKey:          p.Name,
		},
	}, nil)
	fc.mockOvnClient.EXPECT().CreateLogicalSwitchPort(
		subnet.Name, p.Name, ip, mac, p.Name, "", true, "sg-a", "10.0.0.99", false, gomock.Any(), subnet.Spec.Vpc,
	).Return(nil)

	require.NoError(t, c.handleAddOrUpdatePort(p.Name))
	addresses := c.ipam.GetPodAddress(portAllocationKey(p.Name))
	require.Len(t, addresses, 1)
	require.Equal(t, ip, addresses[0].IP)
	require.Positive(t, c.syncSgPortsQueue.Len())
	require.Positive(t, c.syncVirtualPortsQueue.Len())
}

func TestHandleAddOrUpdatePortRetriesAfterBindFailure(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "retry-port"},
		Spec:       kubeovnv1.PortSpec{Subnet: subnet.Name},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)

	expectCreate := func(createErr error) {
		fc.mockOvnClient.EXPECT().CreateLogicalSwitchPort(
			subnet.Name, p.Name, "10.0.0.2", gomock.Any(), p.Name, "", false, "", "", true, gomock.Any(), subnet.Spec.Vpc,
		).Return(createErr)
	}
	fc.mockOvnClient.EXPECT().GetLogicalSwitchPort(p.Name, true).Return(nil, nil)
	expectCreate(errors.New("ovn unavailable"))

	err = c.handleAddOrUpdatePort(p.Name)
	require.ErrorContains(t, err, "ovn unavailable")
	got, getErr := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), p.Name, metav1.GetOptions{})
	require.NoError(t, getErr)
	require.Equal(t, kubeovnv1.PortPhaseError, got.Status.Phase)
	require.Equal(t, "10.0.0.2", got.Status.IPAddress)
	require.Len(t, c.ipam.GetPodAddress(portAllocationKey(p.Name)), 1)
	require.NoError(t, fc.fakeInformers.portInformer.Informer().GetStore().Update(got))

	fc.mockOvnClient.EXPECT().GetLogicalSwitchPort(p.Name, true).Return(nil, nil)
	expectCreate(nil)
	require.NoError(t, c.handleAddOrUpdatePort(p.Name))
	got, getErr = c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), p.Name, metav1.GetOptions{})
	require.NoError(t, getErr)
	require.Equal(t, kubeovnv1.PortPhaseReady, got.Status.Phase)
	require.Equal(t, "10.0.0.2", got.Status.IPAddress)
	require.True(t, got.Status.IsReady())
}

func TestHandleAddOrUpdatePortWaitsForSubnetReady(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	subnet.Status.Conditions = nil
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "waiting-port", Generation: 7},
		Spec:       kubeovnv1.PortSpec{Subnet: subnet.Name},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)

	require.NoError(t, c.handleAddOrUpdatePort(p.Name))
	require.Empty(t, c.ipam.GetPodAddress(portAllocationKey(p.Name)))
	got, getErr := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), p.Name, metav1.GetOptions{})
	require.NoError(t, getErr)
	require.Equal(t, kubeovnv1.PortPhasePending, got.Status.Phase)
	ready := got.Status.GetCondition(kubeovnv1.Ready)
	require.NotNil(t, ready)
	require.Equal(t, corev1.ConditionFalse, ready.Status)
	require.Equal(t, int64(7), ready.ObservedGeneration)

	readySubnet := subnet.DeepCopy()
	readySubnet.Status.Conditions = []kubeovnv1.Condition{{
		Type:   kubeovnv1.Ready,
		Status: corev1.ConditionTrue,
	}}
	require.NoError(t, fc.fakeInformers.subnetInformer.Informer().GetStore().Update(readySubnet))
	require.NoError(t, fc.fakeInformers.portInformer.Informer().GetStore().Update(got))
	fc.mockOvnClient.EXPECT().GetLogicalSwitchPort(p.Name, true).Return(nil, nil)
	fc.mockOvnClient.EXPECT().CreateLogicalSwitchPort(
		subnet.Name, p.Name, "10.0.0.2", gomock.Any(), p.Name, "", false, "", "", true, gomock.Any(), subnet.Spec.Vpc,
	).Return(nil)
	require.NoError(t, c.handleAddOrUpdatePort(p.Name))
	got, getErr = c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), p.Name, metav1.GetOptions{})
	require.NoError(t, getErr)
	require.Equal(t, kubeovnv1.PortPhaseReady, got.Status.Phase)
	require.Equal(t, "10.0.0.2", got.Status.IPAddress)
}

func TestHandleAddOrUpdatePortRejectsStaticIPOwnedByIPPool(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-ip-port"},
		Spec: kubeovnv1.PortSpec{
			Subnet:      subnet.Name,
			V4IPAddress: "10.0.0.20",
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)
	require.NoError(t, c.ipam.AddOrUpdateIPPool(subnet.Name, "reserved-pool", []string{"10.0.0.20"}))

	err = c.handleAddOrUpdatePort(p.Name)
	require.Error(t, err)
	require.ErrorIs(t, err, ovnipam.ErrOutOfRange)
	got, getErr := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), p.Name, metav1.GetOptions{})
	require.NoError(t, getErr)
	require.Equal(t, kubeovnv1.PortPhaseError, got.Status.Phase)
	require.False(t, got.Status.IsReady())
}

func TestHandleAddOrUpdatePortRejectsSubnetGateway(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "gateway-port"},
		Spec: kubeovnv1.PortSpec{
			Subnet:      subnet.Name,
			V4IPAddress: "10.0.0.1",
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)

	err = c.handleAddOrUpdatePort(p.Name)
	require.ErrorContains(t, err, "subnet gateway")
	require.Empty(t, c.ipam.GetPodAddress(portAllocationKey(p.Name)))
}

func TestHandleAddOrUpdatePortRefusesForeignLSP(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "pod.default"},
		Spec:       kubeovnv1.PortSpec{Subnet: subnet.Name},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)

	fc.mockOvnClient.EXPECT().GetLogicalSwitchPort(p.Name, true).Return(&ovnnb.LogicalSwitchPort{
		Name:        p.Name,
		ExternalIDs: map[string]string{ovs.LogicalSwitchKey: subnet.Name, "pod": "default/pod"},
	}, nil)
	err = c.handleAddOrUpdatePort(p.Name)
	require.ErrorContains(t, err, "already managed by another kube-ovn resource")
	got, getErr := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), p.Name, metav1.GetOptions{})
	require.NoError(t, getErr)
	require.Equal(t, kubeovnv1.PortPhaseError, got.Status.Phase)
}

func TestHandleAddOrUpdatePortMovesOwnedLSPToCurrentSubnet(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "moved-port"},
		Spec:       kubeovnv1.PortSpec{Subnet: subnet.Name},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)

	fc.mockOvnClient.EXPECT().GetLogicalSwitchPort(p.Name, true).Return(&ovnnb.LogicalSwitchPort{
		Name:        p.Name,
		ExternalIDs: map[string]string{ovs.LogicalSwitchKey: "old-subnet", ovs.PortKey: p.Name},
	}, nil)
	fc.mockOvnClient.EXPECT().CreateLogicalSwitchPort(
		subnet.Name, p.Name, "10.0.0.2", gomock.Any(), p.Name, "", false, "", "", true, gomock.Any(), subnet.Spec.Vpc,
	).Return(nil)

	require.NoError(t, c.handleAddOrUpdatePort(p.Name))
	got, getErr := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), p.Name, metav1.GetOptions{})
	require.NoError(t, getErr)
	require.Equal(t, kubeovnv1.PortPhaseReady, got.Status.Phase)
}

func TestHandleAddOrUpdatePortRefusesExistingIPCRName(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "existing-ip"},
		Spec:       kubeovnv1.PortSpec{Subnet: subnet.Name},
	}
	ip := &kubeovnv1.IP{
		ObjectMeta: metav1.ObjectMeta{Name: p.Name},
		Spec:       kubeovnv1.IPSpec{Subnet: subnet.Name},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		IPs:        []*kubeovnv1.IP{ip},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)

	err = c.handleAddOrUpdatePort(p.Name)
	require.ErrorContains(t, err, "already used by ip resource")
	require.Empty(t, c.ipam.GetPodAddress(portAllocationKey(p.Name)), "a name conflict must not allocate IPAM")
}

func TestDirectPodAllocationUsesDirectLSPWithoutPortCR(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	portName := ovs.PodNameToPortName("pod", "default", util.OvnProvider)
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "pod", Namespace: "default",
		Annotations: map[string]string{util.LogicalSwitchAnnotation: subnet.Name},
	}}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Vpcs:       []*kubeovnv1.Vpc{{ObjectMeta: metav1.ObjectMeta{Name: "ovn-cluster"}, Status: kubeovnv1.VpcStatus{TunnelKey: 1234}}},
		Pods:       []*corev1.Pod{pod},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)
	fc.mockOvnClient.EXPECT().GetLogicalSwitchPort(portName, true).Return(nil, nil)
	fc.mockOvnClient.EXPECT().CreateLogicalSwitchPort(
		subnet.Name, portName, "10.0.0.2", gomock.Any(), "pod", "default", false, "", "", true, gomock.Any(), subnet.Spec.Vpc,
	).Return(nil)

	updated, err := c.reconcileAllocateSubnets(pod, []*kubeovnNet{{
		Type:         providerTypeOriginal,
		ProviderName: util.OvnProvider,
		Subnet:       subnet,
	}})
	require.NoError(t, err)
	require.Equal(t, "10.0.0.2", updated.Annotations[util.IPAddressAnnotation])
	require.Len(t, c.ipam.GetPodAddress("default/pod"), 1)
}

func TestDirectPodBindRejectsPortCRName(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	portName := ovs.PodNameToPortName("pod", "default", util.OvnProvider)
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{{ObjectMeta: metav1.ObjectMeta{Name: portName}, Spec: kubeovnv1.PortSpec{Subnet: subnet.Name}}},
		EnablePort: true,
	})
	require.NoError(t, err)
	require.ErrorContains(t, fc.fakeController.ensureDirectPodLSPNameAvailable(portName), "reserved by port")
}

func TestDirectPodBindRejectsPortOwnedLSP(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	portName := ovs.PodNameToPortName("pod", "default", util.OvnProvider)
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "default"}}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Vpcs:       []*kubeovnv1.Vpc{{ObjectMeta: metav1.ObjectMeta{Name: "ovn-cluster"}, Status: kubeovnv1.VpcStatus{TunnelKey: 1234}}},
		Pods:       []*corev1.Pod{pod},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)
	fc.mockOvnClient.EXPECT().GetLogicalSwitchPort(portName, true).Return(&ovnnb.LogicalSwitchPort{
		Name:        portName,
		ExternalIDs: map[string]string{ovs.PortKey: "other-port"},
	}, nil)

	_, err = c.reconcileAllocateSubnets(pod, []*kubeovnNet{{
		Type:         providerTypeOriginal,
		ProviderName: util.OvnProvider,
		Subnet:       subnet,
	}})
	require.ErrorContains(t, err, "already owned by port other-port")
	require.Empty(t, c.ipam.GetPodAddress("default/pod"), "an LSP ownership conflict must fail before IPAM allocation")
}

func TestHandleSubnetFinalizerWaitsForActivePorts(t *testing.T) {
	now := metav1.Now()
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	subnet.DeletionTimestamp = &now
	subnet.Finalizers = []string{util.KubeOVNControllerFinalizer}
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "active-port"},
		Spec:       kubeovnv1.PortSpec{Subnet: subnet.Name},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController

	_, deleted, err := c.handleSubnetFinalizer(subnet.DeepCopy())
	require.NoError(t, err)
	require.False(t, deleted, "a subnet with an active Port must keep its finalizer even when usingIPs is zero")

	terminating := p.DeepCopy()
	terminating.DeletionTimestamp = &now
	require.NoError(t, fc.fakeInformers.portInformer.Informer().GetStore().Update(terminating))
	_, deleted, err = c.handleSubnetFinalizer(subnet.DeepCopy())
	require.NoError(t, err)
	require.True(t, deleted, "a terminating Port must not block subnet finalizer release")
}

func TestReconcileDeletePortCleansDataPlaneBeforeIPAM(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	now := metav1.Now()
	const mac = "02:00:00:00:00:20"
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "delete-port",
			DeletionTimestamp: &now,
			Finalizers:        []string{util.KubeOVNControllerFinalizer},
		},
		Spec: kubeovnv1.PortSpec{Subnet: subnet.Name},
		Status: kubeovnv1.PortStatus{
			Phase:       kubeovnv1.PortPhaseReady,
			V4IPAddress: "10.0.0.2",
			IPAddress:   "10.0.0.2",
			MACAddress:  mac,
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)
	_, _, _, err = c.ipam.GetStaticAddress(portAllocationKey(p.Name), p.Name, "10.0.0.2", ptrTo(mac), subnet.Name, true)
	require.NoError(t, err)

	lsp := &ovnnb.LogicalSwitchPort{
		Name: p.Name,
		ExternalIDs: map[string]string{
			ovs.LogicalSwitchKey: subnet.Name,
			ovs.PortKey:          p.Name,
		},
	}
	fc.mockOvnClient.EXPECT().GetLogicalSwitchPort(p.Name, true).Return(lsp, nil)
	fc.mockOvnClient.EXPECT().DeleteLogicalSwitchPort(p.Name).Return(nil)

	require.NoError(t, c.handleAddOrUpdatePort(p.Name))
	got, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), p.Name, metav1.GetOptions{})
	if err == nil {
		require.NotContains(t, got.Finalizers, util.KubeOVNControllerFinalizer)
	} else {
		require.True(t, k8serrors.IsNotFound(err))
	}
	require.Empty(t, c.ipam.GetPodAddress(portAllocationKey(p.Name)))
	require.Positive(t, c.updateSubnetStatusQueue.Len())
}

func TestReconcileDeletePortReleasesSpecSubnetWhenLSPDrifted(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	now := metav1.Now()
	const mac = "02:00:00:00:00:22"
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "drifted-port",
			DeletionTimestamp: &now,
			Finalizers:        []string{util.KubeOVNControllerFinalizer},
		},
		Spec: kubeovnv1.PortSpec{Subnet: subnet.Name},
		Status: kubeovnv1.PortStatus{
			Phase:       kubeovnv1.PortPhaseReady,
			V4IPAddress: "10.0.0.2",
			IPAddress:   "10.0.0.2",
			MACAddress:  mac,
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)
	_, _, _, err = c.ipam.GetStaticAddress(portAllocationKey(p.Name), p.Name, "10.0.0.2", ptrTo(mac), subnet.Name, true)
	require.NoError(t, err)

	fc.mockOvnClient.EXPECT().GetLogicalSwitchPort(p.Name, true).Return(&ovnnb.LogicalSwitchPort{
		Name: p.Name,
		ExternalIDs: map[string]string{
			ovs.LogicalSwitchKey: "drifted-subnet",
			ovs.PortKey:          p.Name,
		},
	}, nil)
	fc.mockOvnClient.EXPECT().DeleteLogicalSwitchPort(p.Name).Return(nil)

	require.NoError(t, c.handleAddOrUpdatePort(p.Name))
	require.Empty(t, c.ipam.GetPodAddress(portAllocationKey(p.Name)))
}

func TestReconcileDeletePortKeepsIPAMWhenLSPDeleteFails(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	now := metav1.Now()
	const mac = "02:00:00:00:00:21"
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "delete-fail-port",
			DeletionTimestamp: &now,
			Finalizers:        []string{util.KubeOVNControllerFinalizer},
		},
		Spec: kubeovnv1.PortSpec{Subnet: subnet.Name},
		Status: kubeovnv1.PortStatus{
			V4IPAddress: "10.0.0.2",
			IPAddress:   "10.0.0.2",
			MACAddress:  mac,
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)
	_, _, _, err = c.ipam.GetStaticAddress(portAllocationKey(p.Name), p.Name, "10.0.0.2", ptrTo(mac), subnet.Name, true)
	require.NoError(t, err)

	fc.mockOvnClient.EXPECT().GetLogicalSwitchPort(p.Name, true).Return(&ovnnb.LogicalSwitchPort{
		Name:        p.Name,
		ExternalIDs: map[string]string{ovs.LogicalSwitchKey: subnet.Name, ovs.PortKey: p.Name},
	}, nil)
	fc.mockOvnClient.EXPECT().DeleteLogicalSwitchPort(p.Name).Return(errors.New("ovn unavailable"))

	err = c.handleAddOrUpdatePort(p.Name)
	require.ErrorContains(t, err, "ovn unavailable")
	require.Len(t, c.ipam.GetPodAddress(portAllocationKey(p.Name)), 1)
	got, getErr := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), p.Name, metav1.GetOptions{})
	require.NoError(t, getErr)
	require.Contains(t, got.Finalizers, util.KubeOVNControllerFinalizer)
}

func TestMarkAndCleanLSPKeepsPortAndCollectsOrphan(t *testing.T) {
	oldLastNoPodLSP := lastNoPodLSP
	lastNoPodLSP = strset.New()
	t.Cleanup(func() { lastNoPodLSP = oldLastNoPodLSP })

	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	keep := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "keep-port", Labels: map[string]string{util.SubnetNameLabel: subnet.Name}},
		Spec:       kubeovnv1.PortSpec{Subnet: subnet.Name},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{keep},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)
	_, _, _, err = c.ipam.GetRandomAddress(portAllocationKey("orphan-port"), "orphan-port", nil, subnet.Name, "", nil, true)
	require.NoError(t, err)

	lsps := []ovnnb.LogicalSwitchPort{
		{Name: keep.Name, UUID: "uuid-keep", ExternalIDs: map[string]string{ovs.LogicalSwitchKey: subnet.Name, ovs.PortKey: keep.Name}},
		{Name: "orphan-port", UUID: "uuid-orphan", ExternalIDs: map[string]string{ovs.LogicalSwitchKey: subnet.Name, ovs.PortKey: "orphan-port"}},
	}
	fc.mockOvnClient.EXPECT().ListNormalLogicalSwitchPorts(false, nil).Return(lsps, nil).Times(2)
	fc.mockOvnClient.EXPECT().DeleteLogicalSwitchPortByUUID(subnet.Name, "uuid-orphan").Return(nil)

	require.NoError(t, c.markAndCleanLSP())
	require.NoError(t, c.markAndCleanLSP())
	require.Empty(t, c.ipam.GetPodAddress(portAllocationKey("orphan-port")))
}

func TestGcOrphanPortLSPKeepsNewlyCreatedPort(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)
	const portName = "new-port"
	key := portAllocationKey(portName)
	_, _, _, err = c.ipam.GetRandomAddress(key, portName, nil, subnet.Name, "", nil, true)
	require.NoError(t, err)
	_, err = c.config.KubeOvnClient.KubeovnV1().Ports().Create(context.Background(), &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: portName},
		Spec:       kubeovnv1.PortSpec{Subnet: subnet.Name},
	}, metav1.CreateOptions{})
	require.NoError(t, err)

	require.NoError(t, c.gcOrphanPortLSP(&ovnnb.LogicalSwitchPort{
		Name:        portName,
		UUID:        "uuid-new",
		ExternalIDs: map[string]string{ovs.LogicalSwitchKey: subnet.Name, ovs.PortKey: portName},
	}, portName))
	require.Len(t, c.ipam.GetPodAddress(key), 1)
}

func TestGcPortReleasesStalePortIPAM(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)
	_, _, _, err = c.ipam.GetRandomAddress(portAllocationKey("stale-port"), "stale-port", nil, subnet.Name, "", nil, true)
	require.NoError(t, err)
	fc.mockOvnClient.EXPECT().ListNormalLogicalSwitchPorts(false, nil).Return(nil, nil)

	require.NoError(t, c.gcPort())
	require.Empty(t, c.ipam.GetPodAddress(portAllocationKey("stale-port")))
	require.Equal(t, 1, c.updateSubnetStatusQueue.Len(), "stale IPAM release must refresh subnet accounting")
}

func TestReleaseStalePortAllocationChecksAuthoritativePort(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)
	const portName = "late-cache-port"
	key := portAllocationKey(portName)
	_, _, _, err = c.ipam.GetRandomAddress(key, portName, nil, subnet.Name, "", nil, true)
	require.NoError(t, err)
	_, err = c.config.KubeOvnClient.KubeovnV1().Ports().Create(context.Background(), &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: portName},
		Spec:       kubeovnv1.PortSpec{Subnet: subnet.Name},
	}, metav1.CreateOptions{})
	require.NoError(t, err)

	require.NoError(t, c.releaseStalePortAllocation(key, portName))
	require.Len(t, c.ipam.GetPodAddress(key), 1, "an authoritative Port create must protect its allocation from cache lag")
}

func TestGcPortRequeuesPortMissingIPAMAllocation(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "missing-ipam-port", Labels: map[string]string{util.SubnetNameLabel: subnet.Name}},
		Spec:       kubeovnv1.PortSpec{Subnet: subnet.Name},
		Status: kubeovnv1.PortStatus{
			Phase:       kubeovnv1.PortPhaseReady,
			V4IPAddress: "10.0.0.2",
			IPAddress:   "10.0.0.2",
			MACAddress:  "02:00:00:00:00:60",
			Conditions: []kubeovnv1.Condition{{
				Type:   kubeovnv1.Ready,
				Status: corev1.ConditionTrue,
			}},
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)

	require.NoError(t, c.gcPort())
	require.Equal(t, 1, c.addOrUpdatePortQueue.Len())
}

func TestGcPortKeepsStaleIPAMWhilePortLSPExists(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)
	_, _, _, err = c.ipam.GetRandomAddress(portAllocationKey("orphan-port"), "orphan-port", nil, subnet.Name, "", nil, true)
	require.NoError(t, err)
	fc.mockOvnClient.EXPECT().ListNormalLogicalSwitchPorts(false, nil).Return([]ovnnb.LogicalSwitchPort{{
		Name:        "orphan-port",
		ExternalIDs: map[string]string{ovs.PortKey: "orphan-port", ovs.LogicalSwitchKey: subnet.Name},
	}}, nil)

	require.NoError(t, c.gcPort())
	require.Len(t, c.ipam.GetPodAddress(portAllocationKey("orphan-port")), 1,
		"IPAM must remain held until LSP GC removes the data plane")
}

func TestMarkAndCleanLSPDoesNotWaitForNonOVNPort(t *testing.T) {
	oldLastNoPodLSP := lastNoPodLSP
	lastNoPodLSP = strset.New()
	t.Cleanup(func() { lastNoPodLSP = oldLastNoPodLSP })

	subnet := readyPortTestSubnet("ipam-subnet", "10.0.0.0/24", "10.0.0.1")
	subnet.Spec.Provider = "non-ovn"
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "non-ovn-port", Labels: map[string]string{util.SubnetNameLabel: subnet.Name}},
		Spec:       kubeovnv1.PortSpec{Subnet: subnet.Name},
		Status: kubeovnv1.PortStatus{
			Phase:       kubeovnv1.PortPhaseReady,
			V4IPAddress: "10.0.0.2",
			IPAddress:   "10.0.0.2",
			MACAddress:  "02:00:00:00:00:50",
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	fc.mockOvnClient.EXPECT().ListNormalLogicalSwitchPorts(false, nil).Return(nil, nil)

	require.NoError(t, c.markAndCleanLSP())
	require.Zero(t, c.addOrUpdatePortQueue.Len(), "a non-OVN port must not be requeued for a missing LSP")
}

func TestInitIPAMRestoresPortAllocation(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	const mac = "02:00:00:00:00:30"
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "restore-port"},
		Spec:       kubeovnv1.PortSpec{Subnet: subnet.Name},
		Status: kubeovnv1.PortStatus{
			Phase:       kubeovnv1.PortPhaseReady,
			V4IPAddress: "10.0.0.2",
			IPAddress:   "10.0.0.2",
			MACAddress:  mac,
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController

	require.NoError(t, c.InitIPAM())
	addresses := c.ipam.GetPodAddress(portAllocationKey(p.Name))
	require.Len(t, addresses, 1)
	require.Equal(t, "10.0.0.2", addresses[0].IP)
	require.Equal(t, mac, addresses[0].Mac)
}

func TestInitIPAMRestoresNonOVNPortWithoutMAC(t *testing.T) {
	subnet := readyPortTestSubnet("ipam-subnet", "10.0.0.0/24", "10.0.0.1")
	subnet.Spec.Provider = "non-ovn"
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "ipam-port"},
		Spec:       kubeovnv1.PortSpec{Subnet: subnet.Name},
		Status: kubeovnv1.PortStatus{
			Phase:       kubeovnv1.PortPhaseReady,
			V4IPAddress: "10.0.0.2",
			IPAddress:   "10.0.0.2",
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController

	require.NoError(t, c.InitIPAM())
	addresses := c.ipam.GetPodAddress(portAllocationKey(p.Name))
	require.Len(t, addresses, 1)
	require.Equal(t, "10.0.0.2", addresses[0].IP)
	require.Empty(t, addresses[0].Mac, "a non-OVN port without a MAC must not acquire one during IPAM restore")
}

func TestCalculateUsingIPsCountsPorts(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "counted-port", Labels: map[string]string{util.SubnetNameLabel: subnet.Name}},
		Spec:       kubeovnv1.PortSpec{Subnet: subnet.Name},
		Status: kubeovnv1.PortStatus{
			Phase:       kubeovnv1.PortPhaseReady,
			V4IPAddress: "10.0.0.2",
			IPAddress:   "10.0.0.2",
			MACAddress:  "02:00:00:00:00:40",
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)
	_, _, _, err = c.ipam.GetStaticAddress(portAllocationKey(p.Name), p.Name, "10.0.0.2", ptrTo("02:00:00:00:00:40"), subnet.Name, true)
	require.NoError(t, err)

	updated, err := c.calcSubnetStatusIP(subnet.DeepCopy())
	require.NoError(t, err)
	require.Equal(t, float64(1), updated.Status.V4UsingIPs)
	require.Equal(t, "10.0.0.2", updated.Status.V4UsingIPRange)
}

func TestCalculateUsingIPsSkipsPortOnSubnetExcludeIP(t *testing.T) {
	subnet := readyPortTestSubnet("port-subnet", "10.0.0.0/24", "10.0.0.1")
	subnet.Spec.ExcludeIps = append(subnet.Spec.ExcludeIps, "10.0.0.50")
	p := &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "excluded-port", Labels: map[string]string{util.SubnetNameLabel: subnet.Name}},
		Spec:       kubeovnv1.PortSpec{Subnet: subnet.Name, V4IPAddress: "10.0.0.50"},
		Status: kubeovnv1.PortStatus{
			Phase:       kubeovnv1.PortPhaseReady,
			V4IPAddress: "10.0.0.50",
			IPAddress:   "10.0.0.50",
			MACAddress:  "02:00:00:00:00:70",
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{p},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)
	_, _, _, err = c.ipam.GetStaticAddress(portAllocationKey(p.Name), p.Name, "10.0.0.50", ptrTo("02:00:00:00:00:70"), subnet.Name, true)
	require.NoError(t, err)

	updated, err := c.calcSubnetStatusIP(subnet.DeepCopy())
	require.NoError(t, err)
	require.Equal(t, float64(0), updated.Status.V4UsingIPs,
		"an explicitly excluded address must not be counted again on top of excludeIps")
}

func ptrTo[T any](v T) *T {
	return &v
}
