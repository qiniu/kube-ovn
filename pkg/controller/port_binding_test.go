package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	nadv1 "github.com/k8snetworkplumbingwg/network-attachment-definition-client/pkg/apis/k8s.cni.cncf.io/v1"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
	"github.com/kubeovn/kube-ovn/pkg/ovs"
	"github.com/kubeovn/kube-ovn/pkg/ovsdb/ovnnb"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

func readyPortForPodBinding(name, subnet, ip, mac string) *kubeovnv1.Port {
	return &kubeovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       kubeovnv1.PortSpec{Subnet: subnet},
		Status: kubeovnv1.PortStatus{
			Phase:             kubeovnv1.PortPhaseReady,
			V4IPAddress:       ip,
			IPAddress:         ip,
			MACAddress:        mac,
			LogicalSwitchPort: name,
			Conditions: []kubeovnv1.Condition{{
				Type:   kubeovnv1.Ready,
				Status: corev1.ConditionTrue,
			}},
		},
	}
}

func TestReconcilePodWithPortAnnotationUsesPortIdentity(t *testing.T) {
	subnet := readyPortTestSubnet("ovn-default", "10.0.0.0/24", "10.0.0.1")
	subnet.Status.V4AvailableIPs = 254
	const (
		portName = "pod-port"
		portIP   = "10.0.0.10"
		portMAC  = "02:00:00:00:00:10"
	)
	port := readyPortForPodBinding(portName, subnet.Name, portIP, portMAC)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "port-pod",
			Namespace: "default",
			UID:       "port-pod-uid",
			Annotations: map[string]string{
				util.PortAnnotation: portName,
			},
		},
		Spec: corev1.PodSpec{NodeName: "node-1"},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets: []*kubeovnv1.Subnet{subnet},
		Ports:   []*kubeovnv1.Port{port},
		Pods:    []*corev1.Pod{pod},
		Vpcs: []*kubeovnv1.Vpc{{
			ObjectMeta: metav1.ObjectMeta{Name: "ovn-cluster"},
			Status:     kubeovnv1.VpcStatus{TunnelKey: 1234},
		}},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)
	_, _, _, err = c.ipam.GetStaticAddress(portAllocationKey(portName), portName, portIP, ptrTo(portMAC), subnet.Name, true)
	require.NoError(t, err)

	podNets, err := c.getPodKubeovnNets(pod)
	require.NoError(t, err)
	require.Len(t, podNets, 1)
	require.Equal(t, portName, podNets[0].PortName)

	updated, err := c.reconcileAllocateSubnets(pod, podNets)
	require.NoError(t, err)
	require.Equal(t, portIP, updated.Annotations[util.IPAddressAnnotation])
	require.Equal(t, portMAC, updated.Annotations[util.MacAddressAnnotation])
	require.Equal(t, subnet.Name, updated.Annotations[util.LogicalSwitchAnnotation])
	require.Equal(t, portName, updated.Annotations[util.LSPNameAnnotation])
	require.Equal(t, "true", updated.Annotations[util.AllocatedAnnotation])
	resolvedNets, err := c.getPodKubeovnNets(updated)
	require.NoError(t, err)
	require.Len(t, resolvedNets, 1)
	require.NotNil(t, resolvedNets[0].Subnet, "allocated port-backed pods must resolve their Subnet on later reconciles")
	require.Equal(t, subnet.Name, resolvedNets[0].Subnet.Name)
	require.Equal(t, portName, resolvedNets[0].PortName)

	require.Empty(t, c.ipam.GetPodAddress("default/port-pod"), "a port-backed pod must not allocate a pod IPAM key")
	require.Len(t, c.ipam.GetPodAddress(portAllocationKey(portName)), 1, "the Port keeps ownership of the IPAM allocation")
	if _, err = c.config.KubeOvnClient.KubeovnV1().IPs().Get(context.Background(), "port-pod.default", metav1.GetOptions{}); !k8serrors.IsNotFound(err) {
		require.True(t, k8serrors.IsNotFound(err), "a port-backed pod must not create a pod IP CR")
	}

	boundPort, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), portName, metav1.GetOptions{})
	require.NoError(t, err)
	require.NotNil(t, boundPort.Status.BoundPod)
	require.Equal(t, pod.Namespace, boundPort.Status.BoundPod.Namespace)
	require.Equal(t, pod.Name, boundPort.Status.BoundPod.Name)
	require.Equal(t, string(pod.UID), boundPort.Status.BoundPod.UID)
	require.Equal(t, util.OvnProvider, boundPort.Status.BoundPod.Provider)
}

func TestReconcilePodWithPortAnnotationRejectsBoundPort(t *testing.T) {
	subnet := readyPortTestSubnet("ovn-default", "10.0.0.0/24", "10.0.0.1")
	subnet.Status.V4AvailableIPs = 254
	port := readyPortForPodBinding("busy-port", subnet.Name, "10.0.0.10", "02:00:00:00:00:10")
	port.Status.BoundPod = &kubeovnv1.PortBoundPod{
		Namespace: "default",
		Name:      "other-pod",
		UID:       "other-pod-uid",
		Provider:  util.OvnProvider,
	}
	otherPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "other-pod", Namespace: "default", UID: "other-pod-uid", Annotations: map[string]string{
			util.PortAnnotation: "busy-port",
		}},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "port-pod", Namespace: "default", UID: "port-pod-uid", Annotations: map[string]string{
			util.PortAnnotation: "busy-port",
		}},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{port},
		Pods:       []*corev1.Pod{otherPod, pod},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)

	podNets, err := c.getPodKubeovnNets(pod)
	require.NoError(t, err)
	_, err = c.reconcileAllocateSubnets(pod, podNets)
	require.ErrorContains(t, err, "already bound to pod default/other-pod")
	require.Empty(t, c.ipam.GetPodAddress("default/port-pod"))
}

func TestPortDeleteWaitsForBoundPod(t *testing.T) {
	now := metav1.Now()
	subnet := readyPortTestSubnet("port-binding-subnet", "10.0.0.0/24", "10.0.0.1")
	const (
		portName = "bound-delete-port"
		podName  = "bound-pod"
		podUID   = "bound-pod-uid"
	)
	port := readyPortForPodBinding(portName, subnet.Name, "10.0.0.10", "02:00:00:00:00:10")
	port.DeletionTimestamp = &now
	port.Finalizers = []string{util.KubeOVNControllerFinalizer}
	port.Status.BoundPod = &kubeovnv1.PortBoundPod{
		Namespace: "default",
		Name:      podName,
		UID:       podUID,
		Provider:  util.OvnProvider,
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: "default", UID: podUID},
		Spec:       corev1.PodSpec{NodeName: "node-1"},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{port},
		Pods:       []*corev1.Pod{pod},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)
	_, _, _, err = c.ipam.GetStaticAddress(portAllocationKey(portName), portName, "10.0.0.10", ptrTo("02:00:00:00:00:10"), subnet.Name, true)
	require.NoError(t, err)

	require.NoError(t, c.handleAddOrUpdatePort(portName))
	got, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), portName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Contains(t, got.Finalizers, util.KubeOVNControllerFinalizer)
	require.Len(t, c.ipam.GetPodAddress(portAllocationKey(portName)), 1)

	require.NoError(t, c.config.KubeClient.CoreV1().Pods("default").Delete(context.Background(), podName, metav1.DeleteOptions{}))
	fc.mockOvnClient.EXPECT().GetLogicalSwitchPort(portName, true).Return(nil, nil)
	require.NoError(t, c.handleAddOrUpdatePort(portName))
	got, err = c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), portName, metav1.GetOptions{})
	if err == nil {
		require.NotContains(t, got.Finalizers, util.KubeOVNControllerFinalizer)
		require.Nil(t, got.Status.BoundPod)
	} else {
		require.True(t, k8serrors.IsNotFound(err))
	}
	require.Empty(t, c.ipam.GetPodAddress(portAllocationKey(portName)))
}

func TestPodDeleteUnbindsPortWithoutDeletingPortResources(t *testing.T) {
	subnet := readyPortTestSubnet("port-binding-subnet", "10.0.0.0/24", "10.0.0.1")
	const (
		portName = "pod-owned-port"
		podName  = "port-pod"
		podUID   = "port-pod-uid"
		portIP   = "10.0.0.10"
		portMAC  = "02:00:00:00:00:10"
	)
	port := readyPortForPodBinding(portName, subnet.Name, portIP, portMAC)
	port.Status.BoundPod = &kubeovnv1.PortBoundPod{
		Namespace: "default",
		Name:      podName,
		UID:       podUID,
		Provider:  util.OvnProvider,
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: "default",
			UID:       podUID,
			Annotations: map[string]string{
				util.PortAnnotation:          portName,
				util.LSPNameAnnotation:       portName,
				util.AllocatedAnnotation:     "true",
				util.IPAddressAnnotation:     portIP,
				util.MacAddressAnnotation:    portMAC,
				util.LogicalSwitchAnnotation: subnet.Name,
				util.EipAnnotation:           "172.16.0.10",
				util.SnatAnnotation:          "172.16.0.11",
			},
		},
		Spec: corev1.PodSpec{NodeName: "node-1"},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{port},
		Pods:       []*corev1.Pod{pod},
		Vpcs:       []*kubeovnv1.Vpc{{ObjectMeta: metav1.ObjectMeta{Name: subnet.Spec.Vpc}}},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	c.config.EnableEipSnat = true
	addPortTestIPAM(t, c, subnet)
	_, _, _, err = c.ipam.GetStaticAddress(portAllocationKey(portName), portName, portIP, ptrTo(portMAC), subnet.Name, true)
	require.NoError(t, err)

	c.deletingPodObjMap.Store("default/"+podName, pod)
	fc.mockOvnClient.EXPECT().ListNormalLogicalSwitchPorts(true, map[string]string{"pod": "default/" + podName}).Return(nil, nil)
	fc.mockOvnClient.EXPECT().DeleteLogicalRouterPolicy(subnet.Spec.Vpc, util.NorthGatewayRoutePolicyPriority, "ip4.src == "+portIP).Return(nil)
	fc.mockOvnClient.EXPECT().DeleteNat(subnet.Spec.Vpc, ovnnb.NATTypeDNATAndSNAT, "172.16.0.10", portIP).Return(nil)
	fc.mockOvnClient.EXPECT().DeleteNat(subnet.Spec.Vpc, ovnnb.NATTypeSNAT, "", portIP).Return(nil)
	fc.mockOvnClient.EXPECT().RemovePortFromPortGroups(portName).Return(nil)
	require.NoError(t, c.handleDeletePod("default/"+podName))

	got, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), portName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Nil(t, got.Status.BoundPod)
	require.Len(t, c.ipam.GetPodAddress(portAllocationKey(portName)), 1, "deleting the consumer pod must keep the Port allocation")
}

func TestPodDeleteLeavesUnrelatedVipReservation(t *testing.T) {
	subnet := readyPortTestSubnet("port-binding-subnet", "10.0.0.0/24", "10.0.0.1")
	const (
		portName = "vip-port"
		podName  = "port-pod"
		podUID   = "port-pod-uid"
		vipName  = "external-vip"
	)
	port := readyPortForPodBinding(portName, subnet.Name, "10.0.0.10", "02:00:00:00:00:10")
	port.Status.BoundPod = &kubeovnv1.PortBoundPod{
		Namespace: "default",
		Name:      podName,
		UID:       podUID,
		Provider:  util.OvnProvider,
	}
	vip := &kubeovnv1.Vip{
		ObjectMeta: metav1.ObjectMeta{Name: vipName, Labels: map[string]string{util.IPReservedLabel: "other.default"}},
		Spec:       kubeovnv1.VipSpec{Namespace: "default", Subnet: subnet.Name},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: "default",
			UID:       podUID,
			Annotations: map[string]string{
				util.PortAnnotation:          portName,
				util.LSPNameAnnotation:       portName,
				util.AllocatedAnnotation:     "true",
				util.IPAddressAnnotation:     "10.0.0.10",
				util.MacAddressAnnotation:    "02:00:00:00:00:10",
				util.LogicalSwitchAnnotation: subnet.Name,
				util.VipAnnotation:           vipName,
			},
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{port},
		Vips:       []*kubeovnv1.Vip{vip},
		Pods:       []*corev1.Pod{pod},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController

	c.deletingPodObjMap.Store("default/"+podName, pod)
	fc.mockOvnClient.EXPECT().ListNormalLogicalSwitchPorts(true, map[string]string{"pod": "default/" + podName}).Return(nil, nil)
	fc.mockOvnClient.EXPECT().RemovePortFromPortGroups(portName).Return(nil)
	require.NoError(t, c.handleDeletePod("default/"+podName))

	got, err := c.config.KubeOvnClient.KubeovnV1().Vips().Get(context.Background(), vipName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "other.default", got.Labels[util.IPReservedLabel])
}

func TestSyncKubeOvnNetUnbindsPortAfterAnnotationRemoval(t *testing.T) {
	subnet := readyPortTestSubnet("port-binding-subnet", "10.0.0.0/24", "10.0.0.1")
	port := readyPortForPodBinding("removed-port", subnet.Name, "10.0.0.10", "02:00:00:00:00:10")
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "port-pod", Namespace: "default", UID: "port-pod-uid",
		Annotations: map[string]string{
			util.AllocatedAnnotation: "true",
			util.IPAddressAnnotation: "10.0.0.10",
			util.LSPNameAnnotation:   port.Name,
			util.PortAnnotation:      port.Name,
		},
	}}
	port.Status.BoundPod = &kubeovnv1.PortBoundPod{
		Namespace: pod.Namespace, Name: pod.Name, UID: string(pod.UID), Provider: util.OvnProvider,
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets: []*kubeovnv1.Subnet{subnet}, Ports: []*kubeovnv1.Port{port}, Pods: []*corev1.Pod{pod}, EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	fc.mockOvnClient.EXPECT().ListNormalLogicalSwitchPorts(true, map[string]string{"pod": "default/port-pod"}).Return(nil, nil)
	fc.mockOvnClient.EXPECT().RemovePortFromPortGroups(port.Name).Return(nil)

	pod.Annotations[util.PortAnnotation] = ""
	pod.Annotations[util.LSPNameAnnotation] = ""
	_, err = c.syncKubeOvnNet(pod, []*kubeovnNet{{Type: providerTypeOriginal, ProviderName: util.OvnProvider, Subnet: subnet}})
	require.NoError(t, err)
	got, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), port.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Nil(t, got.Status.BoundPod)
}

func TestUnbindPortForPodIgnoresOtherPod(t *testing.T) {
	subnet := readyPortTestSubnet("port-binding-subnet", "10.0.0.0/24", "10.0.0.1")
	port := readyPortForPodBinding("owned-port", subnet.Name, "10.0.0.10", "02:00:00:00:00:10")
	port.Status.BoundPod = &kubeovnv1.PortBoundPod{
		Namespace: "default",
		Name:      "owner",
		UID:       "owner-uid",
		Provider:  util.OvnProvider,
	}
	otherPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "default", UID: "other-uid"}}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{port},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController

	require.NoError(t, c.unbindPortForPod(port.Name, otherPod))
	got, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), port.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.NotNil(t, got.Status.BoundPod)
	require.Equal(t, "owner-uid", got.Status.BoundPod.UID)
}

func TestSyncKubeOvnNetKeepsResolvedDirectIdentity(t *testing.T) {
	subnet := readyPortTestSubnet("port-binding-subnet", "10.0.0.0/24", "10.0.0.1")
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "direct-pod",
			Namespace: "default",
			UID:       "direct-pod-uid",
			Annotations: map[string]string{
				util.LogicalSwitchAnnotation: subnet.Name,
				util.AllocatedAnnotation:     "true",
				util.PortAnnotation:          "new-port-selection",
			},
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Pods:       []*corev1.Pod{pod},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	podNets, err := c.getPodKubeovnNets(pod)
	require.NoError(t, err)
	require.Len(t, podNets, 1)
	require.Empty(t, podNets[0].PortName, "an allocated direct NIC must not switch to a newly added Port annotation")

	directLSP := ovs.PodNameToPortName(pod.Name, pod.Namespace, util.OvnProvider)
	fc.mockOvnClient.EXPECT().ListNormalLogicalSwitchPorts(true, map[string]string{"pod": "default/direct-pod"}).Return(
		[]ovnnb.LogicalSwitchPort{{Name: directLSP, ExternalIDs: map[string]string{"pod": "default/direct-pod"}}}, nil,
	)
	synced, err := c.syncKubeOvnNet(pod, podNets)
	require.NoError(t, err)
	require.Equal(t, pod.UID, synced.UID)
}

func TestPortStatusPatchPreservesBoundPod(t *testing.T) {
	subnet := readyPortTestSubnet("port-binding-subnet", "10.0.0.0/24", "10.0.0.1")
	port := readyPortForPodBinding("status-port", subnet.Name, "10.0.0.10", "02:00:00:00:00:10")
	port.Status.BoundPod = &kubeovnv1.PortBoundPod{
		Namespace: "default",
		Name:      "pod",
		UID:       "pod-uid",
		Provider:  util.OvnProvider,
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{port},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController

	require.NoError(t, c.setPortNotReady(port, "SubnetNotReady", "subnet is not ready"))
	got, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), port.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, port.Status.BoundPod, got.Status.BoundPod)
	require.Equal(t, kubeovnv1.PortPhasePending, got.Status.Phase)
}

func TestPortGcClearsStalePodBinding(t *testing.T) {
	subnet := readyPortTestSubnet("port-binding-subnet", "10.0.0.0/24", "10.0.0.1")
	port := readyPortForPodBinding("stale-binding-port", subnet.Name, "10.0.0.10", "02:00:00:00:00:10")
	port.Status.BoundPod = &kubeovnv1.PortBoundPod{
		Namespace: "default",
		Name:      "missing-pod",
		UID:       "missing-pod-uid",
		Provider:  util.OvnProvider,
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{port},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	fc.mockOvnClient.EXPECT().RemovePortFromPortGroups(port.Name).Return(nil)

	require.NoError(t, c.clearStalePortBinding(port))
	got, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), port.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Nil(t, got.Status.BoundPod)
}

func TestPortGcPreservesBindingWhenPortGroupCleanupFails(t *testing.T) {
	subnet := readyPortTestSubnet("port-binding-subnet", "10.0.0.0/24", "10.0.0.1")
	port := readyPortForPodBinding("stale-binding-port", subnet.Name, "10.0.0.10", "02:00:00:00:00:10")
	port.Status.BoundPod = &kubeovnv1.PortBoundPod{
		Namespace: "default",
		Name:      "missing-pod",
		UID:       "missing-pod-uid",
		Provider:  util.OvnProvider,
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{port},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	fc.mockOvnClient.EXPECT().RemovePortFromPortGroups(port.Name).Return(errors.New("ovn unavailable"))

	require.ErrorContains(t, c.clearStalePortBinding(port), "ovn unavailable")
	got, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), port.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.NotNil(t, got.Status.BoundPod)
}

func TestClaimPortForPodReplacesStaleBinding(t *testing.T) {
	subnet := readyPortTestSubnet("port-binding-subnet", "10.0.0.0/24", "10.0.0.1")
	port := readyPortForPodBinding("reclaim-port", subnet.Name, "10.0.0.10", "02:00:00:00:00:10")
	port.Status.BoundPod = &kubeovnv1.PortBoundPod{
		Namespace: "default",
		Name:      "gone-pod",
		UID:       "gone-pod-uid",
		Provider:  util.OvnProvider,
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "new-pod", Namespace: "default", UID: "new-pod-uid"}, Spec: corev1.PodSpec{NodeName: "node-2"}}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{port},
		Pods:       []*corev1.Pod{pod},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController

	claimed, err := c.claimPortForPod(port.Name, pod, util.OvnProvider)
	require.NoError(t, err)
	require.Equal(t, string(pod.UID), claimed.Status.BoundPod.UID)
	require.Equal(t, pod.Spec.NodeName, claimed.Status.BoundPod.NodeName)
	got, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), port.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, string(pod.UID), got.Status.BoundPod.UID)
}

func TestUpdatePortBoundPodNode(t *testing.T) {
	subnet := readyPortTestSubnet("port-binding-subnet", "10.0.0.0/24", "10.0.0.1")
	port := readyPortForPodBinding("node-port", subnet.Name, "10.0.0.10", "02:00:00:00:00:10")
	port.Status.BoundPod = &kubeovnv1.PortBoundPod{
		Namespace: "default",
		Name:      "pod",
		UID:       "pod-uid",
		Provider:  util.OvnProvider,
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "default", UID: "pod-uid"}}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{port},
		Pods:       []*corev1.Pod{pod},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController

	require.NoError(t, c.updatePortBoundPodNode(port.Name, pod, "different-provider", "node-2"))
	got, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), port.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Empty(t, got.Status.BoundPod.NodeName)

	require.NoError(t, c.updatePortBoundPodNode(port.Name, pod, util.OvnProvider, "node-2"))
	got, err = c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), port.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "node-2", got.Status.BoundPod.NodeName)
}

func TestEnqueueDeletePortWakesBoundPod(t *testing.T) {
	c := &Controller{addOrUpdatePodQueue: newTypedRateLimitingQueue[string]("AddOrUpdatePod", nil)}
	t.Cleanup(c.addOrUpdatePodQueue.ShutDown)
	c.enqueueDelPort(&kubeovnv1.Port{ObjectMeta: metav1.ObjectMeta{Name: "deleted-port"}, Status: kubeovnv1.PortStatus{
		BoundPod: &kubeovnv1.PortBoundPod{Namespace: "default", Name: "bound-pod"},
	}})
	require.Equal(t, 1, c.addOrUpdatePodQueue.Len())
	key, shutdown := c.addOrUpdatePodQueue.Get()
	require.False(t, shutdown)
	c.addOrUpdatePodQueue.Done(key)
	require.Equal(t, "default/bound-pod", key)
}

func TestEnqueuePodsByPortWakesReferencingPod(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "waiting-pod",
			Namespace: "default",
			Annotations: map[string]string{
				util.PortAnnotation: "selected-port",
			},
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{Pods: []*corev1.Pod{pod}})
	require.NoError(t, err)
	c := fc.fakeController
	c.addOrUpdatePodQueue = newTypedRateLimitingQueue[string]("AddOrUpdatePod", nil)
	t.Cleanup(c.addOrUpdatePodQueue.ShutDown)

	c.enqueuePodsByPort("selected-port")
	require.Equal(t, 1, c.addOrUpdatePodQueue.Len())
	key, shutdown := c.addOrUpdatePodQueue.Get()
	require.False(t, shutdown)
	c.addOrUpdatePodQueue.Done(key)
	require.Equal(t, "default/waiting-pod", key)
}

func TestPodPortAnnotationsAreResolvedPerNIC(t *testing.T) {
	defaultSubnet := readyPortTestSubnet("ovn-default", "10.0.0.0/24", "10.0.0.1")
	defaultSubnet.Status.V4AvailableIPs = 254
	attachmentSubnet := &kubeovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{Name: "net1-subnet"},
		Spec: kubeovnv1.SubnetSpec{
			CIDRBlock: "192.168.1.0/24",
			Protocol:  kubeovnv1.ProtocolIPv4,
			Provider:  "net1.default.ovn",
		},
		Status: kubeovnv1.SubnetStatus{V4AvailableIPs: 254},
	}
	nad := &nadv1.NetworkAttachmentDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "net1", Namespace: "default"},
		Spec: nadv1.NetworkAttachmentDefinitionSpec{Config: `{
			"cniVersion": "0.3.1",
			"name": "net1",
			"type": "kube-ovn",
			"server_socket": "/run/openvswitch/kube-ovn-daemon.sock",
			"provider": "net1.default.ovn"
		}`},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "multi-nic-pod",
			Namespace: "default",
			Annotations: map[string]string{
				util.LogicalSwitchAnnotation:          defaultSubnet.Name,
				util.PortAnnotation:                   "default-port",
				nadv1.NetworkAttachmentAnnot:          `[{"name":"net1"}]`,
				"net1.default.ovn.kubernetes.io/port": "attachment-port",
			},
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:            []*kubeovnv1.Subnet{defaultSubnet, attachmentSubnet},
		NetworkAttachments: []*nadv1.NetworkAttachmentDefinition{nad},
		Pods:               []*corev1.Pod{pod},
		EnablePort:         true,
	})
	require.NoError(t, err)

	nets, err := fc.fakeController.getPodKubeovnNets(pod)
	require.NoError(t, err)
	portsByProvider := make(map[string]string, len(nets))
	for _, podNet := range nets {
		portsByProvider[podNet.ProviderName] = podNet.PortName
	}
	require.Equal(t, "default-port", portsByProvider[util.OvnProvider])
	require.Equal(t, "attachment-port", portsByProvider["net1.default.ovn"])

	fc.fakeController.config.EnablePort = false
	nets, err = fc.fakeController.getPodKubeovnNets(pod)
	require.NoError(t, err)
	require.Len(t, nets, 2)
	for _, n := range nets {
		require.Empty(t, n.PortName)
		require.NotNil(t, n.Subnet)
	}
}

func TestAllocatedNonOVNPortBackedPodKeepsPortIdentity(t *testing.T) {
	defaultSubnet := readyPortTestSubnet("ovn-default", "10.244.0.0/24", "10.244.0.1")
	defaultSubnet.Status.V4AvailableIPs = 254
	attachmentSubnet := &kubeovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{Name: "macvlan-subnet"},
		Spec: kubeovnv1.SubnetSpec{
			CIDRBlock: "192.168.1.0/24",
			Protocol:  kubeovnv1.ProtocolIPv4,
			Provider:  "mac1.default",
		},
		Status: kubeovnv1.SubnetStatus{V4AvailableIPs: 254},
	}
	nad := &nadv1.NetworkAttachmentDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "mac1", Namespace: "default"},
		Spec: nadv1.NetworkAttachmentDefinitionSpec{Config: `{
			"cniVersion": "0.3.1",
			"name": "mac1",
			"type": "macvlan",
			"provider": "mac1.default"
		}`},
	}
	const (
		portName = "mac-port"
		podName  = "mac-pod"
		podUID   = "mac-pod-uid"
		provider = "mac1.default"
	)
	port := readyPortForPodBinding(portName, attachmentSubnet.Name, "192.168.1.10", "")
	port.Status.BoundPod = &kubeovnv1.PortBoundPod{
		Namespace: "default",
		Name:      podName,
		UID:       podUID,
		Provider:  provider,
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: "default",
			UID:       podUID,
			Annotations: map[string]string{
				util.LogicalSwitchAnnotation:                            defaultSubnet.Name,
				util.AllocatedAnnotation:                                "true",
				nadv1.NetworkAttachmentAnnot:                            `[{"name":"mac1"}]`,
				fmt.Sprintf(util.PortAnnotationTemplate, provider):      portName,
				fmt.Sprintf(util.AllocatedAnnotationTemplate, provider): "true",
			},
		},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:            []*kubeovnv1.Subnet{defaultSubnet, attachmentSubnet},
		NetworkAttachments: []*nadv1.NetworkAttachmentDefinition{nad},
		Ports:              []*kubeovnv1.Port{port},
		Pods:               []*corev1.Pod{pod},
		EnablePort:         true,
	})
	require.NoError(t, err)
	c := fc.fakeController

	nets, err := c.getPodKubeovnNets(pod)
	require.NoError(t, err)
	var attachmentNet *kubeovnNet
	for _, podNet := range nets {
		if podNet.ProviderName == provider {
			attachmentNet = podNet
			break
		}
	}
	require.NotNil(t, attachmentNet)
	require.Equal(t, portName, attachmentNet.PortName)

	fc.mockOvnClient.EXPECT().ListNormalLogicalSwitchPorts(true, map[string]string{"pod": "default/" + podName}).Return(nil, nil)
	_, err = c.syncKubeOvnNet(pod, nets)
	require.NoError(t, err)
	got, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), portName, metav1.GetOptions{})
	require.NoError(t, err)
	require.NotNil(t, got.Status.BoundPod)
	require.Equal(t, podUID, got.Status.BoundPod.UID)
}

func TestPortBackedPodDoesNotDependOnDefaultSubnetAvailability(t *testing.T) {
	subnet := readyPortTestSubnet("port-only-subnet", "10.0.0.0/24", "10.0.0.1")
	subnet.Status.V4AvailableIPs = 0
	const (
		portName = "pod-port"
		portIP   = "10.0.0.10"
		portMAC  = "02:00:00:00:00:10"
	)
	port := readyPortForPodBinding(portName, subnet.Name, portIP, portMAC)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "port-only-pod",
			Namespace: "default",
			UID:       "port-only-pod-uid",
			Annotations: map[string]string{
				util.PortAnnotation: portName,
				fmt.Sprintf(util.PortVipAnnotationTemplate, util.OvnProvider): "10.0.0.99",
			},
		},
		Spec: corev1.PodSpec{NodeName: "node-1"},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets:    []*kubeovnv1.Subnet{subnet},
		Ports:      []*kubeovnv1.Port{port},
		Pods:       []*corev1.Pod{pod},
		Vpcs:       []*kubeovnv1.Vpc{{ObjectMeta: metav1.ObjectMeta{Name: "ovn-cluster"}, Status: kubeovnv1.VpcStatus{TunnelKey: 1234}}},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	addPortTestIPAM(t, c, subnet)
	_, _, _, err = c.ipam.GetStaticAddress(portAllocationKey(portName), portName, portIP, ptrTo(portMAC), subnet.Name, true)
	require.NoError(t, err)

	podNets, err := c.getPodKubeovnNets(pod)
	require.NoError(t, err)
	require.Len(t, podNets, 1)
	require.Equal(t, portName, podNets[0].PortName)
	updated, err := c.reconcileAllocateSubnets(pod, podNets)
	require.NoError(t, err)
	require.Equal(t, portIP, updated.Annotations[util.IPAddressAnnotation])
	require.Equal(t, subnet.Name, updated.Annotations[util.LogicalSwitchAnnotation])
}

func TestReconcileRouteSubnetsUsesPortLSPForEIPNat(t *testing.T) {
	subnet := readyPortTestSubnet("port-route-subnet", "10.0.0.0/24", "10.0.0.1")
	const (
		portName = "nat-port"
		podName  = "nat-pod"
		podUID   = "nat-pod-uid"
		portIP   = "10.0.0.10"
		portMAC  = "02:00:00:00:00:10"
		eip      = "172.16.0.10"
		snat     = "172.16.0.11"
	)
	port := readyPortForPodBinding(portName, subnet.Name, portIP, portMAC)
	port.Status.BoundPod = &kubeovnv1.PortBoundPod{
		Namespace: "default",
		Name:      podName,
		UID:       podUID,
		Provider:  util.OvnProvider,
		NodeName:  "node-1",
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: "default",
			UID:       podUID,
			Annotations: map[string]string{
				util.LogicalSwitchAnnotation: subnet.Name,
				util.PortAnnotation:          portName,
				util.LSPNameAnnotation:       portName,
				util.AllocatedAnnotation:     "true",
				util.IPAddressAnnotation:     portIP,
				util.MacAddressAnnotation:    portMAC,
				util.EipAnnotation:           eip,
				util.SnatAnnotation:          snat,
			},
		},
		Spec: corev1.PodSpec{NodeName: "node-1"},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Subnets: []*kubeovnv1.Subnet{subnet},
		Ports:   []*kubeovnv1.Port{port},
		Pods:    []*corev1.Pod{pod},
		Vpcs:    []*kubeovnv1.Vpc{{ObjectMeta: metav1.ObjectMeta{Name: subnet.Spec.Vpc}}},
		ConfigMaps: []*corev1.ConfigMap{{
			ObjectMeta: metav1.ObjectMeta{Name: util.ExternalGatewayConfig, Namespace: "kube-system"},
			Data:       map[string]string{"external-gw-addr": "192.168.1.1/24"},
		}},
		EnablePort: true,
	})
	require.NoError(t, err)
	c := fc.fakeController
	c.config.EnableEipSnat = true
	c.config.ExternalGatewayConfigNS = "kube-system"
	c.ExternalGatewayType = kubeovnv1.GWDistributedType
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:        "node-1",
		Annotations: map[string]string{util.PortNameAnnotation: "node-1"},
	}}
	require.NoError(t, fc.fakeInformers.nodeInformer.Informer().GetStore().Add(node))

	nodePortGroup := strings.ReplaceAll(node.Annotations[util.PortNameAnnotation], "-", ".")
	pgName := getOverlaySubnetsPortGroupName(subnet.Name, node.Name)
	fc.mockOvnClient.EXPECT().ListPortGroups(map[string]string{"node": "", networkPolicyKey: ""}).Return(nil, nil)
	fc.mockOvnClient.EXPECT().ListPortGroups(map[string]string{"subnet": subnet.Name, "node": "", networkPolicyKey: ""}).Return(nil, nil)
	fc.mockOvnClient.EXPECT().RemovePortFromPortGroups(portName).Return(nil)
	fc.mockOvnClient.EXPECT().PortGroupAddPorts(nodePortGroup, portName).Return(nil)
	fc.mockOvnClient.EXPECT().AddLogicalRouterPolicy(
		subnet.Spec.Vpc,
		util.NorthGatewayRoutePolicyPriority,
		"ip4.src == "+portIP,
		string(kubeovnv1.PolicyRouteActionReroute),
		[]string{"192.168.1.1"},
		nil,
		map[string]string{"vendor": util.CniTypeName, "subnet": subnet.Name},
	).Return(nil)
	fc.mockOvnClient.EXPECT().PortGroupRemovePorts(pgName, portName).Return(nil)
	fc.mockOvnClient.EXPECT().UpdateDnatAndSnat(
		c.config.ClusterRouter, eip, portIP, portName, portMAC, c.ExternalGatewayType,
	).Return(nil)
	fc.mockOvnClient.EXPECT().UpdateSnat(c.config.ClusterRouter, snat, portIP).Return(nil)

	podNets, err := c.getPodKubeovnNets(pod)
	require.NoError(t, err)
	require.Len(t, podNets, 1)
	require.NoError(t, c.reconcileRouteSubnets(pod, podNets))
	updated, err := c.config.KubeClient.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "true", updated.Annotations[util.RoutedAnnotation])
}
