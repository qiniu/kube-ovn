package controller

import (
	"context"
	"errors"
	"fmt"
	"testing"

	nadv1 "github.com/k8snetworkplumbingwg/network-attachment-definition-client/pkg/apis/k8s.cni.cncf.io/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

type orderedVpcNatGatewayLister struct {
	gateways []*kubeovnv1.VpcNatGateway
}

func (l orderedVpcNatGatewayLister) List(labels.Selector) ([]*kubeovnv1.VpcNatGateway, error) {
	return l.gateways, nil
}

func (l orderedVpcNatGatewayLister) Get(name string) (*kubeovnv1.VpcNatGateway, error) {
	for _, gateway := range l.gateways {
		if gateway.Name == name {
			return gateway, nil
		}
	}
	return nil, nil
}

// fakeNatGwPod builds the running NAT gateway pod of a gateway, optionally already initialized.
func fakeNatGwPod(gwName string, initialized bool) *corev1.Pod {
	annotations := map[string]string{util.VpcNatGatewayAnnotation: gwName}
	if initialized {
		annotations[util.VpcNatGatewayInitAnnotation] = "true"
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      util.GenNatGwName(gwName) + "-0",
			Namespace: "kube-system",
			Labels: map[string]string{
				"app":                   util.GenNatGwName(gwName),
				util.VpcNatGatewayLabel: "true",
			},
			Annotations: annotations,
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
}

func TestVpcNatGwScriptConstants(t *testing.T) {
	// Verify the constants are set correctly for backward compatibility
	assert.Equal(t, "/kube-ovn", vpcNatGwScriptMountPath, "Script mount path should be /kube-ovn")
	assert.Equal(t, "nat-gw-script", vpcNatGwScriptVolumeName, "Volume name should be nat-gw-script")
	assert.Equal(t, "nat-gateway.sh", vpcNatGwScriptName, "Script name should be nat-gateway.sh")
	assert.Equal(t, "/kube-ovn/nat-gateway.sh", vpcNatGwScriptPath, "Script path should be /kube-ovn/nat-gateway.sh")
	assert.Equal(t, "vpc-nat-gw", vpcNatGwContainerName, "Container name should be vpc-nat-gw")
	assert.Equal(t, "vpc-nat-gw", vpcNatGwServiceAccountName, "ServiceAccount name should be vpc-nat-gw")
}

func TestEnqueueVpcNatGwRoutesTerminatingToDelete(t *testing.T) {
	t.Parallel()

	updateQueue := newTypedRateLimitingQueue[string]("VpcNatGateway", nil)
	deleteQueue := newTypedRateLimitingQueue[string]("DeleteVpcNatGateway", nil)
	t.Cleanup(updateQueue.ShutDown)
	t.Cleanup(deleteQueue.ShutDown)
	c := &Controller{
		addOrUpdateVpcNatGatewayQueue: updateQueue,
		delVpcNatGatewayQueue:         deleteQueue,
		config:                        &Configuration{PodNamespace: "kube-system"},
	}
	now := metav1.Now()
	liveGw := fakeGw("live-gw")
	dyingAddGw := fakeGw("dying-add-gw")
	dyingAddGw.DeletionTimestamp = &now
	dyingAddGw.Finalizers = []string{util.KubeOVNControllerFinalizer}
	dyingUpdateGw := fakeGw("dying-update-gw")
	dyingUpdateGw.DeletionTimestamp = &now
	dyingUpdateGw.Finalizers = []string{util.KubeOVNControllerFinalizer}

	c.enqueueAddVpcNatGw(liveGw)
	require.Equal(t, 1, updateQueue.Len())
	c.enqueueAddVpcNatGw(dyingAddGw)
	require.Equal(t, 1, updateQueue.Len())
	require.Equal(t, 1, deleteQueue.Len())
	c.enqueueUpdateVpcNatGw(liveGw, dyingUpdateGw)
	require.Equal(t, 1, updateQueue.Len())
	require.Equal(t, 2, deleteQueue.Len())
}

func TestHandleAddOrUpdateVpcNatGwSkipsTerminating(t *testing.T) {
	t.Parallel()

	now := metav1.Now()
	gw := fakeGw("dying-gw")
	gw.DeletionTimestamp = &now
	gw.Finalizers = []string{util.KubeOVNControllerFinalizer}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw},
	})
	require.NoError(t, err)
	require.NoError(t, fc.fakeController.handleAddOrUpdateVpcNatGw("dying-gw"))
}

func TestVpcNatGatewayRejectsStaleQoSGenerationAfterReferenceIsDropped(t *testing.T) {
	qos := &kubeovnv1.QoSPolicy{ObjectMeta: metav1.ObjectMeta{
		Name: "qos", UID: types.UID("new-uid"), Finalizers: []string{util.KubeOVNControllerFinalizer},
	}}
	gw := fakeGw("gw")
	gw.Labels = map[string]string{util.QoSPolicyUIDLabel: "old-uid"}
	gw.Status.QoSPolicy = "qos"
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		QoSPolicies:    []*kubeovnv1.QoSPolicy{qos},
		VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw},
	})
	require.NoError(t, err)

	err = fc.fakeController.handleAddOrUpdateVpcNatGw("gw")
	require.ErrorContains(t, err, "previous generation of qos policy qos")
}

func TestVpcNatGatewayRejectsQoSWithoutControllerFinalizer(t *testing.T) {
	qos := &kubeovnv1.QoSPolicy{ObjectMeta: metav1.ObjectMeta{Name: "qos", UID: types.UID("qos-uid")}}
	gw := fakeGw("gw")
	gw.Labels = map[string]string{util.QoSPolicyUIDLabel: "qos-uid"}
	gw.Status.QoSPolicy = "qos"
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		QoSPolicies:    []*kubeovnv1.QoSPolicy{qos},
		VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw},
	})
	require.NoError(t, err)

	err = fc.fakeController.handleAddOrUpdateVpcNatGw("gw")
	require.ErrorContains(t, err, "waiting for qos policy qos controller reconcile")
}

// TestHandleInitVpcNatGwSkipsTerminating pins the same guard on the init path, which pod update
// events keep feeding while the gateway pod is still terminating.
func TestHandleInitVpcNatGwSkipsTerminating(t *testing.T) {
	old := vpcNatEnabled
	vpcNatEnabled = "true"
	t.Cleanup(func() { vpcNatEnabled = old })

	now := metav1.Now()
	gw := fakeGw("dying-gw")
	gw.DeletionTimestamp = &now
	gw.Finalizers = []string{util.KubeOVNControllerFinalizer}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw},
	})
	require.NoError(t, err)
	// Without the guard this reaches getNatGwPod and fails on the already gone pod.
	require.NoError(t, fc.fakeController.handleInitVpcNatGw("dying-gw"))
}

func TestInitVpcNatGwContinuesAfterInitializedGateway(t *testing.T) {
	old := vpcNatEnabled
	vpcNatEnabled = "true"
	t.Cleanup(func() { vpcNatEnabled = old })

	initializedGw := fakeGw("initialized-gw")
	pendingGw := fakeGw("pending-gw")
	pods := []*corev1.Pod{
		fakeNatGwPod(initializedGw.Name, true),
		fakeNatGwPod(pendingGw.Name, false),
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{Pods: pods})
	require.NoError(t, err)
	fc.fakeController.vpcNatGatewayLister = orderedVpcNatGatewayLister{
		gateways: []*kubeovnv1.VpcNatGateway{initializedGw, pendingGw},
	}
	queue := newTypedRateLimitingQueue[string]("InitVpcNatGateway", nil)
	t.Cleanup(queue.ShutDown)
	fc.fakeController.initVpcNatGatewayQueue = queue

	require.NoError(t, fc.fakeController.initVpcNatGw())
	require.Equal(t, 1, queue.Len())
	item, shutdown := queue.Get()
	require.False(t, shutdown)
	queue.Done(item)
	require.Equal(t, pendingGw.Name, item)
}

// TestResyncVpcNatGwConfigDrivesInitScan covers the startup race between the enable transition and
// the init scan: vpcNatEnabled is still "unknown" while initResourceOnce runs, so the scan must be
// driven by the resync that flips the flag, otherwise the restart silently skips every gateway.
func TestResyncVpcNatGwConfigDrivesInitScan(t *testing.T) {
	oldEnabled, oldVersion := vpcNatEnabled, VpcNatCmVersion
	vpcNatEnabled = "unknown"
	VpcNatCmVersion = ""
	t.Cleanup(func() {
		vpcNatEnabled = oldEnabled
		VpcNatCmVersion = oldVersion
	})

	initializedGw := fakeGw("initialized-gw")
	pendingGw := fakeGw("pending-gw")
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		VpcNatGateways: []*kubeovnv1.VpcNatGateway{initializedGw, pendingGw},
		Pods: []*corev1.Pod{
			fakeNatGwPod(initializedGw.Name, true),
			fakeNatGwPod(pendingGw.Name, false),
		},
		ConfigMaps: []*corev1.ConfigMap{
			{
				ObjectMeta: metav1.ObjectMeta{Name: util.VpcNatGatewayConfig, Namespace: "kube-system"},
				Data:       map[string]string{"enable-vpc-nat-gw": "true"},
			},
		},
	})
	require.NoError(t, err)

	addOrUpdateQueue := newTypedRateLimitingQueue[string]("AddOrUpdateVpcNatGateway", nil)
	initQueue := newTypedRateLimitingQueue[string]("InitVpcNatGateway", nil)
	t.Cleanup(addOrUpdateQueue.ShutDown)
	t.Cleanup(initQueue.ShutDown)
	fc.fakeController.addOrUpdateVpcNatGatewayQueue = addOrUpdateQueue
	fc.fakeController.initVpcNatGatewayQueue = initQueue

	fc.fakeController.resyncVpcNatGwConfig()

	require.Equal(t, "true", vpcNatEnabled, "the resync owns the enable transition")
	require.Equal(t, 2, addOrUpdateQueue.Len())
	require.Equal(t, 1, initQueue.Len(), "only the uninitialized gateway needs a scan enqueue")
	item, shutdown := initQueue.Get()
	require.False(t, shutdown)
	initQueue.Done(item)
	require.Equal(t, pendingGw.Name, item)
}

func TestExecNatGwQoSWaitsForQoSPolicyStatus(t *testing.T) {
	qos := &kubeovnv1.QoSPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "pending-qos"},
		Spec: kubeovnv1.QoSPolicySpec{
			Shared:      true,
			BindingType: kubeovnv1.QoSBindingTypeNatGw,
		},
	}
	gw := fakeGw("gw")
	gw.Spec.QoSPolicy = "pending-qos"
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		QoSPolicies:    []*kubeovnv1.QoSPolicy{qos},
		VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw},
	})
	require.NoError(t, err)

	err = fc.fakeController.execNatGwQoS(gw, "pending-qos", QoSAdd)
	require.ErrorContains(t, err, "status to match the spec")
}

func TestExecNatGwQoSAllowsCleanupOfTerminatingPolicy(t *testing.T) {
	now := metav1.Now()
	qos := &kubeovnv1.QoSPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "dying-qos", DeletionTimestamp: &now},
		Spec:       kubeovnv1.QoSPolicySpec{Shared: true, BindingType: kubeovnv1.QoSBindingTypeNatGw},
		Status:     kubeovnv1.QoSPolicyStatus{Shared: true, BindingType: kubeovnv1.QoSBindingTypeNatGw},
	}
	gw := fakeGw("gw")
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		QoSPolicies: []*kubeovnv1.QoSPolicy{qos},
	})
	require.NoError(t, err)

	// No bandwidth rules means no pod lookup is needed; this isolates the cleanup guard.
	require.NoError(t, fc.fakeController.execNatGwQoS(gw, "dying-qos", QoSDel))
}

func TestIsVpcNatGwChanged(t *testing.T) {
	tests := []struct {
		name     string
		gw       *kubeovnv1.VpcNatGateway
		expected bool
	}{
		{
			name: "no changes returns false",
			gw: &kubeovnv1.VpcNatGateway{
				Spec: kubeovnv1.VpcNatGatewaySpec{
					ExternalSubnets: []string{"subnet1"},
					Selector:        []string{"node=worker1"},
				},
				Status: kubeovnv1.VpcNatGatewayStatus{
					ExternalSubnets: []string{"subnet1"},
					Selector:        []string{"node=worker1"},
				},
			},
			expected: false,
		},
		{
			name: "ExternalSubnets changed returns true",
			gw: &kubeovnv1.VpcNatGateway{
				Spec: kubeovnv1.VpcNatGatewaySpec{
					ExternalSubnets: []string{"subnet2"},
					Selector:        []string{"node=worker1"},
				},
				Status: kubeovnv1.VpcNatGatewayStatus{
					ExternalSubnets: []string{"subnet1"},
					Selector:        []string{"node=worker1"},
				},
			},
			expected: true,
		},
		{
			name: "Selector changed returns true",
			gw: &kubeovnv1.VpcNatGateway{
				Spec: kubeovnv1.VpcNatGatewaySpec{
					ExternalSubnets: []string{"subnet1"},
					Selector:        []string{"node=worker2"},
				},
				Status: kubeovnv1.VpcNatGatewayStatus{
					ExternalSubnets: []string{"subnet1"},
					Selector:        []string{"node=worker1"},
				},
			},
			expected: true,
		},
		{
			name: "Tolerations changed returns true",
			gw: &kubeovnv1.VpcNatGateway{
				Spec: kubeovnv1.VpcNatGatewaySpec{
					ExternalSubnets: []string{"subnet1"},
					Selector:        []string{"node=worker1"},
					Tolerations:     []corev1.Toleration{{Key: "new-key"}},
				},
				Status: kubeovnv1.VpcNatGatewayStatus{
					ExternalSubnets: []string{"subnet1"},
					Selector:        []string{"node=worker1"},
				},
			},
			expected: true,
		},
		{
			name: "Affinity changed returns true",
			gw: &kubeovnv1.VpcNatGateway{
				Spec: kubeovnv1.VpcNatGatewaySpec{
					ExternalSubnets: []string{"subnet1"},
					Selector:        []string{"node=worker1"},
					Affinity: corev1.Affinity{
						NodeAffinity: &corev1.NodeAffinity{},
					},
				},
				Status: kubeovnv1.VpcNatGatewayStatus{
					ExternalSubnets: []string{"subnet1"},
					Selector:        []string{"node=worker1"},
				},
			},
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := isVpcNatGwChanged(tt.gw)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestGetSubnetProvider(t *testing.T) {
	tests := []struct {
		name             string
		subnetName       string
		subnets          []*kubeovnv1.Subnet
		expectedProvider string
		expectError      bool
		description      string
	}{
		{
			name:       "Valid OVN subnets with different providers",
			subnetName: "ovn-default",
			subnets: []*kubeovnv1.Subnet{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "ovn-default",
					},
					Spec: kubeovnv1.SubnetSpec{
						CIDRBlock: "10.244.0.0/24",
						Provider:  util.OvnProvider,
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "net1-subnet",
					},
					Spec: kubeovnv1.SubnetSpec{
						CIDRBlock: "192.168.1.0/24",
						Provider:  "net1.default.ovn",
					},
				},
			},
			expectedProvider: util.OvnProvider,
			expectError:      false,
			description:      "Should return correct provider for valid OVN subnet among multiple subnets",
		},
		{
			name:       "Non-existent subnet",
			subnetName: "non-existent",
			subnets: []*kubeovnv1.Subnet{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: "ovn-default",
					},
					Spec: kubeovnv1.SubnetSpec{
						CIDRBlock: "10.244.0.0/24",
						Provider:  util.OvnProvider,
					},
				},
			},
			expectedProvider: "",
			expectError:      true,
			description:      "Should return error for non-existent subnet",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create controller with subnets
			fakeController, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
				Subnets: tt.subnets,
			})
			require.NoError(t, err, "Failed to create fake controller")
			controller := fakeController.fakeController
			// Call the method under test
			provider, err := controller.GetSubnetProvider(tt.subnetName)

			// Check for errors
			if tt.expectError {
				assert.Error(t, err, "Expected an error but got none: %s", tt.description)
				return
			}
			require.NoError(t, err, "Unexpected error: %s", tt.description)

			// Verify provider
			assert.Equal(t, tt.expectedProvider, provider, "Provider mismatch: %s", tt.description)
		})
	}

	// Test multiple provider scenarios in a single comprehensive test
	t.Run("Multiple provider scenarios", func(t *testing.T) {
		subnets := []*kubeovnv1.Subnet{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "default-subnet"},
				Spec:       kubeovnv1.SubnetSpec{Provider: util.OvnProvider},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "custom-subnet"},
				Spec:       kubeovnv1.SubnetSpec{Provider: "custom.provider.ovn"},
			},
		}

		fakeController, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
			Subnets: subnets,
		})
		require.NoError(t, err)
		controller := fakeController.fakeController
		// Test default provider
		provider, err := controller.GetSubnetProvider("default-subnet")
		require.NoError(t, err)
		assert.Equal(t, util.OvnProvider, provider)

		// Test custom provider
		provider, err = controller.GetSubnetProvider("custom-subnet")
		require.NoError(t, err)
		assert.Equal(t, "custom.provider.ovn", provider)

		// Test non-existent subnet
		_, err = controller.GetSubnetProvider("missing-subnet")
		assert.Error(t, err, "Should error for missing subnet")
	})
}

func TestGetExternalSubnetNad(t *testing.T) {
	tests := []struct {
		name              string
		gw                *kubeovnv1.VpcNatGateway
		subnets           []*kubeovnv1.Subnet
		podNamespace      string
		expectedNamespace string
		expectedName      string
		expectError       bool
	}{
		{
			name: "provider with 3 parts (name.namespace.ovn)",
			gw: &kubeovnv1.VpcNatGateway{
				ObjectMeta: metav1.ObjectMeta{Name: "test-gw"},
				Spec:       kubeovnv1.VpcNatGatewaySpec{ExternalSubnets: []string{"external-subnet"}},
			},
			subnets: []*kubeovnv1.Subnet{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "external-subnet"},
					Spec:       kubeovnv1.SubnetSpec{Provider: "real-eip.kube-system.ovn"},
				},
			},
			podNamespace:      "kube-system",
			expectedNamespace: "kube-system",
			expectedName:      "real-eip",
			expectError:       false,
		},
		{
			name: "provider with 2 parts (name.namespace)",
			gw: &kubeovnv1.VpcNatGateway{
				ObjectMeta: metav1.ObjectMeta{Name: "test-gw"},
				Spec:       kubeovnv1.VpcNatGatewaySpec{ExternalSubnets: []string{"external-subnet"}},
			},
			subnets: []*kubeovnv1.Subnet{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "external-subnet"},
					Spec:       kubeovnv1.SubnetSpec{Provider: "my-nad.default"},
				},
			},
			podNamespace:      "kube-system",
			expectedNamespace: "default",
			expectedName:      "my-nad",
			expectError:       false,
		},
		{
			name: "provider is ovn (fallback to subnet name)",
			gw: &kubeovnv1.VpcNatGateway{
				ObjectMeta: metav1.ObjectMeta{Name: "test-gw"},
				Spec:       kubeovnv1.VpcNatGatewaySpec{ExternalSubnets: []string{"ovn-vpc-external-network"}},
			},
			subnets: []*kubeovnv1.Subnet{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "ovn-vpc-external-network"},
					Spec:       kubeovnv1.SubnetSpec{Provider: util.OvnProvider},
				},
			},
			podNamespace:      "kube-system",
			expectedNamespace: "kube-system",
			expectedName:      "ovn-vpc-external-network",
			expectError:       false,
		},
		{
			name: "empty provider (fallback to subnet name)",
			gw: &kubeovnv1.VpcNatGateway{
				ObjectMeta: metav1.ObjectMeta{Name: "test-gw"},
				Spec:       kubeovnv1.VpcNatGatewaySpec{ExternalSubnets: []string{"my-external-subnet"}},
			},
			subnets: []*kubeovnv1.Subnet{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "my-external-subnet"},
					Spec:       kubeovnv1.SubnetSpec{Provider: ""},
				},
			},
			podNamespace:      "kube-system",
			expectedNamespace: "kube-system",
			expectedName:      "my-external-subnet",
			expectError:       false,
		},
		{
			name: "empty ExternalSubnets (use default)",
			gw: &kubeovnv1.VpcNatGateway{
				ObjectMeta: metav1.ObjectMeta{Name: "test-gw"},
				Spec:       kubeovnv1.VpcNatGatewaySpec{ExternalSubnets: []string{}},
			},
			subnets: []*kubeovnv1.Subnet{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "ovn-vpc-external-network"},
					Spec:       kubeovnv1.SubnetSpec{Provider: "external.default.ovn"},
				},
			},
			podNamespace:      "kube-system",
			expectedNamespace: "default",
			expectedName:      "external",
			expectError:       false,
		},
		{
			name: "subnet not found",
			gw: &kubeovnv1.VpcNatGateway{
				ObjectMeta: metav1.ObjectMeta{Name: "test-gw"},
				Spec:       kubeovnv1.VpcNatGatewaySpec{ExternalSubnets: []string{"non-existent-subnet"}},
			},
			subnets:      []*kubeovnv1.Subnet{},
			podNamespace: "kube-system",
			expectError:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeController, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
				Subnets: tt.subnets,
			})
			require.NoError(t, err)
			controller := fakeController.fakeController
			controller.config.PodNamespace = tt.podNamespace

			namespace, name, err := controller.getExternalSubnetNad(tt.gw)

			if tt.expectError {
				assert.Error(t, err)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.expectedNamespace, namespace, "namespace mismatch")
			assert.Equal(t, tt.expectedName, name, "name mismatch")
		})
	}
}

// Hairpin SNAT is hot-applied: on a Pod whose state init already recorded, a spec change is
// pushed and recorded, and the recorded state then stops the gateway from reprogramming the same
// state on every resync.
func TestSyncNatGwHairpinSNAT(t *testing.T) {
	gw := fakeGw("gw")
	gw.Status.HairpinSNAT = hairpinSNATEnable // what handleInitVpcNatGw records on a fresh Pod
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw},
	})
	require.NoError(t, err)
	ctrl := fc.fakeController

	var calls [][]string
	ctrl.execRulesInPod = func(_ *corev1.Pod, operation string, rules []string) error {
		calls = append(calls, append([]string{operation}, rules...))
		return nil
	}

	// converged: the spec is unset, which is the default the status already records
	require.NoError(t, ctrl.syncNatGwHairpinSNAT(gw, fakeNatGwPod("gw", true)))
	require.Empty(t, calls)

	// opting out programs it and records it
	gw.Spec.EnableLanIPAsHairpinSNAT = ptr.To(false)
	require.NoError(t, ctrl.syncNatGwHairpinSNAT(gw, fakeNatGwPod("gw", true)))
	require.Equal(t, [][]string{{natGwHairpinSNATSet, "disable"}}, calls)
	patched, err := ctrl.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Get(t.Context(), "gw", metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "disable", patched.Status.HairpinSNAT)

	// already programmed: nothing is pushed again (the stored object carries the spec the API has,
	// so state it explicitly rather than relying on what the fake client kept)
	patched.Spec.EnableLanIPAsHairpinSNAT = ptr.To(false)
	require.NoError(t, ctrl.syncNatGwHairpinSNAT(patched, fakeNatGwPod("gw", true)))
	require.Len(t, calls, 1)

	// and switching it back on is pushed too
	patched.Spec.EnableLanIPAsHairpinSNAT = ptr.To(true)
	require.NoError(t, ctrl.syncNatGwHairpinSNAT(patched, fakeNatGwPod("gw", true)))
	require.Equal(t, []string{natGwHairpinSNATSet, "enable"}, calls[1])

	// clearing the field goes back to the default, which is on
	patched.Spec.EnableLanIPAsHairpinSNAT = nil
	patched.Status.HairpinSNAT = hairpinSNATDisable
	require.NoError(t, ctrl.syncNatGwHairpinSNAT(patched, fakeNatGwPod("gw", true)))
	require.Equal(t, []string{natGwHairpinSNATSet, "enable"}, calls[2])
}

// The fallback is on unless the gateway opts out.
// The default is on, matching kube-proxy's Cluster traffic policy: a backend that programs no
// route of its own still gets its replies back through the gateway. Only an explicit false opts
// out, which is why the field is a pointer - a plain bool could not tell "unset" from "off".
func TestHairpinSNATModeDefaultsToOn(t *testing.T) {
	t.Parallel()

	// unset: the CRD default fills this in as true, and a cluster whose CRD predates the field
	// must land on the same behavior rather than silently inverting it
	require.Equal(t, "enable", hairpinSNATMode(fakeGw("unset")))

	gw := fakeGw("on")
	gw.Spec.EnableLanIPAsHairpinSNAT = ptr.To(true)
	require.Equal(t, "enable", hairpinSNATMode(gw))

	off := fakeGw("off")
	off.Spec.EnableLanIPAsHairpinSNAT = ptr.To(false)
	require.Equal(t, "disable", hairpinSNATMode(off))
}

// The init path is the only place a replaced Pod gets its hairpin fallback back: it programs the
// state the spec asks for and records it, so the status is never a claim the data plane does not
// back.
func TestHandleInitVpcNatGwAppliesHairpinSNAT(t *testing.T) {
	for _, tt := range []struct {
		name          string
		dataplaneMode string
		enabled       bool
		wantOps       [][]string
		wantStat      string
	}{
		{
			name: "default gateway records the state it programmed",
			wantOps: [][]string{
				{natGwInit},
				{natGwHairpinSNATSet, hairpinSNATDisable},
				{natGwTCPConnLimitSet, "0", ""},
				{natGwTCPSynLimitSet, "0", "0", "0", "0"},
			},
			wantStat: hairpinSNATDisable,
		},
		{
			name:    "fallback requested is pushed after init",
			enabled: true,
			wantOps: [][]string{
				{natGwInit},
				{natGwHairpinSNATSet, hairpinSNATEnable},
				{natGwTCPConnLimitSet, "0", ""},
				{natGwTCPSynLimitSet, "0", "0", "0", "0"},
			},
			wantStat: hairpinSNATEnable,
		},
		{
			name:          "stateless init precedes readiness and disables connlimit",
			dataplaneMode: util.NatDataplaneModeStatelessNft,
			wantOps: [][]string{
				{natGwInit},
				{"stateless-init"},
				{natGwHairpinSNATSet, hairpinSNATDisable},
				{natGwTCPConnLimitSet, "0", util.NatDataplaneModeStatelessNft},
				{natGwTCPSynLimitSet, "0", "0", "0", "0"},
			},
			wantStat: hairpinSNATDisable,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			old := vpcNatEnabled
			vpcNatEnabled = "true"
			t.Cleanup(func() { vpcNatEnabled = old })

			gw := fakeGw("gw")
			gw.Spec.DataplaneMode = tt.dataplaneMode
			gw.Spec.EnableLanIPAsHairpinSNAT = ptr.To(tt.enabled)
			pod := fakeNatGwPod("gw", false)
			fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
				VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw},
				Pods:           []*corev1.Pod{pod},
			})
			require.NoError(t, err)
			ctrl := fc.fakeController
			for _, q := range []*workqueue.TypedRateLimitingInterface[string]{
				&ctrl.updateVpcFloatingIPQueue, &ctrl.updateVpcDnatQueue, &ctrl.updateVpcSnatQueue,
				&ctrl.updateVpcSubnetQueue, &ctrl.updateVpcEipQueue,
			} {
				*q = newTypedRateLimitingQueue[string]("test", nil)
				t.Cleanup((*q).ShutDown)
			}

			var calls [][]string
			ctrl.execRulesInPod = func(_ *corev1.Pod, operation string, rules []string) error {
				calls = append(calls, append([]string{operation}, rules...))
				return nil
			}

			require.NoError(t, ctrl.handleInitVpcNatGw("gw"))
			require.Equal(t, tt.wantOps, calls)

			// the programmed fallback is recorded, so the update path does not push it again
			patched, err := ctrl.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Get(t.Context(), "gw", metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, tt.wantStat, patched.Status.HairpinSNAT)
			require.NoError(t, ctrl.syncNatGwHairpinSNAT(patched, fakeNatGwPod("gw", true)))
			require.Len(t, calls, len(tt.wantOps))

			// and the Pod is marked initialized only after all of it succeeded
			initialized, err := ctrl.config.KubeClient.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, "true", initialized.Annotations[util.VpcNatGatewayInitAnnotation])
		})
	}
}

// The hairpin status writer must not carry the rest of the status with it: its lister snapshot
// can predate what another path has already written, and a whole-status merge patch would put the
// stale values back.
func TestPatchNatGwHairpinSNATStatusTouchesOnlyItsField(t *testing.T) {
	t.Parallel()

	gw := fakeGw("gw")
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw},
	})
	require.NoError(t, err)
	ctrl := fc.fakeController

	// another path moves the QoS status forward; the lister still holds the snapshot without it
	gwClient := ctrl.config.KubeOvnClient.KubeovnV1().VpcNatGateways()
	_, err = gwClient.Patch(t.Context(), "gw", types.MergePatchType,
		[]byte(`{"status":{"qosPolicy":"qos-set-elsewhere"}}`), metav1.PatchOptions{}, "status")
	require.NoError(t, err)
	stale, err := ctrl.vpcNatGatewayLister.Get("gw")
	require.NoError(t, err)
	require.Empty(t, stale.Status.QoSPolicy, "the lister must still be stale for this test to mean anything")

	require.NoError(t, ctrl.patchNatGwHairpinSNATStatus("gw", hairpinSNATEnable))

	got, err := gwClient.Get(t.Context(), "gw", metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, hairpinSNATEnable, got.Status.HairpinSNAT)
	require.Equal(t, "qos-set-elsewhere", got.Status.QoSPolicy)
}

// ... and the other way round: a whole-status writer must not clear the hairpin field it never
// observed, which is what the omitempty on the status field buys. Both writers serialize the
// whole struct from their own lister snapshot, and handleInitVpcNatGw runs them a few lines
// apart in one reconcile, so the lister cannot have caught up in between: each of them has to
// leave the field alone.
func TestNatGwStatusWritersKeepHairpinSNAT(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name  string
		write func(ctrl *Controller) error
	}{
		{
			name:  "patchNatGwStatus",
			write: func(ctrl *Controller) error { return ctrl.patchNatGwStatus("gw") },
		},
		{
			name:  "patchNatGwQoSStatus",
			write: func(ctrl *Controller) error { return ctrl.patchNatGwQoSStatus("gw", "qos") },
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			gw := fakeGw("gw")
			gw.Spec.ExternalSubnets = []string{"ext"}
			fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
				VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw},
			})
			require.NoError(t, err)
			ctrl := fc.fakeController
			gwClient := ctrl.config.KubeOvnClient.KubeovnV1().VpcNatGateways()

			require.NoError(t, ctrl.patchNatGwHairpinSNATStatus("gw", hairpinSNATEnable))
			require.NoError(t, ctrl.patchNatGwTCPConnLimitStatus("gw", 50000))
			require.NoError(t, ctrl.patchNatGwTCPSynRateLimitStatus("gw", &kubeovnv1.TCPSynRateLimit{SrcRate: "3000/s"}))
			// the lister snapshot these writers use has neither hairpinSnat nor tcpConnLimit nor tcpSynRateLimit
			require.NoError(t, tt.write(ctrl))

			got, err := gwClient.Get(t.Context(), "gw", metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, hairpinSNATEnable, got.Status.HairpinSNAT)
			require.Equal(t, ptr.To(int32(50000)), got.Status.TCPConnLimit)
			require.Equal(t, &kubeovnv1.TCPSynRateLimit{SrcRate: "3000/s"}, got.Status.TCPSynRateLimit)
		})
	}
}

func TestSyncNatGwHairpinSNAT_FailurePropagatesError(t *testing.T) {
	t.Parallel()

	gw := fakeGw("gw")
	gw.Status.HairpinSNAT = hairpinSNATDisable
	gw.Spec.EnableLanIPAsHairpinSNAT = ptr.To(true)
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw},
	})
	require.NoError(t, err)
	ctrl := fc.fakeController

	ctrl.execRulesInPod = func(_ *corev1.Pod, _ string, _ []string) error {
		return errors.New("Unknown command: hairpin-snat-set")
	}

	require.Error(t, ctrl.syncNatGwHairpinSNAT(gw, fakeNatGwPod("gw", true)))
}

func TestNatGwDesiredTCPConnLimit(t *testing.T) {
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{})
	require.NoError(t, err)
	ctrl := fc.fakeController

	// 1. Unset spec field: 0 (disabled)
	gw := fakeGw("gw")
	assert.Equal(t, int32(0), ctrl.getNatGwDesiredTCPConnLimit(gw))

	// 2. Custom positive spec field
	gw.Spec.TCPConnLimit = ptr.To(int32(30000))
	assert.Equal(t, int32(30000), ctrl.getNatGwDesiredTCPConnLimit(gw))

	// 3. Spec field 0 disables connlimit
	gw.Spec.TCPConnLimit = ptr.To(int32(0))
	assert.Equal(t, int32(0), ctrl.getNatGwDesiredTCPConnLimit(gw))

	// 4. Negative spec field is treated as 0 (disabled)
	gw.Spec.TCPConnLimit = ptr.To(int32(-1))
	assert.Equal(t, int32(0), ctrl.getNatGwDesiredTCPConnLimit(gw))

	// 5. Removing spec field restores 0
	gw.Spec.TCPConnLimit = nil
	assert.Equal(t, int32(0), ctrl.getNatGwDesiredTCPConnLimit(gw))
}

func TestSyncNatGwTCPConnLimit(t *testing.T) {
	gw := fakeGw("gw")
	gw.Spec.TCPConnLimit = ptr.To(int32(50000))
	pod := fakeNatGwPod("gw", true)
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw},
		Pods:           []*corev1.Pod{pod},
	})
	require.NoError(t, err)
	ctrl := fc.fakeController

	var calls [][]string
	ctrl.execRulesInPod = func(_ *corev1.Pod, operation string, rules []string) error {
		calls = append(calls, append([]string{operation}, rules...))
		return nil
	}

	// 1. Initial sync programs desired limit (50000, default empty mode)
	require.NoError(t, ctrl.syncNatGwTCPConnLimit(gw, pod, true))
	require.Equal(t, [][]string{{natGwTCPConnLimitSet, "50000", ""}}, calls)

	patched, err := ctrl.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Get(t.Context(), "gw", metav1.GetOptions{})
	require.NoError(t, err)
	require.NotNil(t, patched.Status.TCPConnLimit)
	require.Equal(t, int32(50000), *patched.Status.TCPConnLimit)
	require.Equal(t, "", patched.Status.DataplaneMode)

	// 2. Converged: status matches desired, no re-exec
	calls = nil
	gw.Status.TCPConnLimit = ptr.To(int32(50000))
	gw.Status.DataplaneMode = ""
	require.NoError(t, ctrl.syncNatGwTCPConnLimit(gw, pod, false))
	require.Empty(t, calls)

	// 3. Dynamic modification: spec changed to 20000
	gw.Spec.TCPConnLimit = ptr.To(int32(20000))
	require.NoError(t, ctrl.syncNatGwTCPConnLimit(gw, pod, false))
	require.Equal(t, [][]string{{natGwTCPConnLimitSet, "20000", ""}}, calls)

	// 4. Disable: spec set to 0
	calls = nil
	gw.Status.TCPConnLimit = ptr.To(int32(20000))
	gw.Spec.TCPConnLimit = ptr.To(int32(0))
	require.NoError(t, ctrl.syncNatGwTCPConnLimit(gw, pod, false))
	require.Equal(t, [][]string{{natGwTCPConnLimitSet, "0", ""}}, calls)

	// 5. Stateless mode: pass dataplane mode to script and publish effective limit 0
	calls = nil
	slGw := fakeGw("sl-gw")
	slGw.Spec.TCPConnLimit = ptr.To(int32(15000))
	slGw.Spec.DataplaneMode = "stateless-nft"
	slPod := fakeNatGwPod("sl-gw", false)
	_, err = ctrl.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Create(t.Context(), slGw, metav1.CreateOptions{})
	require.NoError(t, err)
	require.NoError(t, fc.fakeInformers.vpcNatGwInformer.Informer().GetIndexer().Add(slGw))
	require.NoError(t, ctrl.syncNatGwTCPConnLimit(slGw, slPod, true))
	require.Equal(t, [][]string{{natGwTCPConnLimitSet, "0", "stateless-nft"}}, calls)
	patchedGw, getErr := ctrl.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Get(t.Context(), slGw.Name, metav1.GetOptions{})
	require.NoError(t, getErr)
	require.Equal(t, ptr.To(int32(0)), patchedGw.Status.TCPConnLimit)
	require.Equal(t, "stateless-nft", patchedGw.Status.DataplaneMode)

	// 6. Negative spec value safely treated as disabled (0)
	calls = nil
	gw.Status.TCPConnLimit = ptr.To(int32(20000))
	gw.Spec.DataplaneMode = ""
	gw.Spec.TCPConnLimit = ptr.To(int32(-100))
	require.NoError(t, fc.fakeInformers.vpcNatGwInformer.Informer().GetIndexer().Update(gw))
	require.NoError(t, ctrl.syncNatGwTCPConnLimit(gw, pod, false))
	require.Equal(t, [][]string{{natGwTCPConnLimitSet, "0", ""}}, calls)
}

func TestSyncNatGwTCPConnLimit_ReplacedPodAndSkew(t *testing.T) {
	gw := fakeGw("gw")
	gw.Status.TCPConnLimit = ptr.To(int32(10000))
	gw.Status.DataplaneMode = ""
	gw.Spec.TCPConnLimit = ptr.To(int32(10000))

	newPod := fakeNatGwPod("gw", true)
	skewPod := fakeNatGwPod("gw-skew", true)

	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw},
		Pods:           []*corev1.Pod{newPod, skewPod},
	})
	require.NoError(t, err)
	ctrl := fc.fakeController

	var calls [][]string
	ctrl.execRulesInPod = func(_ *corev1.Pod, operation string, rules []string) error {
		calls = append(calls, append([]string{operation}, rules...))
		return nil
	}

	// Case 1: Replaced pod during init has force=true, must program even though status.tcpConnLimit == desired
	require.NoError(t, ctrl.syncNatGwTCPConnLimit(gw, newPod, true))
	require.Equal(t, [][]string{{natGwTCPConnLimitSet, "10000", ""}}, calls)

	// Case 2: Dataplane mode change triggers convergence
	calls = nil
	gw.Spec.DataplaneMode = "stateless-nft"
	gw.Status.DataplaneMode = "stateless-nft"
	require.NoError(t, fc.fakeInformers.vpcNatGwInformer.Informer().GetIndexer().Update(gw))
	require.NoError(t, ctrl.syncNatGwTCPConnLimit(gw, newPod, false))
	require.Equal(t, [][]string{{natGwTCPConnLimitSet, "0", "stateless-nft"}}, calls)

	// Case 3: Command execution failure propagates error directly
	calls = nil
	ctrl.execRulesInPod = func(_ *corev1.Pod, _ string, _ []string) error {
		return errors.New("exit status 1: Unknown command: tcp-connlimit-set")
	}
	require.Error(t, ctrl.syncNatGwTCPConnLimit(gw, skewPod, false))
}

func TestInitVpcNatGateway_SecurityRuleFailurePropagation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failOp  string
		failErr error
	}{
		{
			name:    "hairpin failure blocks init",
			failOp:  natGwHairpinSNATSet,
			failErr: errors.New("Unknown command: hairpin-snat-set"),
		},
		{
			name:    "connlimit failure blocks init",
			failOp:  natGwTCPConnLimitSet,
			failErr: errors.New("rule installation failed"),
		},
		{
			name:    "syn limit failure blocks init",
			failOp:  natGwTCPSynLimitSet,
			failErr: errors.New("nftables rule installation failed"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := vpcNatEnabled
			vpcNatEnabled = "true"
			t.Cleanup(func() { vpcNatEnabled = old })

			gw := fakeGw("gw-sec")
			pod := fakeNatGwPod("gw-sec", false)
			fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
				VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw},
				Pods:           []*corev1.Pod{pod},
			})
			require.NoError(t, err)
			ctrl := fc.fakeController
			for _, q := range []*workqueue.TypedRateLimitingInterface[string]{
				&ctrl.updateVpcFloatingIPQueue, &ctrl.updateVpcDnatQueue, &ctrl.updateVpcSnatQueue,
				&ctrl.updateVpcSubnetQueue, &ctrl.updateVpcEipQueue,
			} {
				*q = newTypedRateLimitingQueue[string]("test", nil)
				t.Cleanup((*q).ShutDown)
			}
			ctrl.execRulesInPod = func(_ *corev1.Pod, operation string, _ []string) error {
				if operation == tc.failOp {
					return tc.failErr
				}
				return nil
			}

			err = ctrl.handleInitVpcNatGw("gw-sec")
			require.Error(t, err, "security rule failure must fail init to alert operator")
		})
	}
}

func TestSyncNatGwTCPSynRateLimit(t *testing.T) {
	gw := fakeGw("gw")
	pod := fakeNatGwPod("gw", true)
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw},
		Pods:           []*corev1.Pod{pod},
	})
	require.NoError(t, err)
	ctrl := fc.fakeController

	var calls [][]string
	ctrl.execRulesInPod = func(_ *corev1.Pod, operation string, rules []string) error {
		calls = append(calls, append([]string{operation}, rules...))
		return nil
	}

	// 1. Initial sync with force=true programs disabled ("0", "0", "0", "0")
	require.NoError(t, ctrl.syncNatGwTCPSynRateLimit(gw, pod, true))
	require.Equal(t, [][]string{{natGwTCPSynLimitSet, "0", "0", "0", "0"}}, calls)

	patched, err := ctrl.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Get(t.Context(), gw.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Nil(t, patched.Status.TCPSynRateLimit)

	// Repeated reconcile without changes skips reprogramming
	calls = nil
	require.NoError(t, ctrl.syncNatGwTCPSynRateLimit(gw, pod, false))
	require.Empty(t, calls, "unchanged syn rate limit must not reprogram pod")

	// 2. Custom dst and src rate limits via spec
	calls = nil
	gw.Spec.TCPSynRateLimit = &kubeovnv1.TCPSynRateLimit{
		SrcRate:  "5000/s",
		SrcBurst: "10000",
		DstRate:  "8000/s",
		DstBurst: "16000",
	}
	require.NoError(t, ctrl.syncNatGwTCPSynRateLimit(gw, pod, false))
	require.Equal(t, [][]string{{
		natGwTCPSynLimitSet,
		"5000/s",
		"10000",
		"8000/s",
		"16000",
	}}, calls)
	copyLimit := *gw.Spec.TCPSynRateLimit
	gw.Status.TCPSynRateLimit = &copyLimit

	// 3. Command execution failure returns error
	ctrl.execRulesInPod = func(_ *corev1.Pod, _ string, _ []string) error {
		return errors.New("exit status 1: Error: execution failed")
	}
	gw.Spec.TCPSynRateLimit.DstRate = "5000/s"
	err = ctrl.syncNatGwTCPSynRateLimit(gw, pod, false)
	require.Error(t, err)

	// 4. Disable destination SYN rate limit via "0", enable src
	calls = nil
	ctrl.execRulesInPod = func(_ *corev1.Pod, operation string, rules []string) error {
		calls = append(calls, append([]string{operation}, rules...))
		return nil
	}
	gw.Spec.TCPSynRateLimit = &kubeovnv1.TCPSynRateLimit{
		SrcRate: "1000/s",
		DstRate: "0",
	}
	require.NoError(t, ctrl.syncNatGwTCPSynRateLimit(gw, pod, false))
	require.Equal(t, [][]string{{
		natGwTCPSynLimitSet,
		"1000/s",
		util.DefaultNatGwTCPSynSrcBurst,
		"0",
		"0",
	}}, calls)
	gw.Status.TCPSynRateLimit = &kubeovnv1.TCPSynRateLimit{
		SrcRate:  "1000/s",
		SrcBurst: util.DefaultNatGwTCPSynSrcBurst,
		DstRate:  "0",
		DstBurst: "0",
	}

	// 5. Unset spec disables all
	calls = nil
	gw.Spec.TCPSynRateLimit = nil
	require.NoError(t, ctrl.syncNatGwTCPSynRateLimit(gw, pod, false))
	require.Equal(t, [][]string{{
		natGwTCPSynLimitSet,
		"0",
		"0",
		"0",
		"0",
	}}, calls)
}

func TestCleanRateAndBurstLimit(t *testing.T) {
	// Rate limit validation
	require.Equal(t, "1000/s", cleanRateLimit("1000/s"))
	require.Equal(t, "2000/sec", cleanRateLimit("2000/sec"))
	require.Equal(t, "5000/second", cleanRateLimit("5000/second"))
	require.Equal(t, "0", cleanRateLimit("0"))
	require.Equal(t, "0", cleanRateLimit("disable"))
	require.Equal(t, "0", cleanRateLimit("none"))
	require.Equal(t, "0", cleanRateLimit("invalid"))
	require.Equal(t, "0", cleanRateLimit("-10/s"))
	require.Equal(t, "0", cleanRateLimit("100/m"))
	require.Equal(t, "0", cleanRateLimit(""))
	require.Equal(t, "0", cleanRateLimit("1000/s\nfoo"))

	// Burst limit validation
	require.Equal(t, "2000", cleanBurstLimit("2000", "fallback"))
	require.Equal(t, "1", cleanBurstLimit("1", "fallback"))
	require.Equal(t, "fallback", cleanBurstLimit("0", "fallback"))
	require.Equal(t, "fallback", cleanBurstLimit("-100", "fallback"))
	require.Equal(t, "fallback", cleanBurstLimit("abc", "fallback"))
	require.Equal(t, "fallback", cleanBurstLimit("", "fallback"))
}

func TestGenNatGwStatefulSetModeFollowsExternalNad(t *testing.T) {
	const (
		ptpNadConfig     = `{"cniVersion":"0.3.1","type":"ptp"}`
		ptpIPAMNadConfig = `{"cniVersion":"0.3.1","type":"ptp","ipam":{"type":"kube-ovn"}}`
		macvlanNadConfig = `{"cniVersion":"0.3.1","type":"macvlan","master":"bond0.2001"}`
	)
	routedVethAnnot := map[string]string{util.VpcNatGatewayExternalAttachmentModeAnnotation: util.NatGwExternalAttachmentModeRoutedVeth}

	tests := []struct {
		name            string
		nadConfig       string
		metaAnnotations map[string]string
		specAnnotations map[string]string
		replicas        int32
		wantRoutedVeth  bool
		wantReplicas    int32
		wantNet1IPAM    bool
	}{
		{name: "ptp_nad_is_routed_veth", nadConfig: ptpNadConfig, wantRoutedVeth: true, wantReplicas: 1},
		{name: "macvlan_nad_is_macvlan", nadConfig: macvlanNadConfig, wantRoutedVeth: false, wantReplicas: 1},
		{
			name:            "ptp_nad_overrides_spec_annotation",
			nadConfig:       ptpNadConfig,
			specAnnotations: map[string]string{util.VpcNatGatewayExternalAttachmentModeAnnotation: "macvlan"},
			wantRoutedVeth:  true,
			wantReplicas:    1,
		},
		{name: "macvlan_nad_overrides_spec_annotation", nadConfig: macvlanNadConfig, specAnnotations: routedVethAnnot, wantRoutedVeth: false, wantReplicas: 1},
		{name: "macvlan_nad_overrides_meta_annotation", nadConfig: macvlanNadConfig, metaAnnotations: routedVethAnnot, wantRoutedVeth: false, wantReplicas: 1},
		{name: "ptp_nad_with_explicit_replicas", nadConfig: ptpNadConfig, replicas: 2, wantRoutedVeth: true, wantReplicas: 2},
		{name: "ptp_nad_with_ipam_keeps_pod_allocation", nadConfig: ptpIPAMNadConfig, wantRoutedVeth: true, wantReplicas: 1, wantNet1IPAM: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			lan := &kubeovnv1.Subnet{
				ObjectMeta: metav1.ObjectMeta{Name: "lan"},
				Spec: kubeovnv1.SubnetSpec{
					Provider:  util.OvnProvider,
					CIDRBlock: "10.0.0.0/24",
					Gateway:   "10.0.0.1",
				},
			}
			wan := &kubeovnv1.Subnet{
				ObjectMeta: metav1.ObjectMeta{Name: "external"},
				Spec: kubeovnv1.SubnetSpec{
					Provider:  "wan.default",
					CIDRBlock: "192.168.1.0/24",
					Gateway:   "192.168.1.1",
				},
			}
			nad := &nadv1.NetworkAttachmentDefinition{
				ObjectMeta: metav1.ObjectMeta{Name: "wan", Namespace: "default"},
				Spec:       nadv1.NetworkAttachmentDefinitionSpec{Config: tc.nadConfig},
			}
			gw := &kubeovnv1.VpcNatGateway{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "gw",
					Annotations: tc.metaAnnotations,
				},
				Spec: kubeovnv1.VpcNatGatewaySpec{
					Namespace:       "default",
					Subnet:          lan.Name,
					LanIP:           "10.0.0.2",
					ExternalSubnets: []string{wan.Name},
					Annotations:     tc.specAnnotations,
					Replicas:        tc.replicas,
				},
			}

			fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
				Subnets:            []*kubeovnv1.Subnet{lan, wan},
				NetworkAttachments: []*nadv1.NetworkAttachmentDefinition{nad},
			})
			require.NoError(t, err)

			c := fc.fakeController
			sts, err := c.genNatGwStatefulSet(gw, nil, 0)
			require.NoError(t, err)
			require.NotNil(t, sts.Spec.Replicas)
			require.Equal(t, tc.wantReplicas, *sts.Spec.Replicas)
			require.Equal(t, tc.wantRoutedVeth, util.IsNatGwRoutedVethMode(sts.Spec.Template.Annotations))

			hasModeEnv := false
			for _, env := range sts.Spec.Template.Spec.Containers[0].Env {
				if env.Name == "EXTERNAL_ATTACHMENT_MODE" && env.Value == util.NatGwExternalAttachmentModeRoutedVeth {
					hasModeEnv = true
				}
			}
			require.Equal(t, tc.wantRoutedVeth, hasModeEnv)

			// A no-IPAM ptp net1 must not take a Pod address from the external subnet.
			_, net1Skipped := sts.Spec.Template.Annotations[fmt.Sprintf(util.AllocatedAnnotationTemplate, "wan.default")]
			require.Equal(t, tc.wantRoutedVeth && !tc.wantNet1IPAM, net1Skipped)

			if tc.specAnnotations == nil {
				require.Nil(t, gw.Spec.Annotations)
			}
		})
	}
}

func TestParseNadPrimaryType(t *testing.T) {
	tests := []struct {
		config   string
		wantType string
		wantIPAM bool
		wantErr  bool
	}{
		{config: `{"type":"ptp"}`, wantType: "ptp"},
		{config: `{"type":"ptp","ipam":{}}`, wantType: "ptp"},
		{config: `{"type":"ptp","ipam":{"type":"host-local"}}`, wantType: "ptp", wantIPAM: true},
		{config: `{"plugins":[{"type":"macvlan","ipam":{"type":"kube-ovn"}},{"type":"tuning"}]}`, wantType: "macvlan", wantIPAM: true},
		{config: `{"plugins":[{"type":"ptp"},{"type":"tuning","ipam":{"type":"x"}}]}`, wantType: "ptp"},
		{config: `{}`, wantErr: true},
		{config: `not-json`, wantErr: true},
	}
	for _, tc := range tests {
		cniType, hasIPAM, err := parseNadPrimaryType(tc.config)
		require.Equal(t, tc.wantErr, err != nil, tc.config)
		require.Equal(t, tc.wantType, cniType, tc.config)
		require.Equal(t, tc.wantIPAM, hasIPAM, tc.config)
	}
}

func TestRoutedVethAnnotationsChangedOnNet1Allocation(t *testing.T) {
	mode := map[string]string{util.VpcNatGatewayExternalAttachmentModeAnnotation: util.NatGwExternalAttachmentModeRoutedVeth}
	skipped := map[string]string{
		util.VpcNatGatewayExternalAttachmentModeAnnotation:           util.NatGwExternalAttachmentModeRoutedVeth,
		fmt.Sprintf(util.AllocatedAnnotationTemplate, "wan.default"): "true",
	}
	require.True(t, routedVethAnnotationsChanged(mode, skipped))
	require.False(t, routedVethAnnotationsChanged(skipped, skipped))
	// the NAD gained an IPAM delegate: the marker is gone and the Pods must allocate again
	require.True(t, routedVethAnnotationsChanged(skipped, mode))
	// macvlan gateways are never rolled because of the allocated annotation
	allocated := map[string]string{fmt.Sprintf(util.AllocatedAnnotationTemplate, "wan.default"): "true"}
	require.False(t, routedVethAnnotationsChanged(nil, allocated))
}

func TestReleaseNatGwNoIPAMNet1IPs(t *testing.T) {
	wan := &kubeovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{Name: "external"},
		Spec:       kubeovnv1.SubnetSpec{Provider: "wan.default", CIDRBlock: "192.168.1.0/24", Gateway: "192.168.1.1"},
	}
	gw := &kubeovnv1.VpcNatGateway{
		ObjectMeta: metav1.ObjectMeta{Name: "gw"},
		Spec:       kubeovnv1.VpcNatGatewaySpec{ExternalSubnets: []string{wan.Name}},
	}
	staleIP := &kubeovnv1.IP{ObjectMeta: metav1.ObjectMeta{Name: "vpc-nat-gw-gw-0.default.wan.default"}}
	lanIP := &kubeovnv1.IP{ObjectMeta: metav1.ObjectMeta{Name: "vpc-nat-gw-gw-0.default"}}

	newSts := func(annotations map[string]string) *appsv1.StatefulSet {
		return &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: "vpc-nat-gw-gw", Namespace: "default"},
			Spec:       appsv1.StatefulSetSpec{Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Annotations: annotations}}},
		}
	}
	routedVeth := map[string]string{util.VpcNatGatewayExternalAttachmentModeAnnotation: util.NatGwExternalAttachmentModeRoutedVeth}
	noIPAM := map[string]string{
		util.VpcNatGatewayExternalAttachmentModeAnnotation:           util.NatGwExternalAttachmentModeRoutedVeth,
		fmt.Sprintf(util.AllocatedAnnotationTemplate, "wan.default"): "true",
	}

	podWith := func(annotations map[string]string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "vpc-nat-gw-gw-0", Namespace: "default", Annotations: annotations}}
	}
	oldPod := podWith(map[string]string{fmt.Sprintf(util.IPAddressAnnotationTemplate, "wan.default"): "192.168.1.10"})

	tests := []struct {
		name        string
		annotations map[string]string
		pod         *corev1.Pod
		wantStale   bool
		wantPending bool
	}{
		{name: "no_ipam_routed_veth_releases_net1_ip", annotations: noIPAM, wantStale: false},
		{name: "recreated_pod_without_net1_ip_releases", annotations: noIPAM, pod: podWith(nil), wantStale: false},
		{name: "old_pod_still_holding_net1_ip_defers_release", annotations: noIPAM, pod: oldPod, wantStale: true, wantPending: true},
		{name: "routed_veth_with_ipam_keeps_net1_ip", annotations: routedVeth, wantStale: true},
		{name: "macvlan_keeps_net1_ip", annotations: map[string]string{fmt.Sprintf(util.AllocatedAnnotationTemplate, "wan.default"): "true"}, wantStale: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			opts := &FakeControllerOptions{
				Subnets: []*kubeovnv1.Subnet{wan},
				IPs:     []*kubeovnv1.IP{staleIP, lanIP},
			}
			if tc.pod != nil {
				opts.Pods = []*corev1.Pod{tc.pod}
			}
			fc, err := newFakeControllerWithOptions(t, opts)
			require.NoError(t, err)
			c := fc.fakeController

			pending, err := c.releaseNatGwNoIPAMNet1IPs(gw, newSts(tc.annotations))
			require.NoError(t, err)
			require.Equal(t, tc.wantPending, pending)

			_, err = c.config.KubeOvnClient.KubeovnV1().IPs().Get(context.Background(), staleIP.Name, metav1.GetOptions{})
			require.Equal(t, tc.wantStale, err == nil)
			// the eth0 LAN address is never touched
			_, err = c.config.KubeOvnClient.KubeovnV1().IPs().Get(context.Background(), lanIP.Name, metav1.GetOptions{})
			require.NoError(t, err)
		})
	}
}
