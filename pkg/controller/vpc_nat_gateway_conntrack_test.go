package controller

import (
	"testing"

	nadv1 "github.com/k8snetworkplumbingwg/network-attachment-definition-client/pkg/apis/k8s.cni.cncf.io/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

// newConntrackSyncTestController builds a controller whose subnets and VPC are the ones the
// generated gateway refers to, so that genNatGwDeployment can resolve them.
func newConntrackSyncTestController(t *testing.T) *Controller {
	t.Helper()

	subnets := []*kubeovnv1.Subnet{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "internal-subnet"},
			Spec: kubeovnv1.SubnetSpec{
				CIDRBlock: "10.0.0.0/24",
				Gateway:   "10.0.0.1",
				Provider:  "internal.default.ovn",
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "external-subnet"},
			Spec: kubeovnv1.SubnetSpec{
				CIDRBlock: "192.168.0.0/24",
				Gateway:   "192.168.0.1",
				Provider:  "external.default",
			},
		},
	}
	vpcs := []*kubeovnv1.Vpc{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "test-vpc"},
			Status:     kubeovnv1.VpcStatus{Subnets: []string{"internal-subnet"}},
		},
	}

	fakeController, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		NetworkAttachments: []*nadv1.NetworkAttachmentDefinition{{ObjectMeta: metav1.ObjectMeta{Name: "external", Namespace: "default"}, Spec: nadv1.NetworkAttachmentDefinitionSpec{Config: `{"type":"macvlan"}`}}},
		Subnets:            subnets,
		Vpcs:               vpcs,
	})
	require.NoError(t, err)
	return fakeController.fakeController
}

func newConntrackSyncTestGateway(replicas int32, conntrackSync kubeovnv1.VpcNatGatewayConntrackSyncConfig) *kubeovnv1.VpcNatGateway {
	return &kubeovnv1.VpcNatGateway{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-gw",
			UID:  "0a3b2f06-5f6e-4f5c-8f60-9f5f3a2b1c4d",
		},
		Spec: kubeovnv1.VpcNatGatewaySpec{
			Vpc:             "test-vpc",
			Subnet:          "internal-subnet",
			ExternalSubnets: []string{"external-subnet"},
			Replicas:        replicas,
			ConntrackSync:   conntrackSync,
		},
	}
}

func conntrackdContainer(t *testing.T, containers []corev1.Container) *corev1.Container {
	t.Helper()
	for i, container := range containers {
		if container.Name == "conntrackd" {
			return &containers[i]
		}
	}
	return nil
}

func TestGenNatGwStatefulSetConntrackSync(t *testing.T) {
	t.Run("absent when synchronization is disabled", func(t *testing.T) {
		controller := newConntrackSyncTestController(t)
		gw := newConntrackSyncTestGateway(2, kubeovnv1.VpcNatGatewayConntrackSyncConfig{})

		deploy, err := controller.genNatGwStatefulSet(gw, nil, 0)
		require.NoError(t, err)
		assert.Nil(t, conntrackdContainer(t, deploy.Spec.Template.Spec.Containers))
	})

	t.Run("group derived from the gateway uid", func(t *testing.T) {
		controller := newConntrackSyncTestController(t)
		gw := newConntrackSyncTestGateway(2, kubeovnv1.VpcNatGatewayConntrackSyncConfig{Enabled: true})

		deploy, err := controller.genNatGwStatefulSet(gw, nil, 0)
		require.NoError(t, err)
		container := conntrackdContainer(t, deploy.Spec.Template.Spec.Containers)
		require.NotNil(t, container)

		envMap := make(map[string]string, len(container.Env))
		for _, env := range container.Env {
			envMap[env.Name] = env.Value
		}
		assert.Equal(t, util.GenNatGwConntrackSyncGroup(string(gw.UID)), envMap["CONNTRACK_SYNC_GROUP"])
		assert.Equal(t, "3780", envMap["CONNTRACK_SYNC_PORT"])
		assert.NotContains(t, envMap, natGwConntrackHAModeEnv)
		assert.Equal(t, vpcNatImage, container.Image)
	})

	t.Run("active backup uses the external cache and configured channel", func(t *testing.T) {
		controller := newConntrackSyncTestController(t)
		gw := newConntrackSyncTestGateway(2, kubeovnv1.VpcNatGatewayConntrackSyncConfig{
			Enabled:        true,
			MulticastGroup: "239.9.9.9",
			Port:           4000,
		})
		gw.Spec.HAMode = kubeovnv1.VpcNatGatewayHAModeActiveBackup

		deploy, err := controller.genNatGwStatefulSet(gw, nil, 0)
		require.NoError(t, err)
		container := conntrackdContainer(t, deploy.Spec.Template.Spec.Containers)
		require.NotNil(t, container)

		envMap := make(map[string]string, len(container.Env))
		for _, env := range container.Env {
			envMap[env.Name] = env.Value
		}
		assert.Equal(t, "239.9.9.9", envMap["CONNTRACK_SYNC_GROUP"])
		assert.Equal(t, "4000", envMap["CONNTRACK_SYNC_PORT"])
		assert.Equal(t, "ActiveBackup", envMap[natGwConntrackHAModeEnv])
	})
}

func TestNatGwConntrackSyncStatus(t *testing.T) {
	gw := newConntrackSyncTestGateway(2, kubeovnv1.VpcNatGatewayConntrackSyncConfig{Enabled: true})
	readyPod := func(name string, ready bool) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "kube-system",
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{genNatGwConntrackdContainer("gw", util.NatGwConntrackSyncGroup(gw), util.NatGwConntrackSyncPort(gw))}},
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{
					{Name: "vpc-nat-gw", Ready: true},
					{Name: "conntrackd", Ready: ready},
				},
			},
		}
	}

	t.Run("reported empty when disabled", func(t *testing.T) {
		gw := newConntrackSyncTestGateway(2, kubeovnv1.VpcNatGatewayConntrackSyncConfig{})
		status := natGwConntrackSyncStatus(gw, []*corev1.Pod{readyPod("gw-0", true), readyPod("gw-1", true)})
		assert.Equal(t, kubeovnv1.VpcNatGatewayConntrackSyncStatus{}, status)
	})

	t.Run("ignored without HA", func(t *testing.T) {
		gw := newConntrackSyncTestGateway(1, kubeovnv1.VpcNatGatewayConntrackSyncConfig{Enabled: true})
		status := natGwConntrackSyncStatus(gw, []*corev1.Pod{readyPod("gw-0", true)})
		assert.Equal(t, kubeovnv1.VpcNatGatewayConntrackSyncStatus{}, status)
	})

	t.Run("ready once every replica synchronizes", func(t *testing.T) {
		gw := newConntrackSyncTestGateway(2, kubeovnv1.VpcNatGatewayConntrackSyncConfig{Enabled: true})
		status := natGwConntrackSyncStatus(gw, []*corev1.Pod{readyPod("gw-0", true), readyPod("gw-1", true)})
		assert.Equal(t, kubeovnv1.VpcNatGatewayConntrackSyncStatus{
			Enabled:        true,
			MulticastGroup: util.GenNatGwConntrackSyncGroup(string(gw.UID)),
			Port:           util.NatGwConntrackSyncDefaultPort,
			Ready:          true,
		}, status)
	})

	t.Run("old ready containers during a group or port rollout", func(t *testing.T) {
		pods := []*corev1.Pod{readyPod("gw-0", true), readyPod("gw-1", true)}
		for _, config := range []kubeovnv1.VpcNatGatewayConntrackSyncConfig{
			{Enabled: true, Port: 5000}, {Enabled: true, MulticastGroup: "239.1.2.3"},
		} {
			updated := newConntrackSyncTestGateway(2, config)
			assert.False(t, natGwConntrackSyncStatus(updated, pods).Ready)
		}
	})

	t.Run("not ready while a replica lags behind", func(t *testing.T) {
		gw := newConntrackSyncTestGateway(2, kubeovnv1.VpcNatGatewayConntrackSyncConfig{Enabled: true})

		// One daemon is not up yet: that replica still keeps its own NAT state.
		status := natGwConntrackSyncStatus(gw, []*corev1.Pod{readyPod("gw-0", true), readyPod("gw-1", false)})
		assert.False(t, status.Ready)

		// A replica is missing altogether, e.g. while its Pod is being replaced.
		status = natGwConntrackSyncStatus(gw, []*corev1.Pod{readyPod("gw-0", true)})
		assert.False(t, status.Ready)

		// A terminating Pod cannot be counted as synchronized either.
		terminating := readyPod("gw-1", true)
		terminating.DeletionTimestamp = new(metav1.Now())
		status = natGwConntrackSyncStatus(gw, []*corev1.Pod{readyPod("gw-0", true), terminating})
		assert.False(t, status.Ready)
	})
}
