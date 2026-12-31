package controller

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	set "k8s.io/apimachinery/pkg/util/sets"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/util/workqueue"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"

	"github.com/kubeovn/kube-ovn/pkg/ovs"
	"github.com/kubeovn/kube-ovn/pkg/ovsdb/ovnnb"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

// newActiveBackupTestPod returns an initialized, running and ready gateway replica created
// age ago on node, with address ip.
func newActiveBackupTestPod(name, node, ip string, age time.Duration) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			UID:               types.UID(name),
			CreationTimestamp: metav1.NewTime(time.Now().Add(-age)),
			Labels:            map[string]string{util.VpcNatGatewayLabel: "true"},
			Annotations:       map[string]string{util.VpcNatGatewayInitAnnotation: "true", natGwReplayAnnotation: name + "/container"},
		},
		Spec: corev1.PodSpec{NodeName: node},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{Name: vpcNatGwContainerName, ContainerID: "container", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
			Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			PodIPs:            []corev1.PodIP{{IP: ip}},
		},
	}
}

func newActiveBackupTestGateway(mode kubeovnv1.VpcNatGatewayHAMode) *kubeovnv1.VpcNatGateway {
	return &kubeovnv1.VpcNatGateway{
		ObjectMeta: metav1.ObjectMeta{Name: "gw"},
		Spec:       kubeovnv1.VpcNatGatewaySpec{Replicas: 2, HAMode: mode},
	}
}

func addActiveBackupConntrackd(pod *corev1.Pod, state corev1.ContainerState) {
	pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{
		Name: "conntrackd",
		Env:  []corev1.EnvVar{{Name: natGwConntrackHAModeEnv, Value: string(kubeovnv1.VpcNatGatewayHAModeActiveBackup)}},
	})
	pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{Name: "conntrackd", State: state})
}

func TestElectNatGwActivePod(t *testing.T) {
	oldest := func() *corev1.Pod { return newActiveBackupTestPod("a", "node-a", "10.0.0.10", 3*time.Hour) }
	middle := func() *corev1.Pod { return newActiveBackupTestPod("b", "node-b", "10.0.0.11", 2*time.Hour) }
	youngest := func() *corev1.Pod { return newActiveBackupTestPod("c", "node-c", "10.0.0.12", time.Hour) }
	active := func(pod *corev1.Pod) *corev1.Pod {
		pod.Annotations[util.VpcNatGatewayActiveAnnotation] = "true"
		return pod
	}
	notReady := func(pod *corev1.Pod) *corev1.Pod {
		pod.Status.Conditions[0].Status = corev1.ConditionFalse
		return pod
	}
	terminating := func(pod *corev1.Pod) *corev1.Pod {
		pod.DeletionTimestamp = new(metav1.Now())
		return pod
	}
	notInitialized := func(pod *corev1.Pod) *corev1.Pod {
		delete(pod.Annotations, util.VpcNatGatewayInitAnnotation)
		return pod
	}

	tests := []struct {
		name     string
		pods     []*corev1.Pod
		bfdUp    natGwBFDPaths
		expected string
	}{
		{"oldest healthy replica is elected", []*corev1.Pod{youngest(), oldest(), middle()}, nil, "a"},
		{"healthy active replica is kept", []*corev1.Pod{oldest(), active(youngest())}, nil, "c"},
		{"unready active replica is replaced", []*corev1.Pod{notReady(active(oldest())), youngest(), middle()}, nil, "b"},
		{"terminating replica is skipped", []*corev1.Pod{terminating(oldest()), youngest()}, nil, "c"},
		{"uninitialized replica is skipped", []*corev1.Pod{notInitialized(oldest()), youngest()}, nil, "c"},
		{"active replica down over BFD is replaced", []*corev1.Pod{active(oldest()), youngest()}, natGwBFDPaths{kubeovnv1.ProtocolIPv4: set.New("10.0.0.12")}, "c"},
		{"replica never seen up over BFD is skipped", []*corev1.Pod{oldest(), youngest()}, natGwBFDPaths{}, ""},
		{"no healthy replica", []*corev1.Pod{notReady(oldest())}, nil, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			elected := electNatGwActivePod(tt.pods, tt.bfdUp)
			if tt.expected == "" {
				assert.Nil(t, elected)
				return
			}
			if assert.NotNil(t, elected) {
				assert.Equal(t, tt.expected, elected.Name)
			}
		})
	}
}

func TestNatGwPolicyNextHops(t *testing.T) {
	nextHops := map[string]string{"10.0.0.10": "10.0.0.10", "10.0.0.11": "10.0.0.11"}
	active := newActiveBackupTestPod("b", "node-b", "10.0.0.11", time.Hour)

	assert.Equal(t, nextHops, natGwPolicyNextHops(newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveActive), nextHops, active),
		"ActiveActive routes to every replica")
	assert.Equal(t, map[string]string{"10.0.0.11": "10.0.0.11"},
		natGwPolicyNextHops(newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup), nextHops, active),
		"ActiveBackup routes to the active replica alone")
	assert.Empty(t, natGwPolicyNextHops(newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup), nextHops, nil),
		"without an elected replica only the probe policy may reference candidates")
}

func TestNatGwActivePodName(t *testing.T) {
	standby := newActiveBackupTestPod("a", "node-a", "10.0.0.10", 2*time.Hour)
	active := newActiveBackupTestPod("b", "node-b", "10.0.0.11", time.Hour)
	active.Annotations[util.VpcNatGatewayActiveAnnotation] = "true"
	pods := []*corev1.Pod{standby, active}

	assert.Equal(t, "b", natGwActivePodName(newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup), pods))
	assert.Empty(t, natGwActivePodName(newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveActive), pods),
		"a leftover role is not reported once the gateway is ActiveActive")

	active.DeletionTimestamp = new(metav1.Now())
	assert.Empty(t, natGwActivePodName(newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup), pods),
		"a terminating replica is not reported as active")
}

func TestGetNatGwNextHops(t *testing.T) {
	ready := newActiveBackupTestPod("a", "node-a", "10.0.0.10", time.Hour)
	unready := newActiveBackupTestPod("b", "node-b", "10.0.0.11", time.Hour)
	unready.Status.Conditions[0].Status = corev1.ConditionFalse
	uninitialized := newActiveBackupTestPod("c", "node-c", "10.0.0.12", time.Hour)
	delete(uninitialized.Annotations, util.VpcNatGatewayInitAnnotation)
	legacy := newActiveBackupTestPod("d", "node-d", "10.0.0.13", time.Hour)
	addActiveBackupConntrackd(legacy, corev1.ContainerState{Running: &corev1.ContainerStateRunning{}})
	pods := []*corev1.Pod{ready, unready, uninitialized, legacy}

	gw := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveActive)
	gw.Spec.ConntrackSync.Enabled = true
	nextHops := natGwHANextHops(gw, pods)

	assert.Equal(t, map[string]string{"10.0.0.10": "10.0.0.10"}, nextHops,
		"a replica with the old ActiveBackup conntrack configuration is not admitted")
	otherNextHops, err := getNatGwNextHops(gw, []*corev1.Pod{ready, legacy})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"node-a": "10.0.0.10"}, otherNextHops,
		"VIP routes also exclude a replica that still uses the ActiveBackup cache")

	gw.Spec.BFD.Enabled = true
	nextHops = natGwHANextHops(gw, pods)

	assert.Equal(t, map[string]string{"10.0.0.10": "10.0.0.10", "10.0.0.11": "10.0.0.11"}, nextHops,
		"BFD may admit an unready replica, but never one with stale conntrack mode")
}

// newActiveBackupTestController returns a fake controller holding the given gateway replicas and
// no EIP, so that the role transitions run without executing anything in the replicas.
func newActiveBackupTestController(t *testing.T, pods ...*corev1.Pod) *Controller {
	for _, pod := range pods {
		pod.Namespace = metav1.NamespaceSystem
	}
	fake, err := newFakeControllerWithOptions(t, &FakeControllerOptions{Pods: pods})
	require.NoError(t, err)
	return fake.fakeController
}

// natGwTestRoles returns the role and deletion cost annotations of the stored replicas.
func natGwTestRoles(t *testing.T, c *Controller, pods ...*corev1.Pod) map[string][2]string {
	roles := make(map[string][2]string, len(pods))
	for _, pod := range pods {
		stored, err := c.config.KubeClient.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		roles[pod.Name] = [2]string{stored.Annotations[util.VpcNatGatewayActiveAnnotation], stored.Annotations[corev1.PodDeletionCost]}
	}
	return roles
}

func TestSetNatGwRole(t *testing.T) {
	pod := newActiveBackupTestPod("a", "node-a", "10.0.0.10", time.Hour)
	c := newActiveBackupTestController(t, pod)

	require.NoError(t, c.setNatGwRole(pod, natGwRoleActive))
	assert.Equal(t, map[string][2]string{"a": {"true", natGwActiveDeletionCost}}, natGwTestRoles(t, c, pod),
		"the active replica is the last one the ReplicaSet deletes")
	assert.True(t, isNatGwActivePod(pod), "the role is reflected on the given Pod")

	require.NoError(t, c.setNatGwRole(pod, natGwRoleStandby))
	assert.Equal(t, map[string][2]string{"a": {"false", ""}}, natGwTestRoles(t, c, pod))
	assert.True(t, natGwPodHasRole(pod))
	assert.NotContains(t, pod.Annotations, corev1.PodDeletionCost)

	require.NoError(t, c.setNatGwRole(pod, ""))
	assert.Equal(t, map[string][2]string{"a": {"", ""}}, natGwTestRoles(t, c, pod))
	assert.False(t, natGwPodHasRole(pod))
}

func TestNatGwActiveBackupTransitions(t *testing.T) {
	oldest := newActiveBackupTestPod("a", "node-a", "10.0.0.10", 2*time.Hour)
	youngest := newActiveBackupTestPod("b", "node-b", "10.0.0.11", time.Hour)
	pending := newActiveBackupTestPod("c", "node-c", "10.0.0.12", time.Minute)
	delete(pending.Annotations, util.VpcNatGatewayInitAnnotation)
	pods := []*corev1.Pod{youngest, oldest, pending}
	c := newActiveBackupTestController(t, pods...)
	activeBackup := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup)
	activeActive := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveActive)

	// ActiveActive without any role left: nothing to restore
	active, err := c.reconcileNatGwActiveBackup(activeActive, pods)
	require.NoError(t, err)
	assert.Nil(t, active)

	assert.Equal(t, map[string][2]string{"a": {}, "b": {}, "c": {}}, natGwTestRoles(t, c, pods...))

	// Switch to ActiveBackup: the oldest replica is elected, the initialized standby is demoted
	active, err = c.reconcileNatGwActiveBackup(activeBackup, pods)
	require.NoError(t, err)
	require.Equal(t, oldest, active)
	assert.Equal(t, map[string][2]string{"a": {"true", natGwActiveDeletionCost}, "b": {"false", ""}, "c": {}}, natGwTestRoles(t, c, pods...),
		"a replica that is not initialized yet holds no EIP and is left alone")

	// The active replica goes away: the standby takes over
	oldest.DeletionTimestamp = new(metav1.Now())
	active, err = c.reconcileNatGwActiveBackup(activeBackup, pods)
	require.NoError(t, err)
	require.Equal(t, youngest, active)

	assert.Equal(t, [2]string{"true", natGwActiveDeletionCost}, natGwTestRoles(t, c, youngest)["b"])

	// The new active replica goes away as well before the switch back to ActiveActive: the role
	// left on the former standby still triggers the restoration, which clears every role
	youngest.DeletionTimestamp = new(metav1.Now())
	survivor := newActiveBackupTestPod("d", "node-d", "10.0.0.13", time.Minute)
	survivor.Namespace = metav1.NamespaceSystem
	survivor.Annotations[util.VpcNatGatewayHAModeAnnotation] = string(kubeovnv1.VpcNatGatewayHAModeActiveBackup)
	_, err = c.config.KubeClient.CoreV1().Pods(survivor.Namespace).Create(t.Context(), survivor, metav1.CreateOptions{})
	require.NoError(t, err)
	pods = []*corev1.Pod{survivor, pending}
	active, err = c.reconcileNatGwActiveBackup(activeActive, pods)
	require.NoError(t, err)
	assert.Nil(t, active)
	assert.Equal(t, map[string][2]string{"d": {}, "c": {}}, natGwTestRoles(t, c, pods...))
	restored, err := c.config.KubeClient.CoreV1().Pods(survivor.Namespace).Get(t.Context(), survivor.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.True(t, util.NatGwPodHoldsEIPs(restored))
}

func TestNatGwStandbyNextHops(t *testing.T) {
	nextHops := map[string]string{"node-a": "10.0.0.5", "node-b": "10.0.0.6"}
	require.Equal(t, map[string]string{"node-a": "10.0.0.5"}, natGwStandbyNextHops(nextHops, map[string]string{"node-b": "10.0.0.6"}))
	require.Empty(t, natGwStandbyNextHops(nextHops, nextHops))
	require.Empty(t, natGwStandbyNextHops(nil, nil))
}

// natGwExecRecorder records the gateway script commands run in the replicas, and fails them in
// the replicas listed in failing.
type natGwExecRecorder struct {
	mu       sync.Mutex
	calls    []string
	failing  set.Set[string]
	executed chan struct{}
}

func (r *natGwExecRecorder) exec(pod *corev1.Pod, operation string, rules []string) error {
	r.mu.Lock()
	r.calls = append(r.calls, fmt.Sprintf("%s %s %s", pod.Name, operation, strings.Join(rules, ",")))
	r.mu.Unlock()
	if r.executed != nil {
		r.executed <- struct{}{}
	}
	if r.failing != nil && r.failing.Has(pod.Name) {
		return errors.New("replica unreachable")
	}
	return nil
}

func (r *natGwExecRecorder) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	calls := r.calls
	r.calls = nil
	return calls
}

// newActiveBackupEipTestController returns a fake controller holding the given gateway replicas,
// the gateway and one of its EIPs, whose script commands are recorded.
func newActiveBackupEipTestController(t *testing.T, gw *kubeovnv1.VpcNatGateway, pods ...*corev1.Pod) (*Controller, *natGwExecRecorder) {
	t.Helper()
	for _, pod := range pods {
		pod.Namespace = metav1.NamespaceSystem
		pod.Labels["app"] = util.GenNatGwName(gw.Name)
	}
	fake, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Pods:           pods,
		VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw},
		Subnets:        []*kubeovnv1.Subnet{{ObjectMeta: metav1.ObjectMeta{Name: "ext"}, Spec: kubeovnv1.SubnetSpec{CIDRBlock: "192.0.2.0/24"}}},
		IptablesEIPs: []*kubeovnv1.IptablesEIP{{
			ObjectMeta: metav1.ObjectMeta{Name: "eip"},
			Spec:       kubeovnv1.IptablesEIPSpec{NatGwDp: gw.Name, ExternalSubnet: "ext", V4ip: "192.0.2.10"},
			Status:     kubeovnv1.IptablesEIPStatus{IP: "192.0.2.10", Ready: true},
		}},
	})
	require.NoError(t, err)
	recorder := &natGwExecRecorder{}
	fake.fakeController.execRulesInPod = recorder.exec
	return fake.fakeController, recorder
}

func TestNatGwActiveBackupEipMoves(t *testing.T) {
	const eip = "192.0.2.10/24"
	a := newActiveBackupTestPod("a", "node-a", "10.0.0.10", 2*time.Hour)
	b := newActiveBackupTestPod("b", "node-b", "10.0.0.11", time.Hour)
	pods := []*corev1.Pod{a, b}
	gw := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup)
	c, recorder := newActiveBackupEipTestController(t, gw, pods...)
	recorder.failing = set.New("b")
	active, err := c.reconcileNatGwActiveBackup(gw, pods)
	require.ErrorContains(t, err, "replica unreachable")
	require.Nil(t, active)
	require.Equal(t, []string{"b eip-release 192.0.2.10"}, recorder.take())

	recorder.failing = nil
	active, err = c.reconcileNatGwActiveBackup(gw, pods)
	require.NoError(t, err)
	require.Equal(t, a, active)
	require.Equal(t, []string{"b eip-release 192.0.2.10", "a eip-add " + eip}, recorder.take())
	require.Contains(t, a.Finalizers, natGwOwnerFinalizer)

	a.DeletionTimestamp = new(metav1.Now())
	recorder.failing = set.New("a")
	active, err = c.reconcileNatGwActiveBackup(gw, pods)
	require.ErrorContains(t, err, "replica unreachable")
	require.Nil(t, active)
	require.Equal(t, []string{"a eip-release 192.0.2.10"}, recorder.take())
	stored, err := c.config.KubeClient.CoreV1().Pods(a.Namespace).Get(t.Context(), a.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Contains(t, stored.Finalizers, natGwOwnerFinalizer)

	recorder.failing = nil
	active, err = c.reconcileNatGwActiveBackup(gw, pods)
	require.NoError(t, err)
	require.Equal(t, b, active)
	require.Equal(t, []string{"a eip-release 192.0.2.10", "b eip-add " + eip}, recorder.take())
	require.NotContains(t, a.Finalizers, natGwOwnerFinalizer)
}

func TestNatGwActiveBackupFailsOverWhenFormerConntrackdIsUnavailable(t *testing.T) {
	a := newActiveBackupTestPod("a", "node-a", "10.0.0.10", 2*time.Hour)
	b := newActiveBackupTestPod("b", "node-b", "10.0.0.11", time.Hour)
	addActiveBackupConntrackd(a, corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}})
	addActiveBackupConntrackd(b, corev1.ContainerState{Running: &corev1.ContainerStateRunning{}})
	a.Status.Conditions[0].Status = corev1.ConditionFalse
	a.Annotations[util.VpcNatGatewayActiveAnnotation] = natGwRoleActive
	a.Finalizers = []string{natGwOwnerFinalizer}

	gw := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup)
	gw.Spec.ConntrackSync.Enabled = true
	c, recorder := newActiveBackupEipTestController(t, gw, a, b)
	var transitions []string
	c.execNatGwConntrack = func(pod *corev1.Pod, action string) error {
		transitions = append(transitions, pod.Name+" "+action)
		if pod == a && action == "demote" {
			return errors.New("container is not running")
		}
		return nil
	}

	active, err := c.reconcileNatGwActiveBackup(gw, []*corev1.Pod{a, b})
	require.NoError(t, err)
	require.Equal(t, b, active)
	assert.Equal(t, []string{"a eip-release 192.0.2.10", "b eip-add 192.0.2.10/24"}, recorder.take())
	assert.Equal(t, []string{"a demote", "b promote"}, transitions)
	assert.Equal(t, [2]string{natGwRoleActive, natGwActiveDeletionCost}, natGwTestRoles(t, c, b)["b"])
}

func TestNatGwActiveBackupRePromotesAnnotatedActivePod(t *testing.T) {
	a := newActiveBackupTestPod("a", "node-a", "10.0.0.10", 2*time.Hour)
	b := newActiveBackupTestPod("b", "node-b", "10.0.0.11", time.Hour)
	addActiveBackupConntrackd(a, corev1.ContainerState{Running: &corev1.ContainerStateRunning{}})
	addActiveBackupConntrackd(b, corev1.ContainerState{Running: &corev1.ContainerStateRunning{}})
	a.Annotations[util.VpcNatGatewayActiveAnnotation] = natGwRoleActive
	a.Finalizers = []string{natGwOwnerFinalizer}
	b.Annotations[util.VpcNatGatewayActiveAnnotation] = natGwRoleStandby

	gw := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup)
	gw.Spec.ConntrackSync.Enabled = true
	c, _ := newActiveBackupEipTestController(t, gw, a, b)
	var transitions []string
	c.execNatGwConntrack = func(pod *corev1.Pod, action string) error {
		transitions = append(transitions, pod.Name+" "+action)
		return nil
	}

	active, err := c.reconcileNatGwActiveBackup(gw, []*corev1.Pod{a, b})
	require.NoError(t, err)
	require.Equal(t, a, active)
	assert.Equal(t, []string{"a promote"}, transitions,
		"the active annotation does not prove the sidecar still has its promotion marker")
}

func TestNatGwActiveBackupRePromotesAfterDemotionMetadataPatchFails(t *testing.T) {
	a := newActiveBackupTestPod("a", "node-a", "10.0.0.10", 2*time.Hour)
	b := newActiveBackupTestPod("b", "node-b", "10.0.0.11", time.Hour)
	addActiveBackupConntrackd(a, corev1.ContainerState{Running: &corev1.ContainerStateRunning{}})
	addActiveBackupConntrackd(b, corev1.ContainerState{Running: &corev1.ContainerStateRunning{}})
	a.Annotations[util.VpcNatGatewayActiveAnnotation] = natGwRoleActive
	a.Annotations[corev1.PodDeletionCost] = natGwActiveDeletionCost
	a.Finalizers = []string{natGwOwnerFinalizer}
	b.Annotations[util.VpcNatGatewayActiveAnnotation] = natGwRoleStandby
	a.Status.Conditions[0].Status = corev1.ConditionFalse

	gw := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup)
	gw.Spec.ConntrackSync.Enabled = true
	c, recorder := newActiveBackupEipTestController(t, gw, a, b)
	client, ok := c.config.KubeClient.(*k8sfake.Clientset)
	require.True(t, ok)
	demoted, patchFailed := false, false
	client.PrependReactor("patch", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if demoted && !patchFailed && action.(k8stesting.PatchAction).GetName() == a.Name {
			patchFailed = true
			return true, nil, errors.New("injected Pod metadata patch failure")
		}
		return false, nil, nil
	})
	var transitions []string
	activeMarker := true
	c.execNatGwConntrack = func(pod *corev1.Pod, action string) error {
		transitions = append(transitions, pod.Name+" "+action)
		if pod == a {
			activeMarker = action == "promote"
			if action == "demote" {
				demoted = true
			}
		}
		return nil
	}

	active, err := c.reconcileNatGwActiveBackup(gw, []*corev1.Pod{a, b})
	require.ErrorContains(t, err, "injected Pod metadata patch failure")
	require.Nil(t, active)
	require.False(t, activeMarker)
	assert.Equal(t, [2]string{natGwRoleActive, natGwActiveDeletionCost}, natGwTestRoles(t, c, a)["a"])
	recorder.take()

	a.Status.Conditions[0].Status = corev1.ConditionTrue
	active, err = c.reconcileNatGwActiveBackup(gw, []*corev1.Pod{a, b})
	require.NoError(t, err)
	require.Equal(t, a, active)
	require.True(t, activeMarker)
	assert.Equal(t, []string{"a demote", "a promote"}, transitions)
	assert.Equal(t, []string{"a eip-add 192.0.2.10/24"}, recorder.take())
}

func TestNatGwBFDStatusChangeUsesDedicatedQueue(t *testing.T) {
	bfdQueue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	defer bfdQueue.ShutDown()
	reconcileQueue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	defer reconcileQueue.ShutDown()
	c := &Controller{
		addOrUpdateVpcNatGatewayQueue: reconcileQueue,
		natGwBFDStatusChangeQueue:     bfdQueue,
	}

	c.enqueueNatGwBFDStatusChange("gw")
	c.enqueueNatGwBFDStatusChange("gw")
	c.enqueueNatGwBFDStatusChange("")

	require.Equal(t, 1, bfdQueue.Len(), "repeated BFD events should coalesce by gateway")
	require.Zero(t, reconcileQueue.Len(), "BFD events should bypass the general reconcile queue")
	key, shutdown := bfdQueue.Get()
	require.False(t, shutdown)
	require.Equal(t, "gw", key)
	bfdQueue.Done(key)
}

func TestHandleNatGwBFDStatusChangeSkipsUnsupportedGateway(t *testing.T) {
	for _, tt := range []struct {
		name string
		mode kubeovnv1.VpcNatGatewayHAMode
		bfd  bool
	}{
		{name: "active active", mode: kubeovnv1.VpcNatGatewayHAModeActiveActive, bfd: true},
		{name: "bfd disabled", mode: kubeovnv1.VpcNatGatewayHAModeActiveBackup, bfd: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			gw := newActiveBackupTestGateway(tt.mode)
			gw.Spec.BFD.Enabled = tt.bfd
			fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw}})
			require.NoError(t, err)
			require.NoError(t, fc.fakeController.handleNatGwBFDStatusChange(gw.Name))
		})
	}
}

func TestCreateEipInPodFollowsActiveReplica(t *testing.T) {
	const eip = "192.0.2.20/24"
	a := newActiveBackupTestPod("a", "node-a", "10.0.0.10", 2*time.Hour)
	b := newActiveBackupTestPod("b", "node-b", "10.0.0.11", time.Hour)
	a.Finalizers = []string{natGwOwnerFinalizer}
	a.Annotations[util.VpcNatGatewayActiveAnnotation] = natGwRoleActive
	b.Annotations[util.VpcNatGatewayActiveAnnotation] = natGwRoleStandby
	gw := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup)
	c, recorder := newActiveBackupEipTestController(t, gw, a, b)

	// The EIP goes to the active replica alone
	require.NoError(t, c.createEipInPod(gw.Name, eip, metav1.NamespaceSystem))
	assert.Equal(t, []string{"a eip-add " + eip}, recorder.take())

	// A failover in progress holds the role lock: the EIP is added once it is over, to the
	// replica that is active then, never to the former one
	locked, release := make(chan struct{}), make(chan struct{})
	failover := make(chan error)
	go func() {
		failover <- c.withNatGwRoleLock(gw.Name, func() error {
			close(locked)
			<-release
			if err := c.setNatGwRole(a, natGwRoleStandby); err != nil {
				return err
			}
			return c.setNatGwRole(b, natGwRoleActive)
		})
	}()
	<-locked
	recorder.executed = make(chan struct{}, 1)
	added := make(chan error)
	go func() { added <- c.createEipInPod(gw.Name, eip, metav1.NamespaceSystem) }()
	select {
	case <-recorder.executed:
		t.Fatal("the EIP was added during the failover")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	require.NoError(t, <-failover)
	require.NoError(t, <-added)
	assert.Equal(t, []string{"b eip-add " + eip}, recorder.take())
}

func TestCreateEipInPodActiveActive(t *testing.T) {
	const eip = "192.0.2.20/24"
	a := newActiveBackupTestPod("a", "node-a", "10.0.0.10", 2*time.Hour)
	b := newActiveBackupTestPod("b", "node-b", "10.0.0.11", time.Hour)
	addActiveBackupConntrackd(b, corev1.ContainerState{Running: &corev1.ContainerStateRunning{}})
	// A Pod still running the old conntrack configuration must wait for its rollout replacement.
	b.Annotations[util.VpcNatGatewayActiveAnnotation] = natGwRoleStandby
	gw := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveActive)
	gw.Spec.ConntrackSync.Enabled = true
	c, recorder := newActiveBackupEipTestController(t, gw, a, b)

	require.NoError(t, c.createEipInPod(gw.Name, eip, metav1.NamespaceSystem))
	assert.Equal(t, []string{"a eip-add " + eip}, recorder.take())
}

func TestRestoreNatGwActiveActiveWaitsForConntrackRollout(t *testing.T) {
	old := newActiveBackupTestPod("a", "node-a", "10.0.0.10", 2*time.Hour)
	current := newActiveBackupTestPod("b", "node-b", "10.0.0.11", time.Hour)
	addActiveBackupConntrackd(old, corev1.ContainerState{Running: &corev1.ContainerStateRunning{}})
	old.Annotations[util.VpcNatGatewayActiveAnnotation] = natGwRoleActive
	old.Finalizers = []string{natGwOwnerFinalizer}

	gw := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveActive)
	gw.Spec.ConntrackSync.Enabled = true
	c, recorder := newActiveBackupEipTestController(t, gw, old, current)
	var transitions []string
	c.execNatGwConntrack = func(pod *corev1.Pod, action string) error {
		transitions = append(transitions, pod.Name+" "+action)
		return nil
	}

	require.NoError(t, c.restoreNatGwActiveActive(gw, []*corev1.Pod{old, current}))
	assert.Equal(t, []string{"a eip-release 192.0.2.10", "b eip-add 192.0.2.10/24"}, recorder.take())
	assert.Equal(t, []string{"a demote"}, transitions)
	assert.Equal(t, map[string]string{"10.0.0.11": "10.0.0.11"}, natGwHANextHops(gw, []*corev1.Pod{old, current}))
}

func TestNatGwDeletedEipIsNotRestored(t *testing.T) {
	gw := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup)
	pod := newActiveBackupTestPod("a", "node-a", "10.0.0.10", time.Hour)
	c, recorder := newActiveBackupEipTestController(t, gw, pod)
	require.NoError(t, c.config.KubeOvnClient.KubeovnV1().IptablesEIPs().Delete(t.Context(), "eip", metav1.DeleteOptions{}))
	_, err := c.reconcileNatGwActiveBackup(gw, []*corev1.Pod{pod})
	require.NoError(t, err)
	require.Empty(t, recorder.take())
}

func TestNatGwBFDWithoutInternalCIDRs(t *testing.T) {
	gw := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup)
	gw.Spec.Vpc = "vpc"
	gw.Spec.BFD.Enabled = true
	fc := newFakeController(t)
	ids := map[string]string{ovs.ExternalIDVendor: util.CniTypeName, ovs.ExternalIDVpcNatGateway: gw.Name, "af": "4"}
	const ip = "10.0.0.5"
	mock := fc.mockOvnClient.EXPECT()
	mock.FindBFD(ids).Return([]ovnnb.BFD{{UUID: "bfd", DstIP: ip, LogicalPort: "lrp"}}, nil)
	mock.ListLogicalRouterPolicies("vpc", util.NatGatewayStandbyPolicyPriority, ids, false).Return(nil, nil)
	mock.AddLogicalRouterPolicy("vpc", util.NatGatewayStandbyPolicyPriority, "ip4.src == 10.0.0.5 && ip4.src != 10.0.0.5", "reroute", []string{ip}, []string{"bfd"}, ids).Return(nil)
	mock.DeleteLogicalRouterPolicies("vpc", util.NatGatewayPolicyPriority, ids).Return(nil)
	mock.DeleteLogicalRouterPolicies("vpc", util.NatGatewayDropPolicyPriority, ids).Return(nil)
	hops := map[string]string{ip: ip}
	require.NoError(t, fc.fakeController.reconcileVpcNatGatewayOVNRoutesAF(gw, 4, "lrp", "10.0.0.1", nil, hops, hops))
}

func TestNatGwHAConfigShutdown(t *testing.T) {
	for _, enabled := range []string{"false", "true"} {
		t.Run(enabled, func(t *testing.T) {
			gw := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup)
			gw.Finalizers = []string{natGwHAFinalizer}
			cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: util.VpcNatGatewayConfig, Namespace: metav1.NamespaceSystem}, Data: map[string]string{"enable-vpc-nat-gw": enabled}}
			fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{ConfigMaps: []*corev1.ConfigMap{cm}, VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw}})
			require.NoError(t, err)
			c := fc.fakeController
			if enabled == "false" {
				mock := fc.mockOvnClient.EXPECT()
				mock.LogicalRouterExists(gw.Spec.Vpc).Return(true, nil)
				for _, priority := range []int{util.NatGatewayVipPolicyPriority, util.NatGatewayStandbyPolicyPriority, util.NatGatewayPolicyPriority, util.NatGatewayDropPolicyPriority} {
					mock.DeleteLogicalRouterPolicies(gw.Spec.Vpc, priority, gomock.Any()).Return(nil)
				}
				mock.FindBFD(gomock.Any()).Return(nil, nil)
			}
			require.NoError(t, c.handleDelVpcNatGw(metav1.NamespaceSystem+"/"+gw.Name))
			actual, err := c.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Get(t.Context(), gw.Name, metav1.GetOptions{})
			require.NoError(t, err)
			if enabled == "true" {
				require.Contains(t, actual.Finalizers, natGwHAFinalizer)
			} else {
				require.Empty(t, actual.Finalizers)
			}
		})
	}
}

func TestNatGwVipRouteAfterBFDFailover(t *testing.T) {
	gw := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup)
	gw.Spec.BFD.Enabled = true
	a := newActiveBackupTestPod("a", "node-a", "10.0.0.10", 2*time.Hour)
	b := newActiveBackupTestPod("b", "node-b", "10.0.0.11", time.Hour)
	for _, pod := range []*corev1.Pod{a, b} {
		pod.Annotations[util.VpcNatGatewayActiveAnnotation] = natGwRoleActive
	}
	gw.Spec.Vpc = "vpc"
	vpc := &kubeovnv1.Vpc{ObjectMeta: metav1.ObjectMeta{Name: gw.Spec.Vpc}}
	vpc.Status.BFDPort = kubeovnv1.BFDPortStatus{Name: "bfd-port", IP: "10.0.0.1,fd00::1"}
	a.Status.PodIPs = append(a.Status.PodIPs, corev1.PodIP{IP: "fd00::a"})
	b.Status.PodIPs = append(b.Status.PodIPs, corev1.PodIP{IP: "fd00::b"})
	gw.Spec.Subnet = "gw-subnet"
	subnet := &kubeovnv1.Subnet{ObjectMeta: metav1.ObjectMeta{Name: gw.Spec.Subnet}, Spec: kubeovnv1.SubnetSpec{CIDRBlock: "10.0.0.0/24,fd00::/64"}}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{Vpcs: []*kubeovnv1.Vpc{vpc}, Subnets: []*kubeovnv1.Subnet{subnet}})
	require.NoError(t, err)
	c := fc.fakeController
	c.config.EnableGwNftableLbSvc = true
	mock := fc.mockOvnClient.EXPECT()
	mock.FindBFD(map[string]string{ovs.ExternalIDVpcNatGateway: gw.Name}).Return([]ovnnb.BFD{
		{LogicalPort: "bfd-port", DstIP: "10.0.0.11", Status: new(ovnnb.BFDStatusUp)},
		{LogicalPort: "bfd-port", DstIP: "fd00::a", Status: new(ovnnb.BFDStatusUp)},
		{LogicalPort: "bfd-port", DstIP: "fd00::b", Status: new(ovnnb.BFDStatusUp)},
	}, nil)
	ids := natGwVipRouteExternalIDs(gw.Name)
	match := natGwVipRouteMatch("192.0.2.10")
	mock.ListLogicalRouterPolicies(gw.Spec.Vpc, util.NatGatewayVipPolicyPriority, ids, false).Return(nil, nil)
	mock.AddLogicalRouterPolicy(gw.Spec.Vpc, util.NatGatewayVipPolicyPriority, match, "reroute", []string{"10.0.0.11"}, nil, ids).Return(nil)
	require.NoError(t, c.applyNatGwVipRoutes(gw, map[string]string{match: "192.0.2.10"}, []*corev1.Pod{a, b}))
}

func TestNatGwReplayIdentity(t *testing.T) {
	pod := newActiveBackupTestPod("a", "node-a", "10.0.0.1", time.Hour)
	require.True(t, natGwPodHealthy(pod, nil))
	pod.Status.ContainerStatuses[0].ContainerID = "restarted"
	require.False(t, natGwPodHealthy(pod, nil))
	pod.Status.ContainerStatuses[0].ContainerID = "container"
	pod.UID = "replacement"
	require.False(t, natGwPodHealthy(pod, nil))
}

func TestNatGwBFDDropWithoutNextHops(t *testing.T) {
	fc := newFakeController(t)
	mock := fc.mockOvnClient.EXPECT()
	ids := map[string]string{ovs.ExternalIDVpcNatGateway: "gw"}
	const cidr = "10.1.0.0/16"
	gomock.InOrder(
		mock.ListLogicalRouterPolicies("vpc", util.NatGatewayDropPolicyPriority, ids, false).Return(nil, nil),
		mock.AddLogicalRouterPolicy("vpc", util.NatGatewayDropPolicyPriority, "ip4.src == "+cidr, "drop", nil, nil, ids).Return(nil),
		mock.DeleteLogicalRouterPolicies("vpc", util.NatGatewayPolicyPriority, ids).Return(nil),
	)
	require.NoError(t, reconcileNatGatewayPolicies(fc.mockOvnClient, "gw", "vpc", 4, true, nil, []string{cidr}, nil, ids))
}

func TestNatGwIPv4BFDInDualStackVPC(t *testing.T) {
	gw := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup)
	gw.Spec.Vpc, gw.Spec.Subnet, gw.Spec.BFD.Enabled = "vpc", "ipv4", true
	vpc := &kubeovnv1.Vpc{ObjectMeta: metav1.ObjectMeta{Name: "vpc"}}
	vpc.Status.BFDPort = kubeovnv1.BFDPortStatus{Name: "lrp", IP: "10.0.0.1,fd00::1"}
	subnet := &kubeovnv1.Subnet{ObjectMeta: metav1.ObjectMeta{Name: "ipv4"}, Spec: kubeovnv1.SubnetSpec{CIDRBlock: "10.0.0.0/24"}}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{Vpcs: []*kubeovnv1.Vpc{vpc}, Subnets: []*kubeovnv1.Subnet{subnet}})
	require.NoError(t, err)
	fc.mockOvnClient.EXPECT().FindBFD(gomock.Any()).Return([]ovnnb.BFD{{LogicalPort: "lrp", DstIP: "10.0.0.11", Status: new(ovnnb.BFDStatusUp)}}, nil)
	up, err := fc.fakeController.natGwBFDUpIPs(gw)
	require.NoError(t, err)
	require.True(t, natGwPodHealthy(newActiveBackupTestPod("b", "node", "10.0.0.11", time.Hour), up))
}

func TestNatGwReplayRetriesFailedReplica(t *testing.T) {
	gw := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup)
	gw.Spec.Vpc, gw.Spec.Subnet = "vpc", "gw-subnet"
	pod := newActiveBackupTestPod("b", "node", "10.0.0.11", time.Hour)
	pod.Namespace = metav1.NamespaceSystem
	delete(pod.Annotations, natGwReplayAnnotation)
	fip := &kubeovnv1.IptablesFIPRule{ObjectMeta: metav1.ObjectMeta{Name: "fip", Labels: map[string]string{util.VpcNatGatewayNameLabel: gw.Name}}, Spec: kubeovnv1.IptablesFIPRuleSpec{EIP: "eip"}, Status: kubeovnv1.IptablesFIPRuleStatus{Ready: true, NatGwDp: gw.Name, V4ip: "192.0.2.10", InternalIP: "10.0.0.3"}}
	eip := &kubeovnv1.IptablesEIP{ObjectMeta: metav1.ObjectMeta{Name: "eip"}, Spec: kubeovnv1.IptablesEIPSpec{NatGwDp: gw.Name}, Status: kubeovnv1.IptablesEIPStatus{Ready: true, IP: "192.0.2.10"}}
	subnet := &kubeovnv1.Subnet{ObjectMeta: metav1.ObjectMeta{Name: gw.Spec.Subnet}, Spec: kubeovnv1.SubnetSpec{CIDRBlock: "10.0.0.0/24", Gateway: "10.0.0.1"}}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{Pods: []*corev1.Pod{pod}, VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw}, Vpcs: []*kubeovnv1.Vpc{{ObjectMeta: metav1.ObjectMeta{Name: gw.Spec.Vpc}}}, Subnets: []*kubeovnv1.Subnet{subnet}, IptablesEIPs: []*kubeovnv1.IptablesEIP{eip}, IptablesFIPs: []*kubeovnv1.IptablesFIPRule{fip}})
	require.NoError(t, err)
	c := fc.fakeController
	recorder := &natGwExecRecorder{failing: set.New(pod.Name)}
	c.execRulesInPod = recorder.exec
	require.ErrorContains(t, c.replayNatGwPod(gw, pod), "replay FIP fip")
	read := func() *corev1.Pod {
		p, err := c.config.KubeClient.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		return p
	}
	require.False(t, natGwPodHealthy(read(), nil))
	recorder.failing = nil
	require.NoError(t, c.replayNatGwPod(gw, pod))
	require.True(t, natGwPodHealthy(read(), nil))
	require.Contains(t, recorder.take(), "b floating-ip-add 192.0.2.10,10.0.0.3")
}

func TestNatGwReplaySkipsUnavailableEIP(t *testing.T) {
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{})
	require.NoError(t, err)
	valid, err := fc.fakeController.natGwReplayEIPValid("missing", "gw", "192.0.2.10")
	require.NoError(t, err)
	require.False(t, valid)
}

func TestNatGwReplayRestoresPerEipQoS(t *testing.T) {
	gw := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup)
	pod := newActiveBackupTestPod("replacement", "node", "10.0.0.10", time.Hour)
	qos := &kubeovnv1.QoSPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "qos", UID: "qos-uid"},
		Status: kubeovnv1.QoSPolicyStatus{BandwidthLimitRules: kubeovnv1.QoSPolicyBandwidthLimitRules{
			{Name: "in", Direction: kubeovnv1.QoSDirectionIngress, Priority: 10, RateMax: "10mbit", BurstMax: "1mb"},
			{Name: "out", Direction: kubeovnv1.QoSDirectionEgress, Priority: 20, RateMax: "20mbit", BurstMax: "2mb"},
		}},
	}
	eip := &kubeovnv1.IptablesEIP{
		ObjectMeta: metav1.ObjectMeta{Name: "eip", Labels: map[string]string{util.QoSPolicyUIDLabel: string(qos.UID)}},
		Spec:       kubeovnv1.IptablesEIPSpec{NatGwDp: gw.Name, QoSPolicy: qos.Name},
		Status:     kubeovnv1.IptablesEIPStatus{Ready: true, IP: "192.0.2.10", QoSPolicy: qos.Name},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		Pods:         []*corev1.Pod{pod},
		QoSPolicies:  []*kubeovnv1.QoSPolicy{qos},
		IptablesEIPs: []*kubeovnv1.IptablesEIP{eip},
	})
	require.NoError(t, err)
	recorder := &natGwExecRecorder{}
	fc.fakeController.execRulesInPod = recorder.exec
	require.NoError(t, fc.fakeController.replayNatGwEipQoS(gw, []*corev1.Pod{pod}))
	require.Equal(t, []string{
		"replacement eip-ingress-qos-add 192.0.2.10,10,10mbit,1mb",
		"replacement eip-egress-qos-add 192.0.2.10,20,20mbit,2mb",
	}, recorder.take())
}

func TestNatGwEipAddUsesFreshModeUnderRoleLock(t *testing.T) {
	gw := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveActive)
	a := newActiveBackupTestPod("a", "node-a", "10.0.0.10", time.Hour)
	b := newActiveBackupTestPod("b", "node-b", "10.0.0.11", time.Hour)
	a.Namespace, b.Namespace = metav1.NamespaceSystem, metav1.NamespaceSystem
	for _, pod := range []*corev1.Pod{a, b} {
		pod.Labels["app"] = util.GenNatGwName(gw.Name)
	}
	a.Annotations[util.VpcNatGatewayActiveAnnotation] = natGwRoleActive
	a.Finalizers = []string{natGwOwnerFinalizer}
	b.Annotations[util.VpcNatGatewayActiveAnnotation] = natGwRoleStandby
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{Pods: []*corev1.Pod{a, b}, VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw}})
	require.NoError(t, err)
	fresh := gw.DeepCopy()
	fresh.Spec.HAMode = kubeovnv1.VpcNatGatewayHAModeActiveBackup
	_, err = fc.fakeController.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Update(t.Context(), fresh, metav1.UpdateOptions{})
	require.NoError(t, err)
	recorder := &natGwExecRecorder{}
	fc.fakeController.execRulesInPod = recorder.exec
	require.NoError(t, fc.fakeController.createEipInPod(gw.Name, "192.0.2.10/24", metav1.NamespaceSystem))
	require.Equal(t, []string{"a eip-add 192.0.2.10/24"}, recorder.take())
}

func TestNatGwReferencedSubnetEvents(t *testing.T) {
	gw := newActiveBackupTestGateway(kubeovnv1.VpcNatGatewayHAModeActiveBackup)
	gw.Spec.InternalSubnets = []string{"app", "dual-stack"}
	dualStack := &kubeovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{Name: "dual-stack"},
		Spec:       kubeovnv1.SubnetSpec{CIDRBlock: "10.3.0.0/24,fd00:3::/64"},
	}
	fc, err := newFakeControllerWithOptions(t, &FakeControllerOptions{
		VpcNatGateways: []*kubeovnv1.VpcNatGateway{gw},
		Subnets:        []*kubeovnv1.Subnet{dualStack},
	})
	require.NoError(t, err)
	c := fc.fakeController
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	defer queue.ShutDown()
	c.addOrUpdateVpcNatGatewayQueue = queue
	c.addOrUpdateSubnetQueue = workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	defer c.addOrUpdateSubnetQueue.ShutDown()
	c.deleteSubnetQueue = workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[*kubeovnv1.Subnet]())
	defer c.deleteSubnetQueue.ShutDown()
	subnet := &kubeovnv1.Subnet{ObjectMeta: metav1.ObjectMeta{Name: "app"}, Spec: kubeovnv1.SubnetSpec{CIDRBlock: "10.1.0.0/24"}}
	updated := subnet.DeepCopy()
	updated.Spec.CIDRBlock = "10.2.0.0/24"
	for _, event := range []func(){func() { c.enqueueAddSubnet(subnet) }, func() { c.enqueueUpdateSubnet(subnet, updated) }, func() { c.enqueueDeleteSubnet(updated) }} {
		event()
		require.Equal(t, 1, queue.Len())
		key, _ := queue.Get()
		require.Equal(t, gw.Name, key)
		queue.Done(key)
	}
	cidrs, missing, err := resolveInternalCIDRs(c.subnetsLister, gw.Spec.InternalSubnets)
	require.NoError(t, err)
	require.Equal(t, []string{"app"}, missing)
	require.Equal(t, []string{"10.3.0.0/24", "fd00:3::/64"}, cidrs)
}
