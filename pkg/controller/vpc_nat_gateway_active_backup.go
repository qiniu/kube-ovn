package controller

// Active/backup arbitration of HA NAT gateways.
//
// In ActiveBackup mode a single replica, the active one, carries the traffic of the gateway:
//   - it is the only next hop of the OVN policy routes of the gateway (VPC to gateway);
//   - it alone holds the EIPs on its external interface, so it alone answers ARP for them and,
//     since the BGP speaker only announces the EIPs held locally, it alone announces them.
//
// Every replica keeps the NAT rules, which do not need the EIP to be local, so a failover only
// moves the EIP addresses with the eip-add and eip-del commands of the gateway script.
//
// The controller is the arbiter. The active replica stays active while it is healthy, otherwise
// the oldest healthy replica takes over. Before a replacement receives any EIP,
// every former holder must release its addresses. An owner finalizer preserves the Pod UID
// across deletion and controller restarts until that release is confirmed.
//
// The roles only change under the role lock of the gateway (withNatGwRoleLock), which the EIP
// additions take as well: an EIP is added to the replica that is active at that time, and every
// reconcile makes sure the active replica holds all the EIPs and the others none.
//
// The role is recorded on the Pods (VpcNatGatewayActiveAnnotation) rather than in the gateway
// status: it lives and dies with the replica, and the status is rewritten as a whole by other
// handlers from a possibly stale cache. Demoted replicas keep a "false" role, which tells a later
// switch to ActiveActive that they lack the EIPs. The active replica is also given a deletion cost,
// so that a scale down or a rollout removes the standby replicas first.

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	set "k8s.io/apimachinery/pkg/util/sets"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
	"github.com/kubeovn/kube-ovn/pkg/ovs"
	"github.com/kubeovn/kube-ovn/pkg/ovsdb/ovnnb"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

// Roles of the replicas of an ActiveBackup gateway, see VpcNatGatewayActiveAnnotation.
const (
	natGwEipIntentAnnotation = "ovn.kubernetes.io/vpc_nat_gw_eip_intent"
	natGwConntrackHAModeEnv  = "CONNTRACK_HA_MODE"
	natGwRoleActive          = "true"
	natGwRoleStandby         = "false"
	natGwOwnerFinalizer      = "kubeovn.io/nat-gateway-eip-owner"
)

// isNatGwActivePod reports whether the Pod holds the EIPs of an ActiveBackup gateway.
func isNatGwActivePod(pod *corev1.Pod) bool {
	return pod.Annotations[util.VpcNatGatewayActiveAnnotation] == natGwRoleActive
}

// natGwPodHasRole reports whether the Pod was given a role by an ActiveBackup gateway.
func natGwPodHasRole(pod *corev1.Pod) bool {
	_, ok := pod.Annotations[util.VpcNatGatewayActiveAnnotation]
	return ok
}

func natGwPodHasActiveBackupState(pod *corev1.Pod) bool {
	return controllerutil.ContainsFinalizer(pod, natGwOwnerFinalizer) || natGwPodHasRole(pod) || pod.Annotations[util.VpcNatGatewayHAModeAnnotation] == string(kubeovnv1.VpcNatGatewayHAModeActiveBackup)
}

func natGwPodUsesActiveBackupConntrack(pod *corev1.Pod) bool {
	for _, container := range pod.Spec.Containers {
		if container.Name != "conntrackd" {
			continue
		}
		for _, env := range container.Env {
			if env.Name == natGwConntrackHAModeEnv && env.Value == string(kubeovnv1.VpcNatGatewayHAModeActiveBackup) {
				return true
			}
		}
	}
	return false
}

func natGwPodNeedsActiveActiveConntrackRollout(gw *kubeovnv1.VpcNatGateway, pod *corev1.Pod) bool {
	return util.IsNatGwConntrackSyncEnabled(gw) && !util.IsNatGwActiveBackup(gw) && natGwPodUsesActiveBackupConntrack(pod)
}

func natGwConntrackdUnavailable(pod *corev1.Pod) bool {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == "conntrackd" {
			return status.State.Waiting != nil || status.State.Terminated != nil
		}
	}
	return false
}

// natGwBFDPaths maps each monitored address family to its reachable next hops.
// A configured family has an entry even before its first session comes up.
type natGwBFDPaths map[string]set.Set[string]

// natGwPodHealthy reports whether a replica can carry the traffic: running, ready, initialized
// and, when bfdUp is not nil (BFD enabled), reachable on every address family monitored by the VPC BFD port.
func natGwPodHealthy(pod *corev1.Pod, bfdUp natGwBFDPaths) bool {
	if pod.Status.Phase != corev1.PodRunning || !podReady(pod) || pod.DeletionTimestamp != nil || natGwPodPendingInit(pod) || !natGwReplayReady(pod) {
		return false
	}
	if bfdUp == nil {
		return true
	}
	for _, up := range bfdUp {
		if !slices.ContainsFunc(pod.Status.PodIPs, func(ip corev1.PodIP) bool { return up.Has(ip.IP) }) {
			return false
		}
	}
	return len(bfdUp) != 0
}

func podReady(pod *corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

// electNatGwActivePod returns the replica that must carry the traffic, nil if none is healthy.
// The current active replica is kept while healthy so that a recovered replica does not take
// the traffic back; otherwise the oldest healthy replica, the most proven one, is elected.
func electNatGwActivePod(pods []*corev1.Pod, bfdUp natGwBFDPaths) *corev1.Pod {
	var elected *corev1.Pod
	for _, pod := range pods {
		if !natGwPodHealthy(pod, bfdUp) {
			continue
		}
		if elected == nil || natGwPodPreferred(pod, elected) {
			elected = pod
		}
	}
	return elected
}

// natGwPodPreferred reports whether pod is a better active replica than other.
func natGwPodPreferred(pod, other *corev1.Pod) bool {
	if isNatGwActivePod(pod) != isNatGwActivePod(other) {
		return isNatGwActivePod(pod)
	}
	if !pod.CreationTimestamp.Equal(&other.CreationTimestamp) {
		return pod.CreationTimestamp.Before(&other.CreationTimestamp)
	}
	return pod.Name < other.Name
}

// natGwActivePod returns the replica holding the EIPs, nil if none does.
func natGwActivePod(pods []*corev1.Pod) *corev1.Pod {
	for _, pod := range pods {
		if isNatGwActivePod(pod) && pod.DeletionTimestamp == nil {
			return pod
		}
	}
	return nil
}

// natGwActivePodName returns the name of the replica holding the EIPs, for the gateway status.
func natGwActivePodName(gw *kubeovnv1.VpcNatGateway, pods []*corev1.Pod) string {
	if pod := natGwActivePod(pods); pod != nil && util.IsNatGwActiveBackup(gw) {
		return pod.Name
	}
	return ""
}

// natGwBFDUpIPs returns the gateway addresses OVN sees up over BFD, nil when BFD is disabled.
func (c *Controller) natGwBFDUpIPs(gw *kubeovnv1.VpcNatGateway) (natGwBFDPaths, error) {
	if !gw.Spec.BFD.Enabled {
		return nil, nil
	}
	vpc, err := c.vpcsLister.Get(gw.Spec.Vpc)
	if err != nil {
		return nil, fmt.Errorf("failed to get VPC %s for BFD election of gateway %s: %w", gw.Spec.Vpc, gw.Name, err)
	}
	subnet, err := c.subnetsLister.Get(gw.Spec.Subnet)
	if err != nil {
		return nil, fmt.Errorf("read subnet %s for BFD election of gateway %s: %w", gw.Spec.Subnet, gw.Name, err)
	}
	subnet4, subnet6 := util.SplitStringIP(subnet.Spec.CIDRBlock)
	v4, v6 := util.SplitStringIP(vpc.Status.BFDPort.IP)
	up := natGwBFDPaths{}
	if v4 != "" && subnet4 != "" {
		up[kubeovnv1.ProtocolIPv4] = set.New[string]()
	}
	if v6 != "" && subnet6 != "" {
		up[kubeovnv1.ProtocolIPv6] = set.New[string]()
	}
	bfds, err := c.OVNNbClient.FindBFD(map[string]string{ovs.ExternalIDVpcNatGateway: gw.Name})
	if err != nil {
		return nil, fmt.Errorf("failed to list BFD sessions of nat gw %s: %w", gw.Name, err)
	}
	for _, bfd := range bfds {
		if family := up[util.CheckProtocol(bfd.DstIP)]; family != nil && bfd.LogicalPort == vpc.Status.BFDPort.Name && bfd.Status != nil && *bfd.Status == ovnnb.BFDStatusUp {
			family.Insert(bfd.DstIP)
		}
	}
	return up, nil
}

// natGwEipAddrs returns the addresses, with their prefix length, of the EIPs of the gateway
// in the format of the eip-add and eip-del commands.
func (c *Controller) natGwEipAddrs(gw *kubeovnv1.VpcNatGateway) (addrs, release []string, err error) {
	// Read inside the gateway role lock: the informer may still list a released EIP.
	eips, err := c.config.KubeOvnClient.KubeovnV1().IptablesEIPs().List(context.Background(), metav1.ListOptions{})
	if err != nil {
		return nil, nil, fmt.Errorf("failed to list eips: %w", err)
	}
	for i := range eips.Items {
		eip := &eips.Items[i]
		if eip.Spec.NatGwDp != gw.Name {
			continue
		}
		if eip.Status.IP == "" {
			continue
		}
		release = append(release, eip.Status.IP)
		if eip.DeletionTimestamp != nil {
			continue
		}
		subnet, err := c.subnetsLister.Get(util.GetExternalNetwork(eip.Spec.ExternalSubnet))
		if err != nil {
			return nil, nil, fmt.Errorf("resolve external subnet of EIP %s on gateway %s: %w", eip.Name, gw.Name, err)
		}
		v4Cidr, _ := util.SplitStringIP(subnet.Spec.CIDRBlock)
		addr, err := util.GetIPAddrWithMask(eip.Status.IP, v4Cidr)
		if err != nil {
			return nil, nil, fmt.Errorf("resolve address of EIP %s on gateway %s: %w", eip.Name, gw.Name, err)
		}
		addrs = append(addrs, addr)
	}
	return addrs, release, nil
}

// natGwActiveDeletionCost is the deletion cost of the active replica: higher than the default of
// the standby replicas, so the ReplicaSet deletes them first.
const natGwActiveDeletionCost = "100"

// setNatGwRole records the role of a replica: active, standby, or none once the gateway is back to
// ActiveActive. The given Pod is updated as well, so that the rest of the reconcile sees the role.
func (c *Controller) setNatGwRole(pod *corev1.Pod, role string) error {
	return c.updateNatGwOwner(pod, func(current *corev1.Pod) {
		if current.Annotations == nil {
			current.Annotations = map[string]string{}
		}
		if role == "" {
			delete(current.Annotations, util.VpcNatGatewayActiveAnnotation)
			delete(current.Annotations, util.VpcNatGatewayHAModeAnnotation)
		} else {
			current.Annotations[util.VpcNatGatewayActiveAnnotation] = role
		}
		if role == natGwRoleActive {
			controllerutil.AddFinalizer(current, natGwOwnerFinalizer)
			current.Annotations[corev1.PodDeletionCost] = natGwActiveDeletionCost
		} else {
			delete(current.Annotations, natGwEipIntentAnnotation)
			controllerutil.RemoveFinalizer(current, natGwOwnerFinalizer)
			delete(current.Annotations, corev1.PodDeletionCost)
		}
	})
}

func (c *Controller) updateNatGwOwner(pod *corev1.Pod, change func(*corev1.Pod)) error {
	client := c.config.KubeClient.CoreV1().Pods(pod.Namespace)
	current, err := client.Get(context.Background(), pod.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if current.UID != pod.UID {
		return fmt.Errorf("NAT gateway pod %s/%s changed UID from %s to %s", pod.Namespace, pod.Name, pod.UID, current.UID)
	}
	before := current.DeepCopy()
	change(current)
	updated, err := c.patchNatGwPodMetadata(before, current)
	if err != nil {
		return fmt.Errorf("update ownership of pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}
	pod.Annotations, pod.Finalizers = updated.Annotations, updated.Finalizers
	return nil
}

// UID and resourceVersion bind the patch to the observed instance and preserve
// other controllers' annotations and finalizers on concurrent changes.
func (c *Controller) patchNatGwPodMetadata(oldPod, newPod *corev1.Pod) (*corev1.Pod, error) {
	annotations := util.KVPatch{}
	for k := range oldPod.Annotations {
		if _, exists := newPod.Annotations[k]; !exists {
			annotations[k] = nil
		}
	}
	for k, value := range newPod.Annotations {
		if oldPod.Annotations[k] != value {
			annotations[k] = value
		}
	}
	metadata := map[string]any{"uid": oldPod.UID, "resourceVersion": oldPod.ResourceVersion, "annotations": annotations}
	if !slices.Equal(oldPod.Finalizers, newPod.Finalizers) {
		metadata["finalizers"] = newPod.Finalizers
	}
	data, err := json.Marshal(map[string]any{"metadata": metadata})
	if err != nil {
		return nil, err
	}
	return c.config.KubeClient.CoreV1().Pods(oldPod.Namespace).Patch(context.Background(), oldPod.Name, types.MergePatchType, data, metav1.PatchOptions{})
}

// withNatGwRoleLock runs fn under the role lock of the gateway, see natGwRoleKeyMutex.
func (c *Controller) withNatGwRoleLock(gwName string, fn func() error) error {
	c.natGwRoleKeyMutex.LockKey(gwName)
	defer func() { _ = c.natGwRoleKeyMutex.UnlockKey(gwName) }()
	return fn()
}

// reconcileNatGwActiveBackup elects the active replica of the gateway and moves the EIPs to it.
func (c *Controller) reconcileNatGwActiveBackup(gw *kubeovnv1.VpcNatGateway, pods []*corev1.Pod) (*corev1.Pod, error) {
	if !util.IsNatGwActiveBackup(gw) {
		return nil, c.restoreNatGwActiveActive(gw, pods)
	}

	for _, pod := range pods {
		if isNatGwActivePod(pod) && !controllerutil.ContainsFinalizer(pod, natGwOwnerFinalizer) {
			if err := c.updateNatGwOwner(pod, func(current *corev1.Pod) {
				controllerutil.AddFinalizer(current, natGwOwnerFinalizer)
			}); err != nil {
				return nil, err
			}
		}
	}
	bfdUp, err := c.natGwBFDUpIPs(gw)
	if err != nil {
		return nil, err
	}
	for _, pod := range pods {
		if pod.Status.Phase == corev1.PodRunning && pod.DeletionTimestamp == nil && !natGwReplayReady(pod) && c.initVpcNatGatewayQueue != nil {
			c.initVpcNatGatewayQueue.Add(gw.Name)
			break
		}
	}
	active := electNatGwActivePod(pods, bfdUp)
	addrs, release, err := c.natGwEipAddrs(gw)
	if err != nil {
		return nil, err
	}
	for _, pod := range pods {
		if pod == active || (active == nil && pod.DeletionTimestamp == nil) {
			continue
		}
		if err := c.releaseNatGwOwner(pod, release); err != nil {
			return nil, err
		}
	}
	if active == nil {
		return nil, nil
	}
	// Persist ownership intent before exec. Even if the controller crashes between
	// eip-add and publishing the role, the next election must revoke this UID first.
	if !controllerutil.ContainsFinalizer(active, natGwOwnerFinalizer) {
		if err := c.updateNatGwOwner(active, func(p *corev1.Pod) {
			controllerutil.AddFinalizer(p, natGwOwnerFinalizer)
		}); err != nil {
			return nil, err
		}
	}
	if err := c.transitionNatGwConntrack(active, "promote"); err != nil {
		return nil, err
	}
	if len(addrs) != 0 {
		if err = c.execNatGwRules(active, natGwEipAdd, addrs); err != nil {
			return nil, fmt.Errorf("failed to move eips of nat gw %s to pod %s: %w", gw.Name, active.Name, err)
		}
	}
	if isNatGwActivePod(active) {
		return active, nil
	}
	if err = c.setNatGwRole(active, natGwRoleActive); err != nil {
		return nil, err
	}
	klog.Infof("pod %s is the active instance of VpcNatGateway %s", active.Name, gw.Name)
	return active, nil
}

// A deleting Pod can still own its network namespace on a partitioned node.
func (c *Controller) releaseNatGwOwner(pod *corev1.Pod, addrs []string) error {
	if !controllerutil.ContainsFinalizer(pod, natGwOwnerFinalizer) && !isNatGwActivePod(pod) &&
		(natGwPodHasRole(pod) || natGwPodPendingInit(pod)) {
		return nil
	}
	addrs = append(slices.Clone(addrs), strings.Fields(pod.Annotations[natGwEipIntentAnnotation])...)
	if len(addrs) != 0 && !natGwSandboxStopped(pod) {
		if err := c.execNatGwRules(pod, "eip-release", addrs); err != nil {
			return fmt.Errorf("release EIPs from NAT gateway pod %s/%s (%s): %w", pod.Namespace, pod.Name, pod.UID, err)
		}
	}
	if pod.DeletionTimestamp == nil && (isNatGwActivePod(pod) || controllerutil.ContainsFinalizer(pod, natGwOwnerFinalizer)) {
		if err := c.transitionNatGwConntrack(pod, "demote"); err != nil {
			return err
		}
	}
	return c.setNatGwRole(pod, natGwRoleStandby)
}

// Check the running Pod's configuration: older replicas still inject peer state directly
// while the StatefulSet rolls out, and do not have an external cache to commit.
func (c *Controller) transitionNatGwConntrack(pod *corev1.Pod, action string) error {
	for _, container := range pod.Spec.Containers {
		if container.Name != "conntrackd" || !natGwPodUsesActiveBackupConntrack(pod) {
			continue
		}
		var stderr string
		var err error
		if c.execNatGwConntrack != nil {
			err = c.execNatGwConntrack(pod, action)
		} else {
			_, stderr, err = util.ExecuteCommandInContainer(c.config.KubeClient, c.config.KubeRestConfig,
				pod.Namespace, pod.Name, container.Name, "bash", "/kube-ovn/start-conntrackd.sh", action)
		}
		if err != nil {
			if action == "demote" && natGwConntrackdUnavailable(pod) {
				klog.Errorf("Failed to %s conntrack state on NAT gateway Pod %s/%s (%s), conntrackd is unavailable after EIP release: %v: %s",
					action, pod.Namespace, pod.Name, pod.UID, err, stderr)
				return nil
			}
			klog.Errorf("Failed to %s conntrack state on NAT gateway Pod %s/%s (%s): %v: %s", action, pod.Namespace, pod.Name, pod.UID, err, stderr)
			return err
		}
	}
	return nil
}

func natGwSandboxStopped(pod *corev1.Pod) bool {
	if pod.DeletionTimestamp == nil || (pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed) {
		return false
	}
	// The kubelet sets this condition false after tearing down the sandbox.
	return slices.ContainsFunc(pod.Status.Conditions, func(condition corev1.PodCondition) bool {
		return condition.Type == corev1.PodReadyToStartContainers && condition.Status == corev1.ConditionFalse
	})
}

// restoreNatGwActiveActive gives the EIPs back to every replica once a gateway leaves
// ActiveBackup mode, then clears the roles. Any role left on a replica means that the gateway
// was in ActiveBackup mode and that some replica may lack the EIPs.
func (c *Controller) restoreNatGwActiveActive(gw *kubeovnv1.VpcNatGateway, pods []*corev1.Pod) error {
	if !slices.ContainsFunc(pods, natGwPodHasActiveBackupState) {
		return nil
	}
	addrs, release, err := c.natGwEipAddrs(gw)
	if err != nil {
		return err
	}
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil {
			if controllerutil.ContainsFinalizer(pod, natGwOwnerFinalizer) {
				if err := c.releaseNatGwOwner(pod, release); err != nil {
					return err
				}
			}
			continue
		}
		if natGwPodPendingInit(pod) {
			continue
		}
		if natGwPodNeedsActiveActiveConntrackRollout(gw, pod) {
			if isNatGwActivePod(pod) || controllerutil.ContainsFinalizer(pod, natGwOwnerFinalizer) {
				if err := c.releaseNatGwOwner(pod, release); err != nil {
					return err
				}
			}
			continue
		}
		if len(addrs) != 0 {
			if err = c.execNatGwRules(pod, natGwEipAdd, addrs); err != nil {
				return fmt.Errorf("failed to restore eips of nat gw %s in pod %s: %w", gw.Name, pod.Name, err)
			}
		}
		if natGwPodHasActiveBackupState(pod) {
			if err = c.setNatGwRole(pod, ""); err != nil {
				return err
			}
		}
	}
	return nil
}
