package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	nadv1 "github.com/k8snetworkplumbingwg/network-attachment-definition-client/pkg/apis/k8s.cni.cncf.io/v1"
	nadutils "github.com/k8snetworkplumbingwg/network-attachment-definition-client/pkg/utils"
	"github.com/scylladb/go-set/strset"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	kubevirtv1 "kubevirt.io/api/core/v1"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
	"github.com/kubeovn/kube-ovn/pkg/ipam"
	"github.com/kubeovn/kube-ovn/pkg/ovs"
	"github.com/kubeovn/kube-ovn/pkg/ovsdb/ovnnb"
	portmgr "github.com/kubeovn/kube-ovn/pkg/port"
	"github.com/kubeovn/kube-ovn/pkg/request"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

type NamedPort struct {
	mutex sync.RWMutex
	// first key is namespace, second key is portName
	namedPortMap map[string]map[string]*util.NamedPortInfo
}

func NewNamedPort() *NamedPort {
	return &NamedPort{
		mutex:        sync.RWMutex{},
		namedPortMap: map[string]map[string]*util.NamedPortInfo{},
	}
}

func (n *NamedPort) AddNamedPortByPod(pod *v1.Pod) {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	ns := pod.Namespace
	podName := pod.Name

	restartableInitContainers := make([]v1.Container, 0, len(pod.Spec.InitContainers))
	for _, ctr := range pod.Spec.InitContainers {
		if ctr.RestartPolicy != nil && *ctr.RestartPolicy == v1.ContainerRestartPolicyAlways {
			restartableInitContainers = append(restartableInitContainers, ctr)
		}
	}

	containers := slices.Concat(restartableInitContainers, pod.Spec.Containers)
	if len(containers) == 0 {
		return
	}

	for _, container := range containers {
		if len(container.Ports) == 0 {
			continue
		}

		for _, port := range container.Ports {
			if port.Name == "" || port.ContainerPort == 0 {
				continue
			}

			if _, ok := n.namedPortMap[ns]; ok {
				if _, ok := n.namedPortMap[ns][port.Name]; ok {
					if n.namedPortMap[ns][port.Name].PortID == port.ContainerPort {
						n.namedPortMap[ns][port.Name].Pods.Add(podName)
					} else {
						klog.Warningf("named port %s has already be defined with portID %d",
							port.Name, n.namedPortMap[ns][port.Name].PortID)
					}
					continue
				}
			} else {
				n.namedPortMap[ns] = make(map[string]*util.NamedPortInfo)
			}
			n.namedPortMap[ns][port.Name] = &util.NamedPortInfo{
				PortID: port.ContainerPort,
				Pods:   strset.New(podName),
			}
		}
	}
}

func (n *NamedPort) DeleteNamedPortByPod(pod *v1.Pod) {
	n.mutex.Lock()
	defer n.mutex.Unlock()

	ns := pod.Namespace
	podName := pod.Name

	restartableInitContainers := make([]v1.Container, 0, len(pod.Spec.InitContainers))
	for _, ctr := range pod.Spec.InitContainers {
		if ctr.RestartPolicy != nil && *ctr.RestartPolicy == v1.ContainerRestartPolicyAlways {
			restartableInitContainers = append(restartableInitContainers, ctr)
		}
	}

	containers := slices.Concat(restartableInitContainers, pod.Spec.Containers)
	if len(containers) == 0 {
		return
	}

	for _, container := range containers {
		if len(container.Ports) == 0 {
			continue
		}

		for _, port := range container.Ports {
			if port.Name == "" {
				continue
			}

			if _, ok := n.namedPortMap[ns]; !ok {
				continue
			}

			if _, ok := n.namedPortMap[ns][port.Name]; !ok {
				continue
			}

			if !n.namedPortMap[ns][port.Name].Pods.Has(podName) {
				continue
			}

			n.namedPortMap[ns][port.Name].Pods.Remove(podName)
			if n.namedPortMap[ns][port.Name].Pods.Size() == 0 {
				delete(n.namedPortMap[ns], port.Name)
				if len(n.namedPortMap[ns]) == 0 {
					delete(n.namedPortMap, ns)
				}
			}
		}
	}
}

func (n *NamedPort) GetNamedPortByNs(namespace string) map[string]*util.NamedPortInfo {
	n.mutex.RLock()
	defer n.mutex.RUnlock()

	if result, ok := n.namedPortMap[namespace]; ok {
		klog.V(3).Infof("namespace %s has %d named ports", namespace, len(result))
		return maps.Clone(result)
	}
	return nil
}

func isPodAlive(p *v1.Pod) bool {
	if !p.DeletionTimestamp.IsZero() && p.DeletionGracePeriodSeconds != nil {
		now := time.Now()
		deletionTime := p.DeletionTimestamp.Time
		gracePeriod := time.Duration(*p.DeletionGracePeriodSeconds) * time.Second
		if now.After(deletionTime.Add(gracePeriod)) {
			return false
		}
	}
	return isPodStatusPhaseAlive(p)
}

func isPodStatusPhaseAlive(p *v1.Pod) bool {
	if p.Status.Phase == v1.PodSucceeded && p.Spec.RestartPolicy != v1.RestartPolicyAlways {
		return false
	}

	if p.Status.Phase == v1.PodFailed && p.Spec.RestartPolicy == v1.RestartPolicyNever {
		return false
	}

	if p.Status.Phase == v1.PodFailed && p.Status.Reason == "Evicted" {
		return false
	}
	return true
}

func (c *Controller) enqueueAddPod(obj any) {
	p := obj.(*v1.Pod)
	if p.Spec.HostNetwork {
		return
	}

	// Pod might be targeted by manual endpoints and we need to recompute its port mappings
	c.enqueueStaticEndpointUpdateInNamespace(p.Namespace)

	// TODO: we need to find a way to reduce duplicated np added to the queue
	if c.config.EnableNP {
		c.namedPort.AddNamedPortByPod(p)
		if p.Status.PodIP != "" {
			for _, np := range c.podMatchNetworkPolicies(p) {
				klog.V(3).Infof("enqueue update network policy %s", np)
				c.updateNpQueue.Add(np)
			}
		}
	}

	key := cache.MetaObjectToName(p).String()
	if !isPodAlive(p) {
		isStateful, statefulSetName, statefulSetUID := isStatefulSetPod(p)
		isVMPod, vmName := isVMPod(p)
		if isStateful || (isVMPod && c.config.EnableKeepVMIP) {
			if isStateful && isStatefulSetPodToDel(c.config.KubeClient, p, statefulSetName, statefulSetUID) {
				klog.V(3).Infof("enqueue delete pod %s", key)
				c.deletingPodObjMap.Store(key, p)
				c.deletePodQueue.Add(key)
			}
			if isVMPod && c.isVMToDel(p, vmName) {
				klog.V(3).Infof("enqueue delete pod %s", key)
				c.deletingPodObjMap.Store(key, p)
				c.deletePodQueue.Add(key)
			}
		} else {
			klog.V(3).Infof("enqueue delete pod %s", key)
			c.deletingPodObjMap.Store(key, p)
			c.deletePodQueue.Add(key)
		}
		return
	}

	need, err := c.podNeedSync(p)
	if err != nil {
		klog.Errorf("invalid pod net: %v", err)
		return
	}
	if need {
		klog.Infof("enqueue add pod %s", key)
		c.addOrUpdatePodQueue.Add(key)
	}

	if err = c.handlePodEventForVpcEgressGateway(p); err != nil {
		klog.Errorf("failed to handle pod event for vpc egress gateway: %v", err)
	}
}

func (c *Controller) enqueueDeletePod(obj any) {
	var p *v1.Pod
	switch t := obj.(type) {
	case *v1.Pod:
		p = t
	case cache.DeletedFinalStateUnknown:
		pod, ok := t.Obj.(*v1.Pod)
		if !ok {
			klog.Warningf("unexpected object type: %T", t.Obj)
			return
		}
		p = pod
	default:
		klog.Warningf("unexpected type: %T", obj)
		return
	}

	if p.Spec.HostNetwork {
		return
	}

	// Pod might be targeted by manual endpoints and we need to recompute its port mappings
	c.enqueueStaticEndpointUpdateInNamespace(p.Namespace)

	if c.config.EnableNP {
		c.namedPort.DeleteNamedPortByPod(p)
		for _, np := range c.podMatchNetworkPolicies(p) {
			c.updateNpQueue.Add(np)
		}
	}

	if c.config.EnableANP {
		podNs, _ := c.namespacesLister.Get(p.Namespace)
		c.updateAnpsByLabelsMatch(podNs.Labels, p.Labels)
		c.updateCnpsByLabelsMatch(podNs.Labels, p.Labels)
	}

	key := cache.MetaObjectToName(p).String()
	klog.Infof("enqueue delete pod %s", key)
	c.deletingPodObjMap.Store(key, p)
	c.deletePodQueue.Add(key)
}

func (c *Controller) enqueueUpdatePod(oldObj, newObj any) {
	oldPod := oldObj.(*v1.Pod)
	newPod := newObj.(*v1.Pod)
	if newPod.Labels[util.VpcNatGatewayLabel] == "true" && (podReady(oldPod) != podReady(newPod) || natGwReplayReady(oldPod) != natGwReplayReady(newPod) || natGwSandboxStopped(oldPod) != natGwSandboxStopped(newPod) || !oldPod.DeletionTimestamp.Equal(newPod.DeletionTimestamp) || oldPod.Annotations[util.VpcNatGatewayInitAnnotation] != newPod.Annotations[util.VpcNatGatewayInitAnnotation]) {
		c.enqueueAddOrUpdateVpcNatGwByName(newPod.Labels[util.VpcNatGatewayNameLabel], "pod-readiness")
	}
	c.enqueueVMIMigrationForBoundLauncher(oldPod, newPod)

	// Pod might be targeted by manual endpoints and we need to recompute its port mappings
	c.enqueueStaticEndpointUpdateInNamespace(oldPod.Namespace)

	if oldPod.Annotations[util.AAPsAnnotation] != "" || newPod.Annotations[util.AAPsAnnotation] != "" {
		oldAAPs := strings.Split(oldPod.Annotations[util.AAPsAnnotation], ",")
		newAAPs := strings.Split(newPod.Annotations[util.AAPsAnnotation], ",")
		var vipNames []string
		for _, vipName := range oldAAPs {
			vipNames = append(vipNames, strings.TrimSpace(vipName))
		}
		for _, vipName := range newAAPs {
			vipName = strings.TrimSpace(vipName)
			if !slices.Contains(vipNames, vipName) {
				vipNames = append(vipNames, vipName)
			}
		}
		for _, vipName := range vipNames {
			if vip, err := c.virtualIpsLister.Get(vipName); err == nil {
				if vip.Spec.Namespace != newPod.Namespace {
					continue
				}
				klog.Infof("enqueue update virtual parents for %s", vipName)
				c.updateVirtualParentsQueue.Add(vipName)
			}
		}
	}

	if newPod.Spec.HostNetwork || oldPod.ResourceVersion == newPod.ResourceVersion {
		return
	}
	// EndpointSlice is the only backend event source for share-DNAT Services.

	podNets, err := c.getPodKubeovnNets(newPod)
	if err != nil {
		klog.Errorf("failed to get newPod nets %v", err)
		return
	}

	key := cache.MetaObjectToName(newPod).String()
	if c.config.EnableNP {
		c.namedPort.AddNamedPortByPod(newPod)
		newNp := c.podMatchNetworkPolicies(newPod)
		if !maps.Equal(oldPod.Labels, newPod.Labels) {
			oldNp := c.podMatchNetworkPolicies(oldPod)
			for _, np := range util.DiffStringSlice(oldNp, newNp) {
				c.updateNpQueue.Add(np)
			}
		}

		for _, podNet := range podNets {
			oldAllocated := oldPod.Annotations[fmt.Sprintf(util.AllocatedAnnotationTemplate, podNet.ProviderName)]
			newAllocated := newPod.Annotations[fmt.Sprintf(util.AllocatedAnnotationTemplate, podNet.ProviderName)]
			if oldAllocated != newAllocated {
				for _, np := range newNp {
					klog.V(3).Infof("enqueue update network policy %s for pod %s", np, key)
					c.updateNpQueue.Add(np)
				}
				break
			}
		}
	}

	if c.config.EnableANP {
		podNs, _ := c.namespacesLister.Get(newPod.Namespace)
		if !maps.Equal(oldPod.Labels, newPod.Labels) {
			c.updateAnpsByLabelsMatch(podNs.Labels, newPod.Labels)
			c.updateCnpsByLabelsMatch(podNs.Labels, newPod.Labels)
		}

		for _, podNet := range podNets {
			oldAllocated := oldPod.Annotations[fmt.Sprintf(util.AllocatedAnnotationTemplate, podNet.ProviderName)]
			newAllocated := newPod.Annotations[fmt.Sprintf(util.AllocatedAnnotationTemplate, podNet.ProviderName)]
			if oldAllocated != newAllocated {
				c.updateAnpsByLabelsMatch(podNs.Labels, newPod.Labels)
				c.updateCnpsByLabelsMatch(podNs.Labels, newPod.Labels)
				break
			}
		}
	}

	isStateful, statefulSetName, statefulSetUID := isStatefulSetPod(newPod)
	isVMPod, vmName := isVMPod(newPod)
	if !isPodStatusPhaseAlive(newPod) && !isStateful && !isVMPod {
		klog.V(3).Infof("enqueue delete pod %s", key)
		c.deletingPodObjMap.Store(key, newPod)
		c.deletePodQueue.Add(key)
		return
	}

	// enqueue delay
	var delay time.Duration
	if newPod.Spec.TerminationGracePeriodSeconds != nil {
		if !newPod.DeletionTimestamp.IsZero() {
			delay = time.Until(newPod.DeletionTimestamp.Add(time.Duration(*newPod.Spec.TerminationGracePeriodSeconds) * time.Second))
		} else {
			delay = time.Duration(*newPod.Spec.TerminationGracePeriodSeconds) * time.Second
		}
	}

	if !newPod.DeletionTimestamp.IsZero() && !isStateful && !isVMPod {
		go func() {
			// In case node get lost and pod can not be deleted,
			// the ip address will not be recycled
			klog.V(3).Infof("enqueue delete pod %s after %v", key, delay)
			c.deletingPodObjMap.Store(key, newPod)
			c.deletePodQueue.AddAfter(key, delay)
		}()
		return
	}

	if err = c.handlePodEventForVpcEgressGateway(newPod); err != nil {
		klog.Errorf("failed to handle pod event for vpc egress gateway: %v", err)
	}

	// do not delete statefulset pod unless ownerReferences is deleted
	if isStateful && isStatefulSetPodToDel(c.config.KubeClient, newPod, statefulSetName, statefulSetUID) {
		go func() {
			klog.V(3).Infof("enqueue delete pod %s after %v", key, delay)
			c.deletingPodObjMap.Store(key, newPod)
			c.deletePodQueue.AddAfter(key, delay)
		}()
		return
	}
	if isVMPod && c.isVMToDel(newPod, vmName) {
		go func() {
			klog.V(3).Infof("enqueue delete pod %s after %v", key, delay)
			c.deletingPodObjMap.Store(key, newPod)
			c.deletePodQueue.AddAfter(key, delay)
		}()
		return
	}
	klog.Infof("enqueue update pod %s", key)
	c.addOrUpdatePodQueue.Add(key)

	// security policy changed
	for _, podNet := range podNets {
		oldSecurity := oldPod.Annotations[fmt.Sprintf(util.PortSecurityAnnotationTemplate, podNet.ProviderName)]
		newSecurity := newPod.Annotations[fmt.Sprintf(util.PortSecurityAnnotationTemplate, podNet.ProviderName)]
		oldSg := oldPod.Annotations[fmt.Sprintf(util.SecurityGroupAnnotationTemplate, podNet.ProviderName)]
		newSg := newPod.Annotations[fmt.Sprintf(util.SecurityGroupAnnotationTemplate, podNet.ProviderName)]
		oldVips := oldPod.Annotations[fmt.Sprintf(util.PortVipAnnotationTemplate, podNet.ProviderName)]
		newVips := newPod.Annotations[fmt.Sprintf(util.PortVipAnnotationTemplate, podNet.ProviderName)]
		oldAAPs := oldPod.Annotations[util.AAPsAnnotation]
		newAAPs := newPod.Annotations[util.AAPsAnnotation]
		if oldSecurity != newSecurity || oldSg != newSg || oldVips != newVips || oldAAPs != newAAPs {
			c.updatePodSecurityQueue.Add(key)
			break
		}
	}
}

func (c *Controller) getPodKubeovnNets(pod *v1.Pod) ([]*kubeovnNet, error) {
	podNets, err := c.getPodKubeovnNetsBase(pod)
	if err != nil {
		return nil, err
	}
	if !c.config.EnablePort || !ovs.PodHasPortReference(pod.Annotations) {
		return podNets, nil
	}
	for _, podNet := range podNets {
		portName := pod.Annotations[fmt.Sprintf(util.PortAnnotationTemplate, podNet.ProviderName)]
		if pod.Annotations[fmt.Sprintf(util.AllocatedAnnotationTemplate, podNet.ProviderName)] == "true" {
			// Once allocated, the resolved LSP name is authoritative and keeps a
			// later annotation edit from moving a live pod to another Port.
			if lspName := pod.Annotations[fmt.Sprintf(util.LSPNameAnnotationTemplate, podNet.ProviderName)]; lspName != "" {
				portName = lspName
			} else if portName != "" && !c.portBoundToPod(portName, pod, podNet.ProviderName) {
				// Non-OVN ports do not have an LSP annotation. Confirm the
				// selection through the binding so a direct pod that merely
				// gained a port annotation is not converted in place.
				portName = ""
			}
		}
		if portName == "" {
			continue
		}
		if podNet.DisableIPAM {
			return nil, fmt.Errorf("pod %s/%s provider %s selects port %s with disableIPAM", pod.Namespace, pod.Name, podNet.ProviderName, portName)
		}
		podNet.PortName = portName
	}
	return podNets, nil
}

func (c *Controller) portBoundToPod(portName string, pod *v1.Pod, provider string) bool {
	if portName == "" || pod == nil || c.portsLister == nil {
		return false
	}
	port, err := c.portsLister.Get(portName)
	if err != nil {
		return false
	}
	return portBoundPodMatches(port.Status.BoundPod, pod, provider)
}

func (c *Controller) getPodKubeovnNetsBase(pod *v1.Pod) ([]*kubeovnNet, error) {
	attachmentNets, err := c.getPodAttachmentNet(pod)
	if err != nil {
		klog.Error(err)
		return nil, err
	}

	podNets := attachmentNets
	// When Kube-OVN is run as non-primary CNI, we do not add default network configuration to pod.
	// We only add network attachment defined by the user to pod.
	if c.config.EnableNonPrimaryCNI {
		return podNets, nil
	}

	// A default-network Port selection must not depend on a default subnet or
	// free addresses being available. After allocation, load the subnet that
	// was recorded on the pod so routing, policy and inspection see it.
	defaultPortSelected := c.config.EnablePort && pod.Annotations[util.PortAnnotation] != "" && pod.Annotations[util.DefaultNetworkAnnotation] == ""
	var defaultSubnet *kubeovnv1.Subnet
	if defaultPortSelected {
		if pod.Annotations[util.AllocatedAnnotation] == "true" {
			if lsName := pod.Annotations[util.LogicalSwitchAnnotation]; lsName != "" {
				defaultSubnet, err = c.subnetsLister.Get(lsName)
				if err != nil {
					klog.Errorf("failed to get subnet %s: %v", lsName, err)
					return nil, err
				}
			}
		}
	} else {
		defaultSubnet, err = c.getPodDefaultSubnet(pod)
		if err != nil {
			klog.Error(err)
			return nil, err
		}
	}

	// pod annotation default subnet not found
	if defaultSubnet == nil {
		if defaultPortSelected {
			return append(attachmentNets, &kubeovnNet{
				Type:         providerTypeOriginal,
				ProviderName: util.OvnProvider,
				IsDefault:    true,
			}), nil
		}
		klog.Errorf("pod %s/%s has no default subnet, skip adding default network", pod.Namespace, pod.Name)
		return attachmentNets, nil
	}

	if _, hasOtherDefaultNet := pod.Annotations[util.DefaultNetworkAnnotation]; !hasOtherDefaultNet {
		podNets = append(attachmentNets, &kubeovnNet{
			Type:         providerTypeOriginal,
			ProviderName: util.OvnProvider,
			Subnet:       defaultSubnet,
			IsDefault:    true,
		})
	}

	return podNets, nil
}

func (c *Controller) handleAddOrUpdatePod(key string) (err error) {
	now := time.Now()
	klog.Infof("handle add/update pod %s", key)

	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("invalid resource key: %s", key))
		return nil
	}

	c.podKeyMutex.LockKey(key)
	defer func() {
		_ = c.podKeyMutex.UnlockKey(key)
		last := time.Since(now)
		klog.Infof("take %d ms to handle add or update pod %s", last.Milliseconds(), key)
	}()

	pod, err := c.podsLister.Pods(namespace).Get(name)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Error(err)
		return err
	}

	if err := util.ValidatePodNetwork(pod.Annotations); err != nil {
		klog.Errorf("validate pod %s/%s failed: %v", namespace, name, err)
		c.recorder.Eventf(pod, v1.EventTypeWarning, "ValidatePodNetworkFailed", err.Error())
		return err
	}

	podNets, err := c.getPodKubeovnNets(pod)
	if err != nil {
		klog.Errorf("failed to get pod nets %v", err)
		return err
	}

	// check and do hotnoplug nic
	if pod, err = c.syncKubeOvnNet(pod, podNets); err != nil {
		klog.Errorf("failed to sync pod nets %v", err)
		return err
	}
	if pod == nil {
		// pod has been deleted
		return nil
	}
	needAllocatePodNets := needAllocateSubnets(pod, podNets)
	if len(needAllocatePodNets) != 0 {
		if pod, err = c.reconcileAllocateSubnets(pod, needAllocatePodNets); err != nil {
			klog.Error(err)
			return err
		}
		if pod == nil {
			// pod has been deleted
			return nil
		}
	}

	isVpcNatGw, vpcGwName := c.checkIsPodVpcNatGw(pod)
	if isVpcNatGw {
		c.enqueueAddOrUpdateVpcNatGwByName(vpcGwName, "natgw-pod-update")
		// A gateway pod that already owns its addresses keeps this fast path, so it never reaches
		// reconcileAllocateSubnets, the only other place that queues the init. Queue it here as well
		// for a running pod that has not been initialized yet: a terminating pod only keeps its
		// annotation until its replacement raises its own event, and a pod that is not running yet
		// would only make the init handler sleep and fail - its transition to Running re-enters this
		// handler.
		if c.initVpcNatGatewayQueue != nil && pod.DeletionTimestamp.IsZero() && pod.Status.Phase == v1.PodRunning {
			if _, hasInit := pod.Annotations[util.VpcNatGatewayInitAnnotation]; !hasInit {
				klog.Infof("init vpc nat gateway pod %s/%s with name %s", pod.Namespace, pod.Name, vpcGwName)
				c.initVpcNatGatewayQueue.Add(vpcGwName)
			}
		}
		if needRestartNatGatewayPod(pod) {
			klog.Infof("restarting vpc nat gateway %s", vpcGwName)
			c.addOrUpdateVpcNatGatewayQueue.Add(vpcGwName)
		}
	}

	// check if route subnet is need.
	return c.reconcileRouteSubnets(pod, needRouteSubnets(pod, podNets))
}

// Guarantee: must-have tunnel_key.
//
// Every non-hostNetwork pod on a non-vlan OVN VPC subnet carries a valid
// "ovn.kubernetes.io/tunnel_key" annotation equal to its VPC's logical router
// tunnel key (Vpc.Status.TunnelKey) by the time its network is configured
// (CNI ADD); Cilium (native-vpc mode) keys pod identities by it, so a missing
// annotation would make the pod fall back to the non-VPC scheme and collide
// with overlapping VPC subnets. The key is per VPC, not per subnet, so pods in
// different subnets of one VPC share one identity scope. The two flows upholding this (the
// allocation gate + atomic patch for new pods, and the startup backfill via
// repairTunnelKeyQueue for legacy pods) plus the upgrade sequence and known
// gaps are documented in docs/tunnel-key-annotation-guarantee.md.

// podProvidersNeedingTunnelKeyRepair returns allocated providers whose pod
// annotation does not match the subnet policy: non-vlan OVN VPC subnets need
// the exact valid key from their VPC status, while every other subnet type
// needs no key. The predicate is shared by repairPodTunnelKeyOnStartup and
// handleRepairTunnelKey so detection and reconciliation cannot drift apart.
func (c *Controller) podProvidersNeedingTunnelKeyRepair(pod *v1.Pod) []string {
	var providers []string
	for annotKey, v := range pod.Annotations {
		if v != "true" || !strings.HasSuffix(annotKey, util.AllocatedAnnotationSuffix) {
			continue
		}
		provider := strings.TrimSuffix(annotKey, util.AllocatedAnnotationSuffix)
		tunnelKeyAnnotation := fmt.Sprintf(util.TunnelKeyAnnotationTemplate, provider)
		_, hasTunnelKey := pod.Annotations[tunnelKeyAnnotation]
		lsName := pod.Annotations[fmt.Sprintf(util.LogicalSwitchAnnotationTemplate, provider)]
		if lsName == "" {
			if hasTunnelKey {
				providers = append(providers, provider)
			}
			continue
		}

		subnet, err := c.subnetsLister.Get(lsName)
		if err != nil {
			// Keep unresolved subnets in the result so the handler records the
			// anomaly. It re-reads the lister while holding podKeyMutex.
			providers = append(providers, provider)
			continue
		}
		if !util.IsOvnVpcSubnet(subnet) {
			if hasTunnelKey {
				providers = append(providers, provider)
			}
			continue
		}
		if !util.IsTunnelKeyAnnotationValidForSubnet(pod.Annotations, provider, subnet, c.vpcTunnelKey(subnet)) {
			providers = append(providers, provider)
		}
	}
	return providers
}

// repairPodTunnelKeyOnStartup synchronously repairs the providers selected by
// InitIPAM. Only repairs that need a future subnet sync or hit a transient
// error are deferred to repairTunnelKeyQueue.
func (c *Controller) repairPodTunnelKeyOnStartup(pod *v1.Pod, providers []string) {
	key := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
	// This is a startup fallback, never the normal allocation path. Keep the
	// warning visible so operators know this cluster contained legacy/stale
	// tunnel_key data. Cilium adopts a backfilled (previously missing) key on
	// restart; running endpoints follow a changed key, while Cilium before
	// qiniu/cilium#70 adopts it only when the pod is recreated.
	klog.Warningf("detected pod %s with inconsistent tunnel_key annotations for providers %v; attempting synchronous startup repair; after the backfill restart Cilium for a missing key; running Cilium endpoints follow a changed key (recreate the pod if Cilium predates qiniu/cilium#70)", key, providers)
	if err := c.handleRepairTunnelKey(key); err != nil {
		// InitIPAM runs before subnet/repair workers. Deferral is necessary only
		// when those workers must first produce the key or retry a transient
		// error; blocking here would prevent them from starting.
		klog.Warningf("synchronous startup tunnel_key repair for pod %s is not complete: %v; deferring to the rate-limited repair queue", key, err)
		c.repairTunnelKeyQueue.Add(key)
	}
}

// handleRepairTunnelKey reconciles per-provider tunnel_key (VNI) annotations:
// non-vlan OVN VPC subnets get their VPC's valid key, while every other subnet type
// has a stale key removed. Cilium (native-vpc mode) keys VPC pod identities by
// this annotation, so a missing or stale annotation selects the wrong scheme.
//
// The handler is first called synchronously by InitIPAM. If it cannot finish,
// repairTunnelKeyQueue retries it after workers start. It is idempotent:
// providers already matching their subnet policy are untouched;
// invalid VPC subnet status is never written and instead triggers a retry.
//
// Reconciliation is multi-NIC aware and driven by allocated + logical_switch
// annotations. The subnet is never guessed from namespace/default fallbacks.
// Progress is not all-or-nothing: ready providers are patched in one call even
// when another VPC provider's key is not ready (the error requeues the rest).
func (c *Controller) handleRepairTunnelKey(key string) error {
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("invalid resource key: %s", key))
		return nil
	}

	// Serialize with the pod reconcile path (handleAddOrUpdatePod) so a repair
	// cannot race a release/re-allocation on the same pod.
	c.podKeyMutex.LockKey(key)
	defer func() { _ = c.podKeyMutex.UnlockKey(key) }()

	pod, err := c.podsLister.Pods(namespace).Get(name)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Errorf("failed to get pod %s/%s: %v", namespace, name, err)
		return err
	}
	if pod.Spec.HostNetwork {
		return nil
	}
	if !pod.DeletionTimestamp.IsZero() {
		// The pod is being deleted: patching it is wasted work and would
		// contend with the deletion/gc path.
		return nil
	}

	patch := util.KVPatch{}
	keyNotReady := false
	for _, provider := range c.podProvidersNeedingTunnelKeyRepair(pod) {
		tunnelKeyAnnot := fmt.Sprintf(util.TunnelKeyAnnotationTemplate, provider)
		lsName := pod.Annotations[fmt.Sprintf(util.LogicalSwitchAnnotationTemplate, provider)]
		if lsName == "" {
			patch[tunnelKeyAnnot] = nil
			continue
		}
		subnet, err := c.subnetsLister.Get(lsName)
		if err != nil {
			if k8serrors.IsNotFound(err) {
				// The only real anomaly: the pod is allocated on a subnet that
				// no longer exists, so it cannot be repaired.
				metricPodTunnelKeySkipped.Inc()
				klog.Warningf("pod %s/%s provider %s subnet %s not found, skip tunnel_key repair", namespace, name, provider, lsName)
				continue
			}
			klog.Errorf("failed to get subnet %s for pod %s/%s: %v", lsName, namespace, name, err)
			return err
		}
		if !util.IsOvnVpcSubnet(subnet) {
			patch[tunnelKeyAnnot] = nil
			continue
		}
		tunnelKey := c.vpcTunnelKey(subnet)
		if !util.IsValidTunnelKey(tunnelKey) {
			// Never record an invalid key; requeue until the VPC key syncs.
			keyNotReady = true
			continue
		}
		patch[tunnelKeyAnnot] = strconv.Itoa(tunnelKey)
	}

	// Land whatever is ready before requeueing for the rest: a stuck VPC
	// key on one NIC must not block the other NICs of the same pod.
	if len(patch) != 0 {
		if err := util.PatchAnnotations(c.config.KubeClient.CoreV1().Pods(namespace), name, patch); err != nil {
			if k8serrors.IsNotFound(err) {
				return nil
			}
			klog.Errorf("failed to patch tunnel key annotation for pod %s/%s: %v", namespace, name, err)
			return err
		}
		metricPodTunnelKeyRepairPatches.Inc()
		klog.Warningf("startup fallback reconciled tunnel_key annotations for pod %s/%s; if an endpoint already exists, restart Cilium for a missing key; running Cilium endpoints follow a changed key (recreate the pod if Cilium predates qiniu/cilium#70)", namespace, name)
	}
	if keyNotReady {
		return fmt.Errorf("tunnel key not observed for pod %s/%s, requeuing", namespace, name)
	}
	return nil
}

// do the same thing as add pod
func (c *Controller) reconcileAllocateSubnets(pod *v1.Pod, needAllocatePodNets []*kubeovnNet) (*v1.Pod, error) {
	namespace := pod.Namespace
	name := pod.Name
	klog.Infof("sync pod %s/%s allocated", namespace, name)

	isVMPod, vmName := isVMPod(pod)
	podType := getPodType(pod)
	var vmKey string
	if isVMPod && c.config.EnableKeepVMIP {
		vmKey = fmt.Sprintf("%s/%s", namespace, vmName)
	}
	var vipsMap map[string]string
	directPodNets := make([]*kubeovnNet, 0, len(needAllocatePodNets))
	for _, podNet := range needAllocatePodNets {
		if podNet.PortName == "" {
			directPodNets = append(directPodNets, podNet)
		}
	}
	if len(directPodNets) > 0 {
		vipsMap = c.getVirtualIPs(pod, directPodNets)
	}
	var err error
	// Avoid create lsp for already running pod in ovn-nb when controller restart
	patch := util.KVPatch{}
	for _, podNet := range needAllocatePodNets {
		if podNet.PortName != "" {
			if err := c.reconcileAllocatePortPodNet(pod, podNet, vmKey, vmName, patch); err != nil {
				return nil, err
			}
			continue
		}
		if err := c.reconcileAllocateDirectPodNet(pod, podNet, vipsMap, vmKey, vmName, podType, patch); err != nil {
			return nil, err
		}
	}
	// Commit all providers once. This single API patch is the normal-path
	// invariant: IP/network data, VPC tunnel_key and allocated=true become
	// visible together before kube-ovn CNI ADD can succeed.
	if err = util.PatchAnnotations(c.config.KubeClient.CoreV1().Pods(namespace), name, patch); err != nil {
		if k8serrors.IsNotFound(err) {
			// Sometimes pod is deleted between kube-ovn configure ovn-nb and patch pod.
			// Then we need to recycle the resource again.
			key := strings.Join([]string{namespace, name}, "/")
			c.deletingPodObjMap.Store(key, pod)
			c.deletePodQueue.AddRateLimited(key)
			return nil, nil
		}
		klog.Errorf("failed to patch pod %s/%s: %v", namespace, name, err)
		return nil, err
	}

	oldPod := pod
	if pod, err = c.config.KubeClient.CoreV1().Pods(namespace).Get(context.TODO(), name, metav1.GetOptions{}); err != nil {
		if k8serrors.IsNotFound(err) {
			key := strings.Join([]string{namespace, name}, "/")
			c.deletingPodObjMap.Store(key, oldPod)
			c.deletePodQueue.AddRateLimited(key)
			return nil, nil
		}
		klog.Errorf("failed to get pod %s/%s: %v", namespace, name, err)
		return nil, err
	}

	// Check if pod is a vpc nat gateway. Annotation set will have subnet provider name as prefix
	isVpcNatGw, vpcGwName := c.checkIsPodVpcNatGw(pod)
	if isVpcNatGw {
		c.enqueueAddOrUpdateVpcNatGwByName(vpcGwName, "natgw-pod-update")
		// A terminating pod still carries the annotation, and the init handler would only find the
		// gateway on its way out and return. A replacement pod raises its own event.
		if pod.DeletionTimestamp.IsZero() {
			klog.Infof("init vpc nat gateway pod %s/%s with name %s", namespace, name, vpcGwName)
			c.initVpcNatGatewayQueue.Add(vpcGwName)
		}
	}

	return pod, nil
}

func (c *Controller) reconcileAllocateDirectPodNet(pod *v1.Pod, podNet *kubeovnNet, vipsMap map[string]string, vmKey, vmName, podType string, patch util.KVPatch) error {
	namespace := pod.Namespace
	name := pod.Name
	podName := c.getNameByPod(pod)
	if ovs.PodUsesPort(pod.Annotations, podNet.ProviderName) {
		patch[fmt.Sprintf(util.LSPNameAnnotationTemplate, podNet.ProviderName)] = nil
	}
	directPortName := ovs.PodNameToPortName(podName, namespace, podNet.ProviderName)
	if podNet.Type != providerTypeIPAM {
		if err := c.ensureDirectPodLSPNameAvailable(directPortName); err != nil {
			c.recorder.Eventf(pod, v1.EventTypeWarning, "CreateOVNPortFailed", err.Error())
			return err
		}
	}
	v4IP, v6IP, mac, subnet, err := c.acquireAddress(pod, podNet)
	if err != nil {
		c.recorder.Eventf(pod, v1.EventTypeWarning, "AcquireAddressFailed", err.Error())
		klog.Error(err)
		return err
	}
	ipStr := util.GetStringIP(v4IP, v6IP)

	if mac == "" {
		patch[fmt.Sprintf(util.MacAddressAnnotationTemplate, podNet.ProviderName)] = nil
	} else {
		patch[fmt.Sprintf(util.MacAddressAnnotationTemplate, podNet.ProviderName)] = mac
	}
	patch[fmt.Sprintf(util.CidrAnnotationTemplate, podNet.ProviderName)] = subnet.Spec.CIDRBlock
	patch[fmt.Sprintf(util.GatewayAnnotationTemplate, podNet.ProviderName)] = subnet.Spec.Gateway
	if !podNet.DisableIPAM {
		patch[fmt.Sprintf(util.IPAddressAnnotationTemplate, podNet.ProviderName)] = ipStr
		if err := util.ValidateNetworkBroadcast(subnet.Spec.CIDRBlock, ipStr); err != nil {
			klog.Errorf("validate pod %s/%s provider %s failed: %v", namespace, name, podNet.ProviderName, err)
			c.recorder.Eventf(pod, v1.EventTypeWarning, "ValidatePodNetworkFailed", err.Error())
			return err
		}
	}
	if isOvnSubnet(subnet) {
		patch[fmt.Sprintf(util.LogicalSwitchAnnotationTemplate, podNet.ProviderName)] = subnet.Name
		if pod.Annotations[fmt.Sprintf(util.PodNicAnnotationTemplate, podNet.ProviderName)] == "" {
			patch[fmt.Sprintf(util.PodNicAnnotationTemplate, podNet.ProviderName)] = c.config.PodNicType
		}

		if util.IsOvnVpcSubnet(subnet) {
			tunnelKey := c.vpcTunnelKey(subnet)
			if !util.IsValidTunnelKey(tunnelKey) {
				err := fmt.Errorf("vpc %s tunnel key of subnet %s not observed on allocation, requeuing", subnet.Spec.Vpc, subnet.Name)
				c.recorder.Eventf(pod, v1.EventTypeWarning, "AcquireAddressFailed", err.Error())
				klog.Error(err)
				return err
			}
			patch[fmt.Sprintf(util.TunnelKeyAnnotationTemplate, podNet.ProviderName)] = strconv.Itoa(tunnelKey)
		} else {
			patch[fmt.Sprintf(util.TunnelKeyAnnotationTemplate, podNet.ProviderName)] = nil
		}
	} else {
		patch[fmt.Sprintf(util.LogicalSwitchAnnotationTemplate, podNet.ProviderName)] = nil
		patch[fmt.Sprintf(util.PodNicAnnotationTemplate, podNet.ProviderName)] = nil
		patch[fmt.Sprintf(util.TunnelKeyAnnotationTemplate, podNet.ProviderName)] = nil
	}
	patch[fmt.Sprintf(util.AllocatedAnnotationTemplate, podNet.ProviderName)] = "true"
	if vmKey != "" {
		patch[fmt.Sprintf(util.VMAnnotationTemplate, podNet.ProviderName)] = vmName
	}

	if podNet.Type != providerTypeIPAM {
		if (subnet.Spec.Vlan == "" || subnet.Spec.LogicalGateway || subnet.Spec.U2OInterconnection) && subnet.Spec.Vpc != "" {
			patch[fmt.Sprintf(util.LogicalRouterAnnotationTemplate, podNet.ProviderName)] = subnet.Spec.Vpc
		}
		if subnet.Spec.Vlan != "" {
			vlan, err := c.vlansLister.Get(subnet.Spec.Vlan)
			if err != nil {
				klog.Error(err)
				c.recorder.Eventf(pod, v1.EventTypeWarning, "GetVlanInfoFailed", err.Error())
				return err
			}
			patch[fmt.Sprintf(util.VlanIDAnnotationTemplate, podNet.ProviderName)] = strconv.Itoa(vlan.Spec.ID)
			patch[fmt.Sprintf(util.ProviderNetworkTemplate, podNet.ProviderName)] = vlan.Spec.Provider
		}

		portSecurity := pod.Annotations[fmt.Sprintf(util.PortSecurityAnnotationTemplate, podNet.ProviderName)] == "true"
		vips := vipsMap[fmt.Sprintf("%s.%s", podNet.Subnet.Name, podNet.ProviderName)]
		for ip := range strings.SplitSeq(vips, ",") {
			if ip != "" && net.ParseIP(ip) == nil {
				klog.Errorf("invalid vip address '%s' for pod %s", ip, name)
				vips = ""
				break
			}
		}

		portName := directPortName
		dhcpOptions := &ovs.DHCPOptionsUUIDs{
			DHCPv4OptionsUUID: subnet.Status.DHCPv4OptionsUUID,
			DHCPv6OptionsUUID: subnet.Status.DHCPv6OptionsUUID,
		}

		var oldSgList []string
		if vmKey != "" {
			existingLsp, err := c.OVNNbClient.GetLogicalSwitchPort(portName, true)
			if err != nil {
				klog.Errorf("failed to get logical switch port %s: %v", portName, err)
				return err
			}
			if existingLsp != nil {
				oldSgList, _ = c.getPortSg(existingLsp)
			}
		}

		securityGroupAnnotation := pod.Annotations[fmt.Sprintf(util.SecurityGroupAnnotationTemplate, podNet.ProviderName)]
		allocation := portmgr.Allocation{
			PortName:    portName,
			Subnet:      subnet.Name,
			V4IPAddress: v4IP,
			V6IPAddress: v6IP,
			IPAddress:   ipStr,
			MACAddress:  mac,
		}
		bindOptions := portmgr.BindOptions{
			PortSecurity:     portSecurity,
			SecurityGroups:   securityGroupAnnotation,
			AllowedAddresses: vips,
			EnableDHCP:       !podNet.DisableIPAM && podNet.Subnet.Spec.EnableDHCP,
			DHCPOptions:      dhcpOptions,
			VPC:              subnet.Spec.Vpc,
			PodName:          podName,
			Namespace:        pod.Namespace,
			Layer2Forward:    pod.Annotations[fmt.Sprintf(util.Layer2ForwardAnnotationTemplate, podNet.ProviderName)] == "true",
		}
		if err := c.bindDirectPodPort(portName, allocation, bindOptions); err != nil {
			c.recorder.Eventf(pod, v1.EventTypeWarning, "CreateOVNPortFailed", err.Error())
			klog.Errorf("%v", err)
			return err
		}

		if securityGroupAnnotation != "" || oldSgList != nil {
			securityGroups := strings.ReplaceAll(securityGroupAnnotation, " ", "")
			newSgList := strings.Split(securityGroups, ",")
			sgNames := util.UnionStringSlice(oldSgList, newSgList)
			for _, sgName := range sgNames {
				if sgName != "" {
					c.syncSgPortsQueue.Add(sgName)
				}
			}
		}

		if vips != "" {
			c.syncVirtualPortsQueue.Add(podNet.Subnet.Name)
		}
	}
	if podNet.DisableIPAM {
		return nil
	}
	// CreatePort may fail, so put ip CR creation after CreatePort
	ipCRName := ovs.PodNameToPortName(podName, pod.Namespace, podNet.ProviderName)
	if err := c.createOrUpdateIPCR(ipCRName, podName, ipStr, mac, subnet.Name, pod.Namespace, pod.Spec.NodeName, podType); err != nil {
		err = fmt.Errorf("failed to create ips CR %s.%s: %w", podName, pod.Namespace, err)
		klog.Error(err)
		return err
	}
	return nil
}

func (c *Controller) reconcileAllocatePortPodNet(pod *v1.Pod, podNet *kubeovnNet, vmKey, vmName string, patch util.KVPatch) error {
	v4IP, v6IP, mac, subnet, err := c.acquirePortAddress(pod, podNet)
	if err != nil {
		c.recorder.Eventf(pod, v1.EventTypeWarning, "AcquireAddressFailed", err.Error())
		klog.Error(err)
		return err
	}
	ipStr := util.GetStringIP(v4IP, v6IP)
	if mac == "" {
		patch[fmt.Sprintf(util.MacAddressAnnotationTemplate, podNet.ProviderName)] = nil
	} else {
		patch[fmt.Sprintf(util.MacAddressAnnotationTemplate, podNet.ProviderName)] = mac
	}
	patch[fmt.Sprintf(util.CidrAnnotationTemplate, podNet.ProviderName)] = subnet.Spec.CIDRBlock
	patch[fmt.Sprintf(util.GatewayAnnotationTemplate, podNet.ProviderName)] = subnet.Spec.Gateway
	patch[fmt.Sprintf(util.IPAddressAnnotationTemplate, podNet.ProviderName)] = ipStr
	if err := util.ValidateNetworkBroadcast(subnet.Spec.CIDRBlock, ipStr); err != nil {
		klog.Errorf("validate port-backed pod %s/%s provider %s failed: %v", pod.Namespace, pod.Name, podNet.ProviderName, err)
		c.recorder.Eventf(pod, v1.EventTypeWarning, "ValidatePodNetworkFailed", err.Error())
		return err
	}
	if isOvnSubnet(subnet) {
		patch[fmt.Sprintf(util.LogicalSwitchAnnotationTemplate, podNet.ProviderName)] = subnet.Name
		patch[fmt.Sprintf(util.LSPNameAnnotationTemplate, podNet.ProviderName)] = podNet.PortName
		if pod.Annotations[fmt.Sprintf(util.PodNicAnnotationTemplate, podNet.ProviderName)] == "" {
			patch[fmt.Sprintf(util.PodNicAnnotationTemplate, podNet.ProviderName)] = c.config.PodNicType
		}
		if util.IsOvnVpcSubnet(subnet) {
			tunnelKey := c.vpcTunnelKey(subnet)
			if !util.IsValidTunnelKey(tunnelKey) {
				err := fmt.Errorf("vpc %s tunnel key of subnet %s not observed on allocation, requeuing", subnet.Spec.Vpc, subnet.Name)
				c.recorder.Eventf(pod, v1.EventTypeWarning, "AcquireAddressFailed", err.Error())
				klog.Error(err)
				return err
			}
			patch[fmt.Sprintf(util.TunnelKeyAnnotationTemplate, podNet.ProviderName)] = strconv.Itoa(tunnelKey)
		} else {
			patch[fmt.Sprintf(util.TunnelKeyAnnotationTemplate, podNet.ProviderName)] = nil
		}
	} else {
		patch[fmt.Sprintf(util.LogicalSwitchAnnotationTemplate, podNet.ProviderName)] = nil
		patch[fmt.Sprintf(util.PodNicAnnotationTemplate, podNet.ProviderName)] = nil
		// An empty committed marker distinguishes an IPAM-only Port from a direct NIC at CNI ADD.
		patch[fmt.Sprintf(util.LSPNameAnnotationTemplate, podNet.ProviderName)] = ""
		patch[fmt.Sprintf(util.TunnelKeyAnnotationTemplate, podNet.ProviderName)] = nil
	}
	patch[fmt.Sprintf(util.AllocatedAnnotationTemplate, podNet.ProviderName)] = "true"
	if vmKey != "" {
		patch[fmt.Sprintf(util.VMAnnotationTemplate, podNet.ProviderName)] = vmName
	}
	if podNet.Type != providerTypeIPAM {
		if (subnet.Spec.Vlan == "" || subnet.Spec.LogicalGateway || subnet.Spec.U2OInterconnection) && subnet.Spec.Vpc != "" {
			patch[fmt.Sprintf(util.LogicalRouterAnnotationTemplate, podNet.ProviderName)] = subnet.Spec.Vpc
		}
		if subnet.Spec.Vlan != "" {
			vlan, err := c.vlansLister.Get(subnet.Spec.Vlan)
			if err != nil {
				klog.Error(err)
				c.recorder.Eventf(pod, v1.EventTypeWarning, "GetVlanInfoFailed", err.Error())
				return err
			}
			patch[fmt.Sprintf(util.VlanIDAnnotationTemplate, podNet.ProviderName)] = strconv.Itoa(vlan.Spec.ID)
			patch[fmt.Sprintf(util.ProviderNetworkTemplate, podNet.ProviderName)] = vlan.Spec.Provider
		}
	}
	return nil
}

// do the same thing as update pod
// natGwPodPendingInit reports whether a gateway Pod still needs the init command.
func natGwPodPendingInit(pod *v1.Pod) bool {
	if pod.Labels[util.VpcNatGatewayLabel] != "true" {
		return false
	}
	_, hasInit := pod.Annotations[util.VpcNatGatewayInitAnnotation]
	return !hasInit
}

func (c *Controller) reconcileRouteSubnets(pod *v1.Pod, needRoutePodNets []*kubeovnNet) error {
	// the lb-svc pod has dependencies on Running state, check it when pod state get updated
	if err := c.checkAndReInitLbSvcPod(pod); err != nil {
		klog.Errorf("failed to init iptable rules for load-balancer pod %s/%s: %v", pod.Namespace, pod.Name, err)
	}

	if len(needRoutePodNets) == 0 {
		return nil
	}

	namespace := pod.Namespace
	name := pod.Name
	podName := c.getNameByPod(pod)

	klog.Infof("sync pod %s/%s routed", namespace, name)

	node, err := c.nodesLister.Get(pod.Spec.NodeName)
	if err != nil {
		klog.Errorf("failed to get node %s: %v", pod.Spec.NodeName, err)
		return err
	}

	portGroups, err := c.OVNNbClient.ListPortGroups(map[string]string{"node": "", networkPolicyKey: ""})
	if err != nil {
		klog.Errorf("failed to list port groups: %v", err)
		return err
	}

	var nodePortGroups []string
	nodePortGroup := strings.ReplaceAll(node.Annotations[util.PortNameAnnotation], "-", ".")
	for _, pg := range portGroups {
		if pg.Name != nodePortGroup && pg.ExternalIDs["subnet"] == "" {
			nodePortGroups = append(nodePortGroups, pg.Name)
		}
	}

	var podIP string
	var subnet *kubeovnv1.Subnet
	patch := util.KVPatch{}
	for _, podNet := range needRoutePodNets {
		// in case update handler overlap the annotation when cache is not in sync
		if pod.Annotations[fmt.Sprintf(util.AllocatedAnnotationTemplate, podNet.ProviderName)] == "" {
			return fmt.Errorf("no address has been allocated to %s/%s", namespace, name)
		}

		podIP = pod.Annotations[fmt.Sprintf(util.IPAddressAnnotationTemplate, podNet.ProviderName)]
		subnet = podNet.Subnet

		// Check if pod uses nodeSwitch subnet
		if subnet.Name == c.config.NodeSwitch {
			return fmt.Errorf("NodeSwitch subnet %s is unavailable for pod", subnet.Name)
		}

		if portGroups, err = c.OVNNbClient.ListPortGroups(map[string]string{"subnet": subnet.Name, "node": "", networkPolicyKey: ""}); err != nil {
			klog.Errorf("failed to list port groups: %v", err)
			return err
		}

		pgName := getOverlaySubnetsPortGroupName(subnet.Name, pod.Spec.NodeName)
		portName := ovs.PodNameToPortName(podName, pod.Namespace, podNet.ProviderName)
		if podNet.PortName != "" {
			portName = podNet.PortName
			if pod.Spec.NodeName != "" {
				if err = c.updatePortBoundPodNode(podNet.PortName, pod, podNet.ProviderName, pod.Spec.NodeName); err != nil {
					return err
				}
			}
		}
		subnetPortGroups := make([]string, 0, len(portGroups))
		for _, pg := range portGroups {
			if pg.Name != pgName {
				subnetPortGroups = append(subnetPortGroups, pg.Name)
			}
		}

		if (!c.config.EnableOvnLB || (subnet.Spec.EnableLb == nil || !*subnet.Spec.EnableLb)) &&
			subnet.Spec.Vpc == c.config.ClusterRouter &&
			subnet.Spec.U2OInterconnection &&
			subnet.Spec.Vlan != "" &&
			!subnet.Spec.LogicalGateway {
			// remove lsp from other port groups
			// we need to do this because the pod, e.g. a sts/vm, can be rescheduled to another node
			if err = c.OVNNbClient.RemovePortFromPortGroups(portName, subnetPortGroups...); err != nil {
				klog.Errorf("failed to remove port %s from port groups %v: %v", portName, subnetPortGroups, err)
				return err
			}
			// add lsp to the port group
			if err := c.OVNNbClient.PortGroupAddPorts(pgName, portName); err != nil {
				klog.Errorf("failed to add port to u2o port group %s: %v", pgName, err)
				return err
			}
		}

		if podIP != "" && (subnet.Spec.Vlan == "" || subnet.Spec.LogicalGateway) && subnet.Spec.Vpc == c.config.ClusterRouter {
			node, err := c.nodesLister.Get(pod.Spec.NodeName)
			if err != nil {
				klog.Errorf("failed to get node %s: %v", pod.Spec.NodeName, err)
				return err
			}

			// remove lsp from other port groups
			// we need to do this because the pod, e.g. a sts/vm, can be rescheduled to another node
			if err = c.OVNNbClient.RemovePortFromPortGroups(portName, nodePortGroups...); err != nil {
				klog.Errorf("failed to remove port %s from port groups %v: %v", portName, nodePortGroups, err)
				return err
			}
			// add lsp to the port group
			if err = c.OVNNbClient.PortGroupAddPorts(nodePortGroup, portName); err != nil {
				klog.Errorf("failed to add port %s to port group %s: %v", portName, nodePortGroup, err)
				return err
			}

			if c.config.EnableEipSnat && (pod.Annotations[util.EipAnnotation] != "" || pod.Annotations[util.SnatAnnotation] != "") {
				cm, err := c.configMapsLister.ConfigMaps(c.config.ExternalGatewayConfigNS).Get(util.ExternalGatewayConfig)
				if err != nil {
					klog.Errorf("failed to get ex-gateway config, %v", err)
					return err
				}
				nextHop := cm.Data["external-gw-addr"]
				if nextHop == "" {
					externalSubnet, err := c.subnetsLister.Get(c.config.ExternalGatewaySwitch)
					if err != nil {
						klog.Errorf("failed to get subnet %s, %v", c.config.ExternalGatewaySwitch, err)
						return err
					}
					nextHop = externalSubnet.Spec.Gateway
					if nextHop == "" {
						klog.Errorf("no available gateway address")
						return errors.New("no available gateway address")
					}
				}
				if strings.Contains(nextHop, "/") {
					nextHop = strings.Split(nextHop, "/")[0]
				}

				if err := c.addPolicyRouteToVpc(
					subnet.Spec.Vpc,
					&kubeovnv1.PolicyRoute{
						Priority:  util.NorthGatewayRoutePolicyPriority,
						Match:     "ip4.src == " + podIP,
						Action:    kubeovnv1.PolicyRouteActionReroute,
						NextHopIP: nextHop,
					},
					map[string]string{
						"vendor": util.CniTypeName,
						"subnet": subnet.Name,
					},
				); err != nil {
					klog.Errorf("failed to add policy route, %v", err)
					return err
				}

				// remove lsp from port group to make EIP/SNAT work
				if err = c.OVNNbClient.PortGroupRemovePorts(pgName, portName); err != nil {
					klog.Error(err)
					return err
				}
			} else {
				if subnet.Spec.GatewayType == kubeovnv1.GWDistributedType && pod.Annotations[util.NorthGatewayAnnotation] == "" {
					nodeTunlIPAddr, err := getNodeTunlIP(node)
					if err != nil {
						klog.Error(err)
						return err
					}

					var added bool
					for _, nodeAddr := range nodeTunlIPAddr {
						for podAddr := range strings.SplitSeq(podIP, ",") {
							if util.CheckProtocol(nodeAddr.String()) != util.CheckProtocol(podAddr) {
								continue
							}

							// remove lsp from other port groups
							// we need to do this because the pod, e.g. a sts/vm, can be rescheduled to another node
							if err = c.OVNNbClient.RemovePortFromPortGroups(portName, subnetPortGroups...); err != nil {
								klog.Errorf("failed to remove port %s from port groups %v: %v", portName, subnetPortGroups, err)
								return err
							}
							if err := c.OVNNbClient.PortGroupAddPorts(pgName, portName); err != nil {
								klog.Errorf("failed to add port %s to port group %s: %v", portName, pgName, err)
								return err
							}

							added = true
							break
						}
						if added {
							break
						}
					}
				}

				if pod.Annotations[util.NorthGatewayAnnotation] != "" && pod.Annotations[util.IPAddressAnnotation] != "" {
					for podAddr := range strings.SplitSeq(pod.Annotations[util.IPAddressAnnotation], ",") {
						if util.CheckProtocol(podAddr) != util.CheckProtocol(pod.Annotations[util.NorthGatewayAnnotation]) {
							continue
						}
						ipSuffix := "ip4"
						if util.CheckProtocol(podAddr) == kubeovnv1.ProtocolIPv6 {
							ipSuffix = "ip6"
						}

						if err := c.addPolicyRouteToVpc(
							subnet.Spec.Vpc,
							&kubeovnv1.PolicyRoute{
								Priority:  util.NorthGatewayRoutePolicyPriority,
								Match:     fmt.Sprintf("%s.src == %s", ipSuffix, podAddr),
								Action:    kubeovnv1.PolicyRouteActionReroute,
								NextHopIP: pod.Annotations[util.NorthGatewayAnnotation],
							},
							map[string]string{
								"vendor": util.CniTypeName,
								"subnet": subnet.Name,
							},
						); err != nil {
							klog.Errorf("failed to add policy route, %v", err)
							return err
						}
					}
				} else if c.config.EnableEipSnat {
					if err = c.deleteStaticRouteFromVpc(
						c.config.ClusterRouter,
						subnet.Spec.RouteTable,
						podIP,
						"",
						kubeovnv1.PolicyDst,
					); err != nil {
						klog.Error(err)
						return err
					}
				}
			}

			if c.config.EnableEipSnat {
				for ipStr := range strings.SplitSeq(podIP, ",") {
					if eip := pod.Annotations[util.EipAnnotation]; eip == "" {
						if err = c.OVNNbClient.DeleteNats(c.config.ClusterRouter, ovnnb.NATTypeDNATAndSNAT, ipStr); err != nil {
							klog.Errorf("failed to delete nat rules: %v", err)
						}
					} else if util.CheckProtocol(eip) == util.CheckProtocol(ipStr) {
						if err = c.OVNNbClient.UpdateDnatAndSnat(c.config.ClusterRouter, eip, ipStr, portName, pod.Annotations[util.MacAddressAnnotation], c.ExternalGatewayType); err != nil {
							klog.Errorf("failed to add nat rules, %v", err)
							return err
						}
					}
					if eip := pod.Annotations[util.SnatAnnotation]; eip == "" {
						if err = c.OVNNbClient.DeleteNats(c.config.ClusterRouter, ovnnb.NATTypeSNAT, ipStr); err != nil {
							klog.Errorf("failed to delete nat rules: %v", err)
						}
					} else if util.CheckProtocol(eip) == util.CheckProtocol(ipStr) {
						if err = c.OVNNbClient.UpdateSnat(c.config.ClusterRouter, eip, ipStr); err != nil {
							klog.Errorf("failed to add nat rules, %v", err)
							return err
						}
					}
				}
			}
		}

		if pod.Annotations[fmt.Sprintf(util.ActivationStrategyTemplate, podNet.ProviderName)] != "" {
			if err := c.OVNNbClient.SetLogicalSwitchPortActivationStrategy(portName, pod.Spec.NodeName); err != nil {
				klog.Errorf("failed to set activation strategy for lsp %s: %v", portName, err)
				return err
			}
		}

		patch[fmt.Sprintf(util.RoutedAnnotationTemplate, podNet.ProviderName)] = "true"
	}
	if err := util.PatchAnnotations(c.config.KubeClient.CoreV1().Pods(namespace), name, patch); err != nil {
		if k8serrors.IsNotFound(err) {
			// Sometimes pod is deleted between kube-ovn configure ovn-nb and patch pod.
			// Then we need to recycle the resource again.
			key := strings.Join([]string{namespace, name}, "/")
			c.deletingPodObjMap.Store(key, pod)
			c.deletePodQueue.AddRateLimited(key)
			return nil
		}
		klog.Errorf("failed to patch pod %s/%s: %v", namespace, name, err)
		return err
	}
	return nil
}

func (c *Controller) handleDeletePod(key string) (err error) {
	pod, ok := c.deletingPodObjMap.Load(key)
	if !ok {
		return nil
	}
	now := time.Now()
	klog.Infof("handle delete pod %s", key)
	podName := c.getNameByPod(pod)
	c.podKeyMutex.LockKey(key)
	defer func() {
		_ = c.podKeyMutex.UnlockKey(key)
		if err == nil {
			c.deletingPodObjMap.Delete(key)
		}
		last := time.Since(now)
		klog.Infof("take %d ms to handle delete pod %s", last.Milliseconds(), key)
	}()

	p, _ := c.podsLister.Pods(pod.Namespace).Get(pod.Name)
	if p != nil && p.UID != pod.UID {
		// Pod with same name exists, just return here
		return nil
	}
	// a compensating delete may carry an old pod snapshot taken before the deletion timestamp was set,
	// so a pod that is gone from the cache must be treated as deleted, otherwise its IP CR is leaked
	podDeleted := !pod.DeletionTimestamp.IsZero() || p == nil

	if aaps := pod.Annotations[util.AAPsAnnotation]; aaps != "" {
		for vipName := range strings.SplitSeq(aaps, ",") {
			if vip, err := c.virtualIpsLister.Get(vipName); err == nil {
				if vip.Spec.Namespace != pod.Namespace {
					continue
				}
				klog.Infof("enqueue update virtual parents for %s", vipName)
				c.updateVirtualParentsQueue.Add(vipName)
			}
		}
	}

	podKey := fmt.Sprintf("%s/%s", pod.Namespace, podName)

	var keepIPCR, isOwnerRefToDel, isOwnerRefDeleted bool
	var ipcrToDelete []string
	isStsPod, stsName, stsUID := isStatefulSetPod(pod)
	if isStsPod {
		if podDeleted {
			klog.Infof("handle deletion of sts pod %s", podKey)
			isOwnerRefToDel = isStatefulSetPodToDel(c.config.KubeClient, pod, stsName, stsUID)
			if !isOwnerRefToDel {
				klog.Infof("try keep ip for sts pod %s", podKey)
				keepIPCR = true
			}
		}
		if keepIPCR {
			isOwnerRefDeleted, ipcrToDelete, err = appendCheckPodNetToDel(c, pod, stsName, util.KindStatefulSet)
			if err != nil {
				klog.Error(err)
				return err
			}
			if isOwnerRefDeleted || len(ipcrToDelete) != 0 {
				klog.Infof("not keep ip for sts pod %s", podKey)
				keepIPCR = false
			}
		}
	}
	var aliveVMSibling *v1.Pod
	isVMPod, vmName := isVMPod(pod)
	if isVMPod && c.config.EnableKeepVMIP {
		ports, err := c.OVNNbClient.ListNormalLogicalSwitchPorts(true, map[string]string{"pod": podKey})
		if err != nil {
			klog.Errorf("failed to list lsps of pod %s: %v", podKey, err)
			return err
		}
		for _, port := range ports {
			if err := c.OVNNbClient.CleanLogicalSwitchPortMigrateOptions(port.Name); err != nil {
				err = fmt.Errorf("failed to clean migrate options for vm lsp %s, %w", port.Name, err)
				klog.Error(err)
				return err
			}
		}
		if podDeleted {
			klog.Infof("handle deletion of vm pod %s", podKey)
			isOwnerRefToDel = c.isVMToDel(pod, vmName)
			if !isOwnerRefToDel {
				klog.Infof("try keep ip for vm pod %s", podKey)
				keepIPCR = true
				// The VM LSP is shared across every virt-launcher pod of the VM
				// (ExternalIDs["pod"] is keyed by VM name). Port-group memberships,
				// however, belong to whichever virt-launcher pod is currently running
				// the VM. If another live sibling exists (e.g. a live-migration
				// destination while the completed source is being GC'd), its
				// memberships must not be wiped out.
				sibling, listErr := c.aliveVMSiblingOf(pod, vmName)
				if listErr != nil {
					klog.Errorf("failed to list pods of vm %s/%s: %v", pod.Namespace, vmName, listErr)
					return listErr
				}
				aliveVMSibling = sibling
			}
		}
		if keepIPCR {
			isOwnerRefDeleted, ipcrToDelete, err = appendCheckPodNetToDel(c, pod, vmName, util.KindVirtualMachineInstance)
			if err != nil {
				klog.Error(err)
				return err
			}
			if isOwnerRefDeleted || len(ipcrToDelete) != 0 {
				klog.Infof("not keep ip for vm pod %s", podKey)
				keepIPCR = false
			}
		}
	}

	allPodNets, err := c.getPodKubeovnNets(pod)
	if err != nil {
		klog.Errorf("failed to get kube-ovn nets of pod %s: %v", podKey, err)
	}
	directPodNets, redirectedPodNets := splitPodNets(allPodNets)
	podNets := directPodNets
	ports, err := c.OVNNbClient.ListNormalLogicalSwitchPorts(true, map[string]string{"pod": podKey})
	if err != nil {
		klog.Errorf("failed to list lsps of pod %s: %v", podKey, err)
		return err
	}
	if keepIPCR {
		if aliveVMSibling != nil {
			// The port-group memberships belong to the sibling now, so they are not wiped
			// here. They are not left wherever the last reconcile put them either: clearing
			// the sibling's routed annotation makes reconcileRouteSubnets run again for it,
			// which is the only code that knows which port group each membership belongs to
			// (node, subnet, u2o, EIP/SNAT) and re-asserts them all for the node the VM
			// actually runs on. Without it the memberships can stay on the node of an
			// aborted migration target: this pod is dead and the sibling, being routed
			// already, would never reconcile them again.
			klog.Infof("keep lsp port groups of vm %s/%s, re-asserting them on alive virt-launcher pod %s", pod.Namespace, vmName, aliveVMSibling.Name)
			var siblingAlive bool
			siblingAlive, err = c.resetVMPodRouted(aliveVMSibling)
			if err != nil {
				return err
			}
			if siblingAlive {
				if err = c.alignVMIPNodeName(ports, aliveVMSibling.Spec.NodeName); err != nil {
					return err
				}
			} else {
				// It disappeared between the lookup and the patch, so there is no node left to
				// point the records at: its own delete handler owns whatever is left of it.
				klog.Infof("no live virt-launcher pod left for vm %s/%s, leaving its records to their delete handler", pod.Namespace, vmName)
			}
		} else {
			for _, port := range ports {
				klog.Infof("remove lsp %s from all port groups", port.Name)
				if err = c.OVNNbClient.RemovePortFromPortGroups(port.Name); err != nil {
					klog.Errorf("failed to remove lsp %s from all port groups: %v", port.Name, err)
					return err
				}
			}
		}
	} else {
		if err = c.cleanupPodRouteAndNATs(pod, podKey, redirectedPodNets); err != nil {
			return err
		}
		for _, lsp := range ports {
			// when lsp is deleted, the port of pod is deleted from any port-group automatically.
			klog.Infof("delete logical switch port %s", lsp.Name)
			if err := c.portManager.Release(portmgr.ReleaseRequest{PortName: lsp.Name, DeleteLSP: true}); err != nil {
				klog.Errorf("failed to delete lsp %s, %v", lsp.Name, err)
				return err
			}
		}
		klog.Infof("try release all ip address for deleting pod %s", podKey)
		for _, podNet := range podNets {
			portName := ovs.PodNameToPortName(podName, pod.Namespace, podNet.ProviderName)
			// if the OwnerRef has been deleted or is in the process of being deleted, all associated IPCRs must be cleaned up
			if (isStsPod || isVMPod) && !isOwnerRefToDel && !isOwnerRefDeleted &&
				!slices.Contains(ipcrToDelete, portName) {
				klog.Infof("skip clean ip CR %s", portName)
				continue
			}
			ipCR, err := c.ipsLister.Get(portName)
			if err != nil {
				if k8serrors.IsNotFound(err) {
					continue
				}
				klog.Errorf("failed to get ip %s, %v", portName, err)
				return err
			}
			if ipCR.Labels[util.IPReservedLabel] != "true" {
				klog.Infof("delete ip CR %s", ipCR.Name)
				if err := c.config.KubeOvnClient.KubeovnV1().IPs().Delete(context.Background(), ipCR.Name, metav1.DeleteOptions{}); err != nil {
					if !k8serrors.IsNotFound(err) {
						klog.Errorf("failed to delete ip %s, %v", ipCR.Name, err)
						return err
					}
				}
				// release ipam address after delete ip CR and LSP cleanup
				if err := c.portManager.Release(portmgr.ReleaseRequest{
					Key:       podKey,
					PortName:  portName,
					Subnet:    podNet.Subnet.Name,
					ReleaseIP: true,
				}); err != nil {
					return err
				}
				// Trigger subnet status update after IPAM release
				// This is needed when IP CR is deleted without finalizer (race condition)
				c.updateSubnetStatusQueue.Add(podNet.Subnet.Name)
			}
		}
		if vipName := pod.Annotations[util.VipAnnotation]; vipName != "" && len(directPodNets) != 0 {
			owners := make([]string, 0, len(directPodNets))
			for _, podNet := range directPodNets {
				owners = append(owners, ovs.PodNameToPortName(podName, pod.Namespace, podNet.ProviderName))
			}
			if err = c.releaseVip(vipName, owners...); err != nil {
				klog.Errorf("failed to clean label from vip %s, %v", pod.Annotations[util.VipAnnotation], err)
				return err
			}
		}
	}
	if c.config.EnablePort && (len(redirectedPodNets) > 0 || ovs.PodHasPortReference(pod.Annotations)) {
		if err = c.unbindPodPorts(pod, redirectedPodNets); err != nil {
			klog.Errorf("failed to unbind ports for deleting pod %s: %v", podKey, err)
			return err
		}
	}
	for _, podNet := range podNets {
		// Skip non-OVN subnets for security group synchronization
		if !isOvnSubnet(podNet.Subnet) {
			continue
		}

		c.syncVirtualPortsQueue.Add(podNet.Subnet.Name)
		securityGroupAnnotation := pod.Annotations[fmt.Sprintf(util.SecurityGroupAnnotationTemplate, podNet.ProviderName)]
		if securityGroupAnnotation != "" {
			securityGroups := strings.ReplaceAll(securityGroupAnnotation, " ", "")
			for sgName := range strings.SplitSeq(securityGroups, ",") {
				if sgName != "" {
					c.syncSgPortsQueue.Add(sgName)
				}
			}
		}
	}
	return nil
}

// cleanupPodRouteAndNATs removes per-pod OVN routing and NAT state. A
// Port-backed NIC does not own a pod-keyed IPAM allocation, so its addresses
// must be collected from the resolved pod annotations as well.
func (c *Controller) cleanupPodRouteAndNATs(pod *v1.Pod, podKey string, redirectedPodNets []*kubeovnNet) error {
	type address struct {
		ip, subnet string
	}
	addresses := make([]address, 0)
	for _, item := range c.ipam.GetPodAddress(podKey) {
		if strings.TrimSpace(item.IP) != "" && item.Subnet != nil {
			addresses = append(addresses, address{ip: item.IP, subnet: item.Subnet.Name})
		}
	}
	for _, podNet := range redirectedPodNets {
		if podNet == nil {
			continue
		}
		subnetName := ""
		if podNet.Subnet != nil {
			subnetName = podNet.Subnet.Name
		} else {
			subnetName = pod.Annotations[fmt.Sprintf(util.LogicalSwitchAnnotationTemplate, podNet.ProviderName)]
		}
		if subnetName == "" {
			continue
		}
		for ip := range strings.SplitSeq(pod.Annotations[fmt.Sprintf(util.IPAddressAnnotationTemplate, podNet.ProviderName)], ",") {
			if ip = strings.TrimSpace(ip); ip != "" {
				addresses = append(addresses, address{ip: ip, subnet: subnetName})
			}
		}
	}

	for _, item := range addresses {
		subnet, err := c.subnetsLister.Get(item.subnet)
		if k8serrors.IsNotFound(err) {
			continue
		} else if err != nil {
			klog.Error(err)
			return err
		}
		if !isOvnSubnet(subnet) {
			continue
		}
		vpc, err := c.vpcsLister.Get(subnet.Spec.Vpc)
		if k8serrors.IsNotFound(err) {
			continue
		} else if err != nil {
			klog.Error(err)
			return err
		}

		ipSuffix := "ip4"
		if util.CheckProtocol(item.ip) == kubeovnv1.ProtocolIPv6 {
			ipSuffix = "ip6"
		}
		if err = c.deletePolicyRouteFromVpc(
			vpc.Name,
			util.NorthGatewayRoutePolicyPriority,
			fmt.Sprintf("%s.src == %s", ipSuffix, item.ip),
		); err != nil {
			klog.Errorf("failed to delete static route, %v", err)
			return err
		}

		if c.config.EnableEipSnat {
			if eip := pod.Annotations[util.EipAnnotation]; eip != "" {
				if err = c.OVNNbClient.DeleteNat(c.config.ClusterRouter, ovnnb.NATTypeDNATAndSNAT, eip, item.ip); err != nil {
					klog.Errorf("failed to delete nat rules: %v", err)
				}
			}
			if pod.Annotations[util.SnatAnnotation] != "" {
				if err = c.OVNNbClient.DeleteNat(c.config.ClusterRouter, ovnnb.NATTypeSNAT, "", item.ip); err != nil {
					klog.Errorf("failed to delete nat rules: %v", err)
				}
			}
		}
	}
	return nil
}

func splitPodNets(podNets []*kubeovnNet) (direct, redirected []*kubeovnNet) {
	for _, podNet := range podNets {
		if podNet == nil {
			continue
		}
		if podNet.PortName != "" {
			redirected = append(redirected, podNet)
		} else {
			direct = append(direct, podNet)
		}
	}
	return direct, redirected
}

func (c *Controller) handleUpdatePodSecurity(key string) error {
	now := time.Now()
	klog.Infof("handle add/update pod security group %s", key)

	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		utilruntime.HandleError(fmt.Errorf("invalid resource key: %s", key))
		return nil
	}

	c.podKeyMutex.LockKey(key)
	defer func() {
		_ = c.podKeyMutex.UnlockKey(key)
		last := time.Since(now)
		klog.Infof("take %d ms to handle sg for pod %s", last.Milliseconds(), key)
	}()

	pod, err := c.podsLister.Pods(namespace).Get(name)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Error(err)
		return err
	}
	podName := c.getNameByPod(pod)

	podNets, err := c.getPodKubeovnNets(pod)
	if err != nil {
		klog.Errorf("failed to pod nets %v", err)
		return err
	}

	// associated with security group
	directPodNets, _ := splitPodNets(podNets)
	vipsMap := c.getVirtualIPs(pod, directPodNets)
	for _, podNet := range directPodNets {
		// Skip non-OVN subnets (e.g., macvlan) that don't create OVN logical switch ports
		if !isOvnSubnet(podNet.Subnet) {
			continue
		}

		portSecurity := false
		if pod.Annotations[fmt.Sprintf(util.PortSecurityAnnotationTemplate, podNet.ProviderName)] == "true" {
			portSecurity = true
		}

		mac := pod.Annotations[fmt.Sprintf(util.MacAddressAnnotationTemplate, podNet.ProviderName)]
		ipStr := pod.Annotations[fmt.Sprintf(util.IPAddressAnnotationTemplate, podNet.ProviderName)]
		vips := vipsMap[fmt.Sprintf("%s.%s", podNet.Subnet.Name, podNet.ProviderName)]
		portName := ovs.PodNameToPortName(podName, namespace, podNet.ProviderName)
		if err = c.OVNNbClient.SetLogicalSwitchPortSecurity(portSecurity, portName, mac, ipStr, vips); err != nil {
			klog.Errorf("failed to set security for logical switch port %s: %v", portName, err)
			return err
		}

		c.syncVirtualPortsQueue.Add(podNet.Subnet.Name)
		securityGroupAnnotation := pod.Annotations[fmt.Sprintf(util.SecurityGroupAnnotationTemplate, podNet.ProviderName)]
		var securityGroups string
		if securityGroupAnnotation != "" {
			securityGroups = strings.ReplaceAll(securityGroupAnnotation, " ", "")
			for sgName := range strings.SplitSeq(securityGroups, ",") {
				if sgName != "" {
					c.syncSgPortsQueue.Add(sgName)
				}
			}
		}
		if err = c.reconcilePortSg(portName, securityGroups); err != nil {
			klog.Errorf("reconcilePortSg failed. %v", err)
			return err
		}
	}
	return nil
}

func (c *Controller) syncKubeOvnNet(pod *v1.Pod, podNets []*kubeovnNet) (*v1.Pod, error) {
	podName := c.getNameByPod(pod)
	key := fmt.Sprintf("%s/%s", pod.Namespace, podName)
	targetPortNameList := strset.NewWithSize(len(podNets))
	portsNeedToDel := []string{}
	annotationsNeedToDel := []string{}
	annotationsNeedToAdd := make(map[string]string)
	subnetUsedByPort := make(map[string]string)

	for _, podNet := range podNets {
		portName := ovs.PodNameToPortName(podName, pod.Namespace, podNet.ProviderName)
		if podNet.PortName != "" {
			// Use the identity resolved for allocation. Raw annotations may have
			// changed after the pod was already bound to a Port.
			portName = podNet.PortName
		}
		targetPortNameList.Add(portName)
		if podNet.IPRequest != "" {
			klog.Infof("pod %s/%s use custom IP %s for provider %s", pod.Namespace, pod.Name, podNet.IPRequest, podNet.ProviderName)
			annotationsNeedToAdd[fmt.Sprintf(util.IPAddressAnnotationTemplate, podNet.ProviderName)] = podNet.IPRequest
		}

		if podNet.MacRequest != "" {
			klog.Infof("pod %s/%s use custom MAC %s for provider %s", pod.Namespace, pod.Name, podNet.MacRequest, podNet.ProviderName)
			annotationsNeedToAdd[fmt.Sprintf(util.MacAddressAnnotationTemplate, podNet.ProviderName)] = podNet.MacRequest
		}
	}

	ports, err := c.OVNNbClient.ListNormalLogicalSwitchPorts(true, map[string]string{"pod": key})
	if err != nil {
		klog.Errorf("failed to list lsps of pod '%s', %v", pod.Name, err)
		return nil, err
	}

	for _, port := range ports {
		if !targetPortNameList.Has(port.Name) {
			portsNeedToDel = append(portsNeedToDel, port.Name)
			subnetUsedByPort[port.Name] = port.ExternalIDs["ls"]
			portNameSlice := strings.Split(port.Name, ".")
			providerName := strings.Join(portNameSlice[2:], ".")
			if providerName == util.OvnProvider {
				continue
			}
			annotationsNeedToDel = append(annotationsNeedToDel, providerName)
		}
	}
	portsNeedToUnbind := []string{}
	if c.config.EnablePort && c.portIndexer != nil && pod.UID != "" && ovs.PodHasPortReference(pod.Annotations) {
		objs, err := c.portIndexer.ByIndex(IndexPortByBoundPod, string(pod.UID))
		if err != nil {
			klog.Errorf("failed to list bound ports for pod %s/%s: %v", pod.Namespace, pod.Name, err)
			return nil, err
		}
		for _, obj := range objs {
			p, ok := obj.(*kubeovnv1.Port)
			if !ok || p.Status.BoundPod == nil || targetPortNameList.Has(p.Name) {
				continue
			}
			portsNeedToUnbind = append(portsNeedToUnbind, p.Name)
			if p.Status.BoundPod.Provider != "" {
				annotationsNeedToDel = append(annotationsNeedToDel, p.Status.BoundPod.Provider)
			}
		}
	}

	if len(portsNeedToDel) == 0 && len(portsNeedToUnbind) == 0 && len(annotationsNeedToAdd) == 0 {
		return pod, nil
	}

	for _, portNeedDel := range portsNeedToDel {
		klog.Infof("release port %s for pod %s", portNeedDel, podName)
		if err := c.portManager.Release(portmgr.ReleaseRequest{
			Key:       key,
			PortName:  portNeedDel,
			Subnet:    subnetUsedByPort[portNeedDel],
			DeleteLSP: true,
			ReleaseIP: true,
		}); err != nil {
			klog.Errorf("failed to release port %s, %v", portNeedDel, err)
			return nil, err
		}
		if err := c.config.KubeOvnClient.KubeovnV1().IPs().Delete(context.Background(), portNeedDel, metav1.DeleteOptions{}); err != nil {
			if !k8serrors.IsNotFound(err) {
				klog.Errorf("failed to delete ip %s, %v", portNeedDel, err)
				return nil, err
			}
		}
	}
	for _, portName := range portsNeedToUnbind {
		klog.Infof("unbind removed port %s from pod %s", portName, podName)
		if err := c.unbindPortForPod(portName, pod); err != nil {
			klog.Errorf("failed to unbind removed port %s: %v", portName, err)
			return nil, err
		}
	}

	patch := util.KVPatch{}
	for _, providerName := range annotationsNeedToDel {
		for key := range pod.Annotations {
			if strings.HasPrefix(key, providerName) {
				patch[key] = nil
			}
		}
	}

	for key, value := range annotationsNeedToAdd {
		patch[key] = value
	}

	if len(patch) == 0 {
		return pod, nil
	}

	if err = util.PatchAnnotations(c.config.KubeClient.CoreV1().Pods(pod.Namespace), pod.Name, patch); err != nil {
		if k8serrors.IsNotFound(err) {
			return nil, nil
		}
		klog.Errorf("failed to clean annotations for pod %s/%s: %v", pod.Namespace, pod.Name, err)
		return nil, err
	}

	if pod, err = c.config.KubeClient.CoreV1().Pods(pod.Namespace).Get(context.TODO(), pod.Name, metav1.GetOptions{}); err != nil {
		if k8serrors.IsNotFound(err) {
			return nil, nil
		}
		klog.Errorf("failed to get pod %s/%s: %v", pod.Namespace, pod.Name, err)
		return nil, err
	}

	return pod, nil
}

func isStatefulSetPod(pod *v1.Pod) (bool, string, types.UID) {
	for _, owner := range pod.OwnerReferences {
		if owner.Kind == util.KindStatefulSet && strings.HasPrefix(owner.APIVersion, appsv1.SchemeGroupVersion.Group+"/") {
			if strings.HasPrefix(pod.Name, owner.Name) {
				return true, owner.Name, owner.UID
			}
		}
	}
	return false, "", ""
}

func isStatefulSetPodToDel(c kubernetes.Interface, pod *v1.Pod, statefulSetName string, statefulSetUID types.UID) bool {
	// only delete statefulset pod lsp when statefulset deleted or down scaled
	sts, err := c.AppsV1().StatefulSets(pod.Namespace).Get(context.Background(), statefulSetName, metav1.GetOptions{})
	if err != nil {
		// statefulset is deleted
		if k8serrors.IsNotFound(err) {
			klog.Infof("statefulset %s/%s has been deleted", pod.Namespace, statefulSetName)
			return true
		}
		klog.Errorf("failed to get statefulset %s/%s: %v", pod.Namespace, statefulSetName, err)
		return false
	}

	// statefulset is being deleted, or it's a newly created one
	if !sts.DeletionTimestamp.IsZero() {
		klog.Infof("statefulset %s/%s is being deleted", pod.Namespace, statefulSetName)
		return true
	}
	if sts.UID != statefulSetUID {
		klog.Infof("statefulset %s/%s is a newly created one", pod.Namespace, statefulSetName)
		return true
	}

	// down scale statefulset
	tempStrs := strings.Split(pod.Name, "-")
	numStr := tempStrs[len(tempStrs)-1]
	index, err := strconv.ParseInt(numStr, 10, 0)
	if err != nil {
		klog.Errorf("failed to parse %s to int", numStr)
		return false
	}
	// down scaled
	var startOrdinal int64
	if sts.Spec.Ordinals != nil {
		startOrdinal = int64(sts.Spec.Ordinals.Start)
	}
	if index >= startOrdinal+int64(*sts.Spec.Replicas) {
		klog.Infof("statefulset %s/%s is down scaled", pod.Namespace, statefulSetName)
		return true
	}
	return false
}

// only gc statefulset pod lsp when:
// 1. the statefulset has been deleted or is being deleted
// 2. the statefulset has been deleted and recreated
// 3. the statefulset is down scaled and the pod is not alive
func isStatefulSetPodToGC(c kubernetes.Interface, pod *v1.Pod, statefulSetName string, statefulSetUID types.UID) bool {
	sts, err := c.AppsV1().StatefulSets(pod.Namespace).Get(context.Background(), statefulSetName, metav1.GetOptions{})
	if err != nil {
		// the statefulset has been deleted
		if k8serrors.IsNotFound(err) {
			klog.Infof("statefulset %s/%s has been deleted", pod.Namespace, statefulSetName)
			return true
		}
		klog.Errorf("failed to get statefulset %s/%s: %v", pod.Namespace, statefulSetName, err)
		return false
	}

	// statefulset is being deleted
	if !sts.DeletionTimestamp.IsZero() {
		klog.Infof("statefulset %s/%s is being deleted", pod.Namespace, statefulSetName)
		return true
	}
	// the statefulset has been deleted and recreated
	if sts.UID != statefulSetUID {
		klog.Infof("statefulset %s/%s is a newly created one", pod.Namespace, statefulSetName)
		return true
	}

	// the statefulset is down scaled and the pod is not alive

	tempStrs := strings.Split(pod.Name, "-")
	numStr := tempStrs[len(tempStrs)-1]
	index, err := strconv.ParseInt(numStr, 10, 0)
	if err != nil {
		klog.Errorf("failed to parse %s to int", numStr)
		return false
	}
	// down scaled
	var startOrdinal int64
	if sts.Spec.Ordinals != nil {
		startOrdinal = int64(sts.Spec.Ordinals.Start)
	}
	if index >= startOrdinal+int64(*sts.Spec.Replicas) {
		klog.Infof("statefulset %s/%s is down scaled", pod.Namespace, statefulSetName)
		if !isPodAlive(pod) {
			// we must check whether the pod is alive because we have to consider the following case:
			// 1. the statefulset is down scaled to zero
			// 2. the lsp gc is triggered
			// 3. gc interval, e.g. 90s, is passed and the second gc is triggered
			// 4. the sts is up scaled to the original replicas
			// 5. the pod is still running and it will not be recreated
			return true
		}
	}

	return false
}

func getNodeTunlIP(node *v1.Node) ([]net.IP, error) {
	var nodeTunlIPAddr []net.IP
	nodeTunlIP := node.Annotations[util.IPAddressAnnotation]
	if nodeTunlIP == "" {
		return nil, errors.New("node has no tunnel ip annotation")
	}

	for ip := range strings.SplitSeq(nodeTunlIP, ",") {
		nodeTunlIPAddr = append(nodeTunlIPAddr, net.ParseIP(ip))
	}
	return nodeTunlIPAddr, nil
}

func getNextHopByTunnelIP(gw []net.IP) string {
	// validation check by caller
	nextHop := gw[0].String()
	if len(gw) == 2 {
		nextHop = gw[0].String() + "," + gw[1].String()
	}
	return nextHop
}

func needAllocateSubnets(pod *v1.Pod, nets []*kubeovnNet) []*kubeovnNet {
	// check if allocate from subnet is need.
	// allocate subnet when change subnet to hotplug nic
	// allocate subnet when migrate vm
	if !isPodAlive(pod) {
		return nil
	}

	if pod.Annotations == nil {
		return nets
	}

	migrate := false
	if job, ok := pod.Annotations[kubevirtv1.MigrationJobNameAnnotation]; ok {
		klog.Infof("pod %s/%s is in the migration job %s", pod.Namespace, pod.Name, job)
		migrate = true
	}

	result := make([]*kubeovnNet, 0, len(nets))
	for _, n := range nets {
		if migrate || pod.Annotations[fmt.Sprintf(util.AllocatedAnnotationTemplate, n.ProviderName)] != "true" {
			result = append(result, n)
		}
	}
	return result
}

func needRestartNatGatewayPod(pod *v1.Pod) bool {
	for _, psc := range pod.Status.ContainerStatuses {
		if psc.Name != "vpc-nat-gw" {
			continue
		}
		if psc.RestartCount > 0 {
			return true
		}
	}
	return false
}

func (c *Controller) podNeedSync(pod *v1.Pod) (bool, error) {
	// 1. check annotations
	if pod.Annotations == nil {
		return true, nil
	}
	// 2. check annotation ovn subnet
	if pod.Annotations[util.RoutedAnnotation] != "true" {
		return true, nil
	}
	// 3. check multus subnet
	attachmentNets, err := c.getPodAttachmentNet(pod)
	if err != nil {
		klog.Error(err)
		return false, err
	}

	podName := c.getNameByPod(pod)
	for _, n := range attachmentNets {
		if pod.Annotations[fmt.Sprintf(util.RoutedAnnotationTemplate, n.ProviderName)] != "true" {
			return true, nil
		}
		if n.DisableIPAM {
			continue
		}
		if n.PortName != "" {
			continue
		}
		ipName := ovs.PodNameToPortName(podName, pod.Namespace, n.ProviderName)
		if _, err = c.ipsLister.Get(ipName); err != nil {
			if !k8serrors.IsNotFound(err) {
				err = fmt.Errorf("failed to get ip %s: %w", ipName, err)
				klog.Error(err)
				return false, err
			}
			klog.Infof("ip %s not found", ipName)
			// need to sync to create ip
			return true, nil
		}
	}
	return false, nil
}

func needRouteSubnets(pod *v1.Pod, nets []*kubeovnNet) []*kubeovnNet {
	if !isPodAlive(pod) {
		return nil
	}

	if pod.Annotations == nil {
		return nets
	}

	result := make([]*kubeovnNet, 0, len(nets))
	for _, n := range nets {
		if !isOvnSubnet(n.Subnet) {
			continue
		}

		if pod.Annotations[fmt.Sprintf(util.AllocatedAnnotationTemplate, n.ProviderName)] == "true" && pod.Spec.NodeName != "" {
			if pod.Annotations[fmt.Sprintf(util.RoutedAnnotationTemplate, n.ProviderName)] != "true" {
				result = append(result, n)
			}
		}
	}
	return result
}

func (c *Controller) getPodDefaultSubnet(pod *v1.Pod) (*kubeovnv1.Subnet, error) {
	// ignore to clean its ip crd in existing subnets
	ignoreSubnetNotExist := !pod.DeletionTimestamp.IsZero()

	// check pod annotations
	if lsName := pod.Annotations[util.LogicalSwitchAnnotation]; lsName != "" {
		// annotations only has one default subnet
		subnet, err := c.subnetsLister.Get(lsName)
		if err != nil {
			klog.Errorf("failed to get subnet %s: %v", lsName, err)
			if k8serrors.IsNotFound(err) {
				if ignoreSubnetNotExist {
					klog.Errorf("deleting pod %s/%s default subnet %s already not exist, gc will clean its ip cr", pod.Namespace, pod.Name, lsName)
					return nil, nil
				}
			}
			return nil, err
		}
		return subnet, nil
	}

	ns, err := c.namespacesLister.Get(pod.Namespace)
	if err != nil {
		klog.Errorf("failed to get namespace %s: %v", pod.Namespace, err)
		return nil, err
	}
	if len(ns.Annotations) == 0 {
		err = fmt.Errorf("namespace %s network annotations is empty", ns.Name)
		klog.Error(err)
		return nil, err
	}

	subnetNames := ns.Annotations[util.LogicalSwitchAnnotation]
	for subnetName := range strings.SplitSeq(subnetNames, ",") {
		if subnetName == "" {
			err = fmt.Errorf("namespace %s default logical switch is not found", ns.Name)
			klog.Error(err)
			return nil, err
		}
		subnet, err := c.subnetsLister.Get(subnetName)
		if err != nil {
			klog.Errorf("failed to get subnet %s: %v", subnetName, err)
			if k8serrors.IsNotFound(err) {
				if ignoreSubnetNotExist {
					klog.Errorf("deleting pod %s/%s namespace subnet %s already not exist, gc will clean its ip cr", pod.Namespace, pod.Name, subnetName)
					// ip name is unique, it is ok if any subnet release it
					// gc will handle their ip cr, if all subnets are not exist
					continue
				}
			}
			return nil, err
		}

		switch subnet.Spec.Protocol {
		case kubeovnv1.ProtocolDual:
			if subnet.Status.V6AvailableIPs == 0 && !c.podCanUseExcludeIPs(pod, subnet) {
				klog.Infof("there's no available ipv6 address in subnet %s, try next one", subnet.Name)
				continue
			}
			fallthrough
		case kubeovnv1.ProtocolIPv4:
			if subnet.Status.V4AvailableIPs == 0 && !c.podCanUseExcludeIPs(pod, subnet) {
				klog.Infof("there's no available ipv4 address in subnet %s, try next one", subnet.Name)
				continue
			}
		case kubeovnv1.ProtocolIPv6:
			if subnet.Status.V6AvailableIPs == 0 && !c.podCanUseExcludeIPs(pod, subnet) {
				klog.Infof("there's no available ipv6 address in subnet %s, try next one", subnet.Name)
				continue
			}
		}
		return subnet, nil
	}
	return nil, ipam.ErrNoAvailable
}

func (c *Controller) podCanUseExcludeIPs(pod *v1.Pod, subnet *kubeovnv1.Subnet) bool {
	if ipAddr := pod.Annotations[util.IPAddressAnnotation]; ipAddr != "" {
		return c.checkIPsInExcludeList(ipAddr, subnet.Spec.ExcludeIps, subnet.Spec.CIDRBlock)
	}
	if ipPool := pod.Annotations[util.IPPoolAnnotation]; ipPool != "" {
		return c.checkIPsInExcludeList(ipPool, subnet.Spec.ExcludeIps, subnet.Spec.CIDRBlock)
	}

	return false
}

func (c *Controller) checkIPsInExcludeList(ips string, excludeIPs []string, cidr string) bool {
	expandedExcludeIPs := util.ExpandExcludeIPs(excludeIPs, cidr)

	for ipAddr := range strings.SplitSeq(strings.TrimSpace(ips), ",") {
		ipAddr = strings.TrimSpace(ipAddr)
		if ipAddr == "" {
			continue
		}

		for _, excludeIP := range expandedExcludeIPs {
			if util.ContainsIPs(excludeIP, ipAddr) {
				klog.V(3).Infof("IP %s is found in exclude IP %s, allowing allocation", ipAddr, excludeIP)
				return true
			}
		}
	}
	return false
}

type providerType int

const (
	providerTypeIPAM providerType = iota
	providerTypeOriginal
)

type kubeovnNet struct {
	DisableIPAM        bool
	Type               providerType
	ProviderName       string
	PortName           string
	Subnet             *kubeovnv1.Subnet
	IsDefault          bool
	AllowLiveMigration bool
	IPRequest          string
	MacRequest         string
}

func (c *Controller) getPodAttachmentNet(pod *v1.Pod) ([]*kubeovnNet, error) {
	var multusNets []*nadv1.NetworkSelectionElement
	defaultAttachNetworks := pod.Annotations[util.DefaultNetworkAnnotation]
	if defaultAttachNetworks != "" {
		attachments, err := nadutils.ParseNetworkAnnotation(defaultAttachNetworks, pod.Namespace)
		if err != nil {
			klog.Errorf("failed to parse default attach net for pod '%s', %v", pod.Name, err)
			return nil, err
		}
		multusNets = attachments
	}

	attachNetworks := pod.Annotations[nadv1.NetworkAttachmentAnnot]
	if attachNetworks != "" {
		attachments, err := nadutils.ParseNetworkAnnotation(attachNetworks, pod.Namespace)
		if err != nil {
			klog.Errorf("failed to parse attach net for pod '%s', %v", pod.Name, err)
			return nil, err
		}
		multusNets = append(multusNets, attachments...)
	}
	if len(multusNets) == 0 {
		// Cheap path for pods without attachments: the subnet list below is only used to
		// resolve attachment providers.
		return []*kubeovnNet{}, nil
	}
	subnets, err := c.subnetsLister.List(labels.Everything())
	if err != nil {
		klog.Errorf("failed to list subnets: %v", err)
		return nil, err
	}

	// ignore to return all existing subnets to clean its ip crd
	ignoreSubnetNotExist := !pod.DeletionTimestamp.IsZero()

	result := make([]*kubeovnNet, 0, len(multusNets))
	for _, attach := range multusNets {
		network, err := c.netAttachLister.NetworkAttachmentDefinitions(attach.Namespace).Get(attach.Name)
		if err != nil {
			klog.Errorf("failed to get net-attach-def %s, %v", attach.Name, err)
			if k8serrors.IsNotFound(err) && ignoreSubnetNotExist {
				// NAD deleted before pod, find subnet for cleanup
				providerName := fmt.Sprintf("%s.%s.%s", attach.Name, attach.Namespace, util.OvnProvider)
				subnetName := pod.Annotations[fmt.Sprintf(util.LogicalSwitchAnnotationTemplate, providerName)]
				if subnetName == "" {
					for _, subnet := range subnets {
						if subnet.Spec.Provider == providerName {
							subnetName = subnet.Name
							break
						}
					}
				}

				if subnetName == "" {
					klog.Errorf("deleting pod %s/%s net-attach-def %s not found and cannot determine subnet, gc will clean its ip cr", pod.Namespace, pod.Name, attach.Name)
					continue
				}

				subnet, err := c.subnetsLister.Get(subnetName)
				if err != nil {
					klog.Errorf("failed to get subnet %s, %v", subnetName, err)
					if k8serrors.IsNotFound(err) {
						klog.Errorf("deleting pod %s/%s attach subnet %s already not exist, gc will clean its ip cr", pod.Namespace, pod.Name, subnetName)
						continue
					}
					return nil, err
				}

				klog.Infof("pod %s/%s net-attach-def %s not found, using subnet %s for cleanup", pod.Namespace, pod.Name, attach.Name, subnetName)
				result = append(result, &kubeovnNet{
					Type:         providerTypeIPAM,
					ProviderName: providerName,
					Subnet:       subnet,
					IsDefault:    util.IsDefaultNet(pod.Annotations[util.DefaultNetworkAnnotation], attach),
				})
				continue
			}
			return nil, err
		}

		if network.Spec.Config == "" {
			continue
		}

		data := []byte(network.Spec.Config)
		netCfg, err := loadNetConf(data)
		if err != nil {
			klog.Errorf("failed to load config of net-attach-def %s, %v", attach.Name, err)
			return nil, err
		}

		// allocate kubeovn network
		var providerName string
		if util.IsOvnNetwork(netCfg) {
			disableIPAM, err := attachmentIPAMDisabled(data, netCfg)
			if err != nil {
				klog.Errorf("invalid disableIPAM in net-attach-def %s/%s for pod %s/%s: %v", attach.Namespace, attach.Name, pod.Namespace, pod.Name, err)
				return nil, err
			}
			allowLiveMigration := false
			isDefault := util.IsDefaultNet(pod.Annotations[util.DefaultNetworkAnnotation], attach)

			providerName = fmt.Sprintf("%s.%s.%s", attach.Name, attach.Namespace, util.OvnProvider)
			portSelected := c.config != nil && c.config.EnablePort && pod.Annotations[fmt.Sprintf(util.PortAnnotationTemplate, providerName)] != ""
			if pod.Annotations[kubevirtv1.MigrationJobNameAnnotation] != "" {
				allowLiveMigration = true
			}

			subnetName := pod.Annotations[fmt.Sprintf(util.LogicalSwitchAnnotationTemplate, providerName)]
			if subnetName == "" {
				for _, subnet := range subnets {
					if subnet.Spec.Provider == providerName {
						subnetName = subnet.Name
						break
					}
				}
			}
			var subnet *kubeovnv1.Subnet
			if subnetName == "" && !portSelected {
				// attachment network not specify subnet, use pod default subnet or namespace subnet
				subnet, err = c.getPodDefaultSubnet(pod)
				if err != nil {
					klog.Errorf("failed to pod default subnet, %v", err)
					if k8serrors.IsNotFound(err) {
						if ignoreSubnetNotExist {
							klog.Errorf("deleting pod %s/%s attach subnet %s already not exist, gc will clean its ip cr", pod.Namespace, pod.Name, subnetName)
							continue
						}
					}
					return nil, err
				}
				// default subnet may change after pod restart
				klog.Infof("pod %s/%s attachment network %s use default subnet %s", pod.Namespace, pod.Name, attach.Name, subnet.Name)
			} else if subnetName != "" {
				subnet, err = c.subnetsLister.Get(subnetName)
				if err != nil {
					klog.Errorf("failed to get subnet %s, %v", subnetName, err)
					if k8serrors.IsNotFound(err) {
						if ignoreSubnetNotExist {
							klog.Errorf("deleting pod %s/%s attach subnet %s already not exist, gc will clean its ip cr", pod.Namespace, pod.Name, subnetName)
							// just continue to next attach subnet
							// ip name is unique, so it is ok if the other subnet release it
							continue
						}
					}
					return nil, err
				}
			}

			ret := &kubeovnNet{
				Type:               providerTypeOriginal,
				ProviderName:       providerName,
				Subnet:             subnet,
				IsDefault:          isDefault,
				AllowLiveMigration: allowLiveMigration,
				DisableIPAM:        disableIPAM,
				MacRequest:         attach.MacRequest,
				IPRequest:          strings.Join(attach.IPRequest, ","),
			}
			result = append(result, ret)
		} else {
			providerName = fmt.Sprintf("%s.%s", attach.Name, attach.Namespace)
			matched := false
			for _, subnet := range subnets {
				if subnet.Spec.Provider == providerName {
					result = append(result, &kubeovnNet{
						Type:         providerTypeIPAM,
						ProviderName: providerName,
						Subnet:       subnet,
						MacRequest:   attach.MacRequest,
						IPRequest:    strings.Join(attach.IPRequest, ","),
					})
					matched = true
					break
				}
			}
			if c.config != nil && c.config.EnablePort && !matched && pod.Annotations[fmt.Sprintf(util.PortAnnotationTemplate, providerName)] != "" {
				result = append(result, &kubeovnNet{
					Type:         providerTypeIPAM,
					ProviderName: providerName,
					MacRequest:   attach.MacRequest,
					IPRequest:    strings.Join(attach.IPRequest, ","),
				})
			}
		}
	}
	return result, nil
}

func (c *Controller) validatePodIP(podName, subnetName, ipv4, ipv6 string) (bool, bool, error) {
	subnet, err := c.subnetsLister.Get(subnetName)
	if err != nil {
		klog.Errorf("failed to get subnet %s: %v", subnetName, err)
		return false, false, err
	}

	if subnet.Spec.Vlan == "" && subnet.Spec.Vpc == c.config.ClusterRouter {
		nodes, err := c.nodesLister.List(labels.Everything())
		if err != nil {
			klog.Errorf("failed to list nodes: %v", err)
			return false, false, err
		}

		for _, node := range nodes {
			nodeIPv4, nodeIPv6 := util.GetNodeInternalIP(*node)
			if ipv4 != "" && ipv4 == nodeIPv4 {
				klog.Errorf("IP address (%s) assigned to pod %s is the same with internal IP address of node %s, reallocating...", ipv4, podName, node.Name)
				return false, true, nil
			}
			if ipv6 != "" && ipv6 == nodeIPv6 {
				klog.Errorf("IP address (%s) assigned to pod %s is the same with internal IP address of node %s, reallocating...", ipv6, podName, node.Name)
				return true, false, nil
			}
		}
	}

	return true, true, nil
}

func (c *Controller) acquireAddress(pod *v1.Pod, podNet *kubeovnNet) (string, string, string, *kubeovnv1.Subnet, error) {
	if podNet.DisableIPAM {
		if podNet.IPRequest != "" || pod.Annotations[fmt.Sprintf(util.IPAddressAnnotationTemplate, podNet.ProviderName)] != "" {
			return "", "", "", nil, fmt.Errorf("pod %s/%s requests an IP on provider %s with disableIPAM", pod.Namespace, pod.Name, podNet.ProviderName)
		}
		mac := pod.Annotations[fmt.Sprintf(util.MacAddressAnnotationTemplate, podNet.ProviderName)]
		if mac == "" {
			mac = podNet.MacRequest
		}
		if mac == "" {
			mac = util.GenerateMac()
		} else if _, err := net.ParseMAC(mac); err != nil {
			return "", "", "", nil, fmt.Errorf("invalid MAC %q on pod %s/%s provider %s: %w", mac, pod.Namespace, pod.Name, podNet.ProviderName, err)
		}
		return "", "", mac, podNet.Subnet, nil
	}
	podName := c.getNameByPod(pod)
	key := fmt.Sprintf("%s/%s", pod.Namespace, podName)
	portName := ovs.PodNameToPortName(podName, pod.Namespace, podNet.ProviderName)

	var checkVMPod bool
	isStsPod, _, _ := isStatefulSetPod(pod)
	// if pod has static vip
	vipName := pod.Annotations[util.VipAnnotation]
	if vipName != "" {
		vip, err := c.virtualIpsLister.Get(vipName)
		if err != nil {
			klog.Errorf("failed to get static vip '%s', %v", vipName, err)
			return "", "", "", podNet.Subnet, err
		}
		if c.config.EnableKeepVMIP {
			checkVMPod, _ = isVMPod(pod)
		}
		if err = c.podReuseVip(vipName, portName, isStsPod || checkVMPod); err != nil {
			return "", "", "", podNet.Subnet, err
		}
		return vip.Status.V4ip, vip.Status.V6ip, vip.Status.Mac, podNet.Subnet, nil
	}

	var macPointer *string
	if isOvnSubnet(podNet.Subnet) {
		annoMAC := pod.Annotations[fmt.Sprintf(util.MacAddressAnnotationTemplate, podNet.ProviderName)]
		if annoMAC != "" {
			if _, err := net.ParseMAC(annoMAC); err != nil {
				return "", "", "", podNet.Subnet, err
			}
			macPointer = &annoMAC
		}
	} else {
		macPointer = ptr.To("")
	}

	var err error
	var nsNets []*kubeovnNet
	ippoolStr := pod.Annotations[fmt.Sprintf(util.IPPoolAnnotationTemplate, podNet.ProviderName)]
	subnetStr := pod.Annotations[fmt.Sprintf(util.LogicalSwitchAnnotationTemplate, podNet.ProviderName)]

	// Prepare nsNets based on subnet annotation
	if subnetStr != "" {
		nsNets = []*kubeovnNet{podNet}
	} else if nsNets, err = c.getNsAvailableSubnets(pod, podNet); err != nil {
		klog.Errorf("failed to get available subnets for pod %s/%s, %v", pod.Namespace, pod.Name, err)
		return "", "", "", podNet.Subnet, err
	}

	if ippoolStr == "" && podNet.IsDefault {
		// no ippool specified by pod annotation, use namespace ippools or ippools in the subnet specified by pod annotation
		ns, err := c.namespacesLister.Get(pod.Namespace)
		if err != nil {
			klog.Errorf("failed to get namespace %s: %v", pod.Namespace, err)
			return "", "", "", podNet.Subnet, err
		}
		subnetNames := make([]string, 0, len(nsNets))
		for _, net := range nsNets {
			if net.Subnet.Name == subnetStr {
				// allocate from ippools in the subnet specified by pod annotation
				podNet.Subnet = net.Subnet
				subnetNames = []string{net.Subnet.Name}
				break
			}
			subnetNames = append(subnetNames, net.Subnet.Name)
		}

		if subnetStr == "" || slices.Contains(subnetNames, subnetStr) {
			// no subnet specified by pod annotation or specified subnet is in namespace subnets
			if ipPoolList, ok := ns.Annotations[util.IPPoolAnnotation]; ok {
				for ipPoolName := range strings.SplitSeq(ipPoolList, ",") {
					ippool, err := c.ippoolLister.Get(ipPoolName)
					if err != nil {
						klog.Errorf("failed to get ippool %s: %v", ipPoolName, err)
						return "", "", "", podNet.Subnet, err
					}

					switch podNet.Subnet.Spec.Protocol {
					case kubeovnv1.ProtocolDual:
						if ippool.Status.V4AvailableIPs.Int64() == 0 || ippool.Status.V6AvailableIPs.Int64() == 0 {
							continue
						}
					case kubeovnv1.ProtocolIPv4:
						if ippool.Status.V4AvailableIPs.Int64() == 0 {
							continue
						}

					default:
						if ippool.Status.V6AvailableIPs.Int64() == 0 {
							continue
						}
					}

					for _, net := range nsNets {
						if net.Subnet.Name == ippool.Spec.Subnet && slices.Contains(subnetNames, net.Subnet.Name) {
							ippoolStr = ippool.Name
							podNet.Subnet = net.Subnet
							break
						}
					}
					if ippoolStr != "" {
						break
					}
				}
				if ippoolStr == "" {
					klog.Infof("no available ippool in subnet(s) %s for pod %s/%s", strings.Join(subnetNames, ","), pod.Namespace, pod.Name)
					return "", "", "", podNet.Subnet, ipam.ErrNoAvailable
				}
			}
		}
	}

	// Random allocate
	if pod.Annotations[fmt.Sprintf(util.IPAddressAnnotationTemplate, podNet.ProviderName)] == "" &&
		ippoolStr == "" {
		var skippedAddrs []string
		for {
			allocation, err := c.portManager.Allocate(portmgr.AllocateRequest{
				Key:              key,
				PortName:         portName,
				Subnet:           podNet.Subnet.Name,
				MACAddress:       macPointer,
				SkippedAddresses: skippedAddrs,
				CheckConflict:    !podNet.AllowLiveMigration,
			})
			if err != nil {
				klog.Error(err)
				return "", "", "", podNet.Subnet, err
			}
			ipv4, ipv6, mac := allocation.V4IPAddress, allocation.V6IPAddress, allocation.MACAddress
			ipv4OK, ipv6OK, err := c.validatePodIP(pod.Name, podNet.Subnet.Name, ipv4, ipv6)
			if err != nil {
				klog.Error(err)
				return "", "", "", podNet.Subnet, err
			}
			if ipv4OK && ipv6OK {
				return ipv4, ipv6, mac, podNet.Subnet, nil
			}

			if !ipv4OK {
				skippedAddrs = append(skippedAddrs, ipv4)
			}
			if !ipv6OK {
				skippedAddrs = append(skippedAddrs, ipv6)
			}
		}
	}

	return c.acquireStaticAddressHelper(pod, podNet, portName, macPointer, ippoolStr, nsNets, isStsPod, key)
}

func (c *Controller) acquirePortAddress(pod *v1.Pod, podNet *kubeovnNet) (string, string, string, *kubeovnv1.Subnet, error) {
	port, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), podNet.PortName, metav1.GetOptions{})
	if err != nil {
		return "", "", "", podNet.Subnet, fmt.Errorf("get port %s: %w", podNet.PortName, err)
	}
	subnet, err := c.subnetsLister.Get(port.Spec.Subnet)
	if err != nil {
		return "", "", "", podNet.Subnet, fmt.Errorf("get subnet %s for port %s: %w", port.Spec.Subnet, port.Name, err)
	}
	providerMatches := subnet.Spec.Provider == podNet.ProviderName ||
		(podNet.ProviderName == util.OvnProvider && subnet.Spec.Provider == "")
	if !providerMatches {
		return "", "", "", podNet.Subnet, fmt.Errorf("port %s subnet %s provider %s does not match pod provider %s", port.Name, subnet.Name, subnet.Spec.Provider, podNet.ProviderName)
	}
	if !subnet.Status.IsReady() {
		return "", "", "", podNet.Subnet, fmt.Errorf("subnet %s for port %s is not ready", subnet.Name, port.Name)
	}
	port, err = c.claimPortForPod(port.Name, pod, podNet.ProviderName)
	if err != nil {
		return "", "", "", podNet.Subnet, err
	}
	podNet.Subnet = subnet
	return port.Status.V4IPAddress, port.Status.V6IPAddress, port.Status.MACAddress, subnet, nil
}

func (c *Controller) acquireStaticAddressHelper(pod *v1.Pod, podNet *kubeovnNet, portName string, macPointer *string, ippoolStr string, nsNets []*kubeovnNet, isStsPod bool, key string) (string, string, string, *kubeovnv1.Subnet, error) {
	var v4IP, v6IP, mac string
	var err error

	// Static allocate
	if ipStr := pod.Annotations[fmt.Sprintf(util.IPAddressAnnotationTemplate, podNet.ProviderName)]; ipStr != "" {
		for _, net := range nsNets {
			v4IP, v6IP, mac, err = c.acquireStaticAddress(key, portName, ipStr, macPointer, net.Subnet.Name, net.AllowLiveMigration)
			if err == nil {
				return v4IP, v6IP, mac, net.Subnet, nil
			}
		}
		return v4IP, v6IP, mac, podNet.Subnet, err
	}

	// IPPool allocate
	if ippoolStr != "" {
		var ipPool []string
		if strings.ContainsRune(ippoolStr, ';') {
			ipPool = strings.Split(ippoolStr, ";")
		} else {
			ipPool = strings.Split(ippoolStr, ",")
			if len(ipPool) == 2 && util.CheckProtocol(ipPool[0]) != util.CheckProtocol(ipPool[1]) {
				ipPool = []string{ippoolStr}
			}
		}
		for i, ip := range ipPool {
			ipPool[i] = strings.TrimSpace(ip)
		}

		if len(ipPool) == 1 && (!strings.ContainsRune(ipPool[0], ',') && net.ParseIP(ipPool[0]) == nil) {
			var skippedAddrs []string
			pool, err := c.ippoolLister.Get(ipPool[0])
			if err != nil {
				klog.Errorf("failed to get ippool %s: %v", ipPool[0], err)
				return "", "", "", podNet.Subnet, err
			}
			for {
				allocation, err := c.portManager.Allocate(portmgr.AllocateRequest{
					Key:              key,
					PortName:         portName,
					Subnet:           pool.Spec.Subnet,
					Pool:             ipPool[0],
					MACAddress:       macPointer,
					SkippedAddresses: skippedAddrs,
					CheckConflict:    !podNet.AllowLiveMigration,
				})
				if err != nil {
					klog.Error(err)
					return "", "", "", podNet.Subnet, err
				}
				ipv4, ipv6, mac := allocation.V4IPAddress, allocation.V6IPAddress, allocation.MACAddress
				ipv4OK, ipv6OK, err := c.validatePodIP(pod.Name, podNet.Subnet.Name, ipv4, ipv6)
				if err != nil {
					klog.Error(err)
					return "", "", "", podNet.Subnet, err
				}
				if ipv4OK && ipv6OK {
					return ipv4, ipv6, mac, podNet.Subnet, nil
				}

				if !ipv4OK {
					skippedAddrs = append(skippedAddrs, ipv4)
				}
				if !ipv6OK {
					skippedAddrs = append(skippedAddrs, ipv6)
				}
			}
		}

		if !isStsPod {
			for _, net := range nsNets {
				for _, staticIP := range ipPool {
					var checkIP string
					ipProtocol := util.CheckProtocol(staticIP)
					if ipProtocol == kubeovnv1.ProtocolDual {
						checkIP = strings.Split(staticIP, ",")[0]
					} else {
						checkIP = staticIP
					}

					if assignedPod, ok := c.ipam.IsIPAssignedToOtherPod(checkIP, net.Subnet.Name, key); ok {
						klog.Errorf("static address %s for %s has been assigned to %s", staticIP, key, assignedPod)
						continue
					}

					v4IP, v6IP, mac, err = c.acquireStaticAddress(key, portName, staticIP, macPointer, net.Subnet.Name, net.AllowLiveMigration)
					if err == nil {
						return v4IP, v6IP, mac, net.Subnet, nil
					}
				}
			}
			klog.Errorf("acquire address from ippool %s for %s failed, %v", ippoolStr, key, err)
		} else {
			tempStrs := strings.Split(pod.Name, "-")
			numStr := tempStrs[len(tempStrs)-1]
			index, _ := strconv.Atoi(numStr)

			if index < len(ipPool) {
				for _, net := range nsNets {
					v4IP, v6IP, mac, err = c.acquireStaticAddress(key, portName, ipPool[index], macPointer, net.Subnet.Name, net.AllowLiveMigration)
					if err == nil {
						return v4IP, v6IP, mac, net.Subnet, nil
					}
				}
				klog.Errorf("acquire address %s for %s failed, %v", ipPool[index], key, err)
			}
		}
	}
	klog.Errorf("allocate address for %s failed, return NoAvailableAddress", key)
	return "", "", "", podNet.Subnet, ipam.ErrNoAvailable
}

func (c *Controller) acquireStaticAddress(key, nicName, ip string, mac *string, subnet string, liveMigration bool) (string, string, string, error) {
	var v4IP, v6IP, macStr string
	var err error
	for ipStr := range strings.SplitSeq(ip, ",") {
		if net.ParseIP(ipStr) == nil {
			return "", "", "", fmt.Errorf("failed to parse IP %s", ipStr)
		}
	}

	v4Req, v6Req := util.SplitStringIP(ip)
	allocation, err := c.portManager.Allocate(portmgr.AllocateRequest{
		Key:           key,
		PortName:      nicName,
		Subnet:        subnet,
		V4IPAddress:   v4Req,
		V6IPAddress:   v6Req,
		MACAddress:    mac,
		CheckConflict: !liveMigration,
	})
	if err != nil {
		klog.Errorf("failed to get static ip %v, mac %v, subnet %v, err %v", ip, mac, subnet, err)
		return "", "", "", err
	}
	v4IP, v6IP, macStr = allocation.V4IPAddress, allocation.V6IPAddress, allocation.MACAddress
	return v4IP, v6IP, macStr, nil
}

func appendCheckPodNetToDel(c *Controller, pod *v1.Pod, ownerRefName, ownerRefKind string) (bool, []string, error) {
	// subnet for ns has been changed, and statefulset/vm pod's ip is not in the range of subnet's cidr anymore
	podNs, err := c.namespacesLister.Get(pod.Namespace)
	if err != nil {
		klog.Errorf("failed to get namespace %s, %v", pod.Namespace, err)
		return false, nil, err
	}

	var ownerRefAnnotations map[string]string
	switch ownerRefKind {
	case util.KindStatefulSet:
		ss, err := c.config.KubeClient.AppsV1().StatefulSets(pod.Namespace).Get(context.Background(), ownerRefName, metav1.GetOptions{})
		if err != nil {
			if k8serrors.IsNotFound(err) {
				klog.Infof("Statefulset %s is not found", ownerRefName)
				return true, nil, nil
			}
			klog.Errorf("failed to get StatefulSet %s, %v", ownerRefName, err)
			return false, nil, err
		}
		if ss.Spec.Template.Annotations != nil {
			ownerRefAnnotations = ss.Spec.Template.Annotations
		}

	case util.KindVirtualMachineInstance:
		vm, err := c.config.KubevirtClient.VirtualMachine(pod.Namespace).Get(context.Background(), ownerRefName, metav1.GetOptions{})
		if err != nil {
			if k8serrors.IsNotFound(err) {
				klog.Infof("VirtualMachine %s is not found", ownerRefName)
				return true, nil, nil
			}
			klog.Errorf("failed to get VirtualMachine %s, %v", ownerRefName, err)
			return false, nil, err
		}
		if vm.Spec.Template != nil &&
			vm.Spec.Template.ObjectMeta.Annotations != nil {
			ownerRefAnnotations = vm.Spec.Template.ObjectMeta.Annotations
		}
	}

	var ipcrToDelete []string
	if defaultIPCRName := appendCheckPodNonMultusNetToDel(c, pod, ownerRefName, ownerRefAnnotations, podNs); defaultIPCRName != "" {
		ipcrToDelete = append(ipcrToDelete, defaultIPCRName)
	}

	if multusIPCRNames := appendCheckPodMultusNetToDel(c, pod, ownerRefName, ownerRefAnnotations); len(multusIPCRNames) != 0 {
		ipcrToDelete = append(ipcrToDelete, multusIPCRNames...)
	}

	return false, ipcrToDelete, nil
}

func appendCheckPodNonMultusNetToDel(c *Controller, pod *v1.Pod, ownerRefName string, ownerRefAnnotations map[string]string, podNs *v1.Namespace) string {
	podDefaultSwitch := strings.TrimSpace(pod.Annotations[util.LogicalSwitchAnnotation])
	if podDefaultSwitch != "" {
		ownerRefSubnet := ownerRefAnnotations[util.LogicalSwitchAnnotation]
		defaultIPCRName := ovs.PodNameToPortName(ownerRefName, pod.Namespace, util.OvnProvider)
		if ownerRefSubnet == "" {
			nsSubnetNames := podNs.Annotations[util.LogicalSwitchAnnotation]
			// check if pod use the subnet of its ns
			if nsSubnetNames != "" && !slices.Contains(strings.Split(nsSubnetNames, ","), podDefaultSwitch) {
				klog.Infof("ns %s annotation subnet is %s, which is inconstant with subnet for pod %s, delete pod", pod.Namespace, nsSubnetNames, pod.Name)
				return defaultIPCRName
			}
		} else {
			podIP := pod.Annotations[util.IPAddressAnnotation]
			if shouldCleanPodNet(c, pod, ownerRefName, ownerRefSubnet, podDefaultSwitch, podIP) {
				return defaultIPCRName
			}
		}
	}
	return ""
}

func appendCheckPodMultusNetToDel(c *Controller, pod *v1.Pod, ownerRefName string, ownerRefAnnotations map[string]string) []string {
	var multusIPCRNames []string
	attachmentNets, _ := c.getPodAttachmentNet(pod)
	for _, attachmentNet := range attachmentNets {
		ipCRName := ovs.PodNameToPortName(ownerRefName, pod.Namespace, attachmentNet.ProviderName)
		podSwitch := strings.TrimSpace(pod.Annotations[fmt.Sprintf(util.LogicalSwitchAnnotationTemplate, attachmentNet.ProviderName)])
		ownerRefSubnet := ownerRefAnnotations[fmt.Sprintf(util.LogicalSwitchAnnotationTemplate, attachmentNet.ProviderName)]
		podIP := pod.Annotations[fmt.Sprintf(util.IPAddressAnnotationTemplate, attachmentNet.ProviderName)]
		if shouldCleanPodNet(c, pod, ownerRefName, ownerRefSubnet, podSwitch, podIP) {
			multusIPCRNames = append(multusIPCRNames, ipCRName)
		}
	}
	return multusIPCRNames
}

func shouldCleanPodNet(c *Controller, pod *v1.Pod, ownerRefName, ownerRefSubnet, podSwitch, podIP string) bool {
	// subnet cidr has been changed, and statefulset pod's ip is not in the range of subnet's cidr anymore
	podSubnet, err := c.subnetsLister.Get(podSwitch)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			klog.Infof("subnet %s not found for pod %s/%s, not auto clean ip", podSwitch, pod.Namespace, pod.Name)
			return false
		}
		klog.Errorf("failed to get subnet %s, %v, not auto clean ip", podSwitch, err)
		return false
	}
	if podSubnet == nil {
		// TODO: remove: CRD get interface will retrun a nil subnet ?
		klog.Errorf("pod %s/%s subnet %s is nil, not auto clean ip", pod.Namespace, pod.Name, podSwitch)
		return false
	}
	if podIP == "" {
		// delete pod just after it created < 1ms
		klog.Infof("pod %s/%s annotaions has no ip address, not auto clean ip", pod.Namespace, pod.Name)
		return false
	}
	podSubnetCidr := podSubnet.Spec.CIDRBlock
	if podSubnetCidr == "" {
		// subnet spec cidr changed by user
		klog.Errorf("invalid pod subnet %s empty cidr %s, not auto clean ip", podSwitch, podSubnetCidr)
		return false
	}
	if !util.CIDRContainIP(podSubnetCidr, podIP) {
		klog.Infof("pod's ip %s is not in the range of subnet %s, delete pod", podIP, podSubnet.Name)
		return true
	}
	// subnet of ownerReference(sts/vm) has been changed, it needs to handle delete pod and create port on the new logical switch
	if ownerRefSubnet != "" && podSubnet.Name != ownerRefSubnet {
		klog.Infof("Subnet of owner %s has been changed from %s to %s, delete pod %s/%s", ownerRefName, podSubnet.Name, ownerRefSubnet, pod.Namespace, pod.Name)
		return true
	}

	return false
}

func isVMPod(pod *v1.Pod) (bool, string) {
	for _, owner := range pod.OwnerReferences {
		// The name of vmi is consistent with vm's name.
		if owner.Kind == util.KindVirtualMachineInstance &&
			strings.HasPrefix(owner.APIVersion, kubevirtv1.SchemeGroupVersion.Group+"/") {
			return true, owner.Name
		}
	}
	return false, ""
}

// aliveVMSiblingOf finds another alive virt-launcher pod of the same VMI, or nil.
//
// The lookup is narrowed to the VMI's own pods through kubevirt.io/created-by, the label kubevirt
// puts on every virt-launcher pod (the migration target included, both are rendered by the same
// template) and the one its own migration anti-affinity selects on. It is applied only when the pod
// being processed carries the label: both pods come from the same kubevirt version, so a pod
// without it means its sibling may lack it as well, and reading "no sibling" out of that would wipe
// the port groups of a live VM pod -- the very failure this guard exists to prevent. Without the
// label the whole namespace is listed, which is what the guard did before.
func (c *Controller) aliveVMSiblingOf(pod *v1.Pod, vmName string) (*v1.Pod, error) {
	selector := labels.Everything()
	if createdBy := pod.Labels[kubevirtv1.CreatedByLabel]; createdBy != "" {
		selector = labels.SelectorFromSet(labels.Set{kubevirtv1.CreatedByLabel: createdBy})
	}
	pods, err := c.podsLister.Pods(pod.Namespace).List(selector)
	if err != nil {
		return nil, err
	}
	return aliveSiblingVMPod(pods, vmName, pod.Name), nil
}

// aliveSiblingVMPod returns an alive virt-launcher pod owned by the VMI vmName
// other than excludePodName, or nil. It decides whether a VM LSP's port-group
// memberships are still owned by a running sibling (e.g. a live-migration
// destination) while a completed/GC'd source pod is being processed. The pod
// itself is returned rather than a bool because it is the one that has to
// re-assert those memberships.
func aliveSiblingVMPod(pods []*v1.Pod, vmName, excludePodName string) *v1.Pod {
	for _, p := range pods {
		if p == nil || p.Name == excludePodName {
			continue
		}
		isVM, name := isVMPod(p)
		if !isVM || name != vmName {
			continue
		}
		if isPodAlive(p) {
			return p
		}
	}
	return nil
}

// clearRoutedPatch builds the patch that makes pod re-run its routed reconcile: the routed
// annotation of every OVN network it has already routed is removed. An empty patch means there is
// nothing to re-run (no OVN network, or the pod has not been routed yet and its reconcile is still
// pending anyway).
func clearRoutedPatch(pod *v1.Pod, nets []*kubeovnNet) util.KVPatch {
	patch := util.KVPatch{}
	for _, net := range nets {
		if !isOvnSubnet(net.Subnet) {
			continue
		}
		key := fmt.Sprintf(util.RoutedAnnotationTemplate, net.ProviderName)
		if pod.Annotations[key] != "true" {
			continue
		}
		patch[key] = nil
	}
	return patch
}

// resetVMPodRouted drops the routed annotation of every OVN network the pod has already routed, so
// its own reconcile re-asserts its port-group memberships. That reconcile is gated on this
// annotation (needRouteSubnets), which is why enqueuing an already-routed pod is a no-op. The patch
// is also what enqueues it: its update event reaches the add/update worker (enqueueUpdatePod), so no
// explicit enqueue is needed here. The inspection loop clears this annotation the same way to
// recover a pod whose OVN state drifted.
//
// It reports whether the pod still exists. One that disappeared between the sibling lookup and the
// patch is owned by its own delete handler, and the caller must not act on its node.
func (c *Controller) resetVMPodRouted(pod *v1.Pod) (bool, error) {
	key := cache.MetaObjectToName(pod).String()
	podNets, err := c.getPodKubeovnNets(pod)
	if err != nil {
		// The pod is there but its networks cannot be resolved, which means its subnet was
		// removed by hand and the VM is broken anyway. Report the error rather than skipping the
		// reset: the delete is retried, so the memberships are re-asserted once the state can be
		// read instead of being left where an aborted migration put them.
		klog.Errorf("failed to get kube-ovn nets of pod %s: %v", key, err)
		return false, err
	}
	patch := clearRoutedPatch(pod, podNets)
	if len(patch) == 0 {
		return true, nil
	}
	if err = util.PatchAnnotations(c.config.KubeClient.CoreV1().Pods(pod.Namespace), pod.Name, patch); err != nil {
		if k8serrors.IsNotFound(err) {
			return false, nil
		}
		klog.Errorf("failed to reset routed annotations of pod %s: %v", key, err)
		return false, err
	}
	return true, nil
}

// alignVMIPNodeName points the IP records of a VM at the node that runs it now. The IP CR is
// written with the node of whichever pod was allocated (createOrUpdateIPCR), and a migration target
// is allocated as soon as it is scheduled, long before the migration can complete: an aborted
// migration therefore leaves the record on a node that no longer runs the VM. The u2o port-group
// sync places every lsp by this field (see addPolicyRouteForU2ONoLoadBalancer in subnet.go), so a
// stale record puts the VM's port back into that node's port group. The pod that is still alive is
// the authority on the right node.
//
// A pod that is alive but not placed yet has no node to offer: its allocation writes the record once
// it is scheduled, and until then the value already there is the best known one -- writing the empty
// name would place the port in a port group named after no node at all.
//
// Known edges, deliberately not handled, neither of them a defect in a running VM:
//
//   - This field is written only by the allocation path and here, so two pods of one VM terminating
//     at once -- both still inside their deletion grace period, so each sees the other alive -- can
//     write two nodes and leave whichever wrote last. It stays inert: in that state no pod runs the
//     VM, the next allocation rewrites the field, and the pod's own reconcile then re-places its
//     port groups. The node-name label shares the fate of the spec above it.
//   - The ports include the VM's attachment networks, so an attachment port that only the terminated
//     pod held keeps a record pointing at the live pod's node until it is deleted together with its
//     lsp (the skip-all decision above, upstream #6666). No placement depends on it in the meantime.
func (c *Controller) alignVMIPNodeName(ports []ovnnb.LogicalSwitchPort, nodeName string) error {
	if nodeName == "" {
		klog.Infof("the vm has no placed virt-launcher pod, leaving its ip records on the node they name")
		return nil
	}
	for _, port := range ports {
		ip, err := c.ipsLister.Get(port.Name)
		if err != nil {
			if k8serrors.IsNotFound(err) {
				continue
			}
			klog.Errorf("failed to get ip %s of vm lsp: %v", port.Name, err)
			return err
		}
		if ip.Spec.NodeName == nodeName && ip.Labels[util.NodeNameLabel] == nodeName {
			continue
		}
		newIP := ip.DeepCopy()
		newIP.Spec.NodeName = nodeName
		if newIP.Labels == nil {
			newIP.Labels = map[string]string{}
		}
		// The label is written with the spec, as createOrUpdateIPCR does: nothing in the
		// controller reads it, it is the operator-facing index of which node holds this IP, and
		// a half-updated record would mislead exactly the migration this function repairs.
		newIP.Labels[util.NodeNameLabel] = nodeName
		patch, err := util.GenerateMergePatchPayload(ip, newIP)
		if err != nil {
			klog.Errorf("failed to generate patch payload for ip %s, %v", ip.Name, err)
			return err
		}
		if _, err = c.config.KubeOvnClient.KubeovnV1().IPs().Patch(context.Background(), ip.Name,
			types.MergePatchType, patch, metav1.PatchOptions{}, ""); err != nil {
			if k8serrors.IsNotFound(err) {
				continue
			}
			klog.Errorf("failed to point ip %s at node %s: %v", ip.Name, nodeName, err)
			return err
		}
		klog.Infof("pointed vm ip %s at node %s", ip.Name, nodeName)
	}
	return nil
}

func isOwnsByTheVM(vmi metav1.Object) (bool, string) {
	for _, owner := range vmi.GetOwnerReferences() {
		if owner.Kind == util.KindVirtualMachine &&
			strings.HasPrefix(owner.APIVersion, kubevirtv1.SchemeGroupVersion.Group+"/") {
			return true, owner.Name
		}
	}
	return false, ""
}

func (c *Controller) isVMToDel(pod *v1.Pod, vmiName string) bool {
	var (
		vmiAlive bool
		vmName   string
	)
	// The vmi is also deleted when pod is deleted, only left vm exists.
	vmi, err := c.config.KubevirtClient.VirtualMachineInstance(pod.Namespace).Get(context.Background(), vmiName, metav1.GetOptions{})
	if err != nil {
		if k8serrors.IsNotFound(err) {
			vmiAlive = false
			// The name of vmi is consistent with vm's name.
			vmName = vmiName
			klog.ErrorS(err, "failed to get vmi, will try to get the vm directly", "name", vmiName)
		} else {
			klog.ErrorS(err, "failed to get vmi", "name", vmiName)
			return false
		}
	} else {
		var ownsByVM bool
		ownsByVM, vmName = isOwnsByTheVM(vmi)
		if !ownsByVM && !vmi.DeletionTimestamp.IsZero() {
			klog.Infof("ephemeral vmi %s is deleting", vmiName)
			return true
		}
		vmiAlive = vmi.DeletionTimestamp.IsZero()
	}

	if vmiAlive {
		return false
	}

	vm, err := c.config.KubevirtClient.VirtualMachine(pod.Namespace).Get(context.Background(), vmName, metav1.GetOptions{})
	if err != nil {
		// the vm has gone
		if k8serrors.IsNotFound(err) {
			klog.ErrorS(err, "failed to get vm", "name", vmName)
			return true
		}
		klog.ErrorS(err, "failed to get vm", "name", vmName)
		return false
	}

	if !vm.DeletionTimestamp.IsZero() {
		klog.Infof("vm %s is deleting", vmName)
		return true
	}
	return false
}

func (c *Controller) getNameByPod(pod *v1.Pod) string {
	if c.config.EnableKeepVMIP {
		if isVMPod, vmName := isVMPod(pod); isVMPod {
			return vmName
		}
	}
	return pod.Name
}

// When subnet's v4availableIPs is 0 but still there's available ip in exclude-ips, the static ip in exclude-ips can be allocated normal.
func (c *Controller) getNsAvailableSubnets(pod *v1.Pod, podNet *kubeovnNet) ([]*kubeovnNet, error) {
	// keep the annotation subnet of the pod in first position
	result := []*kubeovnNet{podNet}

	ns, err := c.namespacesLister.Get(pod.Namespace)
	if err != nil {
		klog.Errorf("failed to get namespace %s, %v", pod.Namespace, err)
		return nil, err
	}
	if ns.Annotations == nil {
		return []*kubeovnNet{}, nil
	}

	subnetNames := ns.Annotations[util.LogicalSwitchAnnotation]
	for subnetName := range strings.SplitSeq(subnetNames, ",") {
		if subnetName == "" || subnetName == podNet.Subnet.Name {
			continue
		}
		subnet, err := c.subnetsLister.Get(subnetName)
		if err != nil {
			klog.Errorf("failed to get subnet %v", err)
			return nil, err
		}

		result = append(result, &kubeovnNet{
			Type:         providerTypeOriginal,
			ProviderName: subnet.Spec.Provider,
			Subnet:       subnet,
		})
	}

	return result, nil
}

func getPodType(pod *v1.Pod) string {
	if ok, _, _ := isStatefulSetPod(pod); ok {
		return util.KindStatefulSet
	}

	if isVMPod, _ := isVMPod(pod); isVMPod {
		return util.KindVirtualMachine
	}
	return ""
}

func (c *Controller) getVirtualIPs(pod *v1.Pod, podNets []*kubeovnNet) map[string]string {
	vipsListMap := make(map[string][]string)
	var vipNamesList []string
	for vipName := range strings.SplitSeq(strings.TrimSpace(pod.Annotations[util.AAPsAnnotation]), ",") {
		if vipName = strings.TrimSpace(vipName); vipName == "" {
			continue
		}
		if !slices.Contains(vipNamesList, vipName) {
			vipNamesList = append(vipNamesList, vipName)
		} else {
			continue
		}
		vip, err := c.virtualIpsLister.Get(vipName)
		if err != nil {
			klog.Errorf("failed to get vip %s, %v", vipName, err)
			continue
		}
		if vip.Spec.Namespace != pod.Namespace || (vip.Status.V4ip == "" && vip.Status.V6ip == "") {
			continue
		}
		for _, podNet := range podNets {
			if podNet.Subnet.Name == vip.Spec.Subnet {
				key := fmt.Sprintf("%s.%s", podNet.Subnet.Name, podNet.ProviderName)
				vipsList := vipsListMap[key]
				if vipsList == nil {
					vipsList = []string{}
				}
				// ipam will ensure the uniqueness of VIP
				if util.IsValidIP(vip.Status.V4ip) {
					vipsList = append(vipsList, vip.Status.V4ip)
				}
				if util.IsValidIP(vip.Status.V6ip) {
					vipsList = append(vipsList, vip.Status.V6ip)
				}

				vipsListMap[key] = vipsList
			}
		}
	}

	for _, podNet := range podNets {
		vipStr := pod.Annotations[fmt.Sprintf(util.PortVipAnnotationTemplate, podNet.ProviderName)]
		if vipStr == "" {
			continue
		}
		key := fmt.Sprintf("%s.%s", podNet.Subnet.Name, podNet.ProviderName)
		vipsList := vipsListMap[key]
		if vipsList == nil {
			vipsList = []string{}
		}

		for vip := range strings.SplitSeq(vipStr, ",") {
			if util.IsValidIP(vip) && !slices.Contains(vipsList, vip) {
				vipsList = append(vipsList, vip)
			}
		}

		vipsListMap[key] = vipsList
	}

	vipsMap := make(map[string]string)
	for key, vipsList := range vipsListMap {
		vipsMap[key] = strings.Join(vipsList, ",")
	}
	return vipsMap
}

func setPodRoutesAnnotation(annotations map[string]string, provider string, routes []request.Route) error {
	key := fmt.Sprintf(util.RoutesAnnotationTemplate, provider)
	if len(routes) == 0 {
		delete(annotations, key)
		return nil
	}

	buf, err := json.Marshal(routes)
	if err != nil {
		err = fmt.Errorf("failed to marshal routes %+v: %w", routes, err)
		klog.Error(err)
		return err
	}
	annotations[key] = string(buf)

	return nil
}

// Check if pod is a VPC NAT gateway using pod annotations
func (c *Controller) checkIsPodVpcNatGw(pod *v1.Pod) (bool, string) {
	if pod == nil {
		return false, ""
	}
	if pod.Annotations == nil {
		return false, ""
	}
	vpcGwName, isVpcNatGw := pod.Annotations[util.VpcNatGatewayAnnotation]
	if isVpcNatGw {
		if vpcGwName == "" {
			klog.Errorf("pod %s is vpc nat gateway but name is empty", pod.Name)
			return false, ""
		}
		klog.Infof("pod %s is vpc nat gateway %s", pod.Name, vpcGwName)
	}
	return isVpcNatGw, vpcGwName
}

func natGwNameFromStatefulSetOwner(pod *v1.Pod) string {
	isStsPod, stsName, _ := isStatefulSetPod(pod)
	if !isStsPod {
		return ""
	}

	prefix := util.VpcNatGwNamePrefix + "-"
	if !strings.HasPrefix(stsName, prefix) {
		return ""
	}
	return strings.TrimPrefix(stsName, prefix)
}

func (c *Controller) backfillVpcNatGwLanIPFromPod(pod *v1.Pod, gwName string) error {
	if pod == nil {
		return nil
	}

	ownerGwName := natGwNameFromStatefulSetOwner(pod)
	if ownerGwName == "" {
		return nil
	}
	if gwName == "" {
		gwName = ownerGwName
	}
	// Use owner reference as a guard to avoid patching unrelated pods carrying a stale annotation.
	if ownerGwName != gwName {
		klog.Warningf("skip backfill for pod %s/%s: gw annotation %q does not match owner statefulset %q",
			pod.Namespace, pod.Name, gwName, ownerGwName)
		return nil
	}

	var (
		gw  *kubeovnv1.VpcNatGateway
		err error
	)
	if c.vpcNatGatewayLister != nil {
		gw, err = c.vpcNatGatewayLister.Get(gwName)
	} else {
		gw, err = c.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Get(context.Background(), gwName, metav1.GetOptions{})
	}
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if gw.Spec.LanIP != "" {
		return nil
	}

	subnet, err := c.subnetsLister.Get(gw.Spec.Subnet)
	if err != nil {
		return fmt.Errorf("failed to get subnet %s: %w", gw.Spec.Subnet, err)
	}
	if !isOvnSubnet(subnet) {
		return fmt.Errorf("subnet %s is not an OVN subnet", gw.Spec.Subnet)
	}
	provider := subnet.Spec.Provider

	lanIP := pod.Annotations[fmt.Sprintf(util.IPAddressAnnotationTemplate, provider)]
	v4IP, v6IP := util.SplitStringIP(lanIP)
	switch subnet.Spec.Protocol {
	case kubeovnv1.ProtocolIPv6:
		lanIP = v6IP
	case kubeovnv1.ProtocolIPv4:
		lanIP = v4IP
	case kubeovnv1.ProtocolDual:
		if v4IP != "" {
			lanIP = v4IP
		} else {
			lanIP = v6IP
		}
	default:
		lanIP = v4IP
	}
	if lanIP == "" || net.ParseIP(lanIP) == nil {
		return nil
	}

	patchPayload := map[string]any{
		"spec": map[string]string{
			"lanIp": lanIP,
		},
	}
	raw, err := json.Marshal(patchPayload)
	if err != nil {
		return err
	}

	_, err = c.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Patch(context.Background(),
		gw.Name, types.MergePatchType, raw, metav1.PatchOptions{})
	if err != nil {
		return err
	}
	klog.Infof("backfilled vpc nat gateway %s spec.lanIP with pod %s/%s ip %s", gw.Name, pod.Namespace, pod.Name, lanIP)
	return nil
}
