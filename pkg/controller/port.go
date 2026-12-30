package controller

import (
	"context"
	"fmt"
	"net"
	"reflect"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
	"github.com/kubeovn/kube-ovn/pkg/ovs"
	"github.com/kubeovn/kube-ovn/pkg/ovsdb/ovnnb"
	"github.com/kubeovn/kube-ovn/pkg/port"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

// Colons cannot appear in a Kubernetes namespace, so this prefix cannot collide
// with the "namespace/pod" keys used by pod allocations.
const portAllocationKeyPrefix = "port:"

func portAllocationKey(portName string) string {
	return portAllocationKeyPrefix + portName
}

func (c *Controller) enqueueAddPort(obj any) {
	p, ok := obj.(*kubeovnv1.Port)
	if !ok {
		klog.Warningf("unexpected object type: %T", obj)
		return
	}
	klog.V(3).Infof("enqueue add port %s", p.Name)
	if c.updateSubnetStatusQueue != nil && p.Spec.Subnet != "" && p.Status.IPAddress != "" {
		// On controller restart, a recovered Port can already carry its
		// status IP and therefore produce no status update event for the
		// subnet accounting loop.
		c.updateSubnetStatusQueue.Add(p.Spec.Subnet)
	}
	c.addOrUpdatePortQueue.Add(p.Name)
	c.enqueuePodsByPort(p.Name)
}

func (c *Controller) enqueueUpdatePort(oldObj, newObj any) {
	oldPort, ok := oldObj.(*kubeovnv1.Port)
	if !ok {
		return
	}
	newPort, ok := newObj.(*kubeovnv1.Port)
	if !ok {
		return
	}
	if oldPort.Status.IPAddress != newPort.Status.IPAddress ||
		oldPort.Status.V4IPAddress != newPort.Status.V4IPAddress ||
		oldPort.Status.V6IPAddress != newPort.Status.V6IPAddress {
		if c.updateSubnetStatusQueue != nil && newPort.Spec.Subnet != "" {
			c.updateSubnetStatusQueue.Add(newPort.Spec.Subnet)
		}
	}
	c.enqueuePodsByPort(newPort.Name)
	if oldPort.Generation == newPort.Generation &&
		oldPort.DeletionTimestamp.IsZero() == newPort.DeletionTimestamp.IsZero() &&
		reflect.DeepEqual(oldPort.Status.BoundPod, newPort.Status.BoundPod) &&
		slices.Equal(oldPort.Finalizers, newPort.Finalizers) &&
		oldPort.Labels[util.SubnetNameLabel] == newPort.Labels[util.SubnetNameLabel] {
		return
	}
	klog.V(3).Infof("enqueue update port %s", newPort.Name)
	c.addOrUpdatePortQueue.Add(newPort.Name)
}

func (c *Controller) enqueueDelPort(obj any) {
	var p *kubeovnv1.Port
	switch t := obj.(type) {
	case *kubeovnv1.Port:
		p = t
	case cache.DeletedFinalStateUnknown:
		var ok bool
		p, ok = t.Obj.(*kubeovnv1.Port)
		if !ok {
			klog.Warningf("unexpected object type: %T", t.Obj)
			return
		}
	default:
		klog.Warningf("unexpected object type: %T", obj)
		return
	}
	if c.updateSubnetStatusQueue != nil && p.Spec.Subnet != "" {
		c.updateSubnetStatusQueue.Add(p.Spec.Subnet)
	}
	if p.Status.BoundPod != nil && c.addOrUpdatePodQueue != nil {
		key := fmt.Sprintf("%s/%s", p.Status.BoundPod.Namespace, p.Status.BoundPod.Name)
		c.addOrUpdatePodQueue.Add(key)
	}
	if c.addOrUpdateSubnetQueue != nil && p.Spec.Subnet != "" {
		// A terminating Subnet may be waiting for this Port to disappear before
		// its finalizer can be released.
		c.addOrUpdateSubnetQueue.Add(p.Spec.Subnet)
	}
	c.enqueuePodsByPort(p.Name)
}

func (c *Controller) enqueuePodsByPort(portName string) {
	if c.podIndexer == nil || c.addOrUpdatePodQueue == nil || portName == "" {
		return
	}
	objs, err := c.podIndexer.ByIndex(IndexPodByPort, portName)
	if err != nil {
		klog.Errorf("failed to list pods referencing port %s: %v", portName, err)
		return
	}
	for _, obj := range objs {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			continue
		}
		key, err := cache.MetaNamespaceKeyFunc(pod)
		if err != nil {
			klog.Errorf("failed to make key for pod referencing port %s: %v", portName, err)
			continue
		}
		c.addOrUpdatePodQueue.Add(key)
	}
}

func (c *Controller) enqueuePortsBySubnet(subnetName string) {
	if c.config == nil || !c.config.EnablePort || c.portIndexer == nil || c.addOrUpdatePortQueue == nil {
		return
	}
	objs, err := c.portIndexer.ByIndex(IndexPortBySubnet, subnetName)
	if err != nil {
		klog.Errorf("failed to list ports for subnet %s: %v", subnetName, err)
		return
	}
	for _, obj := range objs {
		p, ok := obj.(*kubeovnv1.Port)
		if ok {
			c.addOrUpdatePortQueue.Add(p.Name)
		}
	}
}

func (c *Controller) subnetHasActivePorts(subnetName string) (bool, error) {
	if c.config == nil || !c.config.EnablePort || c.portIndexer == nil {
		return false, nil
	}
	objs, err := c.portIndexer.ByIndex(IndexPortBySubnet, subnetName)
	if err != nil {
		return false, err
	}
	for _, obj := range objs {
		p, ok := obj.(*kubeovnv1.Port)
		if ok && p.DeletionTimestamp.IsZero() {
			return true, nil
		}
	}
	return false, nil
}

func (c *Controller) handleAddOrUpdatePort(key string) error {
	if c.portKeyMutex != nil {
		c.portKeyMutex.LockKey(key)
		defer func() { _ = c.portKeyMutex.UnlockKey(key) }()
	}

	p, err := c.portsLister.Get(key)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Errorf("failed to get port %s: %v", key, err)
		return err
	}
	if !p.DeletionTimestamp.IsZero() {
		return c.reconcileDeletePort(p)
	}
	// Work on a private copy: lister objects are shared with the informer cache
	// and status helpers mutate the Conditions slice.
	p = p.DeepCopy()
	if err = validatePortSpec(p); err != nil {
		_ = c.setPortError(p, "InvalidPortSpec", err.Error())
		return err
	}

	p, err = c.ensurePortMetadata(p)
	if err != nil {
		return err
	}
	if p == nil {
		return nil
	}
	if !p.DeletionTimestamp.IsZero() {
		return c.reconcileDeletePort(p)
	}

	subnet, err := c.subnetsLister.Get(p.Spec.Subnet)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			_ = c.setPortError(p, "SubnetNotFound", fmt.Sprintf("subnet %s not found", p.Spec.Subnet))
			return fmt.Errorf("subnet %s not found for port %s", p.Spec.Subnet, p.Name)
		}
		klog.Errorf("failed to get subnet %s for port %s: %v", p.Spec.Subnet, p.Name, err)
		return err
	}
	if !subnet.DeletionTimestamp.IsZero() {
		_ = c.setPortNotReady(p, "SubnetTerminating", fmt.Sprintf("subnet %s is terminating", subnet.Name))
		return fmt.Errorf("subnet %s is terminating for port %s", subnet.Name, p.Name)
	}
	if !subnet.Status.IsReady() {
		// An established port keeps its allocation and LSP until the subnet
		// recovers; report not Ready without mutating the data plane.
		return c.setPortNotReady(p, "SubnetNotReady", fmt.Sprintf("subnet %s is not ready", subnet.Name))
	}
	if err = validatePortStatus(p, subnet); err != nil {
		_ = c.setPortError(p, "InvalidPortStatus", err.Error())
		return err
	}
	if err = c.checkPortIPCRNameAvailable(p); err != nil {
		_ = c.setPortError(p, "PortNameConflict", err.Error())
		return err
	}

	allocation, err := c.allocatePort(p, subnet)
	if err != nil {
		_ = c.setPortError(p, "AllocateAddressFailed", err.Error())
		return fmt.Errorf("allocate address for port %s: %w", p.Name, err)
	}

	if err = c.persistPortAllocation(p, allocation); err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if c.updateSubnetStatusQueue != nil {
		// The address is held in IPAM from this point on, even if the LSP bind
		// below fails, so subnet accounting must observe it.
		c.updateSubnetStatusQueue.Add(subnet.Name)
	}

	if err = c.ensurePortLogicalSwitchPort(p, subnet, allocation); err != nil {
		_ = c.setPortError(p, "BindPortFailed", err.Error())
		return err
	}

	if err = c.persistPortReady(p, subnet, allocation); err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if c.updateSubnetStatusQueue != nil {
		c.updateSubnetStatusQueue.Add(subnet.Name)
	}
	return nil
}

// persistPortAllocation writes the address and MAC before the data plane is
// created so a restart can restore the exact allocation identity.
func (c *Controller) persistPortAllocation(p *kubeovnv1.Port, allocation port.Allocation) error {
	status := *p.Status.DeepCopy()
	status.EnsureStandardConditions(p.Generation)
	status.Phase = kubeovnv1.PortPhasePending
	status.V4IPAddress = allocation.V4IPAddress
	status.V6IPAddress = allocation.V6IPAddress
	status.IPAddress = allocation.IPAddress
	status.MACAddress = allocation.MACAddress
	status.SetNotReady("BindingPort", "allocated address, binding logical switch port", p.Generation)
	status.ClearError()
	if reflect.DeepEqual(p.Status, status) {
		return nil
	}
	if err := c.patchPortStatus(p, &status); err != nil {
		return err
	}
	p.Status = status
	return nil
}

func (c *Controller) persistPortReady(p *kubeovnv1.Port, subnet *kubeovnv1.Subnet, allocation port.Allocation) error {
	readyStatus := *p.Status.DeepCopy()
	readyStatus.Phase = kubeovnv1.PortPhaseReady
	readyStatus.V4IPAddress = allocation.V4IPAddress
	readyStatus.V6IPAddress = allocation.V6IPAddress
	readyStatus.IPAddress = allocation.IPAddress
	readyStatus.MACAddress = allocation.MACAddress
	if isOvnSubnet(subnet) {
		readyStatus.LogicalSwitchPort = p.Name
	} else {
		readyStatus.LogicalSwitchPort = ""
	}
	readyStatus.SetReady("PortReady", "", p.Generation)
	readyStatus.ClearError()
	if reflect.DeepEqual(p.Status, readyStatus) {
		return nil
	}
	if err := c.patchPortStatus(p, &readyStatus); err != nil {
		return err
	}
	p.Status = readyStatus
	return nil
}

// ensurePortMetadata writes the controller finalizer and subnet label before
// any allocation or data-plane mutation. It returns the latest object so the
// caller continues with a resourceVersion that includes the update.
func (c *Controller) ensurePortMetadata(p *kubeovnv1.Port) (*kubeovnv1.Port, error) {
	needsUpdate := !slices.Contains(p.Finalizers, util.KubeOVNControllerFinalizer) ||
		p.Labels[util.SubnetNameLabel] != p.Spec.Subnet
	if !needsUpdate {
		return p, nil
	}

	updated := p.DeepCopy()
	controllerutil.AddFinalizer(updated, util.KubeOVNControllerFinalizer)
	if updated.Labels == nil {
		updated.Labels = map[string]string{}
	}
	updated.Labels[util.SubnetNameLabel] = updated.Spec.Subnet
	result, err := c.config.KubeOvnClient.KubeovnV1().Ports().Update(context.Background(), updated, metav1.UpdateOptions{})
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("update metadata for port %s: %w", p.Name, err)
	}
	return result, nil
}

func validatePortStatus(p *kubeovnv1.Port, subnet *kubeovnv1.Subnet) error {
	gwV4, gwV6 := util.SplitStringIP(subnet.Spec.Gateway)
	if p.Spec.V4IPAddress != "" && p.Spec.V4IPAddress == gwV4 {
		return fmt.Errorf("port %s requests the subnet gateway IPv4 address %s", p.Name, gwV4)
	}
	if p.Spec.V6IPAddress != "" && p.Spec.V6IPAddress == gwV6 {
		return fmt.Errorf("port %s requests the subnet gateway IPv6 address %s", p.Name, gwV6)
	}
	if p.Status.IPAddress == "" {
		return nil
	}
	if p.Status.V4IPAddress != "" && p.Status.V4IPAddress == gwV4 {
		return fmt.Errorf("port %s holds the subnet gateway IPv4 address %s", p.Name, gwV4)
	}
	if p.Status.V6IPAddress != "" && p.Status.V6IPAddress == gwV6 {
		return fmt.Errorf("port %s holds the subnet gateway IPv6 address %s", p.Name, gwV6)
	}
	if p.Spec.V4IPAddress != "" && p.Status.V4IPAddress != p.Spec.V4IPAddress {
		return fmt.Errorf("port %s status IPv4 %s does not match spec %s", p.Name, p.Status.V4IPAddress, p.Spec.V4IPAddress)
	}
	if p.Spec.V6IPAddress != "" && p.Status.V6IPAddress != p.Spec.V6IPAddress {
		return fmt.Errorf("port %s status IPv6 %s does not match spec %s", p.Name, p.Status.V6IPAddress, p.Spec.V6IPAddress)
	}
	if p.Spec.MACAddress != "" && p.Status.MACAddress != p.Spec.MACAddress {
		return fmt.Errorf("port %s status MAC %s does not match spec %s", p.Name, p.Status.MACAddress, p.Spec.MACAddress)
	}
	if subnet.Spec.Protocol == kubeovnv1.ProtocolIPv4 && p.Status.V6IPAddress != "" {
		return fmt.Errorf("port %s has IPv6 %s on an IPv4 subnet", p.Name, p.Status.V6IPAddress)
	}
	if subnet.Spec.Protocol == kubeovnv1.ProtocolIPv6 && p.Status.V4IPAddress != "" {
		return fmt.Errorf("port %s has IPv4 %s on an IPv6 subnet", p.Name, p.Status.V4IPAddress)
	}
	return nil
}

func validatePortSpec(p *kubeovnv1.Port) error {
	if p.Spec.Subnet == "" {
		return fmt.Errorf("port %s subnet cannot be empty", p.Name)
	}
	if ip := p.Spec.V4IPAddress; ip != "" {
		parsed := net.ParseIP(ip)
		if parsed == nil || parsed.To4() == nil {
			return fmt.Errorf("port %s IPv4 address %q is invalid", p.Name, ip)
		}
	}
	if ip := p.Spec.V6IPAddress; ip != "" {
		if util.ContainsUppercase(ip) {
			return fmt.Errorf("port %s IPv6 address %s cannot contain uppercase characters", p.Name, ip)
		}
		parsed := net.ParseIP(ip)
		if parsed == nil || parsed.To4() != nil {
			return fmt.Errorf("port %s IPv6 address %q is invalid", p.Name, ip)
		}
	}
	if p.Spec.MACAddress != "" {
		if _, err := net.ParseMAC(p.Spec.MACAddress); err != nil {
			return fmt.Errorf("port %s MAC address %q is invalid: %w", p.Name, p.Spec.MACAddress, err)
		}
	}
	for _, address := range p.Spec.AllowedAddressPairs {
		if net.ParseIP(address) == nil {
			return fmt.Errorf("port %s allowed address pair %q is invalid", p.Name, address)
		}
	}
	return nil
}

func (c *Controller) allocatePort(p *kubeovnv1.Port, subnet *kubeovnv1.Subnet) (port.Allocation, error) {
	ovn := isOvnSubnet(subnet)
	req := port.AllocateRequest{
		Key:           portAllocationKey(p.Name),
		PortName:      p.Name,
		Subnet:        subnet.Name,
		CheckConflict: true,
	}
	if p.Status.IPAddress != "" {
		// Restore the committed identity on every reconcile. It can live in a
		// pool carved out after the Port was created, so do not restrict this
		// path to the default pool.
		req.V4IPAddress = p.Status.V4IPAddress
		req.V6IPAddress = p.Status.V6IPAddress
		if p.Status.MACAddress != "" {
			req.MACAddress = ptr.To(p.Status.MACAddress)
		} else if !ovn {
			req.MACAddress = ptr.To("")
		}
		return c.portManager.Allocate(req)
	}

	req.V4IPAddress = p.Spec.V4IPAddress
	req.V6IPAddress = p.Spec.V6IPAddress
	// Port is independent of IPPool: new static allocations must belong to the
	// subnet's default address pool.
	req.DefaultPoolOnly = true
	if p.Spec.MACAddress != "" {
		req.MACAddress = ptr.To(p.Spec.MACAddress)
	} else if !ovn {
		req.MACAddress = ptr.To("")
	}
	return c.portManager.Allocate(req)
}

func (c *Controller) ensurePortLogicalSwitchPort(p *kubeovnv1.Port, subnet *kubeovnv1.Subnet, allocation port.Allocation) error {
	if !isOvnSubnet(subnet) {
		return nil
	}
	if err := c.checkPortIPCRNameAvailable(p); err != nil {
		return err
	}

	existing, err := c.OVNNbClient.GetLogicalSwitchPort(p.Name, true)
	if err != nil {
		return err
	}
	var oldSGs []string
	hadVips := false
	if existing != nil {
		if owner := existing.ExternalIDs[ovs.PortKey]; owner != p.Name {
			if owner == "" {
				return fmt.Errorf("logical switch port %s is already managed by another kube-ovn resource", p.Name)
			}
			return fmt.Errorf("logical switch port %s is already owned by port %s", p.Name, owner)
		}
		if oldSGs, err = c.getPortSg(existing); err != nil {
			return err
		}
		hadVips = existing.ExternalIDs["vips"] != ""
	}

	enableDHCP := subnet.Spec.EnableDHCP
	if p.Spec.EnableDHCP != nil {
		enableDHCP = *p.Spec.EnableDHCP
	}
	opts := port.BindOptions{
		PortSecurity:     p.Spec.PortSecurity,
		SecurityGroups:   strings.Join(p.Spec.SecurityGroups, ","),
		AllowedAddresses: strings.Join(p.Spec.AllowedAddressPairs, ","),
		EnableDHCP:       enableDHCP,
		DHCPOptions: &ovs.DHCPOptionsUUIDs{
			DHCPv4OptionsUUID: subnet.Status.DHCPv4OptionsUUID,
			DHCPv6OptionsUUID: subnet.Status.DHCPv6OptionsUUID,
		},
		VPC: subnet.Spec.Vpc,
	}
	if err = c.portManager.Bind(allocation, opts); err != nil {
		return err
	}

	if c.syncSgPortsQueue != nil {
		for _, sg := range util.UnionStringSlice(oldSGs, p.Spec.SecurityGroups) {
			if sg != "" {
				c.syncSgPortsQueue.Add(sg)
			}
		}
	}
	if (hadVips || len(p.Spec.AllowedAddressPairs) != 0) && c.syncVirtualPortsQueue != nil {
		c.syncVirtualPortsQueue.Add(subnet.Name)
	}
	return nil
}

func (c *Controller) checkPortIPCRNameAvailable(p *kubeovnv1.Port) error {
	if c.ipsLister == nil {
		return nil
	}
	if ip, err := c.ipsLister.Get(p.Name); err == nil {
		return fmt.Errorf("logical switch port name %s is already used by ip resource %s", p.Name, ip.Name)
	} else if !k8serrors.IsNotFound(err) {
		return err
	}
	return nil
}

// bindDirectPodPort handles the legacy pod-to-LSP path. It does not consult
// the Port CRD; the only coordination with a redirected Port is the shared LSP
// name lock and the OVN ownership marker enforced by CreateLogicalSwitchPort.
func (c *Controller) bindDirectPodPort(portName string, allocation port.Allocation, opts port.BindOptions) error {
	if c.portKeyMutex != nil {
		c.portKeyMutex.LockKey(portName)
		defer func() { _ = c.portKeyMutex.UnlockKey(portName) }()
	}
	return c.portManager.Bind(allocation, opts)
}

// ensureDirectPodLSPNameAvailable protects the legacy pod flow from colliding
// with an existing Port-owned LSP before it allocates IPAM state. The Port CRD
// itself is never consulted; only OVN ownership metadata is checked.
func (c *Controller) ensureDirectPodLSPNameAvailable(portName string) error {
	if c.config == nil || !c.config.EnablePort || portName == "" {
		return nil
	}
	if c.portsLister != nil {
		if _, err := c.portsLister.Get(portName); err == nil {
			return fmt.Errorf("logical switch port %s is reserved by port %s", portName, portName)
		} else if !k8serrors.IsNotFound(err) {
			return err
		}
	}
	existing, err := c.OVNNbClient.GetLogicalSwitchPort(portName, true)
	if err != nil {
		return err
	}
	if existing != nil {
		if owner := existing.ExternalIDs[ovs.PortKey]; owner != "" {
			return fmt.Errorf("logical switch port %s is already owned by port %s", portName, owner)
		}
	}
	return nil
}

func (c *Controller) reconcileDeletePort(p *kubeovnv1.Port) error {
	if !slices.Contains(p.Finalizers, util.KubeOVNControllerFinalizer) {
		return nil
	}
	current, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), p.Name, metav1.GetOptions{})
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if binding := current.Status.BoundPod; binding != nil {
		active, err := c.portBindingPodActive(binding)
		if err != nil {
			return err
		}
		if active {
			klog.Infof("port %s is still bound to pod %s/%s, keeping finalizer", p.Name, binding.Namespace, binding.Name)
			return nil
		}
		if err = c.patchPortBoundPod(p.Name, p.ResourceVersion, nil); err != nil {
			return err
		}
	}

	var oldSGs []string
	hadVips := false
	releaseSubnet := p.Spec.Subnet
	lsp, err := c.OVNNbClient.GetLogicalSwitchPort(p.Name, true)
	if err != nil {
		return err
	}
	if lsp != nil {
		if owner := lsp.ExternalIDs[ovs.PortKey]; owner == p.Name {
			if oldSGs, err = c.getPortSg(lsp); err != nil {
				return err
			}
			hadVips = lsp.ExternalIDs["vips"] != ""
			if ls := lsp.ExternalIDs[ovs.LogicalSwitchKey]; ls != "" {
				releaseSubnet = ls
			}
			if err = c.portManager.Release(port.ReleaseRequest{
				Key:       portAllocationKey(p.Name),
				PortName:  p.Name,
				DeleteLSP: true,
			}); err != nil {
				return err
			}
		} else {
			klog.Warningf("skip deleting logical switch port %s while deleting port %s: owned by %q", p.Name, p.Name, owner)
		}
	}

	// Release IPAM only after the data plane is gone. ReleaseByKey covers an
	// allocation whose LSP was already missing and is a no-op when absent.
	releaseSubnets := []string{p.Spec.Subnet}
	if releaseSubnet != "" && !slices.Contains(releaseSubnets, releaseSubnet) {
		releaseSubnets = append(releaseSubnets, releaseSubnet)
	}
	for _, subnet := range releaseSubnets {
		if err = c.portManager.Release(port.ReleaseRequest{
			Key:          portAllocationKey(p.Name),
			PortName:     p.Name,
			Subnet:       subnet,
			ReleaseIP:    true,
			ReleaseByKey: true,
		}); err != nil {
			return err
		}
	}

	if c.updateSubnetStatusQueue != nil {
		if p.Spec.Subnet != "" {
			c.updateSubnetStatusQueue.Add(p.Spec.Subnet)
		}
		if releaseSubnet != "" && releaseSubnet != p.Spec.Subnet {
			c.updateSubnetStatusQueue.Add(releaseSubnet)
		}
	}
	if c.syncSgPortsQueue != nil {
		for _, sg := range oldSGs {
			if sg != "" {
				c.syncSgPortsQueue.Add(sg)
			}
		}
	}
	if (hadVips || len(p.Spec.AllowedAddressPairs) != 0) && c.syncVirtualPortsQueue != nil && p.Spec.Subnet != "" {
		c.syncVirtualPortsQueue.Add(p.Spec.Subnet)
	}

	updated := p.DeepCopy()
	controllerutil.RemoveFinalizer(updated, util.DepreciatedFinalizerName)
	controllerutil.RemoveFinalizer(updated, util.KubeOVNControllerFinalizer)
	patch, err := util.GenerateMergePatchPayload(p, updated)
	if err != nil {
		return err
	}
	if _, err = c.config.KubeOvnClient.KubeovnV1().Ports().Patch(
		context.Background(), p.Name, types.MergePatchType, patch, metav1.PatchOptions{}, "",
	); err != nil && !k8serrors.IsNotFound(err) {
		return fmt.Errorf("remove finalizer from port %s: %w", p.Name, err)
	}
	return nil
}

func (c *Controller) patchPortStatus(p *kubeovnv1.Port, status *kubeovnv1.PortStatus) error {
	// The controller owns allocation and data-plane fields while the pod
	// reconciler owns status.boundPod. Omitting boundPod from merge patches
	// keeps a pod binding from being overwritten by a stale lister snapshot.
	statusCopy := *status
	statusCopy.BoundPod = nil
	payload, err := statusCopy.Bytes()
	if err != nil {
		return err
	}
	if _, err = c.config.KubeOvnClient.KubeovnV1().Ports().Patch(
		context.Background(), p.Name, types.MergePatchType, payload, metav1.PatchOptions{}, "status",
	); err != nil {
		if k8serrors.IsNotFound(err) {
			return err
		}
		return fmt.Errorf("patch status for port %s: %w", p.Name, err)
	}
	return nil
}

func (c *Controller) setPortNotReady(p *kubeovnv1.Port, reason, message string) error {
	status := *p.Status.DeepCopy()
	status.EnsureStandardConditions(p.Generation)
	status.Phase = kubeovnv1.PortPhasePending
	status.SetNotReady(reason, message, p.Generation)
	status.ClearError()
	if reflect.DeepEqual(p.Status, status) {
		return nil
	}
	if err := c.patchPortStatus(p, &status); err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Errorf("failed to update not-ready status for port %s: %v", p.Name, err)
		return err
	}
	return nil
}

func (c *Controller) setPortError(p *kubeovnv1.Port, reason, message string) error {
	status := *p.Status.DeepCopy()
	status.EnsureStandardConditions(p.Generation)
	status.Phase = kubeovnv1.PortPhaseError
	status.SetNotReady(reason, message, p.Generation)
	status.SetError(reason, message, p.Generation)
	if reflect.DeepEqual(p.Status, status) {
		return nil
	}
	if err := c.patchPortStatus(p, &status); err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Errorf("failed to update error status for port %s: %v", p.Name, err)
		return err
	}
	return nil
}

func (c *Controller) gcPort() error {
	if c.config == nil || !c.config.EnablePort || c.portsLister == nil {
		return nil
	}
	klog.Infof("start to gc ports")
	ports, err := c.portsLister.List(labels.Everything())
	if err != nil {
		return err
	}
	knownKeys := make(map[string]struct{}, len(ports))
	for _, p := range ports {
		if p.DeletionTimestamp.IsZero() || slices.Contains(p.Finalizers, util.KubeOVNControllerFinalizer) {
			// A terminating Port with the controller finalizer still owns its
			// address until reconcileDeletePort has removed the LSP. Ports
			// without that finalizer cannot run cleanup and fall through to the
			// stale-key check below.
			knownKeys[portAllocationKey(p.Name)] = struct{}{}
		}
		if !p.DeletionTimestamp.IsZero() {
			continue
		}
		if err := c.gcPortEntry(p); err != nil {
			return err
		}
	}
	return c.gcStalePortAllocations(knownKeys)
}

func (c *Controller) gcPortEntry(p *kubeovnv1.Port) error {
	if err := c.clearStalePortBinding(p); err != nil {
		return err
	}
	subnet, err := c.subnetsLister.Get(p.Spec.Subnet)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			klog.Warningf("port %s refers to missing subnet %s", p.Name, p.Spec.Subnet)
			return nil
		}
		return err
	}
	readyCondition := p.Status.GetCondition(kubeovnv1.Ready)
	if !subnet.Status.IsReady() || p.Status.IPAddress == "" || !p.Status.IsReady() ||
		(readyCondition != nil && readyCondition.ObservedGeneration != p.Generation) {
		c.addOrUpdatePortQueue.Add(p.Name)
		return nil
	}
	expectedV4, expectedV6 := p.Status.V4IPAddress, p.Status.V6IPAddress
	if expectedV4 == "" && expectedV6 == "" {
		expectedV4, expectedV6 = util.SplitStringIP(p.Status.IPAddress)
	}
	hasV4 := expectedV4 == ""
	hasV6 := expectedV6 == ""
	for _, address := range c.ipam.GetPodAddress(portAllocationKey(p.Name)) {
		if address.Subnet.Name != p.Spec.Subnet {
			continue
		}
		if address.IP == expectedV4 {
			hasV4 = true
		}
		if address.IP == expectedV6 {
			hasV6 = true
		}
	}
	if !hasV4 || !hasV6 {
		klog.Warningf("ipam allocation for port %s is incomplete, requeueing", p.Name)
		c.addOrUpdatePortQueue.Add(p.Name)
		return nil
	}
	if isOvnSubnet(subnet) {
		lsp, err := c.OVNNbClient.GetLogicalSwitchPort(p.Name, true)
		if err != nil {
			return err
		}
		if lsp == nil || lsp.ExternalIDs[ovs.PortKey] != p.Name || lsp.ExternalIDs[ovs.LogicalSwitchKey] != subnet.Name {
			klog.Warningf("logical switch port %s for port %s is missing or not owned by it, requeueing", p.Name, p.Name)
			c.addOrUpdatePortQueue.Add(p.Name)
		}
	}
	return nil
}

func (c *Controller) gcStalePortAllocations(knownKeys map[string]struct{}) error {
	staleKeys := make([]string, 0)
	for _, key := range c.ipam.ListAllocationKeys(portAllocationKeyPrefix) {
		if _, ok := knownKeys[key]; ok {
			continue
		}
		staleKeys = append(staleKeys, key)
	}
	if len(staleKeys) == 0 {
		return nil
	}

	// Do not release an address while its Port-owned LSP still exists. The
	// two-sweep LSP GC deletes the data plane first and then releases IPAM; this
	// guard keeps a transient Port CR miss from opening an address-conflict
	// window.
	lsps, err := c.OVNNbClient.ListNormalLogicalSwitchPorts(c.config.EnableExternalVpc, nil)
	if err != nil {
		return err
	}
	portLSPs := make(map[string]struct{}, len(lsps))
	for i := range lsps {
		if portName := lsps[i].ExternalIDs[ovs.PortKey]; portName != "" {
			portLSPs[portName] = struct{}{}
		}
	}

	for _, key := range staleKeys {
		portName := strings.TrimPrefix(key, portAllocationKeyPrefix)
		if portName == "" {
			continue
		}
		if _, exists := portLSPs[portName]; exists {
			klog.V(3).Infof("leaving stale allocation %s for LSP GC because LSP %s still exists", key, portName)
			continue
		}
		klog.Infof("gc orphan port allocation %s", key)
		if err := c.releaseStalePortAllocation(key, portName); err != nil {
			return err
		}
	}
	return nil
}

// gcOrphanPortLSP removes a Port-owned LSP only when the authoritative API
// still reports no Port CR. It holds the same per-name lock as the Port
// reconciler so a newly created Port cannot be stripped of its data plane
// between the check and the deletion.
func (c *Controller) gcOrphanPortLSP(lsp *ovnnb.LogicalSwitchPort, portName string) error {
	if c.portKeyMutex != nil {
		c.portKeyMutex.LockKey(portName)
		defer func() { _ = c.portKeyMutex.UnlockKey(portName) }()
	}
	if _, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), portName, metav1.GetOptions{}); err == nil {
		klog.V(3).Infof("port %s appeared during LSP GC, keeping its LSP", portName)
		return nil
	} else if !k8serrors.IsNotFound(err) {
		return err
	}
	subnetName := lsp.ExternalIDs[ovs.LogicalSwitchKey]
	klog.Infof("gc logical switch port %s owned by missing port %s", lsp.Name, portName)
	if err := c.OVNNbClient.DeleteLogicalSwitchPortByUUID(subnetName, lsp.UUID); err != nil {
		klog.Errorf("failed to delete lsp %s: %v", lsp.Name, err)
		return err
	}
	if err := c.portManager.Release(port.ReleaseRequest{
		Key:          portAllocationKey(portName),
		PortName:     portName,
		Subnet:       subnetName,
		ReleaseIP:    true,
		ReleaseByKey: true,
	}); err != nil {
		klog.Errorf("failed to release ipam allocation for missing port %s: %v", portName, err)
		return err
	}
	if c.updateSubnetStatusQueue != nil && subnetName != "" {
		c.updateSubnetStatusQueue.Add(subnetName)
	}
	return nil
}

func (c *Controller) releaseStalePortAllocation(key, portName string) error {
	if c.portKeyMutex != nil {
		c.portKeyMutex.LockKey(portName)
		defer func() { _ = c.portKeyMutex.UnlockKey(portName) }()
	}
	// The informer snapshot used to build staleKeys can lag behind a Port
	// create. Ask the API server while holding the same lock as the reconciler
	// before returning the address to the pool.
	if _, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), portName, metav1.GetOptions{}); err == nil {
		klog.V(3).Infof("port %s appeared while checking stale allocation %s, keeping it", portName, key)
		return nil
	} else if !k8serrors.IsNotFound(err) {
		return err
	}
	addresses := c.ipam.GetPodAddress(key)
	if err := c.portManager.Release(port.ReleaseRequest{
		Key:          key,
		PortName:     portName,
		ReleaseIP:    true,
		ReleaseByKey: true,
	}); err != nil {
		return err
	}
	if c.updateSubnetStatusQueue != nil {
		for _, address := range addresses {
			if address.Subnet != nil {
				c.updateSubnetStatusQueue.Add(address.Subnet.Name)
			}
		}
	}
	return nil
}
