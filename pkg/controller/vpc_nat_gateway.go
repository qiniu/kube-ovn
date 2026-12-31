package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	nadv1 "github.com/k8snetworkplumbingwg/network-attachment-definition-client/pkg/apis/k8s.cni.cncf.io/v1"
	v1 "k8s.io/api/apps/v1"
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
	"github.com/kubeovn/kube-ovn/pkg/request"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

var (
	vpcNatEnabled   = "unknown"
	VpcNatCmVersion = ""
	natGwCreatedAT  = ""
)

const (
	natGwInit             = "init"
	natGwEipAdd           = "eip-add"
	natGwEipDel           = "eip-del"
	natGwDnatAdd          = "dnat-add"
	natGwDnatDel          = "dnat-del"
	natGwSnatAdd          = "snat-add"
	natGwSnatDel          = "snat-del"
	natGwEipIngressQoSAdd = "eip-ingress-qos-add"
	natGwEipIngressQoSDel = "eip-ingress-qos-del"
	QoSAdd                = "qos-add"
	QoSDel                = "qos-del"
	natGwEipEgressQoSAdd  = "eip-egress-qos-add"
	natGwEipEgressQoSDel  = "eip-egress-qos-del"
	natGwFipAdd           = "floating-ip-add"
	natGwFipDel           = "floating-ip-del"
	natGwSubnetRouteAdd   = "subnet-route-add"
	natGwSubnetRouteDel   = "subnet-route-del"
	natGwHairpinSNATSet   = "hairpin-snat-set"
	natGwTCPConnLimitSet  = "tcp-connlimit-set"
	natGwTCPSynLimitSet   = "tcp-syn-limit-set"

	natGwStatelessInit    = "stateless-init"
	natGwStatelessFipAdd  = "stateless-fip-add"
	natGwStatelessFipDel  = "stateless-fip-del"
	natGwStatelessDnatAdd = "stateless-dnat-add"
	natGwStatelessDnatDel = "stateless-dnat-del"

	// The two states of the lanIP fallback the gateway script accepts, also the values recorded
	// in VpcNatGatewayStatus.HairpinSNAT.
	hairpinSNATEnable  = "enable"
	hairpinSNATDisable = "disable"

	// Share DNAT VIP state of a Service handled by the nftable LB service feature: the ClusterIPs
	// held on lo (see nft_dnat.go).
	natGwVipAddrSync = "vip-addr-sync"

	getIptablesVersion = "get-iptables-version"
)

// natGwNamespace returns the namespace where the NAT gateway StatefulSet/Pod should be created.
// If gw.Spec.Namespace is set, it is used; otherwise the controller's own namespace is used.
func (c *Controller) natGwNamespace(gw *kubeovnv1.VpcNatGateway) string {
	if gw.Spec.Namespace != "" {
		return gw.Spec.Namespace
	}
	return c.config.PodNamespace
}

// natGwNamespaceByName looks up the VpcNatGateway by name and returns natGwNamespace.
// Falls back to c.config.PodNamespace when the gw is not found (e.g., already deleted).
func (c *Controller) natGwNamespaceByName(gwName string) string {
	gw, err := c.vpcNatGatewayLister.Get(gwName)
	if err != nil {
		return c.config.PodNamespace
	}
	return c.natGwNamespace(gw)
}

func (c *Controller) resyncVpcNatGwConfig() {
	cm, err := c.configMapsLister.ConfigMaps(c.config.PodNamespace).Get(util.VpcNatGatewayConfig)
	if err != nil && !k8serrors.IsNotFound(err) {
		klog.Errorf("failed to get ovn-vpc-nat-gw-config, %v", err)
		return
	}

	if k8serrors.IsNotFound(err) || cm.Data["enable-vpc-nat-gw"] == "false" {
		if vpcNatEnabled == "false" {
			return
		}
		klog.Info("start to clean up vpc nat gateway")
		if err := c.cleanUpVpcNatGw(); err != nil {
			klog.Errorf("failed to clean up vpc nat gateway, %v", err)
			return
		}
		vpcNatEnabled = "false"
		VpcNatCmVersion = ""
		klog.Info("finish clean up vpc nat gateway")
		return
	}
	if vpcNatEnabled == "true" && VpcNatCmVersion == cm.ResourceVersion {
		return
	}
	gws, err := c.vpcNatGatewayLister.List(labels.Everything())
	if err != nil {
		klog.Errorf("failed to get vpc nat gateway, %v", err)
		return
	}
	vpcNatEnabled = "true"
	VpcNatCmVersion = cm.ResourceVersion
	for _, gw := range gws {
		c.addOrUpdateVpcNatGatewayQueue.Add(gw.Name)
	}
	// The init scan only queues gateways that still need initialization, and it requires
	// vpcNatEnabled to be set. Drive it from this enable transition instead of initResourceOnce:
	// that call raced with this resync goroutine and silently skipped every gateway whenever it
	// ran before the flag was flipped, leaving NAT gateway pods uninitialized until an unrelated
	// pod event re-queued them.
	if err := c.initVpcNatGw(); err != nil {
		klog.Errorf("failed to initialize vpc nat gateways, %v", err)
	}
	klog.Info("finish establishing vpc-nat-gateway")
}

func (c *Controller) enqueueAddVpcNatGw(obj any) {
	gw := obj.(*kubeovnv1.VpcNatGateway)
	if !gw.DeletionTimestamp.IsZero() {
		c.enqueueDeleteVpcNatGw(gw)
		return
	}
	key := cache.MetaObjectToName(gw).String()
	klog.V(3).Infof("enqueue add vpc-nat-gw %s", key)
	c.addOrUpdateVpcNatGatewayQueue.Add(key)
}

func (c *Controller) enqueueAddOrUpdateVpcNatGwByName(gwName, reason string) {
	if gwName == "" || c.addOrUpdateVpcNatGatewayQueue == nil {
		return
	}
	klog.V(3).Infof("enqueue vpc-nat-gw %s from %s", gwName, reason)
	c.addOrUpdateVpcNatGatewayQueue.Add(gwName)
}

func (c *Controller) enqueueNatGwBFDStatusChange(gwName string) {
	if gwName == "" || c.natGwBFDStatusChangeQueue == nil {
		return
	}
	klog.V(3).Infof("enqueue BFD-triggered HA reconciliation for nat gw %s", gwName)
	c.natGwBFDStatusChangeQueue.Add(gwName)
}

func (c *Controller) enqueueUpdateVpcNatGw(oldObj, newObj any) {
	oldGw := oldObj.(*kubeovnv1.VpcNatGateway)
	newGw := newObj.(*kubeovnv1.VpcNatGateway)
	// Service reconcile is the only share-DNAT writer. Gateway changes do not directly execute
	// Service data-plane reconciliation; the DNAT rule workers replay the new instance instead.
	key := cache.MetaObjectToName(newGw).String()
	if newGw.DeletionTimestamp.IsZero() {
		klog.V(3).Infof("enqueue update vpc-nat-gw %s", key)
		c.addOrUpdateVpcNatGatewayQueue.Add(key)
	} else {
		c.enqueueDeleteVpcNatGw(newGw)
	}

	// When the QoSLabel is cleared or switched, re-enqueue the previous QoS policy so it can drop
	// its finalizer once unused (the queue key is the policy name).
	c.enqueueQoSPolicyRelease(oldGw.Labels, newGw.Labels)
}

func (c *Controller) enqueueDeleteVpcNatGw(obj any) {
	var gw *kubeovnv1.VpcNatGateway
	switch t := obj.(type) {
	case *kubeovnv1.VpcNatGateway:
		gw = t
	case cache.DeletedFinalStateUnknown:
		g, ok := t.Obj.(*kubeovnv1.VpcNatGateway)
		if !ok {
			klog.Warningf("unexpected object type: %T", t.Obj)
			return
		}
		gw = g
	default:
		klog.Warningf("unexpected type: %T", obj)
		return
	}
	// Use "namespace/gwName" as the queue key so the delete handler knows where the STS lives.
	natGwNs := gw.Spec.Namespace
	if natGwNs == "" {
		natGwNs = c.config.PodNamespace
	}
	key := natGwNs + "/" + gw.Name
	klog.V(3).Infof("enqueue del vpc-nat-gw %s", key)
	c.delVpcNatGatewayQueue.Add(key)

	// Trigger QoS Policy reconcile after NatGw is deleted so it can drop its finalizer if no
	// other NatGw references it. The queue key is the policy name.
	c.enqueueQoSPolicyRelease(gw.Labels, nil)
}

func (c *Controller) handleDelVpcNatGw(key string) error {
	// key is "namespace/gwName" as encoded by enqueueDeleteVpcNatGw.
	// Parse gwName first so we can lock by gwName — consistent with all other handlers
	// (add/update/init) that lock by gwName alone. Using the composite key here would
	// allow delete to run concurrently with a reconcile for the same gateway.
	parts := strings.SplitN(key, "/", 2)
	var stsNamespace, gwName string
	if len(parts) == 2 {
		stsNamespace, gwName = parts[0], parts[1]
	} else {
		// Fallback for legacy queue entries without namespace prefix
		stsNamespace, gwName = c.config.PodNamespace, key
	}

	c.vpcNatGwKeyMutex.LockKey(gwName)
	defer func() { _ = c.vpcNatGwKeyMutex.UnlockKey(gwName) }()
	gw, err := c.vpcNatGatewayLister.Get(gwName)
	if err != nil && !k8serrors.IsNotFound(err) {
		return err
	}
	hasHAFinalizer := gw != nil && controllerutil.ContainsFinalizer(gw, natGwHAFinalizer)
	if hasHAFinalizer {
		if gw.DeletionTimestamp.IsZero() {
			// A live CR is also queued when the feature is disabled. Recheck the
			// ConfigMap so a delayed shutdown event cannot tear down a re-enabled GW.
			cm, err := c.configMapsLister.ConfigMaps(c.config.PodNamespace).Get(util.VpcNatGatewayConfig)
			if err != nil && !k8serrors.IsNotFound(err) {
				klog.Errorf("failed to check NAT ConfigMap before shutting down gateway %s: %v", gwName, err)
				return err
			}
			if err == nil && cm.Data["enable-vpc-nat-gw"] != "false" {
				return nil
			}
		}
		if err = c.withNatGwRoleLock(gwName, func() error {
			pods, err := c.listNatGwPods(gw)
			if err != nil {
				return err
			}
			for _, pod := range pods {
				if controllerutil.ContainsFinalizer(pod, natGwOwnerFinalizer) {
					_, addrs, err := c.natGwEipAddrs(gw)
					if err != nil {
						return err
					}
					if err = c.releaseNatGwOwner(pod, addrs); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			klog.Errorf("failed to release EIPs during shutdown of NAT gateway %s: %v", gwName, err)
			return err
		}
		if err = c.cleanupNatGwHA(gw); err != nil {
			return err
		}
	}
	stsName := util.GenNatGwName(gwName)
	klog.Infof("delete vpc nat gw %s in namespace %s", stsName, stsNamespace)
	// The lanIP-as-Service-VIP per-gateway notes/caches are keyed by gwName and keyed handlers
	// stop firing once the object is gone (its Services leave the gateway index and nothing
	// re-enqueues its partition sync), so forget them here to track live gateways only.
	c.natGwLanVipMergeNotes.Delete(gwName)
	c.natGwLanVipLastSync.Delete(gwName)
	if err := c.config.KubeClient.AppsV1().StatefulSets(stsNamespace).Delete(context.Background(),
		stsName, metav1.DeleteOptions{}); err != nil {
		if !k8serrors.IsNotFound(err) {
			klog.Errorf("failed deleting StatefulSet %s/%s for gateway %s: %v", stsNamespace, stsName, gwName, err)
			return err
		}
		if !hasHAFinalizer {
			return nil
		}
	}
	if hasHAFinalizer {
		return c.setNatGwHAFinalizer(gw, false)
	}
	if gw == nil {
		return nil
	}
	if err := c.OVNNbClient.DeleteLogicalRouterPolicies(gw.Spec.Vpc, util.NatGatewayVipPolicyPriority, natGwVipRouteExternalIDs(gw.Name)); err != nil {
		klog.Error(err)
		return err
	}
	return nil
}

const natGwHAFinalizer = "kubeovn.io/nat-gateway-ha"

func (c *Controller) setNatGwHAFinalizer(gw *kubeovnv1.VpcNatGateway, add bool) error {
	updated := gw.DeepCopy()
	if add {
		controllerutil.AddFinalizer(updated, natGwHAFinalizer)
	} else {
		controllerutil.RemoveFinalizer(updated, natGwHAFinalizer)
	}
	_, err := c.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Update(context.Background(), updated, metav1.UpdateOptions{})
	if err != nil {
		klog.Errorf("failed updating HA finalizer for gateway %s: %v", gw.Name, err)
	}
	return err
}

func (c *Controller) cleanupNatGwHA(gw *kubeovnv1.VpcNatGateway) error {
	ids := map[string]string{ovs.ExternalIDVendor: util.CniTypeName, ovs.ExternalIDVpcNatGateway: gw.Name}
	exists, err := c.OVNNbClient.LogicalRouterExists(gw.Spec.Vpc)
	if err != nil {
		return err
	}
	if exists {
		if err := c.OVNNbClient.DeleteLogicalRouterPolicies(gw.Spec.Vpc, util.NatGatewayVipPolicyPriority, natGwVipRouteExternalIDs(gw.Name)); err != nil {
			klog.Errorf("failed deleting VIP policies of gateway %s: %v", gw.Name, err)
			return err
		}
		for _, priority := range []int{util.NatGatewayStandbyPolicyPriority, util.NatGatewayPolicyPriority, util.NatGatewayDropPolicyPriority} {
			if err := c.OVNNbClient.DeleteLogicalRouterPolicies(gw.Spec.Vpc, priority, ids); err != nil {
				klog.Errorf("failed deleting HA policies of gateway %s at priority %d: %v", gw.Name, priority, err)
				return err
			}
		}
	}
	sessions, err := c.OVNNbClient.FindBFD(ids)
	if err != nil {
		return err
	}
	for _, session := range sessions {
		if err := c.OVNNbClient.DeleteBFD(session.UUID); err != nil {
			klog.Errorf("failed deleting BFD session %s for gateway %s: %v", session.UUID, gw.Name, err)
			return err
		}
	}
	return nil
}

// isVpcNatGwChanged checks if VpcNatGateway spec fields have changed compared to status.
// Note: User-defined annotations (gw.Spec.Annotations) are NOT checked here because
// updating StatefulSet Pod template annotations would trigger Pod recreation.
// TODO: support hot update of runtime Pod annotations directly via patch
func isVpcNatGwChanged(gw *kubeovnv1.VpcNatGateway) bool {
	if !slices.Equal(gw.Spec.ExternalSubnets, gw.Status.ExternalSubnets) {
		return true
	}
	if !slices.Equal(gw.Spec.Selector, gw.Status.Selector) {
		return true
	}
	if !reflect.DeepEqual(gw.Spec.Tolerations, gw.Status.Tolerations) {
		return true
	}
	if !reflect.DeepEqual(gw.Spec.Affinity, gw.Status.Affinity) {
		return true
	}
	return false
}

// routedVethAnnotationsChanged reports whether any routed-veth attachment or WAN routing
// annotations differ between the existing StatefulSet template and the newly generated one.
func routedVethAnnotationsChanged(oldAnnots, newAnnots map[string]string) bool {
	for _, key := range []string{
		util.VpcNatGatewayExternalAttachmentModeAnnotation,
		util.NatGwDrainAnnotation,
	} {
		if oldAnnots[key] != newAnnots[key] {
			return true
		}
	}
	if !util.IsNatGwRoutedVethMode(newAnnots) {
		return false
	}
	// Whether net1 skips IPAM follows the external NAD: the Pods must be recreated when the marker is
	// added (drop the Pod address) or removed (allocate one again).
	allocatedSuffix := fmt.Sprintf(util.AllocatedAnnotationTemplate, "")
	for key, val := range newAnnots {
		if strings.HasSuffix(key, allocatedSuffix) && oldAnnots[key] != val {
			return true
		}
	}
	for key := range oldAnnots {
		if _, ok := newAnnots[key]; !ok && strings.HasSuffix(key, allocatedSuffix) {
			return true
		}
	}
	return false
}

// hairpinSNATMode is the fallback hairpin rule the gateway script has to program for VIPs that are
// not floating IPs. On by default, which is what kube-proxy's Cluster traffic policy does: the
// backend then needs no route of its own for the reply to come back. FIP traffic is not covered
// by it: its hairpin rule is part of the FIP itself.
//
// The field is defaulted by the CRD, so nil only reaches here on a cluster whose CRD predates it.
// Reading nil as the default keeps that cluster on the documented behavior instead of silently
// inverting it.
func hairpinSNATMode(gw *kubeovnv1.VpcNatGateway) string {
	if gw.Spec.EnableLanIPAsHairpinSNAT != nil && !*gw.Spec.EnableLanIPAsHairpinSNAT {
		return hairpinSNATDisable
	}
	return hairpinSNATEnable
}

// syncNatGwHairpinSNAT programs spec.enableLanIpAsHairpinSnat on the gateway Pod when it differs
// from the state the status records as programmed. The chain is rewritten in place, so no Pod
// recreation.
//
// TODO: the status gate means out-of-band changes to the chain are not repaired. A replaced Pod
// re-converges through handleInitVpcNatGw, but a hand-run "nat-gateway.sh init" (the
// natGwScriptHostPath workflow) resets the fallback to off while the status still claims it is on,
// and nothing re-applies it until the Pod is replaced. Repairing it would mean reading the rule
// back on every reconcile, i.e. a pod exec per gateway event, which is why this is a note and not
// a fix.
func (c *Controller) syncNatGwHairpinSNAT(gw *kubeovnv1.VpcNatGateway, pod *corev1.Pod) error {
	mode := hairpinSNATMode(gw)
	if mode == gw.Status.HairpinSNAT {
		return nil
	}
	if err := c.execNatGwRulesInPods([]*corev1.Pod{pod}, natGwHairpinSNATSet, []string{mode}); err != nil {
		klog.Errorf("failed to set hairpin snat mode %s for nat gw %s, %v", mode, gw.Name, err)
		return err
	}
	return c.patchNatGwHairpinSNATStatus(gw.Name, mode)
}

func (c *Controller) getNatGwDesiredTCPConnLimit(gw *kubeovnv1.VpcNatGateway) int32 {
	if gw.Spec.TCPConnLimit != nil && *gw.Spec.TCPConnLimit > 0 {
		return *gw.Spec.TCPConnLimit
	}
	return 0
}

var (
	synRateRegex  = regexp.MustCompile(`^[1-9][0-9]*/(s|sec|second)$`)
	synBurstRegex = regexp.MustCompile(`^[1-9][0-9]*$`)
)

func cleanRateLimit(val string) string {
	trimmed := strings.TrimSpace(val)
	if trimmed == "" || trimmed == "0" || trimmed == "disable" || trimmed == "none" || strings.ContainsAny(trimmed, "\r\n") {
		return "0"
	}
	if synRateRegex.MatchString(trimmed) {
		return trimmed
	}
	klog.Warningf("invalid tcp syn rate %q, disabling rate limit", trimmed)
	return "0"
}

func cleanBurstLimit(val, fallback string) string {
	trimmed := strings.TrimSpace(val)
	if trimmed == "" || trimmed == "0" || strings.ContainsAny(trimmed, "\r\n") {
		return fallback
	}
	if synBurstRegex.MatchString(trimmed) {
		return trimmed
	}
	klog.Warningf("invalid tcp syn burst %q, falling back to %s", trimmed, fallback)
	return fallback
}

func (c *Controller) getNatGwTCPSynRateLimitArgs(gw *kubeovnv1.VpcNatGateway) []string {
	if gw.Spec.TCPSynRateLimit == nil {
		return []string{"0", "0", "0", "0"}
	}

	srcRate := cleanRateLimit(gw.Spec.TCPSynRateLimit.SrcRate)
	srcBurst := "0"
	if srcRate != "0" {
		srcBurst = cleanBurstLimit(gw.Spec.TCPSynRateLimit.SrcBurst, util.DefaultNatGwTCPSynSrcBurst)
	}

	dstRate := cleanRateLimit(gw.Spec.TCPSynRateLimit.DstRate)
	dstBurst := "0"
	if dstRate != "0" {
		dstBurst = cleanBurstLimit(gw.Spec.TCPSynRateLimit.DstBurst, util.DefaultNatGwTCPSynDstBurst)
	}

	return []string{srcRate, srcBurst, dstRate, dstBurst}
}

// getNatGwDataplaneMode 获取并校验指定 VPC NAT 网关的 DataplaneMode 配置。
func (c *Controller) getNatGwDataplaneMode(gw *kubeovnv1.VpcNatGateway) string {
	if gw == nil {
		return ""
	}
	mode, err := c.activeNatGatewayDataplaneMode(gw)
	if err != nil {
		klog.Errorf("resolve dataplane mode for gateway %s: %v", gw.Name, err)
		return ""
	}
	return mode
}

// isStatelessMode 判定指定模式字符串是否为 stateless-nft 无状态数据面模式。
func isStatelessMode(mode string) bool {
	return mode == util.NatDataplaneModeStatelessNft
}

func (c *Controller) syncNatGwTCPConnLimit(gw *kubeovnv1.VpcNatGateway, pod *corev1.Pod, force bool) error {
	desiredLimit := c.getNatGwDesiredTCPConnLimit(gw)
	dataplaneMode := c.getNatGwDataplaneMode(gw)

	effectiveLimit := desiredLimit
	if isStatelessMode(dataplaneMode) {
		effectiveLimit = 0
	}

	statusLimitMatches := (gw.Status.TCPConnLimit == nil && effectiveLimit == 0) ||
		(gw.Status.TCPConnLimit != nil && *gw.Status.TCPConnLimit == effectiveLimit)

	if !force && statusLimitMatches && gw.Status.DataplaneMode == dataplaneMode {
		return nil
	}

	effectiveLimitStr := strconv.FormatInt(int64(effectiveLimit), 10)
	args := []string{effectiveLimitStr, dataplaneMode}
	if err := c.execNatGwRulesInPods([]*corev1.Pod{pod}, natGwTCPConnLimitSet, args); err != nil {
		klog.Errorf("failed to set tcp connlimit %d for nat gw %s, %v", effectiveLimit, gw.Name, err)
		return err
	}

	return c.patchNatGwTCPConnLimitStatus(gw.Name, effectiveLimit)
}

func (c *Controller) syncNatGwTCPSynRateLimit(gw *kubeovnv1.VpcNatGateway, pod *corev1.Pod, force bool) error {
	args := c.getNatGwTCPSynRateLimitArgs(gw)
	isDesiredDisabled := args[0] == "0" && args[2] == "0"
	var desiredLimit *kubeovnv1.TCPSynRateLimit
	if !isDesiredDisabled {
		desiredLimit = &kubeovnv1.TCPSynRateLimit{
			SrcRate:  args[0],
			SrcBurst: args[1],
			DstRate:  args[2],
			DstBurst: args[3],
		}
	}

	statusMatches := (gw.Status.TCPSynRateLimit == nil && isDesiredDisabled) ||
		(gw.Status.TCPSynRateLimit != nil && desiredLimit != nil && *gw.Status.TCPSynRateLimit == *desiredLimit)

	if !force && statusMatches {
		return nil
	}

	if err := c.execNatGwRulesInPods([]*corev1.Pod{pod}, natGwTCPSynLimitSet, args); err != nil {
		klog.Errorf("failed to set tcp syn limit for nat gw %s, %v", gw.Name, err)
		return err
	}

	return c.patchNatGwTCPSynRateLimitStatus(gw.Name, desiredLimit)
}

func (c *Controller) patchNatGwTCPSynRateLimitStatus(key string, limit *kubeovnv1.TCPSynRateLimit) error {
	oriGw, err := c.vpcNatGatewayLister.Get(key)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Errorf("failed to get vpc nat gw %s, %v", key, err)
		return err
	}
	if (oriGw.Status.TCPSynRateLimit == nil && limit == nil) ||
		(oriGw.Status.TCPSynRateLimit != nil && limit != nil && *oriGw.Status.TCPSynRateLimit == *limit) {
		return nil
	}
	patch, err := json.Marshal(map[string]any{"status": map[string]any{"tcpSynRateLimit": limit}})
	if err != nil {
		klog.Errorf("failed to marshal status.tcpSynRateLimit patch for vpc nat gw %s: %v", key, err)
		return err
	}
	_, err = c.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Patch(context.Background(), oriGw.Name, types.MergePatchType,
		patch, metav1.PatchOptions{}, "status")
	if err != nil {
		klog.Errorf("failed to patch status.tcpSynRateLimit for vpc nat gw %s: %v", oriGw.Name, err)
		return err
	}
	return nil
}

func (c *Controller) patchNatGwTCPConnLimitStatus(key string, limit int32) error {
	oriGw, err := c.vpcNatGatewayLister.Get(key)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Errorf("failed to get vpc nat gw %s, %v", key, err)
		return err
	}
	dataplaneMode := c.getNatGwDataplaneMode(oriGw)
	if oriGw.Status.TCPConnLimit != nil && *oriGw.Status.TCPConnLimit == limit && oriGw.Status.DataplaneMode == dataplaneMode {
		return nil
	}
	patch, err := json.Marshal(map[string]any{"status": map[string]any{
		"tcpConnLimit":  limit,
		"dataplaneMode": dataplaneMode,
	}})
	if err != nil {
		klog.Errorf("failed to marshal status.tcpConnLimit=%d patch for vpc nat gw %s: %v", limit, key, err)
		return err
	}
	_, err = c.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Patch(context.Background(), oriGw.Name, types.MergePatchType,
		patch, metav1.PatchOptions{}, "status")
	if err != nil {
		klog.Errorf("failed to patch status.tcpConnLimit=%d for vpc nat gw %s: %v", limit, oriGw.Name, err)
	}
	return err
}

func (c *Controller) handleAddOrUpdateVpcNatGw(key string) error {
	gw, err := c.vpcNatGatewayLister.Get(key)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Error(err)
		return err
	}
	if !gw.DeletionTimestamp.IsZero() {
		return nil
	}
	if err = c.rejectStaleVpcNatGwQoSGeneration(gw); err != nil {
		return err
	}

	mode, err := util.NatGatewayDataplaneMode(gw)
	if err != nil {
		klog.Errorf("failed to validate dataplane mode for gateway %s: %v", key, err)
		return err
	}
	// 网关数据面模式不可变，若需切换必须删除并重新创建网关
	if gw.Status.DataplaneMode != "" && gw.Status.DataplaneMode != mode {
		err = fmt.Errorf("gateway %s: dataplane mode is immutable (%q -> %q); delete and recreate the gateway to switch mode", key, gw.Status.DataplaneMode, mode)
		klog.Error(err)
		return err
	}
	isEstablished := gw.Status.HairpinSNAT != ""
	if !isEstablished && c.podsLister != nil {
		if pods, podErr := c.getNatGwPods(key, c.natGwNamespace(gw), false); podErr == nil && len(pods) > 0 {
			allInited := true
			for _, pod := range pods {
				if pod.Annotations[util.VpcNatGatewayInitAnnotation] == "" {
					allInited = false
					break
				}
			}
			isEstablished = allInited
		}
	}
	if gw.Status.DataplaneMode == "" && mode == util.NatDataplaneModeStatelessNft && isEstablished {
		err = fmt.Errorf("gateway %s: dataplane mode is immutable (stateful -> %q); delete and recreate the gateway to switch mode", key, mode)
		klog.Error(err)
		return err
	}
	// 无状态模式（notrack）绕过 conntrack，不支持配置 tcpConnLimit
	if mode == util.NatDataplaneModeStatelessNft && gw.Spec.TCPConnLimit != nil && *gw.Spec.TCPConnLimit > 0 {
		err = fmt.Errorf("gateway %s: stateless dataplane mode does not support tcpConnLimit (must be 0 or unset)", key)
		klog.Error(err)
		return err
	}

	// create nat gw statefulset
	c.vpcNatGwKeyMutex.LockKey(key)
	defer func() { _ = c.vpcNatGwKeyMutex.UnlockKey(key) }()
	klog.Infof("handle add/update vpc nat gateway %s", key)

	if vpcNatEnabled != "true" {
		return errors.New("iptables nat gw not enable")
	}

	if _, err := c.vpcsLister.Get(gw.Spec.Vpc); err != nil {
		err = fmt.Errorf("failed to get vpc '%s', err: %w", gw.Spec.Vpc, err)
		klog.Error(err)
		return err
	}
	if _, err := c.subnetsLister.Get(gw.Spec.Subnet); err != nil {
		err = fmt.Errorf("failed to get subnet '%s', err: %w", gw.Spec.Subnet, err)
		klog.Error(err)
		return err
	}

	var natGwPodContainerRestartCount int32
	var backfillErr error
	pods, podErr := c.getNatGwPods(key, c.natGwNamespace(gw), false)
	if podErr == nil {
		for _, pod := range pods {
			if err = c.backfillVpcNatGwLanIPFromPod(pod, key); err != nil && backfillErr == nil {
				// backfill failed (e.g. subnet lister not synced, API patch error).
				// Continue the reconcile so the StatefulSet is still created/updated,
				// then return backfillErr at the end so the work queue retries with
				// rate-limited backoff.
				backfillErr = err
				klog.Warningf("failed to backfill lanIP for vpc nat gateway %s: %v; will retry", key, backfillErr)
			}
			for _, containerStatus := range pod.Status.ContainerStatuses {
				if containerStatus.Name == vpcNatGwContainerName && containerStatus.RestartCount > natGwPodContainerRestartCount {
					natGwPodContainerRestartCount = containerStatus.RestartCount
				}
			}
		}
	}
	needRestartRecovery := natGwPodContainerRestartCount > 0

	// check or create statefulset
	needToCreate := false
	oldSts, err := c.config.KubeClient.AppsV1().StatefulSets(c.natGwNamespace(gw)).
		Get(context.Background(), util.GenNatGwName(gw.Name), metav1.GetOptions{})
	if err != nil {
		if !k8serrors.IsNotFound(err) {
			klog.Error(err)
			return err
		}
		needToCreate, oldSts = true, nil
	}
	gwChanged := isVpcNatGwChanged(gw)

	newSts, err := c.genNatGwStatefulSet(gw, oldSts, natGwPodContainerRestartCount)
	if err != nil {
		klog.Error(err)
		return err
	}

	// Handle StatefulSet creation (early return - QoS will be handled in init flow)
	if needToCreate {
		if _, err := c.config.KubeClient.AppsV1().StatefulSets(c.natGwNamespace(gw)).
			Create(context.Background(), newSts, metav1.CreateOptions{}); err != nil {
			err := fmt.Errorf("failed to create statefulset '%s', err: %w", newSts.Name, err)
			klog.Error(err)
			return err
		}
		if err = c.patchNatGwStatus(key); err != nil {
			klog.Errorf("failed to patch nat gw sts status for nat gw %s, %v", key, err)
			return err
		}
		return nil
	}

	// Handle StatefulSet update if needed
	// WARNING: Updating the StatefulSet Pod template triggers NAT GW Pod recreation.
	// TODO: support hot update of runtime Pod annotations directly via patch
	routedVethChanged := oldSts != nil && routedVethAnnotationsChanged(oldSts.Spec.Template.Annotations, newSts.Spec.Template.Annotations)
	if gwChanged || needRestartRecovery || routedVethChanged || natGwHAWorkloadChanged(oldSts, newSts) {
		newSts.ResourceVersion = oldSts.ResourceVersion
		podTemplateChanged := !reflect.DeepEqual(oldSts.Spec.Template, newSts.Spec.Template)
		klog.Warningf("updating NAT gateway StatefulSet %s/%s: gateway spec changed=%t, restart recovery=%t, container restart count=%d, pod template changed=%t; a changed pod template triggers Pod recreation",
			newSts.Namespace, newSts.Name, gwChanged, needRestartRecovery, natGwPodContainerRestartCount, podTemplateChanged)
		if _, err := c.config.KubeClient.AppsV1().StatefulSets(c.natGwNamespace(gw)).
			Update(context.Background(), newSts, metav1.UpdateOptions{}); err != nil {
			err := fmt.Errorf("failed to update statefulset '%s', err: %w", newSts.Name, err)
			klog.Error(err)
			return err
		}
	}
	if util.IsNatGwHAMode(gw) || controllerutil.ContainsFinalizer(gw, natGwHAFinalizer) || gw.Status.ActiveInstance != "" || slices.ContainsFunc(pods, natGwPodHasActiveBackupState) {
		pods, err = c.listNatGwPods(gw)
		if err != nil {
			klog.Errorf("failed to list pods for HA reconciliation of nat gateway %s: %v", key, err)
			return err
		}
		if util.IsNatGwHAMode(gw) && !controllerutil.ContainsFinalizer(gw, natGwHAFinalizer) {
			if err := c.setNatGwHAFinalizer(gw, true); err != nil {
				return err
			}
		}
		if err = c.reconcileNatGwHA(gw, pods); err != nil {
			return err
		}
		if !util.IsNatGwHAMode(gw) && controllerutil.ContainsFinalizer(gw, natGwHAFinalizer) {
			if err := c.setNatGwHAFinalizer(gw, false); err != nil {
				return err
			}
		}
	}

	if err = c.patchNatGwStatus(key); err != nil {
		return err
	}

	pending, err := c.releaseNatGwNoIPAMNet1IPs(gw, newSts)
	if err != nil {
		klog.Errorf("failed to release net1 addresses of nat gw %s: %v", key, err)
		return err
	}
	if pending {
		c.addOrUpdateVpcNatGatewayQueue.AddAfter(key, 3*time.Second)
	}

	// Service reconciliation replays share-DNAT identities after instance replacement.
	// HA reconciliation also updates their VIP routes when the active gateway changes.

	// Handle QoS update (independent of StatefulSet changes)
	var desiredQoS *kubeovnv1.QoSPolicy
	if gw.Spec.QoSPolicy != "" && gw.Status.QoSPolicy == gw.Spec.QoSPolicy {
		if desiredQoS, err = c.getAvailableQoSPolicy(gw.Spec.QoSPolicy); err != nil {
			return err
		}
	}
	qosUIDMismatch := desiredQoS != nil && gw.Labels[util.QoSPolicyUIDLabel] != string(desiredQoS.UID)
	if gw.Spec.QoSPolicy != gw.Status.QoSPolicy || qosUIDMismatch {
		if gw.Status.QoSPolicy != "" {
			if err = c.execNatGwQoS(gw, gw.Status.QoSPolicy, QoSDel); err != nil {
				klog.Errorf("failed to del qos for nat gw %s, %v", key, err)
				return err
			}
		}
		if gw.Spec.QoSPolicy != "" {
			if err = c.execNatGwQoS(gw, gw.Spec.QoSPolicy, QoSAdd); err != nil {
				klog.Errorf("failed to add qos for nat gw %s, %v", key, err)
				return err
			}
		}
		if err := c.updateCrdNatGwLabels(key, gw.Spec.QoSPolicy); err != nil {
			err := fmt.Errorf("failed to update nat gw %s: %w", gw.Name, err)
			klog.Error(err)
			return err
		}
		if err = c.patchNatGwQoSStatus(key, gw.Spec.QoSPolicy); err != nil {
			klog.Errorf("failed to patch nat gw qos status for nat gw %s, %v", key, err)
			return err
		}
	}

	// Hairpin SNAT and TCP connlimit/synlimit are hot-applied like QoS: the gateway script rewrites the chain in place.
	// getNatGwPods only returns running pods, and only initialized ones hold the chains.
	for _, pod := range pods {
		if _, hasInit := pod.Annotations[util.VpcNatGatewayInitAnnotation]; hasInit {
			if err = c.syncNatGwHairpinSNAT(gw, pod); err != nil {
				return err
			}
			if err = c.syncNatGwTCPConnLimit(gw, pod, false); err != nil {
				return err
			}
			if err = c.syncNatGwTCPSynRateLimit(gw, pod, false); err != nil {
				return err
			}
		}
	}

	// Return backfillErr last so the StatefulSet work above is always attempted,
	// but the work queue still retries with rate-limited backoff if backfill failed.
	return backfillErr
}

func (c *Controller) handleNatGwBFDStatusChange(key string) error {
	startedAt := time.Now()
	c.vpcNatGwKeyMutex.LockKey(key)
	defer func() { _ = c.vpcNatGwKeyMutex.UnlockKey(key) }()
	lockAcquiredAt := time.Now()

	gw, err := c.vpcNatGatewayLister.Get(key)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Errorf("failed to get nat gw %s after BFD status change: %v", key, err)
		return err
	}
	if !gw.DeletionTimestamp.IsZero() || !util.IsNatGwActiveBackup(gw) || !gw.Spec.BFD.Enabled {
		return nil
	}

	pods, err := c.listNatGwPods(gw)
	if err != nil {
		klog.Errorf("failed to list pods for BFD-triggered HA reconciliation of nat gw %s: %v", key, err)
		return err
	}

	klog.Infof("start BFD-triggered HA reconciliation for nat gw %s after %s gateway-lock wait", key, lockAcquiredAt.Sub(startedAt))
	if err = c.reconcileNatGwHA(gw, pods); err != nil {
		klog.Errorf("failed BFD-triggered HA reconciliation for nat gw %s: %v", key, err)
		return err
	}
	if err = c.patchNatGwStatus(key); err != nil {
		klog.Errorf("failed to patch status after BFD-triggered HA reconciliation for nat gw %s: %v", key, err)
		return err
	}
	klog.Infof("completed BFD-triggered HA reconciliation for nat gw %s in %s", key, time.Since(startedAt))
	return nil
}

func (c *Controller) rejectStaleVpcNatGwQoSGeneration(gw *kubeovnv1.VpcNatGateway) error {
	if gw.Status.QoSPolicy == "" || gw.Labels[util.QoSPolicyUIDLabel] == "" {
		return nil
	}
	qos, err := c.qosPoliciesLister.Get(gw.Status.QoSPolicy)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if !controllerutil.ContainsFinalizer(qos, util.KubeOVNControllerFinalizer) {
		return fmt.Errorf("vpc nat gateway %s is waiting for qos policy %s controller reconcile to restore its finalizer", gw.Name, gw.Status.QoSPolicy)
	}
	if gw.Labels[util.QoSPolicyUIDLabel] != string(qos.UID) {
		return fmt.Errorf("vpc nat gateway %s references a previous generation of qos policy %s; delete and recreate the gateway before applying the new generation", gw.Name, gw.Status.QoSPolicy)
	}
	return nil
}

func (c *Controller) handleInitVpcNatGw(key string) error {
	if err := c.initVpcNatGwReplicas(key); err != nil {
		return err
	}
	gw, err := c.vpcNatGatewayLister.Get(key)
	if k8serrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !util.IsNatGwActiveBackup(gw) || !gw.DeletionTimestamp.IsZero() {
		return nil
	}
	pods, err := c.listNatGwPods(gw)
	if err != nil {
		return err
	}
	var retryErr error
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning || natGwPodPendingInit(pod) || natGwReplayReady(pod) {
			continue
		}
		if err := c.replayNatGwPod(gw, pod); err != nil {
			klog.Errorf("failed to replay NAT gateway %s on %s/%s (%s): %v", key, pod.Namespace, pod.Name, pod.UID, err)
			retryErr = err
			continue
		}
		c.enqueueAddOrUpdateVpcNatGwByName(key, "replica-replayed")
	}
	return retryErr
}

func (c *Controller) initVpcNatGwReplicas(key string) error {
	gw, err := c.vpcNatGatewayLister.Get(key)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Error(err)
		return err
	}
	// A terminating gateway can still be queued by pod update events, but this path both programs
	// the pod and writes the gateway's QoS credential.
	if !gw.DeletionTimestamp.IsZero() {
		return nil
	}

	if vpcNatEnabled != "true" {
		return errors.New("iptables nat gw not enable")
	}

	c.vpcNatGwKeyMutex.LockKey(key)
	defer func() { _ = c.vpcNatGwKeyMutex.UnlockKey(key) }()
	klog.Infof("handle init vpc nat gateway %s", key)

	dataplaneMode, err := c.activeNatGatewayDataplaneMode(gw)
	if err != nil {
		klog.Errorf("failed to get active dataplane mode for gateway %s: %v", key, err)
		return err
	}

	// subnet for vpc-nat-gw has been checked when create vpc-nat-gw

	pods, err := c.getNatGwPods(key, c.natGwNamespace(gw), false)
	if err != nil {
		err := fmt.Errorf("failed to get nat gw %s pods: %w", gw.Name, err)
		klog.Error(err)
		return err
	}

	var initAny bool
	for _, pod := range pods {
		if _, hasInit := pod.Annotations[util.VpcNatGatewayInitAnnotation]; hasInit {
			continue
		}
		if err := c.initNatGwPod(gw, pod, key, dataplaneMode); err != nil {
			return err
		}
		initAny = true
	}
	if !initAny || util.IsNatGwActiveBackup(gw) {
		return nil
	}

	c.updateVpcFloatingIPQueue.Add(key)
	c.updateVpcDnatQueue.Add(key)
	c.updateVpcSnatQueue.Add(key)
	c.updateVpcSubnetQueue.Add(key)
	c.updateVpcEipQueue.Add(key)
	return nil
}

func (c *Controller) initNatGwPod(gw *kubeovnv1.VpcNatGateway, pod *corev1.Pod, key, dataplaneMode string) error {
	natGwCreatedAT = pod.CreationTimestamp.Format("2006-01-02T15:04:05")
	klog.V(3).Infof("nat gw pod '%s/%s' inited at %s", pod.Namespace, pod.Name, natGwCreatedAT)
	// During initialization, when KubeOVN is running on non primary cni mode, we need to ensure the NAT gateway interfaces
	// are properly configured. We extract the interfaces from the runtime Pod annotations (network-status).
	var interfaces []string
	if c.config.EnableNonPrimaryCNI {
		networkStatusAnnotations := pod.Annotations[nadv1.NetworkStatusAnnot]
		var externalNadIfName string
		if util.IsNatGwRoutedVethMode(pod.Annotations) {
			externalNadIfName = util.NatGwExternalInterface
		} else {
			// extract external nad interface name
			externalNadNs, externalNadName, nadErr := c.getExternalSubnetNad(gw)
			if nadErr != nil {
				klog.Errorf("failed to get external subnet NAD for gateway %s: %v", gw.Name, nadErr)
				return nadErr
			}
			externalNadFullName := fmt.Sprintf("%s/%s", externalNadNs, externalNadName)
			var err error
			externalNadIfName, err = util.GetNadInterfaceFromNetworkStatusAnnotation(networkStatusAnnotations, externalNadFullName)
			if err != nil {
				klog.Errorf("failed to extract external nad interface name from runtime Pod annotation network-status, %v", err)
				return err
			}
		}
		// extract vpc nad interface name
		providers, err := c.getPodProviders(pod)
		if err != nil || len(providers) == 0 {
			klog.Errorf("failed to get providers for pod %s/%s: %v", pod.Namespace, pod.Name, err)
			return fmt.Errorf("failed to get providers for pod %s/%s: %w", pod.Namespace, pod.Name, err)
		}
		// if more than one provider exists, use the first one
		provider := providers[0]
		providerParts := strings.Split(provider, ".")
		if len(providerParts) < 2 {
			klog.Errorf("failed to format provider %s for pod %s/%s", provider, pod.Namespace, pod.Name)
			return fmt.Errorf("failed to format provider %s parts for pod %s/%s", provider, pod.Namespace, pod.Name)
		}
		vpcNadName, vpcNadNamespace := providerParts[0], providerParts[1]
		vpcNadFullName := fmt.Sprintf("%s/%s", vpcNadNamespace, vpcNadName)
		vpcNadIfName, err := util.GetNadInterfaceFromNetworkStatusAnnotation(networkStatusAnnotations, vpcNadFullName)
		if err != nil {
			klog.Errorf("failed to extract internal nad interface name from runtime Pod annotation network-status, %v", err)
			return err
		}

		klog.Infof("nat gw pod %s/%s internal nad interface %s, external nad interface %s", pod.Namespace, pod.Name, vpcNadIfName, externalNadIfName)
		interfaces = []string{
			strings.Join([]string{vpcNadIfName, externalNadIfName}, ","),
		}
	}
	// Routed through execNatGwRulesInPods like the hairpin command below, so the whole init path
	// goes through the one exec seam the tests stub.
	if err := c.execNatGwRulesInPods([]*corev1.Pod{pod}, natGwInit, interfaces); err != nil {
		// Check if this is a transient initialization error (e.g., first attempt before iptables chains are created)
		// The init script may fail on first run but succeed on retry after chains are established
		klog.Warningf("vpc nat gateway %s init attempt failed (will retry): %v", key, err)
		return fmt.Errorf("failed to init vpc nat gateway, %w", err)
	}

	// 无状态网关在 Pod 内初始化基础 nft 表及 TCP MSS 自动钳制
	if dataplaneMode == util.NatDataplaneModeStatelessNft {
		if err := c.execNatGwRulesInPods([]*corev1.Pod{pod}, natGwStatelessInit, nil); err != nil {
			klog.Errorf("initialize stateless gateway %s: %v", key, err)
			return err
		}
	}
	if err := c.patchNatGwDataplaneModeStatus(key, dataplaneMode); err != nil {
		klog.Errorf("failed to patch dataplane mode %s for nat gw %s: %v", dataplaneMode, key, err)
		return err
	}

	mode := hairpinSNATMode(gw)
	if err := c.execNatGwRulesInPods([]*corev1.Pod{pod}, natGwHairpinSNATSet, []string{mode}); err != nil {
		klog.Errorf("failed to set hairpin snat state %s for nat gw %s, %v", mode, key, err)
		return err
	}
	if err := c.patchNatGwHairpinSNATStatus(key, mode); err != nil {
		klog.Errorf("failed to patch hairpin snat status for nat gw %s, %v", key, err)
		return err
	}

	if err := c.syncNatGwTCPConnLimit(gw, pod, true); err != nil {
		klog.Errorf("failed to set tcp connlimit during init for nat gw %s: %v", key, err)
		return err
	}

	if err := c.syncNatGwTCPSynRateLimit(gw, pod, true); err != nil {
		klog.Errorf("failed to set tcp syn limit during init for nat gw %s: %v", key, err)
		return err
	}

	if gw.Spec.QoSPolicy != "" {
		if err := c.execNatGwQoS(gw, gw.Spec.QoSPolicy, QoSAdd); err != nil {
			klog.Errorf("failed to add qos for nat gw %s, %v", key, err)
			return err
		}
	}
	// if update qos success, will update nat gw status
	if gw.Spec.QoSPolicy != gw.Status.QoSPolicy {
		if err := c.patchNatGwQoSStatus(key, gw.Spec.QoSPolicy); err != nil {
			klog.Errorf("failed to patch status for nat gw %s, %v", key, err)
			return err
		}
	}

	if err := c.updateCrdNatGwLabels(gw.Name, gw.Spec.QoSPolicy); err != nil {
		err := fmt.Errorf("failed to update nat gw %s: %w", gw.Name, err)
		klog.Error(err)
		return err
	}

	patch := util.KVPatch{util.VpcNatGatewayInitAnnotation: "true"}
	if err := util.PatchAnnotations(c.config.KubeClient.CoreV1().Pods(pod.Namespace), pod.Name, patch); err != nil {
		err := fmt.Errorf("failed to patch pod %s/%s: %w", pod.Namespace, pod.Name, err)
		klog.Error(err)
		return err
	}
	return nil
}

func (c *Controller) handleUpdateVpcFloatingIP(natGwKey string) error {
	if vpcNatEnabled != "true" {
		return errors.New("iptables nat gw not enable")
	}

	c.vpcNatGwKeyMutex.LockKey(natGwKey)
	defer func() { _ = c.vpcNatGwKeyMutex.UnlockKey(natGwKey) }()
	klog.Infof("handle update vpc fip %s", natGwKey)

	// refresh exist fips
	if err := c.initCreateAt(natGwKey); err != nil {
		err = fmt.Errorf("failed to init nat gw pod '%s' create at, %w", natGwKey, err)
		klog.Error(err)
		return err
	}

	fips, err := c.iptablesFipsLister.List(labels.SelectorFromSet(labels.Set{util.VpcNatGatewayNameLabel: natGwKey}))
	if err != nil {
		err := fmt.Errorf("failed to get all fips, %w", err)
		klog.Error(err)
		return err
	}

	for _, fip := range fips {
		if fip.Status.Redo != natGwCreatedAT {
			klog.V(3).Infof("redo fip %s", fip.Name)
			if err = c.redoFip(fip.Name, natGwCreatedAT, false); err != nil {
				klog.Errorf("failed to update eip '%s' to re-apply, %v", fip.Spec.EIP, err)
				return err
			}
		}
	}
	return nil
}

func (c *Controller) handleUpdateVpcEip(natGwKey string) error {
	if vpcNatEnabled != "true" {
		return errors.New("iptables nat gw not enable")
	}

	c.vpcNatGwKeyMutex.LockKey(natGwKey)
	defer func() { _ = c.vpcNatGwKeyMutex.UnlockKey(natGwKey) }()
	klog.Infof("handle update vpc eip %s", natGwKey)

	// refresh exist fips
	if err := c.initCreateAt(natGwKey); err != nil {
		err = fmt.Errorf("failed to init nat gw pod '%s' create at, %w", natGwKey, err)
		klog.Error(err)
		return err
	}
	eips, err := c.iptablesEipsLister.List(labels.Everything())
	if err != nil {
		err = fmt.Errorf("failed to get eip list, %w", err)
		klog.Error(err)
		return err
	}
	for _, eip := range eips {
		if eip.Spec.NatGwDp == natGwKey && eip.Status.Redo != natGwCreatedAT {
			klog.V(3).Infof("redo eip %s", eip.Name)
			if err = c.patchEipStatus(eip.Name, "", natGwCreatedAT, "", false); err != nil {
				klog.Errorf("failed to update eip '%s' to re-apply, %v", eip.Name, err)
				return err
			}
		}
	}
	return nil
}

func (c *Controller) handleUpdateVpcSnat(natGwKey string) error {
	if vpcNatEnabled != "true" {
		return errors.New("iptables nat gw not enable")
	}

	c.vpcNatGwKeyMutex.LockKey(natGwKey)
	defer func() { _ = c.vpcNatGwKeyMutex.UnlockKey(natGwKey) }()
	klog.Infof("handle update vpc snat %s", natGwKey)

	// refresh exist snats
	if err := c.initCreateAt(natGwKey); err != nil {
		err = fmt.Errorf("failed to init nat gw pod '%s' create at, %w", natGwKey, err)
		klog.Error(err)
		return err
	}
	snats, err := c.iptablesSnatRulesLister.List(labels.SelectorFromSet(labels.Set{util.VpcNatGatewayNameLabel: natGwKey}))
	if err != nil {
		err = fmt.Errorf("failed to get all snats, %w", err)
		klog.Error(err)
		return err
	}
	for _, snat := range snats {
		if snat.Status.Redo != natGwCreatedAT {
			klog.V(3).Infof("redo snat %s", snat.Name)
			if err = c.redoSnat(snat.Name, natGwCreatedAT, false); err != nil {
				err = fmt.Errorf("failed to update eip '%s' to re-apply, %w", snat.Spec.EIP, err)
				klog.Error(err)
				return err
			}
		}
	}
	return nil
}

func (c *Controller) handleUpdateVpcDnat(natGwKey string) error {
	if vpcNatEnabled != "true" {
		return errors.New("iptables nat gw not enable")
	}

	c.vpcNatGwKeyMutex.LockKey(natGwKey)
	defer func() { _ = c.vpcNatGwKeyMutex.UnlockKey(natGwKey) }()
	klog.Infof("handle update vpc dnat %s", natGwKey)

	// refresh exist dnats
	if err := c.initCreateAt(natGwKey); err != nil {
		err = fmt.Errorf("failed to init nat gw pod '%s' create at, %w", natGwKey, err)
		klog.Error(err)
		return err
	}

	dnats, err := c.iptablesDnatRulesLister.List(labels.SelectorFromSet(labels.Set{util.VpcNatGatewayNameLabel: natGwKey}))
	if err != nil {
		err = fmt.Errorf("failed to get all dnats, %w", err)
		klog.Error(err)
		return err
	}
	for _, dnat := range dnats {
		// Every share object is an accounting record. This includes objects created by the old
		// implementation before the record label existed; the Service reconcile migrates them.
		if dnat.Spec.Type == kubeovnv1.DnatRuleTypeShare {
			continue
		}
		if dnat.Status.Redo != natGwCreatedAT {
			klog.V(3).Infof("redo dnat %s", dnat.Name)
			if err = c.redoDnat(dnat.Name, natGwCreatedAT, false); err != nil {
				err := fmt.Errorf("failed to update dnat '%s' to redo, %w", dnat.Name, err)
				klog.Error(err)
				return err
			}
		}
	}
	// Service records never redo themselves. Reconcile the Services bound to this gateway so the
	// only share-DNAT writer restores the new gateway instance. The lanIP identity partition is
	// rebuilt by its own complete-set sync for the same reason.
	c.enqueueGwNftableLbServicesForNatGw(natGwKey)
	c.enqueueNatGwLanVipSync(natGwKey)
	return nil
}

func (c *Controller) getIptablesVersion(pod *corev1.Pod) (version string, err error) {
	operation := getIptablesVersion
	cmd := fmt.Sprintf("bash %s %s", vpcNatGwScriptPath, operation)
	klog.V(3).Info(cmd)
	stdOutput, errOutput, err := util.ExecuteCommandInContainer(c.config.KubeClient, c.config.KubeRestConfig, pod.Namespace, pod.Name, vpcNatGwContainerName, []string{"/bin/bash", "-c", cmd}...)
	if err != nil {
		if len(errOutput) > 0 {
			klog.Errorf("failed to ExecuteCommandInContainer, errOutput: %v", errOutput)
		}
		if len(stdOutput) > 0 {
			klog.V(3).Infof("failed to ExecuteCommandInContainer, stdOutput: %v", stdOutput)
		}
		klog.Error(err)
		return "", err
	}

	if len(stdOutput) > 0 {
		klog.V(3).Infof("ExecuteCommandInContainer stdOutput: %v", stdOutput)
	}

	if len(errOutput) > 0 {
		klog.Errorf("failed to ExecuteCommandInContainer errOutput: %v", errOutput)
		return "", err
	}

	versionMatcher := regexp.MustCompile(`v([0-9]+(\.[0-9]+)+)`)
	match := versionMatcher.FindStringSubmatch(stdOutput)
	if match == nil {
		return "", fmt.Errorf("no iptables version found in string: %s", stdOutput)
	}
	return match[1], nil
}

func (c *Controller) handleUpdateNatGwSubnetRoute(natGwKey string) error {
	gw, err := c.vpcNatGatewayLister.Get(natGwKey)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Error(err)
		return err
	}

	if vpcNatEnabled != "true" {
		return errors.New("iptables nat gw not enable")
	}

	c.vpcNatGwKeyMutex.LockKey(natGwKey)
	defer func() { _ = c.vpcNatGwKeyMutex.UnlockKey(natGwKey) }()
	klog.Infof("handle update subnet route for nat gateway %s", natGwKey)

	pods, err := c.getNatGwPods(natGwKey, c.natGwNamespace(gw), false)
	if err != nil {
		err = fmt.Errorf("failed to get nat gw '%s' pods, %w", natGwKey, err)
		klog.Error(err)
		return err
	}
	return c.syncNatGwSubnetRoutes(gw, pods)
}

func (c *Controller) syncNatGwSubnetRoutes(gw *kubeovnv1.VpcNatGateway, pods []*corev1.Pod) error {
	pod := pods[0]

	v4InternalGw, _, err := c.GetGwBySubnet(gw.Spec.Subnet)
	if err != nil {
		err = fmt.Errorf("failed to get gw, err: %w", err)
		klog.Error(err)
		return err
	}
	vpc, err := c.vpcsLister.Get(gw.Spec.Vpc)
	if err != nil {
		err = fmt.Errorf("failed to get vpc, err: %w", err)
		klog.Error(err)
		return err
	}

	// update route table
	var newCIDRS, oldCIDRs, toBeDelCIDRs []string
	// Map of subnet provider to CIDRs, used to generate/update runtime Pod annotations
	newProviderCIDRMap := make(map[string][]string)

	if len(vpc.Status.Subnets) > 0 {
		for _, s := range vpc.Status.Subnets {
			subnet, err := c.subnetsLister.Get(s)
			if err != nil {
				err = fmt.Errorf("failed to get subnet, err: %w", err)
				klog.Error(err)
				return err
			}
			if subnet.Spec.Vlan != "" && !subnet.Spec.U2OInterconnection {
				continue
			}
			if !isOvnSubnet(subnet) || !subnet.Status.IsValidated() {
				continue
			}
			if v4Cidr, _ := util.SplitStringIP(subnet.Spec.CIDRBlock); v4Cidr != "" {
				newCIDRS = append(newCIDRS, v4Cidr)
				// Store the provider and CIDR for later use to update runtime Pod annotations
				newProviderCIDRMap[subnet.Spec.Provider] = append(newProviderCIDRMap[subnet.Spec.Provider], v4Cidr)
			}
		}
	}
	// Get all the CIDRs that are already in the runtime Pod annotations
	for annotation, value := range pod.Annotations {
		if strings.Contains(annotation, ".kubernetes.io/vpc_cidrs") {
			var existingCIDR []string
			if err = json.Unmarshal([]byte(value), &existingCIDR); err != nil {
				klog.Error(err)
				return err
			}
			// Defense in depth: validate CIDR format before using in shell commands
			for _, cidr := range existingCIDR {
				if err = util.CheckCidrs(cidr); err != nil {
					klog.Warningf("skipping invalid CIDR %q from annotation %q: %v", cidr, annotation, err)
					continue
				}
				oldCIDRs = append(oldCIDRs, cidr)
			}
		}
	}
	for _, old := range oldCIDRs {
		if !slices.Contains(newCIDRS, old) {
			toBeDelCIDRs = append(toBeDelCIDRs, old)
		}
	}

	if len(newCIDRS) > 0 {
		var rules []string
		for _, cidr := range newCIDRS {
			if !util.CIDRContainIP(cidr, v4InternalGw) {
				rules = append(rules, fmt.Sprintf("%s,%s", cidr, v4InternalGw))
			}
		}
		if len(rules) > 0 {
			if err = c.execNatGwRulesInPods(pods, natGwSubnetRouteAdd, rules); err != nil {
				err = fmt.Errorf("failed to exec nat gateway rule, err: %w", err)
				klog.Error(err)
				return err
			}
		}
	}

	if len(toBeDelCIDRs) > 0 {
		for _, cidr := range toBeDelCIDRs {
			if err = c.execNatGwRulesInPods(pods, natGwSubnetRouteDel, []string{cidr}); err != nil {
				err = fmt.Errorf("failed to exec nat gateway rule, err: %w", err)
				klog.Error(err)
				return err
			}
		}
	}

	// Generate runtime Pod annotations for vpc_cidrs (one per subnet provider)
	patch := util.KVPatch{}

	// Track existing vpc_cidrs runtime Pod annotations to identify stale ones
	existingProviders := make(map[string]bool)
	for annotation := range pod.Annotations {
		if strings.Contains(annotation, ".kubernetes.io/vpc_cidrs") {
			// Extract provider name from annotation key: <provider>.kubernetes.io/vpc_cidrs
			parts := strings.Split(annotation, ".kubernetes.io/vpc_cidrs")
			if len(parts) == 2 && parts[1] == "" {
				provider := parts[0]
				existingProviders[provider] = true
			}
		}
	}

	// Add/update runtime Pod annotations for current providers
	for provider, cidrs := range newProviderCIDRMap {
		cidrBytes, err := json.Marshal(cidrs)
		if err != nil {
			klog.Errorf("marshal vpc_cidrs annotation failed %v", err)
			return err
		}
		patch[fmt.Sprintf(util.VpcCIDRsAnnotationTemplate, provider)] = string(cidrBytes)
		// Mark this provider as still active
		delete(existingProviders, provider)
	}

	// Remove stale runtime Pod annotations for providers no longer associated with the VPC
	for provider := range existingProviders {
		patch[fmt.Sprintf(util.VpcCIDRsAnnotationTemplate, provider)] = nil
		klog.V(3).Infof("Removing stale vpc_cidrs runtime annotation for provider %s from pod %s/%s", provider, pod.Namespace, pod.Name)
	}

	// Only patch if there are changes to make
	if len(patch) > 0 {
		if err = util.PatchAnnotations(c.config.KubeClient.CoreV1().Pods(pod.Namespace), pod.Name, patch); err != nil {
			err = fmt.Errorf("failed to patch pod %s/%s: %w", pod.Namespace, pod.Name, err)
			klog.Error(err)
			return err
		}
		klog.V(3).Infof("Successfully patched %d vpc_cidrs annotations on pod %s/%s", len(patch), pod.Namespace, pod.Name)
	}

	return nil
}

// execNatGwRulesInPods runs one gateway script command on every given Pod, trying all of them so
// a failing instance cannot starve the others.
func (c *Controller) execNatGwRulesInPods(pods []*corev1.Pod, operation string, rules []string) error {
	exec := c.execRulesInPod
	if exec == nil {
		exec = c.execNatGwRules
	}
	var errs []error
	for _, pod := range pods {
		if err := exec(pod, operation, rules); err != nil {
			klog.Errorf("failed to run %s in nat gw pod %s/%s, err: %v", operation, pod.Namespace, pod.Name, err)
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// The rules are passed to the gateway script as argv, never interpolated into a shell command:
// their values come from Services, EndpointSlices and CRs, and the script validates every field
// itself, but argv keeps a payload from ever reaching a shell parser in the first place.
func (c *Controller) execNatGwRules(pod *corev1.Pod, operation string, rules []string) error {
	if c.execRulesInPod != nil {
		return c.execRulesInPod(pod, operation, rules)
	}
	lockKey := fmt.Sprintf("nat-gw-exec:%s/%s", pod.Namespace, pod.Name)

	c.vpcNatGwExecKeyMutex.LockKey(lockKey)
	defer func() {
		_ = c.vpcNatGwExecKeyMutex.UnlockKey(lockKey)
	}()

	args := append([]string{vpcNatGwScriptPath, operation}, rules...)
	klog.V(3).Infof("executing NAT gateway command: bash %s", strings.Join(args, " "))
	stdOutput, errOutput, err := util.ExecuteCommandInContainer(c.config.KubeClient, c.config.KubeRestConfig, pod.Namespace, pod.Name, vpcNatGwContainerName,
		append([]string{"bash"}, args...)...)
	if err != nil {
		if len(errOutput) > 0 {
			klog.Errorf("NAT gateway command failed - stderr: %v", errOutput)
		}
		if len(stdOutput) > 0 {
			klog.Infof("NAT gateway command failed - stdout: %v", stdOutput)
		}
		klog.Errorf("NAT gateway command execution error: %v", err)
		return err
	}

	if len(stdOutput) > 0 {
		klog.V(3).Infof("NAT gateway command succeeded - stdout: %v", stdOutput)
	}

	if len(errOutput) > 0 {
		// tc commands may output warnings to stderr (e.g., "Warning: sch_htb: quantum of class is big")
		// Filter out lines that are only warnings, but preserve actual errors
		lines := strings.Split(errOutput, "\n")
		var errorLines []string
		for _, line := range lines {
			trimmedLine := strings.TrimSpace(line)
			if trimmedLine == "" {
				continue
			}
			// iptables-nft may emit stderr warnings with an optional leading '#'.
			normalizedLine := strings.TrimSpace(strings.TrimPrefix(trimmedLine, "#"))
			if strings.HasPrefix(strings.ToLower(normalizedLine), "warning:") {
				klog.Warningf("NAT gateway command warning: %v", trimmedLine)
				continue
			}
			errorLines = append(errorLines, trimmedLine)
		}
		// If there are actual error lines (not just warnings), return error
		if len(errorLines) > 0 {
			errMsg := strings.Join(errorLines, "; ")
			klog.Errorf("failed to ExecuteCommandInContainer errOutput: %v", errMsg)
			return errors.New(errMsg)
		}
	}
	return nil
}

// setNatGwAPIAccess modifies StatefulSet Pod template annotations to add an interface with API access to the NAT gateway.
// It attaches the standard externalNetwork to the gateway via a NetworkAttachmentDefinition (NAD) with a provider
// corresponding to one that is configured on a subnet part of the default VPC (the K8S apiserver runs in the default VPC).
func (c *Controller) setNatGwAPIAccess(annotations map[string]string) error {
	// Check the NetworkAttachmentDefinition provider exists, must be user-configured
	if vpcNatAPINadProvider == "" {
		return errors.New("no NetworkAttachmentDefinition provided to access apiserver, check configmap ovn-vpc-nat-config and field 'apiNadProvider'")
	}

	// Subdivide provider so we can infer the name of the NetworkAttachmentDefinition
	providerSplit := strings.Split(vpcNatAPINadProvider, ".")
	if len(providerSplit) != 3 || providerSplit[2] != util.OvnProvider {
		return fmt.Errorf("name of the provider must have syntax 'name.namespace.ovn', got %s", vpcNatAPINadProvider)
	}

	// Extract the name of the provider and its namespace
	name, namespace := providerSplit[0], providerSplit[1]

	existing := strings.TrimSpace(annotations[nadv1.NetworkAttachmentAnnot])
	if util.IsNatGwRoutedVethMode(annotations) || strings.HasPrefix(existing, "[") || strings.HasPrefix(existing, "{") {
		merged, err := util.BuildNatGwMultusNetworks("", existing, namespace, name)
		if err != nil {
			return fmt.Errorf("failed to merge API network %s/%s into multus networks: %w", namespace, name, err)
		}
		annotations[nadv1.NetworkAttachmentAnnot] = merged
	} else {
		// Craft the name of the NAD for the externalNetwork and the apiNetwork
		networkAttachments := []string{fmt.Sprintf("%s/%s", namespace, name)}
		if existing != "" {
			networkAttachments = append([]string{existing}, networkAttachments...)
		}
		// Attach the NADs to the Pod by adding them to the special annotation
		annotations[nadv1.NetworkAttachmentAnnot] = strings.Join(networkAttachments, ",")
	}

	// Set the network route to the API, so we can reach it
	return c.setNatGwAPIRoute(annotations, namespace, name)
}

// setNatGwAPIRoute modifies StatefulSet Pod template annotations to add routes for reaching the K8S API server.
func (c *Controller) setNatGwAPIRoute(annotations map[string]string, nadNamespace, nadName string) error {
	dst := os.Getenv(util.EnvKubernetesServiceHost)

	protocol := util.CheckProtocol(dst)
	if !strings.ContainsRune(dst, '/') {
		switch protocol {
		case kubeovnv1.ProtocolIPv4:
			dst += "/32"
		case kubeovnv1.ProtocolIPv6:
			dst += "/128"
		}
	}

	// Retrieve every subnet on the cluster
	subnets, err := c.subnetsLister.List(labels.Everything())
	if err != nil {
		return fmt.Errorf("failed to list subnets: %w", err)
	}

	// Retrieve the subnet connected to the NAD, this subnet should be in the VPC of the API
	apiSubnet, err := c.findSubnetByNetworkAttachmentDefinition(nadNamespace, nadName, subnets)
	if err != nil {
		return fmt.Errorf("failed to find api subnet using the nad %s/%s: %w", nadNamespace, nadName, err)
	}

	// Craft the route to reach the API from the subnet we've just retrieved
	for gw := range strings.SplitSeq(apiSubnet.Spec.Gateway, ",") {
		if util.CheckProtocol(gw) == protocol {
			routes := []request.Route{{Destination: dst, Gateway: gw}}
			buf, err := json.Marshal(routes)
			if err != nil {
				return fmt.Errorf("failed to marshal routes %+v: %w", routes, err)
			}

			annotations[fmt.Sprintf(util.RoutesAnnotationTemplate, vpcNatAPINadProvider)] = string(buf)
			break
		}
	}

	return nil
}

func (c *Controller) GetSubnetProvider(subnetName string) (string, error) {
	subnet, err := c.subnetsLister.Get(subnetName)
	if err != nil {
		return "", fmt.Errorf("failed to get subnet %s: %w", subnetName, err)
	}
	// Make sure the subnet is an OVN subnet
	if !isOvnSubnet(subnet) {
		return "", fmt.Errorf("subnet %s is not an OVN subnet", subnetName)
	}
	return subnet.Spec.Provider, nil
}

func (c *Controller) genNatGwStatefulSet(gw *kubeovnv1.VpcNatGateway, oldSts *v1.StatefulSet, natGwPodContainerRestartCount int32) (*v1.StatefulSet, error) {
	externalNadNamespace, externalNadName, err := c.getExternalSubnetNad(gw)
	if err != nil {
		klog.Errorf("failed to get gw external subnet nad: %v", err)
		return nil, err
	}

	eth0SubnetProvider, err := c.GetSubnetProvider(gw.Spec.Subnet)
	if err != nil {
		klog.Errorf("failed to get gw eth0 valid subnet provider: %v", err)
		return nil, err
	}

	// Get additional networks specified by user in VpcNatGateway CR metadata.annotations (for secondary CNI mode)
	// TODO: the EnableNonPrimaryCNI check may not be necessary, as additional NADs could also
	// be useful in primary CNI mode. Consider removing this condition in the future.
	var additionalNetworks string
	if c.config.EnableNonPrimaryCNI && gw.Annotations != nil {
		additionalNetworks = gw.Annotations[nadv1.NetworkAttachmentAnnot]
	}

	// The external attachment mode follows the external subnet NAD type: ptp means routed-veth, anything else macvlan.
	nadType, nadHasIPAM, err := c.getExternalNadPrimaryType(externalNadNamespace, externalNadName)
	if err != nil {
		klog.Errorf("failed to inspect external net-attach-def %s/%s for NAT gateway %s: %v", externalNadNamespace, externalNadName, gw.Name, err)
		return nil, err
	}
	isRoutedVeth := nadType == "ptp"

	// Generate StatefulSet Pod template annotations.
	// User-defined annotations (gw.Spec.Annotations) are used as base, system annotations are set on top.
	templateAnnotations, err := util.GenNatGwPodAnnotations(isRoutedVeth, gw.Spec.Annotations, gw, externalNadNamespace, externalNadName, eth0SubnetProvider, additionalNetworks)
	if err != nil {
		klog.Errorf("vpc nat gateway annotation generation failed: %s", err.Error())
		return nil, err
	}

	// Restart logic to fix #5072
	if oldSts != nil && len(oldSts.Spec.Template.Annotations) != 0 {
		if _, ok := oldSts.Spec.Template.Annotations[util.VpcNatGatewayContainerRestartAnnotation]; !ok && natGwPodContainerRestartCount > 0 {
			templateAnnotations[util.VpcNatGatewayContainerRestartAnnotation] = ""
		}
	}
	klog.V(3).Infof("%s templateAnnotations:%v", gw.Name, templateAnnotations)

	// Add an interface that can reach the API server, we need access to it to probe Kube-OVN resources
	if gw.Spec.BgpSpeaker.Enabled {
		if err := c.setNatGwAPIAccess(templateAnnotations); err != nil {
			klog.Errorf("couldn't add an API interface to the NAT gateway: %v", err)
			return nil, err
		}
	}

	// Retrieve all subnets in existence
	subnets, err := c.subnetsLister.List(labels.Everything())
	if err != nil {
		klog.Errorf("failed to list subnets: %v", err)
		return nil, err
	}

	// Configure eth0 (OVN internal network) routes
	// Retrieve the gateways of the subnet sitting behind the NAT gateway
	eth0V4Gateway, eth0V6Gateway, err := c.GetGwBySubnet(gw.Spec.Subnet)
	if err != nil {
		klog.Errorf("failed to get gateway ips for subnet %s: %v", gw.Spec.Subnet, err)
		return nil, err
	}

	var bfdIP string
	if gw.Spec.BFD.Enabled {
		vpc, err := c.vpcsLister.Get(gw.Spec.Vpc)
		if err != nil {
			return nil, err
		}
		bfdIP = vpc.Status.BFDPort.IP
		if bfdIP == "" || vpc.Status.BFDPort.Name == "" {
			return nil, fmt.Errorf("waiting for BFD port on VPC %s for gateway %s", gw.Spec.Vpc, gw.Name)
		}
	}
	// Add routes to join the services (is this still needed?)
	// It seems like the script inside the NAT GW already does that
	v4ClusterIPRange, v6ClusterIPRange := util.SplitStringIP(c.config.ServiceClusterIPRange)
	routes := make([]request.Route, 0, 2)
	if eth0V4Gateway != "" && v4ClusterIPRange != "" {
		routes = append(routes, request.Route{Destination: v4ClusterIPRange, Gateway: eth0V4Gateway})
	}
	if eth0V6Gateway != "" && v6ClusterIPRange != "" {
		routes = append(routes, request.Route{Destination: v6ClusterIPRange, Gateway: eth0V6Gateway})
	}

	if bfdIP != "" {
		v4, v6 := util.SplitStringIP(bfdIP)
		if v4 != "" && eth0V4Gateway != "" {
			routes = append(routes, request.Route{Destination: v4 + "/32", Gateway: eth0V4Gateway})
		}
		if v6 != "" && eth0V6Gateway != "" {
			routes = append(routes, request.Route{Destination: v6 + "/128", Gateway: eth0V6Gateway})
		}
	}
	// Add gateway to join every subnet in the same VPC? (is this still needed?)
	// Are we trying to give the NAT gateway access to every subnet in the VPC?
	// I suspect this is to solve a problem where a static route is inserted to redirect all the traffic
	// from a VPC into the NAT GW. When that happens, the GW has no return path to the other subnets.
	for _, subnet := range subnets {
		if subnet.Spec.Vpc != gw.Spec.Vpc || subnet.Name == gw.Spec.Subnet ||
			!isOvnSubnet(subnet) || !subnet.Status.IsValidated() ||
			(subnet.Spec.Vlan != "" && !subnet.Spec.U2OInterconnection) {
			continue
		}
		cidrV4, cidrV6 := util.SplitStringIP(subnet.Spec.CIDRBlock)
		if cidrV4 != "" && eth0V4Gateway != "" {
			routes = append(routes, request.Route{Destination: cidrV4, Gateway: eth0V4Gateway})
		}
		if cidrV6 != "" && eth0V6Gateway != "" {
			routes = append(routes, request.Route{Destination: cidrV6, Gateway: eth0V6Gateway})
		}
	}

	// Users can specify custom routes to inject in the NAT GW
	for _, route := range gw.Spec.Routes {
		nexthop := route.NextHopIP

		// Users can specify "gateway" instead of an actual IP as the next hop, and
		// we will auto-determine the address of the gateway based on the protocol
		if nexthop == "gateway" {
			if util.CheckProtocol(route.CIDR) == kubeovnv1.ProtocolIPv4 {
				nexthop = eth0V4Gateway
			} else {
				nexthop = eth0V6Gateway
			}
		}

		routes = append(routes, request.Route{Destination: route.CIDR, Gateway: nexthop})
	}

	if err = setPodRoutesAnnotation(templateAnnotations, eth0SubnetProvider, routes); err != nil {
		klog.Error(err)
		return nil, err
	}

	var net1V4Gateway, net1V6Gateway string
	if isRoutedVeth {
		if !nadHasIPAM {
			// net1 of a no-IPAM ptp NAD only carries the daemon's point-to-point transport address,
			// so the Pod must not take an address from the external subnet (EIPs still do).
			templateAnnotations[fmt.Sprintf(util.AllocatedAnnotationTemplate, natGwExternalProvider(externalNadNamespace, externalNadName))] = "true"
		}
	} else {
		// Set the default routes to the external network
		net1Subnet, err := c.subnetsLister.Get(util.GetNatGwExternalNetwork(gw.Spec.ExternalSubnets))
		if err != nil {
			klog.Error(err)
			return nil, err
		}

		net1V4Gateway, net1V6Gateway = util.SplitStringIP(net1Subnet.Spec.Gateway)
		if !util.IsOvnProvider(net1Subnet.Spec.Provider) {
			if !gw.Spec.NoDefaultEIP {
				routes = routes[0:0]
				if net1V4Gateway != "" {
					routes = append(routes, request.Route{Destination: "0.0.0.0/0", Gateway: net1V4Gateway})
				}
				if net1V6Gateway != "" {
					routes = append(routes, request.Route{Destination: "::/0", Gateway: net1V6Gateway})
				}
				if err = setPodRoutesAnnotation(templateAnnotations, net1Subnet.Spec.Provider, routes); err != nil {
					klog.Error(err)
					return nil, err
				}
			} else {
				// Legacy macvlan attachments without an IPAM delegate need no kube-ovn allocation.
				templateAnnotations[fmt.Sprintf(util.AllocatedAnnotationTemplate, net1Subnet.Spec.Provider)] = "true"
			}
		}
	}

	selectors := util.GenNatGwSelectors(gw.Spec.Selector)
	klog.V(3).Infof("prepare for vpc nat gateway pod, node selector: %v", selectors)

	labels := util.GenNatGwLabels(gw.Name)

	containerEnv := []corev1.EnvVar{
		{
			Name:  "GATEWAY_V4",
			Value: net1V4Gateway,
		},
		{
			Name:  "GATEWAY_V6",
			Value: net1V6Gateway,
		},
	}
	if isRoutedVeth {
		containerEnv = append(containerEnv, corev1.EnvVar{
			Name:  "EXTERNAL_ATTACHMENT_MODE",
			Value: util.NatGwExternalAttachmentModeRoutedVeth,
		})
	}

	sts := &v1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      util.GenNatGwName(gw.Name),
			Namespace: c.natGwNamespace(gw),
			Labels:    labels,
		},
		Spec: v1.StatefulSetSpec{
			Replicas: ptr.To(util.GetNatGwReplicas(gw)),
			Selector: &metav1.LabelSelector{
				MatchLabels: labels,
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      labels,
					Annotations: templateAnnotations,
				},
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: ptr.To(int64(0)),
					Containers: []corev1.Container{
						{
							Name:  vpcNatGwContainerName,
							Image: vpcNatImage,
							// Container startup command is defined by the image's CMD (e.g., "sleep infinity").
							// This decouples the controller from the container's execution details.
							Lifecycle: &corev1.Lifecycle{
								PostStart: &corev1.LifecycleHandler{
									Exec: &corev1.ExecAction{
										Command: []string{"sh", "-c", "sysctl -w net.ipv4.ip_forward=1"},
									},
								},
							},
							ImagePullPolicy: corev1.PullIfNotPresent,
							Env:             containerEnv,
							SecurityContext: &corev1.SecurityContext{
								Privileged:               ptr.To(true),
								AllowPrivilegeEscalation: ptr.To(true),
							},
						},
					},
					NodeSelector: selectors,
					Tolerations:  gw.Spec.Tolerations,
					Affinity:     &gw.Spec.Affinity,
				},
			},
			UpdateStrategy: v1.StatefulSetUpdateStrategy{
				Type: v1.RollingUpdateStatefulSetStrategyType,
			},
		},
	}

	// Keep the netns alive during withdrawal. A bounded preStop is deliberate:
	// a disconnected speaker or failed node must never strand Pod deletion.
	delete(templateAnnotations, util.NatGwDrainAnnotation)
	if isRoutedVeth && *sts.Spec.Replicas > 1 && !gw.Spec.BgpSpeaker.Enabled {
		templateAnnotations[util.NatGwDrainAnnotation] = "true"
		sts.Spec.Template.Spec.TerminationGracePeriodSeconds = ptr.To(int64(20))
		sts.Spec.Template.Spec.Containers[0].Lifecycle.PreStop = &corev1.LifecycleHandler{
			Exec: &corev1.ExecAction{Command: []string{"sleep", "15"}},
		}
	}

	// BGP speaker is enabled on this instance, add a BGP speaker to the statefulset
	if gw.Spec.BgpSpeaker.Enabled {
		// We need to connect to the K8S API to make the BGP speaker work, this implies a ServiceAccount
		sts.Spec.Template.Spec.ServiceAccountName = vpcNatGwServiceAccountName
		sts.Spec.Template.Spec.AutomountServiceAccountToken = ptr.To(true)

		// Craft a BGP speaker container to add to our statefulset
		bgpSpeakerContainer, err := util.GenNatGwBgpSpeakerContainer(gw.Spec.BgpSpeaker, vpcNatGwBgpSpeakerImage, gw.Name)
		if err != nil {
			klog.Errorf("failed to create a BGP speaker container for gateway %s: %v", gw.Name, err)
			return nil, err
		}

		// Add our container to the list of containers in the statefulset
		sts.Spec.Template.Spec.Containers = append(sts.Spec.Template.Spec.Containers, *bgpSpeakerContainer)
	}
	if bfdIP != "" {
		bfdContainer := vpcEgressGatewayContainerBFDD(c.config.Image, bfdIP, gw.Spec.BFD.MinTX, gw.Spec.BFD.MinRX, gw.Spec.BFD.Multiplier)
		sts.Spec.Template.Spec.Containers = append(sts.Spec.Template.Spec.Containers, bfdContainer)
	}
	if util.IsNatGwConntrackSyncEnabled(gw) {
		container := genNatGwConntrackdContainer(vpcNatImage, util.NatGwConntrackSyncGroup(gw), util.NatGwConntrackSyncPort(gw))
		if util.IsNatGwActiveBackup(gw) {
			container.Env = append(container.Env, corev1.EnvVar{Name: natGwConntrackHAModeEnv, Value: string(kubeovnv1.VpcNatGatewayHAModeActiveBackup)})
		}
		sts.Spec.Template.Spec.Containers = append(sts.Spec.Template.Spec.Containers, container)
	}

	// Mount NAT gateway scripts from host path if configured.
	// This allows operators to update scripts without rebuilding the container image,
	// enabling hot-reload of NAT gateway logic by simply updating the script on the host.
	// The script is re-read on each exec call, so changes take effect immediately.
	if vpcNatGwScriptHostPath != "" {
		hostPathType := corev1.HostPathDirectory
		sts.Spec.Template.Spec.Volumes = append(sts.Spec.Template.Spec.Volumes, corev1.Volume{
			Name: vpcNatGwScriptVolumeName,
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: vpcNatGwScriptHostPath,
					Type: &hostPathType,
				},
			},
		})
		var found bool
		for i := range sts.Spec.Template.Spec.Containers {
			if sts.Spec.Template.Spec.Containers[i].Name == vpcNatGwContainerName {
				sts.Spec.Template.Spec.Containers[i].VolumeMounts = append(
					sts.Spec.Template.Spec.Containers[i].VolumeMounts,
					corev1.VolumeMount{
						Name:      vpcNatGwScriptVolumeName,
						MountPath: vpcNatGwScriptMountPath,
						ReadOnly:  true,
					},
				)
				klog.Infof("NAT gateway %s will mount scripts from host path %s to %s", gw.Name, vpcNatGwScriptHostPath, vpcNatGwScriptMountPath)
				found = true
				break
			}
		}
		if !found {
			err := fmt.Errorf("container %s not found in StatefulSet %s, cannot mount hostPath script", vpcNatGwContainerName, sts.Name)
			klog.Error(err)
			return nil, err
		}
	}

	return sts, nil
}

// Compare the HA settings owned by this controller, excluding API-server defaults.
func natGwHAWorkloadChanged(old, desired *v1.StatefulSet) bool {
	if *old.Spec.Replicas != *desired.Spec.Replicas || old.Spec.Template.Annotations[util.VpcNatGatewayHAModeAnnotation] != desired.Spec.Template.Annotations[util.VpcNatGatewayHAModeAnnotation] {
		return true
	}
	for _, name := range []string{"bfdd", "conntrackd"} {
		enabled := func(c corev1.Container) bool { return c.Name == name }
		a, b := slices.IndexFunc(old.Spec.Template.Spec.Containers, enabled), slices.IndexFunc(desired.Spec.Template.Spec.Containers, enabled)
		if a < 0 || b < 0 {
			if a != b {
				return true
			}
			continue
		}
		from, to := old.Spec.Template.Spec.Containers[a], desired.Spec.Template.Spec.Containers[b]
		if from.Image != to.Image || len(from.Env) != len(to.Env) {
			return true
		}
		for i, e := range to.Env {
			if from.Env[i].Name != e.Name || from.Env[i].Value != e.Value {
				return true
			}
		}
	}
	return false
}

// getExternalSubnetNad returns the namespace and name of the NetworkAttachmentDefinition associated with
// an external network attached to a NAT gateway
func (c *Controller) getExternalSubnetNad(gw *kubeovnv1.VpcNatGateway) (string, string, error) {
	externalNadNamespace := c.config.PodNamespace
	// GetNatGwExternalNetwork returns the subnet name from ExternalSubnets, or "ovn-vpc-external-network" if empty
	externalSubnetName := util.GetNatGwExternalNetwork(gw.Spec.ExternalSubnets)

	externalSubnet, err := c.subnetsLister.Get(externalSubnetName)
	if err != nil {
		err = fmt.Errorf("failed to get external subnet %s for NAT gateway %s: %w", externalSubnetName, gw.Name, err)
		klog.Error(err)
		return "", "", err
	}

	// Try to parse NAD info from subnet's provider
	if name, namespace, ok := util.GetNadBySubnetProvider(externalSubnet.Spec.Provider); ok {
		return namespace, name, nil
	}

	// Provider cannot be parsed to NAD info (e.g., provider is "ovn" or empty)
	// Fall back to default NAD name which is the same as subnet name for external subnets
	klog.Warningf("subnet %s provider %q cannot be parsed to NAD info, using default NAD %s/%s",
		externalSubnetName, externalSubnet.Spec.Provider, externalNadNamespace, externalSubnetName)
	return externalNadNamespace, externalSubnetName, nil
}

// natGwExternalProvider is the provider name the Pod controller derives for a non-OVN attachment.
func natGwExternalProvider(nadNamespace, nadName string) string {
	return fmt.Sprintf("%s.%s", nadName, nadNamespace)
}

// getExternalNadPrimaryType returns the primary CNI plugin type of the external NAD and whether it has an IPAM delegate.
func (c *Controller) getExternalNadPrimaryType(nadNamespace, nadName string) (string, bool, error) {
	nad, err := c.netAttachLister.NetworkAttachmentDefinitions(nadNamespace).Get(nadName)
	if err != nil {
		return "", false, fmt.Errorf("failed to get external net-attach-def %s/%s: %w", nadNamespace, nadName, err)
	}
	cniType, hasIPAM, err := parseNadPrimaryType(nad.Spec.Config)
	if err != nil {
		return "", false, fmt.Errorf("failed to parse external net-attach-def %s/%s config: %w", nadNamespace, nadName, err)
	}
	return cniType, hasIPAM, nil
}

func parseNadPrimaryType(config string) (string, bool, error) {
	type plugin struct {
		Type string `json:"type"`
		IPAM struct {
			Type string `json:"type"`
		} `json:"ipam"`
	}
	var raw struct {
		plugin
		Plugins []plugin `json:"plugins"`
	}
	if err := json.Unmarshal([]byte(config), &raw); err != nil {
		return "", false, err
	}
	primary := raw.plugin
	if primary.Type == "" && len(raw.Plugins) > 0 {
		primary = raw.Plugins[0]
	}
	if primary.Type == "" {
		return "", false, errors.New("missing CNI plugin type in net-attach-def config")
	}
	return primary.Type, primary.IPAM.Type != "", nil
}

// releaseNatGwNoIPAMNet1IPs frees the external subnet addresses an older controller allocated to the
// net1 of no-IPAM routed-veth gateway Pods; StatefulSet IP retention would otherwise keep them forever.
// An address is kept while a Pod still carries it, and pending is returned so the caller retries.
func (c *Controller) releaseNatGwNoIPAMNet1IPs(gw *kubeovnv1.VpcNatGateway, sts *v1.StatefulSet) (pending bool, err error) {
	annotations := sts.Spec.Template.Annotations
	if !util.IsNatGwRoutedVethMode(annotations) {
		return false, nil
	}
	nadNamespace, nadName, err := c.getExternalSubnetNad(gw)
	if err != nil {
		return false, err
	}
	provider := natGwExternalProvider(nadNamespace, nadName)
	if annotations[fmt.Sprintf(util.AllocatedAnnotationTemplate, provider)] != "true" {
		return false, nil
	}
	subnetName := util.GetNatGwExternalNetwork(gw.Spec.ExternalSubnets)
	for i := range ptr.Deref(sts.Spec.Replicas, 1) {
		podName := fmt.Sprintf("%s-%d", sts.Name, i)
		portName := ovs.PodNameToPortName(podName, sts.Namespace, provider)
		if _, err := c.ipsLister.Get(portName); err != nil {
			if k8serrors.IsNotFound(err) {
				continue
			}
			return false, err
		}
		pod, err := c.podsLister.Pods(sts.Namespace).Get(podName)
		if err != nil && !k8serrors.IsNotFound(err) {
			return false, err
		}
		if err == nil && pod.Annotations[fmt.Sprintf(util.IPAddressAnnotationTemplate, provider)] != "" {
			// a Pod from the old template may still have the address configured on net1
			pending = true
			continue
		}
		klog.Infof("release external subnet address %s of no-IPAM NAT gateway pod %s/%s", portName, sts.Namespace, podName)
		if err := c.config.KubeOvnClient.KubeovnV1().IPs().Delete(context.Background(), portName, metav1.DeleteOptions{}); err != nil && !k8serrors.IsNotFound(err) {
			return false, fmt.Errorf("failed to delete ip %s: %w", portName, err)
		}
		c.ipam.ReleaseAddressByNic(fmt.Sprintf("%s/%s", sts.Namespace, podName), portName, subnetName)
		c.updateSubnetStatusQueue.Add(subnetName)
	}
	return pending, nil
}

func (c *Controller) cleanUpVpcNatGw() error {
	gws, err := c.vpcNatGatewayLister.List(labels.Everything())
	if err != nil {
		klog.Errorf("failed to get vpc nat gateway, %v", err)
		return err
	}
	for _, gw := range gws {
		natGwNs := gw.Spec.Namespace
		if natGwNs == "" {
			natGwNs = c.config.PodNamespace
		}
		c.delVpcNatGatewayQueue.Add(natGwNs + "/" + gw.Name)
	}
	return nil
}

func (c *Controller) getNatGwPod(name, namespace string) (*corev1.Pod, error) {
	selector := labels.Set{"app": util.GenNatGwName(name), util.VpcNatGatewayLabel: "true"}.AsSelector()
	pods, err := c.podsLister.Pods(namespace).List(selector)

	switch {
	case err != nil:
		klog.Error(err)
		return nil, err
	case len(pods) == 0:
		return nil, k8serrors.NewNotFound(v1.Resource("pod"), name)
	case len(pods) != 1:
		time.Sleep(5 * time.Second)
		return nil, errors.New("too many pod")
	case pods[0].Status.Phase != corev1.PodRunning:
		time.Sleep(5 * time.Second)
		return nil, errors.New("pod is not active now")
	}

	return pods[0], nil
}

// listNatGwPodsByName lists the Pods of a VPC NAT gateway live. The redo tokens that decide
// whether a rule still has to be re-applied are computed from live Pods, so applying rules from
// the informer cache can leave an instance the token already claims as configured without its
// rules, and no later event re-applies them.
func (c *Controller) listNatGwPodsByName(name, namespace string) ([]*corev1.Pod, error) {
	selector := labels.Set{"app": util.GenNatGwName(name), util.VpcNatGatewayLabel: "true"}.String()
	podList, err := c.config.KubeClient.CoreV1().Pods(namespace).List(context.Background(),
		metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, fmt.Errorf("failed to list pods of vpc nat gateway %s: %w", name, err)
	}
	pods := make([]*corev1.Pod, 0, len(podList.Items))
	for i := range podList.Items {
		pods = append(pods, &podList.Items[i])
	}
	return pods, nil
}

// listNatGwPods lists the Pods of the given VPC NAT gateway live.
func (c *Controller) listNatGwPods(gw *kubeovnv1.VpcNatGateway) ([]*corev1.Pod, error) {
	return c.listNatGwPodsByName(gw.Name, c.natGwNamespace(gw))
}

func getNatGwNextHops(gw *kubeovnv1.VpcNatGateway, pods []*corev1.Pod) (map[string]string, error) {
	// The gateway is getting deleted, do not return any next hop as we don't want to send the
	// traffic to the gateway pods anymore.
	if !gw.DeletionTimestamp.IsZero() {
		return nil, nil
	}

	nextHops := make(map[string]string)
	for _, pod := range pods {
		if pod.Status.Phase != corev1.PodRunning || pod.DeletionTimestamp != nil {
			continue
		}
		if natGwPodNeedsActiveActiveConntrackRollout(gw, pod) {
			continue
		}
		ready := true
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodReady && cond.Status != corev1.ConditionTrue {
				ready = false
				break
			}
		}
		if !ready {
			continue
		}

		if len(pod.Status.PodIPs) == 0 || pod.Spec.NodeName == "" {
			continue
		}
		for _, podIP := range pod.Status.PodIPs {
			// For dual-stack, prefer v4 or concatenate both
			if _, exists := nextHops[pod.Spec.NodeName]; !exists {
				nextHops[pod.Spec.NodeName] = podIP.IP
			} else if util.CheckProtocol(podIP.IP) == kubeovnv1.ProtocolIPv4 {
				nextHops[pod.Spec.NodeName] = podIP.IP
			}
		}
	}
	return nextHops, nil
}

// getNatGwPods returns the Pods a rule of the gateway has to be applied to: its running
// instances, or every Pod when allPods is set.
func (c *Controller) getNatGwPods(name, namespace string, allPods bool) ([]*corev1.Pod, error) {
	pods, err := c.listNatGwPodsByName(name, namespace)
	if err != nil {
		klog.Error(err)
		return nil, err
	}

	activePods := make([]*corev1.Pod, 0, len(pods))
	for _, pod := range pods {
		if allPods || (pod.Status.Phase == corev1.PodRunning && pod.DeletionTimestamp == nil) {
			activePods = append(activePods, pod)
		}
	}

	if len(activePods) == 0 {
		time.Sleep(5 * time.Second)
		return nil, errors.New("no active pod now")
	}

	sort.Slice(activePods, func(i, j int) bool {
		return activePods[i].Name < activePods[j].Name
	})

	return activePods, nil
}

func (c *Controller) initCreateAt(key string) (err error) {
	if natGwCreatedAT != "" {
		return nil
	}
	gw, err := c.vpcNatGatewayLister.Get(key)
	if err != nil {
		klog.Error(err)
		return err
	}
	pod, err := c.getNatGwPod(key, c.natGwNamespace(gw))
	if err != nil {
		klog.Error(err)
		return err
	}
	natGwCreatedAT = pod.CreationTimestamp.Format("2006-01-02T15:04:05")
	return nil
}

func (c *Controller) updateCrdNatGwLabels(key, qos string) error {
	oriGw, err := c.vpcNatGatewayLister.Get(key)
	if err != nil {
		errMsg := fmt.Errorf("failed to get vpc nat gw '%s', %w", key, err)
		klog.Error(errMsg)
		return errMsg
	}
	var needUpdateLabel bool
	var op string

	// updateCrdNatGwLabels writes util.QoSLabel and util.QoSPolicyUIDLabel on VpcNatGateway, and the
	// QoSBindingTypeNatGw in-use check is keyed on the UID label. Same rule as patchEipLabel: never
	// point a live gateway at a terminating QoS policy, or the policy can never drop its finalizer.
	// Only a reference that would actually change is rejected, rewriting the current one adds nothing
	// to the in-use count.
	qosPolicy, qosErr := c.getBindableQoSPolicy(qos)
	if qosErr != nil && oriGw.DeletionTimestamp.IsZero() && oriGw.Labels[util.QoSLabel] != qos {
		return qosErr
	}
	// On an exempt path the policy is unreadable, so keep the recorded UID: clearing it would drop
	// this reference from the in-use count while the gateway still points at the policy.
	qosPolicyUID := oriGw.Labels[util.QoSPolicyUIDLabel]
	if qosErr == nil {
		qosPolicyUID = ""
		if qosPolicy != nil {
			qosPolicyUID = string(qosPolicy.UID)
		}
	}

	// Create a new labels map to avoid modifying the informer cache
	labels := make(map[string]string, len(oriGw.Labels)+4)
	for k, v := range oriGw.Labels {
		labels[k] = v
	}

	// vpc nat gw label may lost
	if len(oriGw.Labels) == 0 {
		op = "add"
		labels[util.SubnetNameLabel] = oriGw.Spec.Subnet
		labels[util.VpcNameLabel] = oriGw.Spec.Vpc
		labels[util.QoSLabel] = qos
		labels[util.QoSPolicyUIDLabel] = qosPolicyUID
		needUpdateLabel = true
	} else {
		if oriGw.Labels[util.SubnetNameLabel] != oriGw.Spec.Subnet {
			op = "replace"
			labels[util.SubnetNameLabel] = oriGw.Spec.Subnet
			needUpdateLabel = true
		}
		if oriGw.Labels[util.VpcNameLabel] != oriGw.Spec.Vpc {
			op = "replace"
			labels[util.VpcNameLabel] = oriGw.Spec.Vpc
			needUpdateLabel = true
		}
		if oriGw.Labels[util.QoSLabel] != qos {
			op = "replace"
			labels[util.QoSLabel] = qos
			needUpdateLabel = true
		}
		if oriGw.Labels[util.QoSPolicyUIDLabel] != qosPolicyUID {
			op = "replace"
			labels[util.QoSPolicyUIDLabel] = qosPolicyUID
			needUpdateLabel = true
		}
	}
	if needUpdateLabel {
		patchPayloadTemplate := `[{ "op": "%s", "path": "/metadata/labels", "value": %s }]`
		raw, _ := json.Marshal(labels)
		patchPayload := fmt.Sprintf(patchPayloadTemplate, op, raw)
		if _, err := c.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Patch(context.Background(), oriGw.Name, types.JSONPatchType,
			[]byte(patchPayload), metav1.PatchOptions{}); err != nil {
			klog.Errorf("failed to patch vpc nat gw %s: %v", oriGw.Name, err)
			return err
		}
	}
	return nil
}

func (c *Controller) patchNatGwQoSStatus(key, qos string) error {
	// add qos label to vpc nat gw
	var changed bool
	oriGw, err := c.vpcNatGatewayLister.Get(key)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Errorf("failed to get vpc nat gw %s, %v", key, err)
		return err
	}
	gw := oriGw.DeepCopy()

	// update status.qosPolicy
	if gw.Status.QoSPolicy != qos {
		gw.Status.QoSPolicy = qos
		changed = true
	}

	if changed {
		bytes, err := gw.Status.Bytes()
		if err != nil {
			klog.Errorf("failed to marshal vpc nat gw %s status, %v", gw.Name, err)
			return err
		}
		if _, err = c.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Patch(context.Background(), gw.Name, types.MergePatchType,
			bytes, metav1.PatchOptions{}, "status"); err != nil {
			if k8serrors.IsNotFound(err) {
				return nil
			}
			klog.Errorf("failed to patch gw %s, %v", gw.Name, err)
			return err
		}
	}
	return nil
}

func (c *Controller) patchNatGwDataplaneModeStatus(key, mode string) error {
	oriGw, err := c.vpcNatGatewayLister.Get(key)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Errorf("failed to get vpc nat gw %s, %v", key, err)
		return err
	}
	if oriGw.Status.DataplaneMode == mode {
		return nil
	}
	patch, err := json.Marshal(map[string]any{"status": map[string]string{"dataplaneMode": mode}})
	if err != nil {
		klog.Errorf("failed to marshal vpc nat gw %s status, %v", key, err)
		return err
	}
	if _, err = c.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Patch(context.Background(), key, types.MergePatchType,
		patch, metav1.PatchOptions{}, "status"); err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Errorf("failed to patch gw %s dataplane mode status, %v", key, err)
		return err
	}
	return nil
}

func (c *Controller) patchNatGwHairpinSNATStatus(key, mode string) error {
	oriGw, err := c.vpcNatGatewayLister.Get(key)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Errorf("failed to get vpc nat gw %s, %v", key, err)
		return err
	}
	if oriGw.Status.HairpinSNAT == mode {
		return nil
	}
	// Only this field is sent: a whole-status patch would carry the lister's snapshot of every
	// other status field and could write back a value another path has already moved on from.
	patch, err := json.Marshal(map[string]any{"status": map[string]string{"hairpinSnat": mode}})
	if err != nil {
		klog.Errorf("failed to marshal vpc nat gw %s status, %v", key, err)
		return err
	}
	if _, err = c.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Patch(context.Background(), key, types.MergePatchType,
		patch, metav1.PatchOptions{}, "status"); err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Errorf("failed to patch gw %s, %v", key, err)
		return err
	}
	return nil
}

func (c *Controller) patchNatGwStatus(key string) error {
	var changed bool
	oriGw, err := c.vpcNatGatewayLister.Get(key)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		klog.Errorf("failed to get vpc nat gw %s, %v", key, err)
		return err
	}
	gw := oriGw.DeepCopy()
	pods, err := c.listNatGwPods(gw)
	if err != nil {
		klog.Errorf("failed to list pods for nat gateway %s status: %v", key, err)
		return err
	}

	if !slices.Equal(gw.Spec.ExternalSubnets, gw.Status.ExternalSubnets) {
		gw.Status.ExternalSubnets = gw.Spec.ExternalSubnets
		changed = true
	}
	if !slices.Equal(gw.Spec.Selector, gw.Status.Selector) {
		gw.Status.Selector = gw.Spec.Selector
		changed = true
	}
	if !reflect.DeepEqual(gw.Spec.Tolerations, gw.Status.Tolerations) {
		gw.Status.Tolerations = gw.Spec.Tolerations
		changed = true
	}
	if !reflect.DeepEqual(gw.Spec.Affinity, gw.Status.Affinity) {
		gw.Status.Affinity = gw.Spec.Affinity
		changed = true
	}
	if active := natGwActivePodName(gw, pods); active != gw.Status.ActiveInstance {
		gw.Status.ActiveInstance = active
		changed = true
	}
	if syncStatus := natGwConntrackSyncStatus(gw, pods); syncStatus != gw.Status.ConntrackSync {
		gw.Status.ConntrackSync = syncStatus
		changed = true
	}
	if changed {
		bytes, err := util.GenerateMergePatchPayload(oriGw, gw)
		if err != nil {
			klog.Error(err)
			return err
		}
		if _, err = c.config.KubeOvnClient.KubeovnV1().VpcNatGateways().Patch(context.Background(), gw.Name, types.MergePatchType,
			bytes, metav1.PatchOptions{}, "status"); err != nil {
			if k8serrors.IsNotFound(err) {
				return nil
			}
			klog.Errorf("failed to patch gw %s, %v", gw.Name, err)
			return err
		}
	}
	return nil
}

func natGwConntrackSyncStatus(gw *kubeovnv1.VpcNatGateway, pods []*corev1.Pod) kubeovnv1.VpcNatGatewayConntrackSyncStatus {
	if !util.IsNatGwConntrackSyncEnabled(gw) {
		return kubeovnv1.VpcNatGatewayConntrackSyncStatus{}
	}
	status := kubeovnv1.VpcNatGatewayConntrackSyncStatus{
		Enabled:        true,
		MulticastGroup: util.NatGwConntrackSyncGroup(gw),
		Port:           util.NatGwConntrackSyncPort(gw),
		Ready:          len(pods) == int(util.GetNatGwReplicas(gw)),
	}
	for _, pod := range pods {
		if !natGwPodSyncConfigMatches(pod, status.MulticastGroup, status.Port) {
			status.Ready = false
			break
		}
		ready := false
		for _, container := range pod.Status.ContainerStatuses {
			if container.Name == "conntrackd" && container.Ready && pod.DeletionTimestamp == nil {
				ready = true
				break
			}
		}
		if !ready {
			status.Ready = false
			break
		}
	}
	return status
}

func natGwPodSyncConfigMatches(pod *corev1.Pod, group string, port int32) bool {
	for _, container := range pod.Spec.Containers {
		if container.Name != "conntrackd" {
			continue
		}
		var actualGroup, actualPort string
		for _, env := range container.Env {
			switch env.Name {
			case "CONNTRACK_SYNC_GROUP":
				actualGroup = env.Value
			case "CONNTRACK_SYNC_PORT":
				actualPort = env.Value
			}
		}
		return group == actualGroup && actualPort == strconv.Itoa(int(port))
	}
	return false
}

func (c *Controller) execNatGwQoS(gw *kubeovnv1.VpcNatGateway, qos, operation string) error {
	var qosPolicy *kubeovnv1.QoSPolicy
	var err error
	if operation == QoSAdd {
		qosPolicy, err = c.getBindableQoSPolicy(qos)
	} else {
		qosPolicy, err = c.qosPoliciesLister.Get(qos)
	}
	if err != nil {
		klog.Errorf("get qos policy %s failed: %v", qos, err)
		return err
	}
	if !qosPolicy.Status.Shared {
		err := fmt.Errorf("not support unshared qos policy %s to related to gw", qos)
		klog.Error(err)
		return err
	}
	if qosPolicy.Status.BindingType != kubeovnv1.QoSBindingTypeNatGw {
		err := fmt.Errorf("not support qos policy %s binding type %s to related to gw", qos, qosPolicy.Status.BindingType)
		klog.Error(err)
		return err
	}
	return c.execNatGwBandwidthLimitRules(gw, qosPolicy.Status.BandwidthLimitRules, operation)
}

func (c *Controller) execNatGwBandwidthLimitRules(gw *kubeovnv1.VpcNatGateway, rules kubeovnv1.QoSPolicyBandwidthLimitRules, operation string) error {
	var err error
	for _, rule := range rules {
		if err = c.execNatGwQoSInPod(gw, &rule, operation); err != nil {
			klog.Errorf("failed to %s %s gw '%s' qos in pod, %v", operation, rule.Direction, gw.Name, err)
			return err
		}
	}
	return nil
}

func (c *Controller) execNatGwQoSInPod(
	gw *kubeovnv1.VpcNatGateway, r *kubeovnv1.QoSPolicyBandwidthLimitRule, operation string,
) error {
	gwPods, err := c.getNatGwPods(gw.Name, c.natGwNamespace(gw), false)
	if err != nil {
		klog.Errorf("failed to get nat gw pods, %v", err)
		return err
	}
	var addRules []string
	var classifierType, matchDirection, cidr string
	switch r.MatchType {
	case "ip":
		classifierType = "u32"
		// matchValue: dst xxx.xxx.xxx.xxx/32
		splitStr := strings.Split(r.MatchValue, " ")
		if len(splitStr) != 2 {
			err := fmt.Errorf("matchValue %s format error", r.MatchValue)
			klog.Error(err)
			return err
		}
		matchDirection = splitStr[0]
		cidr = splitStr[1]
	case "":
		classifierType = "matchall"
	default:
		err := fmt.Errorf("MatchType %s format error", r.MatchType)
		klog.Error(err)
		return err
	}
	rule := fmt.Sprintf("%s,%s,%d,%s,%s,%s,%s,%s,%s",
		r.Direction, r.Interface, r.Priority,
		classifierType, r.MatchType, matchDirection,
		cidr, r.RateMax, r.BurstMax)
	addRules = append(addRules, rule)

	if err = c.execNatGwRulesInPods(gwPods, operation, addRules); err != nil {
		err = fmt.Errorf("failed to exec nat gateway rule, err: %w", err)
		klog.Error(err)
		return err
	}
	return nil
}

func (c *Controller) initVpcNatGw() error {
	klog.Infof("init all vpc nat gateways")
	gws, err := c.vpcNatGatewayLister.List(labels.Everything())
	if err != nil {
		err = fmt.Errorf("failed to get vpc nat gw list, %w", err)
		klog.Error(err)
		return err
	}
	if len(gws) == 0 {
		return nil
	}

	if vpcNatEnabled != "true" {
		// Defensive guard only: resyncVpcNatGwConfig sets vpcNatEnabled before calling this, so the
		// scan no longer depends on the timing of the enable transition.
		err := errors.New("iptables nat gw not enable")
		klog.Warning(err)
		return nil
	}

	for _, gw := range gws {
		pods, err := c.getNatGwPods(gw.Name, c.natGwNamespace(gw), false)
		if err != nil {
			// the nat gw maybe deleted
			err := fmt.Errorf("failed to get nat gw %s pods: %w", gw.Name, err)
			klog.Error(err)
			continue
		}

		for _, pod := range pods {
			if isNatGateway, natGateway := c.checkIsPodVpcNatGw(pod); isNatGateway {
				if _, hasInit := pod.Annotations[util.VpcNatGatewayInitAnnotation]; hasInit {
					continue
				}
				c.initVpcNatGatewayQueue.Add(natGateway)
				break
			}
		}
	}
	return nil
}
