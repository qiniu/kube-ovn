package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/klog/v2"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

const natGwReplayAnnotation = "ovn.kubernetes.io/vpc_nat_gw_replayed"

func natGwReplayInstance(pod *corev1.Pod) string {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == vpcNatGwContainerName && status.State.Running != nil && status.ContainerID != "" && pod.UID != "" {
			return string(pod.UID) + "/" + status.ContainerID
		}
	}
	return ""
}

func natGwReplayReady(pod *corev1.Pod) bool {
	instance := natGwReplayInstance(pod)
	return instance != "" && pod.Annotations[natGwReplayAnnotation] == instance
}

// Rebuild the settled NAT bindings before election. EIP ownership is granted separately.
// The resource workers and replay take the same object locks; re-read each binding
// under that lock so a concurrent delete or move cannot restore a stale rule.
func (c *Controller) replayNatGwPod(gw *kubeovnv1.VpcNatGateway, pod *corev1.Pod) error {
	instance := natGwReplayInstance(pod)
	if instance == "" {
		return fmt.Errorf("waiting for gateway container identity on pod %s", pod.Name)
	}
	client := c.config.KubeOvnClient.KubeovnV1()
	ctx := context.Background()
	opt := metav1.ListOptions{LabelSelector: labels.Set{util.VpcNatGatewayNameLabel: gw.Name}.String()}
	target := []*corev1.Pod{pod}

	fips, err := client.IptablesFIPRules().List(ctx, opt)
	if err != nil {
		return err
	}
	for _, rule := range fips.Items {
		err = c.withNatGwReplayLock(rule.Name, func() error {
			r, err := client.IptablesFIPRules().Get(ctx, rule.Name, metav1.GetOptions{})
			if k8serrors.IsNotFound(err) {
				return nil
			}
			if err != nil {
				return err
			}
			if r.DeletionTimestamp != nil || r.Status.NatGwDp != gw.Name || r.Status.V4ip == "" {
				return nil
			}
			return c.applyFipToPods(target, gw.Name, r.Status.V4ip, r.Status.InternalIP)
		})
		if err != nil {
			return fmt.Errorf("replay FIP %s: %w", rule.Name, err)
		}
	}
	dnats, err := client.IptablesDnatRules().List(ctx, opt)
	if err != nil {
		return err
	}
	for _, rule := range dnats.Items {
		if rule.Spec.Type == kubeovnv1.DnatRuleTypeShare {
			continue
		}
		err = c.withNatGwReplayLock(rule.Name, func() error {
			r, err := client.IptablesDnatRules().Get(ctx, rule.Name, metav1.GetOptions{})
			if k8serrors.IsNotFound(err) {
				return nil
			}
			if err != nil {
				return err
			}
			if r.DeletionTimestamp != nil || r.Status.NatGwDp != gw.Name || r.Status.V4ip == "" || r.Spec.Type == kubeovnv1.DnatRuleTypeShare {
				return nil
			}
			return c.applyDnatToPods(target, gw.Name, r.Status.Protocol, r.Status.V4ip, r.Status.InternalIP, r.Status.ExternalPort, r.Status.InternalPort)
		})
		if err != nil {
			return fmt.Errorf("replay DNAT %s: %w", rule.Name, err)
		}
	}
	snats, err := client.IptablesSnatRules().List(ctx, opt)
	if err != nil {
		return err
	}
	for _, rule := range snats.Items {
		err = c.withNatGwReplayLock(rule.Name, func() error {
			r, err := client.IptablesSnatRules().Get(ctx, rule.Name, metav1.GetOptions{})
			if k8serrors.IsNotFound(err) {
				return nil
			}
			if err != nil {
				return err
			}
			if r.DeletionTimestamp != nil || r.Status.NatGwDp != gw.Name || r.Status.V4ip == "" {
				return nil
			}
			return c.applySnatToPods(target, gw.Name, r.Status.V4ip, r.Status.InternalCIDR)
		})
		if err != nil {
			return fmt.Errorf("replay SNAT %s: %w", rule.Name, err)
		}
	}
	if err := c.replayNatGwServices(gw, target, opt); err != nil {
		return err
	}
	if err := c.withNatGwReplayLock(gw.Name, func() error { return c.syncNatGwSubnetRoutes(gw, target) }); err != nil {
		return err
	}
	current, err := c.config.KubeClient.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if current.DeletionTimestamp != nil || natGwReplayInstance(current) != instance {
		return fmt.Errorf("gateway pod %s/%s changed during replay", pod.Namespace, pod.Name)
	}
	before := current.DeepCopy()
	if current.Annotations == nil {
		current.Annotations = map[string]string{}
	}
	current.Annotations[natGwReplayAnnotation] = instance
	_, err = c.patchNatGwPodMetadata(before, current)
	return err
}

func (c *Controller) withNatGwReplayLock(key string, fn func() error) error {
	c.vpcNatGwKeyMutex.LockKey(key)
	defer func() { _ = c.vpcNatGwKeyMutex.UnlockKey(key) }()
	return fn()
}

// Only the Service worker changes claims. Replay its settled identities with the
// same programmer while that worker is excluded, without acquiring or retiring claims.
func (c *Controller) replayNatGwServices(gw *kubeovnv1.VpcNatGateway, pods []*corev1.Pod, opt metav1.ListOptions) error {
	c.natGwServiceReplayMutex.Lock()
	defer c.natGwServiceReplayMutex.Unlock()
	if c.config.EnableGwNftableLanipVip && util.CheckProtocol(gw.Spec.LanIP) == kubeovnv1.ProtocolIPv4 {
		rules, err := c.desiredNatGwLanVipRules(gw)
		if err != nil {
			return err
		}
		if err := c.execNatGwRulesInPods(pods, natGwNftLanVipSync, rules); err != nil {
			return err
		}
	}
	if !c.gwNftableLbSvcEnabled() {
		return nil
	}
	records, err := c.config.KubeOvnClient.KubeovnV1().IptablesDnatRules().List(context.Background(), opt)
	if err != nil {
		return err
	}
	services := map[string]map[string]*kubeovnv1.IptablesDnatRule{}
	eips := map[string]string{}
	for i := range records.Items {
		r := &records.Items[i]
		if r.DeletionTimestamp != nil || r.Spec.Type != kubeovnv1.DnatRuleTypeShare || !util.IsNftableLbSvcRecord(r.Labels) {
			continue
		}
		owner := util.NftableLbSvcOwnerKey(r.Labels)
		if !r.Status.Ready {
			c.enqueueGwNftableLbService(owner)
			return fmt.Errorf("waiting for Service %s record %s on NAT gateway %s", owner, r.Name, gw.Name)
		}
		if services[owner] == nil {
			services[owner] = map[string]*kubeovnv1.IptablesDnatRule{}
		}
		services[owner][r.Name] = r
		if r.Spec.EIP != "" {
			eips[owner] = r.Status.V4ip
		}
	}
	for owner, desired := range services {
		if err := c.programNftableLbServiceIdentities(gw.Name, eips[owner], pods, sortedNftableLbIdentities(desired, eips[owner]), nil, nil); err != nil {
			klog.Errorf("failed to replay Service %s on gateway %s: %v", owner, gw.Name, err)
			return err
		}
	}
	_, clusterIPs, err := c.desiredNatGwVipState(gw.Name, nil)
	if err != nil {
		return err
	}
	return c.execNatGwRulesInPods(pods, natGwVipAddrSync, clusterIPs)
}
