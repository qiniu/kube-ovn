package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
)

func portBoundPodMatches(binding *kubeovnv1.PortBoundPod, pod *corev1.Pod, provider string) bool {
	if binding == nil || pod == nil {
		return false
	}
	return binding.Namespace == pod.Namespace &&
		binding.Name == pod.Name &&
		binding.UID == string(pod.UID) &&
		binding.Provider == provider
}

func (c *Controller) portBindingPodActive(binding *kubeovnv1.PortBoundPod) (bool, error) {
	if binding == nil {
		return false, nil
	}
	if c.config == nil || c.config.KubeClient == nil {
		return false, errors.New("kubernetes client is not configured")
	}
	pod, err := c.config.KubeClient.CoreV1().Pods(binding.Namespace).Get(
		context.Background(), binding.Name, metav1.GetOptions{},
	)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	if string(pod.UID) != binding.UID {
		return false, nil
	}
	return isPodAlive(pod), nil
}

func (c *Controller) patchPortBoundPod(portName, resourceVersion string, binding *kubeovnv1.PortBoundPod) error {
	payload, err := json.Marshal(struct {
		Metadata struct {
			ResourceVersion string `json:"resourceVersion"`
		} `json:"metadata"`
		Status struct {
			BoundPod *kubeovnv1.PortBoundPod `json:"boundPod"`
		} `json:"status"`
	}{
		Metadata: struct {
			ResourceVersion string `json:"resourceVersion"`
		}{ResourceVersion: resourceVersion},
		Status: struct {
			BoundPod *kubeovnv1.PortBoundPod `json:"boundPod"`
		}{BoundPod: binding},
	})
	if err != nil {
		return err
	}
	if _, err = c.config.KubeOvnClient.KubeovnV1().Ports().Patch(
		context.Background(), portName, types.MergePatchType, payload, metav1.PatchOptions{}, "status",
	); err != nil {
		return fmt.Errorf("patch binding for port %s: %w", portName, err)
	}
	return nil
}

// claimPortForPod atomically binds an unbound Port to a pod NIC. A Port is
// owned by the Port CR; the pod binding only records the active consumer and
// never transfers IPAM or LSP ownership.
func (c *Controller) claimPortForPod(portName string, pod *corev1.Pod, provider string) (*kubeovnv1.Port, error) {
	if c.config == nil || c.config.KubeOvnClient == nil {
		return nil, errors.New("kube-ovn client is not configured")
	}
	if !c.config.EnablePort {
		return nil, errors.New("port feature is disabled")
	}
	if portName == "" || pod == nil || pod.UID == "" {
		return nil, errors.New("port binding requires a port name and pod UID")
	}
	if c.portKeyMutex != nil {
		c.portKeyMutex.LockKey(portName)
		defer func() { _ = c.portKeyMutex.UnlockKey(portName) }()
	}

	port, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), portName, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("get port %s: %w", portName, err)
	}
	if !port.DeletionTimestamp.IsZero() {
		return nil, fmt.Errorf("port %s is being deleted", portName)
	}
	if !port.Status.IsReady() || port.Status.IPAddress == "" {
		return nil, fmt.Errorf("port %s is not ready", portName)
	}

	desired := &kubeovnv1.PortBoundPod{
		Namespace: pod.Namespace,
		Name:      pod.Name,
		UID:       string(pod.UID),
		Provider:  provider,
		NodeName:  pod.Spec.NodeName,
	}
	if binding := port.Status.BoundPod; binding != nil {
		if portBoundPodMatches(binding, pod, provider) {
			if binding.NodeName == desired.NodeName {
				return port, nil
			}
			if err = c.patchPortBoundPod(portName, port.ResourceVersion, desired); err != nil {
				return nil, err
			}
			port.Status.BoundPod = desired
			return port, nil
		}
		if binding.Namespace == pod.Namespace && binding.Name == pod.Name && binding.UID == string(pod.UID) {
			return nil, fmt.Errorf("port %s is already bound to provider %s of pod %s/%s", portName, binding.Provider, pod.Namespace, pod.Name)
		}
		active, err := c.portBindingPodActive(binding)
		if err != nil {
			return nil, err
		}
		if active {
			return nil, fmt.Errorf("port %s is already bound to pod %s/%s", portName, binding.Namespace, binding.Name)
		}
	}

	if err = c.patchPortBoundPod(portName, port.ResourceVersion, desired); err != nil {
		return nil, err
	}
	port.Status.BoundPod = desired
	return port, nil
}

func (c *Controller) unbindPortForPod(portName string, pod *corev1.Pod) error {
	if portName == "" || pod == nil || c.config == nil || c.config.KubeOvnClient == nil {
		return nil
	}
	if c.portKeyMutex != nil {
		c.portKeyMutex.LockKey(portName)
		defer func() { _ = c.portKeyMutex.UnlockKey(portName) }()
	}
	port, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), portName, metav1.GetOptions{})
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if binding := port.Status.BoundPod; binding != nil && (pod.UID == "" || binding.UID != string(pod.UID)) {
		return nil
	}
	if c.OVNNbClient != nil {
		if err = c.OVNNbClient.RemovePortFromPortGroups(portName); err != nil {
			return fmt.Errorf("remove port %s from port groups: %w", portName, err)
		}
	}
	if port.Status.BoundPod != nil {
		if err = c.patchPortBoundPod(portName, port.ResourceVersion, nil); err != nil {
			return err
		}
	}
	klog.V(3).Infof("unbound port %s from pod %s/%s", portName, pod.Namespace, pod.Name)
	return nil
}

func (c *Controller) clearStalePortBinding(port *kubeovnv1.Port) error {
	if port == nil || port.Status.BoundPod == nil {
		return nil
	}
	if c.config == nil || c.config.KubeOvnClient == nil {
		return nil
	}
	if c.portKeyMutex != nil {
		c.portKeyMutex.LockKey(port.Name)
		defer func() { _ = c.portKeyMutex.UnlockKey(port.Name) }()
	}
	current, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), port.Name, metav1.GetOptions{})
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if current.Status.BoundPod == nil {
		return nil
	}
	active, err := c.portBindingPodActive(current.Status.BoundPod)
	if err != nil || active {
		return err
	}
	if c.OVNNbClient != nil {
		if err = c.OVNNbClient.RemovePortFromPortGroups(current.Name); err != nil {
			return fmt.Errorf("remove stale port %s from port groups: %w", current.Name, err)
		}
	}
	return c.patchPortBoundPod(port.Name, current.ResourceVersion, nil)
}

func (c *Controller) updatePortBoundPodNode(portName string, pod *corev1.Pod, provider, nodeName string) error {
	if portName == "" || pod == nil || nodeName == "" || c.config == nil || c.config.KubeOvnClient == nil {
		return nil
	}
	if c.portKeyMutex != nil {
		c.portKeyMutex.LockKey(portName)
		defer func() { _ = c.portKeyMutex.UnlockKey(portName) }()
	}
	port, err := c.config.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), portName, metav1.GetOptions{})
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	binding := port.Status.BoundPod
	if binding == nil || binding.UID != string(pod.UID) || binding.Provider != provider || binding.NodeName == nodeName {
		return nil
	}
	updated := *binding
	updated.NodeName = nodeName
	return c.patchPortBoundPod(portName, port.ResourceVersion, &updated)
}

func (c *Controller) unbindPodPorts(pod *corev1.Pod, podNets []*kubeovnNet) error {
	if pod == nil {
		return nil
	}
	portNames := make(map[string]struct{})
	if c.config != nil && c.config.EnablePort && c.portIndexer != nil && pod.UID != "" {
		objs, err := c.portIndexer.ByIndex(IndexPortByBoundPod, string(pod.UID))
		if err != nil {
			return err
		}
		for _, obj := range objs {
			if port, ok := obj.(*kubeovnv1.Port); ok && port != nil {
				portNames[port.Name] = struct{}{}
			}
		}
	}
	for _, podNet := range podNets {
		if podNet != nil && podNet.PortName != "" {
			portNames[podNet.PortName] = struct{}{}
		}
	}
	for portName := range portNames {
		if err := c.unbindPortForPod(portName, pod); err != nil {
			return err
		}
	}
	return nil
}
