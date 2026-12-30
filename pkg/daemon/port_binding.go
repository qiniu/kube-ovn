package daemon

import (
	"context"
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
	"github.com/kubeovn/kube-ovn/pkg/request"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

func (csh cniServerHandler) claimPortForDelegate(pod *corev1.Pod, req request.CniRequest) error {
	if req.PortName == "" {
		return nil
	}
	if req.IfName == "eth0" {
		return fmt.Errorf("Port hotplug is not supported for eth0")
	}
	if req.PodUID == "" || string(pod.UID) != req.PodUID {
		return fmt.Errorf("pod UID mismatch for %s/%s", req.PodNamespace, req.PodName)
	}
	port, err := csh.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), req.PortName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get port %s: %w", req.PortName, err)
	}
	if !port.DeletionTimestamp.IsZero() || !port.Status.IsReady() || port.Status.IPAddress == "" {
		return fmt.Errorf("port %s is not ready", req.PortName)
	}
	subnet, err := csh.Controller.subnetsLister.Get(port.Spec.Subnet)
	if err != nil {
		return fmt.Errorf("get subnet %s for port %s: %w", port.Spec.Subnet, req.PortName, err)
	}
	if subnet.Spec.Provider != req.Provider && !(req.Provider == util.OvnProvider && subnet.Spec.Provider == "") {
		return fmt.Errorf("port %s provider %s does not match %s", req.PortName, subnet.Spec.Provider, req.Provider)
	}
	desired := &kubeovnv1.PortBoundPod{
		Namespace: pod.Namespace,
		Name:      pod.Name,
		UID:       string(pod.UID),
		Provider:  req.Provider,
		NodeName:  pod.Spec.NodeName,
	}
	if binding := port.Status.BoundPod; binding != nil {
		if binding.Namespace == desired.Namespace && binding.Name == desired.Name && binding.UID == desired.UID && binding.Provider == desired.Provider {
			return nil
		}
		return fmt.Errorf("port %s is already bound to pod %s/%s", req.PortName, binding.Namespace, binding.Name)
	}
	if err := patchDelegatePortBinding(csh, port.Name, port.ResourceVersion, desired); err != nil {
		return err
	}
	return nil
}

func (csh cniServerHandler) unbindPortForDelegate(pod *corev1.Pod, req request.CniRequest) error {
	if req.PortName == "" || pod == nil || csh.KubeOvnClient == nil {
		return nil
	}
	port, err := csh.KubeOvnClient.KubeovnV1().Ports().Get(context.Background(), req.PortName, metav1.GetOptions{})
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if port.Status.BoundPod == nil || port.Status.BoundPod.UID != string(pod.UID) || port.Status.BoundPod.Provider != req.Provider {
		return nil
	}
	return patchDelegatePortBinding(csh, port.Name, port.ResourceVersion, nil)
}

func patchDelegatePortBinding(csh cniServerHandler, name, resourceVersion string, binding *kubeovnv1.PortBoundPod) error {
	payload, err := json.Marshal(map[string]any{
		"metadata": map[string]string{"resourceVersion": resourceVersion},
		"status":   map[string]any{"boundPod": binding},
	})
	if err != nil {
		return err
	}
	_, err = csh.KubeOvnClient.KubeovnV1().Ports().Patch(
		context.Background(), name, types.MergePatchType, payload, metav1.PatchOptions{}, "status",
	)
	if err != nil {
		return fmt.Errorf("patch binding for port %s: %w", name, err)
	}
	return nil
}
