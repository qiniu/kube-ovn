package webhook

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"reflect"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrlwebhook "sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	ovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

var portGVK = metav1.GroupVersionKind{Group: ovnv1.SchemeGroupVersion.Group, Version: ovnv1.SchemeGroupVersion.Version, Kind: "Port"}

func (v *ValidatingHook) PortCreateHook(ctx context.Context, req admission.Request) admission.Response {
	p := ovnv1.Port{}
	if err := v.decoder.DecodeRaw(req.Object, &p); err != nil {
		return ctrlwebhook.Errored(http.StatusBadRequest, err)
	}
	if err := v.ValidatePort(ctx, &p); err != nil {
		return ctrlwebhook.Errored(http.StatusBadRequest, err)
	}
	return ctrlwebhook.Allowed("by pass")
}

func (v *ValidatingHook) PortUpdateHook(ctx context.Context, req admission.Request) admission.Response {
	oldPort := ovnv1.Port{}
	if err := v.decoder.DecodeRaw(req.OldObject, &oldPort); err != nil {
		return ctrlwebhook.Errored(http.StatusBadRequest, err)
	}
	newPort := ovnv1.Port{}
	if err := v.decoder.DecodeRaw(req.Object, &newPort); err != nil {
		return ctrlwebhook.Errored(http.StatusBadRequest, err)
	}
	if newPort.Spec.Subnet != oldPort.Spec.Subnet {
		return ctrlwebhook.Errored(http.StatusBadRequest, errors.New("port subnet is immutable"))
	}
	if newPort.Spec.V4IPAddress != oldPort.Spec.V4IPAddress ||
		newPort.Spec.V6IPAddress != oldPort.Spec.V6IPAddress ||
		newPort.Spec.MACAddress != oldPort.Spec.MACAddress {
		return ctrlwebhook.Errored(http.StatusBadRequest, errors.New("port address fields are immutable"))
	}
	// Port finalizer removal and other metadata updates must remain possible
	// even after the referenced subnet has disappeared or started terminating.
	// Only validate the spec when it actually changes.
	if !newPort.DeletionTimestamp.IsZero() || reflect.DeepEqual(oldPort.Spec, newPort.Spec) {
		return ctrlwebhook.Allowed("by pass")
	}
	if err := v.ValidatePort(ctx, &newPort); err != nil {
		return ctrlwebhook.Errored(http.StatusBadRequest, err)
	}
	return ctrlwebhook.Allowed("by pass")
}

// ValidatePort validates address syntax and subnet membership. Runtime
// uniqueness and pool ownership remain the IPAM's responsibility.
func (v *ValidatingHook) ValidatePort(ctx context.Context, p *ovnv1.Port) error {
	if p.Spec.Subnet == "" {
		return errors.New("subnet parameter cannot be empty")
	}
	subnet := &ovnv1.Subnet{}
	if err := v.cache.Get(ctx, types.NamespacedName{Name: p.Spec.Subnet}, subnet); err != nil {
		return err
	}
	if !subnet.DeletionTimestamp.IsZero() {
		return fmt.Errorf("subnet %s is being deleted", subnet.Name)
	}
	return validatePortSpec(subnet, p)
}

func validatePortSpec(subnet *ovnv1.Subnet, p *ovnv1.Port) error {
	gwV4, gwV6 := util.SplitStringIP(subnet.Spec.Gateway)
	if p.Spec.V4IPAddress != "" && p.Spec.V4IPAddress == gwV4 {
		return fmt.Errorf("the IPv4 address %s is the subnet gateway address", p.Spec.V4IPAddress)
	}
	if p.Spec.V6IPAddress != "" && p.Spec.V6IPAddress == gwV6 {
		return fmt.Errorf("the IPv6 address %s is the subnet gateway address", p.Spec.V6IPAddress)
	}
	if ip := p.Spec.V4IPAddress; ip != "" {
		parsed := net.ParseIP(ip)
		if parsed == nil || parsed.To4() == nil {
			return fmt.Errorf("%s is not a valid IPv4 address", ip)
		}
		if !util.CIDRContainIP(subnet.Spec.CIDRBlock, ip) {
			return fmt.Errorf("the IPv4 address %s is not in the range of subnet %s, cidr %s", ip, subnet.Name, subnet.Spec.CIDRBlock)
		}
	}
	if ip := p.Spec.V6IPAddress; ip != "" {
		if util.ContainsUppercase(ip) {
			return fmt.Errorf("port %s IPv6 address %s cannot contain uppercase characters", p.Name, ip)
		}
		parsed := net.ParseIP(ip)
		if parsed == nil || parsed.To4() != nil {
			return fmt.Errorf("%s is not a valid IPv6 address", ip)
		}
		if !util.CIDRContainIP(subnet.Spec.CIDRBlock, ip) {
			return fmt.Errorf("the IPv6 address %s is not in the range of subnet %s, cidr %s", ip, subnet.Name, subnet.Spec.CIDRBlock)
		}
	}
	if p.Spec.MACAddress != "" {
		if _, err := net.ParseMAC(p.Spec.MACAddress); err != nil {
			return fmt.Errorf("invalid port MAC address %q: %w", p.Spec.MACAddress, err)
		}
	}
	for _, allowed := range p.Spec.AllowedAddressPairs {
		if net.ParseIP(allowed) == nil {
			return fmt.Errorf("invalid allowed address pair %q: expected an IP address", allowed)
		}
	}
	return nil
}
