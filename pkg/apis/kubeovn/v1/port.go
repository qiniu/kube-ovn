package v1

import (
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
)

// PortPhase describes the lifecycle phase of a Port.
type PortPhase string

const (
	PortPhasePending PortPhase = "Pending"
	PortPhaseReady   PortPhase = "Ready"
	PortPhaseError   PortPhase = "Error"
)

// PortList contains a list of Port resources.
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
type PortList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata"`

	Items []Port `json:"items"`
}

// Port represents an OVN logical switch port together with its independently
// allocated IP and MAC addresses. Its name is used as the OVN logical switch
// port name, mirroring Neutron's one-to-one port-to-LSP mapping.
// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +genclient:nonNamespaced
// +kubebuilder:resource:scope="Cluster",shortName="port",path="ports"
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Subnet",type="string",JSONPath=".spec.subnet"
// +kubebuilder:printcolumn:name="V4IP",type="string",JSONPath=".status.v4IpAddress"
// +kubebuilder:printcolumn:name="V6IP",type="string",JSONPath=".status.v6IpAddress"
// +kubebuilder:printcolumn:name="MAC",type="string",JSONPath=".status.macAddress"
// +kubebuilder:printcolumn:name="LSP",type="string",JSONPath=".status.logicalSwitchPort"
// +kubebuilder:printcolumn:name="Phase",type="string",JSONPath=".status.phase"
type Port struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata"`

	Spec   PortSpec   `json:"spec"`
	Status PortStatus `json:"status"`
}

// PortSpec describes the desired port. Empty address fields are allocated from
// the subnet's default address range. Ports do not consume IPPool or Vip state.
type PortSpec struct {
	// Subnet is the name of the Kube-OVN Subnet backing this port.
	// This field is immutable.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="This field is immutable."
	Subnet string `json:"subnet"`

	// V4IPAddress optionally requests a specific IPv4 address. When omitted,
	// an address is allocated from the subnet's default IPv4 range.
	// This field is immutable.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="This field is immutable."
	V4IPAddress string `json:"v4IpAddress,omitempty"`

	// V6IPAddress optionally requests a specific IPv6 address. When omitted,
	// an address is allocated from the subnet's default IPv6 range.
	// This field is immutable.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="This field is immutable."
	V6IPAddress string `json:"v6IpAddress,omitempty"`

	// MACAddress optionally pins the port's MAC address. When omitted, a MAC
	// address is generated and recorded in status.macAddress.
	// This field is immutable.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="This field is immutable."
	MACAddress string `json:"macAddress,omitempty"`

	// DeviceID identifies the consumer bound to this port. It follows
	// Neutron's device_id model and does not need to name a Kubernetes object.
	// The Port CR is the lifecycle boundary; deleting it reclaims the allocation
	// regardless of DeviceID.
	// +optional
	DeviceID string `json:"deviceID,omitempty"`

	// DeviceOwner identifies the class of consumer bound to this port, for
	// example "kube-ovn/external". It follows Neutron's device_owner model and
	// does not drive controller-side GC.
	// +optional
	DeviceOwner string `json:"deviceOwner,omitempty"`

	// PortSecurity enables source address and MAC filtering on the logical
	// switch port.
	// +optional
	PortSecurity bool `json:"portSecurity,omitempty"`

	// SecurityGroups is the list of security groups applied to the logical
	// switch port.
	// +optional
	// +listType=set
	SecurityGroups []string `json:"securityGroups,omitempty"`

	// AllowedAddressPairs lists additional IP addresses allowed by port
	// security, mirroring Neutron's allowed_address_pairs.
	// +optional
	// +listType=set
	AllowedAddressPairs []string `json:"allowedAddressPairs,omitempty"`

	// EnableDHCP overrides the subnet's DHCP setting for this port. Nil means
	// inherit from the subnet.
	// +optional
	EnableDHCP *bool `json:"enableDHCP,omitempty"`
}

// PortStatus describes the address and data plane realized for a Port.
type PortStatus struct {
	// Phase is the current lifecycle phase of the port.
	// +optional
	Phase PortPhase `json:"phase,omitempty"`

	// V4IPAddress is the allocated IPv4 address.
	// +optional
	V4IPAddress string `json:"v4IpAddress,omitempty"`

	// V6IPAddress is the allocated IPv6 address.
	// +optional
	V6IPAddress string `json:"v6IpAddress,omitempty"`

	// IPAddress is the comma-separated list of allocated addresses.
	// +optional
	IPAddress string `json:"ipAddress,omitempty"`

	// MACAddress is the allocated or pinned MAC address.
	// +optional
	MACAddress string `json:"macAddress,omitempty"`

	// LogicalSwitchPort is the OVN logical switch port name. It is empty when
	// the backing subnet does not use OVN.
	// +optional
	LogicalSwitchPort string `json:"logicalSwitchPort,omitempty"`

	// BoundPod identifies the pod NIC currently consuming this Port. The Port
	// remains the owner of the address and logical switch port when a pod is
	// deleted; this field records only the active consumer binding.
	// +optional
	BoundPod *PortBoundPod `json:"boundPod,omitempty"`

	// Conditions represents the latest state of the port.
	// +optional
	// +patchMergeKey=type
	// +patchStrategy=merge
	Conditions []Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type"`
}

// PortBoundPod identifies the pod NIC currently bound to a Port.
type PortBoundPod struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	UID       string `json:"uid"`
	Provider  string `json:"provider,omitempty"`
	NodeName  string `json:"nodeName,omitempty"`
}

func (s *PortStatus) setConditionValue(ctype ConditionType, status corev1.ConditionStatus, reason, message string, generation int64) {
	now := metav1.Now()
	for i := range s.Conditions {
		c := &s.Conditions[i]
		if c.Type != ctype {
			continue
		}
		if c.Status == status && c.Reason == reason && c.Message == message && c.ObservedGeneration == generation {
			return
		}
		c.LastUpdateTime = now
		if c.Status != status {
			c.LastTransitionTime = now
		}
		c.Status = status
		c.Reason = reason
		c.Message = message
		c.ObservedGeneration = generation
		return
	}
	s.Conditions = append(s.Conditions, Condition{
		Type:               ctype,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: generation,
		LastUpdateTime:     now,
		LastTransitionTime: now,
	})
}

// GetCondition returns the condition of the given type.
func (s *PortStatus) GetCondition(ctype ConditionType) *Condition {
	for i := range s.Conditions {
		if s.Conditions[i].Type == ctype {
			return &s.Conditions[i]
		}
	}
	return nil
}

// EnsureStandardConditions initializes the standard conditions.
func (s *PortStatus) EnsureStandardConditions(generation int64) {
	if s.GetCondition(Ready) != nil {
		return
	}
	s.setConditionValue(Ready, corev1.ConditionUnknown, ReasonInit, "Not Observed", generation)
}

// SetReady marks the port Ready.
func (s *PortStatus) SetReady(reason, message string, generation int64) {
	s.setConditionValue(Ready, corev1.ConditionTrue, reason, message, generation)
}

// SetNotReady marks the port not Ready.
func (s *PortStatus) SetNotReady(reason, message string, generation int64) {
	s.setConditionValue(Ready, corev1.ConditionFalse, reason, message, generation)
}

// SetError records an error condition.
func (s *PortStatus) SetError(reason, message string, generation int64) {
	s.setConditionValue(Error, corev1.ConditionTrue, reason, message, generation)
}

// ClearError clears an error condition.
func (s *PortStatus) ClearError() {
	for i, c := range s.Conditions {
		if c.Type == Error {
			s.Conditions = append(s.Conditions[:i], s.Conditions[i+1:]...)
			return
		}
	}
}

// IsReady returns true when the port is Ready.
func (s *PortStatus) IsReady() bool {
	c := s.GetCondition(Ready)
	return s.Phase == PortPhaseReady && c != nil && c.Status == corev1.ConditionTrue
}

// Bytes returns the merge-patch body for the status subresource.
func (s *PortStatus) Bytes() ([]byte, error) {
	bytes, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	newStr := fmt.Sprintf(`{"status": %s}`, string(bytes))
	klog.V(5).Info("status body", newStr)
	return []byte(newStr), nil
}
