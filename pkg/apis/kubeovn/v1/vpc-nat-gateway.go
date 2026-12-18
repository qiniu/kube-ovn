package v1

import (
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
)

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
type VpcNatGatewayList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata"`

	Items []VpcNatGateway `json:"items"`
}

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +genclient:nonNamespaced
// +resourceName=vpc-nat-gateways
//
// VpcNatGateway represents a NAT gateway for a VPC, implemented as a StatefulSet Pod.
//
// Architecture note:
// The NAT gateway Pod does NOT support hot updates. Any changes to Spec fields (ExternalSubnets,
// Selector, Tolerations, Affinity, etc.) will trigger a StatefulSet template update,
// which causes the Pod to be recreated via RollingUpdate strategy. This is by design because:
//  1. Network configuration (routes, iptables rules) is initialized at Pod startup
//  2. Runtime state (vpc_cidrs, init status) is managed by separate handlers and will be
//     automatically restored after Pod recreation through the normal reconciliation flow
//
// The exceptions are QoSPolicy and EnableLanIPAsHairpinSNAT, which are applied without Pod restart.
type VpcNatGateway struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata"`

	Spec   VpcNatGatewaySpec   `json:"spec"`
	Status VpcNatGatewayStatus `json:"status"`
}

type VpcNatGatewaySpec struct {
	// Namespace where the NAT gateway StatefulSet/Pod will be created.
	// If empty, defaults to the kube-ovn controller's own namespace (typically kube-system).
	// +kubebuilder:validation:Optional
	Namespace string `json:"namespace,omitempty"`
	// VPC name for the NAT gateway. This field is immutable after creation.
	Vpc string `json:"vpc"`
	// Subnet name for the NAT gateway. This field is immutable after creation.
	Subnet string `json:"subnet"`
	// External subnets accessible through the NAT gateway
	ExternalSubnets []string `json:"externalSubnets"`
	// LAN IP address for the NAT gateway. This field is immutable after creation.
	LanIP string `json:"lanIp"`
	// Pod selector for the NAT gateway
	Selector    []string            `json:"selector"`
	Tolerations []corev1.Toleration `json:"tolerations"`
	Affinity    corev1.Affinity     `json:"affinity"`
	// QoS policy name to apply to the NAT gateway
	QoSPolicy string `json:"qosPolicy"`
	// BGP speaker configuration
	BgpSpeaker VpcBgpSpeaker `json:"bgpSpeaker"`
	// BFD configuration for health monitoring and automatic failover (HA mode only).
	BFD VpcNatGatewayBFDConfig `json:"bfd,omitempty"`
	// Conntrack synchronization between replicas (HA mode only).
	ConntrackSync VpcNatGatewayConntrackSyncConfig `json:"conntrackSync,omitempty"`
	// How the replicas share traffic in HA mode.
	// +kubebuilder:default=ActiveActive
	// +kubebuilder:validation:Enum=ActiveActive;ActiveBackup
	HAMode VpcNatGatewayHAMode `json:"haMode,omitempty"`
	// Internal subnet names and CIDRs used for OVN route injection.
	InternalSubnets []string `json:"internalSubnets,omitempty"`
	InternalCIDRs   []string `json:"internalCIDRs,omitempty"`
	// Static routes for the NAT gateway
	Routes []Route `json:"routes"`
	// Disable default EIP assignment
	NoDefaultEIP bool `json:"noDefaultEIP"`
	// Replicas specifies the desired StatefulSet replica count for the NAT gateway (defaults to 1).
	// +kubebuilder:validation:Optional
	// +kubebuilder:validation:Minimum=1
	Replicas int32 `json:"replicas,omitempty"`
	// EnableLanIPAsHairpinSNAT turns on the fallback hairpin SNAT, on by default: traffic this
	// gateway DNAT'd back towards the VPC then leaves with the gateway lanIP as source, whether
	// the client dialed from inside the VPC or from the external network. That guarantees the
	// reply returns to the instance holding the conntrack entry without any cooperation from the
	// backend, which is what kube-proxy's default Cluster traffic policy does with the node
	// address. Set it to false to keep the client address, in which case the backend owns the
	// route that brings its replies back through this gateway (an LB/envoy pod with a policy
	// route to the lanIP).
	// The gateway is the unit: it covers every VIP that is not a floating IP (Service ClusterIPs,
	// the gateway lanIP as a Service VIP, share-DNAT and port DNAT), either all of them or none.
	// A floating IP is never affected: traffic dialed at a FIP from inside the VPC is always
	// SNAT'd to that FIP, and an external client dialing it stays visible to its owner.
	// Applied without Pod recreation.
	//
	// A pointer because the three states differ: unset takes the default, which the CRD fills in
	// as true, while an explicit false must survive JSON marshalling (a plain bool with
	// omitempty would drop it and the default would silently win).
	// +kubebuilder:validation:Optional
	// +kubebuilder:default=true
	EnableLanIPAsHairpinSNAT *bool `json:"enableLanIpAsHairpinSnat,omitempty"`
	// DataplaneMode specifies whether the NAT gateway operates in stateless data plane mode.
	// Valid value is "stateless-nft". Unset or empty indicates default stateful mode.
	// In stateless mode, FIP and exclusive DNAT mappings operate statelessly without conntrack,
	// while SNAT and hairpin traffic retain stateful conntrack handling.
	// Once initialized, dataplaneMode is immutable; delete and recreate the gateway to switch mode.
	// +kubebuilder:validation:Optional
	// +kubebuilder:validation:Enum="";stateless-nft
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="dataplaneMode is immutable; delete and recreate the gateway to switch mode"
	DataplaneMode string `json:"dataplaneMode,omitempty"`
	// TCPConnLimit configures the maximum concurrent TCP connections for the NAT gateway.
	// When unset or set to 0, TCP connlimit is disabled. Set to a positive integer to enable.
	// Applied dynamically without Pod recreation.
	// +kubebuilder:validation:Optional
	// +kubebuilder:validation:Minimum=0
	TCPConnLimit *int32 `json:"tcpConnLimit,omitempty"`
	// TCPSynRateLimit configures the pre-routing TCP SYN packet rate and burst limits for the NAT gateway.
	// When unset or set to 0, rate limiting is disabled.
	// Applied dynamically without Pod recreation.
	// +kubebuilder:validation:Optional
	TCPSynRateLimit *TCPSynRateLimit `json:"tcpSynRateLimit,omitempty"`
	// User-defined annotations for the StatefulSet NAT gateway Pod template.
	// Only effective at creation time; updates to this field are not detected.
	Annotations map[string]string `json:"annotations,omitempty"`
}

type VpcNatGatewayHAMode string

const (
	VpcNatGatewayHAModeActiveActive VpcNatGatewayHAMode = "ActiveActive"
	VpcNatGatewayHAModeActiveBackup VpcNatGatewayHAMode = "ActiveBackup"
)

type VpcNatGatewayBFDConfig struct {
	Enabled    bool  `json:"enabled"`
	MinRX      int32 `json:"minRX,omitempty"`
	MinTX      int32 `json:"minTX,omitempty"`
	Multiplier int32 `json:"multiplier,omitempty"`
}

type TCPSynRateLimit struct {
	// TCP SYN packet rate limit on source IP (e.g. "1000/s", "0" to disable).
	// If unset or "0", rate limiting on source IP is disabled.
	// +kubebuilder:validation:Optional
	SrcRate string `json:"srcRate,omitempty"`
	// TCP SYN packet burst limit on source IP (packet count, e.g. "2000").
	// If unset when SrcRate is enabled, defaults to 2000 (DefaultNatGwTCPSynSrcBurst).
	// +kubebuilder:validation:Optional
	SrcBurst string `json:"srcBurst,omitempty"`
	// TCP SYN packet rate limit on destination IP (e.g. "20000/s", "0" to disable).
	// If unset or "0", rate limiting on destination IP is disabled.
	// +kubebuilder:validation:Optional
	DstRate string `json:"dstRate,omitempty"`
	// TCP SYN packet burst limit on destination IP (packet count, e.g. "40000").
	// If unset when DstRate is enabled, defaults to 40000 (DefaultNatGwTCPSynDstBurst).
	// +kubebuilder:validation:Optional
	DstBurst string `json:"dstBurst,omitempty"`
}

type VpcBgpSpeaker struct {
	Enabled               bool            `json:"enabled"`
	ASN                   uint32          `json:"asn"`
	RemoteASN             uint32          `json:"remoteAsn"`
	Neighbors             []string        `json:"neighbors"`
	HoldTime              metav1.Duration `json:"holdTime"`
	RouterID              string          `json:"routerId"`
	Password              string          `json:"password"` // #nosec G117
	EnableGracefulRestart bool            `json:"enableGracefulRestart"`
	ExtraArgs             []string        `json:"extraArgs"`
}

// VpcNatGatewayConntrackSyncConfig configures conntrack state synchronization between
// NAT gateway replicas. It is only meaningful in HA mode (Replicas > 1): each replica runs a
// conntrackd sidecar that multicasts its NAT conntrack entries to the other replicas over the
// gateway subnet, so that a flow NATed by one replica can be handled by any other one.
//
// The replicas synchronize their IPv4 TCP, UDP and ICMP entries only, over an IPv4 channel bound
// to the address of the gateway subnet interface. The gateway translates IPv4 alone, so an IPv6
// flow crossing it is routed rather than NATed and the replica handling its reply needs no state;
// entries of any other protocol stay local as well. The gateway subnet therefore has to carry
// IPv4, dual-stack included.
//
// conntrackd is designed for failover rather than for real-time sharing between active replicas:
// when a reply comes back through a replica that has not yet received the entry, the first reply
// packet may be dropped. TCP recovers through retransmission, single-packet UDP exchanges may not.
//
// Two replicas SNATing to the same EIP can also pick the same source port towards the same
// destination, in which case the entry of one of them fails to be inserted on the other. The
// gateways rely on --random-fully to keep such collisions rare; partitioning the source port
// range between the replicas is left for later.
type VpcNatGatewayConntrackSyncConfig struct {
	// Enable conntrack synchronization between the gateway replicas.
	// Only supported in HA mode (replicas > 1); toggling it recreates the gateway Pods.
	// +kubebuilder:default=false
	Enabled bool `json:"enabled"`
	// IPv4 multicast group used to synchronize conntrack entries, preferably in 239.0.0.0/8.
	// When empty, a group in 239.0.0.0/8 is derived from the gateway UID so that two gateways
	// sharing a subnet do not exchange state.
	// +kubebuilder:validation:Optional
	MulticastGroup string `json:"multicastGroup,omitempty"`
	// UDP port used to synchronize conntrack entries.
	// +kubebuilder:default=3780
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port,omitempty"`
}

type VpcNatGatewayConntrackSyncStatus struct {
	Enabled        bool   `json:"enabled"`
	MulticastGroup string `json:"multicastGroup,omitempty"`
	Port           int32  `json:"port,omitempty"`
	Ready          bool   `json:"ready"`
}

// TODO: Consider removing redundant Status fields since statefulset template changes always trigger Pod recreation.
type VpcNatGatewayStatus struct {
	QoSPolicy string `json:"qosPolicy" patchStrategy:"merge"`
	// HairpinSNAT is the state of the lanIP fallback currently programmed on the gateway Pod,
	// "enable" or "disable" (see Spec.EnableLanIPAsHairpinSNAT), or "unsupported" when that Pod
	// runs a gateway script that cannot switch it, in which case the Spec field only takes
	// effect once the Pod is replaced by a gateway image that can. omitempty keeps the other
	// status writers, which all serialize the whole struct from their own lister snapshot, from
	// patching a value they never read back over the one this field's own writer just set.
	HairpinSNAT     string              `json:"hairpinSnat,omitempty" patchStrategy:"merge"`
	ExternalSubnets []string            `json:"externalSubnets" patchStrategy:"merge"`
	Selector        []string            `json:"selector" patchStrategy:"merge"`
	Tolerations     []corev1.Toleration `json:"tolerations" patchStrategy:"merge"`
	Affinity        corev1.Affinity     `json:"affinity" patchStrategy:"merge"`
	// DataplaneMode is the active data plane mode configured on the NAT gateway ("stateless-nft" or empty for default).
	DataplaneMode string `json:"dataplaneMode,omitempty"`
	// TCPConnLimit is the current active TCP connlimit value applied to the NAT gateway.
	TCPConnLimit *int32 `json:"tcpConnLimit,omitempty"`
	// TCPSynRateLimit is the current active TCP SYN rate limit applied to the NAT gateway.
	TCPSynRateLimit *TCPSynRateLimit                 `json:"tcpSynRateLimit,omitempty" patchStrategy:"merge"`
	ConntrackSync   VpcNatGatewayConntrackSyncStatus `json:"conntrackSync,omitempty"`
	ActiveInstance  string                           `json:"activeInstance,omitempty"`
}

type Route struct {
	CIDR      string `json:"cidr"`
	NextHopIP string `json:"nextHopIP"`
}

func (s *VpcNatGatewayStatus) Bytes() ([]byte, error) {
	bytes, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	newStr := fmt.Sprintf(`{"status": %s}`, string(bytes))
	klog.V(5).Info("status body", newStr)
	return []byte(newStr), nil
}
