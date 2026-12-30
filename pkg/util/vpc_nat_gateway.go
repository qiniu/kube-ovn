package util

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"net"
	"strconv"
	"strings"
	"time"

	nadv1 "github.com/k8snetworkplumbingwg/network-attachment-definition-client/pkg/apis/k8s.cni.cncf.io/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
)

// VpcNatGwNameDefaultPrefix is the default prefix appended to the name of the NAT gateways
const VpcNatGwNameDefaultPrefix = "vpc-nat-gw"

// NatGwConntrackSyncDefaultPort is the UDP port the NAT gateway replicas synchronize their
// conntrack entries over when spec.conntrackSync.port is unset. It matches the CRD default.
const NatGwConntrackSyncDefaultPort = 3780

// VpcNatGwNamePrefix is appended to the name of the StatefulSet and Pods for NAT gateways
var VpcNatGwNamePrefix = VpcNatGwNameDefaultPrefix

const (
	// StatefulSet controller appends "-<10-char-hash>" to controller-revision-hash label value.
	statefulSetRevisionHashSuffixLength = 11
	// To keep controller-revision-hash valid, statefulset name must not exceed 52 chars.
	NatGwStatefulSetNameMaxLength = validation.LabelValueMaxLength - statefulSetRevisionHashSuffixLength
)

// NftableLbSvcOwnerKey returns the owning Service key (namespace/name) encoded in an nftable
// LB Service accounting record, or "" for an object that is not a valid record. It is the
// single decoder shared by the controller and the validating webhook.
func NftableLbSvcOwnerKey(labels map[string]string) string {
	namespace := labels[NftableLbSvcNsLabel]
	name := labels[NftableLbSvcNameLabel]
	if namespace == "" || name == "" {
		return ""
	}
	return namespace + "/" + name
}

// NftableLbSvcOwnerID returns the owning Service incarnation (namespace/name/uid) encoded in
// the labels, or "" when the rule is not managed by the feature. Ownership decisions compare
// this instead of NftableLbSvcOwnerKey: a Service that is deleted and recreated under the same
// name is a different owner, and its predecessor's rules must not be treated as its own.
func NftableLbSvcOwnerID(labels map[string]string) string {
	key := NftableLbSvcOwnerKey(labels)
	if key == "" {
		return ""
	}
	return key + "/" + labels[NftableLbSvcUIDLabel]
}

// IsNftableLbSvcRecord identifies a share DNAT accounting record generated for a Service. Such
// records are written by the Service controller and never own a data-plane operation.
func IsNftableLbSvcRecord(labels map[string]string) bool {
	return labels[NftableLbSvcRecordLabel] == "true" && NftableLbSvcOwnerKey(labels) != ""
}

// GenNatGwName returns the full name of a NAT gateway StatefulSet/Deployment
func GenNatGwName(name string) string {
	return GenNatGwNameWithPrefix(VpcNatGwNamePrefix, name)
}

// GenNatGwNameWithPrefix returns the full name of a NAT gateway StatefulSet/Deployment
// with an explicit name prefix.
func GenNatGwNameWithPrefix(prefix, name string) string {
	if prefix == "" {
		prefix = VpcNatGwNameDefaultPrefix
	}
	return fmt.Sprintf("%s-%s", prefix, name)
}

// GenNatGwPodName returns the full name of the NAT gateway pod within a StatefulSet
func GenNatGwPodName(name string) string {
	return GenNatGwPodNameWithPrefix(VpcNatGwNamePrefix, name)
}

// GenNatGwHostVethAlias identifies the host-side veth for an interface of a specific Pod instance.
func GenNatGwHostVethAlias(podUID, ifName string) string {
	if podUID == "" || ifName == "" {
		return ""
	}
	return podUID + "/" + ifName
}

// GenNatGwPodNameWithPrefix returns the full name of the NAT gateway pod within a StatefulSet
// with an explicit name prefix.
func GenNatGwPodNameWithPrefix(prefix, name string) string {
	if prefix == "" {
		prefix = VpcNatGwNameDefaultPrefix
	}
	return fmt.Sprintf("%s-%s-0", prefix, name)
}

// ValidateNatGwStatefulSetNameLength validates generated NAT GW StatefulSet name length.
// This check is stricter than the plain 63-char label value limit because StatefulSet
// controller appends a hash suffix to `controller-revision-hash` label values.
func ValidateNatGwStatefulSetNameLength(prefix, gwName string) error {
	statefulSetName := GenNatGwNameWithPrefix(prefix, gwName)
	if len(statefulSetName) > NatGwStatefulSetNameMaxLength {
		return fmt.Errorf("generated NAT gateway statefulset name %q length %d exceeds max %d; choose a shorter NAT gateway name",
			statefulSetName, len(statefulSetName), NatGwStatefulSetNameMaxLength)
	}
	return nil
}

// GetNatGwExternalNetwork returns the external network attached to a NAT gateway
func GetNatGwExternalNetwork(externalNets []string) string {
	if len(externalNets) == 0 {
		return vpcExternalNet
	}
	return externalNets[0]
}

// GenNatGwLabels returns the labels to set on a NAT gateway
func GenNatGwLabels(gwName string) map[string]string {
	return map[string]string{
		"app":                  GenNatGwName(gwName),
		VpcNatGatewayLabel:     "true",
		VpcNatGatewayNameLabel: gwName,
	}
}

// GenNatGwSelectors returns the selectors of a NAT gateway
func GenNatGwSelectors(selectors []string) map[string]string {
	s := make(map[string]string, len(selectors))
	for _, v := range selectors {
		parts := strings.Split(strings.TrimSpace(v), ":")
		if len(parts) != 2 {
			continue
		}
		s[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
	}

	return s
}

// IsNatGwRoutedVethMode reports whether the annotations enable routed-veth external attachment mode.
func IsNatGwRoutedVethMode(annotations map[string]string) bool {
	return annotations[VpcNatGatewayExternalAttachmentModeAnnotation] == NatGwExternalAttachmentModeRoutedVeth
}

// NatGwDrainAnnotation is owned by the controller. Only HA routed-veth Pods with
// a matching preStop hook retain forwarding while their BGP path is withdrawn.
const NatGwDrainAnnotation = "ovn.kubernetes.io/nat-gw-planned-drain"

func IsNatGwDraining(pod *corev1.Pod) bool {
	return pod != nil && pod.Annotations[NatGwDrainAnnotation] == "true" && IsNatGwRoutedVethMode(pod.Annotations) && pod.Status.Phase == corev1.PodRunning && pod.DeletionTimestamp != nil && pod.DeletionTimestamp.After(time.Now())
}

// IsValidRoutedVethWanTable reports whether table is a valid non-reserved IPv4 routing table ID.
func IsValidRoutedVethWanTable(table int) bool {
	return table > 0 && table <= math.MaxUint32 && table != 253 && table != 254 && table != 255
}

// ParseRoutedVethWanTableFromDevice derives a routing table ID from a VLAN subinterface
// name such as "bond0.2000" -> 2000.
func ParseRoutedVethWanTableFromDevice(device string) (int, bool) {
	device = strings.TrimSpace(device)
	idx := strings.LastIndex(device, ".")
	if idx <= 0 || idx >= len(device)-1 {
		return 0, false
	}
	table, err := strconv.Atoi(device[idx+1:])
	if err != nil || !IsValidRoutedVethWanTable(table) {
		return 0, false
	}
	return table, true
}

// GetNatGwReplicas returns the desired StatefulSet replica count from gw.Spec.Replicas,
// defaulting to 1 when unset or non-positive.
func GetNatGwReplicas(gw *kubeovnv1.VpcNatGateway) int32 {
	if gw != nil && gw.Spec.Replicas > 0 {
		return gw.Spec.Replicas
	}
	return 1
}

func IsNatGwHAMode(gw *kubeovnv1.VpcNatGateway) bool {
	return GetNatGwReplicas(gw) > 1
}

func IsNatGwActiveBackup(gw *kubeovnv1.VpcNatGateway) bool {
	return IsNatGwHAMode(gw) && gw.Spec.HAMode == kubeovnv1.VpcNatGatewayHAModeActiveBackup
}

func IsNatGwConntrackSyncEnabled(gw *kubeovnv1.VpcNatGateway) bool {
	return IsNatGwHAMode(gw) && gw.Spec.ConntrackSync.Enabled
}

func GenNatGwConntrackSyncGroup(uid string) string {
	sum := sha256.Sum256([]byte(uid))
	return fmt.Sprintf("239.%d.%d.%d", sum[0]%255, sum[1], sum[2]%254+1)
}

func NatGwConntrackSyncGroup(gw *kubeovnv1.VpcNatGateway) string {
	if group := gw.Spec.ConntrackSync.MulticastGroup; group != "" {
		return group
	}
	return GenNatGwConntrackSyncGroup(string(gw.UID))
}

func NatGwConntrackSyncPort(gw *kubeovnv1.VpcNatGateway) int32 {
	if port := gw.Spec.ConntrackSync.Port; port != 0 {
		return port
	}
	return NatGwConntrackSyncDefaultPort
}

func GroupInternalCIDRsAndNextHops(internalCIDRs []string, nextHops map[string]string) (map[int][]string, map[int]map[string]string) {
	cidrsByAF := map[int][]string{4: {}, 6: {}}
	for _, cidr := range internalCIDRs {
		af := 4
		if CheckProtocol(cidr) == kubeovnv1.ProtocolIPv6 {
			af = 6
		}
		cidrsByAF[af] = append(cidrsByAF[af], cidr)
	}

	nextHopsByAF := map[int]map[string]string{4: {}, 6: {}}
	for node, ip := range nextHops {
		af := 4
		if CheckProtocol(ip) == kubeovnv1.ProtocolIPv6 {
			af = 6
		}
		nextHopsByAF[af][node] = ip
	}

	return cidrsByAF, nextHopsByAF
}

func parseMultusNetworkItem(token, defaultIface string) (map[string]any, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return nil, nil
	}
	parts := strings.Split(token, "/")
	var ns, name string
	switch len(parts) {
	case 1:
		name = strings.TrimSpace(parts[0])
	case 2:
		ns = strings.TrimSpace(parts[0])
		name = strings.TrimSpace(parts[1])
	default:
		return nil, fmt.Errorf("invalid multus network reference %q", token)
	}
	if name == "" {
		return nil, fmt.Errorf("empty network name in %q", token)
	}
	entry := map[string]any{"name": name}
	if ns != "" {
		entry["namespace"] = ns
	}
	if defaultIface != "" {
		entry["interface"] = defaultIface
	}
	return entry, nil
}

// ParseMultusNetworks parses a Multus networks annotation value (JSON array, JSON object,
// or comma-separated "<namespace>/<name>" entries) into a slice of selection maps.
func ParseMultusNetworks(raw string) ([]map[string]any, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	if trimmed == "null" {
		return nil, errors.New("multus network entry must not be null")
	}
	if strings.HasPrefix(trimmed, "[") {
		var items []map[string]any
		if err := json.Unmarshal([]byte(trimmed), &items); err != nil {
			return nil, fmt.Errorf("invalid multus networks JSON array: %w", err)
		}
		for i, item := range items {
			if item == nil {
				return nil, fmt.Errorf("multus network entry at index %d must not be null", i)
			}
		}
		return items, nil
	}
	if strings.HasPrefix(trimmed, "{") {
		var item map[string]any
		if err := json.Unmarshal([]byte(trimmed), &item); err != nil {
			return nil, fmt.Errorf("invalid multus network JSON object: %w", err)
		}
		if item == nil {
			return nil, errors.New("multus network entry must not be null")
		}
		return []map[string]any{item}, nil
	}

	parts := strings.Split(trimmed, ",")
	items := make([]map[string]any, 0, len(parts))
	for _, part := range parts {
		item, err := parseMultusNetworkItem(part, "")
		if err != nil {
			return nil, err
		}
		if item != nil {
			items = append(items, item)
		}
	}
	return items, nil
}

// BuildNatGwMultusNetworks builds a valid Multus JSON array string combining the transport
// network (forced to interface "net1" when omitted), optional additional networks, and an
// optional API access NAD.
func BuildNatGwMultusNetworks(transportNetwork, additionalNetworks, apiNadNamespace, apiNadName string) (string, error) {
	var networks []map[string]any

	if strings.TrimSpace(transportNetwork) != "" {
		items, err := ParseMultusNetworks(transportNetwork)
		if err != nil {
			return "", fmt.Errorf("parse transport network %q: %w", transportNetwork, err)
		}
		for _, item := range items {
			if iface, ok := item["interface"].(string); !ok || iface == "" {
				item["interface"] = NatGwExternalInterface
			}
			networks = append(networks, item)
		}
	}

	if strings.TrimSpace(additionalNetworks) != "" {
		items, err := ParseMultusNetworks(additionalNetworks)
		if err != nil {
			return "", fmt.Errorf("parse additional networks %q: %w", additionalNetworks, err)
		}
		networks = append(networks, items...)
	}

	if apiNadName != "" {
		apiEntry := map[string]any{"name": apiNadName}
		if apiNadNamespace != "" {
			apiEntry["namespace"] = apiNadNamespace
		}
		networks = append(networks, apiEntry)
	}

	if len(networks) == 0 {
		return "", nil
	}
	buf, err := json.Marshal(networks)
	if err != nil {
		return "", fmt.Errorf("marshal multus networks: %w", err)
	}
	return string(buf), nil
}

// NatGwPodHoldsEIPs gates host-side routes until an ActiveBackup replica is elected.
func NatGwPodHoldsEIPs(pod *corev1.Pod) bool {
	role := pod.Annotations[VpcNatGatewayActiveAnnotation]
	if pod.Annotations[VpcNatGatewayHAModeAnnotation] == string(kubeovnv1.VpcNatGatewayHAModeActiveBackup) {
		return role == "true"
	}
	return role != "false"
}

// GenNatGwPodAnnotations generates StatefulSet Pod template annotations for a NAT gateway.
// userAnnotations contains user-defined annotations from gw.Spec.Annotations. System annotations
// are set on top of it, overwriting any conflicts. additionalNetworks is optional, used when
// users specify extra NADs in gw.Annotations. routedVeth is derived from the external NAD type
// and is authoritative: any user-supplied attachment mode annotation is overwritten.
func GenNatGwPodAnnotations(routedVeth bool, userAnnotations map[string]string, gw *kubeovnv1.VpcNatGateway, externalNadNamespace, externalNadName, provider, additionalNetworks string) (map[string]string, error) {
	p := provider
	if p == "" {
		p = OvnProvider
	}

	// Create a new map to avoid modifying the input map (which may be from informer cache)
	result := make(map[string]string, len(userAnnotations)+8)
	for k, v := range userAnnotations {
		result[k] = v
	}

	delete(result, VpcNatGatewayActiveAnnotation)
	delete(result, VpcNatGatewayHAModeAnnotation)
	if IsNatGwActiveBackup(gw) {
		result[VpcNatGatewayHAModeAnnotation] = string(gw.Spec.HAMode)
	}
	if routedVeth {
		result[VpcNatGatewayExternalAttachmentModeAnnotation] = NatGwExternalAttachmentModeRoutedVeth
	} else {
		delete(result, VpcNatGatewayExternalAttachmentModeAnnotation)
	}

	if routedVeth {
		externalNet := fmt.Sprintf("%s/%s", externalNadNamespace, externalNadName)
		attachedNetworks, err := BuildNatGwMultusNetworks(externalNet, additionalNetworks, "", "")
		if err != nil {
			return nil, err
		}
		result[nadv1.NetworkAttachmentAnnot] = attachedNetworks
		result[fmt.Sprintf(DefaultRouteAnnotationTemplate, p)] = "false"
	} else {
		attachedNetworks := fmt.Sprintf("%s/%s", externalNadNamespace, externalNadName)
		if additionalNetworks != "" {
			attachedNetworks = additionalNetworks + ", " + attachedNetworks
		}
		result[nadv1.NetworkAttachmentAnnot] = attachedNetworks
	}

	// Set system annotations (overwrites any conflicting user annotations)
	result[VpcNatGatewayAnnotation] = gw.Name
	result[fmt.Sprintf(LogicalSwitchAnnotationTemplate, p)] = gw.Spec.Subnet
	if GetNatGwReplicas(gw) > 1 {
		// Keep the replica candidates in the pool; IPAM assigns one address per Pod.
		delete(result, fmt.Sprintf(IPAddressAnnotationTemplate, p))
		if ip := net.ParseIP(gw.Spec.LanIP).To4(); ip != nil {
			second := append(net.IP(nil), ip...)
			second[3]++
			result[fmt.Sprintf(IPPoolAnnotationTemplate, p)] = strings.Join([]string{ip.String(), second.String()}, ",")
		}
	} else {
		result[fmt.Sprintf(IPAddressAnnotationTemplate, p)] = gw.Spec.LanIP
	}

	// We're using a custom provider, we need to override the default network of the pod so that the
	// default VPC/Subnet of the cluster isn't accidentally injected.
	if p != OvnProvider {
		// Subdivide the provider so we can infer the namespace/name of the NetworkAttachmentDefinition
		providerSplit := strings.Split(provider, ".")
		if len(providerSplit) != 3 || providerSplit[2] != OvnProvider {
			return nil, fmt.Errorf("name of the provider must have syntax 'name.namespace.ovn', got %s", provider)
		}

		name, namespace := providerSplit[0], providerSplit[1]
		result[DefaultNetworkAnnotation] = fmt.Sprintf("%s/%s", namespace, name)
	}

	return result, nil
}

// GenNatGwBgpSpeakerContainer crafts a BGP speaker container for a VPC gateway
func GenNatGwBgpSpeakerContainer(speakerParams kubeovnv1.VpcBgpSpeaker, speakerImage, gatewayName string) (*corev1.Container, error) {
	// We need a speaker image configured in the NAT GW ConfigMap
	if speakerImage == "" {
		return nil, fmt.Errorf("%s should have bgp speaker image field if bgp enabled", VpcNatConfig)
	}

	args := []string{
		"--nat-gw-mode", // Force speaker to run in NAT GW mode, we're not announcing Pod IPs or Services, only EIPs
	}

	if speakerParams.RouterID != "" { // Override default auto-selected RouterID
		args = append(args, "--router-id="+speakerParams.RouterID)
	}

	if speakerParams.Password != "" { // Password for TCP MD5 BGP
		args = append(args, "--auth-password="+speakerParams.Password)
	}

	if speakerParams.EnableGracefulRestart { // Enable graceful restart
		args = append(args, "--graceful-restart")
	}

	if speakerParams.HoldTime != (metav1.Duration{}) { // Hold time
		args = append(args, "--holdtime="+speakerParams.HoldTime.Duration.String())
	}

	if speakerParams.ASN == 0 { // The ASN we use to speak
		return nil, errors.New("ASN not set, but must be non-zero value")
	}

	if speakerParams.RemoteASN == 0 { // The ASN we speak to
		return nil, errors.New("remote ASN not set, but must be non-zero value")
	}

	args = append(args, fmt.Sprintf("--cluster-as=%d", speakerParams.ASN))
	args = append(args, fmt.Sprintf("--neighbor-as=%d", speakerParams.RemoteASN))

	if len(speakerParams.Neighbors) == 0 {
		return nil, errors.New("no BGP neighbors specified")
	}

	var neighIPv4 []string
	var neighIPv6 []string
	for _, neighbor := range speakerParams.Neighbors {
		switch CheckProtocol(neighbor) {
		case kubeovnv1.ProtocolIPv4:
			neighIPv4 = append(neighIPv4, neighbor)
		case kubeovnv1.ProtocolIPv6:
			neighIPv6 = append(neighIPv6, neighbor)
		default:
			return nil, fmt.Errorf("unsupported protocol for peer %s", neighbor)
		}
	}

	argNeighIPv4 := strings.Join(neighIPv4, ",")
	argNeighIPv6 := strings.Join(neighIPv6, ",")
	argNeighIPv4 = "--neighbor-address=" + argNeighIPv4
	argNeighIPv6 = "--neighbor-ipv6-address=" + argNeighIPv6

	if len(neighIPv4) > 0 {
		args = append(args, argNeighIPv4)
	}

	if len(neighIPv6) > 0 {
		args = append(args, argNeighIPv6)
	}

	// Extra args to start the speaker with, for example, logging levels...
	args = append(args, speakerParams.ExtraArgs...)

	bgpSpeakerContainer := &corev1.Container{
		Name:            "vpc-nat-gw-speaker",
		Image:           speakerImage,
		Command:         []string{"/kube-ovn/kube-ovn-speaker"},
		ImagePullPolicy: corev1.PullIfNotPresent,
		Env: []corev1.EnvVar{
			{
				Name:  EnvGatewayName,
				Value: gatewayName,
			},
			{
				Name: EnvPodIP,
				ValueFrom: &corev1.EnvVarSource{
					FieldRef: &corev1.ObjectFieldSelector{
						FieldPath: "status.podIP",
					},
				},
			},
			{
				Name: EnvPodIPs,
				ValueFrom: &corev1.EnvVarSource{
					FieldRef: &corev1.ObjectFieldSelector{
						FieldPath: "status.podIPs",
					},
				},
			},
		},
		Args: args,
	}

	return bgpSpeakerContainer, nil
}

const (
	// MacvlanLinkPrefix is the prefix for macvlan sub-interfaces created for node local EIP access.
	// Format: "mac" (3 chars) + master interface name or FNV hash (up to 12 chars) = max 15 chars.
	MacvlanLinkPrefix = "mac"
)

// GenMacvlanIfaceName generates macvlan sub-interface name from master interface name.
// Format: "mac" (3 chars) + master name or FNV hash (up to 12 chars) = max 15 chars.
// Linux interface names are limited to 15 characters.
//
// For short master names (<=12 chars), appends master name directly.
// For longer names, uses FNV-1a 32-bit hash to ensure uniqueness.
//
// Examples:
//
//	master "eth0"        -> "maceth0"
//	master "bond0"       -> "macbond0"
//	master "enp0s25"     -> "macenp0s25"
//	master "very-long-interface-name" -> "mac" + hash
func GenMacvlanIfaceName(master string) (string, error) {
	if master == "" {
		return "", errors.New("master interface name is empty")
	}

	maxMasterLen := 15 - len(MacvlanLinkPrefix) // 12 chars for master part

	// If master name fits, use it directly
	if len(master) <= maxMasterLen {
		return MacvlanLinkPrefix + master, nil
	}

	// For longer names, use FNV-1a 32-bit hash (8 hex chars)
	h := fnv.New32a()
	h.Write([]byte(master))
	return fmt.Sprintf("%s%08x", MacvlanLinkPrefix, h.Sum32()), nil
}
