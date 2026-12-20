// Package port provides the abstraction between IP allocation and OVN logical
// switch port programming. Pod network allocation and the Port CRD controller
// both use the same Manager so address ownership and data-plane lifecycle have
// one implementation.
package port

import (
	"errors"
	"fmt"
	"strings"

	"github.com/kubeovn/kube-ovn/pkg/ovs"
	"github.com/kubeovn/kube-ovn/pkg/util"
)

// IPAM is the address allocation surface used by a port.
type IPAM interface {
	GetRandomAddress(podName, nicName string, mac *string, subnetName, poolName string, skippedAddrs []string, checkConflict bool) (string, string, string, error)
	GetStaticAddress(podName, nicName, ip string, mac *string, subnetName string, checkConflict bool) (string, string, string, error)
	GetStaticAddressFromPool(podName, nicName, ip string, mac *string, subnetName, poolName string, checkConflict bool) (string, string, string, error)
	ReleaseAddressByPod(podName, subnetName string)
	ReleaseAddressByNic(podName, nicName, subnetName string)
}

// LogicalSwitchPort is the OVN data-plane surface used by a port.
type LogicalSwitchPort interface {
	CreateLogicalSwitchPort(lsName, lspName, ip, mac, podName, namespace string, portSecurity bool, securityGroups, vips string, enableDHCP bool, dhcpOptions *ovs.DHCPOptionsUUIDs, vpc string) error
	DeleteLogicalSwitchPort(lspName string) error
	EnablePortLayer2forward(lspName string) error
}

// Manager coordinates IPAM allocation and logical switch port programming.
// It keeps no mutable state; all recovery information lives in the caller's
// Port record or in IPAM itself.
type Manager struct {
	ipam IPAM
	lsp  LogicalSwitchPort
}

// NewManager creates a port manager over the supplied IPAM and OVN clients.
func NewManager(ipam IPAM, lsp LogicalSwitchPort) *Manager {
	return &Manager{ipam: ipam, lsp: lsp}
}

// AllocateRequest describes one port's address request.
type AllocateRequest struct {
	// Key is the IPAM ownership key. Pod ports use namespace/pod and standalone
	// Port CRs use port:<name>.
	Key string
	// PortName is the logical switch port name and IPAM NIC identity.
	PortName string
	Subnet   string
	// Pool is only used by callers that explicitly select an IPPool. Port CRs
	// leave it empty and DefaultPoolOnly true so they stay independent of IPPool.
	Pool string

	V4IPAddress string
	V6IPAddress string
	// MACAddress is passed through to IPAM. Nil asks IPAM to generate or reuse a
	// MAC; an empty string disables MAC allocation for non-OVN networks.
	MACAddress       *string
	SkippedAddresses []string
	CheckConflict    bool
	// DefaultPoolOnly rejects static addresses carved into an IPPool.
	DefaultPoolOnly bool
}

// Allocation is the address state owned by a port.
type Allocation struct {
	Key         string
	PortName    string
	Subnet      string
	V4IPAddress string
	V6IPAddress string
	IPAddress   string
	MACAddress  string
}

// BindOptions describes the OVN logical switch port configuration.
type BindOptions struct {
	PortSecurity     bool
	SecurityGroups   string
	AllowedAddresses string
	EnableDHCP       bool
	DHCPOptions      *ovs.DHCPOptionsUUIDs
	VPC              string
	Layer2Forward    bool

	// PodName and Namespace identify pod-owned ports. When both are empty the
	// manager marks the LSP as a standalone Port CR LSP.
	PodName   string
	Namespace string
}

// ReleaseRequest describes cleanup for one port.
type ReleaseRequest struct {
	Key       string
	PortName  string
	Subnet    string
	DeleteLSP bool
	ReleaseIP bool
	// ReleaseByKey releases every NIC owned by Key in Subnet instead of only
	// PortName. Standalone Port CR keys are unique to one port, so either mode
	// releases the same allocation; ReleaseByKey also handles a missing LSP.
	ReleaseByKey bool
}

// Allocate allocates or restores the port's addresses through IPAM.
func (m *Manager) Allocate(req AllocateRequest) (Allocation, error) {
	if m == nil || m.ipam == nil {
		return Allocation{}, errors.New("port IPAM is not configured")
	}
	if req.Key == "" || req.PortName == "" || req.Subnet == "" {
		return Allocation{}, errors.New("port allocation requires key, port name, and subnet")
	}

	var v4, v6, mac string
	var err error
	requested := make([]string, 0, 2)
	if req.V4IPAddress != "" {
		requested = append(requested, req.V4IPAddress)
	}
	if req.V6IPAddress != "" {
		requested = append(requested, req.V6IPAddress)
	}
	switch {
	case len(requested) == 0:
		v4, v6, mac, err = m.ipam.GetRandomAddress(req.Key, req.PortName, req.MACAddress, req.Subnet, req.Pool, req.SkippedAddresses, req.CheckConflict)
	case req.DefaultPoolOnly:
		v4, v6, mac, err = m.ipam.GetStaticAddressFromPool(req.Key, req.PortName, strings.Join(requested, ","), req.MACAddress, req.Subnet, req.Pool, req.CheckConflict)
	default:
		v4, v6, mac, err = m.ipam.GetStaticAddress(req.Key, req.PortName, strings.Join(requested, ","), req.MACAddress, req.Subnet, req.CheckConflict)
	}
	if err != nil {
		return Allocation{}, err
	}

	return Allocation{
		Key:         req.Key,
		PortName:    req.PortName,
		Subnet:      req.Subnet,
		V4IPAddress: v4,
		V6IPAddress: v6,
		IPAddress:   util.GetStringIP(v4, v6),
		MACAddress:  mac,
	}, nil
}

// Bind creates or updates the OVN logical switch port for an allocation.
func (m *Manager) Bind(alloc Allocation, opts BindOptions) error {
	if m == nil || m.lsp == nil {
		return errors.New("port data plane is not configured")
	}
	if alloc.PortName == "" || alloc.Subnet == "" {
		return errors.New("port binding requires port name and subnet")
	}
	if (opts.PodName == "") != (opts.Namespace == "") {
		return errors.New("port binding requires both pod name and namespace, or neither")
	}

	ownerName, ownerNamespace := opts.PodName, opts.Namespace
	if ownerName == "" && ownerNamespace == "" {
		// CreateLogicalSwitchPort uses a non-empty podName with an empty
		// namespace to mark a standalone Port CR LSP (ExternalIDs["port"]).
		ownerName = alloc.PortName
	}
	if err := m.lsp.CreateLogicalSwitchPort(
		alloc.Subnet,
		alloc.PortName,
		alloc.IPAddress,
		alloc.MACAddress,
		ownerName,
		ownerNamespace,
		opts.PortSecurity,
		opts.SecurityGroups,
		opts.AllowedAddresses,
		opts.EnableDHCP,
		opts.DHCPOptions,
		opts.VPC,
	); err != nil {
		return fmt.Errorf("bind logical switch port %s: %w", alloc.PortName, err)
	}
	if opts.Layer2Forward {
		if err := m.lsp.EnablePortLayer2forward(alloc.PortName); err != nil {
			return fmt.Errorf("enable layer2 forward for port %s: %w", alloc.PortName, err)
		}
	}
	return nil
}

// Ensure allocates addresses and binds the logical switch port. If binding
// fails, the allocation is kept so the retry reuses the same address and MAC.
func (m *Manager) Ensure(req AllocateRequest, opts BindOptions) (Allocation, error) {
	alloc, err := m.Allocate(req)
	if err != nil {
		return Allocation{}, err
	}
	if err := m.Bind(alloc, opts); err != nil {
		return alloc, err
	}
	return alloc, nil
}

// Release removes the data-plane port before releasing its addresses. If LSP
// deletion fails, IPAM ownership is retained so the caller can retry safely.
func (m *Manager) Release(req ReleaseRequest) error {
	if req.PortName == "" {
		return errors.New("port release requires a port name")
	}
	if req.DeleteLSP {
		if m == nil || m.lsp == nil {
			return errors.New("port data plane is not configured")
		}
		if err := m.lsp.DeleteLogicalSwitchPort(req.PortName); err != nil {
			return fmt.Errorf("delete logical switch port %s: %w", req.PortName, err)
		}
	}
	if req.ReleaseIP {
		if m == nil || m.ipam == nil {
			return errors.New("port IPAM is not configured")
		}
		if req.ReleaseByKey {
			m.ipam.ReleaseAddressByPod(req.Key, req.Subnet)
		} else {
			m.ipam.ReleaseAddressByNic(req.Key, req.PortName, req.Subnet)
		}
	}
	return nil
}
