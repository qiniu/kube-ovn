package port

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kubeovn/kube-ovn/pkg/ovs"
)

type fakeIPAM struct {
	events []string
	shared *[]string

	lastRandomKey      string
	lastRandomNIC      string
	lastRandomSubnet   string
	lastRandomPool     string
	lastStaticIP       string
	lastStaticPool     string
	lastReleaseKey     string
	lastReleaseNIC     string
	lastReleaseSubnet  string
	staticFromPoolUsed bool

	v4, v6, mac string
	randomErr   error
	staticErr   error
}

func (f *fakeIPAM) record(event string) {
	f.events = append(f.events, event)
	if f.shared != nil {
		*f.shared = append(*f.shared, event)
	}
}

func (f *fakeIPAM) GetRandomAddress(podName, nicName string, _ *string, subnetName, poolName string, _ []string, _ bool) (string, string, string, error) {
	f.record("allocate-random")
	f.lastRandomKey = podName
	f.lastRandomNIC = nicName
	f.lastRandomSubnet = subnetName
	f.lastRandomPool = poolName
	return f.v4, f.v6, f.mac, f.randomErr
}

func (f *fakeIPAM) GetStaticAddress(podName, nicName, ip string, _ *string, subnetName string, _ bool) (string, string, string, error) {
	f.record("allocate-static")
	f.lastRandomKey = podName
	f.lastRandomNIC = nicName
	f.lastStaticIP = ip
	f.lastRandomSubnet = subnetName
	return f.v4, f.v6, f.mac, f.staticErr
}

func (f *fakeIPAM) GetStaticAddressFromPool(podName, nicName, ip string, _ *string, subnetName, poolName string, _ bool) (string, string, string, error) {
	f.record("allocate-static-pool")
	f.staticFromPoolUsed = true
	f.lastRandomKey = podName
	f.lastRandomNIC = nicName
	f.lastStaticIP = ip
	f.lastStaticPool = poolName
	f.lastRandomSubnet = subnetName
	return f.v4, f.v6, f.mac, f.staticErr
}

func (f *fakeIPAM) ReleaseAddressByPod(podName, subnetName string) {
	f.record("release-by-key")
	f.lastReleaseKey = podName
	f.lastReleaseSubnet = subnetName
}

func (f *fakeIPAM) ReleaseAddressByNic(podName, nicName, subnetName string) {
	f.record("release-by-nic")
	f.lastReleaseKey = podName
	f.lastReleaseNIC = nicName
	f.lastReleaseSubnet = subnetName
}

type fakeLSP struct {
	events []string
	shared *[]string

	createArgs []string
	deleteName string
	enableName string

	createErr error
	deleteErr error
	enableErr error
}

func (f *fakeLSP) record(event string) {
	f.events = append(f.events, event)
	if f.shared != nil {
		*f.shared = append(*f.shared, event)
	}
}

func (f *fakeLSP) CreateLogicalSwitchPort(lsName, lspName, ip, mac, podName, namespace string, portSecurity bool, securityGroups, vips string, enableDHCP bool, _ *ovs.DHCPOptionsUUIDs, vpc string) error {
	f.record("create-lsp")
	f.createArgs = []string{lsName, lspName, ip, mac, podName, namespace, securityGroups, vips, vpc}
	if !portSecurity {
		f.createArgs = append(f.createArgs, "port-security=false")
	}
	if enableDHCP {
		f.createArgs = append(f.createArgs, "dhcp=true")
	}
	return f.createErr
}

func (f *fakeLSP) DeleteLogicalSwitchPort(lspName string) error {
	f.record("delete-lsp")
	f.deleteName = lspName
	return f.deleteErr
}

func (f *fakeLSP) EnablePortLayer2forward(lspName string) error {
	f.record("enable-l2forward")
	f.enableName = lspName
	return f.enableErr
}

func TestManagerEnsureAllocatesAndBindsPodPort(t *testing.T) {
	t.Parallel()

	ipam := &fakeIPAM{v4: "10.0.0.2", v6: "fd00::2", mac: "02:00:00:00:00:02"}
	lsp := &fakeLSP{}
	mgr := NewManager(ipam, lsp)

	alloc, err := mgr.Ensure(AllocateRequest{
		Key:           "default/pod",
		PortName:      "pod.default",
		Subnet:        "subnet",
		CheckConflict: true,
	}, BindOptions{
		PortSecurity:     true,
		SecurityGroups:   "sg1,sg2",
		AllowedAddresses: "10.0.0.9",
		EnableDHCP:       true,
		VPC:              "ovn-cluster",
		PodName:          "pod",
		Namespace:        "default",
	})
	require.NoError(t, err)
	require.Equal(t, "10.0.0.2,fd00::2", alloc.IPAddress)
	require.Equal(t, "pod.default", alloc.PortName)
	require.Equal(t, []string{
		"subnet", "pod.default", "10.0.0.2,fd00::2", "02:00:00:00:00:02", "pod", "default",
		"sg1,sg2", "10.0.0.9", "ovn-cluster", "dhcp=true",
	}, lsp.createArgs)
	require.Equal(t, "default/pod", ipam.lastRandomKey)
	require.Equal(t, "pod.default", ipam.lastRandomNIC)
	require.Equal(t, "subnet", ipam.lastRandomSubnet)
	require.Empty(t, ipam.lastRandomPool)
}

func TestManagerAllocateStaticUsesDefaultPool(t *testing.T) {
	t.Parallel()

	ipam := &fakeIPAM{v4: "10.0.0.10", mac: "02:00:00:00:00:10"}
	mgr := NewManager(ipam, &fakeLSP{})
	alloc, err := mgr.Allocate(AllocateRequest{
		Key:             "port:my-port",
		PortName:        "my-port",
		Subnet:          "subnet",
		V4IPAddress:     "10.0.0.10",
		CheckConflict:   true,
		DefaultPoolOnly: true,
	})
	require.NoError(t, err)
	require.True(t, ipam.staticFromPoolUsed)
	require.Equal(t, "10.0.0.10", ipam.lastStaticIP)
	require.Empty(t, ipam.lastStaticPool)
	require.Equal(t, "10.0.0.10", alloc.IPAddress)
	require.Equal(t, "02:00:00:00:00:10", alloc.MACAddress)
}

func TestManagerEnsureKeepsAllocationWhenBindFails(t *testing.T) {
	t.Parallel()

	ipam := &fakeIPAM{v4: "10.0.0.2", mac: "02:00:00:00:00:02"}
	lsp := &fakeLSP{createErr: errors.New("ovn unavailable")}
	mgr := NewManager(ipam, lsp)

	alloc, err := mgr.Ensure(AllocateRequest{
		Key:           "default/pod",
		PortName:      "pod.default",
		Subnet:        "subnet",
		CheckConflict: true,
	}, BindOptions{PodName: "pod", Namespace: "default"})
	require.ErrorContains(t, err, "ovn unavailable")
	require.Equal(t, "10.0.0.2", alloc.V4IPAddress)
	require.Equal(t, []string{"allocate-random"}, ipam.events)
	require.Equal(t, []string{"create-lsp"}, lsp.events)
}

func TestManagerBindMarksStandalonePort(t *testing.T) {
	t.Parallel()

	lsp := &fakeLSP{}
	mgr := NewManager(&fakeIPAM{}, lsp)
	alloc := Allocation{
		PortName:   "vm-port",
		Subnet:     "subnet",
		IPAddress:  "10.0.0.20",
		MACAddress: "02:00:00:00:00:20",
	}
	require.NoError(t, mgr.Bind(alloc, BindOptions{VPC: "ovn-cluster"}))
	require.Equal(t, "vm-port", lsp.createArgs[4], "standalone ports pass their name as the LSP owner marker")
	require.Empty(t, lsp.createArgs[5], "standalone ports must not be marked as pod-owned")
}

func TestManagerBindRejectsPartialPodIdentity(t *testing.T) {
	t.Parallel()

	lsp := &fakeLSP{}
	mgr := NewManager(&fakeIPAM{}, lsp)
	alloc := Allocation{PortName: "pod.default", Subnet: "subnet", IPAddress: "10.0.0.2", MACAddress: "02:00:00:00:00:02"}
	require.ErrorContains(t, mgr.Bind(alloc, BindOptions{PodName: "pod"}), "both pod name and namespace")
	require.ErrorContains(t, mgr.Bind(alloc, BindOptions{Namespace: "default"}), "both pod name and namespace")
	require.Empty(t, lsp.events)
}

func TestManagerBindLayer2Forward(t *testing.T) {
	t.Parallel()

	lsp := &fakeLSP{}
	mgr := NewManager(&fakeIPAM{}, lsp)
	alloc := Allocation{PortName: "pod.default", Subnet: "subnet", IPAddress: "10.0.0.2", MACAddress: "02:00:00:00:00:02"}
	require.NoError(t, mgr.Bind(alloc, BindOptions{
		PodName:       "pod",
		Namespace:     "default",
		Layer2Forward: true,
	}))
	require.Equal(t, []string{"create-lsp", "enable-l2forward"}, lsp.events)
	require.Equal(t, "pod.default", lsp.enableName)
}

func TestManagerReleaseDeletesLSPBeforeIPAM(t *testing.T) {
	t.Parallel()

	var order []string
	ipam := &fakeIPAM{shared: &order}
	lsp := &fakeLSP{shared: &order}
	mgr := NewManager(ipam, lsp)

	require.NoError(t, mgr.Release(ReleaseRequest{
		Key:          "default/pod",
		PortName:     "pod.default",
		Subnet:       "subnet",
		DeleteLSP:    true,
		ReleaseIP:    true,
		ReleaseByKey: false,
	}))
	require.Equal(t, []string{"delete-lsp", "release-by-nic"}, order)
	require.Equal(t, "pod.default", lsp.deleteName)
	require.Equal(t, "default/pod", ipam.lastReleaseKey)
	require.Equal(t, "pod.default", ipam.lastReleaseNIC)
	require.Equal(t, "subnet", ipam.lastReleaseSubnet)
}

func TestManagerReleaseKeepsIPAMWhenLSPDeletionFails(t *testing.T) {
	t.Parallel()

	ipam := &fakeIPAM{}
	lsp := &fakeLSP{deleteErr: errors.New("ovn unavailable")}
	mgr := NewManager(ipam, lsp)

	err := mgr.Release(ReleaseRequest{
		Key:       "port:vm-port",
		PortName:  "vm-port",
		Subnet:    "subnet",
		DeleteLSP: true,
		ReleaseIP: true,
	})
	require.ErrorContains(t, err, "ovn unavailable")
	require.Empty(t, ipam.events)
}

func TestManagerReleaseByKeyWithoutLSP(t *testing.T) {
	t.Parallel()

	ipam := &fakeIPAM{}
	mgr := NewManager(ipam, &fakeLSP{})
	require.NoError(t, mgr.Release(ReleaseRequest{
		Key:          "port:orphan",
		PortName:     "orphan",
		Subnet:       "subnet",
		ReleaseIP:    true,
		ReleaseByKey: true,
	}))
	require.Equal(t, []string{"release-by-key"}, ipam.events)
	require.Equal(t, "port:orphan", ipam.lastReleaseKey)
	require.Equal(t, "subnet", ipam.lastReleaseSubnet)
}

func TestManagerRejectsIncompleteRequests(t *testing.T) {
	t.Parallel()

	_, err := NewManager(nil, nil).Allocate(AllocateRequest{})
	require.Error(t, err)
	require.Error(t, NewManager(nil, nil).Bind(Allocation{}, BindOptions{}))
	require.Error(t, NewManager(nil, nil).Release(ReleaseRequest{}))
}
