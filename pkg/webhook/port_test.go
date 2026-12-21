package webhook

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	ovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
)

func createRequest(t *testing.T, obj any) admission.Request {
	t.Helper()
	raw, err := json.Marshal(obj)
	require.NoError(t, err)
	return admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: raw},
		},
	}
}

func TestValidatePortSpec(t *testing.T) {
	t.Parallel()
	subnet := &ovnv1.Subnet{
		Spec: ovnv1.SubnetSpec{
			CIDRBlock: "10.0.0.0/24,fd00::/64",
			Gateway:   "10.0.0.1,fd00::1",
		},
	}
	subnet.Name = "dual"

	valid := &ovnv1.Port{
		Spec: ovnv1.PortSpec{
			Subnet:              subnet.Name,
			V4IPAddress:         "10.0.0.10",
			V6IPAddress:         "fd00::10",
			MACAddress:          "02:00:00:00:00:10",
			AllowedAddressPairs: []string{"10.0.0.11", "fd00::11"},
		},
	}
	require.NoError(t, validatePortSpec(subnet, valid))

	for _, tc := range []struct {
		name string
		mut  func(*ovnv1.Port)
		want string
	}{
		{
			name: "invalid IPv4",
			mut:  func(p *ovnv1.Port) { p.Spec.V4IPAddress = "10.0.0.999" },
			want: "not a valid IPv4",
		},
		{
			name: "IPv4 outside subnet",
			mut:  func(p *ovnv1.Port) { p.Spec.V4IPAddress = "10.0.1.10" },
			want: "not in the range of subnet",
		},
		{
			name: "IPv4 subnet gateway",
			mut:  func(p *ovnv1.Port) { p.Spec.V4IPAddress = "10.0.0.1" },
			want: "subnet gateway",
		},
		{
			name: "IPv6 subnet gateway",
			mut:  func(p *ovnv1.Port) { p.Spec.V6IPAddress = "fd00::1" },
			want: "subnet gateway",
		},
		{
			name: "uppercase IPv6",
			mut:  func(p *ovnv1.Port) { p.Spec.V6IPAddress = "FD00::10" },
			want: "cannot contain uppercase",
		},
		{
			name: "invalid MAC",
			mut:  func(p *ovnv1.Port) { p.Spec.MACAddress = "not-a-mac" },
			want: "invalid port MAC",
		},
		{
			name: "invalid allowed address",
			mut:  func(p *ovnv1.Port) { p.Spec.AllowedAddressPairs = []string{"10.0.0.12", "bad"} },
			want: "invalid allowed address pair",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := valid.DeepCopy()
			tc.mut(p)
			require.ErrorContains(t, validatePortSpec(subnet, p), tc.want)
		})
	}
}

func TestPortUpdateHookRejectsImmutableChanges(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, ovnv1.AddToScheme(scheme))
	hook := &ValidatingHook{decoder: admission.NewDecoder(scheme)}

	oldPort := &ovnv1.Port{
		Status: ovnv1.PortStatus{IPAddress: "10.0.0.10", V4IPAddress: "10.0.0.10"},
	}
	oldPort.Name = "immutable-port"
	oldPort.Spec = ovnv1.PortSpec{Subnet: "subnet-a", V4IPAddress: "10.0.0.10"}

	t.Run("subnet is immutable", func(t *testing.T) {
		newPort := oldPort.DeepCopy()
		newPort.Spec.Subnet = "subnet-b"
		resp := hook.PortUpdateHook(context.Background(), updateRequest(t, oldPort, newPort))
		require.False(t, resp.Allowed)
		require.Contains(t, resp.Result.Message, "subnet is immutable")
	})

	t.Run("address fields are immutable after allocation", func(t *testing.T) {
		newPort := oldPort.DeepCopy()
		newPort.Spec.V4IPAddress = "10.0.0.11"
		resp := hook.PortUpdateHook(context.Background(), updateRequest(t, oldPort, newPort))
		require.False(t, resp.Allowed)
		require.Contains(t, resp.Result.Message, "address fields are immutable")
	})

	t.Run("address fields are immutable before allocation", func(t *testing.T) {
		unallocated := oldPort.DeepCopy()
		unallocated.Status = ovnv1.PortStatus{}
		newPort := unallocated.DeepCopy()
		newPort.Spec.V4IPAddress = "10.0.0.11"
		resp := hook.PortUpdateHook(context.Background(), updateRequest(t, unallocated, newPort))
		require.False(t, resp.Allowed)
		require.Contains(t, resp.Result.Message, "address fields are immutable")
	})
}

func TestPortCreateHookValidatesSubnetAndAddresses(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, ovnv1.AddToScheme(scheme))
	now := metav1.Now()
	live := &ovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{Name: "live"},
		Spec: ovnv1.SubnetSpec{
			CIDRBlock: "10.0.0.0/24,fd00::/64",
			Gateway:   "10.0.0.1,fd00::1",
		},
	}
	terminating := &ovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "terminating",
			DeletionTimestamp: &now,
			Finalizers:        []string{"test"},
		},
		Spec: live.Spec,
	}
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(live, terminating).Build()
	hook := &ValidatingHook{decoder: admission.NewDecoder(scheme), cache: &hookCache{reader: reader}}

	valid := &ovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "valid"},
		Spec: ovnv1.PortSpec{
			Subnet:              live.Name,
			V4IPAddress:         "10.0.0.10",
			V6IPAddress:         "fd00::10",
			MACAddress:          "02:00:00:00:00:10",
			PortSecurity:        true,
			AllowedAddressPairs: []string{"10.0.0.11"},
		},
	}
	resp := hook.PortCreateHook(context.Background(), createRequest(t, valid))
	require.True(t, resp.Allowed, resp.Result.Message)

	for _, tc := range []struct {
		name string
		mut  func(*ovnv1.Port)
		want string
	}{
		{
			name: "missing subnet",
			mut:  func(p *ovnv1.Port) { p.Spec.Subnet = "missing" },
			want: "not found",
		},
		{
			name: "terminating subnet",
			mut:  func(p *ovnv1.Port) { p.Spec.Subnet = terminating.Name },
			want: "being deleted",
		},
		{
			name: "subnet gateway",
			mut:  func(p *ovnv1.Port) { p.Spec.V4IPAddress = "10.0.0.1" },
			want: "subnet gateway",
		},
		{
			name: "invalid MAC",
			mut:  func(p *ovnv1.Port) { p.Spec.MACAddress = "invalid" },
			want: "invalid port MAC",
		},
		{
			name: "uppercase IPv6",
			mut:  func(p *ovnv1.Port) { p.Spec.V6IPAddress = "FD00::10" },
			want: "cannot contain uppercase",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := valid.DeepCopy()
			tc.mut(p)
			resp := hook.PortCreateHook(context.Background(), createRequest(t, p))
			require.False(t, resp.Allowed)
			require.Contains(t, resp.Result.Message, tc.want)
		})
	}
}

func TestPortUpdateHookAllowsMetadataChanges(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, ovnv1.AddToScheme(scheme))
	subnet := &ovnv1.Subnet{
		ObjectMeta: metav1.ObjectMeta{Name: "subnet-a"},
		Spec:       ovnv1.SubnetSpec{CIDRBlock: "10.0.0.0/24", Gateway: "10.0.0.1"},
	}
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(subnet).Build()
	hook := &ValidatingHook{decoder: admission.NewDecoder(scheme), cache: &hookCache{reader: reader}}
	oldPort := &ovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{Name: "metadata-port"},
		Spec:       ovnv1.PortSpec{Subnet: subnet.Name, V4IPAddress: "10.0.0.10"},
	}
	newPort := oldPort.DeepCopy()
	newPort.Finalizers = []string{"kubeovn.io/controller"}
	resp := hook.PortUpdateHook(context.Background(), updateRequest(t, oldPort, newPort))
	require.True(t, resp.Allowed, resp.Result.Message)
}

func TestPortUpdateHookAllowsFinalizerRemovalWithoutLiveSubnet(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, ovnv1.AddToScheme(scheme))
	now := metav1.Now()
	oldPort := &ovnv1.Port{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "deleting-port",
			DeletionTimestamp: &now,
			Finalizers:        []string{"kubeovn.io/controller"},
		},
		Spec: ovnv1.PortSpec{Subnet: "already-deleted-subnet"},
	}
	newPort := oldPort.DeepCopy()
	newPort.Finalizers = nil
	hook := &ValidatingHook{decoder: admission.NewDecoder(scheme)}

	resp := hook.PortUpdateHook(context.Background(), updateRequest(t, oldPort, newPort))
	require.True(t, resp.Allowed, resp.Result.Message)
}
