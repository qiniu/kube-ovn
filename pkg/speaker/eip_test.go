package speaker

import (
	"testing"

	"github.com/stretchr/testify/require"
	set "k8s.io/apimachinery/pkg/util/sets"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
)

func TestFilterHeldEIPs(t *testing.T) {
	held := &kubeovnv1.IptablesEIP{Spec: kubeovnv1.IptablesEIPSpec{V4ip: "192.0.2.10"}}
	notHeld := &kubeovnv1.IptablesEIP{Spec: kubeovnv1.IptablesEIPSpec{V4ip: "192.0.2.11"}}
	v6Only := &kubeovnv1.IptablesEIP{Spec: kubeovnv1.IptablesEIPSpec{V6ip: "2001:db8::11"}}
	eips := []*kubeovnv1.IptablesEIP{held, notHeld, v6Only}

	require.Equal(t, []*kubeovnv1.IptablesEIP{held}, filterHeldEIPs(eips, set.New("192.0.2.10")),
		"an EIP without IPv4 is held by no replica")
	require.Len(t, eips, 3, "the input is left untouched")
}
