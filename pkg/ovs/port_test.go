package ovs

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kubeovn/kube-ovn/pkg/util"
)

func TestBuildLogicalSwitchPortMarksStandalonePort(t *testing.T) {
	t.Parallel()

	standalone := buildLogicalSwitchPort(
		"vm-port", "subnet", "10.0.0.2", "02:00:00:00:00:02",
		"vm-port", "", false, "", "", false, nil, "ovn-cluster",
	)
	require.Equal(t, "vm-port", standalone.ExternalIDs[PortKey])
	require.NotContains(t, standalone.ExternalIDs["pod"], "vm-port")
	require.Empty(t, standalone.ExternalIDs["pod"])

	pod := buildLogicalSwitchPort(
		"pod.default", "subnet", "10.0.0.3", "02:00:00:00:00:03",
		"pod", "default", false, "", "", false, nil, "ovn-cluster",
	)
	require.Equal(t, "default/pod", pod.ExternalIDs["pod"])
	require.Empty(t, pod.ExternalIDs[PortKey])

	// Some legacy VIPs may carry an empty namespace while their LSP name is
	// the pod-formatted VIP port name. Only the one-to-one standalone Port
	// marker (port name == LSP name) belongs to the Port CR lifecycle.
	vip := buildLogicalSwitchPort(
		"lb-vip.", "subnet", "10.0.0.4", "02:00:00:00:00:04",
		"lb-vip", "", false, "", "", false, nil, "ovn-cluster",
	)
	require.Empty(t, vip.ExternalIDs[PortKey])
}

func TestPodLSPNameRedirectsToSelectedPort(t *testing.T) {
	t.Parallel()
	require.Equal(t, "pod.default", PodLSPName("pod", "default", util.OvnProvider, nil))
	require.Equal(t, "pod.default.ns.ovn", PodLSPName("pod", "default", "ns.ovn", nil))

	annotations := map[string]string{
		util.PortAnnotation: "selected-port",
	}
	require.Equal(t, "pod.default", PodLSPName("pod", "default", util.OvnProvider, annotations))
	require.False(t, PodUsesPort(annotations, util.OvnProvider))
	require.True(t, PodHasPortReference(annotations))

	annotations[fmt.Sprintf(util.LSPNameAnnotationTemplate, util.OvnProvider)] = "resolved-port"
	require.Equal(t, "resolved-port", PodLSPName("pod", "default", util.OvnProvider, annotations))
	require.True(t, PodUsesPort(annotations, util.OvnProvider))
	annotations[fmt.Sprintf(util.LSPNameAnnotationTemplate, "mac1.default")] = ""
	require.True(t, PodUsesPort(annotations, "mac1.default"))
}
