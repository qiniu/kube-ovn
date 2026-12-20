package ovs

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBuildLogicalSwitchPortMarksStandalonePort(t *testing.T) {
	t.Parallel()

	standalone := buildLogicalSwitchPort(
		"vm-port", "subnet", "10.0.0.2", "02:00:00:00:00:02",
		"vm-port", "", false, "", "", false, nil, "ovn-cluster",
	)
	require.Equal(t, "vm-port", standalone.ExternalIDs[PortKey])
	require.NotContains(t, standalone.ExternalIDs["pod"], "vm-port")

	pod := buildLogicalSwitchPort(
		"pod.default", "subnet", "10.0.0.3", "02:00:00:00:00:03",
		"pod", "default", false, "", "", false, nil, "ovn-cluster",
	)
	require.Equal(t, "default/pod", pod.ExternalIDs["pod"])
	require.Empty(t, pod.ExternalIDs[PortKey])
}
