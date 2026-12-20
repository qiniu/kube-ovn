package v1

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

var portCRDPaths = []string{
	"../../../../charts/kube-ovn/templates/kube-ovn-crd.yaml",
	"../../../../charts/kube-ovn-v2/crds/kube-ovn-crd.yaml",
	"../../../../dist/images/install.sh",
}

func portCRDBlock(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Clean(path))
	require.NoError(t, err)
	content := string(raw)
	start := strings.Index(content, "name: ports.kubeovn.io")
	require.Positive(t, start, "%s has no ports CRD", path)
	if i := strings.LastIndex(content[:start], "apiVersion: apiextensions.k8s.io/v1"); i >= 0 {
		start = i
	}
	end := strings.Index(content[start:], "\n---")
	require.Positive(t, end, "%s: unterminated ports CRD", path)
	return content[start : start+end]
}

func TestPortCRDSchema(t *testing.T) {
	for _, path := range portCRDPaths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			block := portCRDBlock(t, path)
			require.Contains(t, block, "name: ports.kubeovn.io")
			require.Contains(t, block, "plural: ports")
			require.Contains(t, block, "kind: Port")
			require.Contains(t, block, "scope: Cluster")
			require.Contains(t, block, "subresources:\n        status: {}")
			require.Contains(t, block, "- subnet")
			require.Contains(t, block, "minLength: 1")
			require.Contains(t, block, "v4IpAddress:")
			require.Contains(t, block, "v6IpAddress:")
			require.Contains(t, block, "macAddress:")
			require.Contains(t, block, "deviceID:")
			require.Contains(t, block, "deviceOwner:")
			require.Contains(t, block, "allowedAddressPairs:")
			require.Contains(t, block, "logicalSwitchPort:")
			require.Contains(t, block, "boundPod:")
			require.Contains(t, block, "nodeName:")
			require.Contains(t, block, "observedGeneration:")
			require.Equal(t, 4, strings.Count(unquote(block), "rule: self == oldSelf"),
				"%s: subnet, v4IpAddress, v6IpAddress and macAddress must be immutable", path)
			require.Equal(t, 2, strings.Count(block, "x-kubernetes-list-type: set"),
				"%s: securityGroups and allowedAddressPairs must be set-typed", path)
		})
	}
}

func TestPortWebhookManifestIncludesPorts(t *testing.T) {
	for _, path := range []string{
		"../../../../charts/kube-ovn-v2/templates/webhook/webhook.yaml",
		"../../../../yamls/webhook.yaml",
	} {
		t.Run(filepath.Base(path), func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Clean(path))
			require.NoError(t, err)
			found := false
			for _, line := range strings.Split(string(raw), "\n") {
				if strings.TrimSpace(line) == "- ports" {
					found = true
					break
				}
			}
			require.True(t, found, "%s must register Port admission requests", path)
		})
	}
}
