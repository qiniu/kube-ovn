package main

import (
	"testing"

	"github.com/stretchr/testify/require"

	kubeovnv1 "github.com/kubeovn/kube-ovn/pkg/apis/kubeovn/v1"
	"github.com/kubeovn/kube-ovn/pkg/request"
)

func TestNetConfReadsPortFromCNIArgs(t *testing.T) {
	conf, _, err := loadNetConf([]byte(`{"cniVersion":"0.3.1","type":"kube-ovn","server_socket":"/tmp/kube-ovn.sock","args":{"cni":{"kube-ovn-port":"port-a"}}}`))
	require.NoError(t, err)
	require.Equal(t, "port-a", conf.Args["cni"]["kube-ovn-port"])
}

func TestInterfaceOnlyCNIResult(t *testing.T) {
	result := generateCNIResult(&request.CniResponse{Protocol: kubeovnv1.ProtocolDual, CIDR: "192.0.2.0/24,2001:db8::/64", PodNicName: "net1", MacAddress: "02:00:00:aa:bb:cc"}, "/pod-netns")
	require.Len(t, result.Interfaces, 1)
	require.Equal(t, "net1", result.Interfaces[0].Name)
	require.Equal(t, "02:00:00:aa:bb:cc", result.Interfaces[0].Mac)
	require.Empty(t, result.IPs)
	require.Empty(t, result.Routes)
}
