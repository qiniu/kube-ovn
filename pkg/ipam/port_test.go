package ipam

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGetStaticAddressFromPoolKeepsPortIndependentOfIPPool(t *testing.T) {
	ipam := NewIPAM()
	require.NoError(t, ipam.AddOrUpdateSubnet("s", "10.0.0.0/24", "10.0.0.1", []string{"10.0.0.1"}))
	require.NoError(t, ipam.AddOrUpdateIPPool("s", "pool", []string{"10.0.0.20"}))

	_, _, _, err := ipam.GetStaticAddressFromPool("port:pool-ip", "pool-ip", "10.0.0.20", nil, "s", "", true)
	require.ErrorIs(t, err, ErrOutOfRange)

	v4, _, mac, err := ipam.GetStaticAddressFromPool("port:default-ip", "default-ip", "10.0.0.10", nil, "s", "", true)
	require.NoError(t, err)
	require.Equal(t, "10.0.0.10", v4)
	require.NotEmpty(t, mac)

	// Existing pod/static-IP behavior still searches all configured pools.
	v4, _, _, err = ipam.GetStaticAddress("pod/any-pool", "any-pool", "10.0.0.20", nil, "s", true)
	require.NoError(t, err)
	require.Equal(t, "10.0.0.20", v4)
}

func TestListAllocationKeys(t *testing.T) {
	ipam := NewIPAM()
	require.NoError(t, ipam.AddOrUpdateSubnet("s", "10.0.0.0/24", "10.0.0.1", []string{"10.0.0.1"}))
	for _, key := range []string{"pod/one", "port:a", "port:b"} {
		_, _, _, err := ipam.GetRandomAddress(key, key, nil, "s", "", nil, true)
		require.NoError(t, err)
	}
	ipam.ReleaseAddressByPod("port:a", "s")

	require.Equal(t, []string{"port:b"}, ipam.ListAllocationKeys("port:"))
}

func TestGetStaticAddressFromPoolDualStackUsesDefaultForBothFamilies(t *testing.T) {
	ipam := NewIPAM()
	require.NoError(t, ipam.AddOrUpdateSubnet(
		"dual",
		"10.0.0.0/24,fd00::/64",
		"10.0.0.1,fd00::1",
		[]string{"10.0.0.1", "fd00::1"},
	))
	require.NoError(t, ipam.AddOrUpdateIPPool("dual", "pool", []string{"fd00::20"}))

	v4, v6, mac, err := ipam.GetStaticAddressFromPool("port:dual", "dual", "10.0.0.10", nil, "dual", "", true)
	require.NoError(t, err)
	require.Equal(t, "10.0.0.10", v4)
	require.NotEmpty(t, v6)
	require.NotEqual(t, "fd00::20", v6, "the auto-completed family must come from the default pool")
	require.NotEmpty(t, mac)
}
