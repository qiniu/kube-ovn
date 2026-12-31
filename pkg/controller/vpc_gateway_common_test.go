package controller

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	set "k8s.io/apimachinery/pkg/util/sets"

	mockovs "github.com/kubeovn/kube-ovn/mocks/pkg/ovs"
	"github.com/kubeovn/kube-ovn/pkg/ovsdb/ovnnb"
)

func TestReconcileGatewayBFDUpdatesExistingTimers(t *testing.T) {
	for _, tc := range []struct {
		name         string
		minRx, minTx *int
		detectMult   *int
	}{
		{"min_rx", new(100), new(700), new(5)},
		{"min_tx", new(300), new(100), new(5)},
		{"detect_mult", new(300), new(700), new(3)},
		{"unset timers", nil, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := ovnnb.BFD{
				UUID: "bfd-1", LogicalPort: "bfd@vpc", DstIP: "10.0.0.2",
				MinRx: tc.minRx, MinTx: tc.minTx, DetectMult: tc.detectMult,
			}
			externalIDs := map[string]string{"vpc-nat-gateway": "gw"}
			client := mockovs.NewMockBFD(gomock.NewController(t))
			client.EXPECT().FindBFD(externalIDs).DoAndReturn(func(map[string]string) ([]ovnnb.BFD, error) {
				return []ovnnb.BFD{row}, nil
			}).Times(2)
			client.EXPECT().UpdateBFD(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(updated *ovnnb.BFD, fields ...any) error {
					require.Equal(t, row.UUID, updated.UUID)
					require.Same(t, &updated.MinRx, fields[0])
					require.Same(t, &updated.MinTx, fields[1])
					require.Same(t, &updated.DetectMult, fields[2])
					require.Equal(t, new(300), updated.MinRx)
					require.Equal(t, new(700), updated.MinTx)
					require.Equal(t, new(5), updated.DetectMult)
					row = *updated
					return nil
				})

			for range 2 {
				ids, byIP, stale, err := reconcileGatewayBFD(client, "10.0.0.1", row.LogicalPort,
					set.New(row.DstIP), 300, 700, 5, externalIDs)
				require.NoError(t, err)
				require.Equal(t, set.New(row.UUID), ids)
				require.Equal(t, map[string]string{row.DstIP: row.UUID}, byIP)
				require.Empty(t, stale)
			}
		})
	}
}
