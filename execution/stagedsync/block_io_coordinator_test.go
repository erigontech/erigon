package stagedsync

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/shards"
)

// A block's pooled log copies go back to the pool only when no receipt cache kept its receipts.
func TestAppliedRecyclesLogsOnlyWhenReceiptsAreNotRetained(t *testing.T) {
	for _, retained := range []bool{false, true} {
		t.Run(fmt.Sprintf("retained=%t", retained), func(t *testing.T) {
			logs, buf := types.Logs{{Topics: []common.Hash{{1}}, Data: []byte{2}}}.CopyPooled()
			res := &execResult{TxResult: &exec.TxResult{Logs: logs, LogsBuf: buf}}
			c := newIOCoordinator()
			c.handOff(1, []taskSlot{{finalized: res}}, nil)

			c.applied(1, retained)
			_, next := types.Logs{{Topics: []common.Hash{{3}}, Data: []byte{4}}}.CopyPooled()
			defer types.RecycleLogs(next)

			if !retained {
				require.Nil(t, res.LogsBuf)
				return
			}
			require.Same(t, buf, res.LogsBuf)
			require.Equal(t, common.Hash{1}, logs[0].Topics[0])
			require.Equal(t, []byte{2}, []byte(logs[0].Data))
		})
	}
}

func TestRetainsReceipts(t *testing.T) {
	complete := &blockResult{BlockNum: 1, receiptsComplete: true, Header: &types.Header{}}
	cache := &shards.Notifications{Events: shards.NewEvents(), RecentReceipts: shards.NewRecentReceipts(1)}
	subscribed := &shards.Notifications{Events: shards.NewEvents(), RecentReceipts: shards.NewRecentReceipts(1)}
	subscribed.Events.EmptyReceiptSubscription(false)
	for _, tc := range []struct {
		name         string
		r            *blockResult
		n            *shards.Notifications
		initialCycle bool
		want         bool
	}{
		{"tip", complete, cache, false, true},
		{"initial cycle without subscribers", complete, cache, true, false},
		{"initial cycle with a subscriber", complete, subscribed, true, true},
		{"no receipt cache", complete, &shards.Notifications{Events: shards.NewEvents()}, false, false},
		{"no notifications", complete, nil, false, false},
		{"partial receipts", &blockResult{BlockNum: 1, Header: &types.Header{}}, cache, false, false},
		{"genesis", &blockResult{receiptsComplete: true, Header: &types.Header{}}, cache, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, retainsReceipts(tc.r, tc.n, tc.initialCycle))
		})
	}
}
