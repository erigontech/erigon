package stagedsync

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/types"
)

// A block's pooled log copies go back to the pool only when no receipt cache kept its receipts.
func TestAppliedRecyclesLogsOnlyWhenReceiptsAreNotRetained(t *testing.T) {
	for _, recycle := range []bool{false, true} {
		t.Run(fmt.Sprintf("recycle=%t", recycle), func(t *testing.T) {
			logs, buf := types.Logs{{Topics: []common.Hash{{1}}, Data: []byte{2}}}.CopyPooled()
			res := &execResult{TxResult: &exec.TxResult{Logs: logs, LogsBuf: buf}}
			c := newIOCoordinator()
			c.handOff(1, []taskSlot{{finalized: res}}, nil)

			c.applied(1, recycle)

			if recycle {
				require.Nil(t, res.LogsBuf)
				return
			}
			require.Same(t, buf, res.LogsBuf)
			require.Equal(t, common.Hash{1}, logs[0].Topics[0])
			require.Equal(t, []byte{2}, []byte(logs[0].Data))
		})
	}
}
