package exec

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// A task that panics after its run was cancelled must not leave the worker's EVM cancelled for its next task.
func TestSpeculativeRunPanicClearsWorkerCancellation(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xce"))
	versions := state.NewVersionMap(nil)
	versions.WriteBalance(addr, state.Version{TxIndex: 1}, *uint256.NewInt(1), false)
	ibs := state.NewWithVersionMap(state.NewNoopReader(), versions)
	defer ibs.Close()
	ibs.WithTxContext(1, 2)

	w := NewWorkerContext(t.Context(), false, nil, nil, nil, chain.AllProtocolChanges, nil, nil, datadir.Dirs{}, log.New())
	defer w.Close()

	var cancelledBeforePanic bool
	w.SetExecuteOverride(func(_ *TxTask, evm *vm.EVM, ibs *state.TransactionState) *TxResult {
		_, _ = ibs.GetBalance(addr)
		cancelledBeforePanic = evm.Cancelled()
		panic("task panic after reading a dependency")
	})

	task := &TxTask{TxIndex: 2, BlockContext: &BlockContext{DeferFinalization: true, BlockState: &state.BlockState{VersionMap: versions}}}

	require.Panics(t, func() {
		w.runWithDepCancel(task, ibs)
	})
	require.Equal(t, 1, ibs.DepTxIndex())
	require.True(t, cancelledBeforePanic, "the dependency read must cancel the run")
	require.False(t, w.evm.Cancelled(), "a recovered task panic must not leave the worker's EVM cancelled")
}
