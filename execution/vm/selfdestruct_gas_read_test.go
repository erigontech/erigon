package vm

import (
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

func runSelfdestructGasFn(t *testing.T, gasFn gasFunc) *state.TransactionState {
	t.Helper()
	self := accounts.InternAddress(common.HexToAddress("0x3333333333333333333333333333333333333333"))
	beneficiary := accounts.InternAddress(common.HexToAddress("0x4444444444444444444444444444444444444444"))
	ts := state.NewWithVersionMap(state.NewNoopReader(), state.NewVersionMap(nil))
	t.Cleanup(ts.Close)
	ts.WithTxContext(1, 5)
	ts.SetVersion(0)
	require.NoError(t, ts.AddBalance(self, *uint256.NewInt(1000), 0))
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.TestChainOsakaConfig, Config{})
	scope := withTestStack(&CallContext{Contract: *NewContract(self, self, uint256.Int{})})
	scope.cacheGen++
	benVal := beneficiary.Value()
	scope.Stack.push(new(uint256.Int).SetBytes(benVal[:]))
	_, err := gasFn(evm, scope, mdgas.MdGas{Execution: 1_000_000}, 0)
	require.NoError(t, err)
	return ts
}

// A recorded SelfDestructPath read races the destroyer's flush under parallel
// execution, so the refund probe must not run when the refund cannot apply.
func TestGasSelfdestructNoRefunds_RecordsNoSelfDestructRead(t *testing.T) {
	t.Parallel()
	ts := runSelfdestructGasFn(t, gasSelfdestructEIP3529)
	self := accounts.InternAddress(common.HexToAddress("0x3333333333333333333333333333333333333333"))
	reads := ts.Reads()
	_, tracked := reads.GetSelfDestruct(self)
	require.False(t, tracked)
	require.Zero(t, ts.GetRefund())
}

func TestGasSelfdestructWithRefunds_StillRefundsAndRecordsRead(t *testing.T) {
	t.Parallel()
	ts := runSelfdestructGasFn(t, gasSelfdestructEIP2929)
	self := accounts.InternAddress(common.HexToAddress("0x3333333333333333333333333333333333333333"))
	reads := ts.Reads()
	_, tracked := reads.GetSelfDestruct(self)
	require.True(t, tracked)
	require.Equal(t, params.SelfdestructRefundGas, ts.GetRefund())
}

// A zero-value CALL prices the target without reading its emptiness, so gas
// records no read of it; the target is still a BAL access either way.
func TestStatefulGasCallReadsEmptinessOnlyWithValue(t *testing.T) {
	t.Parallel()
	target := accounts.InternAddress(common.HexToAddress("0x5555555555555555555555555555555555555555"))
	for _, transfersValue := range []bool{false, true} {
		ts := state.NewWithVersionMap(state.NewNoopReader(), state.NewVersionMap(nil))
		t.Cleanup(ts.Close)
		ts.WithTxContext(1, 5)
		ts.StartAccessRecording(true)
		evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, chain.TestChainOsakaConfig, Config{})
		scope := withTestStack(&CallContext{})
		targetVal := target.Value()
		scope.Stack.push(new(uint256.Int).SetBytes(targetVal[:]))
		scope.Stack.push(new(uint256.Int))
		_, err := statefulGasCall(evm, scope, mdgas.MdGasCost{}, mdgas.MdGas{Execution: 1_000_000}, transfersValue)
		require.NoError(t, err)

		reads := ts.Reads()
		_, read := reads.GetAccountValues(target)
		require.Equal(t, transfersValue, read, "transfersValue=%v", transfersValue)

		b := state.NewBlockAccessListBuilder()
		b.AddAt(ts.Version().TxIndex, *ts.Reads(), ts.Writes())
		require.True(t, slices.ContainsFunc(b.Build(), func(a types.AccountChanges) bool { return a.Address == target.Value() }),
			"transfersValue=%v: the target must stay a BAL access", transfersValue)
	}
}
