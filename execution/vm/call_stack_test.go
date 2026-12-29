package vm

import (
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

func TestCallStackKeepsCallerItems(t *testing.T) {
	for _, tc := range []struct {
		tops   []int
		chunks int
	}{
		{[]int{0, 0, 0}, 1},
		{[]int{7, 7, 7, 7}, 1},
		{[]int{1000, 1000, 1000, 1000, 1000, 1000}, 4},
		{[]int{stackLimit}, 1},     // the callee fills the chunk exactly
		{[]int{stackLimit, 1}, 2},  // the callee needs a new chunk
		{[]int{stackLimit - 1}, 1}, // one slot short of the end
	} {
		var f callStack
		callers := make([]Stack, len(tc.tops))
		for d, top := range tc.tops {
			f.push(&callers[d])
			for i := range top {
				callers[d].push(*uint256.NewInt(uint64(d<<16 | i)))
			}
		}
		var callee Stack
		f.push(&callee)
		for range stackLimit {
			callee.push(*uint256.NewInt(0xdead))
		}
		require.Len(t, f.chunks, tc.chunks, "tops %v", tc.tops)
		require.False(t, f.pop())
		require.Nil(t, callee.data)
		for d, top := range tc.tops {
			for i := range top {
				require.Equal(t, uint64(d<<16|i), callers[d].data[i].Uint64(), "tops %v, frame %d", tc.tops, d)
			}
		}
		for range len(callers) - 1 {
			require.False(t, f.pop())
		}
		require.True(t, f.pop())
		for _, s := range f.spans[:cap(f.spans)] {
			require.Nil(t, s.stack, "a finished frame is not kept alive")
		}
	}
}

// A held handle keeps its canon table entry alive, so a pooled frame stack must not keep one after the transaction.
func TestPooledFramesHoldNoHandles(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	a := accounts.InternAddress(common.HexToAddress("0xc0ffee01"))
	b := accounts.InternAddress(common.HexToAddress("0xc0ffee02"))
	call := []byte{byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH1), 0, byte(PUSH4), 0xc0, 0xff, 0xee, 2, byte(GAS), byte(CALL), byte(STOP)}
	for addr, code := range map[accounts.Address][]byte{a: call, b: {byte(STOP)}} {
		require.NoError(t, ts.CreateAccount(addr, true))
		require.NoError(t, ts.SetCode(addr, code, tracing.CodeChangeUnspecified))
	}
	var fs *callStack
	var evm *EVM
	hooks := &tracing.Hooks{OnEnter: func(d int, _ byte, _, _ accounts.Address, _ bool, _ []byte, _ uint64, _ uint256.Int, _ []byte) {
		if d == 1 {
			fs = evm.callStack
		}
	}}
	blockCtx := evmtypes.BlockContext{
		CanTransfer: func(evmtypes.TransactionState, accounts.Address, uint256.Int) (bool, error) { return true, nil },
		Transfer: func(evmtypes.TransactionState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
			return nil
		},
	}
	evm = NewEVM(blockCtx, evmtypes.TxContext{}, ts, chain.TestChainOsakaConfig, Config{Tracer: hooks})
	_, _, _, err := evm.Call(accounts.ZeroAddress, a, nil, mdgas.MdGas{Execution: 1_000_000}, uint256.Int{}, false)
	require.NoError(t, err)
	require.NotNil(t, fs)
	require.Empty(t, fs.frames)
	for _, f := range fs.frames[:2] { // the outer call and the nested one
		require.True(t, f.caller.IsNil(), "caller handle kept")
		require.True(t, f.addr.IsNil(), "callee handle kept")
	}
}

func TestCalleeStartsWithoutReturnData(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	returner := accounts.InternAddress(common.HexToAddress("0x1001"))
	probe := accounts.InternAddress(common.HexToAddress("0x1002"))
	code := []byte{
		byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH2), 0x10, 0x01, byte(GAS), byte(CALL), byte(POP),
		byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH2), 0x10, 0x02, byte(GAS), byte(CALL), byte(POP),
	}
	require.NoError(t, ts.SetCode(caller, code, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(returner, []byte{byte(PUSH1), 32, byte(PUSH0), byte(RETURN)}, tracing.CodeChangeUnspecified))
	// slot 0 = RETURNDATASIZE + 1
	require.NoError(t, ts.SetCode(probe, []byte{byte(RETURNDATASIZE), byte(PUSH1), 1, byte(ADD), byte(PUSH0), byte(SSTORE)}, tracing.CodeChangeUnspecified))
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	_, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 200_000, State: 1 << 20}, uint256.Int{}, false)
	require.NoError(t, err)
	v, err := ts.GetState(probe, accounts.InternKey(common.Hash{}))
	require.NoError(t, err)
	require.Equal(t, uint64(1), v.Uint64())
}

func TestRestoreStateRevertsCalleeWrites(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	writer := accounts.InternAddress(common.HexToAddress("0x1001"))
	call := []byte{byte(PUSH1), 32, byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH0), byte(PUSH2), 0x10, 0x01, byte(PUSH3), 0x01, 0x00, 0x00, byte(CALL)}
	// calls the writer twice and returns what the second call returned, then the results of both calls
	code := slices.Concat(call, call, []byte{
		byte(PUSH1), 32, byte(MSTORE), byte(PUSH1), 64, byte(MSTORE),
		byte(PUSH1), 96, byte(PUSH0), byte(RETURN),
	})
	require.NoError(t, ts.SetCode(caller, code, tracing.CodeChangeUnspecified))
	// returns slot 0 and increments it
	require.NoError(t, ts.SetCode(writer, []byte{
		byte(PUSH0), byte(SLOAD), byte(DUP1), byte(PUSH0), byte(MSTORE), byte(PUSH1), 1, byte(ADD), byte(PUSH0), byte(SSTORE),
		byte(PUSH1), 32, byte(PUSH0), byte(RETURN),
	}, tracing.CodeChangeUnspecified))
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{RestoreState: true})
	ret, _, _, err := evm.Call(accounts.ZeroAddress, caller, nil, mdgas.MdGas{Execution: 200_000, State: 1 << 20}, uint256.Int{}, false)
	require.NoError(t, err)
	require.Equal(t, slices.Concat(make([]byte, 32), common.LeftPadBytes([]byte{1}, 32), common.LeftPadBytes([]byte{1}, 32)), ret)
}
