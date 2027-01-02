package ethapi

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// The eth_callMany flow: replay the block's transactions, apply the overrides, run the call.
func TestCR27618StateOverrideKeepsNonceOfInBlockContract(t *testing.T) {
	factory := accounts.InternAddress(common.HexToAddress("0xfac"))
	rules := &chain.Rules{ChainID: uint256.NewInt(1), IsSpuriousDragon: true, IsByzantium: true, IsBerlin: true, IsLondon: true, IsCancun: true}
	bs := state.NewBlockState(nil)
	tx := func(idx int, f func(ts *state.TransactionState)) {
		ts := state.AcquireExec(state.NewNoopReader(), bs, 1, idx)
		defer state.ReleasePooled(ts)
		f(ts)
	}
	tx(0, func(ts *state.TransactionState) { // deploy
		require.NoError(t, ts.CreateAccount(factory, true))
		require.NoError(t, ts.SetNonce(factory, 1, tracing.NonceChangeNewContract))
		require.NoError(t, ts.SetCode(factory, []byte{1}, tracing.CodeChangeContractCreation))
		require.NoError(t, FinalizeCallTx(ts, rules))
	})
	tx(1, func(ts *state.TransactionState) { // the factory deploys a child
		require.NoError(t, ts.SetNonce(factory, 2, tracing.NonceChangeContractCreator))
		require.NoError(t, FinalizeCallTx(ts, rules))
	})
	tx(2, func(ts *state.TransactionState) {
		overrides := StateOverrides{factory: Account{State: &map[common.Hash]common.Hash{}}}
		require.NoError(t, overrides.Override(ts, vm.PrecompiledContracts{}, rules))
	})
	tx(3, func(ts *state.TransactionState) {
		nonce, err := ts.GetNonce(factory)
		require.NoError(t, err)
		require.EqualValues(t, 2, nonce)
	})
}
