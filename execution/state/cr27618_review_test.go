package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestCR27618RecreateIncarnation(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xc5"))
	rules := finalizedWritesRules()
	vm := NewVersionMap(nil)
	run := func(i int, f func(ts *TransactionState)) {
		ts := NewWithVersionMap(&NoopReader{}, vm)
		defer ts.Close()
		ts.WithTxContext(1, i)
		ts.SetVersion(0)
		f(ts)
		ts.EndTransaction()
		vm.FlushWrites(finalizedWrites(t, ts, rules), true)
	}
	create := func(ts *TransactionState) {
		require.NoError(t, ts.CreateAccount(addr, true))
		require.NoError(t, ts.SetNonce(addr, 1, tracing.NonceChangeUnspecified))
	}
	run(0, create)
	run(1, func(ts *TransactionState) { _, err := ts.Selfdestruct(addr, false); require.NoError(t, err) })
	run(2, create)
	run(3, func(ts *TransactionState) {
		inc, err := ts.GetIncarnation(addr)
		require.NoError(t, err)
		require.Equal(t, uint64(1), inc)
	})
}

func TestCR27618InFlightCreateIsADependency(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xc1"))
	vm := NewVersionMap(nil)
	vm.WriteCreateContract(addr, Version{TxIndex: 1}, true, false)
	_, sd, _ := vm.ReadSelfDestruct(addr, 2)
	_, res, ok := vm.ReadCreateContract(addr, 2)
	require.True(t, ok)
	require.Equal(t, MVReadResultDependency, sd.Status(), "control: ReadSelfDestruct on the same cell")
	require.Equal(t, MVReadResultDependency, res.Status())
}

func TestCR27618CreateMissHasUnknownVersion(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xc2"))
	vm := NewVersionMap(nil)
	_, res, ok := vm.ReadCreateContract(addr, 2)
	require.False(t, ok)
	require.Equal(t, UnknownDep, res.DepIdx())
}
