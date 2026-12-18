package state

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func flushBalance(vm *VersionMap, addr accounts.Address, txIndex int, v uint64) {
	vm.FlushWrites(newWriteSet(&VersionedWrite[uint256.Int]{
		WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Key: accounts.NilKey, Version: Version{TxIndex: txIndex}},
		Val:         *uint256.NewInt(v),
	}), true)
}

// A run stops once a lower tx overwrites a value it has already read: the run can no longer validate.
func TestOverwrittenReadCancelsTheRun(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xcb"))
	vm := NewVersionMap(nil)
	vm.InitStamps(3)
	flushBalance(vm, addr, 0, 1)
	ts := NewWithVersionMap(NewNoopReader(), vm)
	defer ts.Close()
	ts.WithTxContext(1, 2)
	var cancels int
	ts.SetCancel(func() { cancels++ })

	_, err := ts.GetBalance(addr)
	require.NoError(t, err)
	flushBalance(vm, addr, 1, 2)
	for i := range staleCheckAfter {
		_, err = ts.GetBalance(accounts.InternAddress(common.BytesToAddress([]byte{0xee, byte(i >> 8), byte(i)})))
		require.NoError(t, err)
	}
	require.Equal(t, 1, ts.DepTxIndex(), "the run names the tx that overwrote its read")
	require.Equal(t, 1, cancels)
}

// A run whose reads stay current is not stopped while lower txs write other values.
func TestCurrentReadsKeepTheRun(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xcc"))
	vm := NewVersionMap(nil)
	vm.InitStamps(3)
	flushBalance(vm, addr, 0, 1)
	ts := NewWithVersionMap(NewNoopReader(), vm)
	defer ts.Close()
	ts.WithTxContext(1, 2)
	var cancels int
	ts.SetCancel(func() { cancels++ })

	_, err := ts.GetBalance(addr)
	require.NoError(t, err)
	flushBalance(vm, accounts.InternAddress(common.HexToAddress("0xdd")), 1, 2)
	for i := range 2 * staleCheckAfter {
		_, err = ts.GetBalance(accounts.InternAddress(common.BytesToAddress([]byte{0xee, byte(i >> 8), byte(i)})))
		require.NoError(t, err)
	}
	require.False(t, ts.HadInvalidRead())
	require.Zero(t, cancels)
}

// A short run is not checked: the check costs more than a short doomed run.
func TestShortRunIsNotChecked(t *testing.T) {
	addr := accounts.InternAddress(common.HexToAddress("0xce"))
	vm := NewVersionMap(nil)
	vm.InitStamps(3)
	flushBalance(vm, addr, 0, 1)
	ts := NewWithVersionMap(NewNoopReader(), vm)
	defer ts.Close()
	ts.WithTxContext(1, 2)
	var cancels int
	ts.SetCancel(func() { cancels++ })

	_, err := ts.GetBalance(addr)
	require.NoError(t, err)
	flushBalance(vm, addr, 1, 2)
	for i := range staleCheckAfter / 4 {
		_, err = ts.GetBalance(accounts.InternAddress(common.BytesToAddress([]byte{0xef, byte(i >> 8), byte(i)})))
		require.NoError(t, err)
	}
	require.False(t, ts.HadInvalidRead())
	require.Zero(t, cancels)
}
