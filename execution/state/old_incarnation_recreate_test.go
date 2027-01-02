package state

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// tx0 writes slot k=4; tx1 self-destructs (pre-Cancun full destruct);
// tx2 recreates the address without touching k; tx3 reads k and must see 0.
func TestOldIncarnationStorageMaskedAfterRecreate(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xDE, 0xAD})
	key := accounts.InternKey([32]byte{0x01})
	acc := accounts.NewAccount()
	acc.Nonce = 1
	acc.Incarnation = 1
	acc.Balance = *uint256.NewInt(1000)

	reader := &storageReader{
		addr:    addr,
		account: &acc,
		storage: map[accounts.StorageKey]uint256.Int{},
	}
	vm := NewVersionMap(nil)

	runTx := func(txIdx int, f func(ts *TransactionState)) {
		ts := NewWithVersionMap(reader, vm)
		ts.WithTxContext(100, txIdx)
		ts.SetVersion(0)
		f(ts)
		vm.FlushWrites(finalizedWrites(t, ts, &chain.Rules{}), true)
	}

	runTx(0, func(ts *TransactionState) {
		require.NoError(t, ts.SetState(addr, key, *uint256.NewInt(4)))
	})
	runTx(1, func(ts *TransactionState) {
		ok, err := ts.Selfdestruct(addr, false)
		require.NoError(t, err)
		require.True(t, ok)
	})
	runTx(2, func(ts *TransactionState) {
		require.NoError(t, ts.CreateAccount(addr, true))
	})

	ts3 := NewWithVersionMap(reader, vm)
	ts3.WithTxContext(100, 3)
	ts3.SetVersion(0)
	v, err := ts3.GetState(addr, key)
	require.NoError(t, err)
	require.True(t, v.IsZero(), "recreated contract's unwritten slot must read 0, got %s", v.String())
}

// runRevivalTx runs f as tx txIdx on a noMaterialize TransactionState over vm and flushes its
// finalized writes, which it returns.
func runRevivalTx(t *testing.T, vm *VersionMap, txIdx int, f func(ts *TransactionState)) *WriteSet {
	t.Helper()
	ts := NewWithVersionMap(&emptyReader{}, vm)
	ts.WithTxContext(100, txIdx)
	f(ts)
	writes := finalizedWrites(t, ts, &chain.Rules{})
	vm.FlushWrites(writes, true)
	return writes
}

func createAndDestroy(t *testing.T, addr accounts.Address) func(ts *TransactionState) {
	return func(ts *TransactionState) {
		require.NoError(t, ts.CreateAccount(addr, true))
		_, err := ts.Selfdestruct(addr, false)
		require.NoError(t, err)
	}
}

func credit(t *testing.T, addr accounts.Address) func(ts *TransactionState) {
	return func(ts *TransactionState) {
		require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(5), tracing.BalanceChangeTransfer))
	}
}

// tx0 creates and self-destructs the address; tx1 credits it, which revives it
// as a fresh account committed with incarnation 0.
func TestCreditRevivalCommitsIncarnationZero(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xDE, 0xAD})
	vm := NewVersionMap(nil)
	runRevivalTx(t, vm, 0, createAndDestroy(t, addr))
	runRevivalTx(t, vm, 1, credit(t, addr))

	acc := NewVersionedAccountView(addr, 2, vm, &emptyReader{}).Account()
	require.NotNil(t, acc)
	require.Zero(t, acc.Incarnation)
}

// tx0 creates and self-destructs the address; tx1 credits it, which revives it
// as a fresh account; tx2 recreates it, carrying the credit, as incarnation 1.
func TestRecreateAfterCreditRevivalCarriesBalance(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xDE, 0xAD})
	vm := NewVersionMap(nil)
	runRevivalTx(t, vm, 0, createAndDestroy(t, addr))
	runRevivalTx(t, vm, 1, credit(t, addr))
	runRevivalTx(t, vm, 2, func(ts *TransactionState) {
		require.NoError(t, ts.CreateAccount(addr, true))
		balance, err := ts.GetBalance(addr)
		require.NoError(t, err)
		require.Equal(t, uint64(5), balance.Uint64())
		incarnation, err := ts.GetIncarnation(addr)
		require.NoError(t, err)
		require.Equal(t, uint64(1), incarnation)
	})
}

// tx0 creates and self-destructs the address; tx1 recreates it as incarnation 1,
// as serial execution does.
func TestRecreateAfterDestructInEarlierTx(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xDE, 0xAD})
	vm := NewVersionMap(nil)
	runRevivalTx(t, vm, 0, createAndDestroy(t, addr))
	runRevivalTx(t, vm, 1, func(ts *TransactionState) {
		require.NoError(t, ts.CreateAccount(addr, true))
		incarnation, err := ts.GetIncarnation(addr)
		require.NoError(t, err)
		require.Equal(t, uint64(1), incarnation)
	})
}
