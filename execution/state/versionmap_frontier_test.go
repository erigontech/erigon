package state

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// Stage 0 characterization for the R12 frontier migration. These pin the observable outcome the
// drop/reset machinery produces today, so the incarnation gate that replaces it (R12: a floor read
// binds only to the writing tx's latest incarnation) can be proven to preserve it before anything
// is removed. The invariant under test: a write an earlier run made and the re-run drops is
// INVISIBLE to a later reader — the read falls through to the floor below, not the dropped value.

// Non-BAL: DropWrite removes the cell, so a later reader falls through to base.
func TestCharacterize_DroppedWriteFallsThroughToBase(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xbe, 0xef})
	slot := accounts.InternKey(common.Hash{0x04})
	vm := NewVersionMap(nil)

	vm.FlushWrites(storageWriteSet(addr, slot, 0, 9, ValueChanged), true)
	val, _, ok := vm.ReadStorage(addr, slot, 2)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(9), val)

	vm.DropWrite(addr, StoragePath, slot, Version{TxIndex: 1, Incarnation: 2})

	_, _, ok = vm.ReadStorage(addr, slot, 2)
	require.False(t, ok, "dropped write must be invisible; read falls through to base")
}

// BAL: resetToSeed puts the access-list value back, so a later reader resolves the seed, not the
// dropped run's value. The gate must reproduce this by falling through to the one-time origin seed.
func TestCharacterize_DroppedWriteFallsThroughToSeed(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xbe, 0xef})
	slot := accounts.InternKey(common.Hash{0x04})
	vm := NewVersionMap(seededSlotBAL(addr, slot))

	vm.FlushWrites(storageWriteSet(addr, slot, 1, 9, ValueChanged), false)
	val, _, ok := vm.ReadStorage(addr, slot, 2)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(9), val)

	vm.DropWrite(addr, StoragePath, slot, Version{TxIndex: 1, Incarnation: 2})

	val, _, ok = vm.ReadStorage(addr, slot, 2)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(42), val, "dropped write resolves to the access-list seed")
}

// The incarnation frontier alone — no DropWrite — hides a cell an earlier run wrote and the re-run
// abandoned. After tx 1 re-runs at a higher incarnation and flushes a DIFFERENT slot, the earlier
// slot's cell is below the per-tx high-water incarnation, so a later reader falls through. This
// proves the gate carries the drop machinery's effect on its own; removing DropWrite preserves the
// read-through. (The characterization tests above leave stamps nil, so their gate is off and only
// DropWrite is exercised; here InitStamps arms the frontier.)
func TestFrontier_AbandonedCellIsGatedByHighWater(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xbe, 0xef})
	slotA := accounts.InternKey(common.Hash{0x04})
	slotB := accounts.InternKey(common.Hash{0x05})
	vm := NewVersionMap(nil)
	vm.InitStamps(2)

	vm.FlushWrites(storageWriteSet(addr, slotA, 0, 9, ValueChanged), false)
	val, _, ok := vm.ReadStorage(addr, slotA, 2)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(9), val)

	vm.FlushWrites(storageWriteSet(addr, slotB, 1, 5, ValueChanged), false)

	_, _, ok = vm.ReadStorage(addr, slotA, 2)
	require.False(t, ok, "slot A cell is below the incarnation frontier; the read falls through")

	val, _, ok = vm.ReadStorage(addr, slotB, 2)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(5), val)
}

// LatestTxIndex drives revival detection, so it must not report an abandoned write as the latest:
// after a tx re-runs at a higher incarnation and does NOT rewrite the path, the earlier run's cell
// is below the frontier and LatestTxIndex falls through. Pins the gate added to the non-floor
// revival scans, so Stage 5 can drop DropWrite without reviving stale revival signals.
func TestFrontier_LatestTxIndexSkipsAbandonedWrite(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xbe, 0xef})
	vm := NewVersionMap(nil)
	vm.InitStamps(5)

	bal := func(txIdx int, inc Incarnation, v uint64) *WriteSet {
		ws := &WriteSet{}
		ws.SetBalance(addr, &VersionedWrite[uint256.Int]{
			WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Version: Version{TxIndex: txIdx, Incarnation: inc}, valStatus: ValueChanged},
			Val:         *uint256.NewInt(v),
		})
		return ws
	}
	nonce := func(txIdx int, inc Incarnation, v uint64) *WriteSet {
		ws := &WriteSet{}
		ws.SetNonce(addr, &VersionedWrite[uint64]{
			WriteHeader: WriteHeader{Address: addr, Path: NoncePath, Version: Version{TxIndex: txIdx, Incarnation: inc}, valStatus: ValueChanged},
			Val:         v,
		})
		return ws
	}

	vm.FlushWrites(bal(2, 0, 7), false)
	k, ok := vm.LatestTxIndex(addr, BalancePath, accounts.NilKey, 5)
	require.True(t, ok)
	require.Equal(t, 2, k)

	vm.FlushWrites(nonce(2, 1, 1), false)

	_, ok = vm.LatestTxIndex(addr, BalancePath, accounts.NilKey, 5)
	require.False(t, ok, "abandoned balance write is below the frontier; LatestTxIndex skips it")
}

// A balance an earlier run wrote and the re-run drops: non-BAL falls through to base (absent here).
func TestCharacterize_DroppedBalanceFallsThroughToBase(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xbe, 0xef})
	vm := NewVersionMap(nil)
	ws := &WriteSet{}
	ws.SetBalance(addr, &VersionedWrite[uint256.Int]{
		WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Version: Version{TxIndex: 1, Incarnation: 0}, valStatus: ValueChanged},
		Val:         *uint256.NewInt(7),
	})
	vm.FlushWrites(ws, true)
	val, _, ok := vm.ReadBalance(addr, 2)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(7), val)

	vm.DropWrite(addr, BalancePath, accounts.NilKey, Version{TxIndex: 1, Incarnation: 2})

	_, _, ok = vm.ReadBalance(addr, 2)
	require.False(t, ok, "dropped balance falls through to base")
}
