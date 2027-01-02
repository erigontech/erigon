// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package state

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// A cold storage read on the parallel path must seed the slot's committed value
// as its versionMap origin (originIndex), mirroring the account origin. Without
// it every reader (each tx, the apply, the commitment) re-resolves the slot base
// fresh from the execution store at a different point relative to the async fold
// — inconsistent across readers and recorded as a bare UnknownVersion read that
// validation checks by version only, never value. That is the non-deterministic
// wrong-root race. This test pins the seed: pre-fix the cold read leaves no
// origin cell and records UnknownVersion, so both assertions fail.
func TestStorageColdReadSeedsOrigin(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xA0, 0xb8})
	key := accounts.InternKey([32]byte{0x18, 0xea})
	acc := accounts.NewAccount()
	acc.Nonce = 1
	acc.Incarnation = 1
	committed := *uint256.NewInt(97458463514)

	reader := &storageReader{
		addr:    addr,
		account: &acc,
		storage: map[accounts.StorageKey]uint256.Int{key: committed},
	}
	ts := NewWithVersionMap(reader, NewVersionMap(nil))
	ts.WithTxContext(100, 5)
	ts.SetVersion(0)

	v, err := ts.GetState(addr, key)
	require.NoError(t, err)
	require.Equal(t, committed, v)
	ts.PublishOrigins()

	// The seed is visible to any later reader as an originIndex cell.
	got, res, ok := ts.blockState.ReadStorage(addr, key, 5)
	require.True(t, ok, "cold storage read must seed a versionMap origin cell")
	require.Equal(t, MVReadResultDone, res.Status())
	require.Equal(t, originIndex, res.DepIdx(), "slot origin must be seeded at originIndex (-2)")
	require.Equal(t, committed, got)

	// The read itself is recorded at originIndex (not UnknownVersion), so it is
	// value-validated against the shared origin rather than version-only.
	tr, recorded := ts.reads.GetStorage(addr, key)
	require.True(t, recorded)
	require.Equal(t, originIndex, tr.Version.TxIndex, "cold read must record the origin version")
}

// GetCommittedState (the EIP-2200/refund original-value path) must seed the slot
// origin too, so it agrees with the SLOAD path and never leaves a stray
// UnknownVersion read that would mismatch a later-seeded origin cell.
func TestStorageCommittedReadSeedsOrigin(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xA0, 0xb8})
	key := accounts.InternKey([32]byte{0x02})
	acc := accounts.NewAccount()
	acc.Nonce = 1
	committed := *uint256.NewInt(7)

	reader := &storageReader{
		addr:    addr,
		account: &acc,
		storage: map[accounts.StorageKey]uint256.Int{key: committed},
	}
	ts := NewWithVersionMap(reader, NewVersionMap(nil))
	ts.WithTxContext(100, 5)
	ts.SetVersion(0)

	v, err := ts.GetCommittedState(addr, key)
	require.NoError(t, err)
	require.Equal(t, committed, v)
	ts.PublishOrigins()

	got, res, ok := ts.blockState.ReadStorage(addr, key, 5)
	require.True(t, ok, "cold committed read must seed a versionMap origin cell")
	require.Equal(t, originIndex, res.DepIdx())
	require.Equal(t, committed, got)
}

// A state reused across the txs of a block must publish each origin once:
// FinalizedWrites hands the tx's origin cells to the versionMap, so the next
// tx does not publish them again.
func TestFinalizedWritesHandsOverOrigins(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xA0, 0xb8})
	key := accounts.InternKey([32]byte{0x03})
	acc := accounts.NewAccount()
	acc.Nonce = 1
	committed := *uint256.NewInt(11)

	reader := &storageReader{
		addr:    addr,
		account: &acc,
		storage: map[accounts.StorageKey]uint256.Int{key: committed},
	}
	ts := NewWithVersionMap(reader, NewVersionMap(nil))
	ts.WithTxContext(100, 0)

	_, err := ts.GetState(addr, key)
	require.NoError(t, err)
	_, err = ts.FinalizedWrites(nil)
	require.NoError(t, err)

	require.Empty(t, ts.origins.slots, "published origins must not be kept for the next tx")
	require.Empty(t, ts.origins.accounts, "published origins must not be kept for the next tx")
	got, ok := ts.blockState.LoadOriginStorage(addr, key)
	require.True(t, ok)
	require.Equal(t, committed, got)
}

// The account origin must reach the versionMap before FinalizedWrites releases
// the tx's origin cells.
func TestFinalizedWritesHandsOverAccountOrigin(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xA0, 0xb8})
	acc := accounts.NewAccount()
	acc.Nonce = 1
	acc.Balance = *uint256.NewInt(11)

	ts := NewWithVersionMap(&storageReader{addr: addr, account: &acc}, NewVersionMap(nil))
	ts.WithTxContext(100, 0)

	_, err := ts.GetBalance(addr)
	require.NoError(t, err)
	_, err = ts.FinalizedWrites(nil)
	require.NoError(t, err)

	require.Empty(t, ts.origins.slots, "published origins must not be kept for the next tx")
	require.Empty(t, ts.origins.accounts, "published origins must not be kept for the next tx")
	got, ok := ts.blockState.LoadOriginAccount(addr)
	require.True(t, ok)
	require.Equal(t, acc.Nonce, got.Nonce)
	require.Equal(t, acc.Balance, got.Balance)
}

// The EIP-161 emptiness check in FinalizedWrites can be the first read of an account in the tx, when
// the tx only wrote its storage. The origin that read records must reach the versionMap too: the
// read is recorded at originIndex, and validation resolves that version only from the origin layer.
func TestFinalizedWritesPublishesOriginOfTheEmptinessCheck(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xA0, 0xb8})
	key := accounts.InternKey([32]byte{0x04})
	acc := accounts.NewAccount()
	acc.Nonce = 1

	ts := NewWithVersionMap(&storageReader{addr: addr, account: &acc}, NewVersionMap(nil))
	ts.WithTxContext(100, 0)

	require.NoError(t, ts.SetState(addr, key, *uint256.NewInt(1)))
	_, err := ts.FinalizedWrites(&chain.Rules{IsSpuriousDragon: true})
	require.NoError(t, err)

	tr, read := ts.reads.GetAddress(addr)
	require.True(t, read)
	require.Equal(t, originIndex, tr.Version.TxIndex)
	_, res, ok := ts.blockState.ReadAddress(addr, 0)
	require.True(t, ok, "the origin the read names must be published")
	require.Equal(t, originIndex, res.DepIdx())
}

// A run that is never finalized collects no origins, and still reads the
// committed values. Reset ends it, so the next run collects them again.
func TestNoOriginsCollectsNoOrigins(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xA0, 0xb8})
	key := accounts.InternKey([32]byte{0x03})
	acc := accounts.NewAccount()
	acc.Nonce = 1
	acc.Balance = *uint256.NewInt(7)
	committed := *uint256.NewInt(11)

	reader := &storageReader{
		addr:    addr,
		account: &acc,
		storage: map[accounts.StorageKey]uint256.Int{key: committed},
	}
	ts := NewWithVersionMap(reader, NewVersionMap(nil))
	ts.WithTxContext(100, 0)
	ts.SetNoOrigins()

	got, err := ts.GetState(addr, key)
	require.NoError(t, err)
	require.Equal(t, committed, got)
	balance, err := ts.GetBalance(addr)
	require.NoError(t, err)
	require.Equal(t, acc.Balance, balance)
	require.Empty(t, ts.origins.slots)
	require.Empty(t, ts.origins.accounts)

	ts.Reset()
	_, err = ts.GetState(addr, key)
	require.NoError(t, err)
	require.NotEmpty(t, ts.origins.slots, "Reset must end the run without origins")
}

// A run marked as never finalized has no origins to publish, so finalizing it fails until Reset ends the run.
func TestFinalizedWritesRefusesNoOriginsRun(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xA0, 0xb8})
	acc := accounts.NewAccount()
	acc.Nonce = 1
	ts := NewWithVersionMap(&storageReader{addr: addr, account: &acc}, NewVersionMap(nil))
	ts.WithTxContext(100, 0)
	ts.SetNoOrigins()
	_, err := ts.GetBalance(addr)
	require.NoError(t, err)

	_, err = ts.FinalizedWrites(nil)
	require.ErrorContains(t, err, "SetNoOrigins")
	ts.Reset()
	_, err = ts.FinalizedWrites(nil)
	require.NoError(t, err)
}

// Each SSTORE reads the slot's committed value. A tx that destroyed the account skips the read set
// for that read, and still records the slot's origin once.
func TestSstoreLoopAfterSelfdestructRecordsOneOrigin(t *testing.T) {
	for _, preserve := range []bool{false, true} {
		addr := accounts.InternAddress(common.Address{0xA0, 0xb8})
		keys := []accounts.StorageKey{accounts.InternKey(common.Hash{3}), accounts.InternKey(common.Hash{5})}
		acc := accounts.NewAccount()
		acc.Nonce, acc.Incarnation = 1, 1
		r := &storageReader{addr: addr, account: &acc, storage: map[accounts.StorageKey]uint256.Int{keys[0]: *uint256.NewInt(11), keys[1]: *uint256.NewInt(12)}}
		ts := NewWithVersionMap(r, NewVersionMap(nil))
		ts.WithTxContext(100, 0)
		_, err := ts.Selfdestruct(addr, preserve)
		require.NoError(t, err)
		for i := range 100 {
			key := keys[min(i, 1)]
			_, err = ts.GetState(addr, key)
			require.NoError(t, err)
			_, err = ts.GetCommittedState(addr, key)
			require.NoError(t, err)
			require.NoError(t, ts.SetState(addr, key, *uint256.NewInt(uint64(100 + i%2))))
		}
		require.Len(t, ts.origins.slots, 2, "preserve=%v", preserve)
	}
}

// The versionMap origin layer is write-once, so a cell recorded twice publishes its last record.
func TestPublishOriginsLastRecordWins(t *testing.T) {
	vm := NewVersionMap(nil)
	ts := NewWithVersionMap(NewNoopReader(), vm)
	addr := accounts.InternAddress(common.Address{1})
	key := accounts.InternKey(common.Hash{1})
	first, last := &accounts.Account{Nonce: 1}, &accounts.Account{Nonce: 2}
	ts.recordStorageOrigin(addr, key, *uint256.NewInt(1))
	ts.recordAddressOrigin(addr, first)
	ts.recordStorageOrigin(addr, key, *uint256.NewInt(2))
	ts.recordAddressOrigin(addr, last)
	ts.PublishOrigins()

	v, ok := vm.LoadOriginStorage(addr, key)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(2), v)
	a, ok := vm.LoadOriginAccount(addr)
	require.True(t, ok)
	require.Same(t, last, a)
}

func TestResetReleasesOversizedOrigins(t *testing.T) {
	ts := New(NewNoopReader())
	addr := accounts.InternAddress(common.Address{1})
	for range maxPooledEntries + 1 {
		ts.recordStorageOrigin(addr, accounts.InternKey(common.Hash{1}), uint256.Int{})
		ts.recordAddressOrigin(addr, &accounts.Account{})
	}
	ts.Reset()
	require.Nil(t, ts.origins.slots)
	require.Nil(t, ts.origins.accounts)
}

// A reset state keeps no references to the addresses and keys of the last tx's origins.
func TestResetClearsOriginReferences(t *testing.T) {
	ts := New(NewNoopReader())
	ts.recordStorageOrigin(accounts.InternAddress(common.Address{1}), accounts.InternKey(common.Hash{1}), uint256.Int{})
	ts.recordAddressOrigin(accounts.InternAddress(common.Address{1}), &accounts.Account{})
	ts.Reset()
	require.Equal(t, originSlot{}, ts.origins.slots[:1][0])
	require.Equal(t, originAccount{}, ts.origins.accounts[:1][0])
}

func TestRevertedCreateReadKeepsCommittedOrigin(t *testing.T) {
	addr := accounts.InternAddress(common.Address{0xA0, 0xb9})
	key := accounts.InternKey(common.Hash{4})
	acc := accounts.NewAccount()
	acc.Nonce, acc.Incarnation = 1, 1
	r := &storageReader{addr: addr, account: &acc, storage: map[accounts.StorageKey]uint256.Int{key: *uint256.NewInt(11)}}
	vm := NewVersionMap(nil)
	ts := NewWithVersionMap(r, vm)
	ts.WithTxContext(100, 0)

	snap := ts.PushSnapshot()
	require.NoError(t, ts.CreateAccount(addr, true))
	_, err := ts.GetState(addr, key)
	require.NoError(t, err)
	ts.RevertToSnapshot(snap, nil)
	_, err = ts.Selfdestruct(addr, false)
	require.NoError(t, err)
	_, err = ts.GetCommittedState(addr, key)
	require.NoError(t, err)
	ts.PublishOrigins()

	v, ok := vm.LoadOriginStorage(addr, key)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(11), v)
}
