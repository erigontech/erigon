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

package stagedsync

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// sliceTxIO is a read-only state.TxIO over per-tx read sets, for driving a TxIO
// consumer in tests (the executor supplies a task-backed view in production).
// TxIndex -1 is the pre-block system call, so slot i holds TxIndex i-1.
type sliceTxIO struct {
	reads []state.ReadSet
}

func newSliceTxIO(numTx int) *sliceTxIO {
	return &sliceTxIO{reads: make([]state.ReadSet, numTx+1)}
}

func (io *sliceTxIO) setReads(txIndex int, rs state.ReadSet) { io.reads[txIndex+1] = rs }

func (io *sliceTxIO) Len() int { return len(io.reads) }

func (io *sliceTxIO) ReadSet(txIndex int) state.ReadSet {
	if i := txIndex + 1; i >= 0 && i < len(io.reads) {
		return io.reads[i]
	}
	return state.ReadSet{}
}

func (io *sliceTxIO) WriteSet(int) *state.WriteSet { return nil }

func (io *sliceTxIO) VersionMap() *state.VersionMap { return nil }

func TestParentStateServesOnlyPreBlockReads(t *testing.T) {
	stored, written, absent := accounts.InternAddress(common.Address{1}), accounts.InternAddress(common.Address{2}), accounts.InternAddress(common.Address{3})
	slotA, slotB := accounts.InternKey(common.Hash{1}), accounts.InternKey(common.Hash{2})
	pre := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(10), CodeHash: accounts.EmptyCodeHash}
	mid := accounts.Account{Nonce: 2, Balance: *uint256.NewInt(20), CodeHash: accounts.EmptyCodeHash}
	fromStorage := state.ReadHeader{Source: state.StorageRead}
	fromMap := state.ReadHeader{Source: state.MapRead}

	io := newSliceTxIO(2)
	var first state.ReadSet
	first.SetAccountValues(stored, state.VersionedRead[state.AccountView]{ReadHeader: fromStorage, Val: state.NewAccountView(&pre)})
	first.SetAccountValues(absent, state.VersionedRead[state.AccountView]{ReadHeader: fromStorage, Val: state.NewAccountView(nil)})
	first.SetStorage(stored, slotA, state.VersionedRead[uint256.Int]{ReadHeader: fromStorage, Val: *uint256.NewInt(7)})
	io.setReads(0, first)
	var second state.ReadSet
	second.SetAccountValues(stored, state.VersionedRead[state.AccountView]{ReadHeader: fromMap, Val: state.NewAccountView(&mid)})
	second.SetAccountValues(written, state.VersionedRead[state.AccountView]{ReadHeader: fromMap, Val: state.NewAccountView(&mid)})
	second.SetStorage(stored, slotB, state.VersionedRead[uint256.Int]{ReadHeader: fromMap, Val: *uint256.NewInt(9)})
	io.setReads(1, second)

	p := parentStateFromReads(io)
	acc, ok := p.GetCommittedAccount(stored)
	require.True(t, ok)
	require.Equal(t, pre, *acc, "a later in-block read never overrides the pre-block value")
	acc, ok = p.GetCommittedAccount(absent)
	require.True(t, ok)
	require.Nil(t, acc, "a pre-block read of a missing account is a known absence")
	_, ok = p.GetCommittedAccount(written)
	require.False(t, ok, "an account read only from an earlier tx's write is not parent state")
	val, ok := p.GetCommittedStorage(stored, slotA)
	require.True(t, ok)
	require.Equal(t, []byte{7}, val)
	_, ok = p.GetCommittedStorage(stored, slotB)
	require.False(t, ok, "a slot read only from an earlier tx's write is not parent state")
}

func TestParentStateDoesNotServeOriginVersionReads(t *testing.T) {
	seeded, written := accounts.InternAddress(common.Address{4}), accounts.InternAddress(common.Address{5})
	slot, inBlock := accounts.InternKey(common.Hash{3}), accounts.InternKey(common.Hash{4})
	pre := accounts.Account{Nonce: 3, Balance: *uint256.NewInt(30), CodeHash: accounts.EmptyCodeHash}
	mid := accounts.Account{Nonce: 4, Balance: *uint256.NewInt(40), CodeHash: accounts.EmptyCodeHash}
	fromOrigin := state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: -2}}
	fromTx := state.ReadHeader{Source: state.MapRead, Version: state.Version{TxIndex: 0}}

	io := newSliceTxIO(2)
	var first state.ReadSet
	first.SetAccountValues(seeded, state.VersionedRead[state.AccountView]{ReadHeader: fromOrigin, Val: state.NewAccountView(&pre)})
	first.SetStorage(seeded, slot, state.VersionedRead[uint256.Int]{ReadHeader: fromOrigin, Val: *uint256.NewInt(5)})
	io.setReads(0, first)
	var second state.ReadSet
	second.SetAccountValues(written, state.VersionedRead[state.AccountView]{ReadHeader: fromTx, Val: state.NewAccountView(&mid)})
	second.SetStorage(seeded, inBlock, state.VersionedRead[uint256.Int]{ReadHeader: fromTx, Val: *uint256.NewInt(6)})
	io.setReads(1, second)

	p := parentStateFromReads(io)
	_, ok := p.GetCommittedAccount(seeded)
	require.False(t, ok, "an origin-version map read is not parent state")
	_, ok = p.GetCommittedStorage(seeded, slot)
	require.False(t, ok, "an origin-version map read is not parent state")
	_, ok = p.GetCommittedAccount(written)
	require.False(t, ok, "a map read of an in-block write is not parent state")
	_, ok = p.GetCommittedStorage(seeded, inBlock)
	require.False(t, ok, "a map read of an in-block slot write is not parent state")
}
