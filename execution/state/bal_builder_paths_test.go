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
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestBlockAccessListBuilderItemCount(t *testing.T) {
	a := accounts.InternAddress(common.Address{1})
	b := accounts.InternAddress(common.Address{2})
	key := accounts.InternKey(common.Hash{31: 1})
	var reads ReadSet
	reads.SetStorage(a, key, VersionedRead[uint256.Int]{})
	reads.SetStorage(b, key, VersionedRead[uint256.Int]{ReadHeader: ReadHeader{internal: true}})
	builder := NewBlockAccessListBuilder()
	require.False(t, builder.CanAdd(reads, nil, 1))
	require.True(t, builder.CanAdd(reads, nil, 2))
	builder.Add(-1, reads, nil)
	require.Equal(t, uint64(2), builder.ItemCount())

	writes := &WriteSet{}
	writes.SetStorage(a, key, &VersionedWrite[uint256.Int]{Val: uint256.Int{1}})
	writes.SetStorage(b, key, &VersionedWrite[uint256.Int]{Val: uint256.Int{2}})
	require.False(t, builder.CanAdd(reads, writes, 3))
	require.True(t, builder.CanAdd(reads, writes, 4))
	require.Equal(t, uint64(2), builder.ItemCount())
	builder.Add(0, reads, writes)
	require.True(t, builder.CanAdd(reads, writes, 4))
	builder.Add(1, reads, nil)
	require.Equal(t, uint64(4), builder.ItemCount())
	gasLimit := builder.ItemCount() * types.BalItemCost
	bal := builder.Build()
	require.NoError(t, bal.ValidateMaxItems(gasLimit, false))
	require.Error(t, bal.ValidateMaxItems(gasLimit-1, false))
}

func TestBlockAccessListBuilderReservation(t *testing.T) {
	addr := accounts.InternAddress(common.Address{1})
	key := func(i byte) accounts.StorageKey { return accounts.InternKey(common.Hash{31: i}) }
	b := NewBlockAccessListBuilder()
	reserve := func(first, count, want uint64) {
		t.Helper()
		b.Reserve(addr, uint256.Int{first}, count)
		require.Equal(t, want, b.ReservedItems())
	}
	reserve(0, 0, 1)
	reserve(0, 4, 5)
	reserve(11, 2, 7)
	reserve(10, 4, 9) // [10, 14) contains [11, 13).
	reserve(15, 2, 11)
	reserve(12, 4, 12) // [12, 16) bridges [10, 14) and [15, 17).
	require.Zero(t, b.ItemCount())

	var accepted, candidate ReadSet
	accepted.SetStorage(addr, key(0), VersionedRead[uint256.Int]{})
	accepted.SetStorage(addr, key(10), VersionedRead[uint256.Int]{})
	b.Add(-1, accepted, nil)
	writes := &WriteSet{}
	writes.SetStorage(addr, key(10), &VersionedWrite[uint256.Int]{Val: uint256.Int{1}})
	writes.SetStorage(addr, key(16), &VersionedWrite[uint256.Int]{Val: uint256.Int{2}})
	candidate.SetStorage(addr, key(3), VersionedRead[uint256.Int]{})
	require.True(t, b.CanAdd(candidate, writes, 12))
	require.False(t, b.CanAdd(candidate, writes, 11))
	candidate.SetStorage(addr, key(9), VersionedRead[uint256.Int]{})
	candidate.SetStorage(addr, key(17), VersionedRead[uint256.Int]{})
	require.False(t, b.CanAdd(candidate, writes, 13))
	require.True(t, b.CanAdd(candidate, writes, 14))

	require.Equal(t, uint64(3), b.ItemCount())
	bal := b.Build()
	require.Len(t, bal, 1)
	require.Equal(t, []common.Hash{key(0).Value(), key(10).Value()}, bal[0].StorageReads)
	require.Empty(t, bal[0].StorageChanges)
}

func TestBlockAccessListBuilderRegistersValuelessWrites(t *testing.T) {
	addr := accounts.InternAddress(common.Address{19: 0x42})
	header := func(path AccountPath) WriteHeader { return WriteHeader{Address: addr, Path: path} }
	for name, write := range map[string]func(ws *WriteSet){
		"account": func(ws *WriteSet) {
			ws.SetAddress(addr, &VersionedWrite[*accounts.Account]{WriteHeader: header(AddressPath), Val: &accounts.Account{}})
		},
		"incarnation": func(ws *WriteSet) {
			ws.SetIncarnation(addr, &VersionedWrite[uint64]{WriteHeader: header(IncarnationPath), Val: 1})
		},
		"self-destruct not taken": func(ws *WriteSet) {
			ws.SetSelfDestruct(addr, &VersionedWrite[bool]{WriteHeader: header(SelfDestructPath)})
		},
		"create contract": func(ws *WriteSet) {
			ws.SetCreateContract(addr, &VersionedWrite[bool]{WriteHeader: header(CreateContractPath), Val: true})
		},
		"code hash": func(ws *WriteSet) {
			ws.SetCodeHash(addr, &VersionedWrite[accounts.CodeHash]{WriteHeader: header(CodeHashPath)})
		},
		"code size": func(ws *WriteSet) {
			ws.SetCodeSize(addr, &VersionedWrite[int]{WriteHeader: header(CodeSizePath), Val: 2})
		},
	} {
		t.Run(name, func(t *testing.T) {
			ws := &WriteSet{}
			write(ws)
			b := NewBlockAccessListBuilder()
			b.Add(-1, ReadSet{}, ws)
			bal := b.Build()
			require.Len(t, bal, 1)
			require.Equal(t, addr.Value(), bal[0].Address)
		})
	}
}

func TestBlockAccessListBuilderDropsEmptyCodeOfContractCreatedInBlock(t *testing.T) {
	addr := accounts.InternAddress(common.Address{19: 0x43})
	ws := &WriteSet{}
	ws.SetCreateContract(addr, &VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: CreateContractPath}, Val: true})
	ws.SetCode(addr, &VersionedWrite[accounts.Code]{WriteHeader: WriteHeader{Address: addr, Path: CodePath}, Val: accounts.NewCode(nil)})
	b := NewBlockAccessListBuilder()
	b.Add(-1, ReadSet{}, ws)
	bal := b.Build()
	require.Len(t, bal, 1)
	require.Empty(t, bal[0].CodeChanges)
}
