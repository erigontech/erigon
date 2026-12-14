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
	require.NoError(t, bal.ValidateMaxItems(gasLimit))
	require.Error(t, bal.ValidateMaxItems(gasLimit-1))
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
