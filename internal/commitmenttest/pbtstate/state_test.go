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

package pbtstate

import (
	"bytes"
	"math/rand"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	keccak "github.com/erigontech/fastkeccak"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/internal/commitmenttest/pbtfixtures"
)

func referenceAddress(seed uint64) []byte {
	address := make([]byte, 20)
	for i := range 8 {
		address[12+i] = byte(seed >> (56 - 8*i))
	}
	return address
}

func referenceSlot(seed uint64) []byte {
	slot := make([]byte, 32)
	for i := range 8 {
		slot[24+i] = byte(seed >> (56 - 8*i))
	}
	return slot
}

func TestEmbedStateRemovalsRunBeforeBatchUpdates(t *testing.T) {
	address := referenceAddress(9)
	slot := referenceSlot(64)
	value := eip8297.EncodeStorageValue([]byte{0x42})
	entries := EmbedState([][]State{
		{{Address: address, Nonce: 1}},
		{
			{Address: address, Slots: map[string][]byte{string(slot): {0x42}}},
			{Address: address, Deleted: true},
		},
	})
	want := []pbtfixtures.Entry{{Key: eip8297.TreeKeyStorage(address, slot), Value: value[:]}}
	require.Equal(t, want, entries)
	require.Equal(t, pbtfixtures.StateRoot(want), pbtfixtures.StateRoot(entries))
}

func TestEmbedStateLastAccountDeletionWins(t *testing.T) {
	address := referenceAddress(10)
	entries := EmbedState([][]State{{
		{Address: address, Nonce: 1},
		{Address: address, Deleted: true},
	}})
	require.Empty(t, entries)
	require.Equal(t, common.Hash{}, pbtfixtures.StateRoot(entries))
}

func TestEmbedStateAccountRewriteKeepsEarlierSlots(t *testing.T) {
	address := referenceAddress(11)
	slot := referenceSlot(65)
	encoded := eip8297.EncodeStorageValue([]byte{0x42})
	wantSlot := pbtfixtures.Entry{Key: eip8297.TreeKeyStorage(address, slot), Value: encoded[:]}
	entries := EmbedState([][]State{
		{{Address: address, Nonce: 1, Slots: map[string][]byte{string(slot): {0x42}}}},
		{
			{Address: address, Deleted: true},
			{Address: address, Nonce: 2},
		},
	})
	found := false
	for _, entry := range entries {
		if bytes.Equal(entry.Key, wantSlot.Key) {
			found = true
			require.Equal(t, wantSlot.Value, entry.Value)
		}
	}
	require.True(t, found)
}

func TestEmbedStateStorageOnlyBatchKeepsAccount(t *testing.T) {
	address := referenceAddress(12)
	slot := referenceSlot(64)
	basic, err := eip8297.EncodeBasicData(7, new(uint256.Int), 0)
	require.NoError(t, err)
	storage := eip8297.EncodeStorageValue([]byte{0x42})
	entries := EmbedState([][]State{
		{{Address: address, Nonce: 7}},
		{{Address: address, Slots: map[string][]byte{string(slot): {0x42}}}},
	})
	require.Contains(t, entries, pbtfixtures.Entry{Key: eip8297.TreeKeyAccount(address, eip8297.BasicDataLeafKey), Value: basic[:]})
	require.Contains(t, entries, pbtfixtures.Entry{Key: eip8297.TreeKeyStorage(address, slot), Value: storage[:]})
}

func TestEmbedStateStorageOnlyUpdateKeepsPendingAccount(t *testing.T) {
	address := referenceAddress(14)
	code := []byte{0x60, 0x01}
	basic, err := eip8297.EncodeBasicData(7, uint256.NewInt(9), uint64(len(code)))
	require.NoError(t, err)
	codeHash := eip8297.CodeHashValue(common.Hash(keccak.Sum256(code)))
	chunks := eip8297.ChunkifyCode(code)
	storage := eip8297.EncodeStorageValue([]byte{0x42})
	entries := EmbedState([][]State{{
		{Address: address, Nonce: 7, Balance: *uint256.NewInt(9), Code: code},
		{Address: address, Slots: map[string][]byte{string(referenceSlot(64)): {0x42}}},
	}})
	want := []pbtfixtures.Entry{
		{Key: eip8297.TreeKeyAccount(address, eip8297.BasicDataLeafKey), Value: basic[:]},
		{Key: eip8297.TreeKeyAccount(address, eip8297.CodeHashLeafKey), Value: codeHash[:]},
		{Key: eip8297.TreeKeyCodeChunk(common.Hash(keccak.Sum256(code)), 0), Value: chunks[0][:]},
		{Key: eip8297.TreeKeyStorage(address, referenceSlot(64)), Value: storage[:]},
	}
	require.Equal(t, want, entries)
}

func TestEmbedStateRandomPendingAccountUpdates(t *testing.T) {
	for sequence := range 200 {
		rnd := rand.New(rand.NewSource(int64(sequence + 1)))
		states := make([]State, 0, 20)
		want := make(map[string]pbtfixtures.Entry)
		for accountIndex := byte(1); accountIndex <= 4; accountIndex++ {
			address := referenceAddress(uint64(accountIndex))
			code := []byte{0x60, accountIndex}
			balance := *uint256.NewInt(uint64(rnd.Intn(100)))
			state := State{Address: address, Nonce: uint64(rnd.Intn(10)), Balance: balance, Code: code}
			states = append(states, state)
			basic, err := eip8297.EncodeBasicData(state.Nonce, &state.Balance, uint64(len(code)))
			require.NoError(t, err)
			want[string(eip8297.TreeKeyAccount(address, eip8297.BasicDataLeafKey))] = pbtfixtures.Entry{Key: eip8297.TreeKeyAccount(address, eip8297.BasicDataLeafKey), Value: basic[:]}
			codeHash := common.Hash(keccak.Sum256(code))
			codeHashValue := eip8297.CodeHashValue(codeHash)
			want[string(eip8297.TreeKeyAccount(address, eip8297.CodeHashLeafKey))] = pbtfixtures.Entry{Key: eip8297.TreeKeyAccount(address, eip8297.CodeHashLeafKey), Value: codeHashValue[:]}
			chunks := eip8297.ChunkifyCode(code)
			chunk := chunks[0]
			want[string(eip8297.TreeKeyCodeChunk(codeHash, 0))] = pbtfixtures.Entry{Key: eip8297.TreeKeyCodeChunk(codeHash, 0), Value: chunk[:]}
		}
		for range rnd.Intn(16) + 1 {
			accountIndex := byte(rnd.Intn(4) + 1)
			address := referenceAddress(uint64(accountIndex))
			slot := referenceSlot(uint64([]uint64{0, 64, 256, 257}[rnd.Intn(4)]))
			value := byte(rnd.Intn(4))
			states = append(states, State{Address: address, Slots: map[string][]byte{string(slot): {value}}})
			key := eip8297.TreeKeyStorage(address, slot)
			if value == 0 {
				delete(want, string(key))
				continue
			}
			encoded := eip8297.EncodeStorageValue([]byte{value})
			want[string(key)] = pbtfixtures.Entry{Key: key, Value: encoded[:]}
		}
		got := EmbedState([][]State{states})
		wantEntries := make([]pbtfixtures.Entry, 0, len(want))
		for _, entry := range want {
			wantEntries = append(wantEntries, entry)
		}
		slices.SortFunc(wantEntries, func(a, b pbtfixtures.Entry) int { return bytes.Compare(a.Key, b.Key) })
		slices.SortFunc(got, func(a, b pbtfixtures.Entry) int { return bytes.Compare(a.Key, b.Key) })
		require.Equal(t, wantEntries, got, "sequence %d", sequence)
	}
}

func TestEmbedStateStorageOnlyFirstBatchCreatesCodelessAccount(t *testing.T) {
	address := referenceAddress(13)
	slot := referenceSlot(64)
	zero := common.Hash{}
	emptyCodeHash := eip8297.CodeHashValue(zero)
	entries := EmbedState([][]State{{{Address: address, Slots: map[string][]byte{string(slot): {0x42}}}}})
	require.NotContains(t, entries, pbtfixtures.Entry{Key: eip8297.TreeKeyAccount(address, eip8297.BasicDataLeafKey)})
	require.Contains(t, entries, pbtfixtures.Entry{Key: eip8297.TreeKeyAccount(address, eip8297.CodeHashLeafKey), Value: emptyCodeHash[:]})
}
