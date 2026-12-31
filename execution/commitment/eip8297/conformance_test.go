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

package eip8297

import (
	"encoding/hex"
	"slices"
	"strconv"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"lukechampine.com/blake3"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/internal/commitmenttest/pbtfixtures"
)

func vectorEntries(t *testing.T, vector pbtfixtures.TrieVector) []pbtfixtures.Entry {
	t.Helper()
	entries := make([]pbtfixtures.Entry, 0, len(vector.Entries))
	for _, entry := range vector.Entries {
		entries = append(entries, pbtfixtures.Entry{Key: pbtfixtures.Hex(t, entry.Key), Value: pbtfixtures.Hex(t, entry.Value)})
	}
	return entries
}

func specEntries(values map[string][]byte) []pbtfixtures.Entry {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	entries := make([]pbtfixtures.Entry, 0, len(keys))
	for _, key := range keys {
		entries = append(entries, pbtfixtures.Entry{Key: []byte(key), Value: values[key]})
	}
	return entries
}

func TestConformanceRejectsMissingMetadata(t *testing.T) {
	var vectors pbtfixtures.BinaryVectors
	require.ErrorContains(t, vectors.Validate(), "source commit")
}

func blake3Hash(data []byte) common.Hash {
	return common.Hash(blake3.Sum256(data))
}

func TestPBinConformanceEmbedding(t *testing.T) {
	vectors := pbtfixtures.Binary(t).Embedding
	address := pbtfixtures.Hex(t, vectors.Address20)
	codeHash := common.BytesToHash(pbtfixtures.Hex(t, vectors.CodeHash))
	keys := DigestCache{Sum: blake3Hash}
	address32 := RightAlign32(address)

	require.Equal(t, vectors.Address32, "0x"+hex.EncodeToString(address32[:]))
	hexKey := func(key []byte) string { return "0x" + hex.EncodeToString(key) }
	require.Equal(t, vectors.BasicDataKey, hexKey(keys.AccountKey(address, BasicDataLeafKey)))
	require.Equal(t, vectors.CodeHashKey, hexKey(keys.AccountKey(address, CodeHashLeafKey)))
	require.Equal(t, vectors.DelegationKey, hexKey(keys.AccountKey(address, DelegationLeafKey)))
	for slot, want := range vectors.StorageSlotKeys {
		slotBytes := uint256.MustFromDecimal(slot).Bytes32()
		require.Equal(t, want, hexKey(keys.StorageKey(address, slotBytes[:])), slot)
	}
	for chunk, want := range vectors.CodeChunkKeys {
		id, err := strconv.Atoi(chunk)
		require.NoError(t, err)
		require.Equal(t, want, hexKey(keys.CodeChunkKey(codeHash, id)), chunk)
	}
}

func TestPBinConformanceTrieRoots(t *testing.T) {
	for _, vector := range pbtfixtures.Binary(t).TrieRoots {
		t.Run(vector.Name, func(t *testing.T) {
			t.Log("reference-only: generic binary-trie fixture uses synthetic keys outside the allocated EIP-8297 state")
			entries := vectorEntries(t, vector)
			root := pbtfixtures.StateRootWithHash(entries, blake3Hash)
			require.Equal(t, vector.Root, "0x"+hex.EncodeToString(root[:]))
		})
	}
}

func TestPBinConformanceChunkifyCode(t *testing.T) {
	for _, vector := range pbtfixtures.Binary(t).ChunkifyCode {
		t.Run(vector.Name, func(t *testing.T) {
			chunks := ChunkifyCode(pbtfixtures.Hex(t, vector.Code))
			require.Len(t, chunks, len(vector.Chunks))
			for i, want := range vector.Chunks {
				require.Equal(t, want, "0x"+hex.EncodeToString(chunks[i][:]), i)
			}
		})
	}
}

func TestPBinConformanceEncodeBasicData(t *testing.T) {
	for _, vector := range pbtfixtures.Binary(t).EncodeBasicData {
		t.Run(vector.Balance, func(t *testing.T) {
			balance, err := uint256.FromHex(vector.Balance)
			require.NoError(t, err)
			got, err := EncodeBasicData(vector.Nonce, balance, vector.CodeSize)
			require.NoError(t, err)
			require.Equal(t, vector.Encoded, "0x"+hex.EncodeToString(got[:]))
		})
	}
}

func TestPBinOracleMatchesSpecTrieRoots(t *testing.T) {
	for _, vector := range pbtfixtures.Spec(t).TrieVectors {
		t.Run(vector.Name, func(t *testing.T) {
			entries := vectorEntries(t, vector)
			root := pbtfixtures.StateRootWithHash(entries, blake3Hash)
			require.Equal(t, common.HexToHash(vector.Root), root)
		})
	}
}

func TestPBinOracleMatchesSpecSequenceRoots(t *testing.T) {
	for _, vector := range pbtfixtures.Spec(t).SequenceVectors {
		t.Run(strconv.Itoa(vector.Seed), func(t *testing.T) {
			values := make(map[string][]byte)
			require.Len(t, vector.Ops, len(vector.RootsAfter))
			for i, op := range vector.Ops {
				key := pbtfixtures.Hex(t, op.Key)
				if op.Op == "delete" {
					delete(values, string(key))
				} else {
					values[string(key)] = pbtfixtures.Hex(t, op.Value)
				}
				root := pbtfixtures.StateRootWithHash(specEntries(values), blake3Hash)
				require.Equal(t, common.HexToHash(vector.RootsAfter[i]), root, "operation %d", i)
			}
		})
	}
}

func TestPBinBlake3SuiteMatchesSpecRoots(t *testing.T) {
	previous := HashSuiteName()
	t.Cleanup(func() { require.NoError(t, SetHashSuite(previous)) })
	require.NoError(t, SetHashSuite(HashBlake3))
	for _, vector := range pbtfixtures.Spec(t).TrieVectors {
		t.Run(vector.Name, func(t *testing.T) {
			entries := vectorEntries(t, vector)
			require.Equal(t, common.HexToHash(vector.Root), pbtfixtures.StateRootWithHash(entries, SelectedHash()))
		})
	}
}
