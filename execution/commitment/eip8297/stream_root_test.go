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
	"bytes"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	keccak "github.com/erigontech/fastkeccak"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"lukechampine.com/blake3"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/internal/commitmenttest/pbtfixtures"
)

func TestStreamRootBuilderMatchesReference(t *testing.T) {
	for _, suite := range []string{HashKeccak, HashBlake3} {
		t.Run(suite, func(t *testing.T) {
			previous := HashSuiteName()
			t.Cleanup(func() { require.NoError(t, SetHashSuite(previous)) })
			require.NoError(t, SetHashSuite(suite))
			entries := streamRootEntries()
			corpora := streamRootCorpora(entries)
			sum := streamRootHash(suite)
			for _, corpus := range corpora {
				t.Run(corpus.name, func(t *testing.T) {
					builder, err := NewStreamRootBuilder(sum)
					require.NoError(t, err)
					for i, entry := range corpus.entries {
						if i == len(corpus.entries)/2 {
							root, err := builder.RootHash()
							require.NoError(t, err)
							require.Equal(t, pbtfixtures.StateRootWithHash(corpus.entries[:i], sum), root)
						}
						require.NoError(t, builder.Add(entry.Key, entry.Value))
					}
					root, err := builder.RootHash()
					require.NoError(t, err)
					require.Equal(t, pbtfixtures.StateRootWithHash(corpus.entries, sum), root)
				})
			}
		})
	}
}

func TestStreamRootBuilderEmpty(t *testing.T) {
	for _, suite := range []string{HashKeccak, HashBlake3} {
		t.Run(suite, func(t *testing.T) {
			previous := HashSuiteName()
			t.Cleanup(func() { require.NoError(t, SetHashSuite(previous)) })
			require.NoError(t, SetHashSuite(suite))
			builder, err := NewStreamRootBuilder(streamRootHash(suite))
			require.NoError(t, err)
			root, err := builder.RootHash()
			require.NoError(t, err)
			require.Equal(t, EmptyTreeHash, root)
		})
	}
}

func TestStreamRootBuilderRejectsInvalidLeaves(t *testing.T) {
	_, err := NewStreamRootBuilder(nil)
	require.ErrorIs(t, err, ErrStreamRootHash)

	value := streamRootValue(1)
	key := []byte{4, 0}
	anyCount, afterKey := []int{0, 1, 3}, []int{1, 3}
	for _, test := range []struct {
		count []int
		name  string
		key   []byte
		value []byte
		want  string
	}{
		{anyCount, "empty key", nil, value, "key length"},
		{anyCount, "long key", make([]byte, maxReferenceKeyLength+1), value, "key length"},
		{anyCount, "value length", key, value[:ValueLength-1], "value of"},
		{anyCount, "zero value", key, make([]byte, ValueLength), "zero values"},
		{afterKey, "unsorted", []byte{0}, value, "strictly ascending"},
		{afterKey, "shorter", key[:1], value, "strictly ascending"},
		{afterKey, "duplicate", key, value, "strictly ascending"},
		{afterKey, "prefix", []byte{4, 0, 0}, value, "prefix-free"},
	} {
		for _, count := range test.count {
			t.Run(fmt.Sprintf("%s/%d", test.name, count), func(t *testing.T) {
				builder, err := NewStreamRootBuilder(streamRootHash(HashKeccak))
				require.NoError(t, err)
				for i := range count {
					require.NoError(t, builder.Add([]byte{byte(5 - count + i), 0}, value))
				}
				firstErr := builder.Add(test.key, test.value)
				require.ErrorContains(t, firstErr, test.want)
				require.ErrorIs(t, builder.Add([]byte{5}, value), firstErr)
				_, err = builder.RootHash()
				require.ErrorIs(t, err, firstErr)
			})
		}
	}
}

func streamRootEntries() []pbtfixtures.Entry {
	var entries []pbtfixtures.Entry
	add := func(key []byte, value [ValueLength]byte) {
		entries = append(entries, pbtfixtures.Entry{Key: key, Value: value[:]})
	}
	addAccount := func(address []byte, nonce uint64, balance *uint256.Int, code []byte) {
		basic, err := EncodeBasicData(nonce, balance, uint64(len(code)))
		if err != nil {
			panic(err)
		}
		codeHash := keccak.Sum256(code)
		add(TreeKeyAccount(address, BasicDataLeafKey), basic)
		add(TreeKeyAccount(address, CodeHashLeafKey), CodeHashValue(codeHash))
		for index, chunk := range ChunkifyCode(code) {
			add(TreeKeyCodeChunk(codeHash, index), chunk)
		}
	}
	for i := range 2 {
		address := referenceAddress(uint64(100 + i))
		addAccount(address, uint64(i+1), uint256.NewInt(uint64(i+1)), []byte{byte(i + 1), 0x01, 0x02})
		for j, slot := range []uint64{0, 64, 256} {
			add(TreeKeyStorage(address, referenceSlot(slot)), EncodeStorageValue([]byte{byte(i + j + 1)}))
		}
	}
	for chunks := 1; chunks <= 256; chunks++ {
		code := make([]byte, chunks*ChunkDataLen)
		for i := range code {
			code[i] = byte((i + chunks) % 251)
			if code[i] == 0 {
				code[i] = 1
			}
		}
		addAccount(referenceAddress(uint64(1000+chunks)), 0, new(uint256.Int), code)
	}
	return sortStreamEntries(entries)
}

func streamRootLongKeys() []pbtfixtures.Entry {
	key := bytes.Repeat([]byte{0xaa}, maxReferenceKeyLength)
	next := slices.Clone(key)
	next[len(next)-1] ^= 1
	return []pbtfixtures.Entry{
		{Key: []byte{0}, Value: streamRootValue(1)},
		{Key: key, Value: streamRootValue(2)},
		{Key: next, Value: streamRootValue(3)},
	}
}

func streamRootCorpora(entries []pbtfixtures.Entry) []struct {
	name    string
	entries []pbtfixtures.Entry
} {
	long := streamRootLongKeys()
	corpora := []struct {
		name    string
		entries []pbtfixtures.Entry
	}{
		{name: "all zones and code stems", entries: entries},
		{name: "single leaf", entries: entries[:1]},
		{name: "65535 bits", entries: long[1:]},
		{name: "unaligned long prefix", entries: long},
		{name: "three leaves", entries: entries[:3]},
		{name: "one account", entries: sortStreamEntries(referenceOneAccountCorpus().entries)},
		{name: "deep shared prefix", entries: sortStreamEntries(referenceDeepSharedPrefixCorpus().entries)},
	}
	rnd := rand.New(rand.NewSource(0x8297))
	for range 8 {
		selected := make([]pbtfixtures.Entry, 1+rnd.Intn(len(entries)))
		for j, index := range rnd.Perm(len(entries))[:len(selected)] {
			selected[j] = entries[index]
		}
		corpora = append(corpora, struct {
			name    string
			entries []pbtfixtures.Entry
		}{name: "random", entries: sortStreamEntries(selected)})
	}
	return corpora
}

func sortStreamEntries(entries []pbtfixtures.Entry) []pbtfixtures.Entry {
	entries = slices.Clone(entries)
	slices.SortFunc(entries, func(a, b pbtfixtures.Entry) int { return bytes.Compare(a.Key, b.Key) })
	return entries
}

func streamRootValue(seed byte) []byte {
	value := make([]byte, ValueLength)
	value[ValueLength-1] = seed
	return value
}

func streamRootHash(suite string) HashFn {
	if suite == HashBlake3 {
		return func(data []byte) common.Hash { return common.Hash(blake3.Sum256(data)) }
	}
	return func(data []byte) common.Hash { return keccak.Sum256(data) }
}
