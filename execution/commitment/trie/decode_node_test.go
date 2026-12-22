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

package trie

import (
	"bytes"
	"errors"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/execution/rlp"
)

func encodeList(t *testing.T, items ...any) []byte {
	t.Helper()
	enc, err := rlp.EncodeToBytes(items)
	require.NoError(t, err)
	return enc
}

// nodesByHash returns the nodes tr refers to by hash.
func nodesByHash(t *testing.T, tr *Trie) map[common.Hash][]byte {
	t.Helper()
	nodes, err := tr.RLPEncode()
	require.NoError(t, err)
	byHash := make(map[common.Hash][]byte, len(nodes))
	for _, n := range nodes {
		byHash[crypto.Keccak256Hash(n)] = n
	}
	return byHash
}

// leafOf returns a leaf of a 62-nibble key holding val.
func leafOf(t *testing.T, val []byte) []byte {
	t.Helper()
	return encodeList(t, append([]byte{0x20}, bytes.Repeat([]byte{3}, 31)...), val)
}

// TestDecodeStateNode: an account trie's leaf decodes into an account whose
// storage is known by hash, a storage trie's leaf into its value; nodes no
// state trie holds are refused with an error, not a panic.
func TestDecodeStateNode(t *testing.T) {
	storageRoot := common.Hash{1}
	accountRLP := testAccount(1, uint256.Int{}, withRoot(storageRoot)).RLP()
	leaf := leafOf(t, accountRLP)
	h := crypto.Keccak256Hash(leaf)
	field := func(n int) []byte { return bytes.Repeat([]byte{0xff}, n) }
	value := func(v []byte) []byte {
		enc, err := rlp.EncodeToBytes(v)
		require.NoError(t, err)
		return leafOf(t, enc)
	}
	account := func(fields ...any) []byte { return leafOf(t, encodeList(t, fields...)) }
	codeHash := empty.CodeHash[:]

	// The leaf's key holds 62 nibbles.
	n, nodes, err := DecodeStateNode(leaf, 2, false)
	require.NoError(t, err)
	require.Equal(t, 1, nodes)
	acc := n.(*ShortNode).Val.(*AccountNode)
	require.Equal(t, storageRoot, acc.Root)
	require.Equal(t, NewHashNode(storageRoot[:]), acc.Storage)
	n, _, err = DecodeStateNode(account(field(8), field(32), storageRoot[:], codeHash), 2, false)
	require.NoError(t, err)
	require.Equal(t, uint64(math.MaxUint64), n.(*ShortNode).Val.(*AccountNode).Nonce)
	n, _, err = DecodeStateNode(leafOf(t, testAccount(1, uint256.Int{}).RLP()), 2, false)
	require.NoError(t, err)
	acc = n.(*ShortNode).Val.(*AccountNode)
	require.Equal(t, empty.RootHash, acc.Root)
	require.Nil(t, acc.Storage)
	for _, v := range [][]byte{{0x05}, {0x85}, field(32)} {
		n, _, err = DecodeStateNode(value(v), 66, true)
		require.NoError(t, err)
		require.Equal(t, ValueNode(v), n.(*ShortNode).Val)
	}

	blank := slices.Repeat([]any{[]byte{}}, 17)
	branch := slices.Clone(blank)
	branch[0], branch[1] = h[:], h[:]
	branchEnc := encodeList(t, branch...)
	// Hash children of a branch at a key's last nibble end at the key.
	_, _, err = DecodeStateNode(branchEnc, 63, false)
	require.NoError(t, err)
	_, nodes, err = DecodeStateNode(branchEnc, 127, true)
	require.NoError(t, err)
	require.Equal(t, 1, nodes)

	// Embedded nodes count: two branches of two leaves each in a branch.
	tiny := rlp.RawValue(encodeList(t, []byte{0x20}, []byte{1}))
	inner := slices.Clone(blank)
	inner[0], inner[1] = tiny, tiny
	outer := slices.Clone(blank)
	outer[0] = rlp.RawValue(encodeList(t, inner...))
	outer[1] = outer[0]
	_, nodes, err = DecodeStateNode(encodeList(t, outer...), 126, true)
	require.NoError(t, err)
	require.Equal(t, 7, nodes)

	// A branch of 16 hashes is the longest node.
	full := slices.Repeat([]any{h[:]}, 17)
	full[16] = []byte{}
	longest := encodeList(t, full...)
	require.Len(t, longest, maxStateNodeSize)
	_, _, err = DecodeStateNode(longest, 0, false)
	require.NoError(t, err)
	full[16] = []byte{0xff}
	oversized := encodeList(t, full...)
	require.Len(t, oversized, maxStateNodeSize+1)

	withValue := slices.Clone(branch)
	withValue[16] = []byte{1}
	onlyValue := slices.Clone(blank)
	onlyValue[16] = []byte{1}
	withLeaf := slices.Clone(branch)
	withLeaf[0] = rlp.RawValue(encodeList(t, []byte{0x31}, []byte{1}))
	oneChild := slices.Clone(blank)
	oneChild[0] = h[:]
	withEmpty := slices.Clone(branch)
	withEmpty[0] = rlp.RawValue(encodeList(t, blank...))
	type refused struct {
		enc     []byte
		depth   int
		storage bool
		err     string
	}
	cases := map[string]refused{
		"short leaf":                 {leaf, 0, false, "*trie.ShortNode at nibble 0 of keys ending at 64"},
		"long leaf":                  {leaf, 10, false, "*trie.ShortNode at nibble 10"},
		"branch past the key":        {branchEnc, 64, false, "*trie.FullNode at nibble 64"},
		"embedded leaf off the key":  {encodeList(t, withLeaf...), 64, true, "*trie.ShortNode at nibble 65 of keys ending at 128"},
		"branch value":               {encodeList(t, withValue...), 0, false, "branch holding a value"},
		"embedded branch value":      {encodeList(t, []byte{0x11}, rlp.RawValue(encodeList(t, onlyValue...))), 0, false, "branch holding a value"},
		"branch of one child":        {encodeList(t, oneChild...), 0, false, "fewer than two children"},
		"embedded empty branch":      {encodeList(t, withEmpty...), 0, false, "fewer than two children"},
		"extension to nothing":       {encodeList(t, []byte{0x11}, []byte{}), 0, false, "extension ending at a <nil>"},
		"extension to a leaf":        {encodeList(t, []byte{0x11}, rlp.RawValue(encodeList(t, []byte{0x31}, []byte{1}))), 126, true, "extension ending at a *trie.ShortNode"},
		"extension without nibbles":  {encodeList(t, []byte{0}, h[:]), 0, false, "extension without nibbles"},
		"extension key padding":      {encodeList(t, []byte{0x05, 0x11}, h[:]), 0, false, "canonical"},
		"keyless":                    {encodeList(t, []byte{}, h[:]), 0, false, "without a key"},
		"oversized":                  {oversized, 0, false, "over 532"},
		"long storage value":         {value(field(33)), 66, true, "storage value of 33 bytes"},
		"padded storage value":       {value([]byte{0, 1}), 66, true, "leading zero"},
		"empty storage value":        {leafOf(t, nil), 66, true, "storage value of 0 bytes"},
		"bytes past a storage value": {leafOf(t, []byte{1, 2}), 66, true, "canonical"},
		"storage value of a list":    {leafOf(t, []byte{0xc0}), 66, true, "canonical"},
		"storage value in long form": {leafOf(t, []byte{0x81, 0x05}), 66, true, "canonical"},
		"account in a string":        {value(accountRLP), 2, false, "canonical"},
		"bytes past the node":        {append(slices.Clone(leaf), 0), 2, false, "canonical"},
		"key flags":                  {encodeList(t, append([]byte{0x25}, bytes.Repeat([]byte{3}, 31)...), accountRLP), 2, false, "canonical"},
		"long nonce":                 {account(field(9), field(32), storageRoot[:], codeHash), 2, false, "account leaf"},
		"long balance":               {account(field(8), field(33), storageRoot[:], codeHash), 2, false, "account leaf"},
		"short root":                 {account(field(8), field(32), storageRoot[:31], codeHash), 2, false, "account leaf"},
		"fifth field":                {account(field(8), field(32), storageRoot[:], codeHash, []byte{}), 2, false, "account leaf"},
		"padded nonce":               {account([]byte{0, 1}, field(32), storageRoot[:], codeHash), 2, false, "account leaf"},
		"zero storage root":          {leafOf(t, testAccount(1, uint256.Int{}, withRoot(common.Hash{})).RLP()), 2, false, "canonical"},
	}
	for _, val := range []string{"f8", "b8", "f901", "c301b901", "c28501", "c2c501", "c0", "c3010203"} {
		cases["account "+val] = refused{leafOf(t, common.FromHex(val)), 2, false, "account leaf"}
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, _, err := DecodeStateNode(tc.enc, tc.depth, tc.storage)
			require.ErrorContains(t, err, tc.err)
		})
	}
}

// TestDecodeStateNodeRoundTrip: every node of random account and storage
// tries decodes at its path, and no node with one bit flipped panics.
func TestDecodeStateNodeRoundTrip(t *testing.T) {
	src := rand.NewChaCha8([32]byte{1})
	rng := rand.New(src)
	random := func(n int) []byte {
		b := make([]byte, n)
		_, _ = src.Read(b)
		return b
	}
	source := newEmpty()
	nonces, values := map[string]uint64{}, map[string][]byte{}
	for range 32 {
		k := random(32)
		nonces[string(k)] = rng.Uint64() >> rng.IntN(64)
		source.UpdateAccount(k, testAccount(nonces[string(k)], *uint256.NewInt(rng.Uint64())))
		for range rng.IntN(32) {
			slot := concat(k, random(32)...)
			v := random(1 + rng.IntN(32))
			v[0] |= 1
			source.Update(slot, v)
			values[string(slot)] = v
		}
	}
	root := source.Hash()
	byHash := nodesByHash(t, source)
	decoded := map[common.Hash]bool{}
	resolve := func(path []byte, h common.Hash, storage bool) (Node, error) {
		enc, ok := byHash[h]
		require.True(t, ok)
		if !decoded[h] {
			decoded[h] = true
			for i := range enc {
				flipped := slices.Clone(enc)
				flipped[i] ^= 1 << rng.IntN(8)
				_, _, _ = DecodeStateNode(flipped, len(path), storage)
			}
		}
		n, _, err := DecodeStateNode(enc, len(path), storage)
		return n, err
	}
	tr := NewInMemoryTrie(NewHashNode(root[:]))
	// In key order, so that the flips replay from the seed.
	for _, k := range slices.Sorted(maps.Keys(nonces)) {
		require.NoError(t, tr.Resolve(nibblizeKey([]byte(k)), resolve))
		acc, ok := tr.GetAccount([]byte(k))
		require.True(t, ok)
		require.Equal(t, nonces[k], acc.Nonce)
	}
	for _, k := range slices.Sorted(maps.Keys(values)) {
		require.NoError(t, tr.Resolve(nibblizeKey([]byte(k)), resolve))
		got, ok := tr.Get([]byte(k))
		require.True(t, ok)
		require.Equal(t, values[k], got)
	}
	require.Len(t, decoded, len(byHash))
}

// TestResolve: a trie known by its root's hash decodes, path by path, the
// nodes the resolver gives, through a branch a deletion leaves with two
// children too; each path through a node shared by hash holds its own copy.
func TestResolve(t *testing.T) {
	// Three accounts under distinct nibbles of the root, the first two with
	// equal storage.
	var keys [][]byte
	for i, seen := 0, map[byte]bool{}; len(keys) < 3; i++ {
		k := crypto.Keccak256([]byte{byte(i)})
		if !seen[k[0]>>4] {
			seen[k[0]>>4] = true
			keys = append(keys, k)
		}
	}
	slot := crypto.Keccak256([]byte("slot"))
	source := func() *Trie {
		tr := newEmpty()
		for _, k := range keys[:2] {
			tr.UpdateAccount(k, testAccount(1, uint256.Int{}))
			tr.Update(concat(k, slot...), []byte{1})
		}
		tr.UpdateAccount(keys[2], testAccount(2, uint256.Int{}))
		return tr
	}
	src := source()
	root, byHash := src.Hash(), nodesByHash(t, src)
	decoded := 0
	resolve := func(path []byte, h common.Hash, storage bool) (Node, error) {
		enc, ok := byHash[h]
		if !ok {
			return nil, nil
		}
		decoded++
		n, _, err := DecodeStateNode(enc, len(path), storage)
		return n, err
	}
	path := nibblizeKey

	tr := NewInMemoryTrie(NewHashNode(root[:]))
	_, ok := tr.GetAccount(keys[0])
	require.False(t, ok)
	require.NoError(t, tr.Resolve(path(keys[0]), resolve))
	acc, ok := tr.GetAccount(keys[0])
	require.True(t, ok)
	require.Equal(t, uint64(1), acc.Nonce)
	require.Equal(t, 2, decoded, "the root and the account's leaf")
	require.Equal(t, root[:], tr.RootNode.reference())
	_, ok = tr.Get(concat(keys[0], slot...))
	require.False(t, ok)

	for _, k := range keys[:2] {
		require.NoError(t, tr.Resolve(path(concat(k, slot...)), resolve))
	}
	require.Equal(t, 5, decoded, "each account's storage root, and the second account's leaf")
	tr.Update(concat(keys[0], slot...), []byte{2})
	v, ok := tr.Get(concat(keys[1], slot...))
	require.True(t, ok)
	require.Equal(t, []byte{1}, v)
	want := source()
	want.Update(concat(keys[0], slot...), []byte{2})
	require.Equal(t, want.Hash(), tr.Hash())

	tr = NewInMemoryTrie(NewHashNode(root[:]))
	require.NoError(t, tr.Resolve(path(keys[2]), resolve))
	tr.Delete(keys[2])
	_, ok = tr.GetAccount(keys[1])
	require.False(t, ok)
	require.NoError(t, tr.Resolve(path(keys[1]), resolve))
	_, ok = tr.GetAccount(keys[1])
	require.True(t, ok)
	want = source()
	want.Delete(keys[2])
	require.Equal(t, want.Hash(), tr.Hash())

	t.Run("lacking", func(t *testing.T) {
		tr := NewInMemoryTrie(NewHashNode(root[:]))
		lacking := func(path []byte, h common.Hash, storage bool) (Node, error) {
			if storage {
				return nil, nil
			}
			return resolve(path, h, storage)
		}
		require.NoError(t, tr.Resolve(path(concat(keys[0], slot...)), lacking))
		_, ok := tr.GetAccount(keys[0])
		require.True(t, ok)
		_, ok = tr.Get(concat(keys[0], slot...))
		require.False(t, ok)

		failing := errors.New("failing")
		err := tr.Resolve(path(concat(keys[0], slot...)), func([]byte, common.Hash, bool) (Node, error) { return nil, failing })
		require.ErrorIs(t, err, failing)
	})
}

// nibblizeKey expands each byte of k into two nibbles.
func nibblizeKey(k []byte) []byte {
	out := make([]byte, 0, 2*len(k))
	for _, b := range k {
		out = append(out, b/16, b%16)
	}
	return out
}
