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

package v3

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// layer is one file of a layered store, by the name a report would print.
type layer struct {
	name string
	kv   map[string][]byte
}

// store reads its layers newest first, the way a domain resolves a key.
type store []layer

func (s store) read(key []byte) ([]byte, string, error) {
	for _, l := range s {
		if data, held := l.kv[string(key)]; held {
			return data, l.name, nil
		}
	}
	return nil, "", nil
}

func (s store) hold(layerName string, key, value []byte) store {
	for i := range s {
		if s[i].name == layerName {
			s[i].kv[string(key)] = value
			return s
		}
	}
	return append(s, layer{name: layerName, kv: map[string][]byte{string(key): value}})
}

const (
	aRecord    = "a record"
	aTombstone = ""
)

func accountKey(path ...byte) []byte {
	return NodeKey(tagAccountNode, nil, path, nil)
}

func childHash(nib int) []byte {
	hash := make([]byte, 32)
	hash[31] = byte(nib)
	return hash
}

func branchWithChildren(t *testing.T, path []byte, exts map[int][]byte) []byte {
	t.Helper()
	n := fork(path)
	for nib, ext := range exts {
		n.setStoredChild(nib, childHash(nib), ext)
	}
	data := encodeRecord(n, len(path), nil)
	require.NoError(t, Validate(data, len(path)))
	return data
}

func TestParseNodeKeyRecoversWhatNodeKeyBuilt(t *testing.T) {
	t.Parallel()
	var addrHash [32]byte
	addrHash[0] = 0xab
	path := []byte{1, 2, 3}

	tag, gotHash, gotPath, ok := ParseNodeKey(NodeKey(tagAccountNode, nil, path, nil))
	require.True(t, ok)
	require.Equal(t, tagAccountNode, tag)
	require.Empty(t, gotHash)
	require.Equal(t, path, gotPath)

	tag, gotHash, gotPath, ok = ParseNodeKey(StorageNodeKey(addrHash, path, nil))
	require.True(t, ok)
	require.Equal(t, tagStorageNode, tag)
	require.Equal(t, addrHash[:], gotHash)
	require.Equal(t, path, gotPath)
}

func TestAClaimedChildMissingFromEveryLayerIsReported(t *testing.T) {
	t.Parallel()
	parent := branchWithChildren(t, nil, map[int][]byte{1: nil, 2: nil})
	s := store{}.hold("newest.kv", accountKey(1), []byte(aRecord))

	broken, err := CheckClaims(accountKey(), parent, "newest.kv", s.read)
	require.NoError(t, err)
	require.Len(t, broken, 1)
	require.Equal(t, 2, broken[0].Nibble)
	require.Equal(t, SaidNothing, broken[0].ChildSaid)
	require.Equal(t, accountKey(2), broken[0].ChildKey)
}

func TestATombstoneBreaksAClaimExactlyAsAbsenceDoes(t *testing.T) {
	t.Parallel()
	parent := branchWithChildren(t, nil, map[int][]byte{1: nil, 2: nil})
	s := store{}.
		hold("newest.kv", accountKey(1), []byte(aTombstone)).
		hold("newest.kv", accountKey(2), nil)

	broken, err := CheckClaims(accountKey(), parent, "newest.kv", s.read)
	require.NoError(t, err)
	require.Len(t, broken, 2)
	require.Equal(t, SaidTombstone, broken[0].ChildSaid)
	require.Equal(t, SaidNothing, broken[1].ChildSaid)
}

func TestALeafChildIsNotAClaim(t *testing.T) {
	t.Parallel()
	n := fork(nil)
	n.setStoredChild(1, childHash(1), nil)
	n.setLeaf(2, PackPath(make([]byte, 63), nil), []byte("a leaf value"))
	parent := encodeRecord(n, 0, nil)
	require.NoError(t, Validate(parent, 0))
	s := store{}.hold("newest.kv", accountKey(1), []byte(aRecord))

	broken, err := CheckClaims(accountKey(), parent, "newest.kv", s.read)
	require.NoError(t, err)
	require.Empty(t, broken, "a leaf is stored inside its parent, so nothing is owed at its path")
}

func TestTheTopLayerAloneDecidesAClaim(t *testing.T) {
	t.Parallel()
	parent := branchWithChildren(t, nil, map[int][]byte{1: nil, 2: nil})
	beneath := layer{name: "older.kv", kv: map[string][]byte{
		string(accountKey(1)): []byte(aRecord),
		string(accountKey(2)): []byte(aRecord),
	}}

	silent := store{{name: "newest.kv", kv: map[string][]byte{}}, beneath}
	broken, err := CheckClaims(accountKey(), parent, "newest.kv", silent.read)
	require.NoError(t, err)
	require.Empty(t, broken, "absence above lets the layer beneath answer")

	deleting := store{{name: "newest.kv", kv: map[string][]byte{
		string(accountKey(2)): []byte(aTombstone),
	}}, beneath}
	broken, err = CheckClaims(accountKey(), parent, "newest.kv", deleting.read)
	require.NoError(t, err)
	require.Len(t, broken, 1)
	require.Equal(t, SaidTombstone, broken[0].ChildSaid)
	require.Equal(t, "newest.kv", broken[0].ChildLayer, "the report names the layer that answered")
}

func TestAClaimWithAnExtensionIsCheckedAtItsOwnDepth(t *testing.T) {
	t.Parallel()
	parent := branchWithChildren(t, []byte{3}, map[int][]byte{1: {0xa, 0xb}, 2: nil})
	s := store{}.
		hold("newest.kv", accountKey(3, 1, 0xa, 0xb), []byte(aRecord)).
		hold("newest.kv", accountKey(3, 2), []byte(aRecord))

	broken, err := CheckClaims(accountKey(3), parent, "newest.kv", s.read)
	require.NoError(t, err)
	require.Empty(t, broken, "the extension beside the hash is part of the child's path")
}

func TestARootExtensionIsCheckedAtItsOwnPath(t *testing.T) {
	t.Parallel()
	n := fork([]byte{5, 6})
	n.setStoredChild(5, childHash(5), nil)
	parent := encodeRecord(n, 0, nil)
	require.NoError(t, Validate(parent, 0))
	s := store{}.hold("newest.kv", accountKey(5, 6), []byte(aRecord))

	broken, err := CheckClaims(accountKey(), parent, "newest.kv", s.read)
	require.NoError(t, err)
	require.Empty(t, broken, "a root extension's one child sits at the extension, not at the nibble")
}

func TestARootExtensionWithNoChildRecordIsReported(t *testing.T) {
	t.Parallel()
	n := fork([]byte{5, 6})
	n.setStoredChild(5, childHash(5), nil)
	parent := encodeRecord(n, 0, nil)
	s := store{}.hold("newest.kv", accountKey(5), []byte(aRecord))

	broken, err := CheckClaims(accountKey(), parent, "newest.kv", s.read)
	require.NoError(t, err)
	require.Len(t, broken, 1)
	require.Equal(t, accountKey(5, 6), broken[0].ChildKey)
	require.Equal(t, 2, broken[0].ChildDepth)
	require.Equal(t, SaidNothing, broken[0].ChildSaid)
}

func TestATombstonedParentClaimsNothing(t *testing.T) {
	t.Parallel()
	broken, err := CheckClaims(accountKey(1), nil, "newest.kv", store{}.read)
	require.NoError(t, err)
	require.Empty(t, broken)

	broken, err = CheckClaims(accountKey(1), []byte{}, "newest.kv", store{}.read)
	require.NoError(t, err)
	require.Empty(t, broken)
}
