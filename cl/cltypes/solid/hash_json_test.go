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

package solid

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
)

func makeTestHashes(n int, seed byte) []common.Hash {
	hashes := make([]common.Hash, n)
	for i := range hashes {
		switch i {
		case 0:
			if seed == 0 {
				continue
			}
		case 1:
			if seed == 0 {
				for j := range hashes[i] {
					hashes[i][j] = 0xff
				}
				continue
			}
		}
		for j := range hashes[i] {
			hashes[i][j] = byte(i*31 + j*17 + int(seed))
		}
	}
	return hashes
}

func makeTestHashList(limit int, hashes []common.Hash) HashListSSZ {
	list := NewHashList(limit)
	for _, h := range hashes {
		list.Append(h)
	}
	return list
}

func makeTestHashVector(hashes []common.Hash) HashVectorSSZ {
	vec := NewHashVector(len(hashes))
	for i, h := range hashes {
		vec.Set(i, h)
	}
	return vec
}

type hashJSONItem interface {
	json.Marshaler
	EncodeSSZ([]byte) ([]byte, error)
	HashSSZ() ([32]byte, error)
}

func requireHashJSONParity(t *testing.T, expected []common.Hash, item hashJSONItem) {
	t.Helper()

	want, err := json.Marshal(expected)
	require.NoError(t, err)

	sszBefore, err := item.EncodeSSZ(nil)
	require.NoError(t, err)
	rootBefore, err := item.HashSSZ()
	require.NoError(t, err)

	direct, err := item.MarshalJSON()
	require.NoError(t, err)
	require.Equal(t, want, direct)

	viaJSON, err := json.Marshal(item)
	require.NoError(t, err)
	require.Equal(t, want, viaJSON)

	sszAfter, err := item.EncodeSSZ(nil)
	require.NoError(t, err)
	rootAfter, err := item.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, sszBefore, sszAfter)
	require.Equal(t, rootBefore, rootAfter)
}

func TestHashListMarshalJSONParity(t *testing.T) {
	for _, n := range []int{0, 1, 2, 3, 17, 33, 64, 257, 8192} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			hashes := makeTestHashes(n, 0)
			limit := max(n, 16)
			list := makeTestHashList(limit, hashes)
			requireHashJSONParity(t, hashes, list)

			decoded := NewHashList(limit)
			encoded, err := list.MarshalJSON()
			require.NoError(t, err)
			require.NoError(t, json.Unmarshal(encoded, decoded))
			require.Equal(t, list.Bytes(), decoded.Bytes())
			wantRoot, err := list.HashSSZ()
			require.NoError(t, err)
			gotRoot, err := decoded.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, wantRoot, gotRoot)
		})
	}
}

func TestHashVectorMarshalJSONParity(t *testing.T) {
	for _, n := range []int{0, 1, 2, 3, 17, 33, 64, 257, 8192} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			hashes := makeTestHashes(n, 0)
			vec := makeTestHashVector(hashes)
			requireHashJSONParity(t, hashes, vec)

			decoded := NewHashVector(n)
			encoded, err := vec.MarshalJSON()
			require.NoError(t, err)
			require.NoError(t, json.Unmarshal(encoded, decoded))
			require.Equal(t, vec.Bytes(), decoded.Bytes())
			wantRoot, err := vec.HashSSZ()
			require.NoError(t, err)
			gotRoot, err := decoded.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, wantRoot, gotRoot)
		})
	}
}

func TestHashJSONZeroAndNilBehavior(t *testing.T) {
	var zeroList hashList
	direct, err := zeroList.MarshalJSON()
	require.NoError(t, err)
	require.Equal(t, []byte("[]"), direct)
	viaJSON, err := json.Marshal(&zeroList)
	require.NoError(t, err)
	require.Equal(t, []byte("[]"), viaJSON)

	var nilList *hashList
	viaJSON, err = json.Marshal(nilList)
	require.NoError(t, err)
	require.Equal(t, []byte("null"), viaJSON)

	var nilListIface HashListSSZ
	viaJSON, err = json.Marshal(nilListIface)
	require.NoError(t, err)
	require.Equal(t, []byte("null"), viaJSON)

	var zeroVec hashVector
	direct, err = zeroVec.MarshalJSON()
	require.NoError(t, err)
	require.Equal(t, []byte("null"), direct)
	viaJSON, err = json.Marshal(zeroVec)
	require.NoError(t, err)
	require.Equal(t, []byte("null"), viaJSON)
	viaJSON, err = json.Marshal(&zeroVec)
	require.NoError(t, err)
	require.Equal(t, []byte("null"), viaJSON)

	var nilVec *hashVector
	viaJSON, err = json.Marshal(nilVec)
	require.NoError(t, err)
	require.Equal(t, []byte("null"), viaJSON)

	var nilVecIface HashVectorSSZ
	viaJSON, err = json.Marshal(nilVecIface)
	require.NoError(t, err)
	require.Equal(t, []byte("null"), viaJSON)

	emptyZeroCapList := NewHashList(0)
	requireHashJSONParity(t, []common.Hash{}, emptyZeroCapList)

	type wrapper struct {
		List    HashListSSZ   `json:"list"`
		Vector  HashVectorSSZ `json:"vector"`
		ZeroVec hashVector    `json:"zero_vec"`
	}
	w := wrapper{
		List:   makeTestHashList(4, makeTestHashes(2, 5)),
		Vector: makeTestHashVector(makeTestHashes(2, 9)),
	}
	gotStruct, err := json.Marshal(w)
	require.NoError(t, err)
	wantStruct, err := json.Marshal(struct {
		List    []common.Hash `json:"list"`
		Vector  []common.Hash `json:"vector"`
		ZeroVec []common.Hash `json:"zero_vec"`
	}{
		List:   makeTestHashes(2, 5),
		Vector: makeTestHashes(2, 9),
	})
	require.NoError(t, err)
	require.Equal(t, wantStruct, gotStruct)
}

func TestHashListMarshalJSONStaleCapacityAndTruncation(t *testing.T) {
	initial := makeTestHashes(8, 1)
	list := makeTestHashList(16, initial)

	list.Clear()
	requireHashJSONParity(t, []common.Hash{}, list)

	shorter := makeTestHashes(3, 7)
	for _, h := range shorter {
		list.Append(h)
	}
	require.Greater(t, len(list.(*hashList).u), list.Length()*length.Hash)
	requireHashJSONParity(t, shorter, list)

	dst := makeTestHashList(16, makeTestHashes(10, 2))
	src := makeTestHashList(16, makeTestHashes(2, 11))
	src.CopyTo(dst)
	require.Greater(t, len(dst.(*hashList).u), dst.Length()*length.Hash)
	requireHashJSONParity(t, makeTestHashes(2, 11), dst)

	shorterJSON, err := json.Marshal(makeTestHashes(1, 19))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(shorterJSON, dst))
	require.Greater(t, len(dst.(*hashList).u), dst.Length()*length.Hash)
	requireHashJSONParity(t, makeTestHashes(1, 19), dst)

	backing := make([]byte, 6*length.Hash)
	for i, h := range makeTestHashes(6, 23) {
		copy(backing[i*length.Hash:], h[:])
	}
	truncatedList := &hashList{u: backing, l: 2, c: 8}
	requireHashJSONParity(t, makeTestHashes(2, 23), truncatedList)

	truncatedVec := &hashVector{u: &hashList{u: backing, l: 2, c: 4}}
	requireHashJSONParity(t, makeTestHashes(2, 23), truncatedVec)
}

func TestHashJSONMarshalAllocs(t *testing.T) {
	for _, n := range []int{0, 1, 64, 256} {
		t.Run(fmt.Sprintf("list_%d", n), func(t *testing.T) {
			list := makeTestHashList(max(n, 16), makeTestHashes(n, 3))
			allocs := testing.AllocsPerRun(100, func() {
				out, err := list.MarshalJSON()
				if err != nil || len(out) == 0 {
					t.Fatal(err)
				}
			})
			require.Equal(t, float64(1), allocs)
		})

		t.Run(fmt.Sprintf("vector_%d", n), func(t *testing.T) {
			vec := makeTestHashVector(makeTestHashes(n, 3))
			allocs := testing.AllocsPerRun(100, func() {
				out, err := vec.MarshalJSON()
				if err != nil || len(out) == 0 {
					t.Fatal(err)
				}
			})
			require.Equal(t, float64(1), allocs)
		})
	}
}
