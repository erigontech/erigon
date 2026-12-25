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
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
)

func mustDecodeHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	require.NoError(t, err)
	return b
}

func seq(start, end uint64) []uint64 {
	out := make([]uint64, end-start)
	for i := range out {
		out[i] = start + uint64(i)
	}
	return out
}

func TestAttestingSetIndicesVectorsAndBounds(t *testing.T) {
	cases := []struct {
		values []uint64
		root   string
	}{
		{nil, "f5a5fd42d16a20302798ef6ed309979b43003d2320d9f0e8ea9831a92759fb4b"},
		{[]uint64{0}, "e832d263aaa8f9417d9f45a702834f6961ee7b15ad4d3d27f2b0f4fe79d33031"},
		{[]uint64{1, 2, 3, 4}, "95a2f252ed2659ccf75e8821f05757c4663fce68e89d0290abf5c33d772935ae"},
		{[]uint64{10, 20, 30, 40, 50}, "4beb56e585a77d0409511a18ecd079108ac2fcb6491f1d31a7c74a5a67f82ef4"},
		{seq(0, 25), "0431675401f5a5ac67d62057a45c5a048b39818afe81844829bfa913be26a592"},
		{seq(0, 90), "761378f545e571dbd1eda6eb93d6cd6c3142c772a9249757ba1ebe598060b42f"},
	}
	for _, tc := range cases {
		list := NewAttestingSetIndices(DefaultAttestingSetLimit, tc.values...)
		enc, err := list.EncodeSSZ(nil)
		require.NoError(t, err)
		require.Equal(t, len(tc.values)*8, len(enc))
		require.Equal(t, len(enc), list.EncodingSizeSSZ())

		root, err := list.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, common.HexToHash(tc.root), common.Hash(root))

		decoded := NewAttestingSetIndices(DefaultAttestingSetLimit)
		require.NoError(t, decoded.DecodeSSZ(enc, 0))
		require.Equal(t, len(tc.values), decoded.Length())
		for i, v := range tc.values {
			require.Equal(t, v, decoded.Get(i))
		}

		js, err := json.Marshal(list)
		require.NoError(t, err)
		fromJS := NewAttestingSetIndices(DefaultAttestingSetLimit)
		require.NoError(t, json.Unmarshal(js, fromJS))
		require.Equal(t, len(tc.values), fromJS.Length())
	}

	small := NewAttestingSetIndices(2)
	require.Error(t, small.DecodeSSZ(make([]byte, 24), 0))
	require.Error(t, small.DecodeSSZ(make([]byte, 7), 0))
	require.Error(t, json.Unmarshal([]byte(`["1","2","3"]`), small))
	small.Append(1)
	small.Append(2)
	small.Append(3)
	_, err := small.EncodeSSZ(nil)
	require.Error(t, err)
	_, err = small.HashSSZ()
	require.Error(t, err)
}

func TestAttestingSetVectorAndCanonicalOffsets(t *testing.T) {
	wantSSZ := mustDecodeHex(t, "070000000000000018000000400000002a0000000000000005000000000000000200000000000000090000000000000001000000000000000700000000000000030000000000000008000000000000000c000000000000001300000000000000")
	wantRoot := common.HexToHash("bd44f018110a4b227d768ed0f632ba6f0c8d0a668884e931e1d37ab20e97a746")

	set := NewAttestingSet(
		7,
		NewAttestingSetIndices(DefaultAttestingSetLimit, 5, 2, 9, 1, 7),
		NewAttestingSetIndices(DefaultAttestingSetLimit, 3, 8, 12, 19),
		42,
	)
	enc, err := set.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, wantSSZ, enc)
	require.Equal(t, len(wantSSZ), set.EncodingSizeSSZ())

	root, err := set.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantRoot, common.Hash(root))

	decoded := NewAttestingSet(0, NewAttestingSetIndices(DefaultAttestingSetLimit), NewAttestingSetIndices(DefaultAttestingSetLimit), 0)
	require.NoError(t, decoded.DecodeSSZ(enc, 0))
	require.Equal(t, uint64(7), decoded.Epoch)
	require.Equal(t, uint64(42), decoded.OrbitCandidateCount)
	require.Equal(t, 5, decoded.Core.Length())
	require.Equal(t, 4, decoded.Orbit.Length())

	badCoreOffset := append([]byte(nil), enc...)
	binary.LittleEndian.PutUint32(badCoreOffset[8:12], 25)
	require.Error(t, decoded.DecodeSSZ(badCoreOffset, 0))

	badOrbitBeforeCore := append([]byte(nil), enc...)
	binary.LittleEndian.PutUint32(badOrbitBeforeCore[12:16], 20)
	require.Error(t, decoded.DecodeSSZ(badOrbitBeforeCore, 0))

	badOrbitPastEnd := append([]byte(nil), enc...)
	binary.LittleEndian.PutUint32(badOrbitPastEnd[12:16], uint32(len(enc)+8))
	require.Error(t, decoded.DecodeSSZ(badOrbitPastEnd, 0))

	require.Error(t, decoded.DecodeSSZ(enc[:23], 0))

	js, err := json.Marshal(set)
	require.NoError(t, err)
	fromJS := NewAttestingSet(0, NewAttestingSetIndices(DefaultAttestingSetLimit), NewAttestingSetIndices(DefaultAttestingSetLimit), 0)
	require.NoError(t, json.Unmarshal(js, fromJS))
	fromJSRoot, err := fromJS.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantRoot, common.Hash(fromJSRoot))

	cpy := set.Copy()
	cpy.Core.Set(0, 999)
	require.Equal(t, uint64(5), set.Core.Get(0))
}

func TestAttestingSetsVectorAndCanonicalOffsets(t *testing.T) {
	wantSSZ := mustDecodeHex(t, "0c000000240000007c000000000000000000000018000000180000000000000000000000010000000000000018000000400000002a0000000000000005000000000000000200000000000000090000000000000001000000000000000700000000000000030000000000000008000000000000000c00000000000000020000000000000018000000c0000000e80300000000000000000000000000000100000000000000020000000000000003000000000000000400000000000000050000000000000006000000000000000700000000000000080000000000000009000000000000000a000000000000000b000000000000000c000000000000000d000000000000000e000000000000000f0000000000000010000000000000001100000000000000120000000000000013000000000000001400000000000000640000000000000065000000000000006600000000000000670000000000000068000000000000006900000000000000")
	wantRoot := common.HexToHash("47a5f8bc6a46509e0b264520324fc5729080e5e97bc8c0d6092e13e7d142fad5")

	sets := NewAttestingSets(DefaultAttestingSetEpochs, DefaultAttestingSetLimit)
	sets.Set(0, NewAttestingSet(0, NewAttestingSetIndices(DefaultAttestingSetLimit), NewAttestingSetIndices(DefaultAttestingSetLimit), 0))
	sets.Set(1, NewAttestingSet(1, NewAttestingSetIndices(DefaultAttestingSetLimit, 5, 2, 9, 1, 7), NewAttestingSetIndices(DefaultAttestingSetLimit, 3, 8, 12), 42))
	sets.Set(2, NewAttestingSet(2, NewAttestingSetIndices(DefaultAttestingSetLimit, seq(0, 21)...), NewAttestingSetIndices(DefaultAttestingSetLimit, seq(100, 106)...), 1000))

	enc, err := sets.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, wantSSZ, enc)
	require.Equal(t, len(wantSSZ), sets.EncodingSizeSSZ())

	root, err := sets.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantRoot, common.Hash(root))

	decoded := NewAttestingSets(DefaultAttestingSetEpochs, DefaultAttestingSetLimit)
	require.NoError(t, decoded.DecodeSSZ(enc, 0))
	decodedRoot, err := decoded.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantRoot, common.Hash(decodedRoot))

	badFirst := append([]byte(nil), enc...)
	binary.LittleEndian.PutUint32(badFirst[0:4], 16)
	require.Error(t, decoded.DecodeSSZ(badFirst, 0))

	badOrder := append([]byte(nil), enc...)
	binary.LittleEndian.PutUint32(badOrder[8:12], 0x20)
	require.Error(t, decoded.DecodeSSZ(badOrder, 0))

	badEnd := append([]byte(nil), enc...)
	binary.LittleEndian.PutUint32(badEnd[8:12], uint32(len(enc)+4))
	require.Error(t, decoded.DecodeSSZ(badEnd, 0))

	require.Error(t, decoded.DecodeSSZ(enc[:11], 0))

	js, err := json.Marshal(sets)
	require.NoError(t, err)
	fromJS := NewAttestingSets(DefaultAttestingSetEpochs, DefaultAttestingSetLimit)
	require.NoError(t, json.Unmarshal(js, fromJS))
	fromJSRoot, err := fromJS.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantRoot, common.Hash(fromJSRoot))

	require.Error(t, json.Unmarshal([]byte(`[]`), fromJS))

	cpy := sets.Copy()
	cpy.Get(1).Epoch = 99
	cpy.Get(1).Core.Set(0, 777)
	require.Equal(t, uint64(1), sets.Get(1).Epoch)
	require.Equal(t, uint64(5), sets.Get(1).Core.Get(0))
}

func filledAttestingSets(count, limit int, firstEpoch uint64) *AttestingSets {
	sets := NewAttestingSets(count, limit)
	for i := range count {
		epoch := firstEpoch + uint64(i)
		core := NewAttestingSetIndices(limit, epoch, epoch+1)
		orbit := NewAttestingSetIndices(limit, epoch+2, epoch+3)
		sets.Set(i, NewAttestingSet(epoch, core, orbit, epoch+4))
	}
	return sets
}

func attestingSetsForms(t *testing.T, sets *AttestingSets) (root common.Hash, enc, js []byte) {
	t.Helper()
	root, err := sets.HashSSZ()
	require.NoError(t, err)
	enc, err = sets.EncodeSSZ(nil)
	require.NoError(t, err)
	js, err = json.Marshal(sets)
	require.NoError(t, err)
	return root, enc, js
}

func TestAttestingSetsRejectedInputKeepsTheValue(t *testing.T) {
	const limit = 2
	wantRoot, wantSSZ, wantJSON := attestingSetsForms(t, filledAttestingSets(DefaultAttestingSetEpochs, limit, 10))

	other := filledAttestingSets(DefaultAttestingSetEpochs, DefaultAttestingSetLimit, 20)
	overCore, overOrbit := other.Copy(), other.Copy()
	overCore.Get(2).Core.Append(99)
	overOrbit.Get(2).Orbit.Append(99)
	_, otherSSZ, otherJSON := attestingSetsForms(t, other)
	_, overCoreSSZ, overCoreJSON := attestingSetsForms(t, overCore)
	_, overOrbitSSZ, overOrbitJSON := attestingSetsForms(t, overOrbit)
	_, twoSSZ, twoJSON := attestingSetsForms(t, filledAttestingSets(2, DefaultAttestingSetLimit, 20))
	_, fourSSZ, fourJSON := attestingSetsForms(t, filledAttestingSets(4, DefaultAttestingSetLimit, 20))
	withElement := func(index int, element string) []byte {
		var elements []json.RawMessage
		require.NoError(t, json.Unmarshal(otherJSON, &elements))
		elements[index] = json.RawMessage(element)
		js, err := json.Marshal(elements)
		require.NoError(t, err)
		return js
	}

	decodeSSZ := func(sets *AttestingSets, input []byte) error { return sets.DecodeSSZ(input, 0) }
	decodeJSON := func(sets *AttestingSets, input []byte) error { return json.Unmarshal(input, sets) }
	for _, tc := range []struct {
		name   string
		decode func(*AttestingSets, []byte) error
		valid  []byte
		input  []byte
	}{
		{"ssz/two_sets", decodeSSZ, wantSSZ, twoSSZ},
		{"ssz/four_sets", decodeSSZ, wantSSZ, fourSSZ},
		{"ssz/truncated_last_set", decodeSSZ, wantSSZ, otherSSZ[:len(otherSSZ)-1]},
		{"ssz/over_limit_core", decodeSSZ, wantSSZ, overCoreSSZ},
		{"ssz/over_limit_orbit", decodeSSZ, wantSSZ, overOrbitSSZ},
		{"json/null", decodeJSON, wantJSON, []byte("null")},
		{"json/two_sets", decodeJSON, wantJSON, twoJSON},
		{"json/four_sets", decodeJSON, wantJSON, fourJSON},
		{"json/null_set", decodeJSON, wantJSON, withElement(1, "null")},
		{"json/malformed_last_set", decodeJSON, wantJSON, withElement(2, `{"epoch":"22","core":["x"],"orbit":[],"orbit_candidate_count":"0"}`)},
		{"json/over_limit_core", decodeJSON, wantJSON, overCoreJSON},
		{"json/over_limit_orbit", decodeJSON, wantJSON, overOrbitJSON},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sets := NewAttestingSets(DefaultAttestingSetEpochs, limit)
			require.NoError(t, tc.decode(sets, tc.valid))
			root, _, _ := attestingSetsForms(t, sets)
			require.Equal(t, wantRoot, root)

			require.Error(t, tc.decode(sets, tc.input))

			root, enc, js := attestingSetsForms(t, sets)
			require.Equal(t, wantRoot, root)
			require.Equal(t, wantSSZ, enc)
			require.Equal(t, wantJSON, js)
		})
	}
}

func TestAttestingSetsCopiesAreIndependent(t *testing.T) {
	const limit = 2
	_, _, otherJSON := attestingSetsForms(t, filledAttestingSets(DefaultAttestingSetEpochs, limit, 20))
	for _, tc := range []struct {
		name     string
		copySets func(*AttestingSets) *AttestingSets
	}{
		{"Copy", (*AttestingSets).Copy},
		{"CopyTo", func(src *AttestingSets) *AttestingSets {
			dst := filledAttestingSets(DefaultAttestingSetEpochs, DefaultAttestingSetLimit, 30)
			src.CopyTo(dst)
			return dst
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := filledAttestingSets(DefaultAttestingSetEpochs, limit, 10)
			wantRoot, wantSSZ, _ := attestingSetsForms(t, src)
			requireSource := func() {
				t.Helper()
				root, enc, _ := attestingSetsForms(t, src)
				require.Equal(t, wantRoot, root)
				require.Equal(t, wantSSZ, enc)
			}

			dst := tc.copySets(src)
			_, enc, _ := attestingSetsForms(t, dst)
			require.Equal(t, wantSSZ, enc)
			require.Equal(t, limit, dst.Limit())

			require.NoError(t, json.Unmarshal(otherJSON, dst))
			requireSource()

			dst = tc.copySets(src)
			for i := range dst.Length() {
				set := dst.Get(i)
				set.Epoch++
				set.Core.Set(0, 99)
				set.Orbit.Set(0, 99)
				set.OrbitCandidateCount++
			}
			requireSource()
		})
	}
}
