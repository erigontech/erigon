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

package cltypes_test

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	ssz2 "github.com/erigontech/erigon/cl/ssz"
	"github.com/erigontech/erigon/common/ssz"
)

const (
	ethSSZSpecsZeroSet       = "000000000000000018000000180000000000000000000000"
	ethSSZSpecsRankedSet     = "090000000000000018000000d00000000110000000000000e803000000000000e103000000000000da03000000000000d303000000000000cc03000000000000c503000000000000be03000000000000b703000000000000b003000000000000a903000000000000a2030000000000009b0300000000000094030000000000008d0300000000000086030000000000007f03000000000000780300000000000071030000000000006a0300000000000063030000000000005c0300000000000055030000000000004e0300000000000002000000000000000300000000000000050000000000000008000000000000000d00000000000000"
	ethSSZSpecsSingleSet     = "0a00000000000000180000001800000001000000000000000700000000000000"
	ethSSZSpecsHighSet       = "0b000000000000001800000040000000050000000000008000000000000100000000000000000000030000000000000002000000000000000100000000000000"
	ethSSZSpecsZeroSets      = "0c000000240000003c000000" + ethSSZSpecsZeroSet + ethSSZSpecsZeroSet + ethSSZSpecsZeroSet
	ethSSZSpecsMixedSets     = "0c0000000401000024010000" + ethSSZSpecsRankedSet + ethSSZSpecsSingleSet + ethSSZSpecsHighSet
	ethSSZSpecsZeroSetsRoot  = "fe5c032211957bcbab41ed94e77b2d7d57486b800f9bb3d5cf967df8a630d818"
	ethSSZSpecsMixedSetsRoot = "aa9b58bf8aef63559bb38d00fc6408682fa527e88000f5c1965fa3ba34dd91ba"
	ethSSZSpecsFullCoreRoot  = "941506d1fba39e5998553955044759d754c5b4b9b2b5644f7d4e32933f7b3c83"
	testAttestingSetLimit    = 1 << 14
	ethSSZSpecsSingleSetRoot = "31b39961ca6c759baf6c89d76c93040567b5d0ee2615b7cb23ff996e7cbaccaf"
	ethSSZSpecsRankedSetRoot = "396abd9a9513fdebb11b613cd83fad89636b8ee193601e322e6d91038f570595"
	ethSSZSpecsZeroSetRoot   = "436412d07cd1b125d2cbc9b23b29206e4ce733c6c597fba3d8b6d874cc67dabd"
)

func testAttestingSet(epoch uint64, core, orbit []uint64, candidates uint64) *cltypes.AttestingSet {
	set := cltypes.NewAttestingSet()
	set.Epoch = epoch
	for _, index := range core {
		set.Core.Append(index)
	}
	for _, index := range orbit {
		set.Orbit.Append(index)
	}
	set.OrbitCandidateCount = candidates
	return set
}

func rankedCore() []uint64 {
	core := make([]uint64, 23)
	for i := range core {
		core[i] = uint64(1000 - 7*i)
	}
	return core
}

func mixedAttestingSets() []*cltypes.AttestingSet {
	return []*cltypes.AttestingSet{
		testAttestingSet(9, rankedCore(), []uint64{2, 3, 5, 8, 13}, 4097),
		testAttestingSet(10, nil, []uint64{7}, 1),
		testAttestingSet(11, []uint64{1 << 40, 0, 3, 2, 1}, nil, 1<<63+5),
	}
}

func requireSSZ(t *testing.T, value ssz2.HashableSizedObjectSSZ, wantSSZ, wantRoot string) {
	t.Helper()
	encoded, err := value.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, wantSSZ, hex.EncodeToString(encoded))
	require.Equal(t, len(wantSSZ)/2, value.EncodingSizeSSZ())
	root, err := value.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantRoot, hex.EncodeToString(root[:]))
}

func fromHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	require.NoError(t, err)
	return b
}

func TestAttestingSetMatchesEthSSZSpecs(t *testing.T) {
	mixed := mixedAttestingSets()
	for _, c := range []struct {
		name      string
		set       *cltypes.AttestingSet
		ssz, root string
	}{
		{"zero", cltypes.NewAttestingSet(), ethSSZSpecsZeroSet, ethSSZSpecsZeroSetRoot},
		{"ranked", mixed[0], ethSSZSpecsRankedSet, ethSSZSpecsRankedSetRoot},
		{"single", mixed[1], ethSSZSpecsSingleSet, ethSSZSpecsSingleSetRoot},
		{"high", mixed[2], ethSSZSpecsHighSet, "0a0eb5a30e1d7a1516118b8f1a3fd4991dc84060acf96a37a6404d3aef4bb51c"},
	} {
		t.Run(c.name, func(t *testing.T) {
			requireSSZ(t, c.set, c.ssz, c.root)

			input := fromHex(t, c.ssz)
			decoded := &cltypes.AttestingSet{}
			require.NoError(t, decoded.DecodeSSZ(input, int(clparams.IzarVersion)))
			clear(input)
			requireSSZ(t, decoded, c.ssz, c.root)
		})
	}
}

func TestAttestingSetsMatchesEthSSZSpecs(t *testing.T) {
	sets := cltypes.NewAttestingSets()
	require.Equal(t, 3, sets.Length())
	requireSSZ(t, sets, ethSSZSpecsZeroSets, ethSSZSpecsZeroSetsRoot)

	for i, set := range mixedAttestingSets() {
		sets.Set(i, set)
	}
	requireSSZ(t, sets, ethSSZSpecsMixedSets, ethSSZSpecsMixedSetsRoot)

	decoded := cltypes.NewAttestingSets()
	require.NoError(t, decoded.DecodeSSZ(fromHex(t, ethSSZSpecsMixedSets), int(clparams.IzarVersion)))
	requireSSZ(t, decoded, ethSSZSpecsMixedSets, ethSSZSpecsMixedSetsRoot)
}

func TestAttestingSetsReplacingInACopyKeepsTheSource(t *testing.T) {
	source := cltypes.NewAttestingSets()
	for i, set := range mixedAttestingSets() {
		source.Set(i, set)
	}
	requireSSZ(t, source, ethSSZSpecsMixedSets, ethSSZSpecsMixedSetsRoot)

	copied := cltypes.NewAttestingSets()
	source.CopyTo(copied)
	requireSSZ(t, copied, ethSSZSpecsMixedSets, ethSSZSpecsMixedSetsRoot)

	copied.Set(1, testAttestingSet(13, []uint64{4}, nil, 0))
	requireSSZ(t, source, ethSSZSpecsMixedSets, ethSSZSpecsMixedSetsRoot)
	require.Equal(t, uint64(13), copied.Get(1).Epoch)

	require.NoError(t, copied.DecodeSSZ(fromHex(t, ethSSZSpecsZeroSets), int(clparams.IzarVersion)))
	requireSSZ(t, copied, ethSSZSpecsZeroSets, ethSSZSpecsZeroSetsRoot)
	requireSSZ(t, source, ethSSZSpecsMixedSets, ethSSZSpecsMixedSetsRoot)
}

func attestingSetSSZ(coreOffset, orbitOffset uint32, tail int) []byte {
	buf := make([]byte, 8, 24+tail)
	buf = binary.LittleEndian.AppendUint32(buf, coreOffset)
	buf = binary.LittleEndian.AppendUint32(buf, orbitOffset)
	return append(buf, make([]byte, 8+tail)...)
}

func TestAttestingSetListLimit(t *testing.T) {
	indices := make([]uint64, testAttestingSetLimit)
	for i := range indices {
		indices[i] = uint64(i)
	}
	full := testAttestingSet(12, indices, nil, 0)
	root, err := full.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, ethSSZSpecsFullCoreRoot, hex.EncodeToString(root[:]))
	encoded, err := full.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, 24+8*testAttestingSetLimit, len(encoded))
	require.NoError(t, cltypes.NewAttestingSet().DecodeSSZ(encoded, int(clparams.IzarVersion)))
	fullOrbit, err := testAttestingSet(12, nil, indices, 0).EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, cltypes.NewAttestingSet().DecodeSSZ(fullOrbit, int(clparams.IzarVersion)))

	over := append(slices.Clone(indices), 0)
	for name, set := range map[string]*cltypes.AttestingSet{
		"core":  testAttestingSet(12, over, nil, 0),
		"orbit": testAttestingSet(12, nil, over, 0),
	} {
		_, err := set.EncodeSSZ(nil)
		require.ErrorContains(t, err, "exceeds limit", name)
		sets := cltypes.NewAttestingSets()
		sets.Set(2, set)
		_, err = sets.EncodeSSZ(nil)
		require.ErrorContains(t, err, "exceeds limit", name)
	}

	tail := 8 * (testAttestingSetLimit + 1)
	for name, input := range map[string][]byte{
		"core":  attestingSetSSZ(24, uint32(24+tail), tail),
		"orbit": attestingSetSSZ(24, 24, tail),
	} {
		err := cltypes.NewAttestingSet().DecodeSSZ(input, int(clparams.IzarVersion))
		require.ErrorContains(t, err, "exceeds limit", name)
	}
}

func TestAttestingSetRejectsMalformedSSZ(t *testing.T) {
	for _, c := range []struct {
		name  string
		input []byte
		want  error
	}{
		{"shorter than the fixed part", attestingSetSSZ(24, 24, 0)[:23], ssz.ErrLowBufferSize},
		{"gap before core", attestingSetSSZ(32, 32, 8), ssz.ErrFirstOffset},
		{"core overlaps the fixed part", attestingSetSSZ(16, 24, 0), ssz.ErrFirstOffset},
		{"orbit offset before core", attestingSetSSZ(24, 20, 0), ssz.ErrOffsetOrder},
		{"orbit offset past the end", attestingSetSSZ(24, 40, 8), ssz.ErrOffsetPastEnd},
	} {
		err := cltypes.NewAttestingSet().DecodeSSZ(c.input, int(clparams.IzarVersion))
		require.ErrorIs(t, err, c.want, c.name)
	}
	err := cltypes.NewAttestingSet().DecodeSSZ(attestingSetSSZ(24, 24, 7), int(clparams.IzarVersion))
	require.ErrorContains(t, err, "invalid uint64 list byte length")
}

func TestAttestingSetsRejectsMalformedSSZ(t *testing.T) {
	zero := fromHex(t, ethSSZSpecsZeroSet)
	vector := func(offsets ...uint32) []byte {
		var buf []byte
		for _, offset := range offsets {
			buf = binary.LittleEndian.AppendUint32(buf, offset)
		}
		for range offsets {
			buf = append(buf, zero...)
		}
		return buf
	}
	gapInsideElement := slices.Concat(vector(12, 36, 60)[:60], attestingSetSSZ(32, 32, 8))
	for _, c := range []struct {
		name  string
		input []byte
		want  error
	}{
		{"truncated offset table", vector(12, 36, 60)[:11], ssz.ErrBadOffset},
		{"two elements", vector(8, 32), ssz.ErrBadOffset},
		{"four elements", vector(16, 40, 64, 88), ssz.ErrBadOffset},
		{"offsets out of order", vector(12, 60, 36), ssz.ErrBadOffset},
		{"offset past the end", vector(12, 36, 200), ssz.ErrBadOffset},
		{"gap inside an element", gapInsideElement, ssz.ErrFirstOffset},
	} {
		err := cltypes.NewAttestingSets().DecodeSSZ(c.input, int(clparams.IzarVersion))
		require.ErrorIs(t, err, c.want, c.name)
	}
}

func TestAttestingSetJSON(t *testing.T) {
	const want = `{"epoch":"10","core":[],"orbit":["7"],"orbit_candidate_count":"1"}`
	got, err := json.Marshal(mixedAttestingSets()[1])
	require.NoError(t, err)
	require.JSONEq(t, want, string(got))
}

func TestAttestingSetJSONIntoZeroValue(t *testing.T) {
	encoded, err := json.Marshal(mixedAttestingSets()[0])
	require.NoError(t, err)
	decoded := &cltypes.AttestingSet{}
	require.NoError(t, json.Unmarshal(encoded, decoded))
	requireSSZ(t, decoded, ethSSZSpecsRankedSet, ethSSZSpecsRankedSetRoot)
}

func TestAttestingSetJSONEmptyListsKeepTheLimit(t *testing.T) {
	decoded := &cltypes.AttestingSet{}
	require.NoError(t, json.Unmarshal([]byte(`{"epoch":"10","core":[],"orbit":[],"orbit_candidate_count":"1"}`), decoded))
	decoded.Orbit.Append(7)
	requireSSZ(t, decoded, ethSSZSpecsSingleSet, ethSSZSpecsSingleSetRoot)
}

func TestAttestingSetJSONRejectsNullLists(t *testing.T) {
	for _, input := range []string{
		`{"epoch":"1","core":null,"orbit":[],"orbit_candidate_count":"0"}`,
		`{"epoch":"1","core":[],"orbit":null,"orbit_candidate_count":"0"}`,
	} {
		err := json.Unmarshal([]byte(input), cltypes.NewAttestingSet())
		require.ErrorContains(t, err, "requires core and orbit", input)
	}
}

func TestAttestingSetJSONReplacesAReusedValue(t *testing.T) {
	reused := mixedAttestingSets()[0]
	require.NoError(t, json.Unmarshal([]byte(`{}`), reused))
	requireSSZ(t, reused, ethSSZSpecsZeroSet, ethSSZSpecsZeroSetRoot)
}

func TestAttestingSetJSONOverLimitKeepsTheValue(t *testing.T) {
	over := "[" + strings.Repeat(`"0",`, testAttestingSetLimit) + `"0"]`
	reused := mixedAttestingSets()[0]
	for _, input := range []string{
		`{"epoch":"1","core":` + over + `,"orbit":[],"orbit_candidate_count":"0"}`,
		`{"epoch":"1","core":[],"orbit":` + over + `,"orbit_candidate_count":"0"}`,
	} {
		err := json.Unmarshal([]byte(input), reused)
		require.ErrorContains(t, err, "exceeds limit: 16385 > 16384")
		requireSSZ(t, reused, ethSSZSpecsRankedSet, ethSSZSpecsRankedSetRoot)
	}
}
