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

package base_encoding

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes/solid"
)

func filled(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = seed + byte(i)
	}
	return b
}

func pqPayload(nValidators, nBuilders int) []byte {
	buf := binary.LittleEndian.AppendUint32(nil, 8)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(8+nValidators*solid.SizeValidatorPQRegistration))
	return append(buf, filled(nValidators*solid.SizeValidatorPQRegistration+nBuilders*solid.SizeBuilderPQRegistration, 1)...)
}

func TestSplitPQRegistrationsMatchesStrictDecode(t *testing.T) {
	const vLimit, bLimit = 3, 2
	valid := pqPayload(2, 1)
	withOffsets := func(first, mid uint32) []byte {
		p := slices.Clone(valid)
		binary.LittleEndian.PutUint32(p, first)
		binary.LittleEndian.PutUint32(p[4:], mid)
		return p
	}
	cases := map[string][]byte{
		"valid":                    valid,
		"empty lists":              pqPayload(0, 0),
		"validators at limit":      pqPayload(vLimit, 0),
		"validators over limit":    pqPayload(vLimit+1, 0),
		"builders at limit":        pqPayload(0, bLimit),
		"builders over limit":      pqPayload(0, bLimit+1),
		"nil":                      nil,
		"shorter than the offsets": valid[:7],
		"truncated":                valid[:len(valid)-1],
		"trailing byte":            append(slices.Clone(valid), 0),
		"first offset 4":           withOffsets(4, 8+2*solid.SizeValidatorPQRegistration),
		"first offset 12":          withOffsets(12, 8+2*solid.SizeValidatorPQRegistration),
		"second offset below 8":    withOffsets(8, 4),
		"second offset past end":   withOffsets(8, uint32(len(valid)+1)),
		"second offset at end":     withOffsets(8, uint32(len(valid))),
		"second offset off by one": withOffsets(8, 8+2*solid.SizeValidatorPQRegistration+1),
	}
	rng := rand.New(rand.NewSource(1))
	for i := range 200 {
		p := pqPayload(rng.Intn(5), rng.Intn(4))
		p = p[:max(0, len(p)-rng.Intn(3))]
		if len(p) >= 8 && i%2 == 0 {
			binary.LittleEndian.PutUint32(p[4:], uint32(rng.Intn(len(p)+3)))
		}
		cases[fmt.Sprintf("random %d", i)] = p
	}
	for name, payload := range cases {
		t.Run(name, func(t *testing.T) {
			want := solid.NewPQRegistrations(vLimit, bLimit).DecodeSSZ(payload, 0)
			_, _, got := SplitPQRegistrations(payload, vLimit, bLimit)
			require.Equal(t, want == nil, got == nil, "decode: %v, check: %v", want, got)
		})
	}
}

func TestCheckFullPQRegistrationsRowRejectsFlippedBits(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	lists := solid.NewPQRegistrations(1000, 10)
	for i := range 50 {
		v := &solid.ValidatorPQRegistration{ValidatorIndex: uint64(i)}
		rng.Read(v.PQData[:])
		lists.Validators.Append(v)
	}
	ssz, err := lists.EncodeSSZ(nil)
	require.NoError(t, err)
	encoder, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	row := append([]byte{PQRegistrationsRowFull}, encoder.EncodeAll(ssz, nil)...)
	require.NoError(t, CheckFullPQRegistrationsRow(row, 1000, 10))

	for _, pos := range []int{len(row) / 4, len(row) / 2, 3 * len(row) / 4, len(row) - 5, len(row) - 1} {
		flipped := slices.Clone(row)
		flipped[pos] ^= 1
		require.Error(t, CheckFullPQRegistrationsRow(flipped, 1000, 10), "bit flipped at %d of %d", pos, len(row))
	}
}
