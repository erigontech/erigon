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
	"crypto/sha256"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

// Vectors are computed by an SSZ reference written in Python from the PQ spec containers.
const (
	aggregationCommitteesSSZ       = "0x0c0000002c0000003400000001000000000000000200000000000000030000000000000004000000000000000900000000000000"
	aggregationCommitteesRoot      = "0x0c3b6ad2a3c5681fd93905ca38df914c8a9104346cbb12f804359ab4411fbb61"
	emptyAggregationCommitteesRoot = "0xf5a5fd42d16a20302798ef6ed309979b43003d2320d9f0e8ea9831a92759fb4b"
	aggregationWindowLen           = 2880
	aggregationWindowSHA256        = "0xa2363c7a1c6370da17a56c9ae71ae00d27407bbbfec919b9bc3dbc905f6ccaf2"
	aggregationWindowRoot          = "0xed76fb499c127cfbdb70a6cfe8605c3d7f50c70db6d19c30c1b79f54c9792c27"
)

func TestAggregationCommitteesSSZ(t *testing.T) {
	enc := hexutil.MustDecode(aggregationCommitteesSSZ)
	c := &AggregationCommittees{}
	require.NoError(t, c.DecodeSSZ(enc, int(clparams.IzarVersion)))
	require.Equal(t, [][]uint64{{1, 2, 3, 4}, {9}, {}}, c.Committees)
	require.Equal(t, len(enc), c.EncodingSizeSSZ())

	out, err := c.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, enc, out)

	root, err := c.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.HexToHash(aggregationCommitteesRoot), common.Hash(root))

	empty := &AggregationCommittees{}
	require.NoError(t, empty.DecodeSSZ(nil, int(clparams.IzarVersion)))
	require.Zero(t, empty.EncodingSizeSSZ())
	root, err = empty.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.HexToHash(emptyAggregationCommitteesRoot), common.Hash(root))
}

func TestAggregationCommitteesRejectsBadOffsets(t *testing.T) {
	for name, enc := range map[string]string{
		"short":             "0x0c00",
		"first not aligned": "0x0500000000",
		"past end":          "0x08000000ff000000",
		"decreasing":        "0x0c0000001c0000001400000000000000000000000000000000000000",
		"partial index":     "0x0400000001",
	} {
		t.Run(name, func(t *testing.T) {
			require.Error(t, (&AggregationCommittees{}).DecodeSSZ(hexutil.MustDecode(enc), int(clparams.IzarVersion)))
		})
	}
}

func TestAggregationCommitteeWindowSSZ(t *testing.T) {
	window := NewAggregationCommitteeWindow(96)
	for i := range window.Length() {
		committees := make([][]uint64, i%4)
		for j := range committees {
			for k := range j + 1 {
				committees[j] = append(committees[j], uint64(i*10+j*3+k))
			}
		}
		window.Set(i, &AggregationCommittees{Committees: committees})
	}
	enc, err := window.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Len(t, enc, aggregationWindowLen)
	require.Equal(t, aggregationWindowLen, window.EncodingSizeSSZ())
	sum := sha256.Sum256(enc)
	require.Equal(t, common.HexToHash(aggregationWindowSHA256), common.Hash(sum))
	root, err := window.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.HexToHash(aggregationWindowRoot), common.Hash(root))

	decoded := NewAggregationCommitteeWindow(96)
	require.NoError(t, decoded.DecodeSSZ(enc, int(clparams.IzarVersion)))
	root, err = decoded.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.HexToHash(aggregationWindowRoot), common.Hash(root))
}
