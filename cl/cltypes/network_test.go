// Copyright 2024 The Erigon Authors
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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/ssz"
)

var testMetadata = &cltypes.Metadata{
	SeqNumber: 99,
	Attnets:   [8]byte{1, 2, 3, 4, 5, 6, 7, 8},
}

var testPing = &cltypes.Ping{
	Id: 420,
}

var testBlockRangeRequest = &cltypes.BeaconBlocksByRangeRequest{
	StartSlot: 999,
	Count:     666,
}

var testStatus = &cltypes.Status{
	FinalizedEpoch: 666,
	HeadSlot:       94,
	HeadRoot:       common.HexToHash("a"),
	FinalizedRoot:  common.HexToHash("bbba"),
}

var testBlockRoot = &cltypes.Root{
	Root: common.HexToHash("a"),
}

var testLightClientUpdatesByRange = &cltypes.LightClientUpdatesByRangeRequest{
	StartPeriod: 100,
	Count:       10,
}

var testBlobRequestByRange = &cltypes.BlobsByRangeRequest{
	StartSlot: 100,
	Count:     10,
}

func TestMarshalNetworkTypes(t *testing.T) {
	cases := []ssz.EncodableSSZ{
		testMetadata,
		testPing,
		testBlockRangeRequest,
		testStatus,
		testBlockRoot,
		testLightClientUpdatesByRange,
		testBlobRequestByRange,
	}

	unmarshalDestinations := []ssz.EncodableSSZ{
		&cltypes.Metadata{},
		&cltypes.Ping{},
		&cltypes.BeaconBlocksByRangeRequest{},
		&cltypes.Status{},
		&cltypes.Root{},
		&cltypes.LightClientUpdatesByRangeRequest{},
		&cltypes.BlobsByRangeRequest{},
	}
	for i, tc := range cases {
		marshalledBytes, err := tc.EncodeSSZ(nil)
		require.NoError(t, err)
		require.Equal(t, len(marshalledBytes), tc.EncodingSizeSSZ())
		require.NoError(t, unmarshalDestinations[i].DecodeSSZ(marshalledBytes, int(clparams.CapellaVersion)))
	}
}

func TestMetadataDecodeAcceptsOnlyItsVersionSizes(t *testing.T) {
	for size := range 27 {
		err := (&cltypes.Metadata{}).DecodeSSZ(make([]byte, size), 0)
		switch {
		case size == 16 || size == 17 || size == 24 || size == 25:
			require.NoError(t, err, "size %d", size)
		case size > 25:
			require.ErrorIs(t, err, ssz.ErrTrailingBytes, "size %d", size)
		default:
			require.ErrorIs(t, err, ssz.ErrLowBufferSize, "size %d", size)
		}
	}
}

func TestMetadataWireLayouts(t *testing.T) {
	const base = "0102030405060708090a000000000000"
	const custody = "1112131415161718"
	cgc := uint64(0x1817161514131211)
	syncnets := [1]byte{0x0f}
	for _, tt := range []struct {
		name     string
		wire     string
		syncnets *[1]byte
		cgc      *uint64
	}{
		{"v1", base, nil, nil},
		{"v2", base + "0f", &syncnets, nil},
		{"v3", base + "0f" + custody, &syncnets, &cgc},
		{"v4", base + custody, nil, &cgc},
	} {
		t.Run(tt.name, func(t *testing.T) {
			metadata := cltypes.Metadata{Syncnets: &[1]byte{1}, CustodyGroupCount: new(uint64)}
			raw := common.Hex2Bytes(tt.wire)
			require.NoError(t, metadata.DecodeSSZ(raw, 0))
			require.Equal(t, cltypes.Metadata{
				SeqNumber:         0x0807060504030201,
				Attnets:           [8]byte{9, 10},
				Syncnets:          tt.syncnets,
				CustodyGroupCount: tt.cgc,
			}, metadata)
			require.Equal(t, len(raw), metadata.EncodingSizeSSZ())
			encoded, err := metadata.EncodeSSZ(nil)
			require.NoError(t, err)
			require.Equal(t, raw, encoded)
		})
	}
}
