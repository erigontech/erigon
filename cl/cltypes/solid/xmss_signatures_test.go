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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

func TestXMSSSignaturesSSZAndRoots(t *testing.T) {
	// Independent Python SSZ vectors for ProgressiveList[XMSSSignature].
	vectors := []struct {
		count int
		root  string
	}{
		{0, "0xf5a5fd42d16a20302798ef6ed309979b43003d2320d9f0e8ea9831a92759fb4b"},
		{1, "0xd9e793bd65a73eee7bed43cdc4e6537ed8cd13ad3c6c952cbd02b3ec876e7ffe"},
		{2, "0x0e0c384721366429fcd089d8b1c4c6931907f5edd9125231b4ca93487969e953"},
		{5, "0xcfbd296b19109abda9dfe40f20a81d1ff86f2e3be6e7577baf661012a6e90439"},
	}

	for _, vec := range vectors {
		list := NewXMSSSignatures(DefaultXMSSSignaturesLimit)
		var expectedBytes []byte
		for i := range vec.count {
			var sig XMSSSignature
			copy(sig[:], pqFill(clparams.XMSSSignatureSize, byte(0x10+i*7)))
			list.Append(&sig)
			expectedBytes = append(expectedBytes, sig[:]...)
		}
		require.Equal(t, vec.count, list.Len())
		require.Equal(t, len(expectedBytes), list.EncodingSizeSSZ())

		enc, err := list.EncodeSSZ(nil)
		require.NoError(t, err)
		require.Equal(t, expectedBytes, enc)

		root, err := list.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, common.HexToHash(vec.root), common.Hash(root), "count=%d", vec.count)

		decoded := NewXMSSSignatures(DefaultXMSSSignaturesLimit)
		require.NoError(t, decoded.DecodeSSZStrict(enc, int(clparams.IzarVersion)))
		require.Equal(t, vec.count, decoded.Len())
		decodedRoot, err := decoded.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, common.Hash(root), common.Hash(decodedRoot))

		jsonBytes, err := json.Marshal(list)
		require.NoError(t, err)
		jsonDecoded := NewXMSSSignatures(DefaultXMSSSignaturesLimit)
		require.NoError(t, json.Unmarshal(jsonBytes, jsonDecoded))
		jsonRoot, err := jsonDecoded.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, common.Hash(root), common.Hash(jsonRoot))
	}
}

func TestXMSSSignaturesBounds(t *testing.T) {
	short := make([]byte, clparams.XMSSSignatureSize-1)
	decoded := NewXMSSSignatures(4)
	require.Error(t, decoded.DecodeSSZStrict(short, int(clparams.IzarVersion)))

	tooMany := make([]byte, 5*clparams.XMSSSignatureSize)
	require.Error(t, decoded.DecodeSSZStrict(tooMany, int(clparams.IzarVersion)))

	var sig XMSSSignature
	jsonTooMany, err := json.Marshal([]hexutil.Bytes{sig[:], sig[:], sig[:], sig[:], sig[:]})
	require.NoError(t, err)
	require.Error(t, json.Unmarshal(jsonTooMany, NewXMSSSignatures(4)))

	require.Error(t, json.Unmarshal([]byte(`[null]`), NewXMSSSignatures(4)))
	require.Error(t, json.Unmarshal([]byte(`["0x01"]`), NewXMSSSignatures(4)))
	require.Error(t, json.Unmarshal([]byte(`[] []`), NewXMSSSignatures(4)))
	require.Error(t, json.Unmarshal([]byte(`null`), NewXMSSSignatures(4)))
}
