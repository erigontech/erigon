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
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common"
)

func TestLightClientHeaderJSONRoundTrip(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.CapellaVersion, clparams.DenebVersion, clparams.ElectraVersion, clparams.FuluVersion} {
		t.Run(version.String(), func(t *testing.T) {
			header := cltypes.NewLightClientHeader(version)
			header.ExecutionPayloadHeader.BlockHash = common.Hash{2}

			data, err := json.Marshal(header)
			require.NoError(t, err)
			var fields map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(data, &fields))
			require.Contains(t, fields, "execution")
			require.NotContains(t, fields, "execution_payload_header")

			decoded := cltypes.NewLightClientHeader(version)
			require.NoError(t, json.Unmarshal(data, decoded))
			require.Equal(t, common.Hash{2}, decoded.ExecutionPayloadHeader.BlockHash)

			wantSSZ, err := header.EncodeSSZ(nil)
			require.NoError(t, err)
			gotSSZ, err := decoded.EncodeSSZ(nil)
			require.NoError(t, err)
			require.Equal(t, wantSSZ, gotSSZ)

			wantRoot, err := header.HashSSZ()
			require.NoError(t, err)
			gotRoot, err := decoded.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, wantRoot, gotRoot)
		})
	}
}
