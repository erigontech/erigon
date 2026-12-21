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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/merkle_tree"
)

func TestExecutionRequestsEncodingSizeSSZ(t *testing.T) {
	tests := []struct {
		name    string
		version clparams.StateVersion
	}{
		{name: "electra", version: clparams.ElectraVersion},
		{name: "gloas", version: clparams.GloasVersion},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			requests := cltypes.NewExecutionRequestsWithVersion(&clparams.MainnetBeaconConfig, test.version)
			encoded, err := requests.EncodeSSZ(nil)
			require.NoError(t, err)
			require.Len(t, encoded, requests.EncodingSizeSSZ())
		})
	}
}

func TestExecutionRequestsRoundTrip(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	for _, version := range []clparams.StateVersion{clparams.ElectraVersion, clparams.GloasVersion, clparams.HezeVersion} {
		t.Run(version.String(), func(t *testing.T) {
			requests := newFilledRequests(t, version)
			encoded, err := requests.EncodeSSZ(nil)
			require.NoError(t, err)
			require.Len(t, encoded, requests.EncodingSizeSSZ())
			root, err := requests.HashSSZ()
			require.NoError(t, err)

			for _, decode := range []func(*cltypes.ExecutionRequests, []byte, int) error{
				(*cltypes.ExecutionRequests).DecodeSSZ,
				(*cltypes.ExecutionRequests).DecodeSSZStrict,
			} {
				decoded := cltypes.NewExecutionRequestsWithVersion(cfg, version)
				require.NoError(t, decode(decoded, encoded, int(version)))
				reencoded, err := decoded.EncodeSSZ(nil)
				require.NoError(t, err)
				require.Equal(t, encoded, reencoded)
				decodedRoot, err := decoded.HashSSZ()
				require.NoError(t, err)
				require.Equal(t, root, decodedRoot)
			}
		})
	}
}

func TestElectraExecutionRequestsRoot(t *testing.T) {
	requests := newFilledRequests(t, clparams.ElectraVersion)
	root, err := requests.HashSSZ()
	require.NoError(t, err)
	want, err := merkle_tree.HashTreeRoot(requests.Deposits, requests.Withdrawals, requests.Consolidations)
	require.NoError(t, err)
	require.Equal(t, want, root)
}
