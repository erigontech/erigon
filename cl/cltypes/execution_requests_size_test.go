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
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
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

func TestExecutionRequestsConvertedFromElectraRoot(t *testing.T) {
	electra := newFilledRequests(t, clparams.ElectraVersion)
	for _, test := range []struct {
		version   clparams.StateVersion
		converted *cltypes.ExecutionRequests
	}{
		{clparams.GloasVersion, electra.ToGloas()},
		{clparams.HezeVersion, electra.ToHeze()},
	} {
		t.Run(test.version.String(), func(t *testing.T) {
			want := cltypes.NewExecutionRequestsWithVersion(&clparams.MainnetBeaconConfig, test.version)
			want.Deposits.Append(electra.Deposits.Get(0))
			want.Withdrawals.Append(electra.Withdrawals.Get(0))
			want.Consolidations.Append(electra.Consolidations.Get(0))
			wantRoot, err := want.HashSSZ()
			require.NoError(t, err)
			root, err := test.converted.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, wantRoot, root)
		})
	}
}

func TestExecutionRequestsConcurrentHash(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.GloasVersion, clparams.HezeVersion, clparams.IzarVersion} {
		t.Run(version.String(), func(t *testing.T) {
			requests := newFilledRequests(t, version)
			var wg sync.WaitGroup
			roots := make([][32]byte, 4)
			for i := range roots {
				wg.Go(func() {
					root, err := requests.HashSSZ()
					assert.NoError(t, err)
					roots[i] = root
				})
			}
			wg.Wait()
			for _, root := range roots[1:] {
				require.Equal(t, roots[0], root)
			}
		})
	}
}
