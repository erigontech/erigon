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

package state_accessors

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
)

func TestSlotDataValidatorLengthMatchesSerialize(t *testing.T) {
	for _, version := range []clparams.StateVersion{clparams.Phase0Version, clparams.CapellaVersion, clparams.ElectraVersion, clparams.GloasVersion} {
		row := &SlotData{
			Version:             version,
			Eth1Data:            &cltypes.Eth1Data{DepositCount: 7, BlockHash: [32]byte{1}},
			Fork:                &cltypes.Fork{Epoch: 9},
			Eth1DepositIndex:    11,
			ValidatorLength:     0x0102030405060708,
			Eth1DataLength:      13,
			AttestationsRewards: 17,
		}
		var buf bytes.Buffer
		require.NoError(t, row.Serialize(&buf))
		got, err := base_encoding.SlotDataValidatorLength(buf.Bytes())
		require.NoError(t, err)
		require.Equal(t, row.ValidatorLength, got, "version %d", version)
	}

	_, err := base_encoding.SlotDataValidatorLength(make([]byte, 112))
	require.Error(t, err)
}
