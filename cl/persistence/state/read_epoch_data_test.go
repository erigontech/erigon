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
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/db/kv"
)

func epochDataGetter(t *testing.T, row *EpochData) GetValFn {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, row.Serialize(&buf))
	return func(table string, key []byte) ([]byte, error) {
		require.Equal(t, kv.EpochData, table)
		return buf.Bytes(), nil
	}
}

func TestReadEpochDataAtFuluForkSlot(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = 0, 0, 0, 0, 0
	cfg.FuluForkEpoch = 10
	forkSlot := cfg.FuluForkEpoch * cfg.SlotsPerEpoch

	newRow := func(version clparams.StateVersion) *EpochData {
		row := &EpochData{
			TotalActiveBalance:         123,
			JustificationBits:          &cltypes.JustificationBits{true},
			CurrentJustifiedCheckpoint: solid.Checkpoint{Epoch: 7},
			FinalizedCheckpoint:        solid.Checkpoint{Epoch: 5},
			BeaconConfig:               &cfg,
			Version:                    version,
		}
		if version >= clparams.FuluVersion {
			row.ProposerLookahead = solid.NewUint64VectorSSZ(int((1 + cfg.MinSeedLookahead) * cfg.SlotsPerEpoch))
			row.ProposerLookahead.Set(3, 42)
		}
		return row
	}

	t.Run("electra layout at the fork slot", func(t *testing.T) {
		got, err := ReadEpochData(epochDataGetter(t, newRow(clparams.ElectraVersion)), forkSlot, &cfg)
		require.NoError(t, err)
		require.Equal(t, clparams.ElectraVersion, got.Version)
		require.Nil(t, got.ProposerLookahead)
		require.Equal(t, uint64(123), got.TotalActiveBalance)
		require.Equal(t, uint64(7), got.CurrentJustifiedCheckpoint.Epoch)
		require.Equal(t, uint64(5), got.FinalizedCheckpoint.Epoch)
	})

	t.Run("fulu layout at the fork slot", func(t *testing.T) {
		got, err := ReadEpochData(epochDataGetter(t, newRow(clparams.FuluVersion)), forkSlot, &cfg)
		require.NoError(t, err)
		require.Equal(t, clparams.FuluVersion, got.Version)
		require.Equal(t, uint64(42), got.ProposerLookahead.Get(3))
	})

	t.Run("electra layout one epoch later", func(t *testing.T) {
		_, err := ReadEpochData(epochDataGetter(t, newRow(clparams.ElectraVersion)), forkSlot+cfg.SlotsPerEpoch, &cfg)
		require.Error(t, err)
	})
}
