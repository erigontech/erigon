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

package antiquary

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

// The Electra fixture has blocks at slots 8258 (epoch 258) and 8290 (epoch 259).
// Fulu starts at epoch 259, so the second block is a Fulu block in the first Fulu epoch.
func TestHistoricalStateInFirstFuluEpoch(t *testing.T) {
	const fuluForkEpoch = 259
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch, cfg.ElectraForkEpoch = 0, 0, 0, 0, 0
	cfg.FuluForkEpoch = fuluForkEpoch
	forkSlot := fuluForkEpoch * cfg.SlotsPerEpoch

	blocks, electraPre, _ := tests.GetElectraRandom()
	// The reader rebuilds participation from the fixture blocks only.
	n, limit := electraPre.ValidatorLength(), int(cfg.ValidatorRegistryLimit)
	electraPre.SetCurrentEpochParticipation(solid.NewParticipationBitList(n, limit))
	electraPre.SetPreviousEpochParticipation(solid.NewParticipationBitList(n, limit))
	preState := state.New(&cfg)
	require.NoError(t, electraPre.CopyInto(preState))
	last := blocks[len(blocks)-1]
	require.Greater(t, last.Block.Slot, forkSlot)
	encoded, err := last.EncodeSSZ(nil)
	require.NoError(t, err)
	fuluBlock := cltypes.NewSignedBeaconBlock(&cfg, clparams.FuluVersion)
	require.NoError(t, fuluBlock.DecodeSSZ(encoded, int(clparams.FuluVersion)))
	fuluBlock.Block.Body.Deposits.Clear()
	blocks[len(blocks)-1] = fuluBlock

	expected, err := preState.Copy()
	require.NoError(t, err)
	for _, block := range blocks {
		require.NoError(t, transition.TransitionStateForReplay(expected, block, &eth2.BlockRewardsCollector{}))
	}
	require.Equal(t, clparams.FuluVersion, expected.Version())
	wantRoot, err := expected.HashSSZ()
	require.NoError(t, err)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	reader := tests.LoadChain(blocks, db, t)
	sn := synced_data.NewSyncedDataManager(&cfg, true)
	require.NoError(t, sn.OnHeadState(expected))
	genesis, err := preState.Copy()
	require.NoError(t, err)
	ctx := context.Background()
	a := NewAntiquary(ctx, nil, preState, state_accessors.NewStaticValidatorTable(), &cfg, datadir.New(t.TempDir()), nil, db, nil, nil, reader, sn, log.New(), true, true, true, false, nil)
	require.NoError(t, a.IncrementBeaconState(ctx, last.Block.Slot+33))

	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		validators := state_accessors.NewStaticValidatorTable()
		require.NoError(t, state_accessors.ReadValidatorsTable(tx, validators))
		historical := historical_states_reader.NewHistoricalStatesReader(&cfg, reader, validators, genesis, nil, sn)
		got, err := historical.ReadHistoricalState(ctx, tx, last.Block.Slot)
		require.NoError(t, err)
		require.NotNil(t, got)
		require.Equal(t, clparams.FuluVersion, got.Version())
		wantLookahead, err := expected.GetProposerLookahead().EncodeSSZ(nil)
		require.NoError(t, err)
		gotLookahead, err := got.GetProposerLookahead().EncodeSSZ(nil)
		require.NoError(t, err)
		require.NotEmpty(t, wantLookahead)
		require.Equal(t, wantLookahead, gotLookahead)
		gotRoot, err := got.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, wantRoot, gotRoot)

		// The epoch row may have the Electra layout, but a Fulu slot must have a Fulu slot row.
		slotKey := base_encoding.Encode64ToBytes4(last.Block.Slot)
		slotRow, err := tx.GetOne(kv.SlotData, slotKey)
		require.NoError(t, err)
		staleRow := bytes.Clone(slotRow)
		slotRow = bytes.Clone(slotRow)
		staleRow[0] = byte(clparams.ElectraVersion)
		require.NoError(t, tx.Put(kv.SlotData, slotKey, staleRow))
		_, err = historical.ReadHistoricalState(ctx, tx, last.Block.Slot)
		require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
		require.NoError(t, tx.Put(kv.SlotData, slotKey, slotRow))

		// Without a seed mix the lookahead must not be derived.
		require.NoError(t, tx.Delete(kv.RandaoMixes, base_encoding.Encode64ToBytes4(forkSlot-cfg.SlotsPerEpoch)))
		_, err = historical.ReadHistoricalState(ctx, tx, last.Block.Slot)
		require.ErrorIs(t, err, historical_states_reader.ErrRandaoMixUnavailable)
		return nil
	}))
}
