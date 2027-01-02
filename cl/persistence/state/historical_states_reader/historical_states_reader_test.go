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

package historical_states_reader_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/node/ethconfig"
)

func setupGloasReplay(t *testing.T, fixture string, keepStates bool) (kv.RwDB, []*cltypes.SignedBeaconBlock, map[uint64]*state.CachingBeaconState, *historical_states_reader.HistoricalStatesReader, *tests.MockBlockReader) {
	t.Helper()
	db, blocks, expected, newReader, reader := replayGloasFixture(t, tests.GetGloasFixture(fixture, false, 0), true, keepStates)
	return db, blocks, expected, newReader(reader), reader
}

func replayGloasFixture(t *testing.T, gloas tests.GloasFixture, fullValidation, keepStates bool) (kv.RwDB, []*cltypes.SignedBeaconBlock, map[uint64]*state.CachingBeaconState, func(freezeblocks.BeaconSnapshotReader) *historical_states_reader.HistoricalStatesReader, *tests.MockBlockReader) {
	t.Helper()
	blocks, preState, cfg := gloas.Blocks, gloas.PreState, gloas.Config
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	reader := tests.LoadChain(blocks, db, t)

	live, err := preState.Copy()
	require.NoError(t, err)
	expected := make(map[uint64]*state.CachingBeaconState, len(blocks))
	for _, block := range blocks {
		require.NoError(t, transition.TransitionState(live, block, nil, fullValidation))
		if keepStates {
			expected[block.Block.Slot], err = live.Copy()
			require.NoError(t, err)
		}
	}

	sn := synced_data.NewSyncedDataManager(cfg, true)
	require.NoError(t, sn.OnHeadState(live))
	antiquaryState, err := preState.Copy()
	require.NoError(t, err)
	vt := state_accessors.NewStaticValidatorTable()
	ctx := context.Background()
	a := antiquary.NewAntiquary(ctx, nil, antiquaryState, vt, cfg, datadir.New(t.TempDir()), nil, db, nil, nil, reader, sn, log.New(), true, true, true, false, 0, nil, nil)
	require.NoError(t, a.IncrementBeaconState(ctx, blocks[len(blocks)-1].Block.Slot+33))

	readerVT := state_accessors.NewStaticValidatorTable()
	require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
		return state_accessors.ReadValidatorsTable(tx, readerVT)
	}))
	genesisState, err := preState.Copy()
	require.NoError(t, err)
	newReader := func(blockReader freezeblocks.BeaconSnapshotReader) *historical_states_reader.HistoricalStatesReader {
		return historical_states_reader.NewHistoricalStatesReader(cfg, blockReader, readerVT, genesisState, nil, sn)
	}
	return db, blocks, expected, newReader, reader
}

type failingExecutionReader struct {
	snapshot_format.ExecutionBlockReaderByNumber
}

func (failingExecutionReader) TransactionsAndWithdrawals(uint64, common.Hash) (*solid.TransactionsSSZ, *solid.ListSSZ[*cltypes.Withdrawal], error) {
	return nil, nil, errors.New("execution body unavailable")
}

func TestReadHistoricalStateGloasWithoutExecutionBodies(t *testing.T) {
	for _, fixture := range []struct {
		name       string
		transition bool
		forkEpoch  uint64
	}{
		{name: "normal_transition", transition: true, forkEpoch: 2},
		{name: "transition_missing_first_post_block", transition: true, forkEpoch: 2},
		{name: "empty_epoch_transition"},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			gloas := tests.GetGloasFixture(fixture.name, fixture.transition, fixture.forkEpoch)
			db, blocks, _, newReader, stored := replayGloasFixture(t, gloas, !fixture.transition, false)
			snapshots := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{}, gloas.Config, datadir.New(t.TempDir()), log.Root())
			t.Cleanup(snapshots.Close)

			for _, el := range []struct {
				name   string
				reader snapshot_format.ExecutionBlockReaderByNumber
			}{
				{name: "failing EL reader", reader: failingExecutionReader{}},
				{name: "nil EL reader"},
			} {
				t.Run(el.name, func(t *testing.T) {
					wantReader := newReader(stored)
					gotReader := newReader(freezeblocks.NewBeaconSnapshotReader(snapshots, el.reader, gloas.Config))
					tx, err := db.BeginRo(t.Context())
					require.NoError(t, err)
					defer tx.Rollback()

					for slot := blocks[0].Block.Slot; slot <= blocks[len(blocks)-1].Block.Slot; slot++ {
						want, err := wantReader.ReadHistoricalState(t.Context(), tx, slot)
						require.NoError(t, err, "slot %d", slot)
						require.Equal(t, stored.U[slot] == nil, want == nil, "slot %d", slot)
						got, err := gotReader.ReadHistoricalState(t.Context(), tx, slot)
						require.NoError(t, err, "slot %d", slot)
						require.Equal(t, want == nil, got == nil, "slot %d", slot)
						if want == nil {
							continue
						}
						wantRoot, err := want.HashSSZ()
						require.NoError(t, err)
						gotRoot, err := got.HashSSZ()
						require.NoError(t, err)
						require.Equal(t, wantRoot, gotRoot, "slot %d", slot)
					}
				})
			}
		})
	}
}

func runTest(t *testing.T, blocks []*cltypes.SignedBeaconBlock, preState, postState *state.CachingBeaconState) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	reader := tests.LoadChain(blocks, db, t)

	sn := synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	require.NoError(t, sn.OnHeadState(postState))
	ctx := context.Background()
	vt := state_accessors.NewStaticValidatorTable()
	a := antiquary.NewAntiquary(ctx, nil, preState, vt, &clparams.MainnetBeaconConfig, datadir.New(t.TempDir()), nil, db, nil, nil, reader, sn, log.New(), true, true, true, false, 0, nil, nil)
	require.NoError(t, a.IncrementBeaconState(ctx, blocks[len(blocks)-1].Block.Slot+33))
	// Now lets test it against the reader
	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	vt = state_accessors.NewStaticValidatorTable()
	require.NoError(t, state_accessors.ReadValidatorsTable(tx, vt))
	hr := historical_states_reader.NewHistoricalStatesReader(&clparams.MainnetBeaconConfig, reader, vt, preState, nil, sn)
	s, err := hr.ReadHistoricalState(ctx, tx, blocks[len(blocks)-1].Block.Slot)
	require.NoError(t, err)

	postHash, err := s.HashSSZ()
	require.NoError(t, err)
	_, err = postState.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, common.Hash(postHash), blocks[len(blocks)-1].Block.StateRoot)
}

func TestStateAntiquaryCapella(t *testing.T) {
	if os.Getenv("ERIGON_RUN_HEAVY_TESTS") == "" {
		t.Skip("oom-prone; set ERIGON_RUN_HEAVY_TESTS=1 to run")
	}
	blocks, preState, postState := tests.GetCapellaRandom()
	runTest(t, blocks, preState, postState)
}

func TestStateAntiquaryPhase0(t *testing.T) {
	if os.Getenv("ERIGON_RUN_HEAVY_TESTS") == "" {
		t.Skip("oom-prone; set ERIGON_RUN_HEAVY_TESTS=1 to run")
	}
	blocks, preState, postState := tests.GetPhase0Random()
	runTest(t, blocks, preState, postState)
}

func TestStateAntiquaryBellatrix(t *testing.T) {
	if os.Getenv("ERIGON_RUN_HEAVY_TESTS") == "" {
		t.Skip("oom-prone; set ERIGON_RUN_HEAVY_TESTS=1 to run")
	}
	blocks, preState, postState := tests.GetBellatrixRandom()
	runTest(t, blocks, preState, postState)
}

func TestReadHistoricalStateGloasParticipation(t *testing.T) {
	for _, fixture := range []string{"missed_slot_payload_availability", "attestation"} {
		t.Run(fixture, func(t *testing.T) {
			db, blocks, expected, hr, _ := setupGloasReplay(t, fixture, true)
			tx, err := db.BeginRo(context.Background())
			require.NoError(t, err)
			defer tx.Rollback()

			for _, block := range blocks {
				got, err := hr.ReadHistoricalState(context.Background(), tx, block.Block.Slot)
				require.NoError(t, err)
				require.Equalf(t, expected[block.Block.Slot].CurrentEpochParticipation().Bytes(), got.CurrentEpochParticipation().Bytes(), "current participation at slot %d", block.Block.Slot)
				require.Equalf(t, expected[block.Block.Slot].PreviousEpochParticipation().Bytes(), got.PreviousEpochParticipation().Bytes(), "previous participation at slot %d", block.Block.Slot)
				root, err := got.HashSSZ()
				require.NoError(t, err)
				require.Equal(t, block.Block.StateRoot, common.Hash(root))
			}
		})
	}
}

func TestReadHistoricalStateGloasGenesisBlockWithoutAttestations(t *testing.T) {
	db, blocks, expected, hr, reader := setupGloasReplay(t, "missed_slot_payload_availability", true)
	gloas := tests.GetGloasFixture("missed_slot_payload_availability", false, 0)
	preState, cfg := gloas.PreState, gloas.Config
	genesisBlock := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	genesisBlock.Block.Slot = preState.Slot()
	genesisBlock.Block.ParentRoot = preState.LatestBlockHeader().ParentRoot
	reader.U[preState.Slot()] = genesisBlock

	tx, err := db.BeginRo(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	slot := blocks[0].Block.Slot
	got, err := hr.ReadHistoricalState(context.Background(), tx, slot)
	require.NoError(t, err)
	require.Equal(t, expected[slot].CurrentEpochParticipation().Bytes(), got.CurrentEpochParticipation().Bytes())
	require.Equal(t, expected[slot].PreviousEpochParticipation().Bytes(), got.PreviousEpochParticipation().Bytes())
	root, err := got.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, blocks[0].Block.StateRoot, common.Hash(root))
}

func TestReadParticipationsReturnsBlockRootError(t *testing.T) {
	db, _, _, hr, _ := setupGloasReplay(t, "missed_slot_payload_availability", false)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, tx.Delete(kv.BlockRoot, base_encoding.Encode64ToBytes4(2)))

	getter := state_accessors.GetValFnTxAndSnapshot(tx, nil)
	_, _, err = hr.ReadParticipations(tx, getter, 3)
	require.ErrorContains(t, err, "invalid block root length")
}

func TestReadHistoricalStateMissingActiveIndices(t *testing.T) {
	gloas := tests.GetGloasFixture("attestation", false, 0)
	db, blocks, _, newReader, reader := replayGloasFixture(t, gloas, true, false)
	hr := newReader(reader)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	block := blocks[len(blocks)-1].Block
	slotsPerEpoch := gloas.Config.SlotsPerEpoch
	key := base_encoding.Encode64ToBytes4((block.Slot/slotsPerEpoch - 1) * slotsPerEpoch)
	stored, err := tx.GetOne(kv.ActiveValidatorIndicies, key)
	require.NoError(t, err)
	require.NotEmpty(t, stored)
	indices := bytes.Clone(stored)
	require.NoError(t, tx.Delete(kv.ActiveValidatorIndicies, key))

	_, err = hr.ReadHistoricalState(context.Background(), tx, block.Slot)
	require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)

	require.NoError(t, tx.Put(kv.ActiveValidatorIndicies, key, indices))
	got, err := hr.ReadHistoricalState(context.Background(), tx, block.Slot)
	require.NoError(t, err)
	root, err := got.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, block.StateRoot, common.Hash(root))
}

func TestStateReadsWithAMissingWordAtEachSlotWithoutARow(t *testing.T) {
	db, blocks, expected, hr, _ := setupGloasReplay(t, "finality_no_updates_at_genesis", true)
	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	stored := state_accessors.GetValFnTxAndSnapshot(tx, nil)
	for _, table := range []string{kv.ValidatorSlashings, kv.InactivityScores} {
		rows := 0
		for _, block := range blocks {
			slot := block.Block.Slot
			row, err := stored(table, base_encoding.Encode64ToBytes4(slot))
			require.NoError(t, err)
			want := solid.Uint64ListSSZ(expected[slot].Slashings())
			if table == kv.InactivityScores {
				want = expected[slot].InactivityScores()
			}
			got := solid.NewUint64ListSSZ(want.Length())
			err = hr.ReconstructUint64ListDump(tx, func(name string, key []byte) ([]byte, error) {
				if name == table && base_encoding.Decode64FromBytes4(key) == slot {
					return nil, snapshotsync.ErrMissingWord
				}
				return stored(name, key)
			}, slot, table, want.Length(), got)
			if len(row) != 0 {
				rows++
				require.ErrorIs(t, err, snapshotsync.ErrMissingWord, "%s at slot %d", table, slot)
				continue
			}
			require.NoError(t, err, "%s at slot %d", table, slot)
			wantBytes, err := want.EncodeSSZ(nil)
			require.NoError(t, err)
			gotBytes, err := got.EncodeSSZ(nil)
			require.NoError(t, err)
			require.Equal(t, wantBytes, gotBytes, "%s at slot %d", table, slot)
		}
		require.Equal(t, 2, rows, table)
	}
}

func TestReadParticipationsWithoutUnusedRows(t *testing.T) {
	gloas := tests.GetGloasFixture("finality_no_updates_at_genesis", false, 0)
	db, blocks, expected, newReader, reader := replayGloasFixture(t, gloas, true, true)
	hr, cfg := newReader(reader), gloas.Config
	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	stored := state_accessors.GetValFnTxAndSnapshot(tx, nil)
	lastSlot := blocks[len(blocks)-1].Block.Slot

	t.Run("epoch data", func(t *testing.T) {
		current, previous, err := hr.ReadParticipations(tx, func(table string, key []byte) ([]byte, error) {
			if table == kv.EpochData {
				return nil, snapshotsync.ErrMissingWord
			}
			return stored(table, key)
		}, lastSlot)
		require.NoError(t, err)
		require.Equal(t, expected[lastSlot].CurrentEpochParticipation().Bytes(), current.Bytes())
		require.Equal(t, expected[lastSlot].PreviousEpochParticipation().Bytes(), previous.Bytes())
	})
	t.Run("before a genesis epoch after zero", func(t *testing.T) {
		slot := lastSlot - lastSlot%cfg.SlotsPerEpoch - 1 // the last slot of an epoch, so that it has flags
		cfg.GenesisEpoch = slot / cfg.SlotsPerEpoch
		require.NotZero(t, cfg.GenesisEpoch)
		want := expected[slot].CurrentEpochParticipation().Bytes()
		require.NotEqual(t, make([]byte, len(want)), want)
		getter := func(table string, key []byte) ([]byte, error) {
			if table == kv.ActiveValidatorIndicies && base_encoding.Decode64FromBytes4(key) < cfg.GenesisEpoch*cfg.SlotsPerEpoch {
				return nil, errors.New("read before the genesis epoch")
			}
			return stored(table, key)
		}
		current, _, err := hr.ReadParticipations(tx, getter, slot)
		require.NoError(t, err)
		require.NotNil(t, current)
		require.Equal(t, want, current.Bytes())
		current, err = hr.ReadCurrentParticipation(tx, getter, slot)
		require.NoError(t, err)
		require.NotNil(t, current)
		require.Equal(t, want, current.Bytes())
	})
}

func TestReadValidatorsForHistoricalStateUsesGloasLayout(t *testing.T) {
	db, blocks, expected, hr, _ := setupGloasReplay(t, "missed_slot_payload_availability", true)
	tx, err := db.BeginRo(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	slot := blocks[len(blocks)-1].Block.Slot

	got, err := hr.ReadValidatorsForHistoricalState(tx, state_accessors.GetValFnTxAndSnapshot(tx, nil), slot)

	require.NoError(t, err)
	want, err := expected[slot].ValidatorSet().HashSSZProgressive()
	require.NoError(t, err)
	gotRoot, err := got.HashSSZProgressive()
	require.NoError(t, err, "the registry of a Gloas slot is read in the binary layout")
	require.Equal(t, want, gotRoot)
}
