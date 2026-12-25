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

package stages

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/checkpoint_sync"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	network2 "github.com/erigontech/erigon/cl/phase1/network"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/spf13/afero"
)

func TestWriteFinalizedStateFile_RoundTrip(t *testing.T) {
	_, st, _ := tests.GetPhase0Random()
	dirs := datadir.New(t.TempDir())

	require.NoError(t, writeFinalizedStateFile(dirs, st))
	rootFiles, err := filepath.Glob(filepath.Join(dirs.CaplinLatest, ".finalized-state-root-*"))
	require.NoError(t, err)
	require.Empty(t, rootFiles)

	got, err := checkpoint_sync.ReadLocalFinalizedState(dirs, &clparams.MainnetBeaconConfig, st.GenesisValidatorsRoot())
	require.NoError(t, err)
	require.NotNil(t, got)

	wantRoot, err := st.HashSSZ()
	require.NoError(t, err)
	gotRoot, err := got.HashSSZ()
	require.NoError(t, err)
	assert.Equal(t, wantRoot, gotRoot)
}

func TestWriteFinalizedStateFile_RestoresGloasStateRoot(t *testing.T) {
	beaconCfg, st := newGloasFinalizedState(t)
	authoritativeRoot := common.Hash{0xaa}
	st.SetPreviousStateRoot(authoritativeRoot)
	wantBlockRoot, err := st.BlockRoot()
	require.NoError(t, err)
	dirs := datadir.New(t.TempDir())

	require.NoError(t, writeFinalizedStateFile(dirs, st))
	got, err := checkpoint_sync.ReadLocalFinalizedState(dirs, beaconCfg, st.GenesisValidatorsRoot())
	require.NoError(t, err)
	require.Equal(t, authoritativeRoot, got.PeekPreviousStateRoot())
	gotBlockRoot, err := got.BlockRoot()
	require.NoError(t, err)
	require.Equal(t, wantBlockRoot, gotBlockRoot)
}

func TestReadFinalizedGloasStateWithoutRootRejectsUnsafeResume(t *testing.T) {
	beaconCfg, st := newGloasFinalizedState(t)
	dirs := datadir.New(t.TempDir())
	require.NoError(t, os.MkdirAll(dirs.CaplinLatest, 0o755))
	encoded, err := utils.EncodeSSZSnappy(st)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dirs.CaplinLatest, clparams.LatestFinalizedStateFileName), encoded, 0o644))

	genesis := state.New(beaconCfg)
	got, err := checkpoint_sync.NewLocalCheckpointSyncer(genesis, afero.NewBasePathFs(afero.NewOsFs(), dirs.CaplinLatest)).GetLatestBeaconState(t.Context())
	require.NoError(t, err)
	require.Equal(t, genesis.Slot(), got.Slot())
}

func TestReadFinalizedGloasStateRejectsCorruptRootRecord(t *testing.T) {
	beaconCfg, st := newGloasFinalizedState(t)
	dirs := datadir.New(t.TempDir())
	require.NoError(t, writeFinalizedStateFile(dirs, st))
	encoded, err := os.ReadFile(filepath.Join(dirs.CaplinLatest, clparams.LatestFinalizedStateFileName))
	require.NoError(t, err)
	rootPath := filepath.Join(dirs.CaplinLatest, checkpoint_sync.FinalizedStateRootFileName(encoded))
	record, err := os.ReadFile(rootPath)
	require.NoError(t, err)
	record[0] ^= 1
	require.NoError(t, os.WriteFile(rootPath, record, 0o644))

	_, err = checkpoint_sync.ReadLocalFinalizedState(dirs, beaconCfg, st.GenesisValidatorsRoot())
	require.ErrorContains(t, err, "invalid finalized state root checksum")
}

func TestReadFinalizedStateRejectsRootRecordFromDifferentState(t *testing.T) {
	beaconCfg, stateA := newGloasFinalizedState(t)
	dirsA := datadir.New(t.TempDir())
	dirsB := datadir.New(t.TempDir())
	stateB, err := stateA.Copy()
	require.NoError(t, err)
	require.NoError(t, stateB.SetSlot(stateA.Slot()+1))
	stateA.SetPreviousStateRoot(common.Hash{1})
	stateB.SetPreviousStateRoot(common.Hash{2})
	require.NoError(t, writeFinalizedStateFile(dirsA, stateA))
	require.NoError(t, writeFinalizedStateFile(dirsB, stateB))
	encodedA, err := os.ReadFile(filepath.Join(dirsA.CaplinLatest, clparams.LatestFinalizedStateFileName))
	require.NoError(t, err)
	encodedB, err := os.ReadFile(filepath.Join(dirsB.CaplinLatest, clparams.LatestFinalizedStateFileName))
	require.NoError(t, err)
	recordB, err := os.ReadFile(filepath.Join(dirsB.CaplinLatest, checkpoint_sync.FinalizedStateRootFileName(encodedB)))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dirsA.CaplinLatest, checkpoint_sync.FinalizedStateRootFileName(encodedA)), recordB, 0o644))

	_, err = checkpoint_sync.ReadLocalFinalizedState(dirsA, beaconCfg, stateA.GenesisValidatorsRoot())
	require.ErrorContains(t, err, "invalid finalized state root checksum")
}

func newGloasFinalizedState(t *testing.T) (*clparams.BeaconChainConfig, *state.CachingBeaconState) {
	t.Helper()
	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.AltairForkEpoch = 0
	beaconCfg.BellatrixForkEpoch = 0
	beaconCfg.CapellaForkEpoch = 0
	beaconCfg.DenebForkEpoch = 0
	beaconCfg.ElectraForkEpoch = 0
	beaconCfg.FuluForkEpoch = 0
	beaconCfg.GloasForkEpoch = 0
	st := state.New(&beaconCfg)
	st.SetVersion(clparams.GloasVersion)
	require.NoError(t, st.SetSlot(64))
	st.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: 64})
	return &beaconCfg, st
}

func TestSaveFinalizedStateOnDisk(t *testing.T) {
	_, st, _ := tests.GetPhase0Random()
	beaconCfg := &clparams.MainnetBeaconConfig
	finalizedRoot := common.Hash{0xfa}

	t.Run("persists finalized state on cadence", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		fc := mock_services.NewForkChoiceStorageMock(t)
		fc.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 3, Root: finalizedRoot}
		fc.StateAtBlockRootVal[finalizedRoot] = st
		var savedRoot common.Hash

		saveFinalizedStateOnDiskIfNeeded(fc, beaconCfg, dirs, 0, &savedRoot)

		got, err := checkpoint_sync.ReadLocalFinalizedState(dirs, beaconCfg, st.GenesisValidatorsRoot())
		require.NoError(t, err)
		wantRoot, err := st.HashSSZ()
		require.NoError(t, err)
		gotRoot, err := got.HashSSZ()
		require.NoError(t, err)
		assert.Equal(t, wantRoot, gotRoot)
	})

	t.Run("persists on a non-zero cadence boundary", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		fc := mock_services.NewForkChoiceStorageMock(t)
		fc.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 3, Root: finalizedRoot}
		fc.StateAtBlockRootVal[finalizedRoot] = st
		var savedRoot common.Hash

		onCadence := beaconCfg.SlotsPerEpoch * 5
		saveFinalizedStateOnDiskIfNeeded(fc, beaconCfg, dirs, onCadence, &savedRoot)

		_, err := checkpoint_sync.ReadLocalFinalizedState(dirs, beaconCfg, st.GenesisValidatorsRoot())
		require.NoError(t, err)
	})

	t.Run("off-cadence writes nothing", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		fc := mock_services.NewForkChoiceStorageMock(t)
		fc.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 3, Root: finalizedRoot}
		fc.StateAtBlockRootVal[finalizedRoot] = st
		var savedRoot common.Hash

		offCadence := beaconCfg.SlotsPerEpoch*5 + 1
		saveFinalizedStateOnDiskIfNeeded(fc, beaconCfg, dirs, offCadence, &savedRoot)

		_, err := checkpoint_sync.ReadLocalFinalizedState(dirs, beaconCfg, st.GenesisValidatorsRoot())
		require.Error(t, err)
	})

	t.Run("missing finalized state is non-fatal", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		fc := mock_services.NewForkChoiceStorageMock(t)
		fc.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 3, Root: common.Hash{0xbb}}
		var savedRoot common.Hash

		saveFinalizedStateOnDiskIfNeeded(fc, beaconCfg, dirs, 0, &savedRoot)

		_, err := checkpoint_sync.ReadLocalFinalizedState(dirs, beaconCfg, st.GenesisValidatorsRoot())
		require.Error(t, err)
	})
}

func finalizedStateFilePath(dirs datadir.Dirs) string {
	return filepath.Join(dirs.CaplinLatest, clparams.LatestFinalizedStateFileName)
}

func savedFinalizedStateSlot(t *testing.T, dirs datadir.Dirs, beaconCfg *clparams.BeaconChainConfig, genesisValidatorsRoot common.Hash) uint64 {
	t.Helper()
	got, err := checkpoint_sync.ReadLocalFinalizedState(dirs, beaconCfg, genesisValidatorsRoot)
	require.NoError(t, err)
	return got.Slot()
}

func requireNoFinalizedStateFile(t *testing.T, dirs datadir.Dirs) {
	t.Helper()
	_, err := os.Stat(finalizedStateFilePath(dirs))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func newDistinctPhase0States(t *testing.T) (first, second *state.CachingBeaconState) {
	t.Helper()
	_, first, _ = tests.GetPhase0Random()
	second, err := first.Copy()
	require.NoError(t, err)
	require.NoError(t, second.SetSlot(first.Slot()+1))
	return first, second
}

func TestDownloadHistoricalBlocksSavesFinalizedState(t *testing.T) {
	cfg := newGenesisStartCfg(t)
	require.NoError(t, ConsensusClStages().Stages[DownloadHistoricalBlocks].ActionFunc(t.Context(), log.New(), cfg, Args{}))
	require.NotEqual(t, common.Hash{}, cfg.savedFinalizedRoot)
	require.FileExists(t, finalizedStateFilePath(cfg.dirs))
}

type finalizedCheckpointSequence struct {
	*mock_services.ForkChoiceStorageMock
	roots []common.Hash
	reads int
}

func (f *finalizedCheckpointSequence) FinalizedCheckpoint() solid.Checkpoint {
	root := f.roots[min(f.reads, len(f.roots)-1)]
	f.reads++
	return solid.Checkpoint{Root: root}
}

func TestSaveFinalizedStateSkipsUnchangedFinalizedRoot(t *testing.T) {
	_, st, _ := tests.GetPhase0Random()
	beaconCfg := &clparams.MainnetBeaconConfig
	dirs := datadir.New(t.TempDir())
	fc := mock_services.NewForkChoiceStorageMock(t)
	fc.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 3, Root: common.Hash{0xfa}}
	fetches := 0
	fc.GetStateAtBlockRootFn = func(common.Hash) (*state.CachingBeaconState, error) {
		fetches++
		return st.Copy()
	}
	var savedRoot common.Hash

	saveFinalizedStateOnDiskIfNeeded(fc, beaconCfg, dirs, 0, &savedRoot)
	require.NoError(t, dir.RemoveFile(finalizedStateFilePath(dirs)))
	saveFinalizedStateOnDiskIfNeeded(fc, beaconCfg, dirs, 0, &savedRoot)

	require.Equal(t, 1, fetches)
	requireNoFinalizedStateFile(t, dirs)
}

func TestSaveFinalizedStateSavesWhenFinalizedRootChanges(t *testing.T) {
	first, second := newDistinctPhase0States(t)
	beaconCfg := &clparams.MainnetBeaconConfig
	root1, root2 := common.Hash{0x01}, common.Hash{0x02}
	dirs := datadir.New(t.TempDir())
	fc := mock_services.NewForkChoiceStorageMock(t)
	fc.StateAtBlockRootVal[root1] = first
	fc.StateAtBlockRootVal[root2] = second
	var savedRoot common.Hash

	fc.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 3, Root: root1}
	saveFinalizedStateOnDiskIfNeeded(fc, beaconCfg, dirs, 0, &savedRoot)
	require.Equal(t, first.Slot(), savedFinalizedStateSlot(t, dirs, beaconCfg, first.GenesisValidatorsRoot()))
	require.NoError(t, dir.RemoveFile(finalizedStateFilePath(dirs)))

	fc.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 4, Root: root2}
	saveFinalizedStateOnDiskIfNeeded(fc, beaconCfg, dirs, 0, &savedRoot)
	require.Equal(t, second.Slot(), savedFinalizedStateSlot(t, dirs, beaconCfg, second.GenesisValidatorsRoot()))
}

func TestSaveFinalizedStateRetriesAfterWriteError(t *testing.T) {
	_, st, _ := tests.GetPhase0Random()
	beaconCfg := &clparams.MainnetBeaconConfig
	finalizedRoot := common.Hash{0xfa}
	dirs := datadir.New(t.TempDir())
	fc := mock_services.NewForkChoiceStorageMock(t)
	fc.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 3, Root: finalizedRoot}
	fc.StateAtBlockRootVal[finalizedRoot] = st
	var savedRoot common.Hash

	require.NoError(t, dir.RemoveAll(dirs.CaplinLatest))
	require.NoError(t, os.WriteFile(dirs.CaplinLatest, nil, 0o644))
	saveFinalizedStateOnDiskIfNeeded(fc, beaconCfg, dirs, 0, &savedRoot)
	require.Equal(t, common.Hash{}, savedRoot)

	require.NoError(t, dir.RemoveFile(dirs.CaplinLatest))
	saveFinalizedStateOnDiskIfNeeded(fc, beaconCfg, dirs, 0, &savedRoot)
	require.Equal(t, st.Slot(), savedFinalizedStateSlot(t, dirs, beaconCfg, st.GenesisValidatorsRoot()))
	require.Equal(t, finalizedRoot, savedRoot)
}

func TestSaveFinalizedStateRetriesAfterFailedLookup(t *testing.T) {
	for _, test := range []struct {
		name      string
		lookupErr error
	}{
		{name: "missing state"},
		{name: "lookup error", lookupErr: errors.New("lookup failed")},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, st, _ := tests.GetPhase0Random()
			beaconCfg := &clparams.MainnetBeaconConfig
			finalizedRoot := common.Hash{0xfa}
			dirs := datadir.New(t.TempDir())
			fc := mock_services.NewForkChoiceStorageMock(t)
			fc.FinalizedCheckpointVal = solid.Checkpoint{Epoch: 3, Root: finalizedRoot}
			fc.GetStateAtBlockRootFn = func(common.Hash) (*state.CachingBeaconState, error) {
				return nil, test.lookupErr
			}
			var savedRoot common.Hash

			saveFinalizedStateOnDiskIfNeeded(fc, beaconCfg, dirs, 0, &savedRoot)
			requireNoFinalizedStateFile(t, dirs)
			require.Equal(t, common.Hash{}, savedRoot)

			fc.GetStateAtBlockRootFn = nil
			fc.StateAtBlockRootVal[finalizedRoot] = st
			saveFinalizedStateOnDiskIfNeeded(fc, beaconCfg, dirs, 0, &savedRoot)
			require.Equal(t, st.Slot(), savedFinalizedStateSlot(t, dirs, beaconCfg, st.GenesisValidatorsRoot()))
		})
	}
}

func TestSaveFinalizedStateReadsFinalizedRootOnce(t *testing.T) {
	first, second := newDistinctPhase0States(t)
	beaconCfg := &clparams.MainnetBeaconConfig
	root1, root2 := common.Hash{0x01}, common.Hash{0x02}
	dirs := datadir.New(t.TempDir())
	mock := mock_services.NewForkChoiceStorageMock(t)
	mock.StateAtBlockRootVal[root1] = first
	mock.StateAtBlockRootVal[root2] = second
	fc := &finalizedCheckpointSequence{ForkChoiceStorageMock: mock, roots: []common.Hash{root1, root2}}
	var savedRoot common.Hash

	saveFinalizedStateOnDiskIfNeeded(fc, beaconCfg, dirs, 0, &savedRoot)
	require.Equal(t, 1, fc.reads)
	require.Equal(t, first.Slot(), savedFinalizedStateSlot(t, dirs, beaconCfg, first.GenesisValidatorsRoot()))
	require.Equal(t, root1, savedRoot)

	saveFinalizedStateOnDiskIfNeeded(fc, beaconCfg, dirs, 0, &savedRoot)
	require.Equal(t, 2, fc.reads)
	require.Equal(t, second.Slot(), savedFinalizedStateSlot(t, dirs, beaconCfg, second.GenesisValidatorsRoot()))
	require.Equal(t, root2, savedRoot)
}

// The finalized state file is only a restart aid, so a save that keeps failing (a full disk, say) must
// not hold the node in DownloadHistoricalBlocks: the stage goes on, and the next save on the cadence retries.
func TestDownloadHistoricalBlocksContinuesAfterSaveError(t *testing.T) {
	cfg := newGenesisStartCfg(t)
	require.NoError(t, dir.RemoveAll(cfg.dirs.CaplinLatest))
	require.NoError(t, os.WriteFile(cfg.dirs.CaplinLatest, nil, 0o644))

	require.NoError(t, ConsensusClStages().Stages[DownloadHistoricalBlocks].ActionFunc(t.Context(), log.New(), cfg, Args{}))
	require.True(t, cfg.hasDownloaded, "a failed finalized-state save must not keep the node in this stage")
	require.Equal(t, common.Hash{}, cfg.savedFinalizedRoot, "a failed save must leave the root unsaved so the next save retries it")

	require.NoError(t, dir.RemoveFile(cfg.dirs.CaplinLatest))
	saveFinalizedStateOnDiskIfNeeded(cfg.forkChoice, cfg.beaconCfg, cfg.dirs, 0, &cfg.savedFinalizedRoot)
	require.NotEqual(t, common.Hash{}, cfg.savedFinalizedRoot)
}

// postForkchoiceOperations runs inside the fork choice transaction, so returning the save error would
// roll back the head's writes (the canonical chain and the highest finalized slot) for a file that is
// only a restart aid.
func TestPostForkchoiceOperationsContinuesAfterSaveError(t *testing.T) {
	fixture := newLockOrderFixture(t, clparams.MainnetBeaconConfig.SlotsPerEpoch*5)
	fixture.cfg.blobDownloader = &network2.BlobHistoryDownloader{}
	fixture.cfg.attestationDataProducer = noOpAttestationDataProducer{}
	fixture.cfg.syncedData = fixture.syncedData
	fixture.cfg.dirs = datadir.New(t.TempDir())
	require.NoError(t, dir.RemoveAll(fixture.cfg.dirs.CaplinLatest))
	require.NoError(t, os.WriteFile(fixture.cfg.dirs.CaplinLatest, nil, 0o644))
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	t.Cleanup(tx.Rollback)

	require.NoError(t, postForkchoiceOperations(tx, log.New(), fixture.cfg, fixture.headState.Slot(), fixture.headRoot))
	require.Equal(t, common.Hash{}, fixture.cfg.savedFinalizedRoot, "a failed save must leave the root unsaved so the next save retries it")
}

// newForwardSyncCadenceFixture returns a forward sync fixture whose block lands on both the state dump
// cadence (2 epochs) and the finalized-state save cadence (5 epochs), with CaplinLatest blocked by a
// file so the save fails.
func newForwardSyncCadenceFixture(t *testing.T) (*Cfg, *chainTipBatchForkGraph, *cltypes.SignedBeaconBlock, uint64) {
	t.Helper()
	cfg, graph, block, _ := newForwardSyncPersistenceFixture(t)
	cfg.blockCollector = &gloasCollectorTest{}
	cfg.dirs = datadir.New(t.TempDir())
	cadence := cfg.beaconCfg.SlotsPerEpoch * 10
	parentSlot := graph.parentState.Slot() - 1
	block.Block.Slot = (block.Block.Slot/cadence + 1) * cadence
	require.NoError(t, graph.parentState.SetSlot(block.Block.Slot))
	var err error
	block.Block.StateRoot, err = graph.parentState.HashSSZ()
	require.NoError(t, err)
	cfg.forkChoice.OnTick((graph.parentState.GenesisTime() + block.Block.Slot*cfg.beaconCfg.SecondsPerSlot) * 1000)
	require.NoError(t, dir.RemoveAll(cfg.dirs.CaplinLatest))
	require.NoError(t, os.WriteFile(cfg.dirs.CaplinLatest, nil, 0o644))
	return cfg, graph, block, parentSlot
}

// A failed save is a local disk error, so forward sync must not return it to the downloader, which
// bans the peer that served the batch for any error not marked as ErrUnattributableProcess.
func TestForwardSyncContinuesAfterSaveError(t *testing.T) {
	cfg, _, block, parentSlot := newForwardSyncCadenceFixture(t)

	_, _, err := processDownloadedBlockBatches(t.Context(), t.Context(), log.Root(), cfg, parentSlot, true, []*cltypes.SignedBeaconBlock{block}, nil)
	require.NoError(t, err)
	require.Equal(t, common.Hash{}, cfg.savedFinalizedRoot, "a failed save must leave the root unsaved so the next save retries it")
}

type failingDumpForkGraph struct {
	fork_graph.ForkGraph
	err error
}

func (g failingDumpForkGraph) DumpBeaconStateOnDisk(common.Hash, *state.CachingBeaconState, bool) error {
	return g.err
}

// The periodic state dump is a local disk write too: its error must not ban the peer that served the block.
// Pre-Gloas and Gloas blocks both reach the dump, so both are covered.
func TestForwardSyncStateDumpErrorDoesNotBanPeer(t *testing.T) {
	dumpErr := errors.New("disk full")

	t.Run("pre-Gloas", func(t *testing.T) {
		cfg, graph, block, parentSlot := newForwardSyncCadenceFixture(t)
		graph.ForkGraph = failingDumpForkGraph{ForkGraph: graph.ForkGraph, err: dumpErr}

		_, _, err := processDownloadedBlockBatches(t.Context(), t.Context(), log.Root(), cfg, parentSlot, true, []*cltypes.SignedBeaconBlock{block}, nil)
		require.ErrorIs(t, err, dumpErr)
		require.ErrorIs(t, err, network2.ErrUnattributableProcess)
	})

	t.Run("Gloas", func(t *testing.T) {
		beaconCfg := clparams.MainnetBeaconConfig
		clparams.ApplyMinimalPreset(&beaconCfg)
		beaconCfg.AltairForkEpoch = 0
		beaconCfg.BellatrixForkEpoch = 0
		beaconCfg.CapellaForkEpoch = 0
		beaconCfg.DenebForkEpoch = 0
		beaconCfg.ElectraForkEpoch = 0
		beaconCfg.FuluForkEpoch = 0
		beaconCfg.GloasForkEpoch = 0
		beaconCfg.GloasForkVersion = 0x80000038
		beaconCfg.InitializeForkSchedule()

		// A Gloas anchor block on the dump cadence (every 2 epochs).
		block := cltypes.NewSignedBeaconBlock(&beaconCfg, clparams.GloasVersion)
		block.Block.Slot = beaconCfg.SlotsPerEpoch * 2 * 4
		bodyRoot, err := block.Block.Body.HashSSZ()
		require.NoError(t, err)
		anchorState := state.New(&beaconCfg)
		anchorState.SetVersion(clparams.GloasVersion)
		require.NoError(t, anchorState.SetSlot(block.Block.Slot))
		anchorState.SetGenesisValidatorsRoot(common.HexToHash("0x01"))
		anchorState.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{
			Slot:          block.Block.Slot,
			ProposerIndex: block.Block.ProposerIndex,
			ParentRoot:    block.Block.ParentRoot,
			BodyRoot:      bodyRoot,
		})
		// The block's state root must match the anchor state, so the block's root is the anchor root.
		block.Block.StateRoot, err = anchorState.HashSSZ()
		require.NoError(t, err)
		baseGraph, err := fork_graph.NewForkGraphDisk(anchorState, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
		require.NoError(t, err)
		store, err := forkchoice.NewForkChoiceStore(nil, anchorState, nil, pool.NewOperationsPool(&beaconCfg),
			failingDumpForkGraph{ForkGraph: baseGraph, err: dumpErr}, beaconevents.NewEventEmitter(), nil, nil,
			public_keys_registry.NewInMemoryPublicKeysRegistry(), validator_params.NewValidatorParams(), false, nil)
		require.NoError(t, err)
		cfg := &Cfg{
			beaconCfg:      &beaconCfg,
			forkChoice:     store,
			indiciesDB:     mdbxtest.NewTestDB(t, dbcfg.ChainDB),
			blockCollector: &gloasCollectorTest{},
			dirs:           datadir.New(t.TempDir()),
		}

		_, _, err = processDownloadedBlockBatches(t.Context(), t.Context(), log.Root(), cfg, block.Block.Slot-1, true, []*cltypes.SignedBeaconBlock{block}, nil)
		require.ErrorIs(t, err, dumpErr)
		require.ErrorIs(t, err, network2.ErrUnattributableProcess)
	})
}
