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
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

func TestWriteGenesisBeaconBlockGloas(t *testing.T) {
	config := clparams.MainnetBeaconConfig
	genesisState := state.New(&config)
	genesisState.SetVersion(clparams.GloasVersion)
	genesisHash := common.Hash{0x11}
	genesisState.SetLatestBlockHash(genesisHash)
	bid := genesisState.GetLatestExecutionPayloadBid()
	bid.ParentBlockHash = genesisHash
	genesisState.SetLatestExecutionPayloadBid(bid)

	body := cltypes.NewBeaconBody(&config, clparams.GloasVersion)
	body.SyncAggregate = cltypes.NewSyncAggregateWithSize(int(config.SyncCommitteeSize) / 8)
	body.SignedExecutionPayloadBid.Message = bid
	bodyRoot, err := body.HashSSZ()
	require.NoError(t, err)
	genesisState.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{BodyRoot: bodyRoot})
	genesisRoot, err := genesisState.BlockRoot()
	require.NoError(t, err)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)

	gloasBody := cltypes.NewBeaconBody(&config, clparams.GloasVersion)
	initGenesisBeaconBody(gloasBody, genesisState, &config)
	require.NotNil(t, gloasBody.SyncAggregate)
	require.NoError(t, writeGenesisBeaconBlock(t.Context(), &Cfg{
		state: genesisState, beaconCfg: &config, indiciesDB: db,
	}))

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	header, _, err := beacon_indicies.ReadSignedHeaderByBlockRoot(tx, genesisRoot)
	require.NoError(t, err)
	require.NotNil(t, header, "the genesis body must match the state's bid and be persisted")
	require.Equal(t, common.Hash(bodyRoot), header.Header.BodyRoot)
	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, config.GenesisSlot)
	require.NoError(t, err)
	require.Equal(t, common.Hash(genesisRoot), canonicalRoot)
}

func TestWriteGenesisBeaconBlockIzar(t *testing.T) {
	config := clparams.MainnetBeaconConfig
	genesisState := state.New(&config)
	genesisState.SetVersion(clparams.IzarVersion)
	genesisHash := common.Hash{0x11}
	genesisState.SetLatestBlockHash(genesisHash)
	bid := genesisState.GetLatestExecutionPayloadBid()
	bid.ParentBlockHash = genesisHash
	genesisState.SetLatestExecutionPayloadBid(bid)

	body := cltypes.NewBeaconBody(&config, clparams.IzarVersion)
	initGenesisBeaconBody(body, genesisState, &config)
	require.Nil(t, body.SyncAggregate)
	require.Equal(t, bid, body.SignedExecutionPayloadBid.Message)

	expected := cltypes.NewBeaconBody(&config, clparams.IzarVersion)
	expected.SignedExecutionPayloadBid.Message = bid
	bodyRoot, err := expected.HashSSZ()
	require.NoError(t, err)
	genesisState.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{BodyRoot: bodyRoot})
	genesisRoot, err := genesisState.BlockRoot()
	require.NoError(t, err)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)

	require.NoError(t, writeGenesisBeaconBlock(t.Context(), &Cfg{
		state: genesisState, beaconCfg: &config, indiciesDB: db,
	}))

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	header, _, err := beacon_indicies.ReadSignedHeaderByBlockRoot(tx, genesisRoot)
	require.NoError(t, err)
	require.NotNil(t, header, "the izar genesis body must match the state's bid and be persisted")
	require.Equal(t, common.Hash(bodyRoot), header.Header.BodyRoot)
	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, config.GenesisSlot)
	require.NoError(t, err)
	require.Equal(t, common.Hash(genesisRoot), canonicalRoot)
}

func TestWriteGenesisBeaconBlockIndexesTheRootOfAnUnknownBody(t *testing.T) {
	config := clparams.MainnetBeaconConfig
	genesisState := state.New(&config)
	genesisState.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{BodyRoot: common.Hash{0x22}})
	genesisRoot, err := genesisState.BlockRoot()
	require.NoError(t, err)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)

	require.NoError(t, writeGenesisBeaconBlock(t.Context(), &Cfg{
		state: genesisState, beaconCfg: &config, indiciesDB: db,
	}))

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, genesisRoot)
	require.NoError(t, err)
	require.NotNil(t, slot)
	require.Equal(t, config.GenesisSlot, *slot)
	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, config.GenesisSlot)
	require.NoError(t, err)
	require.Zero(t, canonicalRoot)
}

// newGenesisStartCfg returns a Cfg whose slot 0 state header matches the default genesis
// body, so DownloadHistoricalBlocks really writes the genesis block.
func newGenesisStartCfg(t *testing.T) *Cfg {
	t.Helper()
	fixture := newLockOrderFixture(t, 0)
	cfg := fixture.cfg
	cfg.syncedData = fixture.syncedData
	cfg.state = fixture.headState
	cfg.dirs = datadir.New(t.TempDir())
	cfg.indiciesDB = mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg.antiquary = antiquary.NewAntiquary(t.Context(), nil, nil, nil, cfg.beaconCfg, datadir.Dirs{}, nil, nil, nil, nil, nil, nil, log.New(), false, false, false, false, nil)

	require.Equal(t, clparams.Phase0Version, cfg.state.Version())
	bodyRoot, err := cltypes.NewBeaconBody(cfg.beaconCfg, cfg.state.Version()).HashSSZ()
	require.NoError(t, err)
	cfg.state.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{BodyRoot: bodyRoot})
	return cfg
}

// A genesis start returns from DownloadHistoricalBlocks without running the history
// download stage, so it must mark the antiquary backfilled itself.
func TestDownloadHistoricalBlocksMarksAntiquaryBackfilledAtGenesis(t *testing.T) {
	cfg := newGenesisStartCfg(t)
	require.False(t, cfg.antiquary.Backfilled())

	stage := ConsensusClStages().Stages[DownloadHistoricalBlocks]
	require.NoError(t, stage.ActionFunc(t.Context(), log.New(), cfg, Args{}))

	tx, err := cfg.indiciesDB.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, 0)
	require.NoError(t, err)
	header, _, err := beacon_indicies.ReadSignedHeaderByBlockRoot(tx, canonicalRoot)
	require.NoError(t, err)
	require.NotNil(t, header, "the genesis block must be written before the antiquary is marked backfilled")

	require.True(t, cfg.antiquary.Backfilled(), "a genesis start has nothing to download, so the antiquary must be marked backfilled")
	require.True(t, cfg.hasDownloaded)
}

// If the genesis write fails, the stage must run again instead of being marked done,
// otherwise the antiquary is never marked backfilled until a restart.
func TestDownloadHistoricalBlocksRetriesAfterGenesisWriteFails(t *testing.T) {
	cfg := newGenesisStartCfg(t)
	cfg.indiciesDB = &blockWriteErrorDB{RwDB: cfg.indiciesDB, err: errors.New("update failed"), failures: 1}

	stage := ConsensusClStages().Stages[DownloadHistoricalBlocks]
	start := time.Now()
	require.ErrorContains(t, stage.ActionFunc(t.Context(), log.New(), cfg, Args{}), "update failed")
	require.GreaterOrEqual(t, time.Since(start), genesisRetryDelay, "a failed genesis start must wait before it is retried")

	require.Equal(t, DownloadHistoricalBlocks, MetaCatchingUp(Args{hasDownloaded: cfg.hasDownloaded}))
	require.False(t, cfg.antiquary.Backfilled())

	// The retry writes the genesis block and finishes the stage.
	require.NoError(t, stage.ActionFunc(t.Context(), log.New(), cfg, Args{}))
	require.True(t, cfg.antiquary.Backfilled())
	require.True(t, cfg.hasDownloaded)
}

// A shutdown during the wait after a failed genesis write must return the
// cancellation with the write error, so the stage loop sees a normal shutdown.
func TestDownloadHistoricalBlocksGenesisWriteFailsDuringShutdown(t *testing.T) {
	cfg := newGenesisStartCfg(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg.indiciesDB = &blockWriteErrorDB{RwDB: cfg.indiciesDB, err: errors.New("update failed"), failures: 1, onWriteError: cancel}

	err := ConsensusClStages().Stages[DownloadHistoricalBlocks].ActionFunc(ctx, log.New(), cfg, Args{})
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "failed to write genesis beacon block: update failed")
	require.False(t, cfg.hasDownloaded)
}
