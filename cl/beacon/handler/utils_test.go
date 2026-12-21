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

package handler

import (
	"bytes"
	"context"
	"sync"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	sync_mock_services "github.com/erigontech/erigon/cl/beacon/synced_data/mock_services"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/p2p"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	blob_storage_mock "github.com/erigontech/erigon/cl/persistence/blob_storage/mock_services"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/persistence/state/historical_states_reader"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	mock_services2 "github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	gossip_mock "github.com/erigontech/erigon/cl/phase1/network/gossip/mock_services"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	"github.com/erigontech/erigon/cl/phase1/network/services/mock_services"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

func TestMain(m *testing.M) {
	cfg := clparams.MainnetBeaconConfig
	clparams.InitGlobalStaticConfig(&cfg)
	m.Run()
}

var testGenesisClock = sync.OnceValues(func() (uint64, common.Hash) {
	genesis, err := initial_state.GetGenesisState(context.Background(), chainspec.MainnetChainID)
	if err != nil {
		panic(err)
	}
	return genesis.GenesisTime(), genesis.GenesisValidatorsRoot()
})

type handlerFixtureRow struct {
	key, value []byte
}

var handlerChainFixtures [clparams.ElectraVersion + 1]struct {
	once           sync.Once
	tables         map[string][]handlerFixtureRow
	firstBlockRoot common.Hash
	err            error
}

func testNetworkConfig() *clparams.NetworkConfig {
	mainnet := clparams.NetworkConfigs[chainspec.MainnetChainID]
	return &clparams.NetworkConfig{GossipMaxSize: mainnet.GossipMaxSize, AttestationSubnetCount: mainnet.AttestationSubnetCount}
}

// selectCurrentHead publishes the memoized head state as the selected head, as fork choice does
// after choosing it. The stall gates fail closed without a matching selection.
func selectCurrentHead(syncedData synced_data.SyncedData) {
	manager, ok := syncedData.(*synced_data.SyncedDataManager)
	if !ok {
		return
	}
	if root, slot, ok := manager.StateHead(); ok {
		manager.OnSelectedHead(root, slot)
	}
}

func setupTestingHandler(t *testing.T, v clparams.StateVersion, logger log.Logger, useRealSyncDataMgr bool) (db kv.RwDB, blocks []*cltypes.SignedBeaconBlock, f afero.Fs, preState, postState *state.CachingBeaconState, h *ApiHandler, opPool pool.OperationsPool, syncedData synced_data.SyncedData, fcu *mock_services2.ForkChoiceStorageMock, vp *validator_params.ValidatorParams) {
	return setupTestingHandlerWithPeerHeads(t, v, logger, useRealSyncDataMgr, nil)
}

func setupTestingHandlerWithPeerHeads(t *testing.T, v clparams.StateVersion, logger log.Logger, useRealSyncDataMgr bool, peerHeads *p2p.PeerHeads) (db kv.RwDB, blocks []*cltypes.SignedBeaconBlock, f afero.Fs, preState, postState *state.CachingBeaconState, h *ApiHandler, opPool pool.OperationsPool, syncedData synced_data.SyncedData, fcu *mock_services2.ForkChoiceStorageMock, vp *validator_params.ValidatorParams) {
	ctrl := gomock.NewController(t)
	bcfg := clparams.MainnetBeaconConfig
	switch v {
	case clparams.Phase0Version:
		blocks, preState, postState = tests.GetPhase0Random()
	case clparams.BellatrixVersion:
		bcfg.AltairForkEpoch = 1
		bcfg.BellatrixForkEpoch = 1
		blocks, preState, postState = tests.GetBellatrixRandom()
	case clparams.CapellaVersion:
		bcfg.AltairForkEpoch = 1
		bcfg.BellatrixForkEpoch = 1
		bcfg.CapellaForkEpoch = 1
		blocks, preState, postState = tests.GetCapellaRandom()
	case clparams.ElectraVersion:
		bcfg.AltairForkEpoch = 1
		bcfg.BellatrixForkEpoch = 1
		bcfg.CapellaForkEpoch = 1
		bcfg.DenebForkEpoch = 1
		bcfg.ElectraForkEpoch = 1
		blocks, preState, postState = tests.GetElectraRandom()
	}
	fcu = mock_services2.NewForkChoiceStorageMock(t)
	db = mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	blobDb := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	reader := tests.NewMockBlockReader()
	for _, block := range blocks {
		reader.U[block.Block.Slot] = block
	}
	firstBlockHeader := blocks[0].SignedBeaconBlockHeader()

	bcfg.InitializeForkSchedule()

	if useRealSyncDataMgr {
		manager := synced_data.NewSyncedDataManager(&bcfg, true)
		require.NoError(t, manager.OnHeadState(postState))
		selectCurrentHead(manager)
		syncedData = manager
	} else {
		syncedData = sync_mock_services.NewMockSyncedData(ctrl)
	}
	ctx := context.Background()
	vt := state_accessors.NewStaticValidatorTable()
	fixture := &handlerChainFixtures[v]
	antiquaryDir := t.TempDir()
	// Nothing inside once.Do may stop the test: a done Once would hand later callers an empty fixture.
	fixture.once.Do(func() {
		if fixture.firstBlockRoot, fixture.err = blocks[0].Block.HashSSZ(); fixture.err != nil {
			return
		}
		fixture.err = db.Update(ctx, func(tx kv.RwTx) error {
			for _, block := range blocks {
				if err := beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true); err != nil {
					return err
				}
				if err := beacon_indicies.WriteHighestFinalized(tx, block.Block.Slot+64); err != nil {
					return err
				}
			}
			return nil
		})
		if fixture.err != nil {
			return
		}
		a := antiquary.NewAntiquary(ctx, nil, preState, vt, &bcfg, datadir.New(antiquaryDir), nil, db, nil, nil, reader, syncedData, logger, true, true, false, false, nil)
		if fixture.err = a.IncrementBeaconState(ctx, blocks[len(blocks)-1].Block.Slot+33); fixture.err != nil {
			return
		}
		tables := make(map[string][]handlerFixtureRow)
		fixture.err = db.View(ctx, func(tx kv.Tx) error {
			names, err := tx.ListTables()
			if err != nil {
				return err
			}
			for _, table := range names {
				if err := tx.ForEach(table, nil, func(k, v []byte) error {
					tables[table] = append(tables[table], handlerFixtureRow{bytes.Clone(k), bytes.Clone(v)})
					return nil
				}); err != nil {
					return err
				}
			}
			return nil
		})
		fixture.tables = tables
	})
	require.NoError(t, fixture.err)
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		for table, rows := range fixture.tables {
			for _, row := range rows {
				if err := tx.Put(table, row.key, row.value); err != nil {
					return err
				}
			}
		}
		return nil
	}))
	vt = state_accessors.NewStaticValidatorTable()
	require.NoError(t, db.View(ctx, func(tx kv.Tx) error { return state_accessors.ReadValidatorsTable(tx, vt) }))
	// historical states reader below
	statesReader := historical_states_reader.NewHistoricalStatesReader(&bcfg, reader, vt, preState, nil, syncedData)
	opPool = pool.NewOperationsPool(&bcfg)
	fcu.Pool = opPool

	genesisTime, genesisRoot := testGenesisClock()
	ethClock := eth_clock.NewEthereumClock(genesisTime, genesisRoot, &bcfg)
	blobStorage := blob_storage.NewBlobStore(blobDb, afero.NewMemMapFs())
	columnStorage := blob_storage_mock.NewMockDataColumnStorage(ctrl)
	require.NoError(t, blobStorage.WriteBlobSidecars(ctx, fixture.firstBlockRoot, []*cltypes.BlobSidecar{
		{
			Index:                    0,
			Blob:                     cltypes.Blob{byte(1)},
			SignedBlockHeader:        firstBlockHeader,
			KzgCommitment:            [48]byte{69},
			CommitmentInclusionProof: solid.NewHashVector(17),
		},
		{
			Index:                    1,
			Blob:                     cltypes.Blob{byte(2)},
			SignedBlockHeader:        firstBlockHeader,
			KzgCommitment:            [48]byte{1},
			CommitmentInclusionProof: solid.NewHashVector(17),
		},
	}))
	syncCommitteeMessagesService := mock_services.NewMockSyncCommitteeMessagesService(ctrl)
	syncContributionService := mock_services.NewMockSyncContributionService(ctrl)
	aggregateAndProofsService := mock_services.NewMockAggregateAndProofService(ctrl)
	voluntaryExitService := mock_services.NewMockVoluntaryExitService(ctrl)
	blsToExecutionChangeService := mock_services.NewMockBLSToExecutionChangeService(ctrl)
	proposerSlashingService := mock_services.NewMockProposerSlashingService(ctrl)
	blockService := mock_services.NewMockBlockService(ctrl)
	blockService.EXPECT().ValidateGossip(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	blockService.EXPECT().CommitGossipReservation(gomock.Any()).AnyTimes()
	blockService.EXPECT().ReleaseGossipReservation(gomock.Any()).AnyTimes()
	blockService.EXPECT().ScheduleBlockForLaterProcessing(gomock.Any()).AnyTimes()
	blockService.EXPECT().SchedulePublishedBlockForLaterProcessing(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ *cltypes.SignedBeaconBlock, store func(context.Context) error) services.PublishedBlockJob {
			return completedPublishedBlockJob{err: store(context.Background())}
		},
	).AnyTimes()

	// ctx context.Context, subnetID *uint64, msg *cltypes.SyncCommitteeMessage) error
	syncCommitteeMessagesService.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, subnetID *uint64, msg *services.SyncCommitteeMessageForGossip) error {
		return h.syncMessagePool.AddSyncCommitteeMessage(postState, *subnetID, msg.SyncCommitteeMessage)
	}).AnyTimes()
	syncCommitteeMessagesService.EXPECT().MarkPublished(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes()

	syncContributionService.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, subnetID *uint64, msg *services.SignedContributionAndProofForGossip) error {
		return h.syncMessagePool.AddSyncContribution(msg.SignedContributionAndProof.Message.Contribution)
	}).AnyTimes()
	aggregateAndProofsService.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, subnetID *uint64, msg *services.SignedAggregateAndProofForGossip) error {
		opPool.AttestationsPool.Insert(msg.SignedAggregateAndProof.Message.Aggregate.Signature, msg.SignedAggregateAndProof.Message.Aggregate)
		return nil
	}).AnyTimes()
	voluntaryExitService.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, subnetID *uint64, msg *services.SignedVoluntaryExitForGossip) error {
		opPool.VoluntaryExitsPool.Insert(msg.SignedVoluntaryExit.VoluntaryExit.ValidatorIndex, msg.SignedVoluntaryExit)
		return nil
	}).AnyTimes()
	blsToExecutionChangeService.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, subnetID *uint64, msg *services.SignedBLSToExecutionChangeForGossip) error {
		opPool.BLSToExecutionChangesPool.Insert(msg.SignedBLSToExecutionChange.Signature, msg.SignedBLSToExecutionChange)
		return nil
	}).AnyTimes()
	proposerSlashingService.EXPECT().ProcessMessage(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, subnetID *uint64, msg *cltypes.ProposerSlashing) error {
		opPool.ProposerSlashingsPool.Insert(pool.ComputeKeyForProposerSlashing(msg), msg)
		return nil
	}).AnyTimes()

	gossipManager := gossip_mock.NewMockGossip(ctrl)
	gossipManager.EXPECT().Publish(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	gossipManager.EXPECT().PublishToForkDigest(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	gossipManager.EXPECT().PublishBackground(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	gossipManager.EXPECT().SubscribeWithExpiry(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	vp = validator_params.NewValidatorParams()
	h = NewApiHandler(
		logger,
		testNetworkConfig(),
		ethClock,
		&bcfg,
		db,
		fcu,
		opPool,
		reader,
		syncedData,
		statesReader,
		nil,
		"test-version", &beacon_router_configuration.RouterConfiguration{
			Beacon:     true,
			Node:       true,
			Builder:    true,
			Config:     true,
			Debug:      true,
			Events:     true,
			Validator:  true,
			Lighthouse: true,
		}, nil, blobStorage, columnStorage, nil, vp, nil, nil, fcu.SyncContributionPool, nil, nil,
		syncCommitteeMessagesService,
		syncContributionService,
		aggregateAndProofsService,
		nil,
		voluntaryExitService,
		blsToExecutionChangeService,
		proposerSlashingService,
		blockService,
		nil,
		nil,
		gossipManager,
		false,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		peerHeads,
	) // TODO: add tests
	h.o.Do(h.init)
	return
}
