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

package handler

import (
	"bytes"
	"context"
	"errors"
	"math/big"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	syncmock "github.com/erigontech/erigon/cl/beacon/synced_data/mock_services"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/phase1/network/services"
	"github.com/erigontech/erigon/cl/phase1/stages"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/attestation_producer"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/execmodule/chainreader"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
)

type preparationExecutionClient struct {
	*execution_client.ExecutionClientDirect
	forkChoiceHeads       []common.Hash
	forkChoiceFinalized   []common.Hash
	forkChoiceSafe        []common.Hash
	forkChoiceErr         error
	buildHeadValidOnError bool
	afterForkChoice       func()
	productionID          []byte
	collectedID           []byte
	startPayloadBuildHook func()
	newPayloadHook        func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error)
}

func (c *preparationExecutionClient) NewPayload(ctx context.Context, payload *cltypes.Eth1Block, parentRoot *common.Hash, hashes []common.Hash, requests []hexutil.Bytes) (execution_client.PayloadStatus, error) {
	if c.newPayloadHook != nil {
		return c.newPayloadHook(ctx, payload, parentRoot, hashes, requests)
	}
	return c.ExecutionClientDirect.NewPayload(ctx, payload, parentRoot, hashes, requests)
}

func (c *preparationExecutionClient) ForkChoiceUpdate(ctx context.Context, finalized, safe, head common.Hash, attrs *engine_types.PayloadAttributes, version clparams.StateVersion) ([]byte, bool, error) {
	c.forkChoiceHeads = append(c.forkChoiceHeads, head)
	c.forkChoiceFinalized = append(c.forkChoiceFinalized, finalized)
	c.forkChoiceSafe = append(c.forkChoiceSafe, safe)
	if c.forkChoiceErr != nil {
		return nil, attrs != nil && c.buildHeadValidOnError, c.forkChoiceErr
	}
	id, valid, err := c.ExecutionClientDirect.ForkChoiceUpdate(ctx, finalized, safe, head, attrs, version)
	if c.afterForkChoice != nil {
		c.afterForkChoice()
	}
	if attrs != nil {
		c.productionID = bytes.Clone(id)
	}
	return id, valid, err
}

func (c *preparationExecutionClient) GetAssembledBlock(ctx context.Context, id []byte, version clparams.StateVersion) (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
	c.collectedID = bytes.Clone(id)
	return c.ExecutionClientDirect.GetAssembledBlock(ctx, id, version)
}

func (c *preparationExecutionClient) StartPayloadBuild(ctx context.Context, head common.Hash, attrs *engine_types.PayloadAttributes) ([]byte, error) {
	if c.startPayloadBuildHook != nil {
		c.startPayloadBuildHook()
	}
	return c.ExecutionClientDirect.StartPayloadBuild(ctx, head, attrs)
}

func TestGloasFullParentPreparationWithExecutionModule(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		fixture := newGloasPreparationIntegrationFixture(t)
		require.True(t, fixture.store.IsPayloadVerified(fixture.parentRoot))
		executionHead, _, _, err := fixture.reader.GetForkChoice(ctx)
		require.NoError(t, err)
		require.Equal(t, fixture.seedHash, executionHead, "NewPayload must leave fork choice at the EMPTY parent")
		head, executionHead := fixture.runForkChoice(t)
		require.Equal(t, forkchoice.ForkChoiceNode{Root: fixture.parentRoot, PayloadStatus: cltypes.PayloadStatusFull}, head)
		require.Equal(t, fixture.parentPayload.Payload.BlockHash, executionHead)
		require.NoError(t, fixture.handler.indiciesDB.View(ctx, func(tx kv.Tx) error {
			root, err := beacon_indicies.ReadCanonicalBlockRoot(tx, fixture.parentSlot)
			require.NoError(t, err)
			require.Equal(t, fixture.parentRoot, root, "the ForkChoice stage must publish the canonical head")
			return nil
		}))

		targetSlot := fixture.parentSlot + 1
		proposer, err := fixture.parentState.GetBeaconProposerIndexForSlot(targetSlot)
		require.NoError(t, err)
		fixture.handler.validatorParams.SetFeeRecipient(proposer, common.Address{0x42})
		callsBeforePreparation := len(fixture.engine.forkChoiceHeads)
		preparationCtx, cancel := context.WithCancel(ctx)
		done := fixture.handler.StartPayloadPreparation(preparationCtx)
		t.Cleanup(func() { cancel(); <-done })
		var prepared preparedPayloadRecord
		require.Eventually(t, func() bool {
			fixture.handler.preparedPayload.mu.Lock()
			defer fixture.handler.preparedPayload.mu.Unlock()
			prepared = fixture.handler.preparedPayload.payloads[targetSlot]
			return len(prepared.id) != 0
		}, time.Until(fixture.handler.ethClock.GetSlotTime(targetSlot)), 10*time.Millisecond)
		cancel()
		<-done
		require.Len(t, fixture.engine.forkChoiceHeads, callsBeforePreparation)
		require.NotEmpty(t, prepared.id)
		require.True(t, prepared.primedAt.Before(fixture.handler.ethClock.GetSlotTime(targetSlot)))
		require.NoError(t, common.Sleep(ctx, time.Until(fixture.handler.ethClock.GetSlotTime(targetSlot))))
		warmup := time.Since(prepared.primedAt)
		require.Greater(t, warmup, minimumPreparationLead)
		t.Logf("FULL-parent builder warmup before production: %s", warmup)

		productionState, err := fixture.parentState.Copy()
		require.NoError(t, err)
		require.NoError(t, transition.DefaultMachine.ProcessSlots(productionState, targetSlot))
		body, _, err := fixture.handler.produceBeaconBody(ctx, fixture.parentSlot, fixture.parentRoot, productionState, targetSlot, common.Bytes96{0xc0}, common.Hash{})
		require.NoError(t, err)
		require.Equal(t, fixture.parentPayload.Payload.BlockHash, body.SignedExecutionPayloadBid.Message.ParentBlockHash)
		require.Equal(t, prepared.id, fixture.engine.productionID)
		require.Equal(t, prepared.id, fixture.engine.collectedID)
		_, _, mismatch := fixture.handler.preparedPayload.warmupAndMismatch(targetSlot, fixture.engine.productionID, time.Now())
		require.False(t, mismatch)
	})
}

type gloasPreparationIntegrationFixture struct {
	module         *execmoduletester.ExecModuleTester
	reader         chainreader.ChainReaderWriterEth1
	engine         *preparationExecutionClient
	handler        *ApiHandler
	store          *forkchoice.ForkChoiceStore
	synced         *synced_data.SyncedDataManager
	anchor         *state.CachingBeaconState
	seedHash       common.Hash
	parentState    *state.CachingBeaconState
	parentBlock    *cltypes.SignedBeaconBlock
	parentRoot     common.Hash
	parentSlot     uint64
	parentPayload  *selfBuildPayload
	parentEnvelope *cltypes.SignedExecutionPayloadEnvelope
}

func newGloasPreparationIntegrationFixture(t *testing.T) *gloasPreparationIntegrationFixture {
	t.Helper()
	return newGloasPreparationIntegrationFixtureWithParentEnvelope(t, true)
}

func newGloasPreparationIntegrationFixtureWithParentEnvelope(t *testing.T, applyParentEnvelope bool) *gloasPreparationIntegrationFixture {
	t.Helper()
	module := execmoduletester.New(t, execmoduletester.WithTxPool(), execmoduletester.WithChainConfig(chain.AllProtocolChanges))
	seed, err := module.GenerateChain(1, nil)
	require.NoError(t, err)
	require.NoError(t, module.InsertChain(seed))
	reader := chainreader.NewChainReaderEth1(module.ChainConfig, module.ExecModule, time.Second)
	direct, err := execution_client.NewExecutionClientDirect(reader, nil)
	require.NoError(t, err)
	engine := &preparationExecutionClient{ExecutionClientDirect: direct}

	fixtureState, handler, _, _, _ := setupGloasPreparationTest(t)
	anchor := state.New(handler.beaconChainCfg)
	require.NoError(t, fixtureState.CopyInto(anchor))
	anchorSlot := (anchor.Slot()/handler.beaconChainCfg.SlotsPerEpoch + 1) * handler.beaconChainCfg.SlotsPerEpoch
	require.NoError(t, transition.DefaultMachine.ProcessSlots(anchor, anchorSlot))
	anchor.SetGenesisTime(uint64(time.Now().Unix()) - (anchorSlot+1)*handler.beaconChainCfg.SecondsPerSlot - 2)
	seedHash := seed.TopBlock.Hash()
	anchor.SetLatestBlockHash(seedHash)
	anchor.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{ParentBlockHash: seedHash, GasLimit: seed.TopBlock.GasLimit()})
	anchorTemplate, err := anchor.Copy()
	require.NoError(t, err)
	store, synced := initGloasIntegrationStore(t, handler, anchor, engine)

	parentState, parentBlock, parentEnvelope, parentPayload, parentRoot, parentSlot := produceGloasIntegrationChild(t, handler, anchor, store.AnchorRoot(), anchor.LatestBlockHeader().Slot)
	store.OnTick(utils.SecondsToMilliseconds(anchor.GenesisTime() + parentSlot*handler.beaconChainCfg.SecondsPerSlot))
	importIntegrationBlock(t, handler.indiciesDB, store, parentBlock)
	if applyParentEnvelope {
		acceptGossipIntegrationEnvelope(t, store, parentBlock, parentEnvelope)
	}

	return &gloasPreparationIntegrationFixture{
		module: module, reader: reader, engine: engine, handler: handler, store: store, synced: synced,
		anchor: anchorTemplate, seedHash: seedHash, parentState: parentState, parentBlock: parentBlock,
		parentRoot: parentRoot, parentSlot: parentSlot, parentPayload: parentPayload, parentEnvelope: parentEnvelope,
	}
}

func initGloasIntegrationStore(t *testing.T, handler *ApiHandler, anchor *state.CachingBeaconState, engine *preparationExecutionClient) (*forkchoice.ForkChoiceStore, *synced_data.SyncedDataManager) {
	t.Helper()
	clock := eth_clock.NewEthereumClock(anchor.GenesisTime(), anchor.GenesisValidatorsRoot(), handler.beaconChainCfg)
	synced := synced_data.NewSyncedDataManager(handler.beaconChainCfg, true)
	graph, err := fork_graph.NewForkGraphDisk(anchor, synced, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	handler.emitters = beaconevents.NewEventEmitter()
	store, err := forkchoice.NewForkChoiceStore(clock, anchor, engine, pool.NewOperationsPool(handler.beaconChainCfg), graph, handler.emitters, synced, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), handler.validatorParams, false, nil)
	require.NoError(t, err)
	handler.engine, handler.forkchoiceStore, handler.syncedData, handler.ethClock = engine, store, synced, clock
	require.NoError(t, synced.OnHeadStateWithBlockRoot(anchor, store.AnchorRoot()))
	return store, synced
}

func (f *gloasPreparationIntegrationFixture) runForkChoice(t *testing.T) (forkchoice.ForkChoiceNode, common.Hash) {
	t.Helper()
	head, executionHead := runGloasIntegrationForkChoice(t, f.store, f.engine, f.handler, f.synced)
	require.Equal(t, f.parentRoot, f.synced.HeadRoot(), "the ForkChoice stage must materialize its head")
	requireCommittedExecutionHead(t, f, executionHead)
	return head, executionHead
}

type preparationSentinel struct {
	sentinelproto.SentinelClient
}

func (*preparationSentinel) SetStatus(context.Context, *sentinelproto.Status, ...grpc.CallOption) (*sentinelproto.EmptyMessage, error) {
	return &sentinelproto.EmptyMessage{}, nil
}

func (*preparationSentinel) PeersInfo(context.Context, *sentinelproto.PeersInfoRequest, ...grpc.CallOption) (*sentinelproto.PeersInfoResponse, error) {
	return &sentinelproto.PeersInfoResponse{}, nil
}

func newGloasIntegrationStageCfg(
	t *testing.T,
	store *forkchoice.ForkChoiceStore,
	engine execution_client.ExecutionEngine,
	handler *ApiHandler,
	synced *synced_data.SyncedDataManager,
) *stages.Cfg {
	t.Helper()
	anchor, err := store.GetStateAtBlockRoot(store.AnchorRoot())
	require.NoError(t, err)
	beaconRPC := rpc.NewBeaconRpcP2P(t.Context(), &preparationSentinel{}, handler.beaconChainCfg, handler.ethClock)
	cfg := stages.ClStagesCfg(
		t.Context(), beaconRPC, nil, handler.ethClock, handler.beaconChainCfg, anchor,
		engine, store, handler.indiciesDB, nil, handler.blockReader, datadir.New(t.TempDir()),
		clparams.CaplinConfig{}, synced, handler.emitters, handler.blobStoage,
		attestation_producer.New(handler.beaconChainCfg), nil,
	)
	// ForkChoice does not use the history collector. Its large mmap can overlap the race
	// detector's heap region, so release it before the stage starts allocating state data.
	require.NoError(t, cfg.Close())
	return cfg
}

func runGloasIntegrationForkChoice(
	t *testing.T,
	store *forkchoice.ForkChoiceStore,
	engine execution_client.ExecutionEngine,
	handler *ApiHandler,
	synced *synced_data.SyncedDataManager,
) (forkchoice.ForkChoiceNode, common.Hash) {
	t.Helper()
	cfg := newGloasIntegrationStageCfg(t, store, engine, handler, synced)
	require.NoError(t, stages.ConsensusClStages().Stages[stages.ForkChoice].ActionFunc(t.Context(), log.Root(), cfg, stages.Args{}))

	head, _, err := store.GetHeadNode()
	require.NoError(t, err)
	executionHead, ready := store.GetExecutionHead(head)
	require.True(t, ready)
	return head, executionHead
}

func produceGloasIntegrationChild(
	t *testing.T,
	handler *ApiHandler,
	baseState *state.CachingBeaconState,
	baseRoot common.Hash,
	baseSlot uint64,
) (*state.CachingBeaconState, *cltypes.SignedBeaconBlock, *cltypes.SignedExecutionPayloadEnvelope, *selfBuildPayload, common.Hash, uint64) {
	t.Helper()
	targetSlot := baseState.Slot() + 1
	proposalState, err := baseState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(proposalState, targetSlot))
	block, err := handler.produceBlock(t.Context(), 0, baseSlot, baseRoot, proposalState, targetSlot, common.Bytes96{0xc0}, common.Hash{})
	require.NoError(t, err)
	postState, _, err := handler.processProducedBlock(proposalState, block)
	require.NoError(t, err)
	block.StateRoot, err = postState.HashSSZ()
	require.NoError(t, err)
	signedBlock := &cltypes.SignedBeaconBlock{Block: block.ToExecution().Block}
	root, err := signedBlock.Block.HashSSZ()
	require.NoError(t, err)
	payload, ok := handler.selfBuildPayloads.Get(block.BeaconBody.SignedExecutionPayloadBid.Message.BlockHash)
	require.True(t, ok)
	envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
		Payload: payload.Payload, ExecutionRequests: payload.ExecutionRequests,
		BuilderIndex: clparams.BuilderIndexSelfBuild, BeaconBlockRoot: root, ParentBeaconBlockRoot: signedBlock.Block.ParentRoot,
	}}
	return postState, signedBlock, envelope, payload, root, targetSlot
}

func applyGossipIntegrationEnvelope(
	t *testing.T,
	db kv.RwDB,
	store *forkchoice.ForkChoiceStore,
	block *cltypes.SignedBeaconBlock,
	envelope *cltypes.SignedExecutionPayloadEnvelope,
) {
	t.Helper()
	importIntegrationBlock(t, db, store, block)
	acceptGossipIntegrationEnvelope(t, store, block, envelope)
}

func importIntegrationBlock(t *testing.T, db kv.RwDB, store *forkchoice.ForkChoiceStore, block *cltypes.SignedBeaconBlock) {
	t.Helper()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, false)
	}))
	require.NoError(t, store.OnBlock(t.Context(), block, true, false, false))
}

func acceptGossipIntegrationEnvelope(
	t *testing.T,
	store *forkchoice.ForkChoiceStore,
	block *cltypes.SignedBeaconBlock,
	envelope *cltypes.SignedExecutionPayloadEnvelope,
) {
	t.Helper()
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	blockState, err := store.GetStateAtBlockRoot(root)
	require.NoError(t, err)
	require.NotNil(t, blockState)
	emitter := beaconevents.NewEventEmitter()
	events := make(chan *beaconevents.EventStream, 1)
	subscription := emitter.Operation().Subscribe(events)
	defer subscription.Unsubscribe()
	// The fixture uses validator index + 1 as the BLS secret key. Reuse it so envelope
	// signatures can be checked without changing the stored validator keys.
	keyBytes := new(big.Int).SetUint64(block.Block.ProposerIndex + 1).FillBytes(make([]byte, 32))
	key, err := bls.NewPrivateKeyFromBytes(keyBytes)
	require.NoError(t, err)
	validator, err := blockState.ValidatorForValidatorIndex(int(block.Block.ProposerIndex))
	require.NoError(t, err)
	require.Equal(t, validator.PublicKey(), [48]byte(bls.CompressPublicKey(key.PublicKey())), "the signing key must match the fixture's proposer")
	signExecutionPayloadEnvelope(t, blockState, block.Block.Slot, envelope, key)
	service := services.NewExecutionPayloadService(t.Context(), nil, store, eth_clock.NewEthereumClockWithNow(0, common.Hash{}, blockState.BeaconConfig(), time.Now), blockState.BeaconConfig(), emitter, nil)
	encoded, err := envelope.EncodeSSZ(nil)
	require.NoError(t, err)
	decoded, err := service.DecodeGossipMessage("", encoded, clparams.GloasVersion)
	require.NoError(t, err)
	require.NoError(t, service.ProcessMessage(t.Context(), nil, decoded))
	select {
	case event := <-events:
		require.Equal(t, beaconevents.OpExecutionPayloadGossip, event.Event)
		require.Equal(t, common.Hash(root), event.Data.(*beaconevents.ExecutionPayloadGossipData).BlockRoot)
	default:
		t.Fatal("the gossip service did not accept and announce the envelope")
	}
	waitForGossipIntegrationImport(t, store, root, envelope.Message.BuilderIndex)
	require.True(t, store.HasEnvelope(root))
}

func waitForGossipIntegrationImport(t *testing.T, store *forkchoice.ForkChoiceStore, root common.Hash, builderIndex uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := store.ClaimExecutionPayloadEnvelopeForGossip(ctx, root, builderIndex)
	require.ErrorIs(t, err, forkchoice.ErrExecutionPayloadEnvelopeAlreadySeen)
}

func prepareGossipIntegrationEnvelope(
	t *testing.T,
	fixture *gloasPreparationIntegrationFixture,
	block *cltypes.SignedBeaconBlock,
	envelope *cltypes.SignedExecutionPayloadEnvelope,
) (services.ExecutionPayloadService, common.Hash) {
	t.Helper()
	importIntegrationBlock(t, fixture.handler.indiciesDB, fixture.store, block)
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	blockState, err := fixture.store.GetStateAtBlockRoot(root)
	require.NoError(t, err)
	require.NotNil(t, blockState)
	keyBytes := new(big.Int).SetUint64(block.Block.ProposerIndex + 1).FillBytes(make([]byte, 32))
	key, err := bls.NewPrivateKeyFromBytes(keyBytes)
	require.NoError(t, err)
	signExecutionPayloadEnvelope(t, blockState, block.Block.Slot, envelope, key)
	return services.NewExecutionPayloadService(t.Context(), nil, fixture.store, eth_clock.NewEthereumClockWithNow(0, common.Hash{}, blockState.BeaconConfig(), time.Now), blockState.BeaconConfig(), beaconevents.NewEventEmitter(), nil), root
}

func TestGloasGossipAcceptsEnvelopeWhenELInvalidatesPayload(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		_, childBlock, childEnvelope, _, childRoot, childSlot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)
		fixture.store.OnTick(utils.SecondsToMilliseconds(fixture.anchor.GenesisTime() + childSlot*fixture.handler.beaconChainCfg.SecondsPerSlot))
		service, root := prepareGossipIntegrationEnvelope(t, fixture, childBlock, childEnvelope)
		require.Equal(t, childRoot, root)
		newPayloadCalled := make(chan struct{})
		fixture.engine.newPayloadHook = func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			close(newPayloadCalled)
			return execution_client.PayloadStatusInvalidated, nil
		}

		require.NoError(t, service.ProcessMessage(t.Context(), nil, childEnvelope))
		select {
		case <-newPayloadCalled:
		case <-time.After(5 * time.Second):
			t.Fatal("NewPayload was not called")
		}
		require.Eventually(t, func() bool {
			status, ok := fixture.store.GetRecentExecutionPayloadStatus(childEnvelope.Message.Payload.BlockHash)
			return ok && status == execution_client.PayloadStatusInvalidated
		}, 5*time.Second, 10*time.Millisecond)
		waitForGossipIntegrationImport(t, fixture.store, childRoot, childEnvelope.Message.BuilderIndex)
		require.False(t, fixture.store.HasEnvelope(childRoot))
	})
}

func TestGloasGossipReturnsBeforeNewPayloadFinishes(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		_, childBlock, childEnvelope, _, childRoot, childSlot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)
		fixture.store.OnTick(utils.SecondsToMilliseconds(fixture.anchor.GenesisTime() + childSlot*fixture.handler.beaconChainCfg.SecondsPerSlot))
		service, _ := prepareGossipIntegrationEnvelope(t, fixture, childBlock, childEnvelope)
		newPayloadCalled := make(chan struct{})
		releaseNewPayload := make(chan struct{})
		var releaseOnce sync.Once
		t.Cleanup(func() { releaseOnce.Do(func() { close(releaseNewPayload) }) })
		fixture.engine.newPayloadHook = func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			close(newPayloadCalled)
			<-releaseNewPayload
			return execution_client.PayloadStatusValidated, nil
		}
		verdict := make(chan error, 1)
		go func() { verdict <- service.ProcessMessage(t.Context(), nil, childEnvelope) }()
		select {
		case <-newPayloadCalled:
		case <-time.After(5 * time.Second):
			t.Fatal("NewPayload was not called")
		}

		select {
		case err := <-verdict:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("gossip verdict waited for NewPayload")
		}
		releaseOnce.Do(func() { close(releaseNewPayload) })
		waitForGossipIntegrationImport(t, fixture.store, childRoot, childEnvelope.Message.BuilderIndex)
		require.True(t, fixture.store.HasEnvelope(childRoot))
	})
}

func TestGloasGossipRejectsEnvelopeWithMismatchedPrevRandao(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		_, childBlock, childEnvelope, _, _, childSlot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)
		envelope := childEnvelope.Message
		envelope.Payload.PrevRandao[0]++
		requestsHash := cltypes.ComputeExecutionRequestHash(cltypes.GetExecutionRequestsList(fixture.handler.beaconChainCfg, envelope.ExecutionRequests))
		hash, err := envelope.Payload.ComputeBlockHash(&envelope.ParentBeaconBlockRoot, requestsHash, nil)
		require.NoError(t, err)
		envelope.Payload.BlockHash = hash
		childBlock.Block.Body.SignedExecutionPayloadBid.Message.BlockHash = hash
		postState, err := fixture.parentState.Copy()
		require.NoError(t, err)
		require.NoError(t, transition.TransitionState(postState, childBlock, nil, false))
		childBlock.Block.StateRoot, err = postState.HashSSZ()
		require.NoError(t, err)
		envelope.BeaconBlockRoot, err = childBlock.Block.HashSSZ()
		require.NoError(t, err)
		fixture.store.OnTick(utils.SecondsToMilliseconds(fixture.anchor.GenesisTime() + childSlot*fixture.handler.beaconChainCfg.SecondsPerSlot))
		service, childRoot := prepareGossipIntegrationEnvelope(t, fixture, childBlock, childEnvelope)

		err = service.ProcessMessage(t.Context(), nil, childEnvelope)
		require.ErrorIs(t, err, forkchoice.ErrInvalidExecutionPayloadEnvelope)
		require.ErrorContains(t, err, "randao")
		token, err := fixture.store.TryClaimExecutionPayloadEnvelopeForGossip(childRoot, childEnvelope.Message.BuilderIndex)
		require.NoError(t, err)
		fixture.store.FinishExecutionPayloadEnvelopeForGossip(token, false)
		require.False(t, fixture.store.HasEnvelope(childRoot))
	})
}

func TestGloasGossipRejectsEnvelopeWithBadSignature(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		_, childBlock, childEnvelope, _, _, childSlot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)
		fixture.store.OnTick(utils.SecondsToMilliseconds(fixture.anchor.GenesisTime() + childSlot*fixture.handler.beaconChainCfg.SecondsPerSlot))
		service, _ := prepareGossipIntegrationEnvelope(t, fixture, childBlock, childEnvelope)
		childEnvelope.Signature[0]++

		err := service.ProcessMessage(t.Context(), nil, childEnvelope)
		require.Error(t, err)
		require.NotErrorIs(t, err, services.ErrIgnore)
	})
}

func TestGloasCanonicalForkChoiceAdvancesExecutionHeadOverUnverifiedFullHead(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		fixture.runForkChoice(t)
		_, childBlock, childEnvelope, childPayload, childRoot, childSlot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)

		importModule := execmoduletester.New(t, execmoduletester.WithTxPool(), execmoduletester.WithChainConfig(chain.AllProtocolChanges))
		importSeed, err := importModule.GenerateChain(1, nil)
		require.NoError(t, err)
		require.Equal(t, fixture.seedHash, importSeed.TopBlock.Hash())
		require.NoError(t, importModule.InsertChain(importSeed))
		importReader := chainreader.NewChainReaderEth1(importModule.ChainConfig, importModule.ExecModule, time.Second)
		importDirect, err := execution_client.NewExecutionClientDirect(importReader, nil)
		require.NoError(t, err)
		importEngine := &preparationExecutionClient{ExecutionClientDirect: importDirect}

		anchor, err := fixture.anchor.Copy()
		require.NoError(t, err)
		synced := synced_data.NewSyncedDataManager(fixture.handler.beaconChainCfg, true)
		graph, err := fork_graph.NewForkGraphDisk(anchor, synced, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
		require.NoError(t, err)
		store, err := forkchoice.NewForkChoiceStore(
			fixture.handler.ethClock, anchor, importEngine, pool.NewOperationsPool(fixture.handler.beaconChainCfg), graph,
			beaconevents.NewEventEmitter(), synced, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(),
			fixture.handler.validatorParams, false, nil,
		)
		require.NoError(t, err)
		store.OnTick(utils.SecondsToMilliseconds(anchor.GenesisTime() + fixture.parentSlot*fixture.handler.beaconChainCfg.SecondsPerSlot))
		applyGossipIntegrationEnvelope(t, fixture.handler.indiciesDB, store, fixture.parentBlock, fixture.parentEnvelope)
		require.True(t, store.IsPayloadVerified(fixture.parentRoot))
		store.OnTick(utils.SecondsToMilliseconds(anchor.GenesisTime() + childSlot*fixture.handler.beaconChainCfg.SecondsPerSlot))
		applyGossipIntegrationEnvelope(t, fixture.handler.indiciesDB, store, childBlock, childEnvelope)
		require.False(t, store.IsPayloadVerified(childRoot))

		head, _, err := store.GetHeadNode()
		require.NoError(t, err)
		require.Equal(t, forkchoice.ForkChoiceNode{Root: childRoot, PayloadStatus: cltypes.PayloadStatusFull}, head)
		before, _, _, err := importReader.GetForkChoice(t.Context())
		require.NoError(t, err)
		require.NotEqual(t, childPayload.Payload.BlockHash, before)

		_, sent := runGloasIntegrationForkChoice(t, store, importEngine, fixture.handler, synced)
		require.Equal(t, childPayload.Payload.BlockHash, sent)
		require.True(t, store.IsPayloadVerified(childRoot))
		require.Equal(t, childRoot, synced.HeadRoot())
		importModule.ExecModule.WaitIdle(t.Context())
		after, _, _, err := importReader.GetForkChoice(t.Context())
		require.NoError(t, err)
		require.Equal(t, childPayload.Payload.BlockHash, after)
	})
}

func TestGloasPreparationDiscardsBuildAfterPayloadInvalidation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		fixture.runForkChoice(t)
		targetSlot := fixture.parentSlot + 1
		proposer, err := fixture.parentState.GetBeaconProposerIndexForSlot(targetSlot)
		require.NoError(t, err)
		fixture.handler.validatorParams.SetFeeRecipient(proposer, common.Address{0x42})
		fixture.engine.startPayloadBuildHook = func() {
			fixture.store.MarkPayloadStatus(fixture.parentRoot, fixture.parentPayload.Payload.BlockHash, execution_client.PayloadStatusInvalidated)
		}

		_, err = preparePayloadForTest(t, fixture.handler, targetSlot)

		require.ErrorIs(t, err, errGloasPayloadPending)
		require.Empty(t, fixture.handler.preparedPayload.payloads)
	})
}

func TestGloasPreparationDiscardsBuildAfterHeadChange(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		fixture.runForkChoice(t)
		_, childBlock, _, _, childRoot, childSlot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)
		targetSlot := childSlot + 1
		proposer, err := fixture.parentState.GetBeaconProposerIndexForSlot(targetSlot)
		require.NoError(t, err)
		fixture.handler.validatorParams.SetFeeRecipient(proposer, common.Address{0x42})
		fixture.engine.startPayloadBuildHook = func() {
			fixture.store.OnTick(utils.SecondsToMilliseconds(fixture.anchor.GenesisTime() + childSlot*fixture.handler.beaconChainCfg.SecondsPerSlot))
			require.NoError(t, fixture.store.OnBlock(t.Context(), childBlock, true, false, false))
		}

		_, err = preparePayloadForTest(t, fixture.handler, targetSlot)

		// Import cancellation takes priority over the final head check.
		require.ErrorIs(t, err, forkchoice.ErrPayloadImportInProgress)
		head, _, err := fixture.store.GetHeadNode()
		require.NoError(t, err)
		require.Equal(t, childRoot, head.Root)
		require.Empty(t, fixture.handler.preparedPayload.payloads)
	})
}

func signExecutionPayloadEnvelope(
	t *testing.T,
	blockState *state.CachingBeaconState,
	blockSlot uint64,
	envelope *cltypes.SignedExecutionPayloadEnvelope,
	key *bls.PrivateKey,
) {
	t.Helper()
	domain, err := blockState.GetDomain(blockState.BeaconConfig().DomainBeaconBuilder, state.GetEpochAtSlot(blockState.BeaconConfig(), blockSlot))
	require.NoError(t, err)
	signingRoot, err := fork.ComputeSigningRoot(envelope.Message, domain)
	require.NoError(t, err)
	copy(envelope.Signature[:], key.Sign(signingRoot[:]).Bytes())
}

type preparationCollectionClient struct {
	*execution_client.ExecutionClientDirect
	prepareErr      error
	productionID    []byte
	collectedID     []byte
	firstCollection time.Time
}

func (c *preparationCollectionClient) StartPayloadBuild(ctx context.Context, head common.Hash, attrs *engine_types.PayloadAttributes) ([]byte, error) {
	if c.prepareErr != nil {
		return nil, c.prepareErr
	}
	return c.ExecutionClientDirect.StartPayloadBuild(ctx, head, attrs)
}

func (c *preparationCollectionClient) ForkChoiceUpdate(ctx context.Context, finalized, safe, head common.Hash, attrs *engine_types.PayloadAttributes, version clparams.StateVersion) ([]byte, bool, error) {
	id, valid, err := c.ExecutionClientDirect.ForkChoiceUpdate(ctx, finalized, safe, head, attrs, version)
	if attrs != nil {
		c.productionID = bytes.Clone(id)
	}
	return id, valid, err
}

func (c *preparationCollectionClient) GetAssembledBlock(ctx context.Context, id []byte, version clparams.StateVersion) (*cltypes.Eth1Block, *engine_types.BlobsBundle, *typesproto.RequestsBundle, *big.Int, error) {
	if c.firstCollection.IsZero() {
		c.firstCollection = time.Now()
		c.collectedID = bytes.Clone(id)
	}
	return c.ExecutionClientDirect.GetAssembledBlock(ctx, id, version)
}

type preparationCollectionPath struct {
	name              string
	advanceToEpochEnd bool
	gloasAtCurrent    bool
	gloasAtNextEpoch  bool
	fullHead          bool
	buildOnFull       bool
	canonicalFull     bool
	wantParentFull    bool
}

type preparationCollectionFixture struct {
	handler         *ApiHandler
	engine          *preparationCollectionClient
	cfg             clparams.BeaconChainConfig
	headState       *state.CachingBeaconState
	productionState *state.CachingBeaconState
	parentHash      common.Hash
	fullHash        common.Hash
	baseRoot        common.Hash
	currentSlot     uint64
	targetSlot      uint64
	version         clparams.StateVersion
	proposer        uint64
	slotStart       time.Time
}

func newPreparationCollectionFixture(t *testing.T, path preparationCollectionPath) *preparationCollectionFixture {
	t.Helper()
	_, _, _, _, initialState, handler, _, synced, store, validators := setupTestingHandler(t, clparams.ElectraVersion, log.Root(), false)
	cfg := *handler.beaconChainCfg
	cfg.SecondsPerSlot = 4
	currentEpoch := initialState.Slot() / cfg.SlotsPerEpoch
	if path.gloasAtNextEpoch {
		cfg.FuluForkEpoch = currentEpoch
		cfg.GloasForkEpoch = currentEpoch + 1
	} else if path.gloasAtCurrent {
		cfg.FuluForkEpoch = currentEpoch
		cfg.GloasForkEpoch = currentEpoch
	}
	cfg.InitializeForkSchedule()
	handler.beaconChainCfg = &cfg
	headState := state.New(&cfg)
	require.NoError(t, initialState.CopyInto(headState))
	if cfg.FuluForkEpoch == currentEpoch {
		require.NoError(t, headState.UpgradeToFulu())
	}
	if cfg.GloasForkEpoch == currentEpoch {
		require.NoError(t, headState.UpgradeToGloas())
	}
	if path.advanceToEpochEnd {
		require.NoError(t, transition.DefaultMachine.ProcessSlots(headState, (currentEpoch+1)*cfg.SlotsPerEpoch-1))
	}
	currentSlot := headState.Slot()
	targetSlot := currentSlot + 1
	version := cfg.GetCurrentStateVersion(targetSlot / cfg.SlotsPerEpoch)
	timestamp := uint64(time.Now().Add(4 * time.Second).Unix())
	headState.SetGenesisTime(timestamp - targetSlot*cfg.SecondsPerSlot)
	latestHeader := headState.LatestBlockHeader()
	latestHeader.Slot = currentSlot
	headState.SetLatestBlockHeader(&latestHeader)

	elCfg := *chain.AllProtocolChanges
	if version.Before(clparams.FuluVersion) {
		elCfg.OsakaTime = nil
	}
	if version.Before(clparams.GloasVersion) {
		elCfg.AmsterdamTime = nil
	} else if path.gloasAtNextEpoch {
		elCfg.AmsterdamTime = &timestamp
	}
	module := execmoduletester.New(t, execmoduletester.WithChainConfig(&elCfg), execmoduletester.WithTxPool())
	blocks, err := module.GenerateChain(2, nil)
	require.NoError(t, err)
	require.NoError(t, module.InsertChain(blocks))
	parent, full := blocks.Blocks[0], blocks.TopBlock
	client, err := execution_client.NewExecutionClientDirect(chainreader.NewChainReaderEth1(&elCfg, module.ExecModule, time.Minute), nil)
	require.NoError(t, err)
	canonical := parent.Hash()
	if path.canonicalFull {
		canonical = full.Hash()
	}
	module.ExecModule.WaitIdle(t.Context())
	_, _, err = client.ForkChoiceUpdate(t.Context(), parent.Hash(), parent.Hash(), canonical, nil, version)
	require.NoError(t, err)
	module.ExecModule.WaitIdle(t.Context())
	forkChoice, err := module.ExecModule.GetForkChoice(t.Context())
	require.NoError(t, err)
	require.Equal(t, canonical, forkChoice.HeadHash)
	engine := &preparationCollectionClient{ExecutionClientDirect: client}
	handler.engine = engine
	baseRoot := common.Hash{0x41}
	store.HeadVal = baseRoot
	store.HeadSlotVal = currentSlot
	store.HeadPayloadStatusVal = cltypes.PayloadStatusEmpty
	payloadHeader := headState.LatestExecutionPayloadHeader()
	payloadHeader.BlockHash = parent.Hash()
	payloadHeader.BlockNumber = parent.NumberU64()
	payloadHeader.GasLimit = parent.GasLimit()
	headState.SetLatestExecutionPayloadHeader(payloadHeader)
	if headState.Version() >= clparams.GloasVersion {
		headState.SetLatestBlockHash(parent.Hash())
		headState.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{
			ParentBlockHash: parent.Hash(), BlockHash: full.Hash(), Slot: currentSlot,
			GasLimit: parent.GasLimit(), BuilderIndex: clparams.BuilderIndexSelfBuild,
		})
	}
	if path.fullHead {
		store.HeadPayloadStatusVal = cltypes.PayloadStatusFull
		store.VerifiedPayloads = map[common.Hash]bool{baseRoot: true}
		buildOnFull := path.buildOnFull
		store.ShouldBuildOnFullVal = &buildOnFull
		store.SetEnvelope(baseRoot, &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{
			ExecutionRequests: cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.GloasVersion),
		}})
	}
	productionState, err := headState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(productionState, targetSlot))
	proposer, err := productionState.GetBeaconProposerIndexForSlot(targetSlot)
	require.NoError(t, err)
	validators.SetFeeRecipient(proposer, common.Address{0x42})
	syncedMock := synced.(*syncmock.MockSyncedData)
	syncedMock.EXPECT().SelectedHead().Return(baseRoot, currentSlot, true).AnyTimes()
	syncedMock.EXPECT().ViewHeadStateWithIdentity(gomock.Any()).DoAndReturn(func(view synced_data.ViewHeadStateWithIdentityFn) error {
		return view(headState, baseRoot, currentSlot)
	}).AnyTimes()
	fixture := &preparationCollectionFixture{
		handler: handler, engine: engine, cfg: cfg, headState: headState, productionState: productionState,
		parentHash: parent.Hash(), fullHash: full.Hash(), baseRoot: baseRoot, currentSlot: currentSlot,
		targetSlot: targetSlot, version: version, proposer: proposer,
	}
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetSlotTime(targetSlot).DoAndReturn(func(uint64) time.Time {
		// Only collection timing depends on elapsed wall-clock time in this test.
		if fixture.slotStart.IsZero() {
			return time.Now().Add(time.Duration(cfg.SecondsPerSlot) * time.Second)
		}
		return fixture.slotStart
	}).AnyTimes()
	handler.ethClock = clock
	return fixture
}

func TestPayloadPreparationCollectionWithExecutionModule(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	paths := []preparationCollectionPath{
		{name: "ordinary"},
		{name: "epoch", advanceToEpochEnd: true},
		{name: "first_gloas", advanceToEpochEnd: true, gloasAtNextEpoch: true},
		{name: "empty", gloasAtCurrent: true},
		{name: "full", gloasAtCurrent: true, fullHead: true, buildOnFull: true, canonicalFull: true, wantParentFull: true},
		{name: "full_to_empty", gloasAtCurrent: true, fullHead: true, canonicalFull: true},
	}
	for _, path := range paths {
		needsForkChoice := path.fullHead && !path.buildOnFull
		preparations := []string{"prepared", "absent", "mismatch"}
		if !needsForkChoice {
			preparations = append(preparations, "failed")
		}
		for _, preparation := range preparations {
			t.Run(path.name+"/"+preparation, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					fixture := newPreparationCollectionFixture(t, path)
					if preparation == "failed" {
						fixture.engine.prepareErr = errors.New("temporary execution failure")
					}
					if preparation != "absent" {
						_, err := preparePayloadForTest(t, fixture.handler, fixture.targetSlot)
						switch {
						case needsForkChoice:
							require.ErrorIs(t, err, errGloasPathNeedsForkChoice)
						case preparation == "failed":
							require.ErrorIs(t, err, fixture.engine.prepareErr)
						default:
							require.NoError(t, err)
						}
					}
					prepared := fixture.handler.preparedPayload.payloads[fixture.targetSlot]
					if preparation == "mismatch" {
						fixture.handler.validatorParams.SetFeeRecipient(fixture.proposer, common.Address{0x43})
						if needsForkChoice {
							fixture.handler.preparedPayload.set(fixture.targetSlot, []byte{0xff}, fixture.baseRoot, time.Now().Add(-time.Second))
						}
					}
					reused := preparation == "prepared" && !needsForkChoice
					if reused {
						time.Sleep(maximumPreparedAdvance(&fixture.cfg, fixture.version))
					}
					fixture.slotStart = time.Now()
					normal := computeBlockBuilderWindow(fixture.slotStart, fixture.slotStart, &fixture.cfg, fixture.version, 0)
					block, err := fixture.handler.produceBlock(t.Context(), 3, fixture.currentSlot, fixture.baseRoot, fixture.productionState, fixture.targetSlot, common.Bytes96{0xc0}, common.Hash{})
					require.NoError(t, err)
					require.NotNil(t, block)
					payload := block.BeaconBody.ExecutionPayload
					if fixture.version >= clparams.GloasVersion {
						built, ok := fixture.handler.selfBuildPayloads.Get(block.BeaconBody.SignedExecutionPayloadBid.Message.BlockHash)
						require.True(t, ok)
						payload = built.Payload
					}
					wantParent := fixture.parentHash
					if path.wantParentFull {
						wantParent = fixture.fullHash
					}
					require.Equal(t, wantParent, payload.ParentHash)
					require.Equal(t, fixture.currentSlot, fixture.headState.Slot(), "preparation must only advance its copied state")
					require.Equal(t, fixture.engine.productionID, fixture.engine.collectedID)
					if reused {
						require.Equal(t, prepared.id, fixture.engine.collectedID)
						require.True(t, fixture.engine.firstCollection.Before(normal.firstGetAt), "prepared collection must start before the normal window")
					} else {
						require.False(t, fixture.engine.firstCollection.Before(normal.firstGetAt), "ordinary collection timing must be retained")
						if len(prepared.id) > 0 {
							require.NotEqual(t, prepared.id, fixture.engine.collectedID)
						}
					}
				})
			})
		}
	}
}

// afterHeadSelectionStore runs hook once, when publication asks for the execution head lock after selecting the head.
type afterHeadSelectionStore struct {
	forkchoice.ForkChoiceStorage
	hook func()
}

func (s *afterHeadSelectionStore) TryLockExecutionHead() (func(), bool) {
	if hook := s.hook; hook != nil {
		s.hook = nil
		hook()
	}
	return s.ForkChoiceStorage.TryLockExecutionHead()
}

// publishGloasIntegrationBlock publishes an already imported block, because the fixture's blocks carry no valid signatures.
func publishGloasIntegrationBlock(t *testing.T, fixture *gloasPreparationIntegrationFixture, block *cltypes.SignedBeaconBlock, slot uint64) error {
	t.Helper()
	return publishGloasIntegrationBlockWithContext(t, t.Context(), fixture, block, slot)
}

func publishGloasIntegrationBlockWithContext(t *testing.T, ctx context.Context, fixture *gloasPreparationIntegrationFixture, block *cltypes.SignedBeaconBlock, slot uint64) error {
	t.Helper()
	if fixture.handler.attestationProducer == nil {
		fixture.handler.attestationProducer = attestation_producer.New(fixture.handler.beaconChainCfg)
	}
	fixture.store.OnTick(utils.SecondsToMilliseconds(fixture.anchor.GenesisTime() + slot*fixture.handler.beaconChainCfg.SecondsPerSlot))
	importIntegrationBlock(t, fixture.handler.indiciesDB, fixture.store, block)
	return fixture.handler.storeBlockAndBlobs(ctx, block, nil, nil, BlockPublishingValidationConsensus, func() {})
}

func TestStoreBlockAndBlobsSkipsHeadWhileTheExecutionHeadLockIsHeld(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		fixture.runForkChoice(t)
		_, block, _, _, _, slot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)
		recorder := &installRecordingSyncedData{SyncedDataManager: fixture.synced, store: fixture.store}
		fixture.handler.syncedData = recorder
		unlock, err := fixture.store.LockExecutionHead(t.Context())
		require.NoError(t, err)
		defer unlock()
		syncedHead := fixture.synced.HeadRoot()
		callsBefore := len(fixture.engine.forkChoiceHeads)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		require.NoError(t, publishGloasIntegrationBlockWithContext(t, ctx, fixture, block, slot))

		require.Empty(t, fixture.engine.forkChoiceHeads[callsBefore:])
		require.Equal(t, syncedHead, fixture.synced.HeadRoot())
		require.Zero(t, recorder.spareTakes, "a skipped publication leaves the spare head state with the stage")
	})
}

type installRecordingSyncedData struct {
	*synced_data.SyncedDataManager
	store         forkchoice.ForkChoiceStorage
	copiedInstall bool
	ownedInstalls int
	ownedLocked   bool
	spareTakes    int
}

func (s *installRecordingSyncedData) TakeSpareHeadState() *state.CachingBeaconState {
	s.spareTakes++
	return s.SyncedDataManager.TakeSpareHeadState()
}

func (s *installRecordingSyncedData) isLocked() bool {
	unlock, ok := s.store.TryLockExecutionHead()
	if ok {
		unlock()
	}
	return !ok
}

func (s *installRecordingSyncedData) OnHeadStateWithBlockRoot(headState *state.CachingBeaconState, root common.Hash) error {
	s.copiedInstall = true
	return s.SyncedDataManager.OnHeadStateWithBlockRoot(headState, root)
}

func (s *installRecordingSyncedData) OnOwnedHeadStateWithBlockRoot(headState *state.CachingBeaconState, root common.Hash) error {
	s.ownedInstalls++
	s.ownedLocked = s.isLocked()
	return s.SyncedDataManager.OnOwnedHeadStateWithBlockRoot(headState, root)
}

type ownedCopyStore struct {
	forkchoice.ForkChoiceStorage
	synced *installRecordingSyncedData
	copies int
	locked bool
}

func (s *ownedCopyStore) recordCopy() {
	s.copies++
	s.locked = s.locked || s.synced.isLocked()
}

func (s *ownedCopyStore) GetStateAtBlockRoot(root common.Hash) (*state.CachingBeaconState, error) {
	s.recordCopy()
	return s.ForkChoiceStorage.GetStateAtBlockRoot(root)
}

func (s *ownedCopyStore) GetOwnedStateAtBlockRoot(root common.Hash, reuse *state.CachingBeaconState) (*state.CachingBeaconState, error) {
	s.recordCopy()
	return s.ForkChoiceStorage.GetOwnedStateAtBlockRoot(root, reuse)
}

func TestStoreBlockAndBlobsInstallsTheSingleOwnedHeadStateCopyMadeBeforeTheExecutionHeadLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		fixture.runForkChoice(t)
		_, block, _, _, root, slot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)
		recorder := &installRecordingSyncedData{SyncedDataManager: fixture.synced, store: fixture.store}
		store := &ownedCopyStore{ForkChoiceStorage: fixture.store, synced: recorder}
		fixture.handler.syncedData = recorder
		fixture.handler.forkchoiceStore = store

		require.NoError(t, publishGloasIntegrationBlock(t, fixture, block, slot))

		require.Equal(t, root, fixture.synced.HeadRoot())
		require.Equal(t, 1, recorder.ownedInstalls, "publication installs the head state it owns")
		require.False(t, recorder.copiedInstall, "installing a copy would copy the state under the execution head lock")
		require.True(t, recorder.ownedLocked, "the install is ordered with the stage by the execution head lock")
		require.Equal(t, 1, store.copies, "publication copies the head state once")
		require.False(t, store.locked, "no state is copied while the execution head lock is held")
		require.Zero(t, recorder.spareTakes, "the spare head state stays with the stage")
	})
}

func TestStoreBlockAndBlobsSendsFullHeadWhenEnvelopeAppliesAfterHeadSelection(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		fixture.runForkChoice(t)
		_, block, envelope, payload, root, slot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)
		bid := block.Block.Body.GetSignedExecutionPayloadBid().Message
		require.NotEqual(t, bid.ParentBlockHash, bid.BlockHash)
		fixture.handler.forkchoiceStore = &afterHeadSelectionStore{
			ForkChoiceStorage: fixture.store,
			hook: func() {
				head, _, err := fixture.store.GetHeadNode()
				require.NoError(t, err)
				require.Equal(t, forkchoice.ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusEmpty}, head)
				acceptGossipIntegrationEnvelope(t, fixture.store, block, envelope)
			},
		}
		callsBefore := len(fixture.engine.forkChoiceHeads)

		require.NoError(t, publishGloasIntegrationBlock(t, fixture, block, slot))

		require.Equal(t, []common.Hash{payload.Payload.BlockHash}, fixture.engine.forkChoiceHeads[callsBefore:])
	})
}

func TestStoreBlockAndBlobsSendsBidBlockHashForUnverifiedFullHead(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		_, stageHash := fixture.runForkChoice(t)
		_, block, _, _, root, slot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)
		bid := block.Block.Body.GetSignedExecutionPayloadBid().Message
		fixture.engine.forkChoiceErr = execution_client.ErrForkChoiceUpdateBusy
		fixture.handler.forkchoiceStore = &headNodeStore{ForkChoiceStorage: fixture.store, status: cltypes.PayloadStatusFull}
		callsBefore := len(fixture.engine.forkChoiceHeads)

		require.NoError(t, publishGloasIntegrationBlock(t, fixture, block, slot))

		require.False(t, fixture.store.IsPayloadVerified(root))
		require.Equal(t, bid.ParentBlockHash, fixture.store.GetEth1Hash(root), "no envelope arrived, so the cached hash is the bid's parent hash")
		require.Equal(t, []common.Hash{bid.BlockHash}, fixture.engine.forkChoiceHeads[callsBefore:])
		require.Equal(t, stageHash, fixture.store.LastExecutionHead(), "a busy FCU is not recorded")
	})
}

func newGloasFixtureWithOptimisticParent(t *testing.T) *gloasPreparationIntegrationFixture {
	t.Helper()
	f := newGloasPreparationIntegrationFixtureWithParentEnvelope(t, false)
	f.engine.newPayloadHook = func(ctx context.Context, payload *cltypes.Eth1Block, parent *common.Hash, hashes []common.Hash, requests []hexutil.Bytes) (execution_client.PayloadStatus, error) {
		_, err := f.engine.ExecutionClientDirect.NewPayload(ctx, payload, parent, hashes, requests)
		return execution_client.PayloadStatusNotValidated, err
	}
	acceptGossipIntegrationEnvelope(t, f.store, f.parentBlock, f.parentEnvelope)
	f.module.ExecModule.WaitIdle(t.Context())
	head, _, err := f.store.GetHeadNode()
	require.NoError(t, err)
	require.True(t, f.store.IsNodeOptimistic(head))
	return f
}

func TestGloasProposalBuildAppliesParentVerdict(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status execution_client.PayloadStatus
		err    error
	}{
		{"valid", execution_client.PayloadStatusValidated, nil},
		{"valid without a build ID", execution_client.PayloadStatusValidated, execution_client.ErrForkChoiceUpdateNoPayloadID},
		{"invalid", execution_client.PayloadStatusInvalidated, nil},
		{"busy", execution_client.PayloadStatusNotValidated, execution_client.ErrForkChoiceUpdateBusy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGloasFixtureWithOptimisticParent(t)
			f.engine.forkChoiceErr = tc.err
			f.engine.buildHeadValidOnError = tc.status == execution_client.PayloadStatusValidated
			if tc.status == execution_client.PayloadStatusInvalidated {
				f.engine.forkChoiceErr = &execution_client.InvalidPayloadError{LatestValidHash: f.seedHash}
			}
			slot := f.parentSlot + 2
			f.handler.ethClock = slotStartClock{EthereumClock: f.handler.ethClock, slot: slot, start: time.Now()}
			proposal, err := f.parentState.Copy()
			require.NoError(t, err)
			require.NoError(t, transition.DefaultMachine.ProcessSlots(proposal, slot))
			before := len(f.engine.forkChoiceHeads)

			body, _, err := f.handler.produceBeaconBody(t.Context(), f.parentSlot, f.parentRoot, proposal, slot, common.Bytes96{0xc0}, common.Hash{})

			require.ErrorIs(t, err, f.engine.forkChoiceErr)
			require.Equal(t, []common.Hash{f.parentPayload.Payload.BlockHash}, f.engine.forkChoiceHeads[before:])
			got, found := f.store.GetRecentExecutionPayloadStatusByRoot(f.parentRoot)
			require.True(t, found)
			require.Equal(t, tc.status, got)
			if tc.status == execution_client.PayloadStatusInvalidated {
				require.ErrorIs(t, err, errForkChoiceHeadChanged)
				require.Nil(t, body, "external bids also depend on the rejected parent")
			} else {
				require.NotNil(t, body)
			}
		})
	}
}

func TestGloasProposalBuildRejectsParent(t *testing.T) {
	f := newGloasPreparationIntegrationFixtureWithParentEnvelope(t, false)
	slot := f.parentSlot + 1
	proposal, err := f.parentState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(proposal, slot))
	bid := &cltypes.SignedExecutionPayloadBid{Message: newTestExecutionPayloadBid(slot, 0, 1)}
	bid.Message.ParentBlockHash = f.seedHash
	bid.Message.ParentBlockRoot = f.parentRoot
	bid.Message.GasLimit = proposal.GetLatestExecutionPayloadBid().GasLimit
	f.handler.epbsPool = pool.NewEpbsPool()
	f.handler.epbsPool.StoreHighestBid(pool.HighestBidKey{Slot: slot, ParentBlockHash: f.seedHash, ParentBlockRoot: f.parentRoot}, bid)

	requireRejected := func(t *testing.T, store *forkchoice.ForkChoiceStore, reply error, want execution_client.PayloadStatus) {
		t.Helper()
		f.engine.forkChoiceErr = reply
		before := len(f.engine.forkChoiceHeads)
		options := &gloasBlockProductionOptions{builderConfig: &cltypes.BuilderConfig{BuilderBoostFactor: 100}}
		ctx := context.WithValue(t.Context(), gloasBlockProductionOptionsKey{}, options)
		block, err := f.handler.produceBlock(ctx, 100, f.parentSlot, f.parentRoot, proposal, slot, common.Bytes96{0xc0}, common.Hash{})
		require.ErrorIs(t, err, errForkChoiceHeadChanged)
		require.ErrorIs(t, err, reply)
		require.Nil(t, block)
		require.Nil(t, options.selectedBid)
		require.Equal(t, []common.Hash{f.seedHash}, f.engine.forkChoiceHeads[before:])
		status, known := store.GetRecentExecutionPayloadStatus(f.seedHash)
		require.True(t, known)
		require.Equal(t, want, status)
	}
	t.Run("validated during the local build", func(t *testing.T) {
		status, known := f.store.GetRecentExecutionPayloadStatus(f.seedHash)
		require.True(t, known)
		require.EqualValues(t, execution_client.PayloadStatusValidated, status)
		requireRejected(t, f.store, execution_client.ErrInvalidEnvelope, execution_client.PayloadStatusValidated)
	})
	t.Run("untracked on a receiving node", func(t *testing.T) {
		store, _ := initGloasIntegrationStore(t, f.handler, f.anchor, f.engine)
		store.OnTick(utils.SecondsToMilliseconds(f.anchor.GenesisTime() + f.parentSlot*f.handler.beaconChainCfg.SecondsPerSlot))
		require.NoError(t, store.OnBlock(t.Context(), f.parentBlock, true, false, false))
		_, known := store.GetRecentExecutionPayloadStatus(f.seedHash)
		require.False(t, known)
		head, _, err := store.GetHeadNode()
		require.NoError(t, err)
		require.Equal(t, cltypes.PayloadStatusEmpty, head.PayloadStatus)
		require.Equal(t, f.seedHash, store.GetHeadExecutionHash(head))
		require.False(t, store.IsNodeOptimistic(head))
		requireRejected(t, store, execution_client.ErrInvalidEnvelope, execution_client.PayloadStatusInvalidated)
		requireRejected(t, store, execution_client.ErrForkChoiceUpdateNoPayloadID, execution_client.PayloadStatusInvalidated)
	})
}

func TestPublicationAppliesGloasHeadVerdict(t *testing.T) {
	for _, tc := range []struct {
		name            string
		previouslyValid bool
		rejected        bool
		want            execution_client.PayloadStatus
	}{
		{name: "valid", want: execution_client.PayloadStatusValidated},
		{name: "invalid", rejected: true, want: execution_client.PayloadStatusInvalidated},
		{name: "invalid after valid", previouslyValid: true, rejected: true, want: execution_client.PayloadStatusValidated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGloasFixtureWithOptimisticParent(t)
			if tc.previouslyValid {
				f.store.RecordGloasPayloadResult(f.parentRoot, f.parentPayload.Payload, execution_client.PayloadStatusValidated, nil)
			}
			if tc.rejected {
				f.engine.forkChoiceErr = &execution_client.InvalidPayloadError{LatestValidHash: f.seedHash}
			}
			before := len(f.engine.forkChoiceHeads)
			require.NoError(t, publishGloasIntegrationBlock(t, f, f.parentBlock, f.parentSlot))
			require.Equal(t, []common.Hash{f.parentPayload.Payload.BlockHash}, f.engine.forkChoiceHeads[before:])
			got, found := f.store.GetRecentExecutionPayloadStatusByRoot(f.parentRoot)
			require.True(t, found)
			require.Equal(t, tc.want, got)
		})
	}
}

// checkpointAfterLockStore reports old checkpoints until its execution head lock is taken, then new ones.
// Its execution hashes are the checkpoint roots, and they are only valid while the lock is held.
type checkpointAfterLockStore struct {
	forkchoice.ForkChoiceStorage
	finalized, justified solid.Checkpoint
	locked               bool
}

func (s *checkpointAfterLockStore) TryLockExecutionHead() (func(), bool) {
	unlock, ok := s.ForkChoiceStorage.TryLockExecutionHead()
	if !ok {
		return nil, false
	}
	s.locked = true
	s.finalized = solid.Checkpoint{Epoch: 2, Root: common.Hash{0xf2}}
	s.justified = solid.Checkpoint{Epoch: 3, Root: common.Hash{0xa2}}
	return func() { s.locked = false; unlock() }, true
}

func (s *checkpointAfterLockStore) FinalizedCheckpoint() solid.Checkpoint { return s.finalized }

func (s *checkpointAfterLockStore) JustifiedCheckpoint() solid.Checkpoint { return s.justified }

func (s *checkpointAfterLockStore) GetFinalizedExecutionHash(root common.Hash) common.Hash {
	if !s.locked {
		return common.Hash{}
	}
	return root
}

func TestStoreBlockAndBlobsSendsCheckpointHashesReadUnderTheExecutionHeadLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		fixture.runForkChoice(t)
		_, block, _, _, _, slot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)
		fixture.engine.forkChoiceErr = execution_client.ErrForkChoiceUpdateBusy
		fixture.handler.forkchoiceStore = &checkpointAfterLockStore{
			ForkChoiceStorage: fixture.store,
			finalized:         solid.Checkpoint{Epoch: 1, Root: common.Hash{0xf1}},
			justified:         solid.Checkpoint{Epoch: 2, Root: common.Hash{0xa1}},
		}
		callsBefore := len(fixture.engine.forkChoiceHeads)

		require.NoError(t, publishGloasIntegrationBlock(t, fixture, block, slot))

		require.Equal(t, []common.Hash{{0xf2}}, fixture.engine.forkChoiceFinalized[callsBefore:])
		require.Equal(t, []common.Hash{{0xa2}}, fixture.engine.forkChoiceSafe[callsBefore:])
	})
}

func TestPublicationRecordsExecutionHeadForWakeCheck(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		_, stageHash := fixture.runForkChoice(t)
		require.Equal(t, stageHash, fixture.store.LastExecutionHead())
		_, block, envelope, payload, _, slot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)
		fixture.store.OnTick(utils.SecondsToMilliseconds(fixture.anchor.GenesisTime() + slot*fixture.handler.beaconChainCfg.SecondsPerSlot))
		applyGossipIntegrationEnvelope(t, fixture.handler.indiciesDB, fixture.store, block, envelope)
		require.NotEqual(t, stageHash, payload.Payload.BlockHash)

		require.NoError(t, publishGloasIntegrationBlock(t, fixture, block, slot))

		require.Equal(t, payload.Payload.BlockHash, fixture.store.LastExecutionHead())
	})
}

func TestPublicationAndCanonicalStageKeepEmptyParentExecutionHead(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixtureWithParentEnvelope(t, false)
		_, block, _, _, root, slot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)
		bid := block.Block.Body.GetSignedExecutionPayloadBid().Message
		parentPayloadHash := fixture.parentPayload.Payload.BlockHash
		require.NotEqual(t, parentPayloadHash, bid.ParentBlockHash, "the child must build on the EMPTY parent")
		acceptGossipIntegrationEnvelope(t, fixture.store, fixture.parentBlock, fixture.parentEnvelope)
		callsBefore := len(fixture.engine.forkChoiceHeads)
		fixture.store.OnTick(utils.SecondsToMilliseconds(fixture.anchor.GenesisTime() + slot*fixture.handler.beaconChainCfg.SecondsPerSlot))
		importIntegrationBlock(t, fixture.handler.indiciesDB, fixture.store, block)
		require.Equal(t, bid.ParentBlockHash, fixture.store.GetEth1Hash(root))

		head, canonicalHash := runGloasIntegrationForkChoice(t, fixture.store, fixture.engine, fixture.handler, fixture.synced)
		require.NoError(t, publishGloasIntegrationBlock(t, fixture, block, slot))

		require.Equal(t, forkchoice.ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusEmpty}, head)
		require.Equal(t, bid.ParentBlockHash, canonicalHash)
		require.Equal(t, []common.Hash{bid.ParentBlockHash, bid.ParentBlockHash}, fixture.engine.forkChoiceHeads[callsBefore:], "the canonical stage and publication each send the EMPTY parent hash")
	})
}

// headNodeStore reports a fixed payload status for the head root, as if fork choice selected it.
type headNodeStore struct {
	forkchoice.ForkChoiceStorage
	status cltypes.PayloadStatus
}

func (s *headNodeStore) GetHeadNode() (forkchoice.ForkChoiceNode, uint64, error) {
	head, slot, err := s.ForkChoiceStorage.GetHeadNode()
	head.PayloadStatus = s.status
	return head, slot, err
}

func TestStoreBlockAndBlobsSendsBidParentHashForEmptyHeadWithAppliedEnvelope(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		fixture.runForkChoice(t)
		_, block, envelope, _, root, slot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)
		bid := block.Block.Body.GetSignedExecutionPayloadBid().Message
		require.NotEqual(t, bid.ParentBlockHash, bid.BlockHash)
		fixture.store.OnTick(utils.SecondsToMilliseconds(fixture.anchor.GenesisTime() + slot*fixture.handler.beaconChainCfg.SecondsPerSlot))
		applyGossipIntegrationEnvelope(t, fixture.handler.indiciesDB, fixture.store, block, envelope)
		require.Equal(t, bid.BlockHash, fixture.store.GetEth1Hash(root), "the applied envelope must cache the block's own payload hash")
		fixture.handler.forkchoiceStore = &headNodeStore{ForkChoiceStorage: fixture.store, status: cltypes.PayloadStatusEmpty}
		callsBefore := len(fixture.engine.forkChoiceHeads)
		fixture.store.RecordExecutionHead(common.Hash{0xee}, nil)

		require.NoError(t, publishGloasIntegrationBlock(t, fixture, block, slot))

		require.Equal(t, []common.Hash{bid.ParentBlockHash}, fixture.engine.forkChoiceHeads[callsBefore:])
		require.Equal(t, bid.ParentBlockHash, fixture.store.LastExecutionHead())
	})
}

// beforeExecutionHashStore runs beforeExecutionHash once, before publication resolves the head's execution hash.
type beforeExecutionHashStore struct {
	forkchoice.ForkChoiceStorage
	beforeExecutionHash func(head forkchoice.ForkChoiceNode)
}

func (s *beforeExecutionHashStore) GetHeadExecutionHash(head forkchoice.ForkChoiceNode) common.Hash {
	if hook := s.beforeExecutionHash; hook != nil {
		s.beforeExecutionHash = nil
		hook(head)
	}
	return s.ForkChoiceStorage.GetHeadExecutionHash(head)
}

func requireCommittedExecutionHead(t *testing.T, fixture *gloasPreparationIntegrationFixture, want common.Hash) {
	t.Helper()
	fixture.module.ExecModule.WaitIdle(t.Context())
	actual, _, _, err := fixture.reader.GetForkChoice(t.Context())
	require.NoError(t, err)
	require.Equal(t, want, actual)
}

type producedRootsRecorder struct {
	attestation_producer.AttestationDataProducer
	roots []common.Hash
}

func (p *producedRootsRecorder) ProduceAndCacheAttestationData(baseState *state.CachingBeaconState, root common.Hash, slot uint64) (solid.AttestationData, error) {
	p.roots = append(p.roots, root)
	return p.AttestationDataProducer.ProduceAndCacheAttestationData(baseState, root, slot)
}

func TestStoreBlockAndBlobsSkipsStaleHeadAfterChildImport(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		fixture.runForkChoice(t)
		_, block, envelope, _, root, slot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)
		bid := block.Block.Body.GetSignedExecutionPayloadBid().Message
		var callsAfterStage int
		var childRoot common.Hash
		produced := &producedRootsRecorder{AttestationDataProducer: attestation_producer.New(fixture.handler.beaconChainCfg)}
		fixture.handler.attestationProducer = produced
		fixture.handler.forkchoiceStore = &afterHeadSelectionStore{
			ForkChoiceStorage: fixture.store,
			hook: func() {
				head, _, err := fixture.store.GetHeadNode()
				require.NoError(t, err)
				require.Equal(t, forkchoice.ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusEmpty}, head)
				acceptGossipIntegrationEnvelope(t, fixture.store, block, envelope)
				fullState, err := fixture.store.GetStateAtBlockRoot(root)
				require.NoError(t, err)
				var child *cltypes.SignedBeaconBlock
				var childSlot uint64
				_, child, _, _, childRoot, childSlot = produceGloasIntegrationChild(t, fixture.handler, fullState, root, slot)
				require.Equal(t, bid.BlockHash, child.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash)
				fixture.store.OnTick(utils.SecondsToMilliseconds(fixture.anchor.GenesisTime() + childSlot*fixture.handler.beaconChainCfg.SecondsPerSlot))
				importIntegrationBlock(t, fixture.handler.indiciesDB, fixture.store, child)
				stageHead, _ := runGloasIntegrationForkChoice(t, fixture.store, fixture.engine, fixture.handler, fixture.synced)
				require.Equal(t, forkchoice.ForkChoiceNode{Root: childRoot, PayloadStatus: cltypes.PayloadStatusEmpty}, stageHead)
				callsAfterStage = len(fixture.engine.forkChoiceHeads)
			},
		}

		require.NoError(t, publishGloasIntegrationBlock(t, fixture, block, slot))

		require.Empty(t, fixture.engine.forkChoiceHeads[callsAfterStage:], "publication must not send an FCU once the head moved")
		require.Equal(t, childRoot, fixture.synced.HeadRoot(), "publication must leave the head state the stage installed")
		require.Empty(t, produced.roots, "publication must not cache attestation data for the stale head")
		requireCommittedExecutionHead(t, fixture, bid.BlockHash)
	})
}

type afterProduceStore struct {
	attestation_producer.AttestationDataProducer
	afterProduce func()
}

func (p *afterProduceStore) ProduceAndCacheAttestationData(baseState *state.CachingBeaconState, root common.Hash, slot uint64) (solid.AttestationData, error) {
	data, err := p.AttestationDataProducer.ProduceAndCacheAttestationData(baseState, root, slot)
	if hook := p.afterProduce; hook != nil {
		p.afterProduce = nil
		hook()
	}
	return data, err
}

func TestStoreBlockAndBlobsKeepsStageHeadStateWhenHeadMovesBeforeInstall(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		fixture.runForkChoice(t)
		_, block, envelope, _, root, slot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)
		fixture.store.OnTick(utils.SecondsToMilliseconds(fixture.anchor.GenesisTime() + slot*fixture.handler.beaconChainCfg.SecondsPerSlot))
		applyGossipIntegrationEnvelope(t, fixture.handler.indiciesDB, fixture.store, block, envelope)
		var childRoot common.Hash
		var childHash common.Hash
		stageDone := make(chan error, 1)
		stageCfg := newGloasIntegrationStageCfg(t, fixture.store, fixture.engine, fixture.handler, fixture.synced)
		fixture.handler.attestationProducer = &afterProduceStore{
			AttestationDataProducer: attestation_producer.New(fixture.handler.beaconChainCfg),
			afterProduce: func() {
				fullState, err := fixture.store.GetStateAtBlockRoot(root)
				require.NoError(t, err)
				_, child, childEnvelope, childPayload, childRoot2, childSlot := produceGloasIntegrationChild(t, fixture.handler, fullState, root, slot)
				childRoot, childHash = childRoot2, childPayload.Payload.BlockHash
				fixture.store.OnTick(utils.SecondsToMilliseconds(fixture.anchor.GenesisTime() + childSlot*fixture.handler.beaconChainCfg.SecondsPerSlot))
				applyGossipIntegrationEnvelope(t, fixture.handler.indiciesDB, fixture.store, child, childEnvelope)
				go func() {
					stageDone <- stages.ConsensusClStages().Stages[stages.ForkChoice].ActionFunc(t.Context(), log.Root(), stageCfg, stages.Args{})
				}()
				// The stage either finishes or waits durably for the publication.
				synctest.Wait()
			},
		}

		require.NoError(t, publishGloasIntegrationBlock(t, fixture, block, slot))
		require.NoError(t, <-stageDone)

		require.Equal(t, childRoot, fixture.synced.HeadRoot(), "the stage's head state must not be replaced by the stale publication head")
		requireCommittedExecutionHead(t, fixture, childHash)
	})
}

// headNodeErrStore fails the head lookup publication makes under the execution head lock.
type headNodeErrStore struct {
	forkchoice.ForkChoiceStorage
	err error
}

func (s *headNodeErrStore) GetHeadNode() (forkchoice.ForkChoiceNode, uint64, error) {
	return forkchoice.ForkChoiceNode{}, 0, s.err
}

func TestStoreBlockAndBlobsReturnsHeadNodeError(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		fixture.runForkChoice(t)
		_, block, _, _, _, slot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)
		wantErr := errors.New("head lookup failed")
		fixture.handler.forkchoiceStore = &headNodeErrStore{ForkChoiceStorage: fixture.store, err: wantErr}
		callsBefore := len(fixture.engine.forkChoiceHeads)

		require.ErrorIs(t, publishGloasIntegrationBlock(t, fixture, block, slot), wantErr)

		require.Empty(t, fixture.engine.forkChoiceHeads[callsBefore:])
	})
}

func TestStoreBlockAndBlobsDoesNotRollBackSameRootFullHead(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	synctest.Test(t, func(t *testing.T) {
		fixture := newGloasPreparationIntegrationFixture(t)
		fixture.runForkChoice(t)
		_, block, envelope, _, root, slot := produceGloasIntegrationChild(
			t, fixture.handler, fixture.parentState, fixture.parentRoot, fixture.parentSlot,
		)
		bid := block.Block.Body.GetSignedExecutionPayloadBid().Message
		stageDone := make(chan error, 1)
		stageCfg := newGloasIntegrationStageCfg(t, fixture.store, fixture.engine, fixture.handler, fixture.synced)
		fixture.handler.forkchoiceStore = &beforeExecutionHashStore{
			ForkChoiceStorage: fixture.store,
			beforeExecutionHash: func(head forkchoice.ForkChoiceNode) {
				require.Equal(t, forkchoice.ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusEmpty}, head)
				acceptGossipIntegrationEnvelope(t, fixture.store, block, envelope)
				go func() {
					stageDone <- stages.ConsensusClStages().Stages[stages.ForkChoice].ActionFunc(t.Context(), log.Root(), stageCfg, stages.Args{})
				}()
				// The stage either finishes or waits durably for the publication.
				synctest.Wait()
			},
		}

		fixture.engine.afterForkChoice = sync.OnceFunc(func() { fixture.module.ExecModule.WaitIdle(t.Context()) })
		callsBefore := len(fixture.engine.forkChoiceHeads)

		require.NoError(t, publishGloasIntegrationBlock(t, fixture, block, slot))
		require.NoError(t, <-stageDone)

		require.Equal(t, []common.Hash{bid.ParentBlockHash, bid.BlockHash}, fixture.engine.forkChoiceHeads[callsBefore:])
		requireCommittedExecutionHead(t, fixture, bid.BlockHash)
	})
}

func TestPayloadBuildFinalityHashesAfterCheckpointSync(t *testing.T) {
	for _, anchorHash := range []common.Hash{{1}, {}} {
		t.Run(anchorHash.Hex(), func(t *testing.T) {
			anchor, handler, _, _, _ := setupGloasPreparationTest(t)
			parentHash := common.Hash{2}
			anchor.SetLatestBlockHash(anchorHash)
			anchor.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{ParentBlockHash: anchorHash})
			synced := synced_data.NewSyncedDataManager(handler.beaconChainCfg, true)
			graph, err := fork_graph.NewForkGraphDisk(anchor, synced, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
			require.NoError(t, err)
			clock := eth_clock.NewEthereumClock(anchor.GenesisTime(), anchor.GenesisValidatorsRoot(), handler.beaconChainCfg)
			store, err := forkchoice.NewForkChoiceStore(clock, anchor, nil, pool.NewOperationsPool(handler.beaconChainCfg), graph, handler.emitters, synced, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), handler.validatorParams, false, nil)
			require.NoError(t, err)
			handler.forkchoiceStore = store
			require.Empty(t, store.GetFinalizedExecutionHash(anchor.FinalizedCheckpoint().Root))

			finalized, safe := handler.payloadBuildFinalityHashes(anchor, store.AnchorRoot(), parentHash)
			require.Equal(t, parentHash, finalized, "disabled FCR preserves the existing fallback")
			require.Equal(t, parentHash, safe)
			store.EnableFastConfirmation(anchor.CurrentJustifiedCheckpoint())
			finalized, safe = handler.payloadBuildFinalityHashes(anchor, store.AnchorRoot(), parentHash)
			require.Equal(t, anchorHash, finalized)
			require.Equal(t, anchorHash, safe)
		})
	}
}
