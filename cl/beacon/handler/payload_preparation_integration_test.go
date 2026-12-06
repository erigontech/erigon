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
	"encoding/binary"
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

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	syncmock "github.com/erigontech/erigon/cl/beacon/synced_data/mock_services"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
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
	"github.com/erigontech/erigon/cl/validator/validator_params"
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
	forkChoiceCalls       int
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

func (c *preparationExecutionClient) ForkChoiceUpdate(ctx context.Context, finalized, safe, head common.Hash, attrs *engine_types.PayloadAttributes, version clparams.StateVersion) ([]byte, error) {
	c.forkChoiceCalls++
	id, err := c.ExecutionClientDirect.ForkChoiceUpdate(ctx, finalized, safe, head, attrs, version)
	if attrs != nil {
		c.productionID = bytes.Clone(id)
	}
	return id, err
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
		callsBeforePreparation := fixture.engine.forkChoiceCalls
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
		require.Equal(t, callsBeforePreparation, fixture.engine.forkChoiceCalls)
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
	clock := eth_clock.NewEthereumClock(anchor.GenesisTime(), anchor.GenesisValidatorsRoot(), handler.beaconChainCfg)
	synced := synced_data.NewSyncedDataManager(handler.beaconChainCfg, true)
	graph, err := fork_graph.NewForkGraphDisk(anchor, synced, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	handler.emitters = beaconevents.NewEventEmitter()
	store, err := forkchoice.NewForkChoiceStore(clock, anchor, engine, pool.NewOperationsPool(handler.beaconChainCfg), graph, handler.emitters, synced, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), handler.validatorParams, false, nil)
	require.NoError(t, err)
	handler.engine, handler.forkchoiceStore, handler.syncedData, handler.ethClock = engine, store, synced, clock
	require.NoError(t, synced.OnHeadStateWithBlockRoot(anchor, store.AnchorRoot()))

	parentState, parentBlock, parentEnvelope, parentPayload, parentRoot, parentSlot := produceGloasIntegrationChild(t, handler, anchor, store.AnchorRoot(), anchor.LatestBlockHeader().Slot)
	store.OnTick(utils.SecondsToMilliseconds(anchor.GenesisTime() + parentSlot*handler.beaconChainCfg.SecondsPerSlot))
	applyGossipIntegrationEnvelope(t, handler.indiciesDB, store, parentBlock, parentEnvelope)

	return &gloasPreparationIntegrationFixture{
		module: module, reader: reader, engine: engine, handler: handler, store: store, synced: synced,
		anchor: anchorTemplate, seedHash: seedHash, parentState: parentState, parentBlock: parentBlock,
		parentRoot: parentRoot, parentSlot: parentSlot, parentPayload: parentPayload, parentEnvelope: parentEnvelope,
	}
}

func (f *gloasPreparationIntegrationFixture) runForkChoice(t *testing.T) (forkchoice.ForkChoiceNode, common.Hash) {
	t.Helper()
	head, executionHead := runGloasIntegrationForkChoice(t, f.store, f.engine, f.handler, f.synced)
	f.module.ExecModule.WaitIdle(t.Context())
	require.Equal(t, f.parentRoot, f.synced.HeadRoot(), "the ForkChoice stage must materialize its head")
	actualHead, _, _, err := f.reader.GetForkChoice(t.Context())
	require.NoError(t, err)
	require.Equal(t, executionHead, actualHead)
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

func runGloasIntegrationForkChoice(
	t *testing.T,
	store *forkchoice.ForkChoiceStore,
	engine execution_client.ExecutionEngine,
	handler *ApiHandler,
	synced *synced_data.SyncedDataManager,
) (forkchoice.ForkChoiceNode, common.Hash) {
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
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, false)
	}))
	require.NoError(t, store.OnBlock(t.Context(), block, true, false, false))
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
	require.NoError(t, fixture.handler.indiciesDB.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, false)
	}))
	require.NoError(t, fixture.store.OnBlock(t.Context(), block, true, false, false))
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

func (c *preparationCollectionClient) ForkChoiceUpdate(ctx context.Context, finalized, safe, head common.Hash, attrs *engine_types.PayloadAttributes, version clparams.StateVersion) ([]byte, error) {
	id, err := c.ExecutionClientDirect.ForkChoiceUpdate(ctx, finalized, safe, head, attrs, version)
	c.productionID = bytes.Clone(id)
	return id, err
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
	_, err = client.ForkChoiceUpdate(t.Context(), parent.Hash(), parent.Hash(), canonical, nil, version)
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

func newPreparationImportStore(t *testing.T, anchor *state.CachingBeaconState, engine execution_client.ExecutionEngine) (*forkchoice.ForkChoiceStore, *synced_data.SyncedDataManager, eth_clock.EthereumClock) {
	t.Helper()
	cfg := anchor.BeaconConfig()
	clock := eth_clock.NewEthereumClock(anchor.GenesisTime(), anchor.GenesisValidatorsRoot(), cfg)
	synced := synced_data.NewSyncedDataManager(cfg, true)
	graph, err := fork_graph.NewForkGraphDisk(anchor, synced, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	store, err := forkchoice.NewForkChoiceStore(clock, anchor, engine, pool.NewOperationsPool(cfg), graph, beaconevents.NewEventEmitter(), synced, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)
	return store, synced, clock
}

func TestPreparationAfterDuplicateBlock(t *testing.T) {
	blocks, anchor, _ := tests.GetCapellaRandom()
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusValidated, nil)
	store, synced, clock := newPreparationImportStore(t, anchor, engine)
	block := blocks[0]
	store.OnTick(uint64(clock.GetSlotTime(block.Block.Slot).UnixMilli()))
	require.NoError(t, store.OnBlock(t.Context(), block, true, true, false))
	root, slot, err := store.GetHead(nil)
	require.NoError(t, err)
	require.Equal(t, block.Block.Slot, slot)
	head, err := store.GetStateAtBlockRoot(root)
	require.NoError(t, err)
	require.NoError(t, synced.OnHeadState(head))
	handler := &ApiHandler{syncedData: synced}
	_, err = handler.checkPreparationHead(root, slot+1, gloasPayloadPathPreFork)
	require.NoError(t, err)

	require.NoError(t, store.OnBlock(t.Context(), block, true, true, false))
	_, preparationErr := handler.checkPreparationHead(root, slot+1, gloasPayloadPathPreFork)
	next, _, err := store.GetHead(nil)
	require.NoError(t, err)
	require.Equal(t, root, next)
	_, err = handler.checkPreparationHead(root, slot+1, gloasPayloadPathPreFork)
	require.NoError(t, err)
	require.NoError(t, preparationErr, "preparing on the same published head after duplicate import")
}

type observedPreparationStore struct {
	*forkchoice.ForkChoiceStore
	getHeadCalls int
	afterBuild   func()
}

func (s *observedPreparationStore) GetHead(aux *state.CachingBeaconState) (common.Hash, uint64, error) {
	s.getHeadCalls++
	return s.ForkChoiceStore.GetHead(aux)
}

func (s *observedPreparationStore) TryBeginPayloadPreparation(ctx context.Context, firstSlot, lastSlot uint64) (context.Context, func() bool, bool) {
	buildCtx, finish, ok := s.ForkChoiceStore.TryBeginPayloadPreparation(ctx, firstSlot, lastSlot)
	if !ok || s.afterBuild == nil {
		return buildCtx, finish, ok
	}
	return buildCtx, func() bool {
		interrupted := finish()
		if s.afterBuild != nil {
			s.afterBuild()
			s.afterBuild = nil
		}
		return interrupted
	}, true
}

type siblingPreparation struct {
	handler           *ApiHandler
	store             *observedPreparationStore
	sibling           *cltypes.SignedBeaconBlock
	root, siblingRoot common.Hash
	slot              uint64
	builds            []common.Hash
	executionHead     common.Hash
	payloadID         []byte
}

func signedPreparationSibling(t *testing.T, parent *state.CachingBeaconState, original *cltypes.SignedBeaconBlock) *cltypes.SignedBeaconBlock {
	t.Helper()
	data, err := original.EncodeSSZ(nil)
	require.NoError(t, err)
	block := cltypes.NewSignedBeaconBlock(parent.BeaconConfig(), original.Version())
	require.NoError(t, block.DecodeSSZ(data, int(original.Version())))
	block.Block.Body.Graffiti[0] ^= 1
	require.NoError(t, transition.TransitionState(parent, block, nil, false))
	block.Block.StateRoot, err = parent.HashSSZ()
	require.NoError(t, err)
	domain, err := parent.GetDomain(parent.BeaconConfig().DomainBeaconProposer, state.Epoch(parent))
	require.NoError(t, err)
	signingRoot, err := fork.ComputeSigningRoot(block.Block, domain)
	require.NoError(t, err)
	var scalar [32]byte
	binary.BigEndian.PutUint64(scalar[24:], block.Block.ProposerIndex+1)
	key, err := bls.NewPrivateKeyFromBytes(scalar[:])
	require.NoError(t, err)
	copy(block.Signature[:], key.Sign(signingRoot[:]).Bytes())
	return block
}

func newSiblingPreparation(t *testing.T, index int, siblingWins bool) *siblingPreparation {
	t.Helper()
	blocks, pre, _ := tests.GetCapellaRandom()
	cfg := *pre.BeaconConfig()
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 0, 0
	cfg.BlobSchedule, cfg.GasLimitSchedule = nil, nil
	cfg.InitializeForkSchedule()
	anchor := state.New(&cfg)
	require.NoError(t, pre.CopyInto(anchor))
	engine := newPayloadBuildEngine(t, gomock.NewController(t))
	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusValidated, nil).AnyTimes()
	store, synced, _ := newPreparationImportStore(t, anchor, engine)
	head := blocks[index]
	slot := head.Block.Slot
	elapsed := slot*cfg.SecondsPerSlot + cfg.SecondsPerSlot/2
	store.OnTick(utils.SecondsToMilliseconds(anchor.GenesisTime() + elapsed))
	for _, block := range blocks[:index] {
		require.NoError(t, store.OnBlock(t.Context(), block, true, true, false))
	}
	parent, err := store.GetStateAtBlockRoot(head.Block.ParentRoot)
	require.NoError(t, err)
	require.NotNil(t, parent)
	sibling := signedPreparationSibling(t, parent, head)
	root, err := head.Block.HashSSZ()
	require.NoError(t, err)
	siblingRoot, err := sibling.Block.HashSSZ()
	require.NoError(t, err)
	require.NotEqual(t, root, siblingRoot)
	if (bytes.Compare(siblingRoot[:], root[:]) > 0) != siblingWins {
		head, sibling = sibling, head
		root, siblingRoot = siblingRoot, root
	}
	require.NoError(t, store.OnBlock(t.Context(), head, true, true, false))
	publishedRoot, publishedSlot, err := store.GetHead(nil)
	require.NoError(t, err)
	require.Equal(t, common.Hash(root), publishedRoot)
	require.Equal(t, slot, publishedSlot)
	headState, err := store.GetStateAtBlockRoot(root)
	require.NoError(t, err)
	require.NoError(t, synced.OnHeadStateWithBlockRoot(headState, root))
	proposer, err := headState.GetBeaconProposerIndexForSlot(slot + 1)
	require.NoError(t, err)
	validators := validator_params.NewValidatorParams()
	validators.SetFeeRecipient(proposer, common.Address{0x42})
	observed := &observedPreparationStore{ForkChoiceStore: store}
	f := &siblingPreparation{
		store: observed, root: root, sibling: sibling, siblingRoot: siblingRoot, slot: slot,
		executionHead: head.Block.Body.ExecutionPayload.BlockHash,
		payloadID:     binary.LittleEndian.AppendUint64(nil, slot+1),
		handler: &ApiHandler{
			logger: log.Root(), validatorParams: validators, beaconChainCfg: &cfg, engine: engine,
			syncedData: synced, forkchoiceStore: observed,
			ethClock: eth_clock.NewEthereumClock(uint64(time.Now().Unix())-elapsed, anchor.GenesisValidatorsRoot(), &cfg),
		},
	}
	engine.startPayloadBuild = func(_ context.Context, head common.Hash, _ *engine_types.PayloadAttributes) ([]byte, error) {
		f.builds = append(f.builds, head)
		return f.payloadID, nil
	}
	f.requireSelected(t, f.root)
	return f
}

func (f *siblingPreparation) requireSelected(t *testing.T, want common.Hash) {
	t.Helper()
	root, slot, ok := f.handler.syncedData.SelectedHead()
	require.True(t, ok, "SelectedHead returned root %s, slot %d, selected %t", root, slot, ok)
	require.Equal(t, want, root)
	require.Equal(t, f.slot, slot)
}

func (f *siblingPreparation) importSibling(t *testing.T) {
	t.Helper()
	require.NoError(t, f.store.OnBlock(t.Context(), f.sibling, true, true, false))
	root, slot, selected := f.handler.syncedData.SelectedHead()
	require.False(t, selected, "selection after sibling import: %s at slot %d", root, slot)
	header, ok := f.store.GetHeader(f.siblingRoot)
	require.True(t, ok)
	require.Equal(t, f.slot, header.Slot)
}

func (f *siblingPreparation) tick(t *testing.T, want common.Hash) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
	defer cancel()
	f.handler.preparePayloadLoopWith(ctx, func(ctx context.Context, key preparationKey, scratch *payloadPreparationScratch) (preparationKey, error) {
		f.requireSelected(t, want)
		require.Equal(t, want, key.headRoot)
		require.Equal(t, f.slot+1, key.targetSlot)
		return f.handler.preparePayloadForWithScratch(ctx, key, scratch)
	})
}

func (f *siblingPreparation) requirePrepared(t *testing.T) {
	t.Helper()
	require.Equal(t, []common.Hash{f.executionHead}, f.builds, "builder calls for slot %d: %d", f.slot+1, len(f.builds))
	record := f.handler.preparedPayload.payloads[f.slot+1]
	require.Equal(t, f.root, record.head)
	require.Equal(t, f.payloadID, record.id)
}

func testPreparationAtBothHeads(t *testing.T, siblingWins bool, run func(*testing.T, *siblingPreparation)) {
	t.Helper()
	for i, name := range []string{"first_block", "second_block"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run(t, newSiblingPreparation(t, i, siblingWins))
			})
		})
	}
}

func TestPreparationTickBuildsOnUnchangedHeadAfterSiblingImport(t *testing.T) {
	testPreparationAtBothHeads(t, false, func(t *testing.T, f *siblingPreparation) {
		f.importSibling(t)
		f.tick(t, f.root)
		defer func() {
			head, _, err := f.store.ForkChoiceStore.GetHead(nil)
			require.NoError(t, err)
			require.Equal(t, f.root, head)
		}()
		f.requirePrepared(t)
		f.requireSelected(t, f.root)
		require.Positive(t, f.store.getHeadCalls)
	})
}

func TestPreparationKeepsStartedBuildWhenSiblingLeavesHeadUnchanged(t *testing.T) {
	testPreparationAtBothHeads(t, false, func(t *testing.T, f *siblingPreparation) {
		f.store.afterBuild = func() { f.importSibling(t) }
		_, err := preparePayloadForTest(t, f.handler, f.slot+1)
		require.Equal(t, []common.Hash{f.executionHead}, f.builds)
		require.NoError(t, err, "final head check after sibling import")
		f.requireSelected(t, f.root)
		require.Positive(t, f.store.getHeadCalls)
		f.requirePrepared(t)
	})
}

func TestPreparationDropsStartedBuildWhenSiblingWins(t *testing.T) {
	testPreparationAtBothHeads(t, true, func(t *testing.T, f *siblingPreparation) {
		f.store.afterBuild = func() { f.importSibling(t) }
		_, err := preparePayloadForTest(t, f.handler, f.slot+1)
		require.Equal(t, []common.Hash{f.executionHead}, f.builds)
		require.ErrorIs(t, err, errPreparationHeadChanged)
		require.Empty(t, f.handler.preparedPayload.payloads)
		head, _, err := f.store.ForkChoiceStore.GetHead(nil)
		require.NoError(t, err)
		require.Equal(t, f.siblingRoot, head)
	})
}

func TestPreparationTickRepublishesWinningSiblingBeforeStateCatchesUp(t *testing.T) {
	testPreparationAtBothHeads(t, true, func(t *testing.T, f *siblingPreparation) {
		f.importSibling(t)
		require.Equal(t, f.root, f.handler.syncedData.HeadRoot())
		f.tick(t, f.siblingRoot)
		f.requireSelected(t, f.siblingRoot)
		require.Positive(t, f.store.getHeadCalls)
		require.Empty(t, f.builds)
		require.Empty(t, f.handler.preparedPayload.payloads)
	})
}

func TestPreparationUsesPublishedSelectionWithoutGetHead(t *testing.T) {
	testPreparationAtBothHeads(t, false, func(t *testing.T, f *siblingPreparation) {
		f.tick(t, f.root)
		f.requirePrepared(t)
		_, err := f.handler.checkPreparationHead(f.siblingRoot, f.slot+1, gloasPayloadPathPreFork)
		require.ErrorIs(t, err, errPreparationHeadChanged)
		require.Zero(t, f.store.getHeadCalls)
	})
}

func TestPreparationTickBeforeFirstHeadState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		blocks, anchor, _ := tests.GetCapellaRandom()
		ctrl := gomock.NewController(t)
		engine := execution_client.NewMockExecutionEngine(ctrl)
		engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusValidated, nil).Times(2)
		store, synced, clock := newPreparationImportStore(t, anchor, engine)
		config := anchor.BeaconConfig()
		currentSlot := max(config.CapellaForkEpoch*config.SlotsPerEpoch, blocks[1].Block.Slot) + config.SlotsPerEpoch
		elapsed := currentSlot*config.SecondsPerSlot + config.SecondsPerSlot/2
		observed := &observedPreparationStore{ForkChoiceStore: store}
		handler := &ApiHandler{
			logger: log.Root(), beaconChainCfg: config, syncedData: synced, forkchoiceStore: observed,
			ethClock:        eth_clock.NewEthereumClock(uint64(time.Now().Unix())-elapsed, anchor.GenesisValidatorsRoot(), config),
			validatorParams: validator_params.NewValidatorParams(),
		}
		handler.validatorParams.SetFeeRecipient(7, common.Address{1})
		outcome := payloadPreparationOutcomes.WithLabelValues("not_synced")
		stale := payloadPreparationOutcomes.WithLabelValues("stale_head")
		before, staleBefore := outcome.GetValue(), stale.GetValue()

		importBlock := func(block *cltypes.SignedBeaconBlock) {
			require.NoError(t, store.OnBlock(t.Context(), block, true, true, false))
			require.True(t, synced.Syncing())
			_, _, selected := synced.SelectedHead()
			require.False(t, selected)
		}
		store.OnTick(uint64(clock.GetSlotTime(blocks[1].Block.Slot).UnixMilli()))
		importBlock(blocks[0])
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go handler.preparePayloadLoop(ctx)
		synctest.Wait()
		importBlock(blocks[1])
		time.Sleep(time.Duration(config.SecondsPerSlot) * time.Second / 4)
		synctest.Wait()
		cancel()
		synctest.Wait()

		require.EqualValues(t, 2, outcome.GetValue()-before, "before first head state: GetHead calls %d, stale_head ticks %.0f", observed.getHeadCalls, stale.GetValue()-staleBefore)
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
