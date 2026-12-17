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
	"fmt"
	"runtime/debug"
	"testing"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	network2 "github.com/erigontech/erigon/cl/phase1/network"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

type envelopeGateFixture struct {
	cfg      *Cfg
	graph    *chainTipBatchForkGraph
	parent   *cltypes.SignedBeaconBlock
	full     *cltypes.SignedBeaconBlock
	envelope *cltypes.SignedExecutionPayloadEnvelope
	sentinel *chainTipBatchEnvelopeSentinel
}

func (f *envelopeGateFixture) childOf(parent *cltypes.SignedBeaconBlock, slot uint64, full bool) *cltypes.SignedBeaconBlock {
	root, err := parent.Block.HashSSZ()
	if err != nil {
		panic(err)
	}
	child := cltypes.NewSignedBeaconBlock(f.cfg.beaconCfg, clparams.GloasVersion)
	child.Block.Slot = slot
	child.Block.ParentRoot = root
	bid := parent.Block.Body.GetSignedExecutionPayloadBid().Message
	if full {
		child.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = bid.BlockHash
	} else {
		child.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = common.Hash{0xee}
	}
	return child
}

func (f *envelopeGateFixture) run(t *testing.T, ctxTimeout time.Duration, blocks ...*cltypes.SignedBeaconBlock) (seen map[common.Hash]struct{}, rejected map[common.Hash]error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), ctxTimeout)
	defer cancel()
	seen = make(map[common.Hash]struct{})
	rejected = make(map[common.Hash]error)
	last := blocks[len(blocks)-1]
	processChainTipBatch(ctx, f.cfg, Args{targetSlot: last.Block.Slot + 1}, blocks, seen, rejected)
	return seen, rejected
}

func rootOf(t *testing.T, block *cltypes.SignedBeaconBlock) common.Hash {
	t.Helper()
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	return root
}

func newAnchorGateFixture(t *testing.T) (*envelopeGateFixture, *forkchoice.ForkChoiceStore, *testExecutionEngine) {
	t.Helper()
	return newAnchorGateFixtureWithDB(t, nil)
}

func newAnchorGateFixtureWithDB(t *testing.T, db kv.RwDB) (*envelopeGateFixture, *forkchoice.ForkChoiceStore, *testExecutionEngine) {
	t.Helper()
	cfg, graph, anchorRoot, child, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	graph.insertOnAdd = true
	anchor := graph.parentState
	envelope := graph.envelopes[anchorRoot]
	anchorBlock := graph.parents[anchorRoot]
	delete(graph.parents, anchorRoot)
	delete(graph.envelopes, anchorRoot)
	var err error
	graph.ForkGraph, err = fork_graph.NewForkGraphDisk(anchor, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, cfg.beaconCfg)
	store, err := forkchoice.NewForkChoiceStore(clock, anchor, engine, pool.NewOperationsPool(cfg.beaconCfg), graph, beaconevents.NewEventEmitter(), nil, nil,
		public_keys_registry.NewInMemoryPublicKeysRegistry(), validator_params.NewValidatorParams(), false, db)
	require.NoError(t, err)
	require.Equal(t, anchorRoot, store.AnchorRoot())
	store.OnTick((child.Block.Slot + 1) * cfg.beaconCfg.SecondsPerSlot * 1000)
	cfg.forkChoice = store
	cfg.gloasPayloadValidator = store
	cfg.chainTipRejections = newChainTipRejections(time.Hour, nil)
	cfg.chainTipRejections.lastLog = time.Now()
	f := &envelopeGateFixture{cfg: cfg, graph: graph, parent: anchorBlock, full: child, envelope: envelope}
	cfg.rpc, f.sentinel = newChainTipBatchEnvelopeRPC(t, cfg.beaconCfg, envelope)
	cfg.caplinConfig.DisabledCheckpointSync = true
	return f, store, engine
}

func answerWith(status execution_client.PayloadStatus, err error) func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
	return func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
		return status, err
	}
}

func requireNoAnchorVerdict(t *testing.T, store *forkchoice.ForkChoiceStore, root common.Hash) {
	t.Helper()
	require.False(t, store.HasEnvelope(root))
	_, found := store.GetRecentExecutionPayloadStatusByRoot(root)
	require.False(t, found, "no engine verdict must record no status")
	require.False(t, store.IsEnvelopeRejected(root))
}

func TestEnsureAnchorEnvelopeWaitsForEngineVerdict(t *testing.T) {
	for _, tc := range []struct {
		name        string
		status      execution_client.PayloadStatus
		err         error
		interrupted bool
	}{
		{name: "transport error", err: errors.New("engine unreachable")},
		{name: "no status and no error"},
		{name: "not validated with an error", status: execution_client.PayloadStatusNotValidated, err: errors.New("engine failed")},
		{name: "valid with an error", status: execution_client.PayloadStatusValidated, err: errors.New("engine failed")},
		{name: "interrupted", err: context.Canceled, interrupted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store, engine := newAnchorGateFixture(t)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			engine.newPayloadFn = func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
				if tc.interrupted {
					cancel()
				}
				return tc.status, tc.err
			}
			anchorRoot := store.AnchorRoot()

			require.Error(t, ensureAnchorEnvelopeOnce(ctx, f.cfg))

			require.Equal(t, 1, engine.newPayloadCalls)
			requireNoAnchorVerdict(t, store, anchorRoot)
			require.False(t, store.IsPayloadVerified(anchorRoot))
			require.Equal(t, 1, f.sentinel.calls)
			require.NotNil(t, f.cfg.gloasHeldAnchor.envelope)
		})
	}
}

func TestEnsureAnchorEnvelopeStoresAfterLaterVerdict(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status execution_client.PayloadStatus
	}{
		{name: "valid", status: execution_client.PayloadStatusValidated},
		{name: "syncing or accepted", status: execution_client.PayloadStatusNotValidated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store, engine := holdAnchorEnvelope(t)
			anchorRoot := store.AnchorRoot()
			requireNoAnchorVerdict(t, store, anchorRoot)

			engine.newPayloadFn = answerWith(tc.status, nil)
			require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg))

			require.True(t, store.HasEnvelope(anchorRoot))
			status, found := store.GetRecentExecutionPayloadStatusByRoot(anchorRoot)
			require.True(t, found)
			require.EqualValues(t, tc.status, status)
			require.Equal(t, 2, engine.newPayloadCalls)
			require.Equal(t, 1, f.sentinel.calls, "the held envelope must not be downloaded again")

			require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg))
			require.Equal(t, 1, f.sentinel.calls)
		})
	}
}

func TestEnsureAnchorEnvelopeKeepsHeldEnvelopeWhenStoreFails(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	anchorRoot := store.AnchorRoot()
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	storeErr := errors.New("disk full")
	f.graph.dumpErr = storeErr

	require.ErrorIs(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg), storeErr)
	requireNoAnchorVerdict(t, store, anchorRoot)

	f.graph.dumpErr = nil
	require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg))
	require.True(t, store.IsPayloadVerified(anchorRoot))
	require.Equal(t, 1, f.sentinel.calls, "the held envelope must not be downloaded again")
}

func TestEnsureAnchorEnvelopeDoesNotStoreInvalidPayload(t *testing.T) {
	for _, tc := range []struct {
		name           string
		err            error
		rejectEnvelope bool
	}{
		{name: "invalid envelope", err: execution_client.ErrInvalidEnvelope, rejectEnvelope: true},
		{name: "invalid payload", err: errors.New("engine says invalid")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store, engine := holdAnchorEnvelope(t)
			anchorRoot := store.AnchorRoot()

			engine.newPayloadFn = answerWith(execution_client.PayloadStatusInvalidated, tc.err)
			require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg))

			require.False(t, store.HasEnvelope(anchorRoot))
			require.Equal(t, tc.rejectEnvelope, store.IsEnvelopeRejected(anchorRoot))
			if !tc.rejectEnvelope {
				status, found := store.GetRecentExecutionPayloadStatusByRoot(anchorRoot)
				require.True(t, found)
				require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
			}
			calls := engine.newPayloadCalls

			require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg))
			require.Equal(t, calls, engine.newPayloadCalls)
			require.Equal(t, 1, f.sentinel.calls)
		})
	}
}

func TestRetryUnverifiedAnchorPayloadResolvesHeldEnvelope(t *testing.T) {
	f, store, engine := holdAnchorEnvelope(t)
	anchorRoot := store.AnchorRoot()
	requireNoAnchorVerdict(t, store, anchorRoot)

	retryUnverifiedAnchorPayload(t.Context(), f.cfg)
	requireNoAnchorVerdict(t, store, anchorRoot)

	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	retryUnverifiedAnchorPayload(t.Context(), f.cfg)

	require.True(t, store.HasEnvelope(anchorRoot))
	require.True(t, store.IsPayloadVerified(anchorRoot))
	require.Equal(t, 1, f.sentinel.calls)
}

func TestAnchorFullChildWaitsForEngineVerdict(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	recover := func(ctx context.Context) error { return ensureAnchorEnvelopeOnce(ctx, f.cfg) }
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("engine unreachable"))

	require.False(t, ensureAnchorEnvelopeForChild(t.Context(), store, recover, f.full))
	requireNoAnchorVerdict(t, store, store.AnchorRoot())

	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	require.True(t, ensureAnchorEnvelopeForChild(t.Context(), store, recover, f.full))
	require.Equal(t, 1, f.sentinel.calls)
}

func TestEnsureAnchorEnvelopeWithoutEngineStoresWithoutVerdict(t *testing.T) {
	f, store, _ := newAnchorGateFixture(t)
	f.cfg.executionClient = nil
	f.cfg.gloasPayloadValidator = nil

	require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg))

	require.True(t, store.HasEnvelope(store.AnchorRoot()))
}

func TestEnsureAnchorEnvelopeWithInsertingEngineStoresOptimistically(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	engine.supportInsertion = true
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("parent's total difficulty not found"))
	anchorRoot := store.AnchorRoot()
	recover := func(ctx context.Context) error { return ensureAnchorEnvelopeOnce(ctx, f.cfg) }

	require.True(t, ensureAnchorEnvelopeForChild(t.Context(), store, recover, f.full))

	require.True(t, store.HasEnvelope(anchorRoot))
	status, found := store.GetRecentExecutionPayloadStatusByRoot(anchorRoot)
	require.True(t, found)
	require.EqualValues(t, execution_client.PayloadStatusNotValidated, status)
}

func TestForwardSyncBatchWithAnchorEnvelopeWaitsForEngineVerdict(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	anchorRoot := store.AnchorRoot()
	batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
	envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: f.envelope}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("engine unreachable"))

	frontier, err := processDownloadedBlockBatches(ctx, log.Root(), f.cfg, f.parent.Block.Slot, false, batch, envelopes)

	require.NoError(t, err)
	require.Equal(t, f.parent.Block.Slot, frontier)
	requireNoAnchorVerdict(t, store, anchorRoot)

	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	frontier, err = processDownloadedBlockBatches(ctx, log.Root(), f.cfg, frontier, false, batch, envelopes)
	require.NoError(t, err)
	require.True(t, store.HasEnvelope(anchorRoot))

	frontier, err = processDownloadedBlockBatches(ctx, log.Root(), f.cfg, frontier, false, batch, envelopes)
	require.NoError(t, err)
	require.Equal(t, f.full.Block.Slot, frontier)
}

func TestForwardSyncBatchWithRejectedAnchorEnvelopeIsUnattributable(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		heldFirst bool
	}{
		{name: "rejected on first answer", err: execution_client.ErrInvalidEnvelope},
		{name: "held first, rejected on retry", err: execution_client.ErrInvalidEnvelope, heldFirst: true},
		{name: "payload invalidated", err: errors.New("engine says invalid")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store, engine := newAnchorGateFixture(t)
			anchorRoot := store.AnchorRoot()
			batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
			envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: f.envelope}
			if tc.heldFirst {
				engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("engine unreachable"))
				require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg))
			}
			engine.newPayloadFn = answerWith(execution_client.PayloadStatusInvalidated, tc.err)
			require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg))
			require.False(t, store.HasEnvelope(anchorRoot))

			_, err := processDownloadedBlockBatches(t.Context(), log.Root(), f.cfg, f.parent.Block.Slot, false, batch, envelopes)

			require.ErrorIs(t, err, network2.ErrUnattributableProcess)
		})
	}
}

func TestForwardSyncUsesAnchorEnvelopeFromBatch(t *testing.T) {
	for _, supportInsertion := range []bool{false, true} {
		t.Run(fmt.Sprintf("supportInsertion=%t", supportInsertion), func(t *testing.T) {
			f, store, engine := newAnchorGateFixture(t)
			f.sentinel.onRequest = func(context.Context) error { return errors.New("no peer serves the envelope") }
			engine.supportInsertion = supportInsertion
			engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
			anchorRoot := store.AnchorRoot()
			f.cfg.blockCollector = &gloasCollectorTest{}
			batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
			envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: f.envelope}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()

			_, err := processDownloadedBlockBatches(ctx, log.Root(), f.cfg, f.parent.Block.Slot, supportInsertion, batch, envelopes)

			require.NoError(t, err)
			require.True(t, store.IsPayloadVerified(anchorRoot))
			require.Zero(t, f.sentinel.calls)
			require.Nil(t, f.cfg.gloasHeldAnchor.envelope)
		})
	}
}

func TestForwardSyncFetchesWhenBatchAnchorEnvelopeIsInvalid(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	anchorRoot := store.AnchorRoot()
	batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
	forged := *f.envelope
	forged.Signature[0] ^= 1
	envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: &forged}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	_, err := processDownloadedBlockBatches(ctx, log.Root(), f.cfg, f.parent.Block.Slot, false, batch, envelopes)

	require.NoError(t, err)
	require.Equal(t, 1, f.sentinel.calls)
	require.True(t, store.IsPayloadVerified(anchorRoot))
	stored, err := store.ReadEnvelopeFromDisk(anchorRoot)
	require.NoError(t, err)
	require.Equal(t, f.envelope.Signature, stored.Signature)
}

func TestForwardSyncRecoversFromForgedAnchorEnvelopeWithFullChild(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	f.sentinel.onRequest = func(context.Context) error { return errors.New("no peer serves the envelope") }
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	anchorRoot := store.AnchorRoot()
	batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
	forged := *f.envelope
	forged.Signature[0] ^= 1
	process := func(env *cltypes.SignedExecutionPayloadEnvelope) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := processDownloadedBlockBatches(ctx, log.Root(), f.cfg, f.parent.Block.Slot, false, batch,
			map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: env})
		require.NoError(t, err)
	}

	process(&forged)
	require.False(t, store.HasEnvelope(anchorRoot))
	process(f.envelope)

	require.True(t, store.IsPayloadVerified(anchorRoot))
}

func TestForwardSyncDoesNotBlamePeerForChildOfInvalidAnchor(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"envelope rejected", execution_client.ErrInvalidEnvelope},
		{"payload invalidated", errors.New("engine says invalid")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store, engine := holdAnchorEnvelope(t)
			engine.newPayloadFn = answerWith(execution_client.PayloadStatusInvalidated, tc.err)
			tip := []*cltypes.SignedBeaconBlock{f.full}

			for range 2 {
				progress, err := processDownloadedBlockBatches(t.Context(), log.Root(), f.cfg, f.parent.Block.Slot, false, tip, nil)
				require.ErrorIs(t, err, network2.ErrUnattributableProcess)
				require.Equal(t, f.parent.Block.Slot, progress)
			}
			require.False(t, store.HasEnvelope(store.AnchorRoot()))
		})
	}
}

func TestForwardSyncCollectsAnchorPayloadFromBatch(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	engine.supportInsertion = true
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("parent's total difficulty not found"))
	collector := &gloasCollectorTest{}
	f.cfg.blockCollector = collector
	anchorRoot := store.AnchorRoot()

	_, err := processDownloadedBlockBatches(t.Context(), log.Root(), f.cfg, f.parent.Block.Slot, true, []*cltypes.SignedBeaconBlock{f.parent},
		map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: f.envelope})

	require.NoError(t, err)
	require.True(t, store.HasEnvelope(anchorRoot))
	require.Equal(t, 1, collector.calls)
	require.Zero(t, f.sentinel.calls)
}

func TestForwardSyncEmbeddedEngineKeepsAnchorPayload(t *testing.T) {
	for _, tc := range []struct {
		name    string
		breakIt func(f *envelopeGateFixture, env *cltypes.SignedExecutionPayloadEnvelope)
	}{
		{name: "store fails", breakIt: func(f *envelopeGateFixture, _ *cltypes.SignedExecutionPayloadEnvelope) {
			f.graph.dumpErr = errors.New("disk full")
		}},
		{name: "forged envelope", breakIt: func(_ *envelopeGateFixture, env *cltypes.SignedExecutionPayloadEnvelope) {
			env.Signature[0] ^= 1
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store, engine := newAnchorGateFixture(t)
			engine.supportInsertion = true
			engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
			collector := &gloasCollectorTest{}
			f.cfg.blockCollector = collector
			anchorRoot := store.AnchorRoot()
			batch := []*cltypes.SignedBeaconBlock{f.parent, f.full}
			envelope := *f.envelope
			tc.breakIt(f, &envelope)
			envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: &envelope}

			progress, err := processDownloadedBlockBatches(t.Context(), log.Root(), f.cfg, f.parent.Block.Slot, true, batch, envelopes)

			require.ErrorIs(t, err, network2.ErrUnattributableProcess)
			require.Equal(t, f.parent.Block.Slot, progress)
			require.Zero(t, f.sentinel.calls)
			require.Zero(t, collector.calls)
			require.Nil(t, f.cfg.gloasHeldAnchor.envelope)

			f.graph.dumpErr = nil
			envelopes[anchorRoot] = f.envelope
			_, err = processDownloadedBlockBatches(t.Context(), log.Root(), f.cfg, f.parent.Block.Slot, true, batch, envelopes)
			require.NoError(t, err)
			require.Equal(t, 1, collector.calls)
			require.True(t, store.HasEnvelope(anchorRoot))
		})
	}
}

func TestForwardSyncValidBatchEnvelopeReplacesForgedOne(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	f.sentinel.onRequest = func(context.Context) error { return errors.New("no peer serves the envelope") }
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	anchorRoot := store.AnchorRoot()
	forged := *f.envelope
	forged.Signature[0] ^= 1
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	progress, err := processDownloadedBlockBatches(ctx, log.Root(), f.cfg, f.parent.Block.Slot, false, []*cltypes.SignedBeaconBlock{f.parent},
		map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: &forged})
	require.NoError(t, err)
	require.Nil(t, f.cfg.gloasHeldAnchor.envelope)
	_, err = processDownloadedBlockBatches(ctx, log.Root(), f.cfg, progress, false, []*cltypes.SignedBeaconBlock{f.parent, f.full},
		map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: f.envelope})

	require.NoError(t, err)
	require.True(t, store.IsPayloadVerified(anchorRoot))
	require.Zero(t, f.sentinel.calls)
}

func TestForwardSyncBlamesPeerForOwnDefectOfChildOfInvalidAnchor(t *testing.T) {
	f, store, engine := holdAnchorEnvelope(t)
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusInvalidated, errors.New("engine says invalid"))
	require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg))
	require.True(t, payloadInvalid(store, store.AnchorRoot()))
	empty := f.childOf(f.parent, f.full.Block.Slot, false)

	_, err := processDownloadedBlockBatches(t.Context(), log.Root(), f.cfg, f.parent.Block.Slot, false, []*cltypes.SignedBeaconBlock{empty}, nil)

	require.Error(t, err)
	require.NotErrorIs(t, err, network2.ErrUnattributableProcess)
}

func TestChainTipBatchDoesNotFetchHeldAnchorEnvelope(t *testing.T) {
	f, store, engine := holdAnchorEnvelope(t)
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	calls := f.sentinel.calls

	f.run(t, 2*time.Second, f.parent, f.full)

	require.True(t, store.IsPayloadVerified(store.AnchorRoot()))
	require.Equal(t, calls, f.sentinel.calls)
}

func TestForwardSyncKeepsHeldAnchorEnvelopeOverBatch(t *testing.T) {
	f, store, _ := holdAnchorEnvelope(t)
	anchorRoot := store.AnchorRoot()
	held := f.cfg.gloasHeldAnchor
	require.NotNil(t, held.envelope)
	forged := *f.envelope
	forged.Signature[0] ^= 1
	envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{anchorRoot: &forged}

	_, err := processDownloadedBlockBatches(t.Context(), log.Root(), f.cfg, f.parent.Block.Slot, false, []*cltypes.SignedBeaconBlock{f.parent}, envelopes)

	require.NoError(t, err)
	require.Equal(t, held, f.cfg.gloasHeldAnchor)
}

type failingIndexDB struct{ kv.RwDB }

var errIndexWrite = errors.New("index write failed")

func (failingIndexDB) Update(context.Context, func(kv.RwTx) error) error { return errIndexWrite }
func (failingIndexDB) View(context.Context, func(kv.Tx) error) error     { return errIndexWrite }

func TestEnsureAnchorEnvelopeRecordsVerdictWhenIndicesArePending(t *testing.T) {
	newFixture := func(t *testing.T, status execution_client.PayloadStatus) (*envelopeGateFixture, *forkchoice.ForkChoiceStore, *testExecutionEngine) {
		f, store, engine := newAnchorGateFixtureWithDB(t, failingIndexDB{})
		engine.newPayloadFn = answerWith(status, nil)
		err := ensureAnchorEnvelopeOnce(t.Context(), f.cfg)
		require.ErrorIs(t, err, forkchoice.ErrExecutionPayloadEnvelopeIndicesPending)
		require.ErrorIs(t, err, errIndexWrite)
		require.True(t, store.HasEnvelope(store.AnchorRoot()))
		require.Nil(t, f.cfg.gloasHeldAnchor.envelope)
		return f, store, engine
	}
	t.Run("valid", func(t *testing.T) {
		_, store, _ := newFixture(t, execution_client.PayloadStatusValidated)
		require.True(t, store.IsPayloadVerified(store.AnchorRoot()))
	})
	t.Run("accepted, then invalid", func(t *testing.T) {
		f, store, engine := newFixture(t, execution_client.PayloadStatusNotValidated)
		anchorRoot := store.AnchorRoot()
		engine.newPayloadFn = answerWith(execution_client.PayloadStatusInvalidated, execution_client.ErrInvalidEnvelope)

		retryUnverifiedAnchorPayload(t.Context(), f.cfg)

		require.False(t, store.IsEnvelopeRejected(anchorRoot))
		status, found := store.GetRecentExecutionPayloadStatusByRoot(anchorRoot)
		require.True(t, found)
		require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
	})
}

func holdAnchorEnvelope(t *testing.T) (*envelopeGateFixture, *forkchoice.ForkChoiceStore, *testExecutionEngine) {
	t.Helper()
	f, store, engine := newAnchorGateFixture(t)
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, errors.New("engine unreachable"))
	require.Error(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg))
	require.NotNil(t, f.cfg.gloasHeldAnchor.envelope)
	return f, store, engine
}

func TestEnsureAnchorEnvelopeKeepsHeldEnvelopeWhenCancelled(t *testing.T) {
	f, store, engine := holdAnchorEnvelope(t)
	held := f.cfg.gloasHeldAnchor.envelope
	ctx, cancel := context.WithCancel(t.Context())
	engine.newPayloadFn = func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
		cancel()
		return execution_client.PayloadStatusNone, context.Canceled
	}

	require.Error(t, ensureAnchorEnvelopeOnce(ctx, f.cfg))

	requireNoAnchorVerdict(t, store, store.AnchorRoot())
	require.Same(t, held, f.cfg.gloasHeldAnchor.envelope)
	require.Equal(t, 1, f.sentinel.calls)
}

func TestHeldAnchorEnvelopeRetryDoesNotCopyState(t *testing.T) {
	f, _, engine := holdAnchorEnvelope(t)
	f.graph.onState = func() {
		require.NotContains(t, string(debug.Stack()), ".copyCurrentState")
	}
	calls := engine.newPayloadCalls

	f.run(t, 2*time.Second, f.full)
	retryUnverifiedAnchorPayload(t.Context(), f.cfg)

	require.Equal(t, calls+2, engine.newPayloadCalls)
}

func TestForwardSyncAnchorEnvelopeSource(t *testing.T) {
	f, store, engine := holdAnchorEnvelope(t)
	anchorRoot := store.AnchorRoot()
	require.Same(t, f.cfg.gloasHeldAnchor.envelope, localAnchorEnvelope(f.cfg, anchorRoot))
	require.Nil(t, localAnchorEnvelope(f.cfg, rootOf(t, f.full)))

	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg))

	require.Nil(t, f.cfg.gloasHeldAnchor.envelope)
	require.NotNil(t, localAnchorEnvelope(f.cfg, anchorRoot))
}

func TestForwardSyncPassesAnchorWhenPeersStopServingItsEnvelope(t *testing.T) {
	f, store, engine := holdAnchorEnvelope(t)
	lookahead := f.childOf(f.full, f.full.Block.Slot+1, false)
	lookahead.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = f.full.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash
	clock := &steppedClock{EthereumClock: eth_clock.NewEthereumClock(0, common.Hash{}, f.cfg.beaconCfg), slotsPerEpoch: f.cfg.beaconCfg.SlotsPerEpoch}
	clock.slot.Store(lookahead.Block.Slot)
	f.cfg.ethClock = clock
	digest, err := clock.ComputeForkDigest(f.parent.Block.Slot / f.cfg.beaconCfg.SlotsPerEpoch)
	require.NoError(t, err)
	encoder := &forwardSyncTipFixture{digest: digest}
	blocks := encoder.encode(t, f.parent)
	for _, block := range []*cltypes.SignedBeaconBlock{f.full, lookahead} {
		blocks = append(append(blocks, 0), encoder.encode(t, block)...)
	}
	f.cfg.rpc = rpc.NewBeaconRpcP2P(t.Context(), &forwardSyncTipSentinel{firstBlocks: blocks, laterBlocks: blocks}, f.cfg.beaconCfg, clock)
	f.cfg.syncedData = synced_data.NewSyncedDataManager(f.cfg.beaconCfg, true)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	answers := 0
	engine.newPayloadFn = func(context.Context, *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
		if answers++; answers == 1 {
			return execution_client.PayloadStatusNone, errors.New("engine unreachable")
		}
		return execution_client.PayloadStatusValidated, nil
	}

	require.NoError(t, forwardSync(ctx, log.Root(), f.cfg, Args{}))

	_, imported := store.GetHeader(rootOf(t, f.full))
	require.True(t, imported)
	require.Equal(t, 2, answers)
}
