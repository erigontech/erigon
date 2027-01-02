package stages

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	das_mock_services "github.com/erigontech/erigon/cl/das/mock_services"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cl/validator/validator_params"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

func signTestBlock(t *testing.T, s *state.CachingBeaconState, key *bls.PrivateKey, block *cltypes.SignedBeaconBlock) {
	t.Helper()
	cfg := s.BeaconConfig()
	domain, err := s.GetDomain(cfg.DomainBeaconProposer, state.GetEpochAtSlot(cfg, block.Block.Slot))
	require.NoError(t, err)
	signingRoot, err := fork.ComputeSigningRoot(block.Block, domain)
	require.NoError(t, err)
	copy(block.Signature[:], key.Sign(signingRoot[:]).Bytes())
}

func setProposerLookahead(s *state.CachingBeaconState, slot, proposer uint64) {
	spe := s.BeaconConfig().SlotsPerEpoch
	s.GetProposerLookahead().Set(int((slot/spe-s.Slot()/spe)*spe+slot%spe), proposer)
}

func testProposerKey(t *testing.T) *bls.PrivateKey {
	t.Helper()
	key, err := bls.NewPrivateKeyFromIKM([]byte("01234567890123456789012345678901"))
	require.NoError(t, err)
	return key
}

type envelopeGateFixture struct {
	cfg        *Cfg
	graph      *chainTipBatchForkGraph
	parentRoot common.Hash
	parent     *cltypes.SignedBeaconBlock
	full       *cltypes.SignedBeaconBlock
	empty      *cltypes.SignedBeaconBlock
	envelope   *cltypes.SignedExecutionPayloadEnvelope
	sentinel   *chainTipBatchEnvelopeSentinel
	key        *bls.PrivateKey
}

func newEnvelopeGateFixture(t *testing.T, currentState bool) *envelopeGateFixture {
	t.Helper()
	return newEnvelopeGateFixtureWithBlob(t, currentState, false)
}

func newEnvelopeGateFixtureWithBlob(t *testing.T, currentState, withBlob bool) *envelopeGateFixture {
	t.Helper()
	cfg, graph, parentRoot, full, empty, _ := newChainTipBatchFixtureWithBlob(t, execution_client.PayloadStatusValidated, false, withBlob)
	f := &envelopeGateFixture{
		cfg: cfg, graph: graph, parentRoot: parentRoot, parent: graph.parents[parentRoot],
		full: full, empty: empty, envelope: graph.envelopes[parentRoot], key: testProposerKey(t),
	}
	delete(graph.envelopes, parentRoot)
	if currentState {
		graph.current = parentRoot
	}
	cfg.rpc, f.sentinel = newChainTipBatchEnvelopeRPC(t, cfg.beaconCfg, f.envelope)
	cfg.chainTipRejections = newChainTipRejections(time.Hour, nil)
	cfg.chainTipRejections.lastLog = time.Now()
	return f
}

func (f *envelopeGateFixture) sign(t *testing.T, block *cltypes.SignedBeaconBlock) {
	signTestBlock(t, f.graph.parentState, f.key, block)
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
	processChainTipBatch(ctx, ctx, f.cfg, Args{targetSlot: last.Block.Slot + 1}, blocks, seen, rejected)
	f.sentinel.requireNoBans(t)
	return seen, rejected
}

func rootOf(t *testing.T, block *cltypes.SignedBeaconBlock) common.Hash {
	t.Helper()
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	return root
}

func requireAllDeadlinesAtMost(t *testing.T, deadlines []time.Duration, limit time.Duration) {
	t.Helper()
	require.NotEmpty(t, deadlines)
	for _, d := range deadlines {
		require.LessOrEqual(t, d, limit)
	}
}

func TestChildProposerSignatureChecksExpectedProposer(t *testing.T) {
	f := newEnvelopeGateFixture(t, true)
	st := f.graph.parentState
	cfg := f.cfg.beaconCfg
	slot := f.full.Block.Slot
	newChild := func(proposer uint64, signed bool) *cltypes.SignedBeaconBlock {
		child := f.childOf(f.parent, slot, true)
		child.Block.ProposerIndex = proposer
		if signed {
			f.sign(t, child)
		}
		return child
	}

	t.Run("signed by the expected proposer", func(t *testing.T) {
		ok, err := childProposerSignature(cfg, st, newChild(0, true))()
		require.NoError(t, err)
		require.True(t, ok)
	})
	t.Run("wrong proposer index", func(t *testing.T) {
		ok, err := childProposerSignature(cfg, st, newChild(1, true))()
		require.ErrorIs(t, err, errUnexpectedProposerSignature)
		require.True(t, ok)
	})
	t.Run("signature that does not decode", func(t *testing.T) {
		ok, err := childProposerSignature(cfg, st, newChild(0, false))()
		require.ErrorIs(t, err, errUnexpectedProposerSignature)
		require.True(t, ok)
	})
	t.Run("valid point of the wrong key", func(t *testing.T) {
		other, err := bls.NewPrivateKeyFromIKM([]byte("abcdefghijklmnopqrstuvwxyz012345"))
		require.NoError(t, err)
		child := newChild(0, false)
		signTestBlock(t, st, other, child)
		ok, err := childProposerSignature(cfg, st, child)()
		require.ErrorIs(t, err, errUnexpectedProposerSignature)
		require.True(t, ok)
	})
	t.Run("missing key with malformed signature", func(t *testing.T) {
		s, err := st.Copy()
		require.NoError(t, err)
		setProposerLookahead(s, slot, 5)
		ok, err := childProposerSignature(cfg, s, newChild(5, false))()
		require.NoError(t, err)
		require.False(t, ok)
	})
	t.Run("missing key with valid point signature", func(t *testing.T) {
		s, err := st.Copy()
		require.NoError(t, err)
		setProposerLookahead(s, slot, 5)
		ok, err := childProposerSignature(cfg, s, newChild(5, true))()
		require.NoError(t, err)
		require.False(t, ok)
	})
	t.Run("huge proposer index", func(t *testing.T) {
		s, err := st.Copy()
		require.NoError(t, err)
		setProposerLookahead(s, slot, 1<<40)
		ok, err := childProposerSignature(cfg, s, newChild(1<<40, false))()
		require.NoError(t, err)
		require.False(t, ok)
	})
	t.Run("child two epochs ahead", func(t *testing.T) {
		child := f.childOf(f.parent, slot+2*cfg.SlotsPerEpoch, true)
		ok, err := childProposerSignature(cfg, st, child)()
		require.NoError(t, err)
		require.False(t, ok)
	})
	t.Run("child in another fork", func(t *testing.T) {
		other := *cfg
		other.GloasForkEpoch = st.Slot()/cfg.SlotsPerEpoch + 1
		other.InitializeForkSchedule()
		s, err := st.Copy()
		require.NoError(t, err)
		s.SetVersion(clparams.FuluVersion)
		child := f.childOf(f.parent, slot+cfg.SlotsPerEpoch, true)
		ok, err := childProposerSignature(&other, s, child)()
		require.NoError(t, err)
		require.False(t, ok)
	})
}

func (f *envelopeGateFixture) openGap(fork *cltypes.SignedBeaconBlock) *chainTipGap {
	slot := fork.Block.Slot
	clock := &steppedClock{EthereumClock: f.cfg.ethClock, slotsPerEpoch: f.cfg.beaconCfg.SlotsPerEpoch}
	clock.slot.Store(slot)
	f.cfg.ethClock = clock
	gap := &chainTipGap{peer: ancestorPeer, parent: common.Hash{1}, slot: slot + 10, fork: fork, next: slot - 1}
	f.cfg.chainTipGap = gap
	return gap
}

type stalledCheckpoint struct {
	requests int
}

func (s *stalledCheckpoint) RoundTrip(req *http.Request) (*http.Response, error) {
	s.requests++
	<-req.Context().Done()
	return nil, req.Context().Err()
}

func TestChainTipGapSkipsPreGloasAnchorAfterUpgrade(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, anchor, bid, env, _ := validAnchorEnvelopeFixture(t, 0)
		cfg.GloasForkEpoch = anchor.Slot() / cfg.SlotsPerEpoch
		cfg.InitializeForkSchedule()
		// The upgrade copies the last inline payload into a bid even if the fork slot was skipped.
		bid.Slot = anchor.Slot() - 1
		anchor.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: bid.Slot, Root: common.Hash{1}})
		anchor.SetLatestExecutionPayloadBid(bid)
		anchor.SetLatestBlockHash(bid.BlockHash)
		store := newAnchorForkChoiceStore(t, cfg, anchor, nil)
		client, sentinel := newChainTipBatchEnvelopeRPC(t, cfg, env)
		sentinel.onRequest = stallEnvelopeRequest
		f := &envelopeGateFixture{cfg: &Cfg{beaconCfg: cfg, forkChoice: store, rpc: client}}
		f.cfg.caplinConfig.DisabledCheckpointSync = true
		child := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
		child.Block.Slot = anchor.Slot() + 1
		child.Block.ParentRoot = store.AnchorRoot()
		child.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = bid.BlockHash
		signTestBlock(t, anchor, testProposerKey(t), child)
		f.openGap(child)
		download := chainTipGapPart(t.Context(), t.Context(), log.Root(), f.cfg)
		gapRequests := sentinel.calls
		err := ensureAnchorEnvelopeOnce(t.Context(), t.Context(), f.cfg, nil)
		require.Zero(t, sentinel.calls-gapRequests, "ordinary forward sync")
		require.NoError(t, err)
		require.Zero(t, gapRequests, "gap recovery")
		require.True(t, download)
	})
}

func TestChainTipGapReservesTimeForAnchorP2P(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, store, _ := newAnchorGateFixture(t)
		f.sign(t, f.full)
		f.openGap(f.full)
		f.cfg.caplinConfig.DisabledCheckpointSync = false
		transport := &stalledCheckpoint{}
		previous, urls := http.DefaultTransport, clparams.ConfigurableCheckpointsURLs
		defer func() {
			http.DefaultTransport, clparams.ConfigurableCheckpointsURLs = previous, urls
		}()
		http.DefaultTransport = transport
		clparams.ConfigurableCheckpointsURLs = []string{"http://checkpoint.invalid"}
		ctx, cancel := context.WithTimeout(t.Context(), 24*time.Second)
		defer cancel()
		chainTipGapPart(ctx, ctx, log.Root(), f.cfg)
		require.Equal(t, 1, transport.requests)
		require.Equal(t, 1, f.sentinel.calls)
		require.True(t, store.HasEnvelope(f.parentRoot))
		require.NoError(t, ctx.Err())
	})
}

func stallEnvelopeRequest(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestChainTipGapRetriesAfterEmptyAnchorResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, store, _ := newAnchorGateFixture(t)
		f.sign(t, f.full)
		gap := f.openGap(f.full)
		f.sentinel.onRequest = stallEnvelopeRequest
		ctx, cancel := context.WithTimeout(t.Context(), 48*time.Second)
		defer cancel()
		download := chainTipGapPart(ctx, ctx, log.Root(), f.cfg)
		require.False(t, download)
		require.NoError(t, ctx.Err())
		require.Same(t, gap, f.cfg.chainTipGap)
		require.Equal(t, 1, gap.envelopeFails)
		require.False(t, store.HasEnvelope(f.parentRoot))

		f.sentinel.onRequest = nil
		chainTipGapPart(ctx, ctx, log.Root(), f.cfg)
		require.True(t, store.HasEnvelope(f.parentRoot))
	})
}

func TestChainTipGapValidatesParentAfterFetchDeadline(t *testing.T) {
	for _, tc := range []struct {
		name          string
		anchor, retry bool
	}{
		{name: "anchor", anchor: true},
		{name: "parent"},
		{name: "queued parent", retry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var f *envelopeGateFixture
				if tc.anchor {
					f, _, _ = newAnchorGateFixture(t)
				} else {
					f = newEnvelopeGateFixture(t, true)
				}
				f.sign(t, f.full)
				gap := f.openGap(f.full)
				budget := chainTipGapPartSlots * time.Duration(f.cfg.beaconCfg.SecondsPerSlot) * time.Second
				engine := f.cfg.executionClient.(*testExecutionEngine)
				stageCtx, cancel := context.WithTimeout(t.Context(), 3*budget)
				defer cancel()
				var validationDeadline time.Time
				engine.newPayloadFn = func(ctx context.Context, payload *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
					if tc.retry && engine.newPayloadCalls == 1 {
						return execution_client.PayloadStatusNone, context.DeadlineExceeded
					}
					validationDeadline, _ = ctx.Deadline()
					return validatedAfterFetchDeadline(budget)(ctx, payload)
				}

				require.NoError(t, forwardSync(stageCtx, log.Root(), f.cfg, Args{}))
				deadline, _ := stageCtx.Deadline()
				require.Equal(t, deadline, validationDeadline)
				requireAllDeadlinesAtMost(t, f.sentinel.deadlines, budget)
				require.Equal(t, 1, f.sentinel.calls)
				require.True(t, f.cfg.forkChoice.HasEnvelope(f.parentRoot))
				require.Same(t, gap, f.cfg.chainTipGap)
				require.Zero(t, gap.envelopeFails)
				require.Zero(t, gap.pendingParts)
			})
		})
	}
}

func TestChainTipGapRetriesHeldAnchorWithoutFetchingAgain(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	f.sign(t, f.full)
	gap := f.openGap(f.full)
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, context.DeadlineExceeded)

	require.False(t, chainTipGapPart(t.Context(), t.Context(), log.Root(), f.cfg))
	requireNoAnchorVerdict(t, store, f.parentRoot)
	require.Same(t, gap, f.cfg.chainTipGap)
	require.Equal(t, 1, f.sentinel.calls)

	engine.newPayloadFn = answerWith(execution_client.PayloadStatusValidated, nil)
	require.True(t, chainTipGapPart(t.Context(), t.Context(), log.Root(), f.cfg))
	require.True(t, store.IsPayloadVerified(f.parentRoot))
	require.Equal(t, 1, f.sentinel.calls)
}

// An engine that does not answer says nothing about the peer, so the gap ends without the peer's longer wait.
func TestChainTipGapEndsWithoutPeerBackoffWhenEngineDoesNotAnswer(t *testing.T) {
	f, store, engine := newAnchorGateFixture(t)
	f.sign(t, f.full)
	gap := f.openGap(f.full)
	engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, context.DeadlineExceeded)

	for range chainTipGapEnvelopeFails - 1 {
		require.False(t, chainTipGapPart(t.Context(), t.Context(), log.Root(), f.cfg))
		require.Same(t, gap, f.cfg.chainTipGap)
	}
	require.False(t, chainTipGapPart(t.Context(), t.Context(), log.Root(), f.cfg))

	require.Nil(t, f.cfg.chainTipGap)
	require.NotContains(t, f.cfg.chainTipGapPeerRetrySlot, ancestorPeer)
	require.Equal(t, f.full.Block.Slot+f.cfg.beaconCfg.SlotsPerEpoch, f.cfg.chainTipGapRetrySlot)
	requireNoAnchorVerdict(t, store, f.parentRoot)
	require.Equal(t, 1, f.sentinel.calls)
}

// finalizeParent finalizes the parent as the checkpoint of an epoch whose first slot was skipped.
func (f *envelopeGateFixture) finalizeParent(t *testing.T) {
	t.Helper()
	store := f.cfg.forkChoice
	epochSlots := f.cfg.beaconCfg.SlotsPerEpoch
	cp := solid.Checkpoint{Epoch: f.parent.Block.Slot/epochSlots + 1, Root: f.parentRoot}
	f.full.Block.Slot = cp.Epoch*epochSlots + 1
	f.sign(t, f.full)
	original := f.graph.parentState
	post, err := original.Copy()
	require.NoError(t, err)
	post.SetFinalizedCheckpoint(cp)
	post.SetCurrentJustifiedCheckpoint(cp)
	child := f.empty
	child.Block.Slot = f.full.Block.Slot + 2*epochSlots
	require.NoError(t, post.SetSlot(child.Block.Slot))
	f.graph.parentState = post
	f.graph.insertOnAdd = true
	store.OnTick(child.Block.Slot * f.cfg.beaconCfg.SecondsPerSlot * 1000)
	require.NoError(t, store.OnBlock(t.Context(), child, false, false, false))
	f.graph.parentState = original
	require.Equal(t, cp, store.FinalizedCheckpoint())
}

func TestChainTipGapFinalizedParentColumnsArrive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newEnvelopeGateFixtureWithBlob(t, true, true)
		f.finalizeParent(t)
		store := f.cfg.forkChoice
		f.openGap(f.full)
		available := false
		f.mockParentColumns(t, &available)
		engine := f.cfg.executionClient.(*testExecutionEngine)
		require.False(t, chainTipGapPart(t.Context(), t.Context(), log.Root(), f.cfg))
		require.True(t, store.HasPendingExecutionPayloadEnvelope(f.parentRoot))
		require.Zero(t, engine.newPayloadCalls)

		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		store.ProcessPendingExecutionPayloadEnvelope(canceled, f.parentRoot, true)
		require.True(t, store.HasPendingExecutionPayloadEnvelope(f.parentRoot), "canceled admission must keep the checkpoint envelope")

		store.ProcessPendingExecutionPayloadEnvelope(t.Context(), f.parentRoot, true)
		require.True(t, store.HasPendingExecutionPayloadEnvelope(f.parentRoot), "the checkpoint envelope still needs columns")
		require.Zero(t, engine.newPayloadCalls)

		available = true
		f.cfg.rpc = nil
		require.True(t, chainTipGapPart(t.Context(), t.Context(), log.Root(), f.cfg), "the retry must not need another fetch")

		require.Equal(t, 1, engine.newPayloadCalls)
		require.True(t, store.HasEnvelope(f.parentRoot))
		require.False(t, store.HasPendingExecutionPayloadEnvelope(f.parentRoot))
	})
}

func TestChainTipGapFinalizedParentTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newEnvelopeGateFixture(t, true)
		f.finalizeParent(t)
		store := f.cfg.forkChoice
		f.openGap(f.full)
		engine := f.cfg.executionClient.(*testExecutionEngine)
		engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, context.DeadlineExceeded)
		for range chainTipGapPendingParts {
			require.NotNil(t, f.cfg.chainTipGap)
			require.False(t, chainTipGapPart(t.Context(), t.Context(), log.Root(), f.cfg))
			require.False(t, store.HasPendingExecutionPayloadEnvelope(f.parentRoot))
		}
		require.Positive(t, engine.newPayloadCalls)
		require.False(t, store.HasEnvelope(f.parentRoot))
		require.Nil(t, f.cfg.chainTipGap)
		require.Equal(t, f.full.Block.Slot+f.cfg.beaconCfg.SlotsPerEpoch, f.cfg.chainTipGapRetrySlot)
		require.NotContains(t, f.cfg.chainTipGapPeerRetrySlot, ancestorPeer)
	})
}

func TestChainTipGapColumnReadError(t *testing.T) {
	for _, tc := range []struct {
		name           string
		alreadyPending bool
	}{{"initial import", false}, {"pending limit", true}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newEnvelopeGateFixtureWithBlob(t, true, true)
				f.sign(t, f.full)
				f.openGap(f.full)
				das := das_mock_services.NewMockPeerDas(gomock.NewController(t))
				var readErr error
				available := false
				das.EXPECT().IsDataAvailable(f.parent.Block.Slot, f.parentRoot).DoAndReturn(func(uint64, common.Hash) (bool, error) { return available, readErr }).AnyTimes()
				das.EXPECT().SyncColumnDataLater(f.parent).Return(nil).AnyTimes()
				f.cfg.peerDas = das
				f.cfg.forkChoice.InitPeerDas(das)
				for i := range chainTipGapPendingParts {
					if !tc.alreadyPending || i == chainTipGapPendingParts-1 {
						readErr = context.DeadlineExceeded
					}
					require.NotNil(t, f.cfg.chainTipGap)
					require.False(t, chainTipGapPart(t.Context(), t.Context(), log.Root(), f.cfg))
				}
				require.True(t, f.cfg.forkChoice.HasPendingExecutionPayloadEnvelope(f.parentRoot))
				require.False(t, f.cfg.forkChoice.HasEnvelope(f.parentRoot))
				require.Nil(t, f.cfg.chainTipGap)
				require.Equal(t, f.full.Block.Slot+f.cfg.beaconCfg.SlotsPerEpoch, f.cfg.chainTipGapRetrySlot)
				require.NotContains(t, f.cfg.chainTipGapPeerRetrySlot, ancestorPeer)
				// Recovery must not depend on another announcement or parent fetch.
				readErr, available = nil, true
				f.cfg.forkChoice.ProcessPendingExecutionPayloadEnvelope(t.Context(), f.parentRoot, true)
				require.True(t, f.cfg.forkChoice.HasEnvelope(f.parentRoot))
				require.False(t, f.cfg.forkChoice.HasPendingExecutionPayloadEnvelope(f.parentRoot))
			})
		})
	}
}

func (f *envelopeGateFixture) mockParentColumns(t *testing.T, available *bool) {
	t.Helper()
	das := das_mock_services.NewMockPeerDas(gomock.NewController(t))
	das.EXPECT().IsDataAvailable(f.parent.Block.Slot, f.parentRoot).DoAndReturn(func(uint64, common.Hash) (bool, error) { return *available, nil }).AnyTimes()
	das.EXPECT().BackfillCustodyColumns(f.parent.Block.Slot, f.parent.Block.Slot).AnyTimes()
	das.EXPECT().SyncColumnDataLater(f.parent).Return(nil).MinTimes(1)
	f.cfg.peerDas = das
	f.cfg.forkChoice.InitPeerDas(das)
}

func TestChainTipGapQueuedParentWithoutEngineVerdict(t *testing.T) {
	for _, tc := range []struct {
		name string
		blob bool
	}{{"no blobs", false}, {"columns arrive after first part", true}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newEnvelopeGateFixtureWithBlob(t, true, tc.blob)
				f.sign(t, f.full)
				gap := f.openGap(f.full)
				engine := f.cfg.executionClient.(*testExecutionEngine)
				engine.newPayloadFn = answerWith(execution_client.PayloadStatusNone, context.DeadlineExceeded)
				available := false
				f.mockParentColumns(t, &available)

				for i := range chainTipGapPendingParts {
					require.Same(t, gap, f.cfg.chainTipGap)
					require.False(t, chainTipGapPart(t.Context(), t.Context(), log.Root(), f.cfg))
					if i == 0 && tc.blob {
						require.Zero(t, engine.newPayloadCalls)
						available = true
					}
				}

				require.Positive(t, engine.newPayloadCalls)
				require.Equal(t, 1, f.sentinel.calls)
				require.True(t, f.cfg.forkChoice.HasPendingExecutionPayloadEnvelope(f.parentRoot))
				require.False(t, f.cfg.forkChoice.HasEnvelope(f.parentRoot))
				require.Nil(t, f.cfg.chainTipGap)
				require.Equal(t, f.full.Block.Slot+f.cfg.beaconCfg.SlotsPerEpoch, f.cfg.chainTipGapRetrySlot)
				require.NotContains(t, f.cfg.chainTipGapPeerRetrySlot, ancestorPeer)
			})
		})
	}
}

func TestChainTipGapPartSeesAnEnvelopeStoredDuringItsLastWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newEnvelopeGateFixtureWithBlob(t, true, true)
		f.sign(t, f.full)
		gap := f.openGap(f.full)
		f.mockParentColumns(t, new(bool))
		for range chainTipGapPendingParts - 1 {
			require.False(t, chainTipGapPart(t.Context(), t.Context(), log.Root(), f.cfg))
		}

		// Expire the part between column probes so the next retry cannot observe the envelope.
		start := time.Now()
		partCtx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		stored := time.AfterFunc(50*time.Millisecond, func() {
			if err := f.cfg.forkChoice.OnExecutionPayload(t.Context(), f.envelope, false, false); err != nil {
				t.Errorf("store envelope: %v", err)
			}
		})
		defer stored.Stop()

		require.True(t, chainTipGapPart(partCtx, t.Context(), log.Root(), f.cfg))
		require.Equal(t, 100*time.Millisecond, time.Since(start))
		require.ErrorIs(t, partCtx.Err(), context.DeadlineExceeded)
		require.True(t, f.cfg.forkChoice.HasEnvelope(f.parentRoot))
		require.Same(t, gap, f.cfg.chainTipGap)
		require.NotContains(t, f.cfg.chainTipGapPeerRetrySlot, ancestorPeer)
	})
}

func TestChainTipGapWaitsForForkParentColumns(t *testing.T) {
	for _, tc := range []struct {
		name   string
		arrive bool
	}{{"available on last part", true}, {"unavailable", false}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newEnvelopeGateFixtureWithBlob(t, true, true)
				f.sign(t, f.full)
				gap := f.openGap(f.full)
				available := false
				f.mockParentColumns(t, &available)
				for range chainTipGapPendingParts - 1 {
					start := time.Now()
					require.False(t, chainTipGapPart(t.Context(), t.Context(), log.Root(), f.cfg))
					require.False(t, f.cfg.forkChoice.HasEnvelope(f.parentRoot))
					require.True(t, f.cfg.forkChoice.HasPendingExecutionPayloadEnvelope(f.parentRoot))
					require.Same(t, gap, f.cfg.chainTipGap)
					require.Zero(t, gap.envelopeFails)
					require.Equal(t, time.Duration(f.cfg.beaconCfg.SecondsPerSlot)*time.Second, time.Since(start))
				}
				available = tc.arrive
				require.Equal(t, tc.arrive, chainTipGapPart(t.Context(), t.Context(), log.Root(), f.cfg))
				require.Equal(t, tc.arrive, f.cfg.forkChoice.HasEnvelope(f.parentRoot))
				require.Equal(t, 1, f.sentinel.calls)
				if tc.arrive {
					require.Same(t, gap, f.cfg.chainTipGap)
				} else {
					require.Nil(t, f.cfg.chainTipGap)
					require.Equal(t, f.full.Block.Slot+4*f.cfg.beaconCfg.SlotsPerEpoch, f.cfg.chainTipGapPeerRetrySlot[ancestorPeer])
				}
			})
		})
	}
}

type gapEnvelopeCase struct {
	name                               string
	signed, uncheckable, stored, empty bool
	fetched, invalid                   bool
}

func (f *envelopeGateFixture) requireGapDownload(t *testing.T, gap *chainTipGap, download bool, tc gapEnvelopeCase) {
	t.Helper()
	if tc.invalid {
		require.False(t, download)
		require.Nil(t, f.cfg.chainTipGap)
		require.Equal(t, gap.fork.Block.Slot+4*f.cfg.beaconCfg.SlotsPerEpoch, f.cfg.chainTipGapPeerRetrySlot[ancestorPeer])
		require.Zero(t, f.sentinel.calls)
		return
	}
	require.True(t, download)
	require.Same(t, gap, f.cfg.chainTipGap)
	require.Equal(t, !tc.empty, f.cfg.forkChoice.HasEnvelope(f.parentRoot))
	if !tc.fetched {
		require.Zero(t, f.sentinel.calls)
		return
	}
	require.Equal(t, 1, f.sentinel.calls)
	if tc.uncheckable {
		requireAllDeadlinesAtMost(t, f.sentinel.deadlines, uncheckedEnvelopeFetchBudget(f.cfg))
	} else {
		require.Greater(t, f.sentinel.deadlines[0], uncheckedEnvelopeFetchBudget(f.cfg))
	}
}

func TestChainTipGapDownloadPartRecoversTheForkParentEnvelope(t *testing.T) {
	for _, tc := range []gapEnvelopeCase{
		{name: "signed", signed: true, fetched: true},
		{name: "signature not checkable", signed: true, uncheckable: true, fetched: true},
		{name: "unsigned", invalid: true},
		{name: "stored without a verdict", signed: true, stored: true},
		{name: "EMPTY parent without an envelope", empty: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newEnvelopeGateFixture(t, !tc.uncheckable)
			if tc.signed {
				f.sign(t, f.full)
			}
			if tc.stored {
				f.graph.envelopes[f.parentRoot] = f.envelope
			}
			fork := f.full
			if tc.empty {
				fork = f.empty
			}
			gap := f.openGap(fork)
			if tc.fetched {
				peerDas := das_mock_services.NewMockPeerDas(gomock.NewController(t))
				peerDas.EXPECT().BackfillCustodyColumns(f.parent.Block.Slot, f.parent.Block.Slot).Times(1)
				f.cfg.peerDas = peerDas

				failed, cancel := context.WithCancel(t.Context())
				cancel()
				require.NoError(t, forwardSync(failed, log.Root(), f.cfg, Args{}))
				require.Same(t, gap, f.cfg.chainTipGap, "a part whose fetch failed keeps the gap")
				require.False(t, f.cfg.forkChoice.HasEnvelope(f.parentRoot))
			}

			download := chainTipGapPart(t.Context(), t.Context(), log.Root(), f.cfg)

			f.requireGapDownload(t, gap, download, tc)
		})
	}
}

// A fork block can claim a parent envelope that peers never serve, so the gap ends with the long back-off after
// chainTipGapEnvelopeFails parts whose fetch failed.
func TestChainTipGapEndsAfterRepeatedForkParentEnvelopeFailures(t *testing.T) {
	f := newEnvelopeGateFixture(t, false)
	f.sign(t, f.full)
	gap := f.openGap(f.full)
	failed, cancel := context.WithCancel(t.Context())
	cancel()

	for range 2 {
		require.NoError(t, forwardSync(failed, log.Root(), f.cfg, Args{}))
		require.Same(t, gap, f.cfg.chainTipGap)
	}
	require.NoError(t, forwardSync(failed, log.Root(), f.cfg, Args{}))

	require.Nil(t, f.cfg.chainTipGap)
	require.Equal(t, f.full.Block.Slot+4*f.cfg.beaconCfg.SlotsPerEpoch, f.cfg.chainTipGapPeerRetrySlot[ancestorPeer])
}

func TestChainTipBatchRejectsUnsignedFullChildBeforeFetchingParentEnvelope(t *testing.T) {
	f := newEnvelopeGateFixture(t, true)
	child := f.full
	grandchild := f.childOf(child, child.Block.Slot+1, false)

	seen, rejected := f.run(t, 5*time.Second, child, grandchild)

	require.Zero(t, f.sentinel.calls)
	require.ErrorIs(t, rejected[rootOf(t, child)], errUnexpectedProposerSignature)
	require.Contains(t, rejected, rootOf(t, grandchild))
	require.NotContains(t, seen, rootOf(t, child))
	require.Zero(t, f.graph.added[rootOf(t, child)])
}

func TestChainTipBatchFetchesParentEnvelopeForSignedFullChild(t *testing.T) {
	f := newEnvelopeGateFixture(t, true)
	f.sign(t, f.full)

	_, rejected := f.run(t, 10*time.Second, f.full)

	require.Equal(t, 1, f.sentinel.calls)
	require.NotErrorIs(t, rejected[rootOf(t, f.full)], errUnexpectedProposerSignature)
	require.Equal(t, 1, f.graph.added[rootOf(t, f.full)])
	for _, d := range f.sentinel.deadlines {
		require.Greater(t, d, uncheckedEnvelopeFetchBudget(f.cfg))
	}
}

func TestChainTipBatchRejectsChildSignedByNonProposer(t *testing.T) {
	f := newEnvelopeGateFixture(t, true)
	setProposerLookahead(f.graph.parentState, f.full.Block.Slot, 3)
	f.sign(t, f.full)

	_, rejected := f.run(t, 5*time.Second, f.full)

	require.Zero(t, f.sentinel.calls)
	require.ErrorIs(t, rejected[rootOf(t, f.full)], errUnexpectedProposerSignature)
}

func TestChainTipBatchChecksChildOfInBatchParent(t *testing.T) {
	f := newEnvelopeGateFixture(t, true)
	fake := f.childOf(f.parent, f.parent.Block.Slot+1, false)
	fake.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{0xaa}
	child := f.childOf(fake, fake.Block.Slot+1, true)

	_, rejected := f.run(t, 5*time.Second, fake, child)

	require.Zero(t, f.sentinel.calls)
	require.Contains(t, rejected, rootOf(t, child))
}

func TestChainTipBatchShortensFetchWhenParentStateIsNotCurrent(t *testing.T) {
	f := newEnvelopeGateFixture(t, false)

	_, rejected := f.run(t, 10*time.Second, f.full)

	require.Equal(t, 1, f.sentinel.calls)
	require.NotErrorIs(t, rejected[rootOf(t, f.full)], errUnexpectedProposerSignature)
	require.Equal(t, 1, f.graph.added[rootOf(t, f.full)])
	requireAllDeadlinesAtMost(t, f.sentinel.deadlines, uncheckedEnvelopeFetchBudget(f.cfg))
}

func TestChainTipBatchFallsBackWhenProposerKeyIsMissing(t *testing.T) {
	for _, test := range []struct {
		name   string
		signed bool
	}{
		{name: "malformed signature"},
		{name: "valid point signature", signed: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newEnvelopeGateFixture(t, true)
			setProposerLookahead(f.graph.parentState, f.full.Block.Slot, 5)
			f.full.Block.ProposerIndex = 5
			if test.signed {
				f.sign(t, f.full)
			}

			_, rejected := f.run(t, 10*time.Second, f.full)

			require.Equal(t, 1, f.sentinel.calls)
			require.NotErrorIs(t, rejected[rootOf(t, f.full)], errUnexpectedProposerSignature)
			requireAllDeadlinesAtMost(t, f.sentinel.deadlines, uncheckedEnvelopeFetchBudget(f.cfg))
		})
	}
}

func TestChainTipBatchDoesNotCheckChildWhenParentEnvelopeIsStored(t *testing.T) {
	f := newEnvelopeGateFixture(t, true)
	f.graph.envelopes[f.parentRoot] = f.envelope

	_, rejected := f.run(t, 5*time.Second, f.full)

	require.Zero(t, f.sentinel.calls)
	require.NotErrorIs(t, rejected[rootOf(t, f.full)], errUnexpectedProposerSignature)
	require.Equal(t, 1, f.graph.added[rootOf(t, f.full)])
}

func TestChainTipBatchDoesNotCheckEmptyChild(t *testing.T) {
	t.Run("only an empty child", func(t *testing.T) {
		f := newEnvelopeGateFixture(t, true)

		_, rejected := f.run(t, 5*time.Second, f.empty)

		require.Zero(t, f.sentinel.calls)
		require.NotErrorIs(t, rejected[rootOf(t, f.empty)], errUnexpectedProposerSignature)
	})
	t.Run("empty child next to a signed full child", func(t *testing.T) {
		f := newEnvelopeGateFixture(t, true)
		f.sign(t, f.full)

		_, rejected := f.run(t, 10*time.Second, f.empty, f.full)

		require.Equal(t, 1, f.sentinel.calls)
		require.NotErrorIs(t, rejected[rootOf(t, f.empty)], errUnexpectedProposerSignature)
	})
}

func TestChainTipBatchChecksChildWhenStoredParentEnvelopeIsUnreadable(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*envelopeGateFixture)
	}{
		{name: "read error", mutate: func(f *envelopeGateFixture) {
			f.graph.envelopes[f.parentRoot] = f.envelope
			f.graph.envReadErr = context.DeadlineExceeded
		}},
		{name: "nil envelope", mutate: func(f *envelopeGateFixture) {
			f.graph.envelopes[f.parentRoot] = nil
		}},
		{name: "wrong block root", mutate: func(f *envelopeGateFixture) {
			wrong := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(f.cfg.beaconCfg)}
			wrong.Message.BeaconBlockRoot = common.Hash{0xbb}
			f.graph.envelopes[f.parentRoot] = wrong
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newEnvelopeGateFixture(t, true)
			test.mutate(f)

			_, rejected := f.run(t, 5*time.Second, f.full)

			require.Zero(t, f.sentinel.calls)
			require.ErrorIs(t, rejected[rootOf(t, f.full)], errUnexpectedProposerSignature)
		})
	}
}

func TestChainTipBatchSiblingsGateIndependently(t *testing.T) {
	newSiblings := func(f *envelopeGateFixture) (forged, signed *cltypes.SignedBeaconBlock) {
		signed = f.full
		f.sign(t, signed)
		forged = f.childOf(f.parent, signed.Block.Slot, true)
		forged.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{0xcc}
		return forged, signed
	}
	t.Run("forged first", func(t *testing.T) {
		f := newEnvelopeGateFixture(t, true)
		forged, signed := newSiblings(f)

		_, rejected := f.run(t, 10*time.Second, forged, signed)

		require.Equal(t, 1, f.sentinel.calls)
		for _, d := range f.sentinel.deadlines {
			require.Greater(t, d, uncheckedEnvelopeFetchBudget(f.cfg))
		}
		require.ErrorIs(t, rejected[rootOf(t, forged)], errUnexpectedProposerSignature)
		require.Equal(t, 1, f.graph.added[rootOf(t, signed)])
	})
	t.Run("signed first", func(t *testing.T) {
		f := newEnvelopeGateFixture(t, true)
		forged, signed := newSiblings(f)

		_, rejected := f.run(t, 10*time.Second, signed, forged)

		require.Equal(t, 1, f.sentinel.calls)
		require.Equal(t, 1, f.graph.added[rootOf(t, signed)])
		require.NotErrorIs(t, rejected[rootOf(t, forged)], errUnexpectedProposerSignature)
	})
}

func TestChainTipBatchKeepsValidCopyOfSameMessage(t *testing.T) {
	newCopies := func(f *envelopeGateFixture) (bad, good *cltypes.SignedBeaconBlock) {
		f.sign(t, f.full)
		good = f.full
		bad = &cltypes.SignedBeaconBlock{Block: good.Block}
		return bad, good
	}
	for _, test := range []struct {
		name    string
		badLast bool
	}{
		{name: "bad then good"},
		{name: "good then bad", badLast: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newEnvelopeGateFixture(t, true)
			bad, good := newCopies(f)
			blocks := []*cltypes.SignedBeaconBlock{bad, good}
			if test.badLast {
				blocks = []*cltypes.SignedBeaconBlock{good, bad}
			}

			seen, rejected := f.run(t, 10*time.Second, blocks...)

			root := rootOf(t, good)
			require.Equal(t, 1, f.graph.added[root])
			require.Contains(t, seen, root)
			require.NotErrorIs(t, rejected[root], errUnexpectedProposerSignature)
		})
	}
}

func TestChainTipBatchUsesParentBranchNotHeadState(t *testing.T) {
	f := newEnvelopeGateFixture(t, true)
	head, err := f.graph.parentState.Copy()
	require.NoError(t, err)
	setProposerLookahead(head, f.full.Block.Slot, 1)
	data := synced_data.NewSyncedDataManager(f.cfg.beaconCfg, true)
	require.NoError(t, data.OnHeadState(head))
	f.cfg.syncedData = data
	f.sign(t, f.full)

	_, rejected := f.run(t, 10*time.Second, f.full)

	require.Equal(t, 1, f.sentinel.calls)
	require.NotErrorIs(t, rejected[rootOf(t, f.full)], errUnexpectedProposerSignature)
	for _, d := range f.sentinel.deadlines {
		require.Greater(t, d, uncheckedEnvelopeFetchBudget(f.cfg))
	}
}

func TestChainTipBatchFullBudgetWhenAnyChildIsChecked(t *testing.T) {
	f := newEnvelopeGateFixture(t, true)
	setProposerLookahead(f.graph.parentState, f.full.Block.Slot+1, 5)
	unchecked := f.childOf(f.parent, f.full.Block.Slot+1, true)
	unchecked.Block.ProposerIndex = 5
	unchecked.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{0xdd}
	f.sign(t, f.full)

	f.run(t, 10*time.Second, unchecked, f.full)

	require.Equal(t, 1, f.sentinel.calls)
	for _, d := range f.sentinel.deadlines {
		require.Greater(t, d, uncheckedEnvelopeFetchBudget(f.cfg))
	}
}

func TestChainTipBatchUncheckedRootNotStarvedByMissingCheckedRoot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newEnvelopeGateFixture(t, true)
		beaconCfg := *f.cfg.beaconCfg
		beaconCfg.SecondsPerSlot = 2
		f.cfg.beaconCfg = &beaconCfg
		require.Equal(t, time.Second, uncheckedEnvelopeFetchBudget(f.cfg))
		f.cfg.rpc, f.sentinel = newChainTipBatchEnvelopeRPC(t, &beaconCfg, f.envelope)
		f.graph.insertOnAdd = true

		slot := f.full.Block.Slot
		f.cfg.forkChoice.OnTick((slot + 2) * f.cfg.beaconCfg.SecondsPerSlot * 1000 * 6)
		setProposerLookahead(f.graph.parentState, slot, 5)
		uncheckedParent := f.childOf(f.parent, slot, true)
		uncheckedParent.Block.ProposerIndex = 5
		uncheckedParent.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{0xdd}
		checkedChild := f.childOf(uncheckedParent, slot+1, true)
		f.sign(t, checkedChild)

		fetchCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		rejected := make(map[common.Hash]error)
		processChainTipBatch(t.Context(), fetchCtx, f.cfg, Args{targetSlot: slot + 2}, []*cltypes.SignedBeaconBlock{uncheckedParent, checkedChild}, make(map[common.Hash]struct{}), rejected)
		f.sentinel.requireNoBans(t)

		first := f.sentinel.requests[0]
		require.Equal(t, 2, first.roots)
		require.LessOrEqual(t, f.sentinel.deadlines[0], uncheckedEnvelopeFetchBudget(f.cfg))
		var later bool
		for _, request := range f.sentinel.requests[1:] {
			require.Equal(t, 1, request.roots)
			later = later || request.at.Sub(first.at) > uncheckedEnvelopeFetchBudget(f.cfg)
		}
		require.True(t, later)
		require.NotErrorIs(t, rejected[rootOf(t, uncheckedParent)], errUnexpectedProposerSignature)
		require.NotContains(t, rejected, rootOf(t, uncheckedParent))
		require.Equal(t, 1, f.graph.added[rootOf(t, uncheckedParent)])
		require.ErrorIs(t, rejected[rootOf(t, checkedChild)], errParentEnvelopeUnavailable)
	})
}

func newAnchorGateFixture(t *testing.T) (*envelopeGateFixture, *forkchoice.ForkChoiceStore, *testExecutionEngine) {
	t.Helper()
	return newAnchorGateFixtureWithDB(t, nil)
}

func newAnchorGateFixtureWithDB(t *testing.T, db kv.RwDB) (*envelopeGateFixture, *forkchoice.ForkChoiceStore, *testExecutionEngine) {
	t.Helper()
	cfg, graph, anchorRoot, child, empty, engine := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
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
	f := &envelopeGateFixture{cfg: cfg, graph: graph, parentRoot: anchorRoot, parent: anchorBlock, full: child, empty: empty, envelope: envelope, key: testProposerKey(t)}
	cfg.rpc, f.sentinel = newChainTipBatchEnvelopeRPC(t, cfg.beaconCfg, envelope)
	cfg.caplinConfig.DisabledCheckpointSync = true
	return f, store, engine
}

func countCheckpointRequests(t *testing.T, cfg *Cfg) *atomic.Int32 {
	t.Helper()
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	previous := clparams.ConfigurableCheckpointsURLs
	clparams.ConfigurableCheckpointsURLs = []string{server.URL}
	t.Cleanup(func() { clparams.ConfigurableCheckpointsURLs = previous })
	cfg.caplinConfig.DisabledCheckpointSync = false
	return &hits
}

func TestAnchorWithoutEnvelopeNeedsNoFetch(t *testing.T) {
	for _, test := range []struct {
		name                            string
		blockSlot, stateSlot, forkEpoch uint64
	}{
		{name: "genesis"},
		{name: "genesis after empty slots", stateSlot: 3},
		{name: "last block before the fork", blockSlot: 64, stateSlot: 72, forkEpoch: 9},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, store, _ := newAnchorGateFixture(t)
			hits := countCheckpointRequests(t, f.cfg)
			anchorCfg := *f.cfg.beaconCfg
			anchorCfg.GloasForkEpoch = test.forkEpoch
			anchorState := state.New(&anchorCfg)
			require.NoError(t, f.graph.parentState.CopyInto(anchorState))
			f.graph.parentState = anchorState
			header := f.graph.parentState.LatestBlockHeader()
			header.Slot = test.blockSlot
			f.graph.parentState.SetLatestBlockHeader(&header)
			bid := f.graph.parentState.GetLatestExecutionPayloadBid().Copy()
			bid.Slot = test.blockSlot
			if test.blockSlot == 0 {
				bid.BlockHash = common.Hash{}
				f.full.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = bid.BlockHash
			}
			f.graph.parentState.SetLatestExecutionPayloadBid(bid)
			require.NoError(t, f.graph.parentState.SetSlot(test.stateSlot))
			f.graph.current = store.AnchorRoot()
			anchor, err := store.GetStateAtBlockRoot(store.AnchorRoot())
			require.NoError(t, err)
			require.Equal(t, test.stateSlot, anchor.Slot())
			require.Equal(t, test.blockSlot, anchor.LatestBlockHeader().Slot)
			require.Equal(t, test.blockSlot, anchor.GetLatestExecutionPayloadBid().Slot)
			require.Equal(t, bid.BlockHash, f.full.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash)

			recover := func(context.Context) error {
				t.Error("the anchor has no envelope to recover")
				return nil
			}
			for _, child := range []*cltypes.SignedBeaconBlock{f.empty, f.full} {
				require.True(t, ensureAnchorEnvelopeForChild(t.Context(), store, recover, child))
			}
			require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), t.Context(), f.cfg, nil))

			require.Zero(t, f.sentinel.calls)
			require.Zero(t, hits.Load())
		})
	}
}

func TestFirstBlockWithMissingParentSkipsKnownBlock(t *testing.T) {
	f := newEnvelopeGateFixture(t, true)
	known := f.childOf(f.full, f.full.Block.Slot+1, false)
	f.graph.parents[rootOf(t, known)] = known
	missing := f.childOf(known, known.Block.Slot+1, false)
	orphan := f.childOf(missing, missing.Block.Slot+1, false)

	require.Nil(t, firstBlockWithMissingParent(f.cfg, []*cltypes.SignedBeaconBlock{known}, nil))
	require.Same(t, orphan, firstBlockWithMissingParent(f.cfg, []*cltypes.SignedBeaconBlock{known, orphan}, nil))
}

func TestChainTipBatchDoesNotRejectKnownBlockWithUnknownParent(t *testing.T) {
	f := newEnvelopeGateFixture(t, true)
	known := f.childOf(f.full, f.full.Block.Slot+1, false)
	f.graph.parents[rootOf(t, known)] = known

	_, rejected := f.run(t, 5*time.Second, known)

	require.Empty(t, rejected)
}

func TestEnsureAnchorEnvelopeSkipsFetchForUnsignedFullChild(t *testing.T) {
	f, _, _ := newAnchorGateFixture(t)
	hits := countCheckpointRequests(t, f.cfg)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	err := ensureAnchorEnvelopeOnce(ctx, ctx, f.cfg, f.full)

	require.ErrorIs(t, err, errUnexpectedProposerSignature)
	require.Zero(t, f.sentinel.calls)
	require.Zero(t, hits.Load())

	f.cfg.caplinConfig.DisabledCheckpointSync = true
	require.NoError(t, ensureAnchorEnvelopeOnce(ctx, ctx, f.cfg, nil))
	require.Equal(t, 1, f.sentinel.calls)
}

func TestChainTipBatchValidatesAnchorUnderImportDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, store, engine := newAnchorGateFixture(t)
		f.sign(t, f.full)
		const fetchDeadline = time.Second
		engine.newPayloadFn = validatedAfterFetchDeadline(fetchDeadline)
		fetchCtx, cancel := context.WithTimeout(t.Context(), fetchDeadline)
		defer cancel()
		processChainTipBatch(t.Context(), fetchCtx, f.cfg, Args{targetSlot: f.full.Block.Slot}, []*cltypes.SignedBeaconBlock{f.full}, make(map[common.Hash]struct{}), make(map[common.Hash]error))
		require.Equal(t, 1, f.sentinel.calls)
		requireAllDeadlinesAtMost(t, f.sentinel.deadlines, fetchDeadline)
		require.ErrorIs(t, fetchCtx.Err(), context.DeadlineExceeded)
		require.True(t, store.IsPayloadVerified(f.parentRoot))
	})
}

func TestEnsureAnchorEnvelopeFetchesForUncheckedChild(t *testing.T) {
	f, _, engine := newAnchorGateFixture(t)
	f.full.Block.Slot += 3 * f.cfg.beaconCfg.SlotsPerEpoch
	ctx, cancel := context.WithTimeout(t.Context(), 24*time.Second)
	defer cancel()
	var validationDeadline time.Time
	engine.newPayloadFn = func(ctx context.Context, _ *cltypes.Eth1Block) (execution_client.PayloadStatus, error) {
		validationDeadline, _ = ctx.Deadline()
		return execution_client.PayloadStatusValidated, nil
	}

	require.NoError(t, ensureAnchorEnvelopeOnce(ctx, ctx, f.cfg, f.full))
	require.Equal(t, 1, f.sentinel.calls)
	requireAllDeadlinesAtMost(t, f.sentinel.deadlines, uncheckedEnvelopeFetchBudget(f.cfg))
	deadline, _ := ctx.Deadline()
	require.Equal(t, deadline, validationDeadline)
}

func TestForwardSyncDoesNotFetchOrBanForUnsignedChildOfAnchor(t *testing.T) {
	f, store, _ := newAnchorGateFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	anchorSlot := store.AnchorSlot()

	frontier, _, err := processDownloadedBlockBatches(ctx, ctx, log.Root(), f.cfg, anchorSlot, false, []*cltypes.SignedBeaconBlock{f.full}, nil)

	require.NoError(t, err)
	require.Equal(t, anchorSlot, frontier)
	require.Zero(t, f.sentinel.calls)
	f.sentinel.requireNoBans(t)
}

func TestChainTipBatchRejectsUnsignedChildOfUnresolvedAnchor(t *testing.T) {
	f, _, _ := newAnchorGateFixture(t)

	_, rejected := f.run(t, 2*time.Second, f.full)

	require.Zero(t, f.sentinel.calls)
	require.ErrorIs(t, rejected[rootOf(t, f.full)], errUnexpectedProposerSignature)
}

func TestChainTipBatchRequestsUncheckedRootWhenCheckedChunkStalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newEnvelopeGateFixture(t, true)
		beaconCfg := *f.cfg.beaconCfg
		beaconCfg.SecondsPerSlot = 2
		beaconCfg.MaxRequestPayloads = 1
		f.cfg.beaconCfg = &beaconCfg
		f.cfg.rpc, f.sentinel = newChainTipBatchEnvelopeRPC(t, &beaconCfg, f.envelope)
		f.graph.insertOnAdd = true

		slot := f.full.Block.Slot
		f.cfg.forkChoice.OnTick((slot + 2) * beaconCfg.SecondsPerSlot * 1000 * 6)
		setProposerLookahead(f.graph.parentState, slot, 5)
		uncheckedParent := f.childOf(f.parent, slot, true)
		uncheckedParent.Block.ProposerIndex = 5
		uncheckedParent.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{0xdd}
		checkedChild := f.childOf(uncheckedParent, slot+1, true)
		f.sign(t, checkedChild)
		checkedRoot := rootOf(t, uncheckedParent)

		var uncheckedRequested bool
		f.sentinel.onRequest = func(ctx context.Context) error {
			if bytes.Contains(f.sentinel.lastData, checkedRoot[:]) {
				<-ctx.Done()
				return ctx.Err()
			}
			if bytes.Contains(f.sentinel.lastData, f.parentRoot[:]) {
				uncheckedRequested = true
			}
			return nil
		}

		fetchCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		processChainTipBatch(t.Context(), fetchCtx, f.cfg, Args{targetSlot: slot + 2},
			[]*cltypes.SignedBeaconBlock{uncheckedParent, checkedChild}, make(map[common.Hash]struct{}), make(map[common.Hash]error))

		require.True(t, uncheckedRequested, "unchecked root was never requested")
	})
}

func TestForgedCopyDoesNotBlockAncestorLookup(t *testing.T) {
	f := newEnvelopeGateFixture(t, true)
	forged := f.full
	_, rejected := f.run(t, 5*time.Second, forged)
	require.ErrorIs(t, rejected[rootOf(t, forged)], errUnexpectedProposerSignature)

	grandchild := f.childOf(forged, forged.Block.Slot+1, false)
	require.Same(t, grandchild, firstBlockWithMissingParent(f.cfg, []*cltypes.SignedBeaconBlock{grandchild}, rejected))
}
