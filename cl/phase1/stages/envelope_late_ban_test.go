package stages

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	network "github.com/erigontech/erigon/cl/phase1/network"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

type badSignatureKind string

const (
	malformedSignature badSignatureKind = "malformed"
	wrongKeySignature  badSignatureKind = "wrong key"
)

func withBadSignature(t *testing.T, cfg *clparams.BeaconChainConfig, graph *chainTipBatchForkGraph, envelope *cltypes.SignedExecutionPayloadEnvelope, kind badSignatureKind) *cltypes.SignedExecutionPayloadEnvelope {
	t.Helper()
	encoded, err := envelope.EncodeSSZ(nil)
	require.NoError(t, err)
	bad := &cltypes.SignedExecutionPayloadEnvelope{Message: cltypes.NewExecutionPayloadEnvelope(cfg)}
	require.NoError(t, bad.DecodeSSZ(encoded, int(clparams.GloasVersion)))
	switch kind {
	case malformedSignature:
		for i := range bad.Signature {
			bad.Signature[i] = 0xff
		}
	case wrongKeySignature:
		key, err := bls.NewPrivateKeyFromIKM([]byte("98765432109876543210987654321098"))
		require.NoError(t, err)
		signAnchorEnvelope(t, graph.parentState, key, bad, bad.Message.Payload.SlotNumber)
	}
	return bad
}

func TestMergeFetchedEnvelopesKeepsFirstAttribution(t *testing.T) {
	rootA, rootB, rootStored := common.Hash{1}, common.Hash{2}, common.Hash{3}
	newEnvelope := func() *cltypes.SignedExecutionPayloadEnvelope { return &cltypes.SignedExecutionPayloadEnvelope{} }
	storedEnvelope, envA, envA2, envB := newEnvelope(), newEnvelope(), newEnvelope(), newEnvelope()
	envelopes := map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{rootStored: storedEnvelope}
	servedBy := map[common.Hash]string{}

	mergeFetchedEnvelopes(envelopes, servedBy, map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{rootA: envA}, map[common.Hash]string{rootA: "p1"})
	mergeFetchedEnvelopes(envelopes, servedBy,
		map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{rootB: envB, rootA: envA2, rootStored: newEnvelope()},
		map[common.Hash]string{rootB: "p2", rootA: "p2", rootStored: "p2"})

	require.Same(t, envA, envelopes[rootA])
	require.Same(t, envB, envelopes[rootB])
	require.Same(t, storedEnvelope, envelopes[rootStored])
	require.Equal(t, map[common.Hash]string{rootA: "p1", rootB: "p2"}, servedBy)
}

func TestWaitForSelectedHeadEnvelopeBansPeerServingBadSignature(t *testing.T) {
	headRoot := common.HexToHash("0x1234")
	signatureErr := fmt.Errorf("%w: wrong key", eth2.ErrInvalidEnvelopeSignature)
	for _, tc := range []struct {
		name         string
		applyErr     error
		fetchTimeBan bool
		wantBans     []string
	}{
		{name: "bad signature", applyErr: signatureErr, wantBans: []string{"envelope-peer"}},
		{name: "replay failure", applyErr: forkchoice.ErrExecutionPayloadEnvelopeStateReplayFailed},
		{name: "state unavailable", applyErr: forkchoice.ErrExecutionPayloadEnvelopeStateUnavailable},
		{name: "rejected duplicate then bad signature", applyErr: signatureErr, fetchTimeBan: true, wantBans: []string{"envelope-peer"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &selectedHeadEnvelopeTestStore{
				envelopes:             make(map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope),
				onExecutionPayloadErr: tc.applyErr,
			}
			envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: headRoot}}
			var bans []string
			ban := network.BanOnce(func(_ context.Context, pid string) { bans = append(bans, pid) })
			requestDone := make(chan struct{})

			waitForSelectedHeadEnvelope(t.Context(), store, func(ctx context.Context, _ [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
				if tc.fetchTimeBan {
					ban(ctx, "envelope-peer")
				}
				return map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{headRoot: envelope}, map[common.Hash]string{headRoot: "envelope-peer"}, nil
			}, headRoot, 100*time.Millisecond, true, false, selectedHeadEnvelopeRequestHooks{ban: ban, done: func() { close(requestDone) }})
			<-requestDone

			require.Equal(t, tc.wantBans, bans)
		})
	}
}

type slowBadSignatureStore struct{}

func (slowBadSignatureStore) HasEnvelope(common.Hash) bool        { return false }
func (slowBadSignatureStore) IsEnvelopeRejected(common.Hash) bool { return false }
func (slowBadSignatureStore) IsBlockInvalid(common.Hash) bool     { return false }
func (slowBadSignatureStore) GetRecentExecutionPayloadStatusByRoot(common.Hash) (execution_client.PayloadStatus, bool) {
	return execution_client.PayloadStatusNone, false
}

func (slowBadSignatureStore) OnExecutionPayload(context.Context, *cltypes.SignedExecutionPayloadEnvelope, bool, bool) error {
	time.Sleep(200 * time.Millisecond)
	return fmt.Errorf("%w: wrong key", eth2.ErrInvalidEnvelopeSignature)
}

func TestWaitForSelectedHeadEnvelopeLateBanUsesLiveContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		headRoot := common.HexToHash("0x1234")
		envelope := &cltypes.SignedExecutionPayloadEnvelope{Message: &cltypes.ExecutionPayloadEnvelope{BeaconBlockRoot: headRoot}}
		var banned bool
		var banCtxErr error
		requestDone := make(chan struct{})

		waitForSelectedHeadEnvelope(t.Context(), slowBadSignatureStore{}, func(context.Context, [][32]byte) (map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope, map[common.Hash]string, error) {
			time.Sleep(1900 * time.Millisecond)
			return map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{headRoot: envelope}, map[common.Hash]string{headRoot: "envelope-peer"}, nil
		}, headRoot, 2*time.Second, true, false, selectedHeadEnvelopeRequestHooks{
			ban:  func(ctx context.Context, _ string) { banned, banCtxErr = true, ctx.Err() },
			done: func() { close(requestDone) },
		})
		<-requestDone

		require.True(t, banned)
		require.NoError(t, banCtxErr)
	})
}

type parentEnvelopeBatch struct {
	cfg        *Cfg
	graph      *chainTipBatchForkGraph
	parentRoot common.Hash
	children   []*cltypes.SignedBeaconBlock
	valid      *cltypes.SignedExecutionPayloadEnvelope
	sentinel   *chainTipBatchEnvelopeSentinel
}

func newParentEnvelopeBatch(t *testing.T, serve func(*parentEnvelopeBatch) [][]byte) *parentEnvelopeBatch {
	t.Helper()
	cfg, graph, parentRoot, fullChild, emptyChild, _ := newChainTipBatchFixture(t, execution_client.PayloadStatusNone)
	b := &parentEnvelopeBatch{cfg: cfg, graph: graph, parentRoot: parentRoot, children: []*cltypes.SignedBeaconBlock{fullChild, emptyChild}, valid: graph.envelopes[parentRoot]}
	delete(graph.envelopes, parentRoot)
	peerRPC, sentinel := newChainTipBatchEnvelopeRPC(t, cfg.beaconCfg, b.valid)
	sentinel.responses = serve(b)
	cfg.rpc = peerRPC
	b.sentinel = sentinel
	return b
}

func (b *parentEnvelopeBatch) run(t *testing.T, children ...*cltypes.SignedBeaconBlock) {
	t.Helper()
	fetchCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	processChainTipBatch(t.Context(), fetchCtx, b.cfg, Args{targetSlot: b.children[0].Block.Slot + 1}, children, make(map[common.Hash]struct{}), make(map[common.Hash]error))
}

func TestChainTipBatchBansPeerServingBadParentEnvelopeSignature(t *testing.T) {
	for _, kind := range []badSignatureKind{malformedSignature, wrongKeySignature} {
		t.Run(string(kind), func(t *testing.T) {
			b := newParentEnvelopeBatch(t, func(b *parentEnvelopeBatch) [][]byte {
				return [][]byte{encodeEnvelopeResponse(t, b.cfg.beaconCfg, withBadSignature(t, b.cfg.beaconCfg, b.graph, b.valid, kind))}
			})
			b.run(t, b.children[0])
			require.Equal(t, []string{"envelope-peer"}, b.sentinel.banCalls())
		})
	}

	t.Run("late ban uses live context", func(t *testing.T) {
		b := newParentEnvelopeBatch(t, func(b *parentEnvelopeBatch) [][]byte {
			return [][]byte{encodeEnvelopeResponse(t, b.cfg.beaconCfg, withBadSignature(t, b.cfg.beaconCfg, b.graph, b.valid, wrongKeySignature))}
		})
		importCtx, cancel := context.WithCancel(t.Context())
		b.sentinel.onRequest = func(context.Context) error { cancel(); return nil }
		fetchCtx, cancelFetch := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancelFetch()
		processChainTipBatch(importCtx, fetchCtx, b.cfg, Args{targetSlot: b.children[0].Block.Slot + 1}, b.children[:1], make(map[common.Hash]struct{}), make(map[common.Hash]error))
		require.Equal(t, []string{"envelope-peer"}, b.sentinel.banCalls())
		require.Equal(t, []error{nil}, b.sentinel.banCtxErrs)
	})

	t.Run("stored envelope", func(t *testing.T) {
		b := newParentEnvelopeBatch(t, func(b *parentEnvelopeBatch) [][]byte {
			b.graph.envelopes[b.parentRoot] = withBadSignature(t, b.cfg.beaconCfg, b.graph, b.valid, wrongKeySignature)
			return [][]byte{encodeEnvelopeResponse(t, b.cfg.beaconCfg, b.valid)}
		})
		b.run(t, b.children[0])
		require.Empty(t, b.sentinel.banCalls())
	})

	for _, tc := range []struct {
		name  string
		setup func(*chainTipBatchForkGraph)
	}{
		{name: "replay failure", setup: func(g *chainTipBatchForkGraph) { g.replayErr = errors.New("replay failed") }},
		{name: "state unavailable", setup: func(g *chainTipBatchForkGraph) { g.replayNil = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newParentEnvelopeBatch(t, func(b *parentEnvelopeBatch) [][]byte {
				return [][]byte{encodeEnvelopeResponse(t, b.cfg.beaconCfg, b.valid)}
			})
			tc.setup(b.graph)
			b.run(t, b.children[0])
			require.Empty(t, b.sentinel.banCalls())
			require.GreaterOrEqual(t, b.graph.replayCount(b.parentRoot), 1)
		})
	}

	t.Run("shared parent", func(t *testing.T) {
		b := newParentEnvelopeBatch(t, func(b *parentEnvelopeBatch) [][]byte {
			return [][]byte{encodeEnvelopeResponse(t, b.cfg.beaconCfg, withBadSignature(t, b.cfg.beaconCfg, b.graph, b.valid, wrongKeySignature))}
		})
		b.run(t, b.children...)
		require.Equal(t, []string{"envelope-peer"}, b.sentinel.banCalls())
	})

	t.Run("rejected duplicate then bad signature", func(t *testing.T) {
		b := newParentEnvelopeBatch(t, func(b *parentEnvelopeBatch) [][]byte {
			mismatched := mismatchedEnvelope(t, b.cfg.beaconCfg, b.valid)
			return [][]byte{
				encodeEnvelopeResponse(t, b.cfg.beaconCfg, mismatched),
				encodeEnvelopeResponse(t, b.cfg.beaconCfg, withBadSignature(t, b.cfg.beaconCfg, b.graph, b.valid, wrongKeySignature)),
			}
		})
		b.run(t, b.children...)
		require.Equal(t, []string{"envelope-peer"}, b.sentinel.banCalls())
	})
}

type fetchAndApplyFixture struct {
	cfg      *Cfg
	graph    *chainTipBatchForkGraph
	roots    [][32]byte
	valid    map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope
	sentinel *chainTipBatchEnvelopeSentinel
}

// newFetchAndApplyFixture returns the head block and extra blocks that share its bid, each with an envelope in valid.
func newFetchAndApplyFixture(t *testing.T, extraBlocks int) *fetchAndApplyFixture {
	t.Helper()
	cfg, graph, headRoot, _, _, _ := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
	headBlock := graph.parents[headRoot]
	headEnvelope := graph.envelopes[headRoot]
	delete(graph.parents, headRoot)
	graph.insertOnAdd = true
	require.NoError(t, cfg.forkChoice.OnBlock(t.Context(), headBlock, false, false, false))
	delete(graph.envelopes, headRoot)
	f := &fetchAndApplyFixture{cfg: cfg, graph: graph, roots: [][32]byte{headRoot}, valid: map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{headRoot: headEnvelope}}
	for i := range extraBlocks {
		encodedBlock, err := headBlock.EncodeSSZ(nil)
		require.NoError(t, err)
		block := cltypes.NewSignedBeaconBlock(cfg.beaconCfg, clparams.GloasVersion)
		require.NoError(t, block.DecodeSSZ(encodedBlock, int(clparams.GloasVersion)))
		block.Block.ProposerIndex = uint64(i + 1)
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		graph.parents[root] = block
		envelope := withBadSignature(t, cfg.beaconCfg, graph, headEnvelope, "")
		envelope.Message.BeaconBlockRoot = root
		f.roots = append(f.roots, root)
		f.valid[root] = envelope
	}
	return f
}

func (f *fetchAndApplyFixture) serve(t *testing.T, responses ...[]*cltypes.SignedExecutionPayloadEnvelope) {
	t.Helper()
	peerRPC, sentinel := newChainTipBatchEnvelopeRPC(t, f.cfg.beaconCfg, f.valid[common.Hash(f.roots[0])])
	for _, envelopes := range responses {
		sentinel.responses = append(sentinel.responses, encodeEnvelopeResponse(t, f.cfg.beaconCfg, envelopes...))
	}
	f.cfg.rpc = peerRPC
	f.sentinel = sentinel
}

func (f *fetchAndApplyFixture) run(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	fetchAndApplyEnvelopes(ctx, ctx, f.cfg, f.roots)
}

func TestFetchAndApplyEnvelopesBansBadSignaturePeer(t *testing.T) {
	t.Run("bad signature", func(t *testing.T) {
		f := newFetchAndApplyFixture(t, 0)
		root := common.Hash(f.roots[0])
		f.serve(t, []*cltypes.SignedExecutionPayloadEnvelope{withBadSignature(t, f.cfg.beaconCfg, f.graph, f.valid[root], wrongKeySignature)})
		f.run(t)
		require.Equal(t, []string{"envelope-peer"}, f.sentinel.banCalls())
	})

	t.Run("late ban uses live context", func(t *testing.T) {
		f := newFetchAndApplyFixture(t, 0)
		root := common.Hash(f.roots[0])
		f.serve(t, []*cltypes.SignedExecutionPayloadEnvelope{withBadSignature(t, f.cfg.beaconCfg, f.graph, f.valid[root], wrongKeySignature)})
		ctx, cancel := context.WithCancel(t.Context())
		f.sentinel.onRequest = func(context.Context) error { cancel(); return nil }
		fetchAndApplyEnvelopes(ctx, ctx, f.cfg, f.roots)
		require.Equal(t, []string{"envelope-peer"}, f.sentinel.banCalls())
		require.Equal(t, []error{nil}, f.sentinel.banCtxErrs)
	})

	for _, tc := range []struct {
		name  string
		setup func(*chainTipBatchForkGraph)
	}{
		{name: "replay failure", setup: func(g *chainTipBatchForkGraph) { g.replayErr = errors.New("replay failed") }},
		{name: "state unavailable", setup: func(g *chainTipBatchForkGraph) { g.replayNil = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFetchAndApplyFixture(t, 0)
			root := common.Hash(f.roots[0])
			f.serve(t, []*cltypes.SignedExecutionPayloadEnvelope{f.valid[root]})
			tc.setup(f.graph)
			f.run(t)
			require.Empty(t, f.sentinel.banCalls())
			require.GreaterOrEqual(t, f.graph.replayCount(root), 1)
		})
	}

	t.Run("multiple roots", func(t *testing.T) {
		f := newFetchAndApplyFixture(t, 2)
		var bad []*cltypes.SignedExecutionPayloadEnvelope
		for _, root := range f.roots {
			bad = append(bad, withBadSignature(t, f.cfg.beaconCfg, f.graph, f.valid[common.Hash(root)], wrongKeySignature))
		}
		f.serve(t, bad)
		f.run(t)
		require.Equal(t, []string{"envelope-peer"}, f.sentinel.banCalls())
	})

	t.Run("rejected duplicate then bad signature", func(t *testing.T) {
		f := newFetchAndApplyFixture(t, 1)
		rootA, rootB := common.Hash(f.roots[0]), common.Hash(f.roots[1])
		f.serve(t,
			[]*cltypes.SignedExecutionPayloadEnvelope{mismatchedEnvelope(t, f.cfg.beaconCfg, f.valid[rootA]), withBadSignature(t, f.cfg.beaconCfg, f.graph, f.valid[rootB], wrongKeySignature)},
			[]*cltypes.SignedExecutionPayloadEnvelope{withBadSignature(t, f.cfg.beaconCfg, f.graph, f.valid[rootA], wrongKeySignature)},
		)
		f.run(t)
		require.Equal(t, []string{"envelope-peer"}, f.sentinel.banCalls())
	})
}

func TestProcessDownloadedBlockBatchesNamesEnvelopeWithBadSignature(t *testing.T) {
	for _, tc := range []struct {
		name          string
		bad           badSignatureKind
		engineStatus  execution_client.PayloadStatus
		replayErr     error
		replayNil     bool
		wantNamed     bool
		wantReplayHit bool
	}{
		{name: "malformed signature", bad: malformedSignature, wantNamed: true},
		{name: "wrong key signature", bad: wrongKeySignature, wantNamed: true},
		{name: "EL invalid", engineStatus: execution_client.PayloadStatusInvalidated},
		{name: "replay failure", replayErr: errors.New("replay failed"), wantReplayHit: true},
		{name: "state unavailable", replayNil: true, wantReplayHit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status := tc.engineStatus
			if status == execution_client.PayloadStatusNone {
				status = execution_client.PayloadStatusValidated
			}
			cfg, graph, parentRoot, _, _, engine := newChainTipBatchFixtureWithRecordedStatus(t, status, false)
			engine.supportInsertion = true
			cfg.blockCollector = &gloasCollectorTest{}
			parent := graph.parents[parentRoot]
			envelope := graph.envelopes[parentRoot]
			delete(graph.parents, parentRoot)
			delete(graph.envelopes, parentRoot)
			graph.insertOnAdd = true
			if tc.bad != "" {
				envelope = withBadSignature(t, cfg.beaconCfg, graph, envelope, tc.bad)
			}
			graph.replayErr, graph.replayNil = tc.replayErr, tc.replayNil

			_, _, err := processDownloadedBlockBatches(t.Context(), t.Context(), log.Root(), cfg, parent.Block.Slot-1, false,
				[]*cltypes.SignedBeaconBlock{parent}, map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope{parentRoot: envelope})

			require.Error(t, err)
			require.ErrorIs(t, err, network.ErrUnattributableProcess)
			var invalid *network.InvalidEnvelopeError
			if tc.wantNamed {
				require.ErrorAs(t, err, &invalid)
				require.Equal(t, parentRoot, invalid.Root)
				require.ErrorIs(t, err, eth2.ErrInvalidEnvelopeSignature)
			} else {
				require.NotErrorAs(t, err, &invalid)
			}
			if tc.wantReplayHit {
				require.GreaterOrEqual(t, graph.replayCount(parentRoot), 1)
			}
		})
	}
}

func TestChainTipSyncSelectedHeadBansPeerServingBadSignatureOnce(t *testing.T) {
	for _, tc := range []struct {
		name      string
		duplicate bool
	}{
		{name: "bad signature"},
		{name: "rejected duplicate then bad signature", duplicate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFetchAndApplyFixture(t, 0)
				headRoot := common.Hash(f.roots[0])
				headBlock := f.graph.parents[headRoot]
				responses := [][]*cltypes.SignedExecutionPayloadEnvelope{
					{withBadSignature(t, f.cfg.beaconCfg, f.graph, f.valid[headRoot], wrongKeySignature)},
				}
				if tc.duplicate {
					responses = append([][]*cltypes.SignedExecutionPayloadEnvelope{{mismatchedEnvelope(t, f.cfg.beaconCfg, f.valid[headRoot])}}, responses...)
				}
				f.serve(t, responses...)
				ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
				defer cancel()

				_ = chainTipSync(ctx, log.Root(), f.cfg, Args{seenSlot: headBlock.Block.Slot, targetSlot: headBlock.Block.Slot})
				synctest.Wait()

				require.Equal(t, []string{"envelope-peer"}, f.sentinel.banCalls())
			})
		})
	}
}

func TestChainTipBatchBansPeerServingBadSignatureForCheckedChild(t *testing.T) {
	for _, tc := range []struct {
		name      string
		duplicate bool
	}{
		{name: "bad signature"},
		{name: "rejected duplicate then bad signature", duplicate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newEnvelopeGateFixture(t, true)
			f.sign(t, f.full)
			bad := withBadSignature(t, f.cfg.beaconCfg, f.graph, f.envelope, wrongKeySignature)
			responses := [][]byte{encodeEnvelopeResponse(t, f.cfg.beaconCfg, bad)}
			if tc.duplicate {
				responses = append([][]byte{encodeEnvelopeResponse(t, f.cfg.beaconCfg, mismatchedEnvelope(t, f.cfg.beaconCfg, f.envelope))}, responses...)
			}
			f.sentinel.responses = responses

			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			processChainTipBatch(ctx, ctx, f.cfg, Args{targetSlot: f.full.Block.Slot + 1}, []*cltypes.SignedBeaconBlock{f.full}, make(map[common.Hash]struct{}), make(map[common.Hash]error))

			require.Equal(t, []string{"envelope-peer"}, f.sentinel.banCalls())
		})
	}
}
