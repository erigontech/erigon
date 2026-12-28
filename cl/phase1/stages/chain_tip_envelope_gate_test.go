package stages

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	leanpq "leanvm.org/go"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils"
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
	cfg, graph, parentRoot, full, empty, _ := newChainTipBatchFixtureWithRecordedStatus(t, execution_client.PayloadStatusValidated, false)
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
	require.Empty(t, f.sentinel.banned)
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

func TestChildProposerSignatureOfIzarBlock(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch, cfg.IzarForkEpoch = 0, 0, 0, 0, 0
	cfg.InitializeForkSchedule()

	key, err := leanpq.XmssSecretKeyFromSeedPruned([32]byte{1}, 0, 0)
	require.NoError(t, err)
	t.Cleanup(key.Close)
	xmssPubkey, err := key.PublicKey()
	require.NoError(t, err)
	var pubkey common.Bytes48
	copy(pubkey[8:], xmssPubkey[:])
	proposer := solid.NewValidatorPQ()
	proposer.SetPublicKey(pubkey)

	s := state.New(&cfg)
	s.SetVersion(clparams.IzarVersion)
	s.SetFork(&cltypes.Fork{CurrentVersion: utils.Uint32ToBytes4(uint32(cfg.IzarForkVersion))})
	require.NoError(t, s.AddValidator(proposer, cfg.MaxEffectiveBalance))
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.IzarVersion)
	block.Block.Slot = 1
	setProposerLookahead(s, block.Block.Slot, block.Block.ProposerIndex)
	domain, err := s.GetDomain(cfg.DomainBeaconProposer, 0)
	require.NoError(t, err)
	signingRoot, err := fork.ComputeSigningRoot(block.Block, domain)
	require.NoError(t, err)
	sig, err := key.Sign(pq.SigningMessage(signingRoot), 0)
	require.NoError(t, err)

	block.XMSSSignature = sig[:]
	ok, err := childProposerSignature(&cfg, s, block)()
	require.NoError(t, err)
	require.True(t, ok)

	block.XMSSSignature = bytes.Clone(sig[:])
	block.XMSSSignature[100] ^= 1
	ok, err = childProposerSignature(&cfg, s, block)()
	require.ErrorIs(t, err, errUnexpectedProposerSignature)
	require.True(t, ok)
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
	require.Empty(t, f.sentinel.banned)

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
	cfg.ethClock = clock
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
			require.NoError(t, ensureAnchorEnvelopeOnce(t.Context(), f.cfg, nil))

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

	err := ensureAnchorEnvelopeOnce(ctx, f.cfg, f.full)

	require.ErrorIs(t, err, errUnexpectedProposerSignature)
	require.Zero(t, f.sentinel.calls)
	require.Zero(t, hits.Load())

	f.cfg.caplinConfig.DisabledCheckpointSync = true
	require.NoError(t, ensureAnchorEnvelopeOnce(ctx, f.cfg, nil))
	require.Equal(t, 1, f.sentinel.calls)
}

func TestEnsureAnchorEnvelopeFetchesForUncheckedChild(t *testing.T) {
	f, _, _ := newAnchorGateFixture(t)
	f.full.Block.Slot += 2 * f.cfg.beaconCfg.SlotsPerEpoch
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	err := ensureAnchorEnvelopeOnce(ctx, f.cfg, f.full)

	require.NotErrorIs(t, err, errUnexpectedProposerSignature)
	require.Equal(t, 1, f.sentinel.calls)
}

func TestForwardSyncDoesNotFetchOrBanForUnsignedChildOfAnchor(t *testing.T) {
	f, store, _ := newAnchorGateFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	anchorSlot := store.AnchorSlot()

	frontier, err := processDownloadedBlockBatches(ctx, log.Root(), f.cfg, anchorSlot, false, []*cltypes.SignedBeaconBlock{f.full}, nil)

	require.NoError(t, err)
	require.Equal(t, anchorSlot, frontier)
	require.Zero(t, f.sentinel.calls)
	require.Empty(t, f.sentinel.banned)
}

func TestChainTipBatchRejectsUnsignedChildOfUnresolvedAnchor(t *testing.T) {
	f, _, _ := newAnchorGateFixture(t)

	_, rejected := f.run(t, 2*time.Second, f.full)

	require.Zero(t, f.sentinel.calls)
	require.ErrorIs(t, rejected[rootOf(t, f.full)], errUnexpectedProposerSignature)
}

func TestChainTipBatchRequestsUncheckedRootWhenCheckedChunkStalls(t *testing.T) {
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
}

func TestForgedCopyDoesNotBlockAncestorLookup(t *testing.T) {
	f := newEnvelopeGateFixture(t, true)
	forged := f.full
	_, rejected := f.run(t, 5*time.Second, forged)
	require.ErrorIs(t, rejected[rootOf(t, forged)], errUnexpectedProposerSignature)

	grandchild := f.childOf(forged, forged.Block.Slot+1, false)
	require.Same(t, grandchild, firstBlockWithMissingParent(f.cfg, []*cltypes.SignedBeaconBlock{grandchild}, rejected))
}
