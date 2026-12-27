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

package forkchoice

import (
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	leanpq "leanvm.org/go"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/crypto/pq"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
)

type orbitTestForkGraph struct {
	fork_graph.ForkGraph
	anchorRoot common.Hash
	anchorSlot uint64
	headers    map[common.Hash]*cltypes.BeaconBlockHeader
	blocks     map[common.Hash]*cltypes.SignedBeaconBlock
	states     map[common.Hash]*state.CachingBeaconState
	invalid    map[common.Hash]bool
	envelopes  map[common.Hash]bool
	justified  map[common.Hash]solid.Checkpoint
}

func (g *orbitTestForkGraph) AnchorRoot() common.Hash { return g.anchorRoot }
func (g *orbitTestForkGraph) AnchorSlot() uint64      { return g.anchorSlot }

func (g *orbitTestForkGraph) GetHeader(root common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	h, ok := g.headers[root]
	return h, ok
}

func (g *orbitTestForkGraph) GetBlock(root common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	b, ok := g.blocks[root]
	return b, ok
}

func (g *orbitTestForkGraph) CurrentStateLocked(root common.Hash) *state.CachingBeaconState {
	return g.states[root]
}

func (g *orbitTestForkGraph) ReplayState(root common.Hash) (*state.CachingBeaconState, error) {
	s, ok := g.states[root]
	if !ok {
		return nil, nil
	}
	return s.Copy()
}

func (g *orbitTestForkGraph) IsBlockInvalid(root common.Hash) bool  { return g.invalid[root] }
func (g *orbitTestForkGraph) IsEnvelopeRejected(common.Hash) bool   { return false }
func (g *orbitTestForkGraph) IsPayloadUnavailable(common.Hash) bool { return false }
func (g *orbitTestForkGraph) HasEnvelope(root common.Hash) bool     { return g.envelopes[root] }

func (g *orbitTestForkGraph) GetCurrentJustifiedCheckpoint(root common.Hash) (solid.Checkpoint, bool) {
	cp, ok := g.justified[root]
	return cp, ok
}

func newOrbitIzarConfig(izarEpoch uint64) *clparams.BeaconChainConfig {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch, cfg.HezeForkEpoch = 0, 0, 0, 0
	cfg.IzarForkEpoch = izarEpoch
	cfg.InitializeForkSchedule()
	return &cfg
}

func newOrbitTestKey(t *testing.T, seed byte) (*leanpq.XmssSecretKey, common.Bytes48) {
	t.Helper()
	key, err := leanpq.XmssSecretKeyFromSeedPruned([32]byte{seed}, 0, 0)
	require.NoError(t, err)
	t.Cleanup(key.Close)
	pubkey, err := key.PublicKey()
	require.NoError(t, err)
	var padded common.Bytes48
	copy(padded[8:], pubkey[:])
	return key, padded
}

func newOrbitIzarState(t *testing.T, cfg *clparams.BeaconChainConfig, epoch uint64, ebs []uint64, core, orbit []uint64) *state.CachingBeaconState {
	t.Helper()
	s := state.New(cfg)
	s.SetVersion(clparams.IzarVersion)
	require.NoError(t, s.SetSlot(epoch*cfg.SlotsPerEpoch))
	for i, eb := range ebs {
		v := solid.NewValidatorPQ()
		v.SetPublicKey(common.Bytes48{47: byte(i + 1)})
		v.SetEffectiveBalance(eb)
		v.SetActivationEpoch(0)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, s.AddValidator(v, eb))
	}
	limit := int(cfg.AttestingSetLimit)
	sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), limit)
	for _, ep := range []uint64{epoch, epoch + 1} {
		sets.Set(int(ep%cfg.AttestingSetEpochs), solid.NewAttestingSet(
			ep,
			solid.NewAttestingSetIndices(limit, core...),
			solid.NewAttestingSetIndices(limit, orbit...),
			uint64(len(orbit)),
		))
	}
	s.SetAttestingSets(sets)
	return s
}

func TestOrbitCoreOnlyForkChoiceWeights(t *testing.T) {
	cfg := newOrbitIzarConfig(0)
	// Validators 0, 1 are core (32 ETH + 64 ETH = 96 ETH).
	// Validator 2 is orbit (2048 ETH).
	// Validator 3 is active but not in core or orbit (4096 ETH).
	ebs := []uint64{32e9, 64e9, 2048e9, 4096e9}
	s := newOrbitIzarState(t, cfg, 1, ebs, []uint64{0, 1}, []uint64{2})
	require.NoError(t, s.SetValidatorSlashed(1, true))

	anchorRoot := common.Hash{0x01}
	forkA := common.Hash{0x0a}
	forkB := common.Hash{0x0b}
	cp := solid.Checkpoint{Epoch: 1, Root: anchorRoot}

	blockAnchor := cltypes.NewSignedBeaconBlock(cfg, clparams.IzarVersion)
	blockAnchor.Block.Slot = cfg.SlotsPerEpoch
	blockAnchor.Block.Body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{
		Message: &cltypes.ExecutionPayloadBid{BlockHash: common.Hash{0x11}},
	}
	blockA := cltypes.NewSignedBeaconBlock(cfg, clparams.IzarVersion)
	blockA.Block.Slot = cfg.SlotsPerEpoch + 1
	blockA.Block.ParentRoot = anchorRoot
	blockA.Block.Body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{
		Message: &cltypes.ExecutionPayloadBid{ParentBlockHash: common.Hash{0x22}, BlockHash: common.Hash{0x2a}},
	}
	blockB := cltypes.NewSignedBeaconBlock(cfg, clparams.IzarVersion)
	blockB.Block.Slot = cfg.SlotsPerEpoch + 1
	blockB.Block.ParentRoot = anchorRoot
	blockB.Block.Body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{
		Message: &cltypes.ExecutionPayloadBid{ParentBlockHash: common.Hash{0x22}, BlockHash: common.Hash{0x2b}},
	}

	graph := &orbitTestForkGraph{
		anchorRoot: anchorRoot,
		anchorSlot: blockAnchor.Block.Slot,
		headers: map[common.Hash]*cltypes.BeaconBlockHeader{
			anchorRoot: {Slot: blockAnchor.Block.Slot},
			forkA:      {Slot: blockA.Block.Slot, ParentRoot: anchorRoot},
			forkB:      {Slot: blockB.Block.Slot, ParentRoot: anchorRoot},
		},
		blocks: map[common.Hash]*cltypes.SignedBeaconBlock{
			anchorRoot: blockAnchor,
			forkA:      blockA,
			forkB:      blockB,
		},
		states: map[common.Hash]*state.CachingBeaconState{
			anchorRoot: s,
		},
		justified: map[common.Hash]solid.Checkpoint{
			anchorRoot: cp,
			forkA:      cp,
			forkB:      cp,
		},
	}

	store := &ForkChoiceStore{
		beaconCfg:          cfg,
		forkGraph:          graph,
		publicKeysRegistry: public_keys_registry.NewInMemoryPublicKeysRegistry(),
		latestMessages:     newLatestMessagesStore(len(ebs)),
	}
	store.childrens.Store(anchorRoot, childrens{childrenHashes: []common.Hash{forkA, forkB}, parentSlot: blockAnchor.Block.Slot})
	store.justifiedCheckpoint.Store(cp)
	store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 0})
	store.unrealizedJustifications.Store(anchorRoot, cp)
	store.unrealizedJustifications.Store(forkA, cp)
	store.unrealizedJustifications.Store(forkB, cp)
	store.proposerBoostRoot.Store(common.Hash{})
	store.gloasWeightTree = newGloasWeightTree(store)
	store.timeMs.Store((blockA.Block.Slot + 1) * cfg.SecondsPerSlot * 1000)
	store.slotStartsRunThrough = blockA.Block.Slot + 1

	cs, err := store.getCheckpointState(cp)
	require.NoError(t, err)
	require.NotNil(t, cs.forkChoiceVoters)
	require.True(t, cs.isForkChoiceVoter(0))
	require.True(t, cs.isForkChoiceVoter(1))
	require.False(t, cs.isForkChoiceVoter(2), "orbit validator must not vote in fork choice")
	require.False(t, cs.isForkChoiceVoter(3), "unselected validator must not vote in fork choice")
	require.True(t, readFromBitset(cs.actives, 2), "orbit validator must remain in checkpoint committees")
	require.False(t, readFromBitset(cs.actives, 3), "unselected validator must not be in checkpoint committees")
	require.Equal(t, uint64(32e9), cs.unslashedActiveBalance, "proposer boost balance must count unslashed core only")
	require.ElementsMatch(t, []uint32{0, 1, 2}, cs.shuffledSet)

	// Orbit validator votes for forkA (huge balance 2048 ETH). Tie goes to higher root forkB.
	store.setLatestMessage(2, LatestMessage{Slot: blockA.Block.Slot, Root: forkA})
	head, _, err := store.computeHeadGloas(cp, cs, blockA.Block.Slot+1)
	require.NoError(t, err)
	require.Equal(t, forkB, head.Root, "orbit vote must not swing head to forkA")

	// Core validator 0 votes for forkA (32 ETH). Must swing head to forkA.
	store.setLatestMessage(0, LatestMessage{Slot: blockA.Block.Slot, Root: forkA})
	head, _, err = store.computeHeadGloas(cp, cs, blockA.Block.Slot+1)
	require.NoError(t, err)
	require.Equal(t, forkA, head.Root, "core vote must swing head to forkA")

	// Equivocating orbit validator must not add weight in isHeadWeakWith.
	store.setUnequivocating(2)
	store.setLatestMessage(0, LatestMessage{})
	zeroWeight := func(common.Hash) uint64 { return 0 }
	store.boostParentRoot, store.boostParentCommittee = forkA, []uint32{2}
	require.True(t, store.isHeadWeakWith(forkA, cs, zeroWeight), "equivocating orbit validator must not count in is_head_weak")
}

func TestHasPayloadVoteMarginAndShouldExtendPayloadIzar(t *testing.T) {
	cfg := newOrbitIzarConfig(0)
	makeVotes := func(trueVotes, falseVotes int) []int8 {
		votes := make([]int8, cfg.PtcSizeIzar)
		for i := range trueVotes {
			votes[i] = 1
		}
		for i := range falseVotes {
			votes[trueVotes+i] = -1
		}
		return votes
	}

	root := common.Hash{0xaa}
	boostRoot := common.Hash{0xbb}
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.IzarVersion)
	block.Block.Slot = 1
	block.Block.Body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{
		Message: &cltypes.ExecutionPayloadBid{BlockHash: common.Hash{0x01}},
	}
	boostBlock := cltypes.NewSignedBeaconBlock(cfg, clparams.IzarVersion)
	boostBlock.Block.Slot = 2
	boostBlock.Block.ParentRoot = root
	boostBlock.Block.Body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{
		Message: &cltypes.ExecutionPayloadBid{ParentBlockHash: common.Hash{0x02}},
	}

	f := newPtcVoteTestStore(root)
	f.beaconCfg = cfg
	f.forkGraph = ptcVoteForkGraph{
		envelopes:        map[common.Hash]bool{root: true},
		acceptedPayloads: map[common.Hash]bool{root: true},
		blocks: map[common.Hash]*cltypes.SignedBeaconBlock{
			root:      block,
			boostRoot: boostBlock,
		},
	}
	f.proposerBoostRoot.Store(boostRoot)

	// For PTC_SIZE_IZAR=32, PROPOSER_SCORE_BOOST=40:
	// margin threshold = 32 * 40 // 100 = 12, majority threshold = 32 // 2 = 16.
	for _, tc := range []struct {
		name       string
		trueVotes  int
		falseVotes int
		want       bool
	}{
		{name: "17 true 4 false score 13 passes", trueVotes: 17, falseVotes: 4, want: true},
		{name: "17 true 5 false score 12 fails", trueVotes: 17, falseVotes: 5, want: false},
		{name: "22 true 10 false score 12 fails", trueVotes: 22, falseVotes: 10, want: false},
		{name: "23 true 9 false score 14 passes", trueVotes: 23, falseVotes: 9, want: true},
		{name: "17 true 15 false score 2 fails", trueVotes: 17, falseVotes: 15, want: false},
		{name: "16 true 0 false fails majority", trueVotes: 16, falseVotes: 0, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.payloadTimelinessVote.Store(root, makeVotes(tc.trueVotes, tc.falseVotes))
			f.payloadDataAvailabilityVote.Store(root, makeVotes(32, 0))
			require.Equal(t, tc.want, f.ShouldExtendPayload(root), "timeliness")

			f.payloadTimelinessVote.Store(root, makeVotes(32, 0))
			f.payloadDataAvailabilityVote.Store(root, makeVotes(tc.trueVotes, tc.falseVotes))
			require.Equal(t, tc.want, f.ShouldExtendPayload(root), "data availability")
		})
	}

	// Pre-Izar (Gloas) keeps majority-only without margin check.
	gloasCfg := clparams.MainnetBeaconConfig
	gloasCfg.AltairForkEpoch, gloasCfg.BellatrixForkEpoch, gloasCfg.CapellaForkEpoch, gloasCfg.DenebForkEpoch = 0, 0, 0, 0
	gloasCfg.ElectraForkEpoch, gloasCfg.FuluForkEpoch, gloasCfg.GloasForkEpoch = 0, 0, 0
	gloasCfg.HezeForkEpoch, gloasCfg.IzarForkEpoch = math.MaxUint64, math.MaxUint64
	gloasCfg.InitializeForkSchedule()
	f.beaconCfg = &gloasCfg
	gloasVotes := make([]int8, gloasCfg.PtcSize)
	for i := range 257 {
		gloasVotes[i] = 1
	}
	for i := range 255 {
		gloasVotes[257+i] = -1
	}
	f.payloadTimelinessVote.Store(root, gloasVotes)
	f.payloadDataAvailabilityVote.Store(root, gloasVotes)
	require.True(t, f.ShouldExtendPayload(root), "gloas must not require margin")
}

func TestFastConfirmationOrbitCoreWeightsAndAncestorCommittees(t *testing.T) {
	// Full-epoch shortcut is disabled for Izar.
	b := &fcrBalances{balances: []uint64{100, 200, 400}, active: []bool{true, true, true}, slashed: make([]bool, 3), total: 700}
	v := &fcrView{izar: true, slotsPerEpoch: 4, balanceIncrement: 1, committees: map[uint64][]uint32{0: {0}, 1: {1}, 2: {}, 3: {}}, votes: make([]fcrVote, 3)}
	require.EqualValues(t, 300, v.committeeWeight(b, 0, 3), "izar must not use full-epoch shortcut")
	v.izar = false
	require.EqualValues(t, 700, v.committeeWeight(b, 0, 3), "pre-izar keeps full-epoch shortcut")

	// loadFastConfirmationStates uses GetTotalCoreBalance, core-only active mask, and ancestor committees.
	cfg := newOrbitIzarConfig(0)
	cfg.SlotsPerEpoch = 4
	ebs := []uint64{32e9, 64e9, 2048e9}
	headState := newOrbitIzarState(t, cfg, 1, ebs, []uint64{0, 1}, []uint64{2})
	// Epoch 0 ancestor has only validator 0 in core, distinct from headState's core.
	epoch0State := newOrbitIzarState(t, cfg, 0, ebs, []uint64{0}, []uint64{1})
	epoch0Root := common.Hash{0x10}
	headRoot := common.Hash{0x20}
	cp := solid.Checkpoint{Epoch: 1, Root: headRoot}

	graph := &orbitTestForkGraph{
		anchorRoot: epoch0Root,
		anchorSlot: 0,
		headers: map[common.Hash]*cltypes.BeaconBlockHeader{
			epoch0Root: {Slot: 0},
			headRoot:   {Slot: 4, ParentRoot: epoch0Root},
		},
		blocks: map[common.Hash]*cltypes.SignedBeaconBlock{
			epoch0Root: cltypes.NewSignedBeaconBlock(cfg, clparams.IzarVersion),
			headRoot:   cltypes.NewSignedBeaconBlock(cfg, clparams.IzarVersion),
		},
		states: map[common.Hash]*state.CachingBeaconState{
			epoch0Root: epoch0State,
			headRoot:   headState,
		},
	}
	graph.blocks[headRoot].Block.Slot = 4
	graph.blocks[headRoot].Block.ParentRoot = epoch0Root

	store := &ForkChoiceStore{
		beaconCfg:          cfg,
		forkGraph:          graph,
		publicKeysRegistry: public_keys_registry.NewInMemoryPublicKeysRegistry(),
		fastConfirmation: &fastConfirmationTracker{
			rule: &fastConfirmation{previousObserved: cp, currentObserved: cp},
		},
	}
	store.justifiedCheckpoint.Store(cp)
	store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 0})
	store.timeMs.Store(5 * cfg.SecondsPerSlot * 1000)
	store.slotStartsRunThrough = 5

	fcr := &fcrView{slot: 5, slotsPerEpoch: cfg.SlotsPerEpoch, balanceIncrement: cfg.EffectiveBalanceIncrement, head: headRoot, izar: true}
	require.NoError(t, store.loadFastConfirmationStates(fcr))
	require.Equal(t, uint64(96e9), fcr.headBalances.total)
	require.Equal(t, []bool{true, true, false}, fcr.headBalances.active)
	var epoch0Members []uint32
	for slot := range uint64(4) {
		epoch0Members = append(epoch0Members, fcr.committees[slot]...)
	}
	require.ElementsMatch(t, []uint32{0, 1}, epoch0Members, "epoch 0 committee must come from ancestor state")
}

func TestGetCheckpointStateUpgradesPreIzarCheckpoint(t *testing.T) {
	cfg := newOrbitIzarConfig(1)
	cfg.SlotsPerEpoch = 4
	preState := state.New(cfg)
	preState.SetVersion(clparams.HezeVersion)
	require.NoError(t, preState.SetSlot(0))
	registrations := solid.NewValidatorPQRegistrationList(cfg.ValidatorRegistryLimit)
	for i := range 4 {
		v := solid.NewValidator()
		v.SetPublicKey(common.Bytes48{47: byte(i + 1)})
		v.SetEffectiveBalance(32e9)
		v.SetActivationEpoch(0)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, preState.AddValidator(v, 32e9))
		registrations.Append(&solid.ValidatorPQRegistration{
			ValidatorIndex: uint64(i),
			TargetIndex:    uint64(i),
			SweepThreshold: 8192,
		})
	}
	preState.SetValidatorPQRegistrations(registrations)
	prevPart := solid.NewParticipationBitList(4, int(cfg.ValidatorRegistryLimit))
	currPart := solid.NewParticipationBitList(4, int(cfg.ValidatorRegistryLimit))
	preState.SetPreviousEpochParticipation(prevPart)
	preState.SetCurrentEpochParticipation(currPart)
	preState.SetInactivityScores([]uint64{0, 0, 0, 0})
	preState.SetProposerLookahead(solid.NewUint64VectorSSZ(int((cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch)))
	require.NoError(t, preState.InitializePtcWindow())
	root := common.Hash{0x44}
	graph := &orbitTestForkGraph{
		headers: map[common.Hash]*cltypes.BeaconBlockHeader{root: {Slot: 0}},
		states:  map[common.Hash]*state.CachingBeaconState{root: preState},
	}
	store := &ForkChoiceStore{
		beaconCfg:          cfg,
		forkGraph:          graph,
		publicKeysRegistry: public_keys_registry.NewInMemoryPublicKeysRegistry(),
	}
	store.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: 0, Root: root})
	store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 0, Root: root})

	// Before Izar, checkpoint stays pre-Izar.
	store.timeMs.Store(1 * cfg.SecondsPerSlot * 1000)
	csPre, err := store.getCheckpointState(solid.Checkpoint{Epoch: 0, Root: root})
	require.NoError(t, err)
	require.Nil(t, csPre.forkChoiceVoters)
	require.Equal(t, uint64(0), csPre.epoch)

	// At Izar, pre-Izar checkpoint advances to IzarForkEpoch and caches there.
	store.timeMs.Store(cfg.SlotsPerEpoch * cfg.SecondsPerSlot * 1000)
	csIzar, err := store.getCheckpointState(solid.Checkpoint{Epoch: 0, Root: root})
	require.NoError(t, err)
	require.Equal(t, cfg.IzarForkEpoch, csIzar.epoch)
	require.NotNil(t, csIzar.forkChoiceVoters)
	cached, ok := store.checkpointStates.Load(solid.Checkpoint{Epoch: cfg.IzarForkEpoch, Root: root})
	require.True(t, ok)
	require.Equal(t, csIzar, cached.(*checkpointState))
}

func TestValidateOnAttestationRejectsPreIzarTargetAtIzar(t *testing.T) {
	cfg := newOrbitIzarConfig(2)
	cfg.SlotsPerEpoch = 4
	root0 := common.Hash{0x01}
	root2 := common.Hash{0x02}
	graph := &orbitTestForkGraph{
		headers: map[common.Hash]*cltypes.BeaconBlockHeader{
			root0: {Slot: 0},
			root2: {Slot: 8, ParentRoot: root0},
		},
		blocks: map[common.Hash]*cltypes.SignedBeaconBlock{
			root0: cltypes.NewSignedBeaconBlock(cfg, clparams.HezeVersion),
			root2: cltypes.NewSignedBeaconBlock(cfg, clparams.IzarVersion),
		},
	}
	store := &ForkChoiceStore{
		beaconCfg: cfg,
		forkGraph: graph,
	}
	att := &solid.Attestation{
		Data: &solid.AttestationData{
			Slot:            4,
			BeaconBlockRoot: root0,
			Target:          solid.Checkpoint{Epoch: 1, Root: root0},
		},
	}
	store.timeMs.Store(8 * cfg.SecondsPerSlot * 1000)
	require.Error(t, store.ValidateOnAttestation(att))

	store.timeMs.Store(4 * cfg.SecondsPerSlot * 1000)
	require.NoError(t, store.ValidateOnAttestation(att))
}

func newOrbitXMSSSlashing(t *testing.T, s *state.CachingBeaconState, index uint64, key *leanpq.XmssSecretKey, corrupt bool) *cltypes.AttesterSlashing {
	t.Helper()
	slashing := cltypes.NewAttesterSlashing(clparams.IzarVersion)
	for i, att := range []*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
		att.AttestingIndices.Append(index)
		att.Data.Target.Epoch = 1
		att.Data.BeaconBlockRoot = common.Hash{byte(i + 1)}
		domain, err := s.GetDomain(s.BeaconConfig().DomainBeaconAttester, 1)
		require.NoError(t, err)
		sr, err := fork.ComputeSigningRoot(att.Data, domain)
		require.NoError(t, err)
		rawSig, err := key.Sign(pq.SigningMessage(sr), 0)
		require.NoError(t, err)
		if corrupt && i == 1 {
			rawSig[100] ^= 1
		}
		var sig solid.XMSSSignature
		copy(sig[:], rawSig[:])
		att.XMSSSignatures.Append(&sig)
	}
	return slashing
}

func TestOnAttesterSlashingIzarVerifiesXMSSOnJustifiedCheckpoint(t *testing.T) {
	cfg := newOrbitIzarConfig(1)
	cfg.SlotsPerEpoch = 4
	key0, pub0 := newOrbitTestKey(t, 1)
	// Pre-Izar state at epoch 0 whose upgrade produces legacy key for validator 0.
	// Start from Izar checkpoint at epoch 1 where validator 0 has pub0, and a head state with a different key.
	justifiedState := newOrbitIzarState(t, cfg, 1, []uint64{32e9, 32e9}, []uint64{0, 1}, nil)
	v0, err := justifiedState.ValidatorForValidatorIndex(0)
	require.NoError(t, err)
	v0c := v0.Clone()
	v0c.SetPublicKey(pub0)
	justifiedState.SetValidatorAtIndex(0, v0c)

	headKey, headPub := newOrbitTestKey(t, 9)
	headState, err := justifiedState.Copy()
	require.NoError(t, err)
	vh := v0.Clone()
	vh.SetPublicKey(headPub)
	headState.SetValidatorAtIndex(0, vh)
	require.NoError(t, headState.AddValidator(v0.Clone(), 32e9))

	justifiedRoot := common.Hash{0x51}
	headRoot := common.Hash{0x52}
	graph := &orbitTestForkGraph{
		headers: map[common.Hash]*cltypes.BeaconBlockHeader{
			justifiedRoot: {Slot: 4},
			headRoot:      {Slot: 8, ParentRoot: justifiedRoot},
		},
		states: map[common.Hash]*state.CachingBeaconState{
			justifiedRoot: justifiedState,
			headRoot:      headState,
		},
	}
	sdm := synced_data.NewSyncedDataManager(cfg, true)
	require.NoError(t, sdm.OnHeadStateWithBlockRoot(headState, headRoot))

	newStore := func() *ForkChoiceStore {
		opPool := pool.NewOperationsPool(cfg)
		s := &ForkChoiceStore{
			beaconCfg:         cfg,
			forkGraph:         graph,
			operationsPool:    opPool,
			emitters:          beaconevents.NewEventEmitter(),
			syncedDataManager: sdm,
		}
		setTestWallClockMs(s, 8*cfg.SecondsPerSlot*1000)
		s.timeMs.Store(8 * cfg.SecondsPerSlot * 1000)
		s.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: 1, Root: justifiedRoot})
		return s
	}

	// Corrupt signature must be rejected.
	store := newStore()
	require.ErrorIs(t, store.OnBlockAttesterSlashing(newOrbitXMSSSlashing(t, justifiedState, 0, key0, true)), pq.ErrInvalidSignature)

	// Valid signature against justified checkpoint state must succeed even though head state has a different pubkey.
	store = newStore()
	require.NoError(t, store.OnBlockAttesterSlashing(newOrbitXMSSSlashing(t, justifiedState, 0, key0, false)))
	require.Len(t, store.operationsPool.AttesterSlashingsPool.Raw(), 1)

	store = newStore()
	require.ErrorIs(t, store.OnAttesterSlashing(newOrbitXMSSSlashing(t, justifiedState, 0, key0, false), false, false), pq.ErrInvalidSignature)

	store = newStore()
	require.NoError(t, store.OnAttesterSlashing(newOrbitXMSSSlashing(t, justifiedState, 0, key0, true), true, false), "signature checks are off")

	store = newStore()
	require.NoError(t, store.OnAttesterSlashing(newOrbitXMSSSlashing(t, justifiedState, 0, headKey, false), false, false))
	require.Len(t, store.operationsPool.AttesterSlashingsPool.Raw(), 1)
	require.False(t, store.isUnequivocating(0), "the signature is not valid in the justified checkpoint state")

	onlyInHead := newOrbitXMSSSlashing(t, justifiedState, 0, key0, false)
	for _, att := range []*cltypes.IndexedAttestation{onlyInHead.Attestation_1, onlyInHead.Attestation_2} {
		att.AttestingIndices.Set(0, 2)
	}
	store = newStore()
	require.NoError(t, store.OnAttesterSlashing(onlyInHead, true, false))
	require.False(t, store.isUnequivocating(2), "validator 2 is not in the justified checkpoint state")
}

func TestOnAttesterSlashingIzarTakesTheGossipVerdictFromTheHeadState(t *testing.T) {
	cfg := newOrbitIzarConfig(1)
	cfg.SlotsPerEpoch = 4
	var keys [3]*leanpq.XmssSecretKey
	var pubs [3]common.Bytes48
	for i := range keys {
		keys[i], pubs[i] = newOrbitTestKey(t, byte(i+1))
	}

	justifiedState := newOrbitIzarState(t, cfg, 1, []uint64{32e9, 32e9}, []uint64{0, 1}, nil)
	for i := range 2 {
		current, err := justifiedState.ValidatorForValidatorIndex(i)
		require.NoError(t, err)
		v := current.Clone()
		v.SetPublicKey(pubs[i])
		if i == 1 {
			v.SetActivationEpoch(cfg.FarFutureEpoch)
		}
		justifiedState.SetValidatorAtIndex(i, v)
	}

	headState, err := justifiedState.Copy()
	require.NoError(t, err)
	require.NoError(t, headState.SetSlot(2*cfg.SlotsPerEpoch))
	require.NoError(t, headState.SetActivationEpochForValidatorAtIndex(1, 1))
	first, err := justifiedState.ValidatorForValidatorIndex(0)
	require.NoError(t, err)
	newValidator := first.Clone()
	newValidator.SetPublicKey(pubs[2])
	require.NoError(t, headState.AddValidator(newValidator, 32e9))

	headWithSlashed, err := headState.Copy()
	require.NoError(t, err)
	require.NoError(t, headWithSlashed.SetValidatorSlashed(0, true))

	justifiedRoot := common.Hash{0x61}
	headRoot := common.Hash{0x62}
	newStore := func(t *testing.T, head *state.CachingBeaconState) *ForkChoiceStore {
		t.Helper()
		sdm := synced_data.NewSyncedDataManager(cfg, true)
		require.NoError(t, sdm.OnHeadStateWithBlockRoot(head, headRoot))
		s := &ForkChoiceStore{
			beaconCfg: cfg,
			forkGraph: &orbitTestForkGraph{
				states: map[common.Hash]*state.CachingBeaconState{justifiedRoot: justifiedState, headRoot: head},
			},
			operationsPool:    pool.NewOperationsPool(cfg),
			emitters:          beaconevents.NewEventEmitter(),
			syncedDataManager: sdm,
		}
		setTestWallClockMs(s, 8*cfg.SecondsPerSlot*1000)
		s.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: 1, Root: justifiedRoot})
		return s
	}

	pooled := func(s *ForkChoiceStore) int { return len(s.operationsPool.AttesterSlashingsPool.Raw()) }

	t.Run("active in the head state only", func(t *testing.T) {
		store := newStore(t, headState)
		require.NoError(t, store.OnAttesterSlashing(newOrbitXMSSSlashing(t, justifiedState, 1, keys[1], false), false, false))
		require.Equal(t, 1, pooled(store))
		require.True(t, store.isUnequivocating(1))
	})

	t.Run("not in the justified state", func(t *testing.T) {
		store := newStore(t, headState)
		require.NoError(t, store.OnAttesterSlashing(newOrbitXMSSSlashing(t, justifiedState, 2, keys[2], false), false, false))
		require.Equal(t, 1, pooled(store))
		require.False(t, store.isUnequivocating(2))
	})

	t.Run("justified state not available", func(t *testing.T) {
		store := newStore(t, headState)
		justified := store.justifiedCheckpoint.Load()
		store.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: 1, Root: common.Hash{0x63}})
		require.ErrorIs(t, store.OnAttesterSlashing(newOrbitXMSSSlashing(t, justifiedState, 0, keys[0], false), false, false), synced_data.ErrNotSynced)
		require.Zero(t, pooled(store))
		store.justifiedCheckpoint.Store(justified)
		require.NoError(t, store.OnAttesterSlashing(newOrbitXMSSSlashing(t, justifiedState, 0, keys[0], false), false, false))
		require.True(t, store.isUnequivocating(0))
	})

	t.Run("slashed in the head state only", func(t *testing.T) {
		store := newStore(t, headWithSlashed)
		err := store.OnAttesterSlashing(newOrbitXMSSSlashing(t, justifiedState, 0, keys[0], false), false, false)
		require.ErrorIs(t, err, ErrNoSlashableValidators)
		require.Zero(t, pooled(store))
		require.True(t, store.isUnequivocating(0))
	})

	t.Run("slashed in the head state and no justified state", func(t *testing.T) {
		store := newStore(t, headWithSlashed)
		store.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: 1, Root: common.Hash{0x63}})
		err := store.OnAttesterSlashing(newOrbitXMSSSlashing(t, justifiedState, 0, keys[0], false), false, false)
		require.ErrorIs(t, err, ErrNoSlashableValidators)
	})

	for _, justified := range []common.Hash{justifiedRoot, {0x63}} {
		t.Run(fmt.Sprintf("slashed in a new head state while the justified state %x loads", justified[:1]), func(t *testing.T) {
			store := newStore(t, headState)
			store.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: 1, Root: justified})
			store.forkGraph = &syncingReplayCheckForkGraph{
				orbitTestForkGraph: store.forkGraph.(*orbitTestForkGraph),
				onReplay: func() {
					require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(headWithSlashed, common.Hash{0x64}))
				},
			}
			err := store.OnAttesterSlashing(newOrbitXMSSSlashing(t, justifiedState, 0, keys[0], false), false, false)
			require.ErrorIs(t, err, ErrNoSlashableValidators)
			require.Zero(t, pooled(store))
		})
	}

	t.Run("block slashing of a validator that is slashed in the head state only", func(t *testing.T) {
		store := newStore(t, headWithSlashed)
		require.NoError(t, store.OnBlockAttesterSlashing(newOrbitXMSSSlashing(t, justifiedState, 0, keys[0], false)))
		require.True(t, store.isUnequivocating(0))
	})

	t.Run("block slashing of a validator that is not in the justified state", func(t *testing.T) {
		store := newStore(t, headState)
		require.EqualError(t, store.OnBlockAttesterSlashing(newOrbitXMSSSlashing(t, justifiedState, 2, keys[2], false)), "isValidIndexedAttestation: attesting index 2 is out of range")
		require.False(t, store.isUnequivocating(2))
		require.Zero(t, pooled(store))
	})

	t.Run("a block adds the equivocation that gossip could not", func(t *testing.T) {
		store := newStore(t, headState)
		slashing := newOrbitXMSSSlashing(t, justifiedState, 2, keys[2], false)
		require.NoError(t, store.OnAttesterSlashing(slashing, false, false))
		store.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: 2, Root: headRoot})
		require.ErrorIs(t, store.OnBlockAttesterSlashing(slashing), ErrIgnore)
		require.True(t, store.isUnequivocating(2))
	})
}

func TestOnAttesterSlashingIzarPreIzarJustifiedCheckpoint(t *testing.T) {
	cfg := newOrbitIzarConfig(1)
	cfg.SlotsPerEpoch = 4
	key0, pub0 := newOrbitTestKey(t, 2)

	preState := state.New(cfg)
	preState.SetVersion(clparams.HezeVersion)
	require.NoError(t, preState.SetSlot(0))
	registrations := solid.NewValidatorPQRegistrationList(cfg.ValidatorRegistryLimit)
	for i := range 4 {
		v := solid.NewValidator()
		v.SetPublicKey(common.Bytes48{47: byte(i + 1)})
		v.SetEffectiveBalance(32e9)
		v.SetActivationEpoch(0)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, preState.AddValidator(v, 32e9))
		reg := &solid.ValidatorPQRegistration{
			ValidatorIndex: uint64(i),
			TargetIndex:    uint64(i),
			SweepThreshold: 8192,
		}
		if i == 0 {
			copy(reg.PQData[:40], pub0[8:])
		}
		registrations.Append(reg)
	}
	preState.SetValidatorPQRegistrations(registrations)
	preState.SetPreviousEpochParticipation(solid.NewParticipationBitList(4, int(cfg.ValidatorRegistryLimit)))
	preState.SetCurrentEpochParticipation(solid.NewParticipationBitList(4, int(cfg.ValidatorRegistryLimit)))
	preState.SetInactivityScores([]uint64{0, 0, 0, 0})
	preState.SetProposerLookahead(solid.NewUint64VectorSSZ(int((cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch)))
	require.NoError(t, preState.InitializePtcWindow())

	justifiedRoot := common.Hash{0x71}
	graph := &orbitTestForkGraph{
		headers: map[common.Hash]*cltypes.BeaconBlockHeader{justifiedRoot: {Slot: 0}},
		states:  map[common.Hash]*state.CachingBeaconState{justifiedRoot: preState},
	}
	sdm := synced_data.NewSyncedDataManager(cfg, true)
	require.NoError(t, sdm.OnHeadStateWithBlockRoot(preState, justifiedRoot))

	upgraded, err := preState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(upgraded, cfg.SlotsPerEpoch))
	domain, err := upgraded.GetDomain(cfg.DomainBeaconAttester, 1)
	require.NoError(t, err)

	slashing := cltypes.NewAttesterSlashing(clparams.IzarVersion)
	for i, att := range []*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
		att.AttestingIndices.Append(0)
		att.Data.Target.Epoch = 1
		att.Data.BeaconBlockRoot = common.Hash{byte(i + 1)}
		sr, err := fork.ComputeSigningRoot(att.Data, domain)
		require.NoError(t, err)
		rawSig, err := key0.Sign(pq.SigningMessage(sr), 0)
		require.NoError(t, err)
		var sig solid.XMSSSignature
		copy(sig[:], rawSig[:])
		att.XMSSSignatures.Append(&sig)
	}

	opPool := pool.NewOperationsPool(cfg)
	store := &ForkChoiceStore{
		beaconCfg:         cfg,
		forkGraph:         graph,
		operationsPool:    opPool,
		emitters:          beaconevents.NewEventEmitter(),
		syncedDataManager: sdm,
	}
	setTestWallClockMs(store, cfg.SlotsPerEpoch*cfg.SecondsPerSlot*1000)
	store.timeMs.Store(cfg.SlotsPerEpoch * cfg.SecondsPerSlot * 1000)
	store.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: 0, Root: justifiedRoot})

	require.NoError(t, store.OnAttesterSlashing(slashing, false, false))
	require.Len(t, opPool.AttesterSlashingsPool.Raw(), 1)
	require.True(t, store.isUnequivocating(0))
}

func TestOnBlockIzarDoesNotNotifyPtcMessages(t *testing.T) {
	cfg := newOrbitIzarConfig(0)
	cfg.SlotsPerEpoch = 4
	parentRoot := common.Hash{0x61}
	blockRoot := common.Hash{0x62}
	postState := newOrbitIzarState(t, cfg, 0, []uint64{32e9, 32e9, 32e9, 32e9}, []uint64{0, 1, 2, 3}, nil)
	require.NoError(t, postState.SetSlot(1))
	require.NoError(t, postState.InitializePtcWindow())

	block := cltypes.NewSignedBeaconBlock(cfg, clparams.IzarVersion)
	block.Block.Slot = 1
	block.Block.ParentRoot = parentRoot
	att := &cltypes.PayloadAttestation{
		AggregationBits: solid.NewBitVector(int(cfg.PtcSizeIzar)),
		Data: &cltypes.PayloadAttestationData{
			Slot:              1,
			BeaconBlockRoot:   blockRoot,
			PayloadPresent:    true,
			BlobDataAvailable: true,
		},
	}
	for i := range int(cfg.PtcSizeIzar) {
		require.NoError(t, att.AggregationBits.SetBitAt(i, true))
	}
	if block.Block.Body.PayloadAttestations == nil {
		block.Block.Body.PayloadAttestations = solid.NewDynamicListSSZ[*cltypes.PayloadAttestation](int(cfg.MaxPayloadAttestations))
	}
	block.Block.Body.PayloadAttestations.Append(att)

	graph := &orbitTestForkGraph{
		anchorRoot: parentRoot,
		headers:    map[common.Hash]*cltypes.BeaconBlockHeader{parentRoot: {Slot: 0}, blockRoot: {Slot: 1, ParentRoot: parentRoot}},
		blocks:     map[common.Hash]*cltypes.SignedBeaconBlock{parentRoot: cltypes.NewSignedBeaconBlock(cfg, clparams.IzarVersion), blockRoot: block},
		states:     map[common.Hash]*state.CachingBeaconState{blockRoot: postState},
	}
	store, err := NewForkChoiceStore(nil, postState, nil, pool.NewOperationsPool(cfg), graph, beaconevents.NewEventEmitter(), synced_data.NewSyncedDataManager(cfg, true), nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)
	store.timeMs.Store(1 * cfg.SecondsPerSlot * 1000)
	store.slotStartsRunThrough = 1
	prepared := preparePostState(postState, block.Block)

	store.mu.Lock()
	_, err = store.applyBlockImportLocked(block.Block, blockRoot, parentRoot, 1*cfg.SecondsPerSlot*1000, postState, prepared)
	store.mu.Unlock()
	require.NoError(t, err)

	timeliness, da, _, _ := store.PayloadAttestationVotes(blockRoot)
	require.Len(t, timeliness, int(cfg.PtcSizeIzar))
	require.Len(t, da, int(cfg.PtcSizeIzar))
	for _, v := range timeliness {
		require.Zero(t, v, "izar on_block must not apply payload attestations from block")
	}
	for _, v := range da {
		require.Zero(t, v, "izar on_block must not apply payload attestations from block")
	}
}

func TestShouldExtendPayloadIzarAnchorMissingFromForkGraph(t *testing.T) {
	cfg := newOrbitIzarConfig(1)
	cfg.SlotsPerEpoch = 4
	makeVotes := func(trueVotes, falseVotes int) []int8 {
		votes := make([]int8, cfg.PtcSizeIzar)
		for i := range trueVotes {
			votes[i] = 1
		}
		for i := range falseVotes {
			votes[trueVotes+i] = -1
		}
		return votes
	}

	anchorRoot := common.Hash{0xac}
	boostRoot := common.Hash{0xbc}
	boostBlock := cltypes.NewSignedBeaconBlock(cfg, clparams.IzarVersion)
	boostBlock.Block.Slot = cfg.SlotsPerEpoch + 1
	boostBlock.Block.ParentRoot = anchorRoot
	boostBlock.Block.Body.SignedExecutionPayloadBid = &cltypes.SignedExecutionPayloadBid{
		Message: &cltypes.ExecutionPayloadBid{ParentBlockHash: common.Hash{0x02}},
	}

	f := newPtcVoteTestStore(anchorRoot)
	f.beaconCfg = cfg
	f.anchorExecutionPayloadBid = &cltypes.ExecutionPayloadBid{BlockHash: common.Hash{0x01}}
	f.forkGraph = ptcVoteAnchorForkGraph{
		ptcVoteForkGraph: ptcVoteForkGraph{
			envelopes:        map[common.Hash]bool{anchorRoot: true},
			acceptedPayloads: map[common.Hash]bool{anchorRoot: true},
			blocks:           map[common.Hash]*cltypes.SignedBeaconBlock{boostRoot: boostBlock},
		},
		anchorRoot: anchorRoot,
		anchorSlot: cfg.SlotsPerEpoch,
	}
	f.proposerBoostRoot.Store(boostRoot)

	// Majority (17/32) without margin (score 12 <= 12) must fail for an Izar anchor missing from GetBlock.
	f.payloadTimelinessVote.Store(anchorRoot, makeVotes(17, 5))
	f.payloadDataAvailabilityVote.Store(anchorRoot, makeVotes(32, 0))
	require.False(t, f.ShouldExtendPayload(anchorRoot))

	// With margin (score 13 > 12) it must pass.
	f.payloadTimelinessVote.Store(anchorRoot, makeVotes(17, 4))
	require.True(t, f.ShouldExtendPayload(anchorRoot))
}

type ptcVoteAnchorForkGraph struct {
	ptcVoteForkGraph
	anchorRoot common.Hash
	anchorSlot uint64
}

func (g ptcVoteAnchorForkGraph) AnchorRoot() common.Hash { return g.anchorRoot }
func (g ptcVoteAnchorForkGraph) AnchorSlot() uint64      { return g.anchorSlot }

func TestFastConfirmationDoesNotReusePreIzarBalancesAtIzar(t *testing.T) {
	cfg := newOrbitIzarConfig(1)
	cfg.SlotsPerEpoch = 4
	preState := state.New(cfg)
	preState.SetVersion(clparams.HezeVersion)
	require.NoError(t, preState.SetSlot(0))
	registrations := solid.NewValidatorPQRegistrationList(cfg.ValidatorRegistryLimit)
	for i := range 4 {
		v := solid.NewValidator()
		v.SetPublicKey(common.Bytes48{47: byte(i + 1)})
		v.SetEffectiveBalance(32e9)
		v.SetActivationEpoch(0)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, preState.AddValidator(v, 32e9))
		registrations.Append(&solid.ValidatorPQRegistration{
			ValidatorIndex: uint64(i),
			TargetIndex:    uint64(i),
			SweepThreshold: 8192,
		})
	}
	preState.SetValidatorPQRegistrations(registrations)
	preState.SetPreviousEpochParticipation(solid.NewParticipationBitList(4, int(cfg.ValidatorRegistryLimit)))
	preState.SetCurrentEpochParticipation(solid.NewParticipationBitList(4, int(cfg.ValidatorRegistryLimit)))
	preState.SetInactivityScores([]uint64{0, 0, 0, 0})
	preState.SetProposerLookahead(solid.NewUint64VectorSSZ(int((cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch)))
	require.NoError(t, preState.InitializePtcWindow())

	root := common.Hash{0x91}
	preCP := solid.Checkpoint{Epoch: 0, Root: root}
	izarCP := solid.Checkpoint{Epoch: cfg.IzarForkEpoch, Root: root}
	preBalances := &fcrBalances{
		total:    999e9,
		balances: []uint64{999e9},
		active:   []bool{true},
		slashed:  []bool{false},
	}

	graph := &orbitTestForkGraph{
		anchorRoot: root,
		anchorSlot: 0,
		headers:    map[common.Hash]*cltypes.BeaconBlockHeader{root: {Slot: 0}},
		states:     map[common.Hash]*state.CachingBeaconState{root: preState},
	}
	store := &ForkChoiceStore{
		beaconCfg:          cfg,
		forkGraph:          graph,
		publicKeysRegistry: public_keys_registry.NewInMemoryPublicKeysRegistry(),
		fastConfirmation: &fastConfirmationTracker{
			rule:     &fastConfirmation{previousObserved: preCP, currentObserved: preCP},
			balances: map[solid.Checkpoint]*fcrBalances{preCP: preBalances},
		},
	}
	store.justifiedCheckpoint.Store(preCP)
	store.finalizedCheckpoint.Store(preCP)
	store.timeMs.Store(cfg.SlotsPerEpoch * cfg.SecondsPerSlot * 1000)
	store.slotStartsRunThrough = cfg.SlotsPerEpoch

	fcr := &fcrView{
		slot:             cfg.SlotsPerEpoch,
		slotsPerEpoch:    cfg.SlotsPerEpoch,
		balanceIncrement: cfg.EffectiveBalanceIncrement,
		head:             root,
		izar:             true,
	}
	require.NoError(t, store.loadFastConfirmationStates(fcr))

	izarBalances, ok := store.fastConfirmation.balances[izarCP]
	require.True(t, ok, "balances must be keyed by checkpointForForkChoice(cp) at Izar")
	require.NotSame(t, preBalances, izarBalances)
	csIzar, err := store.getCheckpointState(izarCP)
	require.NoError(t, err)
	var wantTotal uint64
	for i, bal := range csIzar.balances {
		require.Equal(t, csIzar.isForkChoiceVoter(i), izarBalances.active[i])
		if izarBalances.active[i] {
			wantTotal += bal
		}
	}
	wantTotal = max(wantTotal, cfg.EffectiveBalanceIncrement)
	require.Equal(t, wantTotal, izarBalances.total)
	require.NotEqual(t, preBalances.total, izarBalances.total)
}

type syncingReplayCheckForkGraph struct {
	*orbitTestForkGraph
	onReplay func()
}

func (g *syncingReplayCheckForkGraph) CurrentStateLocked(common.Hash) *state.CachingBeaconState {
	return nil
}

func (g *syncingReplayCheckForkGraph) ReplayState(root common.Hash) (*state.CachingBeaconState, error) {
	if g.onReplay != nil {
		g.onReplay()
	}
	return g.orbitTestForkGraph.ReplayState(root)
}

func TestOnAttesterSlashingIzarSyncingAdvancesJustifiedStateWithoutLock(t *testing.T) {
	cfg := newOrbitIzarConfig(1)
	cfg.SlotsPerEpoch = 4
	key0, pub0 := newOrbitTestKey(t, 3)

	// Build a valid Izar justified state at epoch 1 (slot 4) with validator 0 activating at epoch 2.
	// Validator 0 is only slashable once the state advances to cp.Epoch (2, slot 8).
	preState := state.New(cfg)
	preState.SetVersion(clparams.HezeVersion)
	require.NoError(t, preState.SetSlot(0))
	registrations := solid.NewValidatorPQRegistrationList(cfg.ValidatorRegistryLimit)
	for i := range 5 {
		v := solid.NewValidator()
		v.SetPublicKey(common.Bytes48{47: byte(i + 1)})
		v.SetEffectiveBalance(32e9)
		if i == 0 {
			v.SetActivationEpoch(2)
		} else {
			v.SetActivationEpoch(0)
		}
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		require.NoError(t, preState.AddValidator(v, 32e9))
		reg := &solid.ValidatorPQRegistration{
			ValidatorIndex: uint64(i),
			TargetIndex:    uint64(i),
			SweepThreshold: 8192,
		}
		if i == 0 {
			copy(reg.PQData[:40], pub0[8:])
		}
		registrations.Append(reg)
	}
	preState.SetValidatorPQRegistrations(registrations)
	preState.SetPreviousEpochParticipation(solid.NewParticipationBitList(5, int(cfg.ValidatorRegistryLimit)))
	preState.SetCurrentEpochParticipation(solid.NewParticipationBitList(5, int(cfg.ValidatorRegistryLimit)))
	preState.SetInactivityScores([]uint64{0, 0, 0, 0, 0})
	preState.SetProposerLookahead(solid.NewUint64VectorSSZ(int((cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch)))
	require.NoError(t, preState.InitializePtcWindow())
	require.NoError(t, transition.DefaultMachine.ProcessSlots(preState, cfg.SlotsPerEpoch))
	require.Equal(t, clparams.IzarVersion, preState.Version())
	justifiedState := preState

	advanced, err := justifiedState.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(advanced, 2*cfg.SlotsPerEpoch))
	domain, err := advanced.GetDomain(cfg.DomainBeaconAttester, 2)
	require.NoError(t, err)

	slashing := cltypes.NewAttesterSlashing(clparams.IzarVersion)
	for i, att := range []*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
		att.AttestingIndices.Append(0)
		att.Data.Target.Epoch = 2
		att.Data.BeaconBlockRoot = common.Hash{byte(i + 1)}
		sr, err := fork.ComputeSigningRoot(att.Data, domain)
		require.NoError(t, err)
		rawSig, err := key0.Sign(pq.SigningMessage(sr), 0)
		require.NoError(t, err)
		var sig solid.XMSSSignature
		copy(sig[:], rawSig[:])
		att.XMSSSignatures.Append(&sig)
	}

	justifiedRoot := common.Hash{0x81}
	baseGraph := &orbitTestForkGraph{
		headers: map[common.Hash]*cltypes.BeaconBlockHeader{justifiedRoot: {Slot: cfg.SlotsPerEpoch}},
		states:  map[common.Hash]*state.CachingBeaconState{justifiedRoot: justifiedState},
	}
	opPool := pool.NewOperationsPool(cfg)
	sdm := synced_data.NewSyncedDataManager(cfg, true) // Syncing() == true (no head state loaded)
	require.True(t, sdm.Syncing())

	var store *ForkChoiceStore
	replayedUnlocked := false
	graph := &syncingReplayCheckForkGraph{
		orbitTestForkGraph: baseGraph,
		onReplay: func() {
			if store.mu.TryLock() {
				replayedUnlocked = true
				store.mu.Unlock()
			}
		},
	}
	store = &ForkChoiceStore{
		beaconCfg:         cfg,
		forkGraph:         graph,
		operationsPool:    opPool,
		emitters:          beaconevents.NewEventEmitter(),
		syncedDataManager: sdm,
	}
	setTestWallClockMs(store, 2*cfg.SlotsPerEpoch*cfg.SecondsPerSlot*1000)
	store.timeMs.Store(2 * cfg.SlotsPerEpoch * cfg.SecondsPerSlot * 1000)
	store.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: 2, Root: justifiedRoot})

	require.NoError(t, store.OnAttesterSlashing(slashing, false, false))
	require.True(t, replayedUnlocked, "f.mu must not be held while loading/advancing/verifying Izar slashing in syncing mode")
	require.Len(t, opPool.AttesterSlashingsPool.Raw(), 1)
}
