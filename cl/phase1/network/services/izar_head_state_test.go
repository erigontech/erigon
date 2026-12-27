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

package services

import (
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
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
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	serviceinterface "github.com/erigontech/erigon/cl/phase1/network/services/service_interface"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

// A mainnet-preset Heze state at slot 320 (epoch 10) with registered, unregistered and consolidating validators.
const izarUpgradePreStatePath = "../../core/state/tests/izar_upgrade_pre.ssz_snappy"

const izarForkEpochForGossip = 11

// izarForkHead is a Heze head in the epoch before the Izar fork. Validator index has registered key for Izar.
type izarForkHead struct {
	cfg        *clparams.BeaconChainConfig
	head       *state.CachingBeaconState
	syncedData *synced_data.SyncedDataManager
	index      uint64
	key        *leanpq.XmssSecretKey
}

func newIzarForkHead(t *testing.T) *izarForkHead {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch, cfg.DenebForkEpoch = 0, 0, 0, 0
	cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, 0
	cfg.HezeForkEpoch, cfg.IzarForkEpoch = 4, izarForkEpochForGossip
	cfg.InitializeForkSchedule()
	encoded, err := os.ReadFile(izarUpgradePreStatePath)
	require.NoError(t, err)
	head := state.New(&cfg)
	require.NoError(t, utils.DecodeSSZSnappy(head, encoded, int(clparams.HezeVersion)))
	require.Equal(t, uint64(izarForkEpochForGossip-1), state.Epoch(head))

	key, err := leanpq.XmssSecretKeyFromSeedPruned([32]byte{0x1a}, 0, 0)
	require.NoError(t, err)
	t.Cleanup(key.Close)
	pubkey, err := key.PublicKey()
	require.NoError(t, err)

	f := &izarForkHead{cfg: &cfg, head: head, key: key}
	found := false
	registrations := solid.NewValidatorPQRegistrationList(cfg.ValidatorRegistryLimit)
	head.GetValidatorPQRegistrations().Range(func(_ int, registration *solid.ValidatorPQRegistration, _ int) bool {
		registration = &solid.ValidatorPQRegistration{
			ValidatorIndex: registration.ValidatorIndex, PQData: registration.PQData, TargetIndex: registration.TargetIndex,
			SweepThreshold: registration.SweepThreshold, Slot: registration.Slot,
		}
		if !found && registration.TargetIndex == registration.ValidatorIndex {
			copy(registration.PQData[:40], pubkey[:])
			f.index, found = registration.ValidatorIndex, true
		}
		registrations.Append(registration)
		return true
	})
	require.True(t, found)
	head.SetValidatorPQRegistrations(registrations)

	f.syncedData = synced_data.NewSyncedDataManager(&cfg, true)
	require.NoError(t, f.syncedData.OnHeadState(head))
	return f
}

func (f *izarForkHead) sign(t *testing.T, obj interface{ HashSSZ() ([32]byte, error) }, domainType [4]byte, epoch uint64) []byte {
	t.Helper()
	domain, err := fork.ComputeDomainAtEpoch(f.cfg, domainType, epoch, f.head.GenesisValidatorsRoot())
	require.NoError(t, err)
	root, err := fork.ComputeSigningRoot(obj, domain)
	require.NoError(t, err)
	sig, err := f.key.Sign(pq.SigningMessage(root), 0)
	require.NoError(t, err)
	return sig[:]
}

func TestViewHeadStateForEpochUpgradesTheHeadOnce(t *testing.T) {
	f := newIzarForkHead(t)
	headRoot := f.syncedData.HeadRoot()

	var raw *state.CachingBeaconState
	require.NoError(t, f.syncedData.ViewHeadStateForEpoch(izarForkEpochForGossip-1, func(s *state.CachingBeaconState, _ common.Hash, _ uint64) error {
		raw = s
		return nil
	}))
	require.Equal(t, clparams.HezeVersion, raw.Version())

	view := func() *state.CachingBeaconState {
		var viewed *state.CachingBeaconState
		require.NoError(t, f.syncedData.ViewHeadStateForEpoch(izarForkEpochForGossip, func(s *state.CachingBeaconState, root common.Hash, slot uint64) error {
			require.Equal(t, headRoot, root)
			require.Equal(t, f.head.Slot(), slot)
			viewed = s
			return nil
		}))
		return viewed
	}
	upgraded := view()
	require.Equal(t, clparams.IzarVersion, upgraded.Version())
	require.Equal(t, uint64(izarForkEpochForGossip)*f.cfg.SlotsPerEpoch, upgraded.Slot())
	require.Same(t, upgraded, view())
	require.Equal(t, clparams.HezeVersion, raw.Version())
	require.Equal(t, f.head.Slot(), raw.Slot())
}

func TestViewHeadStateForEpochKeepsTheUpgradeAcrossPreIzarCalls(t *testing.T) {
	f := newIzarForkHead(t)
	view := func(epoch uint64) *state.CachingBeaconState {
		var viewed *state.CachingBeaconState
		require.NoError(t, f.syncedData.ViewHeadStateForEpoch(epoch, func(s *state.CachingBeaconState, _ common.Hash, _ uint64) error {
			viewed = s
			return nil
		}))
		return viewed
	}
	require.Equal(t, clparams.HezeVersion, view(izarForkEpochForGossip-1).Version())
	upgraded := view(izarForkEpochForGossip)
	require.Equal(t, clparams.HezeVersion, view(izarForkEpochForGossip-1).Version())
	require.Same(t, upgraded, view(izarForkEpochForGossip))
}

// countingNextEpochStates counts the states that get_head_state stores.
type countingNextEpochStates struct {
	synced_data.NextEpochStates
	sets atomic.Int32
}

func (c *countingNextEpochStates) SetNextEpochState(parentRoot common.Hash, s *state.CachingBeaconState) bool {
	c.sets.Add(1)
	return c.NextEpochStates.SetNextEpochState(parentRoot, s)
}

func (f *izarForkHead) useForkGraph(t *testing.T) (*countingNextEpochStates, uint64) {
	t.Helper()
	anchor, err := f.head.Copy()
	require.NoError(t, err)
	graph, err := fork_graph.NewForkGraphDisk(anchor, f.syncedData, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	states := &countingNextEpochStates{NextEpochStates: graph}
	f.syncedData.SetNextEpochStates(states)
	return states, uint64(izarForkEpochForGossip) * f.cfg.SlotsPerEpoch
}

func (f *izarForkHead) viewUpgradedHead(t *testing.T) *state.CachingBeaconState {
	var viewed *state.CachingBeaconState
	require.NoError(t, f.syncedData.ViewHeadStateForEpoch(izarForkEpochForGossip, func(s *state.CachingBeaconState, _ common.Hash, _ uint64) error {
		viewed = s
		return nil
	}))
	return viewed
}

func TestIzarHeadStateIsServedFromThePrecomputedNextEpochState(t *testing.T) {
	f := newIzarForkHead(t)
	states, izarSlot := f.useForkGraph(t)
	precomputed, err := f.head.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(precomputed, izarSlot))
	require.True(t, states.NextEpochStates.SetNextEpochState(f.syncedData.HeadRoot(), precomputed))

	require.Same(t, precomputed, f.viewUpgradedHead(t))
	require.Zero(t, states.sets.Load())
}

func TestIzarHeadStateIsComputedOnceForConcurrentCallers(t *testing.T) {
	f := newIzarForkHead(t)
	states, izarSlot := f.useForkGraph(t)

	viewed := make([]*state.CachingBeaconState, 8)
	var wg sync.WaitGroup
	for i := range viewed {
		wg.Go(func() { viewed[i] = f.viewUpgradedHead(t) })
	}
	wg.Wait()

	require.Equal(t, int32(1), states.sets.Load())
	found, err := states.ViewNextEpochState(f.syncedData.HeadRoot(), izarSlot, func(stored *state.CachingBeaconState) error {
		require.Equal(t, clparams.IzarVersion, stored.Version())
		for _, s := range viewed {
			require.Same(t, stored, s)
		}
		return nil
	})
	require.NoError(t, err)
	require.True(t, found)
}

func TestBlockGossipAtIzarForkVerifiesWithTheUpgradedHeadState(t *testing.T) {
	f := newIzarForkHead(t)
	ctrl := gomock.NewController(t)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	firstIzarSlot := uint64(izarForkEpochForGossip) * f.cfg.SlotsPerEpoch
	clock.EXPECT().GetCurrentSlot().Return(firstIzarSlot).AnyTimes()
	clock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(gomock.Any()).Return(true).AnyTimes()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	service := newBlockService(db, mock_services.NewForkChoiceStorageMock(t), f.syncedData, clock, f.cfg, nil)

	block := cltypes.NewSignedBeaconBlock(f.cfg, clparams.IzarVersion)
	block.Block.Slot = firstIzarSlot
	block.Block.ProposerIndex = f.index
	block.Block.ParentRoot = common.Hash{0x42}
	block.XMSSSignature = f.sign(t, block.Block, f.cfg.DomainBeaconProposer, izarForkEpochForGossip)

	err := service.validateGossip(t.Context(), block, nil)
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorContains(t, err, "parent header not found")

	block.XMSSSignature = f.sign(t, block.Block, f.cfg.DomainBeaconProposer, izarForkEpochForGossip-1)
	require.ErrorIs(t, service.validateGossip(t.Context(), block, nil), ErrInvalidSignature)
}

func TestAttestationXMSSAtIzarForkVerifiesWithTheUpgradedHeadState(t *testing.T) {
	f := newIzarForkHead(t)
	firstIzarSlot := uint64(izarForkEpochForGossip) * f.cfg.SlotsPerEpoch
	data := &solid.AttestationData{
		Slot:            firstIzarSlot,
		BeaconBlockRoot: f.syncedData.HeadRoot(),
		Source:          f.head.CurrentJustifiedCheckpoint(),
		Target:          solid.Checkpoint{Epoch: izarForkEpochForGossip, Root: f.syncedData.HeadRoot()},
	}
	sig := f.sign(t, data, f.cfg.DomainBeaconAttester, izarForkEpochForGossip)
	require.NoError(t, verifyAttestationXMSS(f.syncedData, f.cfg, data, f.index, sig))

	data.Slot++
	require.ErrorIs(t, verifyAttestationXMSS(f.syncedData, f.cfg, data, f.index, sig), pq.ErrInvalidSignature)
}

func TestProposerSlashingAtIzarForkVerifiesWithTheUpgradedHeadState(t *testing.T) {
	f := newIzarForkHead(t)
	slashings := pool.NewOperationPool[common.Bytes96, *cltypes.ProposerSlashing](10, "proposerSlashingsPool")
	service := NewProposerSlashingService(pool.OperationsPool{ProposerSlashingsPool: slashings}, f.syncedData, f.cfg, nil, beaconevents.NewEventEmitter())

	header := func(root byte) *cltypes.SignedBeaconBlockHeader {
		h := &cltypes.BeaconBlockHeader{Slot: uint64(izarForkEpochForGossip) * f.cfg.SlotsPerEpoch, ProposerIndex: f.index, Root: common.Hash{root}}
		return &cltypes.SignedBeaconBlockHeader{Header: h, XMSSSignature: f.sign(t, h, f.cfg.DomainBeaconProposer, izarForkEpochForGossip)}
	}
	require.NoError(t, service.ProcessMessage(t.Context(), nil, &cltypes.ProposerSlashing{Header1: header(1), Header2: header(2)}))
	require.Len(t, slashings.Raw(), 1)
}

func TestProposerSlashingIsIgnoredWhileTheHeadIsFarBeforeIzar(t *testing.T) {
	f := newIzarForkHead(t)
	f.cfg.IzarForkEpoch = state.Epoch(f.head) + 5
	slashings := pool.NewOperationPool[common.Bytes96, *cltypes.ProposerSlashing](10, "proposerSlashingsPool")
	service := NewProposerSlashingService(pool.OperationsPool{ProposerSlashingsPool: slashings}, f.syncedData, f.cfg, nil, beaconevents.NewEventEmitter())

	header := func(root byte) *cltypes.SignedBeaconBlockHeader {
		h := &cltypes.BeaconBlockHeader{Slot: f.cfg.IzarForkEpoch * f.cfg.SlotsPerEpoch, ProposerIndex: f.index, Root: common.Hash{root}}
		return &cltypes.SignedBeaconBlockHeader{Header: h, XMSSSignature: make([]byte, clparams.XMSSSignatureSize)}
	}
	err := service.ProcessMessage(t.Context(), nil, &cltypes.ProposerSlashing{Header1: header(1), Header2: header(2)})
	require.True(t, serviceinterface.IsIgnore(err), "%v", err)
	require.Empty(t, slashings.Raw())
}

func TestAttesterSlashingAtIzarForkUsesTheUpgradedHeadState(t *testing.T) {
	f := newIzarForkHead(t)
	store, opPool := newIzarForkChoiceStore(t, f)

	slashing := cltypes.NewAttesterSlashing(clparams.IzarVersion)
	for i, att := range []*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
		att.AttestingIndices.Append(f.index)
		att.Data.Target.Epoch = izarForkEpochForGossip
		att.Data.BeaconBlockRoot = common.Hash{byte(i + 1)}
		var sig solid.XMSSSignature
		copy(sig[:], f.sign(t, att.Data, f.cfg.DomainBeaconAttester, izarForkEpochForGossip))
		att.XMSSSignatures.Append(&sig)
	}
	require.NoError(t, store.OnAttesterSlashing(slashing, false, false))
	require.Len(t, opPool.AttesterSlashingsPool.Raw(), 1)
}

func TestXMSSProposerSlashingOfAPreIzarSlotUsesTheUpgradedHeadState(t *testing.T) {
	f := newIzarForkHead(t)
	slashings := pool.NewOperationPool[common.Bytes96, *cltypes.ProposerSlashing](10, "proposerSlashingsPool")
	service := NewProposerSlashingService(pool.OperationsPool{ProposerSlashingsPool: slashings}, f.syncedData, f.cfg, nil, beaconevents.NewEventEmitter())

	header := func(root byte) *cltypes.SignedBeaconBlockHeader {
		h := &cltypes.BeaconBlockHeader{Slot: uint64(izarForkEpochForGossip)*f.cfg.SlotsPerEpoch - 1, ProposerIndex: f.index, Root: common.Hash{root}}
		return &cltypes.SignedBeaconBlockHeader{Header: h, XMSSSignature: f.sign(t, h, f.cfg.DomainBeaconProposer, izarForkEpochForGossip-1)}
	}
	require.NoError(t, service.ProcessMessage(t.Context(), nil, &cltypes.ProposerSlashing{Header1: header(1), Header2: header(2)}))
	require.Len(t, slashings.Raw(), 1)
}

func newIzarForkChoiceStore(t *testing.T, f *izarForkHead) (*forkchoice.ForkChoiceStore, pool.OperationsPool) {
	t.Helper()
	opPool := pool.NewOperationsPool(f.cfg)
	anchor, err := f.head.Copy()
	require.NoError(t, err)
	graph, err := fork_graph.NewForkGraphDisk(anchor, f.syncedData, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	store, err := forkchoice.NewForkChoiceStore(eth_clock.NewEthereumClock(f.head.GenesisTime(), common.Hash{}, f.cfg), anchor, nil, opPool, graph, beaconevents.NewEventEmitter(), f.syncedData, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)
	return store, opPool
}

func TestPreIzarAttesterSlashingIsRejectedWithAnIzarHead(t *testing.T) {
	f := newIzarForkHead(t)
	store, opPool := newIzarForkChoiceStore(t, f)
	izarHead, err := f.head.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(izarHead, uint64(izarForkEpochForGossip)*f.cfg.SlotsPerEpoch))
	require.NoError(t, f.syncedData.OnHeadStateWithBlockRoot(izarHead, common.Hash{0x77}))

	slashing := cltypes.NewAttesterSlashing(clparams.HezeVersion)
	for i, att := range []*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
		att.AttestingIndices.Append(f.index)
		att.Data.Target.Epoch = izarForkEpochForGossip - 1
		att.Data.BeaconBlockRoot = common.Hash{byte(i + 1)}
	}
	require.Error(t, store.OnAttesterSlashing(slashing, false, false))
	require.Empty(t, opPool.AttesterSlashingsPool.Raw())
}

// takenAfterFirstView keeps the first state it gets until one caller has read it, like a block import that takes it.
// Then it keeps no state and calls onLateSet for every later state.
type takenAfterFirstView struct {
	mu        sync.Mutex
	root      common.Hash
	state     *state.CachingBeaconState
	sets      int
	onLateSet func()
}

func (s *takenAfterFirstView) ViewNextEpochState(root common.Hash, slot uint64, fn func(*state.CachingBeaconState) error) (bool, error) {
	s.mu.Lock()
	stored := s.state
	if stored == nil || s.root != root || stored.Slot() != slot {
		s.mu.Unlock()
		return false, nil
	}
	s.state = nil
	s.mu.Unlock()
	return true, fn(stored)
}

func (s *takenAfterFirstView) SetNextEpochState(root common.Hash, st *state.CachingBeaconState) bool {
	s.mu.Lock()
	s.sets++
	first := s.sets == 1
	if first {
		s.root, s.state = root, st
	}
	s.mu.Unlock()
	if !first {
		s.onLateSet()
	}
	return first
}

func TestIzarAttesterSlashingDoesNotUpgradeTheHeadStateUnderTheForkChoiceLock(t *testing.T) {
	f := newIzarForkHead(t)
	store, opPool := newIzarForkChoiceStore(t, f)
	f.syncedData.SetNextEpochStates(&takenAfterFirstView{onLateSet: func() {
		locked := make(chan struct{})
		go func() {
			store.ExecutionPayloadInvalidated(common.Hash{}, common.Hash{})
			close(locked)
		}()
		select {
		case <-locked:
		case <-time.After(5 * time.Second):
			t.Error("get_head_state processed the head state under the fork-choice lock")
		}
	}})

	slashing := cltypes.NewAttesterSlashing(clparams.IzarVersion)
	for i, att := range []*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
		att.AttestingIndices.Append(f.index)
		att.Data.Target.Epoch = izarForkEpochForGossip
		att.Data.BeaconBlockRoot = common.Hash{byte(i + 1)}
		var sig solid.XMSSSignature
		copy(sig[:], f.sign(t, att.Data, f.cfg.DomainBeaconAttester, izarForkEpochForGossip))
		att.XMSSSignatures.Append(&sig)
	}
	require.NoError(t, store.OnAttesterSlashing(slashing, false, false))
	require.Len(t, opPool.AttesterSlashingsPool.Raw(), 1)
}

func TestXMSSProposerSlashingGossipIsIgnoredBeforeTheIzarFork(t *testing.T) {
	f := newIzarForkHead(t)
	states, _ := f.useForkGraph(t)
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentEpoch().Return(uint64(izarForkEpochForGossip - 1)).AnyTimes()
	slashings := pool.NewOperationPool[common.Bytes96, *cltypes.ProposerSlashing](10, "proposerSlashingsPool")
	service := NewProposerSlashingService(pool.OperationsPool{ProposerSlashingsPool: slashings}, f.syncedData, f.cfg, clock, beaconevents.NewEventEmitter())

	header := func(root byte) *cltypes.SignedBeaconBlockHeader {
		h := &cltypes.BeaconBlockHeader{Slot: uint64(izarForkEpochForGossip)*f.cfg.SlotsPerEpoch - 1, ProposerIndex: f.index, Root: common.Hash{root}}
		return &cltypes.SignedBeaconBlockHeader{Header: h, XMSSSignature: f.sign(t, h, f.cfg.DomainBeaconProposer, izarForkEpochForGossip-1)}
	}
	ctx := serviceinterface.WithGossipPeer(t.Context(), "peer")
	err := service.ProcessMessage(ctx, nil, &cltypes.ProposerSlashing{Header1: header(1), Header2: header(2)})
	require.True(t, serviceinterface.IsIgnore(err), "%v", err)
	require.Empty(t, slashings.Raw())
	require.Zero(t, states.sets.Load())
}

func TestBlockGossipIzarSignatureCounts(t *testing.T) {
	newFixture := func(t *testing.T) (*blockService, *izarForkHead, *clparams.BeaconChainConfig, uint64) {
		t.Helper()
		f := newIzarForkHead(t)
		cfg := *f.cfg
		cfg.MaxAttestationSignaturesPerBlock = 2
		cfg.MaxAttesterSlashingSignaturesPerBlock = 2
		firstIzarSlot := uint64(izarForkEpochForGossip) * cfg.SlotsPerEpoch
		clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
		clock.EXPECT().GetCurrentSlot().Return(firstIzarSlot).AnyTimes()
		clock.EXPECT().IsSlotCurrentSlotWithMaximumClockDisparity(gomock.Any()).Return(true).AnyTimes()
		db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
		service := newBlockService(db, mock_services.NewForkChoiceStorageMock(t), f.syncedData, clock, &cfg, nil)
		return service, f, &cfg, firstIzarSlot
	}
	newBlock := func(f *izarForkHead, cfg *clparams.BeaconChainConfig, slot uint64) *cltypes.SignedBeaconBlock {
		block := cltypes.NewSignedBeaconBlock(cfg, clparams.IzarVersion)
		block.Block.Slot = slot
		block.Block.ProposerIndex = f.index
		block.Block.ParentRoot = common.Hash{0x42}
		return block
	}
	newAttestation := func(cfg *clparams.BeaconChainConfig, bits byte, sigs int) *solid.Attestation {
		sigList := solid.NewXMSSSignatures(int(cfg.MaxAttestationSignaturesPerBlock) + 10)
		for range sigs {
			sigList.Append(&solid.XMSSSignature{})
		}
		return &solid.Attestation{
			AggregationBits: solid.BitlistFromBytes([]byte{bits}, 8),
			Data:            &solid.AttestationData{},
			CommitteeBits:   solid.NewBitVector(int(cfg.MaxCommitteesPerSlot)),
			XMSSSignatures:  sigList,
		}
	}
	newIndexed := func(cfg *clparams.BeaconChainConfig, indices []uint64, sigs int) *cltypes.IndexedAttestation {
		sigList := solid.NewXMSSSignatures(int(cfg.MaxAttesterSlashingSignaturesPerBlock) + 10)
		for range sigs {
			sigList.Append(&solid.XMSSSignature{})
		}
		return &cltypes.IndexedAttestation{
			AttestingIndices: solid.NewRawUint64List(int(cfg.MaxValidatorsPerCommittee*cfg.MaxCommitteesPerSlot), indices),
			Data:             &solid.AttestationData{},
			XMSSSignatures:   sigList,
		}
	}

	t.Run("valid block reaches parent ignore", func(t *testing.T) {
		service, f, cfg, slot := newFixture(t)
		block := newBlock(f, cfg, slot)
		block.Block.Body.Attestations.Append(newAttestation(cfg, 0b101, 1))
		block.XMSSSignature = f.sign(t, block.Block, cfg.DomainBeaconProposer, izarForkEpochForGossip)
		err := service.validateGossip(t.Context(), block, nil)
		require.ErrorIs(t, err, ErrIgnore)
		require.ErrorContains(t, err, "parent header not found")
	})
	t.Run("too many attestation signatures rejected", func(t *testing.T) {
		service, f, cfg, slot := newFixture(t)
		block := newBlock(f, cfg, slot)
		block.Block.Body.Attestations.Append(newAttestation(cfg, 0b1111, 3))
		block.XMSSSignature = f.sign(t, block.Block, cfg.DomainBeaconProposer, izarForkEpochForGossip)
		err := service.validateGossip(t.Context(), block, nil)
		require.ErrorContains(t, err, "too many signatures")
		require.NotErrorIs(t, err, ErrIgnore)
	})
	t.Run("too many attester slashing signatures rejected", func(t *testing.T) {
		service, f, cfg, slot := newFixture(t)
		block := newBlock(f, cfg, slot)
		block.Block.Body.AttesterSlashings.Append(&cltypes.AttesterSlashing{
			Attestation_1: newIndexed(cfg, []uint64{1, 2}, 2),
			Attestation_2: newIndexed(cfg, []uint64{1}, 1),
		})
		block.XMSSSignature = f.sign(t, block.Block, cfg.DomainBeaconProposer, izarForkEpochForGossip)
		err := service.validateGossip(t.Context(), block, nil)
		require.ErrorContains(t, err, "too many signatures")
		require.NotErrorIs(t, err, ErrIgnore)
	})
	t.Run("attestation with fewer signatures than bits rejected", func(t *testing.T) {
		service, f, cfg, slot := newFixture(t)
		block := newBlock(f, cfg, slot)
		block.Block.Body.Attestations.Append(newAttestation(cfg, 0b111, 1))
		block.XMSSSignature = f.sign(t, block.Block, cfg.DomainBeaconProposer, izarForkEpochForGossip)
		err := service.validateGossip(t.Context(), block, nil)
		require.ErrorContains(t, err, "wrong number of signatures")
		require.NotErrorIs(t, err, ErrIgnore)
	})
	t.Run("attestation with more signatures than bits rejected", func(t *testing.T) {
		service, f, cfg, slot := newFixture(t)
		block := newBlock(f, cfg, slot)
		block.Block.Body.Attestations.Append(newAttestation(cfg, 0b101, 2))
		block.XMSSSignature = f.sign(t, block.Block, cfg.DomainBeaconProposer, izarForkEpochForGossip)
		err := service.validateGossip(t.Context(), block, nil)
		require.ErrorContains(t, err, "wrong number of signatures")
		require.NotErrorIs(t, err, ErrIgnore)
	})
	t.Run("attester slashing attestation 1 wrong signature count rejected", func(t *testing.T) {
		service, f, cfg, slot := newFixture(t)
		block := newBlock(f, cfg, slot)
		block.Block.Body.AttesterSlashings.Append(&cltypes.AttesterSlashing{
			Attestation_1: newIndexed(cfg, []uint64{1}, 0),
			Attestation_2: newIndexed(cfg, []uint64{1}, 1),
		})
		block.XMSSSignature = f.sign(t, block.Block, cfg.DomainBeaconProposer, izarForkEpochForGossip)
		err := service.validateGossip(t.Context(), block, nil)
		require.ErrorContains(t, err, "attester slashing attestation 1 has the wrong number of signatures")
		require.NotErrorIs(t, err, ErrIgnore)
	})
	t.Run("attester slashing attestation 2 wrong signature count rejected", func(t *testing.T) {
		service, f, cfg, slot := newFixture(t)
		block := newBlock(f, cfg, slot)
		block.Block.Body.AttesterSlashings.Append(&cltypes.AttesterSlashing{
			Attestation_1: newIndexed(cfg, []uint64{1}, 1),
			Attestation_2: newIndexed(cfg, []uint64{1}, 2),
		})
		block.XMSSSignature = f.sign(t, block.Block, cfg.DomainBeaconProposer, izarForkEpochForGossip)
		err := service.validateGossip(t.Context(), block, nil)
		require.ErrorContains(t, err, "attester slashing attestation 2 has the wrong number of signatures")
		require.NotErrorIs(t, err, ErrIgnore)
	})
}
