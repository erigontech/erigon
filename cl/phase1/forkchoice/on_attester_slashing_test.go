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
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
)

type slashingStateGraph struct {
	fork_graph.ForkGraph
	current *state.CachingBeaconState
	replay  func() *state.CachingBeaconState
}

func (g slashingStateGraph) CurrentStateLocked(common.Hash) *state.CachingBeaconState {
	return g.current
}

func (g slashingStateGraph) ReplayState(common.Hash) (*state.CachingBeaconState, error) {
	return g.replay(), nil
}

func attesterSlashingTestStore(s *state.CachingBeaconState) *ForkChoiceStore {
	store := &ForkChoiceStore{
		operationsPool:    pool.NewOperationsPool(s.BeaconConfig()),
		emitters:          beaconevents.NewEventEmitter(),
		syncedDataManager: synced_data.NewSyncedDataManager(s.BeaconConfig(), true),
		forkGraph:         slashingStateGraph{current: s},
	}
	store.justifiedCheckpoint.Store(solid.Checkpoint{})
	return store
}

func signedAttesterSlashingFixture(t testing.TB) (*ForkChoiceStore, *state.CachingBeaconState, *cltypes.AttesterSlashing) {
	t.Helper()
	store, s, slashing := attesterSlashingFixture(t, false)
	key, err := bls.GenerateKey()
	require.NoError(t, err)
	v, err := s.ValidatorForValidatorIndex(1)
	require.NoError(t, err)
	validator := v.Clone()
	validator.SetPublicKey([48]byte(bls.CompressPublicKey(key.PublicKey())))
	s.SetValidatorAtIndex(1, validator)
	for _, att := range []*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
		att.AttestingIndices = solid.NewRawUint64List(2048, []uint64{1})
		domain, err := s.GetDomain(s.BeaconConfig().DomainBeaconAttester, att.Data.Target.Epoch)
		require.NoError(t, err)
		root, err := fork.ComputeSigningRoot(att.Data, domain)
		require.NoError(t, err)
		copy(att.Signature[:], key.Sign(root[:]).Bytes())
	}
	return store, s, slashing
}

func TestColdJustifiedStateReplayedOnce(t *testing.T) {
	for _, tc := range []struct {
		name  string
		valid bool
	}{
		{"valid signature", true},
		{"invalid signature", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, s, slashing := signedAttesterSlashingFixture(t)
			if !tc.valid {
				slashing.Attestation_2.Data.BeaconBlockRoot = common.Hash{3}
			}
			replays := 0
			store.forkGraph = slashingStateGraph{replay: func() *state.CachingBeaconState {
				replays++
				return s
			}}
			err := store.OnAttesterSlashing(slashing, false, false)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, "invalid aggregate signature")
			}
			require.Equal(t, 1, replays)
			require.Equal(t, tc.valid, store.operationsPool.AttesterSlashingsPool.Has(pool.ComputeKeyForAttesterSlashing(slashing)))
		})
	}
}

func TestAttesterSlashingRejectsInvalidSignatureOnSyncedHead(t *testing.T) {
	for _, tc := range []struct {
		name    string
		corrupt func(*cltypes.AttesterSlashing)
	}{
		{"first attestation", func(s *cltypes.AttesterSlashing) { s.Attestation_1.Data.BeaconBlockRoot = common.Hash{3} }},
		{"second attestation", func(s *cltypes.AttesterSlashing) { s.Attestation_2.Data.BeaconBlockRoot = common.Hash{3} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, s, slashing := signedAttesterSlashingFixture(t)
			tc.corrupt(slashing)
			require.NoError(t, store.syncedDataManager.OnOwnedHeadStateWithBlockRoot(s, common.Hash{1}))

			require.EqualError(t, store.OnAttesterSlashing(slashing, false, false), "invalid aggregate signature")
			require.False(t, store.operationsPool.AttesterSlashingsPool.Has(pool.ComputeKeyForAttesterSlashing(slashing)))
			require.False(t, store.isUnequivocating(1))
		})
	}
}

func TestAttesterSlashingRechecksHeadBeforeStoring(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*testing.T, *state.CachingBeaconState)
		want   string
	}{
		{"fork domain", func(_ *testing.T, s *state.CachingBeaconState) {
			s.SetFork(&cltypes.Fork{CurrentVersion: common.Bytes4{1}})
		}, "invalid aggregate signature"},
		{"validator key", func(t *testing.T, s *state.CachingBeaconState) {
			key, err := bls.GenerateKey()
			require.NoError(t, err)
			view, err := s.ValidatorForValidatorIndex(1)
			require.NoError(t, err)
			validator := view.Clone()
			validator.SetPublicKey([48]byte(bls.CompressPublicKey(key.PublicKey())))
			s.SetValidatorAtIndex(1, validator)
		}, "invalid aggregate signature"},
		{"not slashable", func(t *testing.T, s *state.CachingBeaconState) {
			require.NoError(t, s.SetValidatorSlashed(1, true))
		}, "no slashable validators in intersection"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, s, slashing := signedAttesterSlashingFixture(t)
			headRoot := common.Hash{1}
			require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, headRoot))
			intersection, err := attesterSlashingIntersection(slashing)
			require.NoError(t, err)
			inputs, done, err := store.prepareAttesterSlashing(slashing, intersection, false, false)
			require.NoError(t, err)
			require.False(t, done)
			require.NotNil(t, inputs)
			require.NoError(t, inputs.verify(slashing))

			tc.change(t, s)
			require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, headRoot))
			require.EqualError(t, store.finishAttesterSlashing(slashing, intersection, inputs, false), tc.want)
			require.False(t, store.operationsPool.AttesterSlashingsPool.Has(pool.ComputeKeyForAttesterSlashing(slashing)))
		})
	}
}

func TestAttesterSlashingSkipsReverifyOnUnchangedInputs(t *testing.T) {
	store, s, slashing := signedAttesterSlashingFixture(t)
	headRoot := common.Hash{1}
	require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, headRoot))
	intersection, err := attesterSlashingIntersection(slashing)
	require.NoError(t, err)
	inputs, done, err := store.prepareAttesterSlashing(slashing, intersection, false, false)
	require.NoError(t, err)
	require.False(t, done)
	require.NoError(t, inputs.verify(slashing))

	// The republish keeps the signing inputs equal but changes the head publication, so
	// only a repeated BLS pass would see the corrupted signature.
	slashing.Attestation_1.Signature = slashing.Attestation_2.Signature
	require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, headRoot))
	require.NoError(t, store.finishAttesterSlashing(slashing, intersection, inputs, false))
	require.True(t, store.operationsPool.AttesterSlashingsPool.Has(pool.ComputeKeyForAttesterSlashing(slashing)))
}

func TestAttesterSlashingTakesMutexBeforeStoreLock(t *testing.T) {
	store, s, slashing := signedAttesterSlashingFixture(t)
	require.NoError(t, store.syncedDataManager.OnOwnedHeadStateWithBlockRoot(s, common.Hash{1}))
	// Hold the read lock, not the write lock: OnAttesterSlashing takes f.mu.RLock for the
	// seen-index check before attesterSlashingMu, so a write lock stalls the worker before
	// the mutex is taken. A read lock lets that check through and blocks the later write lock.
	result := make(chan error, 1)
	func() {
		store.mu.RLock()
		defer store.mu.RUnlock()
		go func() { result <- store.OnAttesterSlashing(slashing, false, false) }()
		assert.Eventually(t, func() bool {
			if store.attesterSlashingMu.TryLock() {
				store.attesterSlashingMu.Unlock()
				return false
			}
			return true
		}, time.Second, time.Millisecond)
	}()
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("attester slashing worker did not finish")
	}
}

func TestAttesterSlashingConcurrentSubmissionsStoreOnce(t *testing.T) {
	store, s, slashing := signedAttesterSlashingFixture(t)
	require.NoError(t, store.syncedDataManager.OnOwnedHeadStateWithBlockRoot(s, common.Hash{1}))
	const submissions = 8
	start := make(chan struct{})
	results := make(chan error, submissions)
	for range submissions {
		go func() {
			<-start
			results <- store.OnAttesterSlashing(slashing, false, false)
		}()
	}
	close(start)
	var stored int
	for range submissions {
		err := <-results
		if errors.Is(err, ErrIgnore) {
			continue
		}
		require.NoError(t, err)
		stored++
	}
	require.Equal(t, 1, stored)
	require.Len(t, store.operationsPool.AttesterSlashingsPool.Raw(), 1)
}

// The test path processes the slashing, which writes the equivocating set. It must not run
// under the fork-choice read lock, or concurrent calls race on that set.
func TestAttesterSlashingTestPathTakesWriteLock(t *testing.T) {
	store, s, slashing := signedAttesterSlashingFixture(t)
	require.NoError(t, store.syncedDataManager.OnOwnedHeadStateWithBlockRoot(s, common.Hash{1}))

	const submissions = 8
	start := make(chan struct{})
	results := make(chan error, submissions)
	for range submissions {
		go func() {
			<-start
			results <- store.OnAttesterSlashing(slashing, true, false)
		}()
	}
	close(start)
	accepted := 0
	for range submissions {
		err := <-results
		if errors.Is(err, ErrIgnore) {
			continue
		}
		require.NoError(t, err)
		accepted++
	}
	require.LessOrEqual(t, accepted, 1, "at most one call may process the slashing")
	require.True(t, store.isUnequivocating(1))
	require.Len(t, store.operationsPool.AttesterSlashingsPool.Raw(), 1)
}

type blockSlashingFixture struct {
	name string
	load func() ([]*cltypes.SignedBeaconBlock, *state.CachingBeaconState, *state.CachingBeaconState)
	// The electra fixture blocks carry transactions the payload checks cannot decode, so they are imported without
	// them and without full validation.
	fullValidation bool
}

var blockSlashingFixtures = []blockSlashingFixture{
	{name: "phase0", load: tests.GetPhase0Random, fullValidation: true},
	{name: "capella", load: tests.GetCapellaRandom, fullValidation: true},
	{name: "electra", load: tests.GetElectraRandom},
}

func newBlockSlashingStore(t *testing.T, fixture blockSlashingFixture, serial bool) (*overlapTestStore, *cltypes.SignedBeaconBlock, []uint64) {
	t.Helper()
	blocks, anchor, _ := fixture.load()
	block := blocks[0]
	if !fixture.fullValidation {
		block.Block.Body.ExecutionPayload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
		block.Block.Body.ExecutionPayload.BlobGasUsed = 0
		block.Block.Body.BlobKzgCommitments = solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48)
	}
	require.Positive(t, block.Block.Body.AttesterSlashings.Len())
	intersection, err := attesterSlashingIntersection(block.Block.Body.AttesterSlashings.Get(0))
	require.NoError(t, err)
	test := newOverlapTestStore(t, anchor, newReturningEngine(t, execution_client.PayloadStatusValidated, nil), serial)
	return test, block, intersection
}

func requireEquivocating(t *testing.T, store *ForkChoiceStore, indices []uint64, want bool) {
	t.Helper()
	store.mu.RLock()
	defer store.mu.RUnlock()
	for _, index := range indices {
		require.Equal(t, want, store.isUnequivocating(index), "validator %d", index)
	}
}

// Staged sync and the block publishing API import blocks through OnBlock only, so OnBlock must apply the attester
// slashings of the block.
func TestOnBlockMarksAttesterSlashingIndicesEquivocating(t *testing.T) {
	for _, fixture := range blockSlashingFixtures {
		for _, fullValidation := range slices.Compact([]bool{false, fixture.fullValidation}) {
			for _, serial := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/fullValidation=%t/serial=%t", fixture.name, fullValidation, serial), func(t *testing.T) {
					test, block, intersection := newBlockSlashingStore(t, fixture, serial)
					requireEquivocating(t, test.store, intersection, false)

					importOverlapBlockWithValidation(t, test, block, fullValidation)

					requireEquivocating(t, test.store, intersection, true)
					slashing := block.Block.Body.AttesterSlashings.Get(0)
					require.ErrorIs(t, test.store.OnAttesterSlashing(slashing, false, false), ErrIgnore)
					require.Error(t, test.store.OnAttesterSlashing(slashing, false, true))
					require.Empty(t, test.store.operationsPool.AttesterSlashingsPool.Raw())
				})
			}
		}
	}
}

func TestOnBlockMarksAttesterSlashingIndicesNotYetEquivocating(t *testing.T) {
	test, block, intersection := newBlockSlashingStore(t, blockSlashingFixtures[0], false)
	test.store.mu.Lock()
	test.store.setUnequivocating(intersection[0])
	test.store.mu.Unlock()

	importOverlapBlock(t, test, block)

	requireEquivocating(t, test.store, intersection, true)
}

func TestRejectedBlockLeavesAttesterSlashingIndicesUnmarked(t *testing.T) {
	for _, fixture := range blockSlashingFixtures {
		t.Run(fixture.name, func(t *testing.T) {
			test, block, intersection := newBlockSlashingStore(t, fixture, false)
			slashing := block.Block.Body.AttesterSlashings.Get(0)
			slashing.Attestation_2.Data = slashing.Attestation_1.Data

			tickOverlapStore(test, block)
			require.Error(t, test.store.OnBlock(t.Context(), block, true, false, false))

			requireEquivocating(t, test.store, intersection, false)
		})
	}
}

// The justified state still holds the validators of a recent slashing as unslashed, so only the equivocating set keeps
// their votes out of the weights.
func TestOnBlockAttesterSlashingRemovesVoteWeight(t *testing.T) {
	for _, fixture := range blockSlashingFixtures {
		t.Run(fixture.name, func(t *testing.T) {
			test, block, intersection := newBlockSlashingStore(t, fixture, false)
			root := importOverlapBlockWithValidation(t, test, block, fixture.fullValidation)
			store := test.store
			justified := store.justifiedCheckpoint.Load().(solid.Checkpoint)
			cs, err := store.getCheckpointState(justified)
			require.NoError(t, err)
			honest := -1
			for index := 0; index < cs.validatorSetSize && honest < 0; index++ {
				if readFromBitset(cs.actives, index) && !readFromBitset(cs.slasheds, index) && !slices.Contains(intersection, uint64(index)) {
					honest = index
				}
			}
			require.GreaterOrEqual(t, honest, 0)
			for _, index := range intersection {
				require.True(t, readFromBitset(cs.actives, int(index)), "validator %d", index)
				require.False(t, readFromBitset(cs.slasheds, int(index)), "validator %d", index)
			}

			store.mu.Lock()
			defer store.mu.Unlock()
			vote := LatestMessage{Epoch: state.GetEpochAtSlot(store.beaconCfg, block.Block.Slot), Root: root}
			for _, index := range append(slices.Clone(intersection), uint64(honest)) {
				store.setLatestMessage(index, vote)
			}
			node := ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusPending}
			require.Equal(t, cs.balances[honest], newWeightStoreFromCheckpointState(store, cs).GetAttestationScore(node))
		})
	}
}

func TestBlockAndGossipAttesterSlashingsConcurrently(t *testing.T) {
	test, block, intersection := newBlockSlashingStore(t, blockSlashingFixtures[0], false)
	slashing := block.Block.Body.AttesterSlashings.Get(0)
	tickOverlapStore(test, block)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 20 {
				_ = test.store.OnAttesterSlashing(slashing, false, false)
				_, _, _ = test.store.GetHead(nil)
			}
		})
	}
	require.NoError(t, test.store.OnBlock(t.Context(), block, true, true, false))
	wg.Wait()

	requireEquivocating(t, test.store, intersection, true)
}
