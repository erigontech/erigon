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
	"github.com/erigontech/erigon/cl/clparams"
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
		{"already slashed", func(t *testing.T, s *state.CachingBeaconState) {
			require.NoError(t, s.SetValidatorSlashed(1, true))
		}, ErrAttesterSlashingAlreadySlashed.Error()},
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
	// The electra fixture payloads carry transactions the blob check of newPayload cannot decode.
	newPayload bool
	// The phase0 and capella fixture blocks start an epoch, so they are always imported serially.
	overlapped bool
}

var blockSlashingFixtures = []blockSlashingFixture{
	{name: "phase0", load: tests.GetPhase0Random, newPayload: true},
	{name: "capella", load: tests.GetCapellaRandom, newPayload: true},
	{name: "electra", load: tests.GetElectraRandom, overlapped: true},
}

func (f blockSlashingFixture) serialModes() []bool {
	if f.overlapped {
		return []bool{false, true}
	}
	return []bool{true}
}

func newBlockSlashingStore(t *testing.T, fixture blockSlashingFixture, serial bool) (*overlapTestStore, *cltypes.SignedBeaconBlock, []uint64) {
	t.Helper()
	blocks, anchor, _ := fixture.load()
	block := blocks[0]
	require.Positive(t, block.Block.Body.AttesterSlashings.Len())
	intersection, err := attesterSlashingIntersection(block.Block.Body.AttesterSlashings.Get(0))
	require.NoError(t, err)
	test := newOverlapTestStore(t, anchor, newReturningEngine(t, execution_client.PayloadStatusValidated, nil), serial)
	return test, block, intersection
}

// importBlockSlashingBlock imports the block without publishing it as the head.
func importBlockSlashingBlock(t *testing.T, test *overlapTestStore, fixture blockSlashingFixture, block *cltypes.SignedBeaconBlock, fullValidation bool) common.Hash {
	t.Helper()
	tickOverlapStore(test, block)
	require.NoError(t, test.store.OnBlock(t.Context(), block, fixture.newPayload, fullValidation, false))
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	return root
}

func requireEquivocating(t *testing.T, store *ForkChoiceStore, indices []uint64, want bool) {
	t.Helper()
	store.mu.RLock()
	defer store.mu.RUnlock()
	for _, index := range indices {
		require.Equal(t, want, store.isUnequivocating(index), "validator %d", index)
	}
}

// The imported block is not published as the head, so it is off the head chain and its slashed validators are still
// slashable on the head state.
func TestOnBlockMarksAttesterSlashingIndicesEquivocating(t *testing.T) {
	for _, fixture := range blockSlashingFixtures {
		for _, fullValidation := range []bool{false, true} {
			for _, serial := range fixture.serialModes() {
				t.Run(fmt.Sprintf("%s/fullValidation=%t/serial=%t", fixture.name, fullValidation, serial), func(t *testing.T) {
					test, block, intersection := newBlockSlashingStore(t, fixture, serial)
					requireEquivocating(t, test.store, intersection, false)
					operations := make(chan *beaconevents.EventStream, 16)
					subscription := test.store.emitters.Operation().Subscribe(operations)
					defer subscription.Unsubscribe()

					importBlockSlashingBlock(t, test, fixture, block, fullValidation)

					requireEquivocating(t, test.store, intersection, true)
					slashing := block.Block.Body.AttesterSlashings.Get(0)
					slashings := test.store.operationsPool.AttesterSlashingsPool
					require.Equal(t, 1, slashings.Len())
					require.True(t, slashings.Has(pool.ComputeKeyForAttesterSlashing(slashing)))
					require.Empty(t, operations)
					require.Equal(t, test.graph.AnchorRoot(), test.manager.HeadRoot())
					for _, copy := range []*cltypes.AttesterSlashing{slashing, swappedAttesterSlashing(slashing)} {
						require.ErrorIs(t, test.store.OnAttesterSlashing(copy, false, false), ErrIgnore)
						require.ErrorIs(t, test.store.OnAttesterSlashing(copy, false, true), ErrIgnore)
					}
					require.Equal(t, 1, slashings.Len())
				})
			}
		}
	}
}

func TestOnBlockMarksAttesterSlashingIndicesNotYetEquivocating(t *testing.T) {
	test, block, intersection := newBlockSlashingStore(t, blockSlashingFixtures[0], true)
	test.store.mu.Lock()
	test.store.setUnequivocating(intersection[0])
	test.store.mu.Unlock()

	importOverlapBlock(t, test, block)

	requireEquivocating(t, test.store, intersection, true)
}

func swappedAttesterSlashing(slashing *cltypes.AttesterSlashing) *cltypes.AttesterSlashing {
	return &cltypes.AttesterSlashing{Attestation_1: slashing.Attestation_2, Attestation_2: slashing.Attestation_1}
}

func TestOnBlockDoesNotPoolAttesterSlashingOfSeenIndices(t *testing.T) {
	test, block, intersection := newBlockSlashingStore(t, blockSlashingFixtures[0], true)
	test.store.mu.Lock()
	test.store.markAttesterSlashingIndicesSeen(intersection)
	test.store.mu.Unlock()

	importOverlapBlock(t, test, block)

	requireEquivocating(t, test.store, intersection, false)
	require.Zero(t, test.store.operationsPool.AttesterSlashingsPool.Len())
}

// A gossip copy rejected on a head that has already slashed the validators marks them equivocating, but not seen.
func TestOnBlockPoolsAttesterSlashingOfEquivocatingUnseenIndices(t *testing.T) {
	test, block, intersection := newBlockSlashingStore(t, blockSlashingFixtures[0], true)
	test.store.mu.Lock()
	for _, index := range intersection {
		test.store.setUnequivocating(index)
	}
	test.store.mu.Unlock()

	importOverlapBlock(t, test, block)

	slashing := block.Block.Body.AttesterSlashings.Get(0)
	require.True(t, test.store.operationsPool.AttesterSlashingsPool.Has(pool.ComputeKeyForAttesterSlashing(slashing)))
	require.ErrorIs(t, test.store.OnAttesterSlashing(swappedAttesterSlashing(slashing), false, false), ErrIgnore)
}

// The test clears the equivocating marks, because they also ignore a copy whose validators are all slashed on the head.
// Only the seen set is left to keep the copy from the signature check.
func TestGossipCopyOfBlockAttesterSlashingIsIgnoredOnSlashedHead(t *testing.T) {
	for _, fixture := range blockSlashingFixtures {
		t.Run(fixture.name, func(t *testing.T) {
			test, block, _ := newBlockSlashingStore(t, fixture, true)
			root := importBlockSlashingBlock(t, test, fixture, block, true)
			publishOverlapHead(t, test, root)
			test.store.equivocatingIndicies = nil

			slashing := block.Block.Body.AttesterSlashings.Get(0)
			require.ErrorIs(t, test.store.OnAttesterSlashing(swappedAttesterSlashing(slashing), false, false), ErrIgnore)
		})
	}
}

// The slashing of the rejected block is valid, so only the order of the block validation and the marking keeps the
// store unchanged.
func TestRejectedBlockLeavesAttesterSlashingIndicesUnmarked(t *testing.T) {
	for _, fixture := range blockSlashingFixtures {
		for _, serial := range fixture.serialModes() {
			t.Run(fmt.Sprintf("%s/serial=%t", fixture.name, serial), func(t *testing.T) {
				test, block, intersection := newBlockSlashingStore(t, fixture, serial)
				block.Block.StateRoot = common.Hash{0xff}

				tickOverlapStore(test, block)
				require.ErrorIs(t, test.store.OnBlock(t.Context(), block, fixture.newPayload, true, false), ErrBlockInvalid)

				requireEquivocating(t, test.store, intersection, false)
				require.False(t, test.store.allAttesterSlashingIndicesSeen(intersection))
				require.Zero(t, test.store.operationsPool.AttesterSlashingsPool.Len())
			})
		}
	}
}

type justifiedStateForkGraph struct {
	productionTestForkGraph
	root    common.Hash
	state   *state.CachingBeaconState
	replays int
}

func (g *justifiedStateForkGraph) ReplayState(root common.Hash) (*state.CachingBeaconState, error) {
	if root == g.root {
		g.replays++
		return g.state, nil
	}
	return g.productionTestForkGraph.ReplayState(root)
}

// importBlockSlashingInvalidOnJustifiedState imports a block whose slashing verifies on the head state, but not on the
// justified state, which has another fork version.
func importBlockSlashingInvalidOnJustifiedState(t *testing.T, fixture blockSlashingFixture, serial bool) (*overlapTestStore, *cltypes.SignedBeaconBlock, []uint64, *justifiedStateForkGraph) {
	t.Helper()
	test, block, intersection := newBlockSlashingStore(t, fixture, serial)
	anchorRoot := test.graph.AnchorRoot()
	require.Equal(t, anchorRoot, test.store.justifiedCheckpoint.Load().(solid.Checkpoint).Root)
	justified, err := test.store.GetStateAtBlockRoot(anchorRoot)
	require.NoError(t, err)
	slashing := block.Block.Body.AttesterSlashings.Get(0)
	headInputs, err := attesterSlashingInputs(justified, slashing, block.Version())
	require.NoError(t, err)
	require.NoError(t, headInputs.verify(slashing))
	justified.SetFork(&cltypes.Fork{PreviousVersion: common.Bytes4{0xde, 0xad}, CurrentVersion: common.Bytes4{0xbe, 0xef}})
	graph := &justifiedStateForkGraph{productionTestForkGraph: test.store.forkGraph.(productionTestForkGraph), root: anchorRoot, state: justified}
	test.store.forkGraph = graph

	importBlockSlashingBlock(t, test, fixture, block, true)
	return test, block, intersection, graph
}

// The block transition checks the slashing against the block's pre-state, but on_attester_slashing checks it against
// the justified state. Here only the justified state has another fork version, so the signatures verify on the head
// state and not on the justified state: the block is still imported, and the slashing leaves the store unchanged.
func TestOnBlockSkipsAttesterSlashingInvalidOnJustifiedState(t *testing.T) {
	for _, fixture := range blockSlashingFixtures {
		for _, serial := range fixture.serialModes() {
			t.Run(fmt.Sprintf("%s/serial=%t", fixture.name, serial), func(t *testing.T) {
				test, _, intersection, graph := importBlockSlashingInvalidOnJustifiedState(t, fixture, serial)

				require.Positive(t, graph.replays)
				require.Equal(t, test.graph.AnchorRoot(), test.manager.HeadRoot())
				requireEquivocating(t, test.store, intersection, false)
				require.False(t, test.store.allAttesterSlashingIndicesSeen(intersection))
				require.Zero(t, test.store.operationsPool.AttesterSlashingsPool.Len())
			})
		}
	}
}

func corruptedAttesterSlashing(slashing *cltypes.AttesterSlashing) *cltypes.AttesterSlashing {
	corrupted := swappedAttesterSlashing(slashing)
	first := *corrupted.Attestation_1
	first.Signature = corrupted.Attestation_2.Signature
	corrupted.Attestation_1 = &first
	return corrupted
}

// The head slashes all validators of the intersection but one, which is not active yet, so a late gossip copy slashes
// nothing. The peer is not at fault, and a copy that can slash after a reorg must still be accepted.
func TestGossipCopyOfBlockAttesterSlashingInvalidOnJustifiedState(t *testing.T) {
	for _, fixture := range blockSlashingFixtures {
		t.Run(fixture.name, func(t *testing.T) {
			test, block, intersection, _ := importBlockSlashingInvalidOnJustifiedState(t, fixture, true)
			store, slashing := test.store, block.Block.Body.AttesterSlashings.Get(0)
			anchor, err := test.graph.ReplayState(test.graph.AnchorRoot())
			require.NoError(t, err)
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			head, err := store.GetStateAtBlockRoot(root)
			require.NoError(t, err)
			require.NoError(t, head.SetValidatorSlashed(int(intersection[0]), false))
			require.NoError(t, head.SetActivationEpochForValidatorAtIndex(int(intersection[0]), head.BeaconConfig().FarFutureEpoch))
			require.NoError(t, test.manager.OnOwnedHeadStateWithBlockRoot(head, root))

			for _, copy := range []*cltypes.AttesterSlashing{slashing, swappedAttesterSlashing(slashing), corruptedAttesterSlashing(slashing)} {
				require.ErrorIs(t, store.OnAttesterSlashing(copy, false, false), ErrIgnore)
			}
			requireEquivocating(t, store, intersection, false)
			require.ErrorIs(t, store.OnAttesterSlashing(slashing, false, true), errAttesterSlashingNotSlashable)
			require.Zero(t, store.operationsPool.AttesterSlashingsPool.Len())

			require.NoError(t, test.manager.OnHeadStateWithBlockRoot(anchor, test.graph.AnchorRoot()))
			require.EqualError(t, store.OnAttesterSlashing(corruptedAttesterSlashing(slashing), false, false), "invalid aggregate signature")
			require.NoError(t, store.OnAttesterSlashing(slashing, false, false))
			require.Equal(t, 1, store.operationsPool.AttesterSlashingsPool.Len())
		})
	}
}

func unappliedBlockSlashingFixture(t *testing.T) (*ForkChoiceStore, *state.CachingBeaconState, *cltypes.AttesterSlashing) {
	t.Helper()
	store, s, slashing := signedAttesterSlashingFixture(t)
	justified, err := s.Copy()
	require.NoError(t, err)
	justified.SetFork(&cltypes.Fork{PreviousVersion: common.Bytes4{0xde, 0xad}, CurrentVersion: common.Bytes4{0xbe, 0xef}})
	store.forkGraph = slashingStateGraph{current: justified}
	store.mu.Lock()
	defer store.mu.Unlock()
	require.EqualError(t, store.onBlockAttesterSlashingLocked(slashing, clparams.Phase0Version), "invalid aggregate signature")
	return store, s, slashing
}

func TestGossipCopyOfUnappliedBlockAttesterSlashingWhileSyncing(t *testing.T) {
	store, s, slashing := unappliedBlockSlashingFixture(t)
	require.True(t, store.syncedDataManager.Syncing())
	require.ErrorIs(t, store.OnAttesterSlashing(slashing, false, false), ErrIgnore)

	require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, common.Hash{1}))
	require.NoError(t, store.OnAttesterSlashing(slashing, false, false))
}

// The head is on a branch whose registry does not have a signer outside the intersection yet.
func TestGossipCopyOfUnappliedBlockAttesterSlashingWithUnknownSigner(t *testing.T) {
	store, s, slashing := unappliedBlockSlashingFixture(t)
	require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, common.Hash{1}))
	first, second := *slashing.Attestation_1, *slashing.Attestation_2
	first.AttestingIndices = solid.NewRawUint64List(2048, []uint64{1, uint64(s.ValidatorLength())})
	for _, copy := range []*cltypes.AttesterSlashing{
		{Attestation_1: &first, Attestation_2: &second},
		{Attestation_1: &second, Attestation_2: &first},
	} {
		require.ErrorIs(t, store.OnAttesterSlashing(copy, false, false), ErrIgnore)
		require.NotErrorIs(t, store.OnAttesterSlashing(copy, false, true), ErrIgnore)
	}
}

// The slashed head is published while the signatures of the gossip copy are verified.
func TestGossipCopyOfUnappliedBlockAttesterSlashingDuringHeadChange(t *testing.T) {
	store, s, slashing := unappliedBlockSlashingFixture(t)
	require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, common.Hash{1}))
	intersection, err := attesterSlashingIntersection(slashing)
	require.NoError(t, err)
	inputs, done, err := store.prepareAttesterSlashing(slashing, intersection, false, false)
	require.NoError(t, err)
	require.False(t, done)
	require.NoError(t, s.SetActivationEpochForValidatorAtIndex(1, s.BeaconConfig().FarFutureEpoch))
	require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, common.Hash{2}))

	require.ErrorIs(t, store.finishAttesterSlashing(slashing, intersection, inputs, false), ErrIgnore)
	require.ErrorIs(t, store.finishAttesterSlashing(slashing, intersection, inputs, true), errAttesterSlashingNotSlashable)
}

func TestBlockAttesterSlashingNotAppliedLeavesStoreUnchanged(t *testing.T) {
	for _, tc := range []struct {
		name    string
		setup   func(*ForkChoiceStore, *cltypes.AttesterSlashing)
		wantErr string
	}{
		{"no justified state", func(store *ForkChoiceStore, _ *cltypes.AttesterSlashing) {
			store.justifiedCheckpoint.Store(solid.Checkpoint{Root: common.Hash{0xff}})
		}, "no state accessible"},
		{"justified state fails to load", func(store *ForkChoiceStore, _ *cltypes.AttesterSlashing) {
			store.forkGraph = &failingCheckpointStateForkGraph{ForkGraph: store.forkGraph}
		}, "checkpoint state unavailable"},
		{"empty intersection", func(_ *ForkChoiceStore, slashing *cltypes.AttesterSlashing) {
			slashing.Attestation_2.AttestingIndices = solid.NewRawUint64List(1, []uint64{slashing.Attestation_2.AttestingIndices.Get(0) + 1<<32})
		}, ErrAttesterSlashingEmptyIntersection.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test, block, intersection := newBlockSlashingStore(t, blockSlashingFixtures[0], true)
			store, slashing := test.store, block.Block.Body.AttesterSlashings.Get(0)
			store.mu.Lock()
			tc.setup(store, slashing)
			err := store.onBlockAttesterSlashingLocked(slashing, block.Version())
			store.mu.Unlock()

			require.ErrorContains(t, err, tc.wantErr)
			requireEquivocating(t, store, intersection, false)
			require.False(t, store.allAttesterSlashingIndicesSeen(intersection))
			require.Zero(t, store.operationsPool.AttesterSlashingsPool.Len())
		})
	}
}

func TestRejectedAttesterSlashingDoesNotSuppressValidOne(t *testing.T) {
	for _, tc := range []struct {
		name          string
		validateKnown bool
		repeated      error
	}{
		{"gossip", false, ErrIgnore},
		{"api", true, ErrAttesterSlashingAlreadySlashed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, s, slashing := signedAttesterSlashingFixture(t)
			setSlashed := func(slashed bool) {
				require.NoError(t, s.SetValidatorSlashed(1, slashed))
				require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, common.Hash{1}))
			}

			events := make(chan *beaconevents.EventStream, 2)
			defer store.emitters.Operation().Subscribe(events).Unsubscribe()

			setSlashed(true)
			require.ErrorIs(t, store.OnAttesterSlashing(slashing, false, tc.validateKnown), ErrAttesterSlashingAlreadySlashed)
			require.ErrorIs(t, store.OnAttesterSlashing(slashing, false, tc.validateKnown), tc.repeated)
			require.True(t, store.isUnequivocating(1))
			require.Empty(t, events)

			setSlashed(false)
			require.NoError(t, store.OnAttesterSlashing(slashing, false, tc.validateKnown))
			require.True(t, store.operationsPool.AttesterSlashingsPool.Has(pool.ComputeKeyForAttesterSlashing(slashing)))
			require.Equal(t, beaconevents.OpAttesterSlashing, (<-events).Event)
			require.ErrorIs(t, store.OnAttesterSlashing(slashing, false, tc.validateKnown), ErrIgnore)
		})
	}
}

func TestAttesterSlashingOfNotSlashableValidators(t *testing.T) {
	withdrawn := func(t *testing.T, s *state.CachingBeaconState, index int) {
		require.NoError(t, s.SetWithdrawableEpochForValidatorAtIndex(index, 0))
	}
	notActivated := func(t *testing.T, s *state.CachingBeaconState, index int) {
		require.NoError(t, s.SetActivationEpochForValidatorAtIndex(index, s.BeaconConfig().FarFutureEpoch))
	}
	slashed := func(t *testing.T, s *state.CachingBeaconState, index int) {
		require.NoError(t, s.SetValidatorSlashed(index, true))
	}
	for _, tc := range []struct {
		name          string
		first, second func(*testing.T, *state.CachingBeaconState, int)
		want          error
	}{
		{"all slashed", slashed, slashed, ErrAttesterSlashingAlreadySlashed},
		{"withdrawn", withdrawn, withdrawn, errAttesterSlashingNotSlashable},
		{"not activated", notActivated, notActivated, errAttesterSlashingNotSlashable},
		{"slashed and withdrawn", slashed, withdrawn, errAttesterSlashingNotSlashable},
		{"withdrawn and slashed", withdrawn, slashed, errAttesterSlashingNotSlashable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, s, slashing := attesterSlashingFixture(t, false)
			require.NoError(t, s.SetValidatorSlashed(0, false))
			tc.first(t, s, 0)
			tc.second(t, s, 1)
			require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, common.Hash{1}))

			for range 2 {
				require.ErrorIs(t, store.OnAttesterSlashing(slashing, true, true), tc.want)
			}
			require.Zero(t, store.operationsPool.AttesterSlashingsPool.Len())
		})
	}
}

// A corrupted signature shows whether a copy reaches the signature check: the check would reject it.
func TestGossipAttesterSlashingOfSlashedValidatorIsVerifiedOnce(t *testing.T) {
	for _, tc := range []struct {
		name    string
		syncing bool
	}{
		{"synced", false},
		{"syncing", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, s, slashing := signedAttesterSlashingFixture(t)
			publish := func(slashed bool) {
				require.NoError(t, s.SetValidatorSlashed(1, slashed))
				if !tc.syncing {
					require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, common.Hash{1}))
				}
			}
			corrupted := corruptedAttesterSlashing(slashing)

			publish(true)
			require.EqualError(t, store.OnAttesterSlashing(corrupted, false, false), "invalid aggregate signature")
			require.ErrorIs(t, store.OnAttesterSlashing(slashing, false, false), ErrAttesterSlashingAlreadySlashed)
			require.ErrorIs(t, store.OnAttesterSlashing(corrupted, false, false), ErrIgnore)
			require.EqualError(t, store.OnAttesterSlashing(corrupted, false, true), "invalid aggregate signature")

			publish(false)
			require.EqualError(t, store.OnAttesterSlashing(corrupted, false, false), "invalid aggregate signature")
			require.NoError(t, store.OnAttesterSlashing(slashing, false, false))
		})
	}
}

func TestBlockAttesterSlashingAppliedOnJustifiedState(t *testing.T) {
	test, block, intersection := newBlockSlashingStore(t, blockSlashingFixtures[0], true)
	store, slashing := test.store, block.Block.Body.AttesterSlashings.Get(0)
	store.mu.Lock()
	err := store.onBlockAttesterSlashingLocked(slashing, block.Version())
	store.mu.Unlock()

	require.NoError(t, err)
	requireEquivocating(t, store, intersection, true)
	require.Equal(t, 1, store.operationsPool.AttesterSlashingsPool.Len())
}

// A block slashing checked against a justified state from before Electra keeps the Electra indices limit. The config of
// the justified state has a limit of one index per committee, so two indices are over its own limit.
func TestOnBlockAttesterSlashingIndicesLimitFollowsTheBlockFork(t *testing.T) {
	blocks, _, _ := tests.GetElectraRandom()
	test, block, _ := newBlockSlashingStore(t, blockSlashingFixtures[2], false)
	block.Block.Body.AttesterSlashings = blocks[1].Block.Body.AttesterSlashings
	intersection, err := attesterSlashingIntersection(block.Block.Body.AttesterSlashings.Get(0))
	require.NoError(t, err)
	anchorRoot := test.graph.AnchorRoot()
	anchor, err := test.store.GetStateAtBlockRoot(anchorRoot)
	require.NoError(t, err)
	electraCfg := *anchor.BeaconConfig()
	electraCfg.AltairForkEpoch, electraCfg.BellatrixForkEpoch, electraCfg.CapellaForkEpoch, electraCfg.DenebForkEpoch, electraCfg.ElectraForkEpoch = 0, 0, 0, 0, 0
	test.store.beaconCfg = &electraCfg
	justifiedCfg := electraCfg
	justifiedCfg.MaxValidatorsPerCommittee = 1
	justified := state.New(&justifiedCfg)
	require.NoError(t, anchor.CopyInto(justified))
	justified.SetVersion(clparams.DenebVersion)
	require.Greater(t, uint64(len(intersection)), state.MaxIndexedAttestationIndices(&justifiedCfg, justified.Version()))
	require.NoError(t, test.manager.OnOwnedHeadStateWithBlockRoot(justified, anchorRoot))

	importBlockSlashingBlock(t, test, blockSlashingFixtures[2], block, false)

	requireEquivocating(t, test.store, intersection, true)
}

// The justified state still holds the validators of a recent slashing as unslashed, so only the equivocating set keeps
// their votes out of the weights.
func TestOnBlockAttesterSlashingRemovesVoteWeight(t *testing.T) {
	for _, fixture := range blockSlashingFixtures {
		t.Run(fixture.name, func(t *testing.T) {
			test, block, intersection := newBlockSlashingStore(t, fixture, !fixture.overlapped)
			root := importBlockSlashingBlock(t, test, fixture, block, true)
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
	test, block, intersection := newBlockSlashingStore(t, blockSlashingFixtures[0], true)
	slashing := block.Block.Body.AttesterSlashings.Get(0)
	tickOverlapStore(test, block)
	errs := make(chan error, 4*20*2)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 20 {
				if err := test.store.OnAttesterSlashing(slashing, false, false); !errors.Is(err, ErrIgnore) {
					errs <- err
				}
				if _, _, err := test.store.GetHead(nil); err != nil {
					errs <- err
				}
			}
		})
	}
	require.NoError(t, test.store.OnBlock(t.Context(), block, true, true, false))
	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}
	requireEquivocating(t, test.store, intersection, true)
	require.Equal(t, 1, test.store.operationsPool.AttesterSlashingsPool.Len())
}

func TestRepeatedRejectedAttesterSlashingKeepsCachedHead(t *testing.T) {
	store, s, slashing := signedAttesterSlashingFixture(t)
	require.NoError(t, s.SetValidatorSlashed(1, true))
	require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, common.Hash{1}))

	require.ErrorIs(t, store.OnAttesterSlashing(slashing, false, true), ErrAttesterSlashingAlreadySlashed)
	store.headHash = common.Hash{2}
	require.ErrorIs(t, store.OnAttesterSlashing(slashing, false, true), ErrAttesterSlashingAlreadySlashed)
	require.Equal(t, common.Hash{2}, store.headHash)
}

func TestMarkAttesterSlashingIndicesSeenGrowsSet(t *testing.T) {
	store := &ForkChoiceStore{}
	store.markAttesterSlashingIndicesSeen([]uint64{1, 1000})
	require.True(t, store.allAttesterSlashingIndicesSeen([]uint64{1, 1000}))
	require.False(t, store.allAttesterSlashingIndicesSeen([]uint64{999}))
}
