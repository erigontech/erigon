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
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition"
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

func (g slashingStateGraph) GetBlock(common.Hash) (*cltypes.SignedBeaconBlock, bool) {
	return nil, false
}

func attesterSlashingTestStore(s *state.CachingBeaconState) *ForkChoiceStore {
	store := &ForkChoiceStore{
		beaconCfg:         s.BeaconConfig(),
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
	validator := slices.Clone(v)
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

func TestAttesterSlashingFromAPIValidatesKnownSlashings(t *testing.T) {
	for _, pooled := range []bool{false, true} {
		t.Run(fmt.Sprintf("pooled=%t", pooled), func(t *testing.T) {
			store, s, slashing := signedAttesterSlashingFixture(t)
			require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, common.Hash{1}))
			require.NoError(t, store.OnAttesterSlashingFromAPI(slashing))
			if !pooled {
				slashing = swappedAttesterSlashing(slashing)
			}
			p := store.operationsPool.AttesterSlashingsPool
			require.Equal(t, pooled, p.Has(pool.ComputeKeyForAttesterSlashing(slashing)))
			require.ErrorIs(t, store.OnAttesterSlashingFromAPI(slashing), ErrIgnore)

			bad := *slashing.Attestation_2
			data := *bad.Data
			data.Slot++
			bad.Data = &data
			invalid := &cltypes.AttesterSlashing{Attestation_1: slashing.Attestation_1, Attestation_2: &bad}
			require.Equal(t, pooled, p.Has(pool.ComputeKeyForAttesterSlashing(invalid)))
			require.ErrorIs(t, store.OnAttesterSlashing(invalid, false), ErrIgnore)
			require.EqualError(t, store.OnAttesterSlashingFromAPI(invalid), "invalid aggregate signature")

			require.NoError(t, s.SetValidatorSlashed(1, true))
			require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, common.Hash{2}))
			require.ErrorIs(t, store.OnAttesterSlashingFromAPI(slashing), errAttesterSlashingNotSlashable)
			require.Equal(t, 1, p.Len())
		})
	}
}

func TestAttesterSlashingChecksBothIndexSetsBeforeSignatures(t *testing.T) {
	store, s, slashing := signedAttesterSlashingFixture(t)
	require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, common.Hash{1}))
	slashing.Attestation_1.Signature = slashing.Attestation_2.Signature
	require.EqualError(t, store.OnAttesterSlashingFromAPI(slashing), "invalid aggregate signature")
	slashing.Attestation_2.AttestingIndices.Append(2)
	require.ErrorIs(t, store.OnAttesterSlashingFromAPI(slashing), raw.ErrInvalidValidatorIndex)
	require.ErrorIs(t, store.OnAttesterSlashing(slashing, true), raw.ErrInvalidValidatorIndex)
}

type blockSlashingFixture struct {
	name       string
	load       func() ([]*cltypes.SignedBeaconBlock, *state.CachingBeaconState, *state.CachingBeaconState)
	overlapped bool
}

var blockSlashingFixtures = []blockSlashingFixture{
	{name: "phase0", load: tests.GetPhase0Random},
	{name: "capella", load: tests.GetCapellaRandom},
	{name: "electra", load: electraRandomWithoutTransactions, overlapped: true},
}

func electraRandomWithoutTransactions() ([]*cltypes.SignedBeaconBlock, *state.CachingBeaconState, *state.CachingBeaconState) {
	must := func(err error) {
		if err != nil {
			panic(err)
		}
	}
	blocks, anchor, post := tests.GetElectraRandom()
	block := blocks[0]
	body := block.Block.Body
	body.ExecutionPayload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	body.ExecutionPayload.BlobGasUsed = 0
	body.BlobKzgCommitments = solid.NewStaticListSSZ[*cltypes.KZGCommitment](cltypes.MaxBlobsCommittmentsPerBlock, 48)
	s, err := anchor.Copy()
	must(err)
	must(transition.TransitionState(s, block, nil, false))
	block.Block.StateRoot, err = s.HashSSZ()
	must(err)
	must(signSlashingBlock(s, block))
	return blocks, anchor, post
}

func signSlashingBlock(s *state.CachingBeaconState, block *cltypes.SignedBeaconBlock) error {
	cfg := s.BeaconConfig()
	domain, err := s.GetDomain(cfg.DomainBeaconProposer, state.GetEpochAtSlot(cfg, block.Block.Slot))
	if err != nil {
		return err
	}
	root, err := fork.ComputeSigningRoot(block.Block, domain)
	if err != nil {
		return err
	}
	key := make([]byte, 32)
	binary.BigEndian.PutUint64(key[24:], block.Block.ProposerIndex+1)
	proposer, err := bls.NewPrivateKeyFromBytes(key)
	if err != nil {
		return err
	}
	copy(block.Signature[:], proposer.Sign(root[:]).Bytes())
	return nil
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

func importBlockSlashingBlock(t *testing.T, test *overlapTestStore, block *cltypes.SignedBeaconBlock, serial, fullValidation bool) common.Hash {
	t.Helper()
	tickOverlapStore(test, block)
	overlapped := countOverlappedImports("committed")
	require.NoError(t, test.store.OnBlock(t.Context(), block, true, fullValidation, false))
	require.Equal(t, !serial, overlapped() == 1)
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	return root
}

func countOverlappedImports(result string) func() float64 {
	counter := blockImportOverlapCounter.WithLabelValues(result)
	before := counter.GetValue()
	return func() float64 { return counter.GetValue() - before }
}

func requireEquivocating(t *testing.T, store *ForkChoiceStore, indices []uint64, want bool) {
	t.Helper()
	store.mu.RLock()
	defer store.mu.RUnlock()
	for _, index := range indices {
		require.Equal(t, want, store.isUnequivocating(index), "validator %d", index)
	}
}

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

					importBlockSlashingBlock(t, test, block, serial, fullValidation)

					requireEquivocating(t, test.store, intersection, true)
					slashing := block.Block.Body.AttesterSlashings.Get(0)
					slashings := test.store.operationsPool.AttesterSlashingsPool
					require.Equal(t, 1, slashings.Len())
					require.True(t, slashings.Has(pool.ComputeKeyForAttesterSlashing(slashing)))
					require.Empty(t, operations)
					require.Equal(t, test.graph.AnchorRoot(), test.manager.HeadRoot())
					for _, copy := range []*cltypes.AttesterSlashing{slashing, swappedAttesterSlashing(slashing)} {
						require.ErrorIs(t, test.store.OnAttesterSlashing(copy, false), ErrIgnore)
						require.ErrorIs(t, test.store.OnAttesterSlashingFromAPI(copy), ErrIgnore)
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
	require.ErrorIs(t, test.store.OnAttesterSlashing(swappedAttesterSlashing(slashing), false), ErrIgnore)
}

func TestGossipCopyOfBlockAttesterSlashingIsIgnoredOnSlashedHead(t *testing.T) {
	for _, fixture := range blockSlashingFixtures {
		t.Run(fixture.name, func(t *testing.T) {
			test, block, _ := newBlockSlashingStore(t, fixture, true)
			root := importBlockSlashingBlock(t, test, block, true, true)
			publishOverlapHead(t, test, root)

			slashing := block.Block.Body.AttesterSlashings.Get(0)
			require.ErrorIs(t, test.store.OnAttesterSlashing(swappedAttesterSlashing(slashing), false), ErrIgnore)
		})
	}
}

func TestRejectedBlockLeavesAttesterSlashingIndicesUnmarked(t *testing.T) {
	for _, fixture := range blockSlashingFixtures {
		for _, serial := range fixture.serialModes() {
			t.Run(fmt.Sprintf("%s/serial=%t", fixture.name, serial), func(t *testing.T) {
				test, block, intersection := newBlockSlashingStore(t, fixture, serial)
				block.Block.StateRoot = common.Hash{0xff}
				require.NoError(t, test.manager.ViewHeadState(func(s *state.CachingBeaconState) error {
					return signSlashingBlock(s, block)
				}))

				tickOverlapStore(test, block)
				overlapped := countOverlappedImports("commit_failed")
				err := test.store.OnBlock(t.Context(), block, true, true, false)
				require.ErrorIs(t, err, ErrBlockInvalid)
				require.ErrorContains(t, err, "expected state root differs from received state root")
				require.Equal(t, !serial, overlapped() == 1)

				requireEquivocating(t, test.store, intersection, false)
				require.False(t, test.store.allAttesterSlashingIndicesSeen(intersection))
				require.Empty(t, test.store.unappliedSlashings)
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

func importBlockSlashingInvalidOnJustifiedState(t *testing.T, fixture blockSlashingFixture, serial bool) (*overlapTestStore, *cltypes.AttesterSlashing, []uint64, common.Hash, *justifiedStateForkGraph) {
	t.Helper()
	test, block, intersection := newBlockSlashingStore(t, fixture, serial)
	anchorRoot := test.graph.AnchorRoot()
	require.Equal(t, anchorRoot, test.store.justifiedCheckpoint.Load().(solid.Checkpoint).Root)
	justified, err := test.store.GetStateAtBlockRoot(anchorRoot)
	require.NoError(t, err)
	slashing := block.Block.Body.AttesterSlashings.Get(0)
	require.NoError(t, verifyAttesterSlashing(justified, slashing, block.Version(), false))
	justified.SetFork(&cltypes.Fork{PreviousVersion: common.Bytes4{0xde, 0xad}, CurrentVersion: common.Bytes4{0xbe, 0xef}})
	graph := &justifiedStateForkGraph{productionTestForkGraph: test.store.forkGraph.(productionTestForkGraph), root: anchorRoot, state: justified}
	test.store.forkGraph = graph

	root := importBlockSlashingBlock(t, test, block, serial, true)
	return test, slashing, intersection, root, graph
}

func TestOnBlockSkipsAttesterSlashingInvalidOnJustifiedState(t *testing.T) {
	for _, fixture := range blockSlashingFixtures {
		for _, serial := range fixture.serialModes() {
			t.Run(fmt.Sprintf("%s/serial=%t", fixture.name, serial), func(t *testing.T) {
				test, slashing, intersection, _, graph := importBlockSlashingInvalidOnJustifiedState(t, fixture, serial)

				require.Positive(t, graph.replays)
				require.Equal(t, test.graph.AnchorRoot(), test.manager.HeadRoot())
				requireEquivocating(t, test.store, intersection, false)
				require.False(t, test.store.allAttesterSlashingIndicesSeen(intersection))
				require.Zero(t, test.store.operationsPool.AttesterSlashingsPool.Len())
				require.True(t, test.store.isUnappliedSlashingLocked(slashing))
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

func TestGossipCopyOfBlockAttesterSlashingInvalidOnJustifiedState(t *testing.T) {
	for _, fixture := range blockSlashingFixtures {
		t.Run(fixture.name, func(t *testing.T) {
			test, slashing, intersection, root, _ := importBlockSlashingInvalidOnJustifiedState(t, fixture, true)
			store := test.store
			anchor, err := test.graph.ReplayState(test.graph.AnchorRoot())
			require.NoError(t, err)
			head, err := store.GetStateAtBlockRoot(root)
			require.NoError(t, err)
			require.NoError(t, head.SetValidatorSlashed(int(intersection[0]), false))
			require.NoError(t, head.SetActivationEpochForValidatorAtIndex(int(intersection[0]), head.BeaconConfig().FarFutureEpoch))
			require.NoError(t, test.manager.OnOwnedHeadStateWithBlockRoot(head, root))

			for _, copy := range []*cltypes.AttesterSlashing{slashing, swappedAttesterSlashing(slashing)} {
				require.ErrorIs(t, store.OnAttesterSlashing(copy, false), ErrIgnore)
			}
			require.EqualError(t, store.OnAttesterSlashing(corruptedAttesterSlashing(slashing), false), "invalid aggregate signature")
			requireEquivocating(t, store, intersection, false)
			require.ErrorIs(t, store.OnAttesterSlashingFromAPI(slashing), errAttesterSlashingNotSlashable)
			require.Zero(t, store.operationsPool.AttesterSlashingsPool.Len())

			require.NoError(t, test.manager.OnHeadStateWithBlockRoot(anchor, test.graph.AnchorRoot()))
			require.EqualError(t, store.OnAttesterSlashing(corruptedAttesterSlashing(slashing), false), "invalid aggregate signature")
			require.NoError(t, store.OnAttesterSlashing(slashing, false))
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
	require.EqualError(t, store.onBlockAttesterSlashingLocked(slashing, clparams.Phase0Version, 0), "invalid aggregate signature")
	return store, s, slashing
}

func TestGossipCopyOfUnappliedBlockAttesterSlashingWhileSyncing(t *testing.T) {
	store, s, slashing := unappliedBlockSlashingFixture(t)
	require.True(t, store.syncedDataManager.Syncing())
	require.ErrorIs(t, store.OnAttesterSlashing(slashing, false), ErrIgnore)
	require.EqualError(t, store.OnAttesterSlashingFromAPI(slashing), "invalid aggregate signature")

	require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, common.Hash{1}))
	require.NoError(t, store.OnAttesterSlashing(slashing, false))
}

func blockSlashingWithUnknownSignersFixture(t *testing.T) (store *ForkChoiceStore, justified, head *state.CachingBeaconState, single, unapplied *cltypes.AttesterSlashing) {
	t.Helper()
	store, justified, single = signedAttesterSlashingFixture(t)
	head, err := justified.Copy()
	require.NoError(t, err)
	order, ok := new(big.Int).SetString("73eda753299d7d483339d80809a1d80553bda402fffe5bfeffffffff00000001", 16)
	require.True(t, ok)
	cfg := head.BeaconConfig()
	for _, scalar := range []*big.Int{big.NewInt(7), order.Sub(order, big.NewInt(7))} {
		key, err := bls.NewPrivateKeyFromBytes(scalar.FillBytes(make([]byte, 32)))
		require.NoError(t, err)
		publicKey := common.Bytes48(bls.CompressPublicKey(key.PublicKey()))
		require.NoError(t, head.AddValidator(solid.NewValidatorFromParameters(publicKey, common.Hash{}, cfg.MaxEffectiveBalance, false, 0, cfg.FarFutureEpoch, cfg.FarFutureEpoch, cfg.FarFutureEpoch), cfg.MaxEffectiveBalance))
	}
	first, second := *single.Attestation_1, *single.Attestation_2
	first.AttestingIndices = solid.NewRawUint64List(2048, []uint64{1, 2, 3})
	second.AttestingIndices = solid.NewRawUint64List(2048, []uint64{1})
	unapplied = &cltypes.AttesterSlashing{Attestation_1: &first, Attestation_2: &second}
	store.mu.Lock()
	defer store.mu.Unlock()
	require.ErrorIs(t, store.onBlockAttesterSlashingLocked(unapplied, clparams.Phase0Version, 0), raw.ErrInvalidValidatorIndex)
	return store, justified, head, single, unapplied
}

func TestGossipCopyOfBlockAttesterSlashingWithSignersPastJustifiedRegistry(t *testing.T) {
	store, _, head, _, slashing := blockSlashingWithUnknownSignersFixture(t)
	require.NoError(t, head.SetValidatorSlashed(1, true))
	require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(head, common.Hash{1}))

	encoded, err := slashing.EncodeSSZ(nil)
	require.NoError(t, err)
	decoded := cltypes.NewAttesterSlashing(clparams.ElectraVersion)
	require.NoError(t, decoded.DecodeSSZ(encoded, int(clparams.ElectraVersion)))
	require.NotEqual(t, slashing.Attestation_1.AttestingIndices.Cap(), decoded.Attestation_1.AttestingIndices.Cap())
	for _, copy := range []*cltypes.AttesterSlashing{slashing, swappedAttesterSlashing(slashing), decoded} {
		require.ErrorIs(t, store.OnAttesterSlashing(copy, false), ErrIgnore)
		requireEquivocating(t, store, []uint64{1, 2, 3}, false)
	}
	require.ErrorIs(t, store.OnAttesterSlashingFromAPI(slashing), errAttesterSlashingNotSlashable)
	requireEquivocating(t, store, []uint64{1}, true)
	require.ErrorIs(t, store.OnAttesterSlashing(slashing, false), ErrIgnore)
}

func TestGossipCopyOfBlockAttesterSlashingWithSignersPastHeadRegistry(t *testing.T) {
	store, justified, _, _, slashing := blockSlashingWithUnknownSignersFixture(t)
	require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(justified, common.Hash{1}))

	for _, copy := range []*cltypes.AttesterSlashing{slashing, swappedAttesterSlashing(slashing)} {
		require.ErrorIs(t, store.OnAttesterSlashing(copy, false), ErrIgnore)
		require.ErrorIs(t, store.OnAttesterSlashingFromAPI(copy), raw.ErrInvalidValidatorIndex)
	}
}

func TestUnappliedBlockAttesterSlashingDoesNotHideAnotherSlashing(t *testing.T) {
	for _, syncing := range []bool{false, true} {
		t.Run(fmt.Sprintf("syncing=%t", syncing), func(t *testing.T) {
			store, _, head, single, _ := blockSlashingWithUnknownSignersFixture(t)
			var want error
			if !syncing {
				require.NoError(t, head.SetValidatorSlashed(1, true))
				require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(head, common.Hash{1}))
				want = errAttesterSlashingNotSlashable
			}

			require.ErrorIs(t, store.OnAttesterSlashing(single, false), want)
			requireEquivocating(t, store, []uint64{1}, true)
			requireEquivocating(t, store, []uint64{2, 3}, false)
		})
	}
}

func TestGossipCopyOfUnappliedBlockAttesterSlashingDuringFirstHeadPublication(t *testing.T) {
	store, _, head, _, slashing := blockSlashingWithUnknownSignersFixture(t)
	require.NoError(t, head.SetValidatorSlashed(1, true))
	result := make(chan error, 1)
	func() {
		store.mu.RLock()
		defer store.mu.RUnlock()
		go func() { result <- store.OnAttesterSlashing(slashing, false) }()
		require.Eventually(t, func() bool {
			if store.mu.TryRLock() {
				store.mu.RUnlock()
				return false
			}
			return true
		}, 10*time.Second, time.Millisecond)
		require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(head, common.Hash{1}))
	}()

	require.ErrorIs(t, <-result, ErrIgnore)
	requireEquivocating(t, store, []uint64{1, 2, 3}, false)
}

func TestGossipCopyOfUnappliedBlockAttesterSlashingAfterHeadChange(t *testing.T) {
	store, s, slashing := unappliedBlockSlashingFixture(t)
	require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, common.Hash{1}))
	require.NoError(t, verifyAttesterSlashing(s, slashing, clparams.Phase0Version, false))
	require.NoError(t, s.SetActivationEpochForValidatorAtIndex(1, s.BeaconConfig().FarFutureEpoch))
	require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, common.Hash{2}))

	require.ErrorIs(t, store.OnAttesterSlashing(slashing, false), ErrIgnore)
	require.ErrorIs(t, store.OnAttesterSlashingFromAPI(slashing), errAttesterSlashingNotSlashable)
}

func TestUnappliedBlockAttesterSlashingRecordsSlashableOrders(t *testing.T) {
	for _, surround := range []bool{false, true} {
		t.Run(fmt.Sprintf("surround=%t", surround), func(t *testing.T) {
			store, _, slashing := attesterSlashingFixture(t, false)
			if surround {
				slashing.Attestation_1.Data.Target.Epoch = 2
				slashing.Attestation_2.Data.Source.Epoch = 1
				slashing.Attestation_2.Data.Target.Epoch = 1
			}
			store.mu.Lock()
			require.Error(t, store.onBlockAttesterSlashingLocked(slashing, clparams.Phase0Version, 0))
			store.mu.Unlock()
			swapped := swappedAttesterSlashing(slashing)

			require.ErrorIs(t, store.OnAttesterSlashing(slashing, false), ErrIgnore)
			err := store.OnAttesterSlashing(swapped, false)
			if surround {
				require.EqualError(t, err, "attestation data is not slashable")
			} else {
				require.ErrorIs(t, err, ErrIgnore)
			}
			require.Equal(t, !surround, store.isUnappliedSlashingLocked(swapped))
		})
	}
}

func TestFinalizationKeepsUnappliedAttesterSlashingFromLaterBlock(t *testing.T) {
	store, head, slashing := unappliedBlockSlashingFixture(t)
	require.NoError(t, head.SetValidatorSlashed(1, true))
	require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(head, common.Hash{1}))
	swapped := swappedAttesterSlashing(slashing)
	finalizedSlot := store.beaconCfg.SlotsPerEpoch
	store.mu.Lock()
	newer := store.onBlockAttesterSlashingLocked(slashing, clparams.Phase0Version, finalizedSlot+1)
	older := store.onBlockAttesterSlashingLocked(swapped, clparams.Phase0Version, finalizedSlot-1)
	store.onNewFinalized(solid.Checkpoint{Epoch: 1})
	store.mu.Unlock()
	require.EqualError(t, newer, "invalid aggregate signature")
	require.EqualError(t, older, "invalid aggregate signature")
	require.ErrorIs(t, store.OnAttesterSlashing(slashing, false), ErrIgnore)
	require.ErrorIs(t, store.OnAttesterSlashing(swapped, false), ErrIgnore)
	requireEquivocating(t, store, []uint64{1}, false)
}

func TestFinalizationDropsUnappliedBlockAttesterSlashings(t *testing.T) {
	store, _, finalized := attesterSlashingFixture(t, false)
	_, _, pending := attesterSlashingFixture(t, false)
	pending.Attestation_1.Data.BeaconBlockRoot = common.Hash{3}
	finalizedSlot := store.beaconCfg.SlotsPerEpoch
	store.recordUnappliedSlashingLocked(finalized, finalizedSlot)
	store.recordUnappliedSlashingLocked(pending, finalizedSlot+1)

	store.onNewFinalized(solid.Checkpoint{Epoch: 1})

	require.False(t, store.isUnappliedSlashingLocked(finalized))
	require.False(t, store.isUnappliedSlashingLocked(swappedAttesterSlashing(finalized)))
	require.True(t, store.isUnappliedSlashingLocked(pending))
	require.Len(t, store.unappliedSlashings, 2)
}

func TestBlockAttesterSlashingNotAppliedIsOnlyRecorded(t *testing.T) {
	for _, tc := range []struct {
		name      string
		setup     func(*ForkChoiceStore, *cltypes.AttesterSlashing)
		wantErr   string
		gossipErr error
	}{
		{"no justified state", func(store *ForkChoiceStore, _ *cltypes.AttesterSlashing) {
			store.justifiedCheckpoint.Store(solid.Checkpoint{Root: common.Hash{0xff}})
		}, "no justified state", nil},
		{"justified state fails to load", func(store *ForkChoiceStore, _ *cltypes.AttesterSlashing) {
			store.forkGraph = &failingCheckpointStateForkGraph{ForkGraph: store.forkGraph}
		}, "checkpoint state unavailable", nil},
		{"empty intersection", func(_ *ForkChoiceStore, slashing *cltypes.AttesterSlashing) {
			slashing.Attestation_2.AttestingIndices = solid.NewRawUint64List(1, []uint64{slashing.Attestation_2.AttestingIndices.Get(0) + 1<<32})
		}, ErrAttesterSlashingEmptyIntersection.Error(), ErrAttesterSlashingEmptyIntersection},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test, block, intersection := newBlockSlashingStore(t, blockSlashingFixtures[0], true)
			store, slashing := test.store, block.Block.Body.AttesterSlashings.Get(0)
			store.mu.Lock()
			tc.setup(store, slashing)
			err := store.onBlockAttesterSlashingLocked(slashing, block.Version(), block.Block.Slot)
			store.mu.Unlock()

			require.ErrorContains(t, err, tc.wantErr)
			require.False(t, store.isUnappliedSlashingLocked(slashing))
			requireEquivocating(t, store, intersection, false)
			require.False(t, store.allAttesterSlashingIndicesSeen(intersection))
			require.Zero(t, store.operationsPool.AttesterSlashingsPool.Len())

			require.ErrorIs(t, store.OnAttesterSlashing(slashing, false), tc.gossipErr)
			require.Equal(t, tc.gossipErr == nil, store.allAttesterSlashingIndicesSeen(intersection))
		})
	}
}

func TestRejectedAttesterSlashingDoesNotSuppressValidOne(t *testing.T) {
	for _, tc := range []struct {
		name          string
		validateKnown bool
	}{
		{"gossip", false},
		{"api", true},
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
			for range 2 {
				require.ErrorIs(t, store.onAttesterSlashing(slashing, false, tc.validateKnown), errAttesterSlashingNotSlashable)
			}
			require.True(t, store.isUnequivocating(1))
			require.Empty(t, events)

			setSlashed(false)
			require.NoError(t, store.onAttesterSlashing(slashing, false, tc.validateKnown))
			require.True(t, store.operationsPool.AttesterSlashingsPool.Has(pool.ComputeKeyForAttesterSlashing(slashing)))
			require.Equal(t, beaconevents.OpAttesterSlashing, (<-events).Event)
			require.ErrorIs(t, store.onAttesterSlashing(slashing, false, tc.validateKnown), ErrIgnore)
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
		{"all slashed", slashed, slashed, errAttesterSlashingNotSlashable},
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
				require.ErrorIs(t, store.onAttesterSlashing(slashing, true, true), tc.want)
			}
			require.Zero(t, store.operationsPool.AttesterSlashingsPool.Len())
		})
	}
}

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
			require.EqualError(t, store.OnAttesterSlashing(corrupted, false), "invalid aggregate signature")
			require.ErrorIs(t, store.OnAttesterSlashing(slashing, false), errAttesterSlashingNotSlashable)
			require.ErrorIs(t, store.OnAttesterSlashing(corrupted, false), errAttesterSlashingNotSlashable)
			require.EqualError(t, store.OnAttesterSlashingFromAPI(corrupted), "invalid aggregate signature")

			publish(false)
			require.EqualError(t, store.OnAttesterSlashing(corrupted, false), "invalid aggregate signature")
			require.NoError(t, store.OnAttesterSlashing(slashing, false))
		})
	}
}

func TestBlockAttesterSlashingAppliedOnJustifiedState(t *testing.T) {
	test, block, intersection := newBlockSlashingStore(t, blockSlashingFixtures[0], true)
	store, slashing := test.store, block.Block.Body.AttesterSlashings.Get(0)
	store.mu.Lock()
	err := store.onBlockAttesterSlashingLocked(slashing, block.Version(), block.Block.Slot)
	store.mu.Unlock()

	require.NoError(t, err)
	requireEquivocating(t, store, intersection, true)
	require.False(t, store.isUnappliedSlashingLocked(slashing))
	require.Equal(t, 1, store.operationsPool.AttesterSlashingsPool.Len())
}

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

	importBlockSlashingBlock(t, test, block, false, false)

	requireEquivocating(t, test.store, intersection, true)
}

func TestOnBlockAttesterSlashingRemovesVoteWeight(t *testing.T) {
	for _, fixture := range blockSlashingFixtures {
		t.Run(fixture.name, func(t *testing.T) {
			test, block, intersection := newBlockSlashingStore(t, fixture, !fixture.overlapped)
			root := importBlockSlashingBlock(t, test, block, !fixture.overlapped, true)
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
				if err := test.store.OnAttesterSlashing(slashing, false); !errors.Is(err, ErrIgnore) {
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

	require.ErrorIs(t, store.OnAttesterSlashingFromAPI(slashing), errAttesterSlashingNotSlashable)
	store.headHash = common.Hash{2}
	require.ErrorIs(t, store.OnAttesterSlashingFromAPI(slashing), errAttesterSlashingNotSlashable)
	require.Equal(t, common.Hash{2}, store.headHash)
}

func TestMarkAttesterSlashingIndicesSeenGrowsSet(t *testing.T) {
	store := &ForkChoiceStore{}
	store.markAttesterSlashingIndicesSeen([]uint64{1, 1000})
	require.True(t, store.allAttesterSlashingIndicesSeen([]uint64{1, 1000}))
	require.False(t, store.allAttesterSlashingIndicesSeen([]uint64{999}))
}

func TestAttesterSlashingRechecksSeenIndices(t *testing.T) {
	store, s, slashing := signedAttesterSlashingFixture(t)
	require.NoError(t, store.syncedDataManager.OnHeadStateWithBlockRoot(s, common.Hash{1}))
	intersection, err := attesterSlashingIntersection(slashing)
	require.NoError(t, err)
	require.False(t, store.allAttesterSlashingIndicesSeen(intersection))
	store.markAttesterSlashingIndicesSeen(intersection)
	require.NoError(t, s.SetValidatorSlashed(1, true))
	require.ErrorIs(t, store.onProcessAttesterSlashing(slashing, s, false, false), ErrIgnore)
	require.ErrorIs(t, store.onProcessAttesterSlashing(slashing, s, false, true), errAttesterSlashingNotSlashable)
}
