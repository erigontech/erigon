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
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/common"
	"github.com/hashicorp/golang-lru/v2"
	"github.com/stretchr/testify/require"
)

func TestFastConfirmationSafeHashOptIn(t *testing.T) {
	store, graph, head := executionHeadFixture(t)
	legacy := common.Hash{99}
	finalized, safe := store.GetExecutionFinalityHashes(head.Root, common.Hash{98}, legacy)
	require.Equal(t, common.Hash{98}, finalized)
	require.Equal(t, legacy, safe)
	graph.headers = map[common.Hash]*cltypes.BeaconBlockHeader{head.Root: {Slot: 0}}
	store.finalizedCheckpoint.Store(solid.Checkpoint{Root: head.Root})
	store.fastConfirmation = &fastConfirmationTracker{}
	finalized, safe = store.GetExecutionFinalityHashes(head.Root, common.Hash{98}, legacy)
	require.Equal(t, common.Hash{2}, finalized)
	require.Equal(t, finalized, safe, "enabled startup exposes finalized parent payload, not justified")
}

func TestFastConfirmationMissedDeadlineResetsToFinalized(t *testing.T) {
	store, _, head := executionHeadFixture(t)
	store.finalizedCheckpoint.Store(solid.Checkpoint{Root: head.Root})
	store.EnableFastConfirmation(store.FinalizedCheckpoint())
	previous := common.Hash{90}
	store.fastConfirmation.result.Store(&publishedConfirmation{root: previous})
	store.SetSynced(true)
	slotStart := store.genesisTime*1000 + store.beaconCfg.SecondsPerSlot*1000
	now := slotStart + store.getAttestationDueMs(0)
	store.setTimeWithSlotStartsRun(now)
	require.NoError(t, store.OnFastConfirmation(t.Context(), now, nil))
	require.Equal(t, head.Root, store.fastConfirmation.result.Load().root)
	select {
	case <-store.FastConfirmationChanged():
	default:
		t.Fatal("safe change did not wake publication")
	}
	require.NoError(t, store.OnFastConfirmation(t.Context(), now+1, nil))
	select {
	case <-store.FastConfirmationChanged():
		t.Fatal("duplicate update in the same slot")
	default:
	}
}

func TestFastConfirmationSnapshotUsesExactVotesAndOwnedState(t *testing.T) {
	_, anchor, _ := tests.GetBellatrixRandom()
	anchor.SetCurrentJustifiedCheckpoint(solid.Checkpoint{Epoch: 1, Root: common.Hash{42}})
	fixture := newOverlapTestStore(t, anchor, nil, false)
	store := fixture.store
	store.EnableFastConfirmation(anchor.CurrentJustifiedCheckpoint())
	store.OnTick((anchor.GenesisTime() + (anchor.Slot()+1)*anchor.BeaconConfig().SecondsPerSlot) * 1000)
	root := store.AnchorRoot()
	store.latestMessages.set(0, LatestMessage{Root: root, Epoch: anchor.Slot() / anchor.BeaconConfig().SlotsPerEpoch, Slot: anchor.Slot()})
	view, err := store.fastConfirmationView(store.Slot())
	require.NoError(t, err)
	require.NotNil(t, view)
	require.Equal(t, root, view.votes[0].root)
	require.Equal(t, root, view.head)
	require.Equal(t, anchor.Slot(), view.blocks[root].slot)
	require.Equal(t, anchor.CurrentJustifiedCheckpoint(), view.blocks[root].votingSource)
	require.Equal(t, root, store.fastConfirmation.rule.confirmedRoot)
	store.unrealizedJustifications.Delete(root)
	_, err = store.fastConfirmationView(store.Slot())
	require.NoError(t, err, "finalized metadata may be pruned")
}

func TestFastConfirmationSnapshotReadsOverflowVotes(t *testing.T) {
	_, anchor, _ := tests.GetBellatrixRandom()
	store := newOverlapTestStore(t, anchor, nil, false).store
	store.EnableFastConfirmation(anchor.CurrentJustifiedCheckpoint())
	store.OnTick((anchor.GenesisTime() + (anchor.Slot()+1)*anchor.BeaconConfig().SecondsPerSlot) * 1000)
	root := store.AnchorRoot()
	compact := LatestMessage{Root: root, Epoch: 3, Slot: anchor.Slot()}
	overflow := LatestMessage{Root: root, Epoch: math.MaxUint64, Slot: anchor.Slot()}
	store.latestMessages.set(0, compact)
	store.latestMessages.set(1, overflow)
	require.Len(t, store.latestMessages.overflow, 1)
	view, err := store.fastConfirmationView(store.Slot())
	require.NoError(t, err)
	require.NotNil(t, view)
	require.Greater(t, len(view.votes), 2)
	require.Equal(t, fcrVote{root: root, epoch: compact.Epoch, status: cltypes.PayloadStatusPending}, view.votes[0])
	require.Equal(t, fcrVote{root: root, epoch: overflow.Epoch, status: cltypes.PayloadStatusPending}, view.votes[1])
	require.Equal(t, fcrVote{}, view.votes[2])
}

func TestFastConfirmationRunsOncePerSlot(t *testing.T) {
	_, anchor, _ := tests.GetBellatrixRandom()
	fixture := newOverlapTestStore(t, anchor, nil, false)
	store := fixture.store
	store.EnableFastConfirmation(store.FinalizedCheckpoint())
	slots := anchor.BeaconConfig().SlotsPerEpoch
	slot := (anchor.Slot()/slots+1)*slots - 1
	now := (anchor.GenesisTime() + slot*anchor.BeaconConfig().SecondsPerSlot) * 1000
	store.OnTick(now)
	observed := solid.Checkpoint{Epoch: store.FinalizedCheckpoint().Epoch + 1, Root: store.AnchorRoot()}
	applyCalls := 0
	apply := func(context.Context) error {
		applyCalls++
		store.unrealizedJustifiedCheckpoint.Store(observed)
		return nil
	}
	require.NoError(t, store.OnFastConfirmation(t.Context(), now, apply))
	require.Equal(t, 1, applyCalls)
	require.Equal(t, observed, store.fastConfirmation.rule.greatestUnrealized)
	store.unrealizedJustifiedCheckpoint.Store(solid.Checkpoint{Epoch: 99, Root: common.Hash{99}})
	require.NoError(t, store.OnFastConfirmation(t.Context(), now+1, nil))
	require.Equal(t, observed, store.fastConfirmation.rule.greatestUnrealized)
}

func TestFastConfirmationRetriesSnapshotConflict(t *testing.T) {
	_, anchor, _ := tests.GetBellatrixRandom()
	store := newOverlapTestStore(t, anchor, nil, false).store
	store.EnableFastConfirmation(anchor.CurrentJustifiedCheckpoint())
	now := (anchor.GenesisTime() + (anchor.Slot()+1)*anchor.BeaconConfig().SecondsPerSlot) * 1000
	store.OnTick(now)
	store.SetSynced(true)
	rule := store.fastConfirmation.rule
	calls := 0
	apply := func(context.Context) error {
		calls++
		if calls == 1 {
			return errFastConfirmationSnapshotChanged
		}
		return nil
	}
	require.NoError(t, store.OnFastConfirmation(t.Context(), now, apply))
	require.Same(t, rule, store.fastConfirmation.rule)
	require.False(t, store.fastConfirmation.attempted)
	require.NoError(t, store.OnFastConfirmation(t.Context(), now+2, apply))
	require.Equal(t, 2, calls)
	require.True(t, store.fastConfirmation.attempted)
	require.NoError(t, store.OnFastConfirmation(t.Context(), now+4, apply))
	require.Equal(t, 2, calls)
}

func TestFastConfirmationWaitsForClock(t *testing.T) {
	_, anchor, _ := tests.GetBellatrixRandom()
	store := newOverlapTestStore(t, anchor, nil, false).store
	store.EnableFastConfirmation(store.FinalizedCheckpoint())
	store.SetSynced(true)
	now := (anchor.GenesisTime() + (anchor.Slot()+1)*anchor.BeaconConfig().SecondsPerSlot) * 1000
	calls := 0
	apply := func(context.Context) error {
		calls++
		return context.Canceled
	}
	require.NoError(t, store.OnFastConfirmation(t.Context(), now, apply))
	require.Zero(t, calls)
	store.OnTick(now)
	require.ErrorIs(t, store.OnFastConfirmation(t.Context(), now, apply), context.Canceled)
	require.Equal(t, 1, calls)
}

type fastConfirmationReplayGraph struct {
	fork_graph.ForkGraph
	replay func() *state.CachingBeaconState
}

func (g fastConfirmationReplayGraph) CurrentStateLocked(common.Hash) *state.CachingBeaconState {
	return nil
}

func (g fastConfirmationReplayGraph) ReplayState(common.Hash) (*state.CachingBeaconState, error) {
	return g.replay(), nil
}

func TestFastConfirmationDiscardsResultWhenSlotAdvancesDuringReplay(t *testing.T) {
	_, anchor, _ := tests.GetBellatrixRandom()
	f := newOverlapTestStore(t, anchor, nil, false).store
	f.EnableFastConfirmation(anchor.CurrentJustifiedCheckpoint())
	slotMs := f.beaconCfg.SecondsPerSlot * 1000
	now := anchor.GenesisTime()*1000 + (anchor.Slot()+1)*slotMs
	f.OnTick(now)
	_, _, err := f.GetHeadNode()
	require.NoError(t, err)
	_, err = f.getCheckpointState(f.FinalizedCheckpoint())
	require.NoError(t, err)

	rule := f.fastConfirmation.rule
	f.forkGraph = fastConfirmationReplayGraph{ForkGraph: f.forkGraph, replay: func() *state.CachingBeaconState {
		f.OnTick(now + slotMs)
		return anchor
	}}
	require.NoError(t, f.OnFastConfirmation(t.Context(), now, nil))
	require.Equal(t, f.slotAtTimeMs(now)+1, f.Slot())
	require.NotSame(t, rule, f.fastConfirmation.rule)
	require.Equal(t, f.FinalizedCheckpoint().Root, f.fastConfirmation.result.Load().root)
}

func TestFastConfirmationSafeHashNeverPrecedesFinalized(t *testing.T) {
	store, graph, old := executionHeadFixture(t)
	newer := common.Hash{4}
	block := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.GloasVersion)
	block.Block.Slot = 1
	block.Block.ParentRoot = old.Root
	block.Block.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = common.Hash{20}
	graph.blocks[newer] = block
	graph.headers = map[common.Hash]*cltypes.BeaconBlockHeader{old.Root: {Slot: 0}, newer: {Slot: 1, ParentRoot: old.Root}}
	store.finalizedCheckpoint.Store(solid.Checkpoint{Root: newer})
	store.EnableFastConfirmation(store.FinalizedCheckpoint())
	store.fastConfirmation.result.Store(&publishedConfirmation{root: old.Root})
	finalized, safe := store.GetExecutionFinalityHashes(newer, common.Hash{98}, common.Hash{99})
	require.Equal(t, common.Hash{20}, finalized)
	require.Equal(t, finalized, safe)
}

func TestFastConfirmationMissingSafeMappingUsesFinalized(t *testing.T) {
	store, graph, finalized := executionHeadFixture(t)
	confirmed := common.Hash{4}
	finalizedHash, confirmedHash := common.Hash{20}, common.Hash{21}
	for root, hash := range map[common.Hash]common.Hash{finalized.Root: finalizedHash, confirmed: confirmedHash} {
		block := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.DenebVersion)
		block.Block.Body.ExecutionPayload.BlockHash = hash
		graph.blocks[root] = block
	}
	graph.blocks[confirmed].Block.Slot = 1
	graph.blocks[confirmed].Block.ParentRoot = finalized.Root
	graph.blocks[confirmed].Block.Body.ExecutionPayload.BlockHash = common.Hash{} // nothing to recover on a cache miss
	graph.headers = map[common.Hash]*cltypes.BeaconBlockHeader{finalized.Root: {}, confirmed: {Slot: 1, ParentRoot: finalized.Root}}
	store.finalizedCheckpoint.Store(solid.Checkpoint{Root: finalized.Root})
	store.EnableFastConfirmation(store.FinalizedCheckpoint())
	store.fastConfirmation.result.Store(&publishedConfirmation{root: confirmed, reconfirmBySlot: store.beaconCfg.SlotsPerEpoch})
	cache, err := lru.New[common.Hash, common.Hash](2)
	require.NoError(t, err)
	store.eth2Roots = cache
	cache.Add(confirmed, confirmedHash)
	cache.Add(finalized.Root, finalizedHash)
	cache.Add(common.Hash{5}, common.Hash{22})

	finalizedExecution, safe := store.GetExecutionFinalityHashes(confirmed, common.Hash{}, common.Hash{})
	require.Equal(t, finalizedHash, finalizedExecution)
	require.Equal(t, finalizedHash, safe)
}

func newPublishedConfirmationStore(t *testing.T) (*ForkChoiceStore, common.Hash) {
	t.Helper()
	store, graph, finalized := executionHeadFixture(t)
	confirmed := common.Hash{4}
	block := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.GloasVersion)
	block.Block.Slot = 1
	block.Block.ParentRoot = finalized.Root
	block.Block.Body.SignedExecutionPayloadBid.Message.ParentBlockHash = common.Hash{20}
	graph.blocks[confirmed] = block
	graph.headers = map[common.Hash]*cltypes.BeaconBlockHeader{finalized.Root: {}, confirmed: {Slot: 1, ParentRoot: finalized.Root}}
	store.finalizedCheckpoint.Store(solid.Checkpoint{Root: finalized.Root})
	store.EnableFastConfirmation(store.FinalizedCheckpoint())
	store.justifiedCheckpoint.Store(store.FinalizedCheckpoint())
	store.unrealizedJustifiedCheckpoint.Store(store.FinalizedCheckpoint())
	store.unrealizedFinalizedCheckpoint.Store(store.FinalizedCheckpoint())
	return store, confirmed
}

func TestFastConfirmationPublishedHashExpires(t *testing.T) {
	store, confirmed := newPublishedConfirmationStore(t)
	store.publishConfirmation(confirmed, 2*store.beaconCfg.SlotsPerEpoch-1)
	require.Len(t, store.FastConfirmationChanged(), 1)
	<-store.FastConfirmationChanged()

	expiry := 2 * store.beaconCfg.SlotsPerEpoch * store.beaconCfg.SecondsPerSlot * 1000
	store.setTimeWithSlotStartsRun(expiry - 1)
	_, safe := store.GetExecutionFinalityHashes(confirmed, common.Hash{}, common.Hash{})
	require.Equal(t, common.Hash{20}, safe)
	store.OnTick(expiry)
	select {
	case <-store.FastConfirmationChanged():
	default:
		t.Fatal("expiring a published safe hash must wake fork choice")
	}
	_, safe = store.GetExecutionFinalityHashes(confirmed, common.Hash{}, common.Hash{})
	require.Equal(t, common.Hash{2}, safe)
}

func TestFastConfirmationMissedEpochStartPublication(t *testing.T) {
	store, confirmed := newPublishedConfirmationStore(t)
	slotMs := store.beaconCfg.SecondsPerSlot * 1000
	lastSlot := store.beaconCfg.SlotsPerEpoch - 1
	store.setTimeWithSlotStartsRun(lastSlot * slotMs)
	store.publishConfirmation(confirmed, lastSlot)
	require.Len(t, store.FastConfirmationChanged(), 1)
	<-store.FastConfirmationChanged()
	store.OnTick((lastSlot + 1) * slotMs)
	_, safe := store.GetExecutionFinalityHashes(confirmed, common.Hash{}, common.Hash{})
	require.Equal(t, common.Hash{20}, safe, "the worker has the epoch-start slot to reconfirm")
	select {
	case <-store.FastConfirmationChanged():
	default:
	}
	store.OnTick((lastSlot + 2) * slotMs)
	select {
	case <-store.FastConfirmationChanged():
	default:
		t.Fatal("missing the full reconfirmation slot must wake fork choice")
	}
	_, safe = store.GetExecutionFinalityHashes(confirmed, common.Hash{}, common.Hash{})
	require.Equal(t, common.Hash{2}, safe)

	// The clock can tick between the worker checking its slot and publishing its result.
	store.publishConfirmation(confirmed, lastSlot+1)
	select {
	case <-store.FastConfirmationChanged():
	default:
		t.Fatal("reconfirmation after expiry must wake publication even for the same root")
	}
	_, safe = store.GetExecutionFinalityHashes(confirmed, common.Hash{}, common.Hash{})
	require.Equal(t, common.Hash{20}, safe)
}

func TestFastConfirmationAcrossImportedEpochs(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	fixture := newOverlapTestStore(t, anchor, newReturningEngine(t, execution_client.PayloadStatusValidated, nil), false)
	store := fixture.store
	store.EnableFastConfirmation(anchor.CurrentJustifiedCheckpoint())
	advanced := false
	previousRoot := store.AnchorRoot()
	for i, block := range blocks {
		now := (anchor.GenesisTime() + block.Block.Slot*anchor.BeaconConfig().SecondsPerSlot) * 1000
		store.OnTick(now)
		previousSlot := block.Block.Slot - 1
		headState, err := store.GetOwnedStateAtBlockRoot(previousRoot, nil)
		require.NoError(t, err)
		epoch := previousSlot / anchor.BeaconConfig().SlotsPerEpoch
		for committeeIndex := uint64(0); committeeIndex < headState.CommitteeCount(epoch); committeeIndex++ {
			committee, err := headState.GetBeaconCommitee(previousSlot, committeeIndex)
			require.NoError(t, err)
			indices := make([]uint64, len(committee))
			for j, index := range committee {
				indices[j] = uint64(index)
			}
			store.ProcessAttestingIndicies(&solid.Attestation{Data: &solid.AttestationData{Slot: previousSlot, BeaconBlockRoot: previousRoot, Target: solid.Checkpoint{Epoch: epoch, Root: store.Ancestor(previousRoot, epoch*anchor.BeaconConfig().SlotsPerEpoch).Root}}}, indices)
		}
		require.NoError(t, store.OnBlock(t.Context(), block, true, true, false))
		if i == 1 {
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			metadata, ok := store.unrealizedJustifications.LoadAndDelete(common.Hash(root))
			require.True(t, ok)
			_, err = store.fastConfirmationView(store.Slot())
			require.ErrorContains(t, err, "unrealized justification")
			store.unrealizedJustifications.Store(common.Hash(root), metadata)
		}
		require.NoError(t, store.OnFastConfirmation(t.Context(), now, nil), "slot %d", block.Block.Slot)
		confirmed := store.fastConfirmation.rule.confirmedRoot
		previousRoot, err = block.Block.HashSSZ()
		require.NoError(t, err)
		header, ok := store.GetHeader(confirmed)
		require.True(t, ok)
		if header.Slot > store.FinalizedSlot() {
			advanced = true
			_, safe := store.GetExecutionFinalityHashes(previousRoot, common.Hash{}, common.Hash{99})
			require.Equal(t, store.GetFinalizedExecutionHash(confirmed), safe)
		}
	}
	require.True(t, advanced, "FCR never advanced beyond finalized across three imported epochs")
}

func TestFastConfirmationConcurrentReaders(t *testing.T) {
	_, anchor, _ := tests.GetBellatrixRandom()
	fixture := newOverlapTestStore(t, anchor, nil, false)
	store := fixture.store
	store.EnableFastConfirmation(anchor.CurrentJustifiedCheckpoint())
	root := store.AnchorRoot()
	now := (anchor.GenesisTime() + (anchor.Slot()+1)*anchor.BeaconConfig().SecondsPerSlot) * 1000
	store.OnTick(now)
	results := make(chan error, 4)
	for range 4 {
		go func() {
			for range 16 {
				if err := store.OnFastConfirmation(t.Context(), now, nil); err != nil {
					results <- err
					return
				}
				_, _ = store.GetExecutionFinalityHashes(root, common.Hash{}, common.Hash{})
			}
			results <- nil
		}()
	}
	for range 4 {
		require.NoError(t, <-results)
	}
}

func TestFastConfirmationRequiresExecutionValidation(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	store := newOverlapTestStore(t, anchor, nil, false).store
	store.EnableFastConfirmation(anchor.CurrentJustifiedCheckpoint())
	roots := make([]common.Hash, 3)
	for i, block := range blocks[:3] {
		store.OnTick((anchor.GenesisTime() + block.Block.Slot*anchor.BeaconConfig().SecondsPerSlot) * 1000)
		require.NoError(t, store.OnBlock(t.Context(), block, false, true, false))
		var err error
		roots[i], err = block.Block.HashSSZ()
		require.NoError(t, err)
	}
	view, err := store.fastConfirmationView(store.Slot())
	require.NoError(t, err)
	for _, root := range roots {
		require.False(t, view.blocks[root].valid, "unvalidated forward-sync block must not be confirmed")
	}
	store.MarkPayloadVerified(roots[2], blocks[2].Block.Body.ExecutionPayload.BlockHash)
	view, err = store.fastConfirmationView(store.Slot())
	require.NoError(t, err)
	for _, root := range roots {
		require.True(t, view.blocks[root].valid, "a validated descendant validates its execution ancestors")
	}
}

func TestFastConfirmationExcludesEarlyVotes(t *testing.T) {
	for _, offset := range []uint64{0, 1} {
		t.Run(fmt.Sprint(offset), func(t *testing.T) {
			_, anchor, _ := tests.GetBellatrixRandom()
			store := newOverlapTestStore(t, anchor, nil, false).store
			store.EnableFastConfirmation(anchor.CurrentJustifiedCheckpoint())
			slotsPerEpoch := store.beaconCfg.SlotsPerEpoch
			slot := (anchor.Slot()/slotsPerEpoch + 1) * slotsPerEpoch
			tick := func(slot uint64) {
				store.OnTick((anchor.GenesisTime() + slot*store.beaconCfg.SecondsPerSlot) * 1000)
			}
			tick(slot)
			root := store.AnchorRoot()
			vote := func(slot uint64, indices ...uint64) {
				store.ProcessAttestingIndicies(&solid.Attestation{Data: &solid.AttestationData{
					Slot: slot, BeaconBlockRoot: root, Target: solid.Checkpoint{Epoch: slot / slotsPerEpoch, Root: root},
				}}, indices)
			}
			vote(slot-1, 0)
			vote(slot+offset, 0, 1)
			store.setUnequivocating(1)
			tick(slot + offset)
			view, err := store.fastConfirmationView(store.Slot())
			require.NoError(t, err)
			require.Equal(t, root, view.votes[0].root)
			require.Equal(t, (slot-1)/slotsPerEpoch, view.votes[0].epoch)
			require.Empty(t, view.votes[1].root)
			tick(slot + offset + 1)
			view, err = store.fastConfirmationView(store.Slot())
			require.NoError(t, err)
			require.Equal(t, root, view.votes[0].root)
			require.Equal(t, slot/slotsPerEpoch, view.votes[0].epoch)
			require.Empty(t, view.votes[1].root)
		})
	}
}

func TestFastConfirmationGloasPendingVotes(t *testing.T) {
	store, _, head := executionHeadFixture(t)
	cp := solid.Checkpoint{Root: head.Root}
	store.finalizedCheckpoint.Store(cp)
	store.justifiedCheckpoint.Store(cp)
	store.unrealizedJustifiedCheckpoint.Store(cp)
	store.latestMessages = newLatestMessagesStore(1)
	store.EnableFastConfirmation(cp)
	vote := func(slot, payload uint64) {
		store.ProcessAttestingIndicies(&solid.Attestation{Data: &solid.AttestationData{
			Slot: slot, BeaconBlockRoot: head.Root, CommitteeIndex: payload, Target: cp,
		}}, []uint64{0})
	}
	vote(2, 0)
	vote(1, 1)
	vote(1, 0)
	store.OnTick(2 * store.beaconCfg.SecondsPerSlot * 1000)
	msg, ok := store.getLatestMessage(0)
	require.True(t, ok)
	require.Equal(t, LatestMessage{Slot: 1, Root: head.Root, PayloadPresent: true}, msg)
	store.OnTick(4 * store.beaconCfg.SecondsPerSlot * 1000)
	msg, ok = store.getLatestMessage(0)
	require.True(t, ok)
	require.Equal(t, LatestMessage{Slot: 2, Root: head.Root}, msg)
}

func TestFastConfirmationEnablesExecutionStatusReporting(t *testing.T) {
	direct := &execution_client.ExecutionClientDirect{}
	remote := &execution_client.ExecutionClientEngine{}
	for _, tc := range []struct {
		engine  execution_client.ExecutionEngine
		enabled *bool
	}{{direct, &direct.EnableFastConfirmation}, {remote, &remote.EnableFastConfirmation}} {
		store, _, head := executionHeadFixture(t)
		store.finalizedCheckpoint.Store(solid.Checkpoint{Root: head.Root})
		store.engine = tc.engine
		require.False(t, *tc.enabled)
		store.EnableFastConfirmation(store.FinalizedCheckpoint())
		require.True(t, *tc.enabled)
	}
}

func TestFastConfirmationHeaderOnlyAnchorVotes(t *testing.T) {
	_, anchor, _ := tests.GetBellatrixRandom()
	cfg := *anchor.BeaconConfig()
	cfg.AltairForkEpoch, cfg.BellatrixForkEpoch, cfg.CapellaForkEpoch = 0, 0, 0
	cfg.DenebForkEpoch, cfg.ElectraForkEpoch, cfg.FuluForkEpoch, cfg.GloasForkEpoch = 0, 0, 0, 0
	cfg.InitializeForkSchedule()
	store := newOverlapTestStore(t, anchor, nil, false).store
	store.beaconCfg = &cfg
	store.EnableFastConfirmation(anchor.CurrentJustifiedCheckpoint())
	root := store.AnchorRoot()
	_, hasBody := store.forkGraph.GetBlock(root)
	require.False(t, hasBody)
	slot := anchor.Slot()
	store.OnTick((anchor.GenesisTime() + (slot+3)*cfg.SecondsPerSlot) * 1000)
	balances := &fcrBalances{balances: []uint64{100, 100, 100, 100}, active: []bool{true, true, true, true}, slashed: make([]bool, 4), total: 400}
	for _, tc := range []struct {
		name    string
		offset  uint64
		present bool
		status  cltypes.PayloadStatus
	}{
		{"same slot empty", 0, false, cltypes.PayloadStatusPending},
		{"same slot full", 0, true, cltypes.PayloadStatusPending},
		{"later empty", 1, false, cltypes.PayloadStatusEmpty},
		{"later full", 1, true, cltypes.PayloadStatusFull},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for i := range 4 {
				store.latestMessages.set(i, LatestMessage{Root: root, Slot: slot + tc.offset, PayloadPresent: tc.present})
			}
			view, err := store.fastConfirmationView(store.Slot())
			require.NoError(t, err)
			require.True(t, view.gloas)
			for _, vote := range view.votes[:4] {
				require.Equal(t, root, vote.root)
				require.Equal(t, tc.status, vote.status)
			}
			if tc.offset == 0 {
				return
			}
			view.balanceIncrement = 1
			view.committees = map[uint64][]uint32{slot + 1: {0, 1, 2, 3}}
			for _, parentStatus := range []cltypes.PayloadStatus{cltypes.PayloadStatusEmpty, cltypes.PayloadStatusFull} {
				child := common.Hash{99, byte(parentStatus)}
				view.blocks[child] = fcrBlock{slot: slot + 2, parent: root, parentStatus: parentStatus}
				var discount uint64
				if parentStatus == tc.status {
					discount = 300
				}
				require.Equal(t, discount, view.emptySlotDiscount(balances, child))
			}
		})
	}
}

func TestFastConfirmationGloasInvalidPayloadKeepsEmptyPath(t *testing.T) {
	for _, tc := range []struct {
		name                                 string
		full, rejectedEnvelope, inlineParent bool
		justifiedInlineParent                bool
	}{
		{name: "EMPTY after invalid payload"},
		{name: "FULL after invalid payload", full: true},
		{name: "EMPTY after rejected envelope", rejectedEnvelope: true},
		{name: "FULL after rejected envelope", full: true, rejectedEnvelope: true},
		{name: "Gloas child of invalid Fulu block", inlineParent: true},
		{name: "Gloas child of justified Fulu block with rejected hash", inlineParent: true, justifiedInlineParent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			full := tc.full
			store, base, anchor := executionHeadFixture(t)
			graph := &invalidTrackingGraph{getFinalizedExecutionHashForkGraph: base.getFinalizedExecutionHashForkGraph, invalid: make(map[common.Hash]bool)}
			store.forkGraph = graph
			graph.headers = map[common.Hash]*cltypes.BeaconBlockHeader{anchor.Root: {}}
			graph.anchorRoot = anchor.Root
			checkpoint := solid.Checkpoint{Root: anchor.Root}
			graph.currentJustified = checkpoint
			store.finalizedCheckpoint.Store(checkpoint)
			store.justifiedCheckpoint.Store(checkpoint)
			store.unrealizedJustifiedCheckpoint.Store(checkpoint)
			store.latestMessages = newLatestMessagesStore(4)
			parent, child := common.Hash{4}, common.Hash{5}
			for i, root := range []common.Hash{parent, child} {
				block := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.GloasVersion)
				block.Block.Slot = uint64(i + 1)
				block.Block.ParentRoot = anchor.Root
				bid := block.Block.Body.SignedExecutionPayloadBid.Message
				bid.ParentBlockHash, bid.BlockHash = common.Hash{2}, common.Hash{byte(i + 4)}
				if i == 1 {
					block.Block.ParentRoot = parent
					if full || tc.justifiedInlineParent {
						bid.ParentBlockHash = common.Hash{4}
					}
				}
				addInvalidAncestorsBlock(graph, root, block)
				store.unrealizedJustifications.Store(root, checkpoint)
			}
			if tc.inlineParent {
				block := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.FuluVersion)
				block.Block.Slot, block.Block.ParentRoot = 1, anchor.Root
				block.Block.Body.ExecutionPayload.BlockHash = common.Hash{4}
				addInvalidAncestorsBlock(graph, parent, block)
			}
			switch {
			case tc.rejectedEnvelope:
				store.forkGraph = payloadVoteForkGraph{ForkGraph: graph, rejectedEnvelopes: map[common.Hash]bool{parent: true}}
				cache, err := lru.New[common.Hash, execution_client.PayloadStatus](1)
				require.NoError(t, err)
				cache.Add(common.Hash{4}, execution_client.PayloadStatusValidated)
				store.executionPayloadStatus = cache
			case tc.justifiedInlineParent:
				store.justifiedCheckpoint.Store(solid.Checkpoint{Root: parent})
				store.trackOptimisticPayloadLocked(parent, graph.blocks[parent].Block.Body.ExecutionPayload, hashCheckedInline)
				require.True(t, store.ApplyGloasHeadVerdict(common.Hash{4}, false, execution_client.ErrInvalidEnvelope))
				require.False(t, graph.IsBlockInvalid(parent))
			default:
				store.MarkPayloadStatus(parent, common.Hash{4}, execution_client.PayloadStatusInvalidated)
				require.True(t, graph.IsBlockInvalid(parent))
			}
			cutOff := full || tc.inlineParent
			require.Equal(t, tc.inlineParent && !tc.justifiedInlineParent, store.cutOffByInvalidation(parent))
			require.Equal(t, cutOff, store.cutOffByInvalidation(child))
			store.headHash, store.headSlot = child, 2
			store.setTimeWithSlotStartsRun(3 * store.beaconCfg.SecondsPerSlot * 1000)
			store.EnableFastConfirmation(checkpoint)
			for i := range 4 {
				store.latestMessages.set(i, LatestMessage{Root: child, Slot: 2})
			}
			view, err := store.fastConfirmationView(store.Slot())
			require.NoError(t, err)
			balances := &fcrBalances{balances: []uint64{100, 100, 100, 100}, active: []bool{true, true, true, true}, slashed: make([]bool, 4), total: 400}
			view.balanceIncrement = 1
			view.committees = map[uint64][]uint32{2: {0, 1, 2, 3}}
			view.headBalances = balances
			require.Equal(t, !cutOff, view.oneConfirmed(balances, parent))
			require.Equal(t, !cutOff, view.oneConfirmed(balances, child))
			want := child
			if cutOff {
				require.Zero(t, view.attestationScores(balances)[anchor.Root])
				want = anchor.Root
			}
			rule := store.fastConfirmation.rule
			require.Equal(t, want, rule.latestDescendant(view, balances, anchor.Root))
			view.slot = view.slotsPerEpoch
			require.Equal(t, !cutOff, rule.chainSafe(view, balances, child), "epoch-boundary reconfirmation must use the surviving payload path")
		})
	}
}

func TestFastConfirmationHeadAfterEligibleVote(t *testing.T) {
	f, g, cp := newPreGloasHeadTestStore()
	f.finalizedCheckpoint.Store(cp)
	f.unrealizedJustifiedCheckpoint.Store(cp)
	f.checkpointStates.Store(cp, &checkpointState{beaconConfig: f.beaconCfg, balances: []uint64{32}, actives: []byte{1}, slasheds: []byte{0}, validatorSetSize: 1})
	slot := g.headers[cp.Root].Slot + 2
	f.setTimeWithSlotStartsRun(slot * f.beaconCfg.SecondsPerSlot * 1000)
	f.EnableFastConfirmation(cp)
	supported, other := common.Hash{0x41}, common.Hash{0x42}
	for _, r := range []common.Hash{supported, other} {
		block := cltypes.NewSignedBeaconBlock(f.beaconCfg, clparams.FuluVersion)
		block.Block.ParentRoot, block.Block.Slot = cp.Root, slot-1
		g.blocks[r], g.headers[r] = block, block.SignedBeaconBlockHeader().Header
		f.updateChildren(slot-2, cp.Root, r)
		f.headSet[r] = struct{}{}
		f.unrealizedJustifications.Store(r, cp)
	}
	first, _, err := f.GetHeadNode()
	require.NoError(t, err)
	require.Equal(t, other, first.Root)
	f.ProcessAttestingIndicies(&solid.Attestation{Data: &solid.AttestationData{Slot: slot - 1, BeaconBlockRoot: supported, Target: cp}}, []uint64{0})
	root, _, err := f.GetHead(state.New(f.beaconCfg))
	require.NoError(t, err)
	require.Equal(t, supported, root, "head selection must use the justified checkpoint balances")
	snapshot, err := f.fastConfirmationView(slot)
	require.NoError(t, err)
	require.Equal(t, supported, snapshot.votes[0].root)
	require.Equal(t, supported, snapshot.head)
}

func TestFastConfirmationEquivocationWithoutLatestMessage(t *testing.T) {
	_, anchor, _ := tests.GetBellatrixRandom()
	f := newOverlapTestStore(t, anchor, nil, false).store
	f.EnableFastConfirmation(anchor.CurrentJustifiedCheckpoint())
	slot := anchor.Slot() + 1
	f.OnTick((anchor.GenesisTime() + slot*f.beaconCfg.SecondsPerSlot) * 1000)
	index := f.latestMessages.latestMessagesCount()
	f.setUnequivocating(uint64(index))
	require.True(t, f.isUnequivocating(uint64(index)))
	view, err := f.fastConfirmationView(slot)
	require.NoError(t, err)
	balances := &fcrBalances{balances: make([]uint64, index+1), active: make([]bool, index+1), slashed: make([]bool, index+1)}
	balances.balances[index], balances.active[index] = 32_000_000_000, true
	view.committees = map[uint64][]uint32{slot - 1: {uint32(index)}}
	weights := view.rangeWeights(balances, slot-1, slot-1)
	require.Equal(t, balances.balances[index], weights.total)
	require.Equal(t, balances.balances[index], weights.equivocating, "committee member is in the store's equivocation set")
}

func TestFastConfirmationProposerScoreExcludesSlashedBalance(t *testing.T) {
	_, anchor, _ := tests.GetBellatrixRandom()
	f := newOverlapTestStore(t, anchor, nil, false).store
	cp := f.FinalizedCheckpoint()
	f.EnableFastConfirmation(cp)
	slot := anchor.Slot() + 2
	f.OnTick((anchor.GenesisTime() + slot*f.beaconCfg.SecondsPerSlot) * 1000)
	view, err := f.fastConfirmationView(slot)
	require.NoError(t, err)
	increment := f.beaconCfg.EffectiveBalanceIncrement
	f.checkpointStates.Store(cp, &checkpointState{
		balances: []uint64{25 * increment, 7 * increment, 32 * increment, 32 * increment, 32 * increment, 32 * increment, 32 * increment, 32 * increment},
		actives:  []byte{0xff}, slasheds: []byte{0xfc}, unslashedActiveBalance: 32 * increment,
	})
	require.NoError(t, f.loadFastConfirmationStates(view))
	child := common.Hash{2}
	view.blocks[child] = fcrBlock{slot: slot - 1, parent: view.head, valid: true}
	view.committees[slot-1] = []uint32{0, 1}
	view.votes[0] = fcrVote{root: child}
	require.True(t, view.oneConfirmed(f.fastConfirmation.balances[cp], child))
}

func TestFastConfirmationIgnoresGossipOutsideTargetEpochWindow(t *testing.T) {
	f := newGloasWeightTreeTestStore()
	cp := solid.Checkpoint{Root: common.Hash{1}}
	f.finalizedCheckpoint.Store(cp)
	slots := f.beaconCfg.SlotsPerEpoch
	f.setTimeWithSlotStartsRun(3 * slots * f.beaconCfg.SecondsPerSlot * 1000)
	f.EnableFastConfirmation(cp)
	for _, epoch := range []uint64{1, 2} {
		f.ProcessAttestingIndicies(&solid.Attestation{Data: &solid.AttestationData{
			Slot: epoch * slots, Target: solid.Checkpoint{Epoch: epoch, Root: cp.Root}, BeaconBlockRoot: cp.Root,
		}}, []uint64{epoch})
		_, applied := f.getLatestMessage(epoch)
		require.Equal(t, epoch == 2, applied)
	}
}
