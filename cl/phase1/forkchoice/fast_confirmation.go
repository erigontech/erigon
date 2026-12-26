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
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/common"
)

var errFastConfirmationSnapshotChanged = errors.New("fork choice changed during fast confirmation snapshot")

type publishedConfirmation struct {
	root            common.Hash
	reconfirmBySlot uint64
}

type fastConfirmationTracker struct {
	mu                 sync.Mutex
	rule               *fastConfirmation
	result             atomic.Pointer[publishedConfirmation]
	changed            chan struct{}
	lastSlot           uint64
	attempted          bool
	balances           map[solid.Checkpoint]*fcrBalances
	anchorVotingSource solid.Checkpoint
}

func (f *ForkChoiceStore) GetExecutionFinalityHashes(head, finalizedFallback, safeFallback common.Hash) (common.Hash, common.Hash) {
	if f.fastConfirmation == nil {
		return finalizedFallback, safeFallback
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	finalizedRoot := f.FinalizedCheckpoint().Root
	finalized := f.finalizedExecutionHashLocked(finalizedRoot)
	result := f.fastConfirmation.result.Load()
	slot := f.Slot()
	if result == nil || result.root == finalizedRoot || slot > result.reconfirmBySlot {
		return finalized, finalized
	}
	header, ok := f.forkGraph.GetHeader(result.root)
	if !ok || f.computeEpochAtSlot(header.Slot)+1 < f.computeEpochAtSlot(slot) {
		return finalized, finalized
	}
	finalizedHeader, ok := f.forkGraph.GetHeader(finalizedRoot)
	if !ok || header.Slot < finalizedHeader.Slot || f.getAncestor(ForkChoiceNode{Root: head, PayloadStatus: cltypes.PayloadStatusPending}, header.Slot).Root != result.root {
		return finalized, finalized
	}
	if safe := f.finalizedExecutionHashLocked(result.root); safe != (common.Hash{}) {
		return finalized, safe
	}
	return finalized, finalized
}

func (f *ForkChoiceStore) EnableFastConfirmation(anchorVotingSource solid.Checkpoint) {
	switch engine := f.engine.(type) {
	case *execution_client.ExecutionClientDirect:
		engine.EnableFastConfirmation = true
	case *execution_client.ExecutionClientEngine:
		engine.EnableFastConfirmation = true
	}
	f.fastConfirmation = &fastConfirmationTracker{
		rule:               newFastConfirmation(f.FinalizedCheckpoint()),
		changed:            make(chan struct{}, 1),
		anchorVotingSource: anchorVotingSource,
	}
}

func (f *ForkChoiceStore) FastConfirmationChanged() <-chan struct{} {
	if f.fastConfirmation == nil {
		return nil
	}
	return f.fastConfirmation.changed
}

type FastConfirmationVariables struct {
	PreviousEpochObservedJustifiedCheckpoint  solid.Checkpoint
	CurrentEpochObservedJustifiedCheckpoint   solid.Checkpoint
	PreviousEpochGreatestUnrealizedCheckpoint solid.Checkpoint
	PreviousSlotHead                          common.Hash
	CurrentSlotHead                           common.Hash
	ConfirmedRoot                             common.Hash
}

func (f *ForkChoiceStore) FastConfirmationVariablesForSpecTest() (FastConfirmationVariables, bool) {
	tracker := f.fastConfirmation
	if tracker == nil {
		return FastConfirmationVariables{}, false
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	return FastConfirmationVariables{
		PreviousEpochObservedJustifiedCheckpoint:  tracker.rule.previousObserved,
		CurrentEpochObservedJustifiedCheckpoint:   tracker.rule.currentObserved,
		PreviousEpochGreatestUnrealizedCheckpoint: tracker.rule.greatestUnrealized,
		PreviousSlotHead: tracker.rule.previousSlotHead,
		CurrentSlotHead:  tracker.rule.currentSlotHead,
		ConfirmedRoot:    tracker.rule.confirmedRoot,
	}, true
}

func (f *ForkChoiceStore) OnFastConfirmation(ctx context.Context, nowMs uint64, applyPending func(context.Context) error) (err error) {
	tracker := f.fastConfirmation
	if tracker == nil {
		return nil
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	slot := f.slotAtTimeMs(nowMs)
	if f.Slot() != slot {
		return nil
	}
	if tracker.attempted && tracker.lastSlot == slot {
		return nil
	}
	previousSlot, attempted := tracker.lastSlot, tracker.attempted
	tracker.attempted, tracker.lastSlot = true, slot
	reset := func() {
		tracker.rule = newFastConfirmation(f.FinalizedCheckpoint())
		tracker.balances = nil
		f.publishConfirmation(tracker.rule.confirmedRoot, slot)
	}
	slotStart := (f.genesisTime + slot*f.beaconCfg.SecondsPerSlot) * 1000
	deadline := slotStart + f.getAttestationDueMs(slot/f.beaconCfg.SlotsPerEpoch)
	if !f.synced.Load() || nowMs >= deadline {
		reset()
		return nil
	}
	if attempted && slot != previousSlot+1 {
		reset()
	}
	defer func() {
		if errors.Is(err, errFastConfirmationSnapshotChanged) {
			tracker.attempted, tracker.lastSlot = attempted, previousSlot
			err = nil
		} else if err != nil {
			reset()
		}
	}()
	started := time.Now()
	if applyPending != nil {
		pendingCtx, cancel := context.WithTimeout(ctx, time.Duration(deadline-nowMs)*time.Millisecond)
		err := applyPending(pendingCtx)
		cancel()
		if err != nil {
			return fmt.Errorf("fast confirmation pending attestations: %w", err)
		}
	}
	view, err := f.fastConfirmationView(slot)
	if err != nil {
		return err
	}
	if f.Slot() != slot || nowMs+uint64(time.Since(started).Milliseconds()) >= deadline {
		reset()
		return nil
	}
	tracker.rule.updateVariables(view)
	if err := f.loadFastConfirmationStates(view); err != nil {
		return err
	}
	previousKey := f.checkpointForForkChoice(tracker.rule.previousObserved)
	currentKey := f.checkpointForForkChoice(tracker.rule.currentObserved)
	previous := tracker.balances[previousKey]
	current := tracker.balances[currentKey]
	root := tracker.rule.latestConfirmed(view, previous, current)
	if f.Slot() != slot || nowMs+uint64(time.Since(started).Milliseconds()) >= slotStart+f.beaconCfg.SecondsPerSlot*1000 {
		reset()
		return nil
	}
	tracker.rule.confirmedRoot = root
	tracker.balances = map[solid.Checkpoint]*fcrBalances{previousKey: previous, currentKey: current}
	f.publishConfirmation(root, slot)
	return nil
}

func (f *ForkChoiceStore) loadFastConfirmationStates(v *fcrView) error {
	tracker := f.fastConfirmation
	if tracker.balances == nil {
		tracker.balances = make(map[solid.Checkpoint]*fcrBalances)
	}
	for _, cp := range []solid.Checkpoint{tracker.rule.previousObserved, tracker.rule.currentObserved} {
		key := f.checkpointForForkChoice(cp)
		if _, ok := tracker.balances[key]; ok {
			continue
		}
		cs, err := f.getCheckpointState(key)
		if err != nil {
			return fmt.Errorf("fast confirmation balance source: %w", err)
		}
		b := &fcrBalances{proposerScore: getProposerScore(f, cs), balances: cs.balances, active: make([]bool, len(cs.balances)), slashed: make([]bool, len(cs.balances))}
		for i, balance := range cs.balances {
			b.active[i], b.slashed[i] = cs.isForkChoiceVoter(i), readFromBitset(cs.slasheds, i)
			if b.active[i] {
				b.total += balance
			}
		}
		b.total = max(b.total, v.balanceIncrement)
		tracker.balances[key] = b
	}
	headState, err := f.GetOwnedStateAtBlockRoot(v.head, nil)
	if err != nil {
		return err
	}
	if headState == nil {
		return errors.New("fast confirmation head state unavailable")
	}
	epoch := v.slot / v.slotsPerEpoch
	firstEpoch := uint64(0)
	if epoch > 2 {
		firstEpoch = epoch - 2
	}
	v.committees = make(map[uint64][]uint32)
	if v.izar {
		if err := f.loadIzarSlotCommittees(v, firstEpoch, epoch); err != nil {
			return err
		}
	} else {
		for e := firstEpoch; e <= epoch; e++ {
			for slot := e * v.slotsPerEpoch; slot < (e+1)*v.slotsPerEpoch; slot++ {
				for index := uint64(0); index < headState.CommitteeCount(e); index++ {
					committee, err := headState.GetBeaconCommitee(slot, index)
					if err != nil {
						return err
					}
					v.committees[slot] = append(v.committees[slot], committee...)
				}
			}
		}
	}
	if state.Epoch(headState) < epoch {
		if err := transition.DefaultMachine.ProcessSlots(headState, epoch*v.slotsPerEpoch); err != nil {
			return err
		}
	}
	if v.izar {
		coreBalance, err := state.GetTotalCoreBalance(headState)
		if err != nil {
			return err
		}
		set, err := state.GetAttestingSet(headState, epoch)
		if err != nil {
			return err
		}
		b := &fcrBalances{
			balances: make([]uint64, headState.ValidatorLength()),
			active:   make([]bool, headState.ValidatorLength()),
			slashed:  make([]bool, headState.ValidatorLength()),
			total:    coreBalance,
		}
		for i := range set.Core.Length() {
			idx := int(set.Core.Get(i))
			validator, err := headState.ValidatorForValidatorIndex(idx)
			if err != nil {
				return err
			}
			b.balances[idx] = validator.EffectiveBalance()
			b.active[idx] = true
			b.slashed[idx] = validator.Slashed()
		}
		v.headBalances = b
		return nil
	}
	b := &fcrBalances{balances: make([]uint64, headState.ValidatorLength()), active: make([]bool, headState.ValidatorLength()), slashed: make([]bool, headState.ValidatorLength()), total: headState.GetTotalActiveBalance()}
	headState.ForEachValidator(func(validator solid.ValidatorView, index, total int) bool {
		b.balances[index], b.active[index], b.slashed[index] = validator.EffectiveBalance(), validator.Active(epoch), validator.Slashed()
		return true
	})
	v.headBalances = b
	return nil
}

func (f *ForkChoiceStore) loadIzarSlotCommittees(v *fcrView, firstEpoch, epoch uint64) error {
	type ancestorEpochKey struct {
		root  common.Hash
		epoch uint64
	}
	baseStates := make(map[common.Hash]*state.CachingBeaconState)
	epochStates := make(map[ancestorEpochKey]*state.CachingBeaconState)
	for e := firstEpoch; e <= epoch; e++ {
		for slot := e * v.slotsPerEpoch; slot < (e+1)*v.slotsPerEpoch; slot++ {
			ancestor := f.getAncestor(ForkChoiceNode{Root: v.head, PayloadStatus: cltypes.PayloadStatusPending}, slot)
			if ancestor.Root == (common.Hash{}) {
				continue
			}
			key := ancestorEpochKey{root: ancestor.Root, epoch: e}
			shufflingSource, ok := epochStates[key]
			if !ok {
				base, hasBase := baseStates[ancestor.Root]
				if !hasBase {
					var err error
					base, err = f.GetOwnedStateAtBlockRoot(ancestor.Root, nil)
					if err != nil {
						return err
					}
					if base == nil {
						return fmt.Errorf("fast confirmation ancestor state unavailable for %x", ancestor.Root)
					}
					baseStates[ancestor.Root] = base
				}
				shufflingSource = base
				if state.Epoch(shufflingSource) < e {
					var err error
					shufflingSource, err = base.Copy()
					if err != nil {
						return err
					}
					if err := transition.DefaultMachine.ProcessSlots(shufflingSource, e*v.slotsPerEpoch); err != nil {
						return err
					}
				}
				epochStates[key] = shufflingSource
			}
			for index := uint64(0); index < shufflingSource.CommitteeCount(e); index++ {
				committee, err := shufflingSource.GetBeaconCommitee(slot, index)
				if err != nil {
					return err
				}
				v.committees[slot] = append(v.committees[slot], committee...)
			}
		}
	}
	return nil
}

func (f *ForkChoiceStore) publishConfirmation(root common.Hash, slot uint64) {
	t := f.fastConfirmation
	// The rule has the whole first slot of the next epoch to reconfirm this root.
	reconfirmBy := f.computeStartSlotAtEpoch(f.computeEpochAtSlot(slot) + 1)
	result := publishedConfirmation{root: root, reconfirmBySlot: reconfirmBy}
	if previous := t.result.Swap(&result); previous == nil || *previous != result {
		t.notifyChanged()
	}
}

func (t *fastConfirmationTracker) notifyChanged() {
	select {
	case t.changed <- struct{}{}:
	default:
	}
}

func (f *ForkChoiceStore) fastConfirmationView(slot uint64) (*fcrView, error) {
	head, headSlot, err := f.GetHeadNode()
	if err != nil {
		return nil, err
	}
	epoch := slot / f.beaconCfg.SlotsPerEpoch
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.Slot() != slot || f.slotStartsRunThrough != slot || f.headHash != head.Root {
		return nil, errFastConfirmationSnapshotChanged
	}
	if headSlot/f.beaconCfg.SlotsPerEpoch+1 < epoch {
		return nil, errors.New("fast confirmation head is stale")
	}
	v := &fcrView{
		slot: slot, slotsPerEpoch: f.beaconCfg.SlotsPerEpoch, balanceIncrement: f.beaconCfg.EffectiveBalanceIncrement,
		head: head.Root, finalized: f.finalizedCheckpoint.Load().(solid.Checkpoint), unrealized: f.unrealizedJustifiedCheckpoint.Load().(solid.Checkpoint),
		blocks: make(map[common.Hash]fcrBlock), gloas: f.beaconCfg.GetCurrentStateVersion(epoch) >= clparams.GloasVersion,
		izar: f.beaconCfg.GetCurrentStateVersion(epoch) >= clparams.IzarVersion,
	}
	var metadataErr error
	var validatedRoots []common.Hash
	addChain := func(root common.Hash) {
		for root != (common.Hash{}) {
			if _, has := v.blocks[root]; has {
				break
			}
			header, has := f.forkGraph.GetHeader(root)
			if !has {
				break
			}
			unrealized, hasUnrealized := f.getUnrealizedJustification(root)
			if !hasUnrealized && header.Slot > v.finalized.Epoch*v.slotsPerEpoch {
				metadataErr = fmt.Errorf("fast confirmation missing unrealized justification for %x", root)
				return
			}
			source := unrealized
			if header.Slot/f.beaconCfg.SlotsPerEpoch == epoch {
				if root == f.forkGraph.AnchorRoot() {
					source = f.fastConfirmation.anchorVotingSource
				} else {
					var hasSource bool
					source, hasSource = f.forkGraph.GetCurrentJustifiedCheckpoint(root)
					if !hasSource {
						metadataErr = fmt.Errorf("fast confirmation missing voting source for %x", root)
						return
					}
				}
			}
			markedInvalid := f.forkGraph.IsBlockInvalid(root)
			block := fcrBlock{slot: header.Slot, parent: header.ParentRoot, valid: !markedInvalid, unrealized: unrealized, votingSource: source}
			block.fullPayloadInvalid = v.gloas && f.fullPayloadInvalid(root)
			if bid := f.executionPayloadBid(root); bid != nil {
				signed, ok := f.forkGraph.GetBlock(root)
				if ok {
					block.parentStatus = f.getParentPayloadStatus(signed.Block)
				}
				block.valid = !f.cutOffByInvalidation(root) && (bid.ParentBlockHash == f.finalizedExecutionHashLocked(v.finalized.Root) || f.payloadValidatedLocked(common.Hash{}, bid.ParentBlockHash))
			} else {
				version := f.beaconCfg.GetCurrentStateVersion(header.Slot / v.slotsPerEpoch)
				if signed, ok := f.forkGraph.GetBlock(root); ok {
					version = signed.Version()
				}
				block.invalidPreGloasBlock = version < clparams.GloasVersion && markedInvalid
				if version >= clparams.BellatrixVersion {
					status, known := f.payloadStatusAuthority(root)
					block.valid = block.valid && known && status == execution_client.PayloadStatusValidated
					if block.valid {
						validatedRoots = append(validatedRoots, root)
					}
				}
			}
			v.blocks[root] = block
			root = header.ParentRoot
		}
	}
	rule := f.fastConfirmation.rule
	for _, root := range []common.Hash{head.Root, v.finalized.Root, rule.confirmedRoot, rule.currentSlotHead, rule.previousSlotHead, rule.currentObserved.Root, rule.previousObserved.Root, rule.greatestUnrealized.Root} {
		addChain(root)
	}
	store := f.latestMessages
	store.mu.RLock()
	defer store.mu.RUnlock()
	if f.hasEquivocator {
		v.equivocating = slices.Clone(f.equivocatingIndicies)
	}
	v.votes = make([]fcrVote, len(store.messages))
	for i := range v.votes {
		var message LatestMessage
		if c := &store.messages[i]; c.slotAndPayload&messagePresentBit != 0 {
			message.Root, message.Epoch = c.Root, uint64(c.Epoch)
			message.Slot, message.PayloadPresent = uint64(c.slotAndPayload)&maxCompactSlot, c.slotAndPayload&payloadPresentBit != 0
		} else {
			message = store.overflow[i]
		}
		var vote fcrVote
		if message.Root != (common.Hash{}) && message.Slot < slot {
			vote.root, vote.epoch, vote.status = message.Root, message.Epoch, cltypes.PayloadStatusPending
			addChain(message.Root)
			if v.gloas {
				vote.epoch = message.Slot / v.slotsPerEpoch
				if block, ok := v.blocks[message.Root]; ok && block.slot < message.Slot {
					vote.status = cltypes.PayloadStatusEmpty
					if message.PayloadPresent {
						vote.status = cltypes.PayloadStatusFull
					}
				}
			}
		}
		v.votes[i] = vote
	}
	if metadataErr != nil {
		return nil, metadataErr
	}
	for _, root := range validatedRoots {
		for parent := v.blocks[root].parent; parent != (common.Hash{}); {
			block, ok := v.blocks[parent]
			if !ok || block.valid || f.forkGraph.IsBlockInvalid(parent) {
				break
			}
			block.valid = true
			v.blocks[parent] = block
			parent = block.parent
		}
	}
	return v, nil
}
