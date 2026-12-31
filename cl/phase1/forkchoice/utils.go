// Copyright 2024 The Erigon Authors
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
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"math"

	lru "github.com/hashicorp/golang-lru/v2"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/caches"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

// Slot calculates the current slot number using the time and genesis slot.
func (f *ForkChoiceStore) Slot() uint64 {
	return f.slotAtTimeMs(f.timeMs.Load())
}

func (f *ForkChoiceStore) slotAtTimeMs(timeMs uint64) uint64 {
	return f.beaconCfg.GenesisSlot + ((timeMs - utils.SecondsToMilliseconds(f.genesisTime)) / (f.beaconCfg.SecondsPerSlot * 1000))
}

// queueEmit defers an event send until after f.mu is released: Feed.Send blocks
// until every subscriber accepts the event, so a stalled subscriber must not be
// able to wedge the store. Callers hold f.mu.
func (f *ForkChoiceStore) queueEmit(emit func()) {
	f.queuedEmits = append(f.queuedEmits, emit)
}

func (f *ForkChoiceStore) queuePrune(slot uint64) {
	f.queuedPrunes = append(f.queuedPrunes, slot)
}

func (f *ForkChoiceStore) queueOperationPrune(checkpoint solid.Checkpoint) {
	f.queuedOperationPrunes = append(f.queuedOperationPrunes, checkpoint)
}

// queuedWork is the event sends and prunes taken off the queues.
type queuedWork struct {
	emits           []func()
	prunes          []uint64
	operationPrunes []solid.Checkpoint
}

// takeQueuedWorkLocked takes the queued event sends and prunes. Callers hold f.mu.
func (f *ForkChoiceStore) takeQueuedWorkLocked() queuedWork {
	work := queuedWork{emits: f.queuedEmits, prunes: f.queuedPrunes, operationPrunes: f.queuedOperationPrunes}
	f.queuedEmits = nil
	f.queuedPrunes = nil
	f.queuedOperationPrunes = nil
	return work
}

// drainQueuedWork runs queued event sends and prunes. Call after releasing f.mu.
func (f *ForkChoiceStore) drainQueuedWork() {
	f.mu.Lock()
	work := f.takeQueuedWorkLocked()
	f.mu.Unlock()
	f.runQueuedWork(work)
}

// runQueuedWork runs work taken by takeQueuedWorkLocked. Call without f.mu.
func (f *ForkChoiceStore) runQueuedWork(work queuedWork) {
	if len(work.operationPrunes) > 0 && f.operationsPool.HasPrunableOperations() {
		f.scheduleOperationPrune(work.operationPrunes[len(work.operationPrunes)-1])
	}
	for _, emit := range work.emits {
		emit()
	}
	for _, pruneSlot := range work.prunes {
		if err := f.forkGraph.Prune(pruneSlot); err != nil {
			log.Warn("Failed to prune fork graph", "pruneSlot", pruneSlot, "err", err)
		}
		f.pruneOptimisticPayloads()
		f.pruneExecutionPayloadFirstSeen(pruneSlot)
	}
}

func (f *ForkChoiceStore) scheduleOperationPrune(checkpoint solid.Checkpoint) {
	f.operationPruneMu.Lock()
	if checkpoint.Epoch <= f.operationPruneTarget.Epoch {
		f.operationPruneMu.Unlock()
		return
	}
	f.operationPruneTarget = checkpoint
	f.operationPrunePending = true
	if f.operationPruneRunning {
		f.operationPruneMu.Unlock()
		return
	}
	f.operationPruneRunning = true
	f.operationPruneMu.Unlock()
	go f.runOperationPruner()
}

func (f *ForkChoiceStore) runOperationPruner() {
	for {
		f.operationPruneMu.Lock()
		if !f.operationPrunePending {
			f.operationPruneRunning = false
			f.operationPruneMu.Unlock()
			return
		}
		checkpoint := f.operationPruneTarget
		f.operationPrunePending = false
		f.operationPruneMu.Unlock()

		if !f.operationsPool.HasPrunableOperations() {
			continue
		}
		finalizedState, err := f.GetStateAtBlockRoot(checkpoint.Root)
		if err != nil || finalizedState == nil {
			log.Warn("Failed to load finalized state for operation pruning", "root", checkpoint.Root, "err", err)
			continue
		}
		f.operationsPool.PruneFinalized(finalizedState, checkpoint.Epoch)
	}
}

// updateCheckpoints updates the justified and finalized checkpoints if new checkpoints have higher epochs.
func (f *ForkChoiceStore) updateCheckpoints(justifiedCheckpoint, finalizedCheckpoint solid.Checkpoint) {
	if justifiedCheckpoint.Epoch > f.justifiedCheckpoint.Load().(solid.Checkpoint).Epoch {
		f.checkpointStatesMu.Lock()
		f.justifiedCheckpoint.Store(justifiedCheckpoint)
		f.checkpointStatesMu.Unlock()
	}
	if finalizedCheckpoint.Epoch > f.finalizedCheckpoint.Load().(solid.Checkpoint).Epoch {
		f.finalizedCheckpoint.Store(finalizedCheckpoint)
		f.forkGraph.KeepFinalizedLightClientUpdates(finalizedCheckpoint.Root)
		f.queueOperationPrune(finalizedCheckpoint)
		f.onNewFinalized(finalizedCheckpoint)

		blockRoot := finalizedCheckpoint.Root
		blockHeader, ok := f.forkGraph.GetHeader(blockRoot)
		if !ok {
			log.Warn("Finalized block header not found", "blockRoot", blockRoot)
			return
		}
		data := &beaconevents.FinalizedCheckpointData{
			Block:               finalizedCheckpoint.Root,
			Epoch:               finalizedCheckpoint.Epoch,
			State:               blockHeader.Root,
			ExecutionOptimistic: f.IsRootOptimistic(blockRoot),
		}
		f.queueEmit(func() { f.emitters.State().SendFinalizedCheckpoint(data) })
	}
}

func (f *ForkChoiceStore) onNewFinalized(newFinalized solid.Checkpoint) {
	f.checkpointStates.Range(func(key, value any) bool {
		checkpoint := key.(solid.Checkpoint)

		if checkpoint.Epoch < newFinalized.Epoch {
			f.checkpointStates.Delete(key)
		}
		return true
	})

	// get rid of children
	finalizedSlot := newFinalized.Epoch * f.beaconCfg.SlotsPerEpoch
	f.childrens.Range(func(k, v any) bool {
		if v.(childrens).parentSlot <= finalizedSlot && k.(common.Hash) != newFinalized.Root {
			f.childrens.Delete(k)
			delete(f.headSet, k.(common.Hash))
		}
		return true
	})

	// Clean up per-block unrealized justifications/finalizations for finalized blocks.
	f.unrealizedJustifications.Range(func(k, v any) bool {
		blockRoot := k.(common.Hash)
		header, has := f.forkGraph.GetHeader(blockRoot)
		if !has || header.Slot <= finalizedSlot {
			f.unrealizedJustifications.Delete(k)
		}
		return true
	})
	f.unrealizedFinalizations.Range(func(k, v any) bool {
		blockRoot := k.(common.Hash)
		header, has := f.forkGraph.GetHeader(blockRoot)
		if !has || header.Slot <= finalizedSlot {
			f.unrealizedFinalizations.Delete(k)
		}
		return true
	})
	// Clean up block timeliness entries for finalized blocks.
	f.blockTimeliness.Range(func(k, v any) bool {
		blockRoot := k.(common.Hash)
		header, has := f.forkGraph.GetHeader(blockRoot)
		if !has || header.Slot <= finalizedSlot {
			f.blockTimeliness.Delete(k)
		}
		return true
	})
	f.advanceVerifiedFinalizedSlotLocked()
	// No block is imported on top of a fork that conflicts with finality, so a verdict for its blocks may never come.
	if f.optimisticStore != nil {
		ancestors := map[common.Hash]struct{}{}
		lowestSlot := uint64(math.MaxUint64)
		for root := newFinalized.Root; ; {
			header, has := f.forkGraph.GetHeader(root)
			if !has {
				break
			}
			ancestors[root], lowestSlot = struct{}{}, header.Slot
			root = header.ParentRoot
		}
		f.optimisticStore.PruneRoots(func(root common.Hash) bool {
			header, has := f.forkGraph.GetHeader(root)
			if !has || header.Slot < lowestSlot || header.Slot > finalizedSlot {
				return false
			}
			_, isAncestor := ancestors[root]
			return !isAncestor
		})
	}
	if f.gloasWeightTree != nil {
		f.gloasWeightTree.pruneFinalized(finalizedSlot)
	}
	maps.DeleteFunc(f.unappliedSlashings, func(_ [sha256.Size]byte, slot uint64) bool { return slot <= finalizedSlot })
	// Clean up GLOAS-specific payload votes for finalized blocks.
	// Note: envelope files are cleaned up in forkGraph.Prune().
	if newFinalized.Epoch >= f.beaconCfg.GloasForkEpoch {
		f.payloadTimelinessVote.Range(func(k, v any) bool {
			root := k.(common.Hash)
			if header, has := f.forkGraph.GetHeader(root); !has || header.Slot <= finalizedSlot {
				f.payloadTimelinessVote.Delete(k)
			}
			return true
		})
		f.payloadDataAvailabilityVote.Range(func(k, v any) bool {
			// Key is stored as common.Hash
			root := k.(common.Hash)
			if header, has := f.forkGraph.GetHeader(root); !has || header.Slot <= finalizedSlot {
				f.payloadDataAvailabilityVote.Delete(k)
			}
			return true
		})
	}

	// Guard against uint64 underflow during the first 3 epochs after genesis.
	if newFinalized.Epoch > 3 {
		slotToPrune := ((newFinalized.Epoch - 3) * f.beaconCfg.SlotsPerEpoch) - 1
		for root := newFinalized.Root; ; {
			header, has := f.forkGraph.GetHeader(root)
			if !has {
				break
			}
			slotToPrune = min(slotToPrune, header.Slot)
			if f.forkGraph.HasBeaconStateOnDisk(root) {
				break
			}
			root = header.ParentRoot
		}
		f.queuePrune(slotToPrune)
	}
}

// updateCheckpoints updates the justified and finalized checkpoints if new checkpoints have higher epochs.
func (f *ForkChoiceStore) updateUnrealizedCheckpoints(justifiedCheckpoint, finalizedCheckpoint solid.Checkpoint) {
	if justifiedCheckpoint.Epoch > f.unrealizedJustifiedCheckpoint.Load().(solid.Checkpoint).Epoch {
		f.unrealizedJustifiedCheckpoint.Store(justifiedCheckpoint)
	}
	if finalizedCheckpoint.Epoch > f.unrealizedFinalizedCheckpoint.Load().(solid.Checkpoint).Epoch {
		f.unrealizedFinalizedCheckpoint.Store(finalizedCheckpoint)
	}
}

// computeEpochAtSlot calculates the epoch at a given slot number.
func (f *ForkChoiceStore) computeEpochAtSlot(slot uint64) uint64 {
	return slot / f.beaconCfg.SlotsPerEpoch
}

// computeStartSlotAtEpoch calculates the starting slot of a given epoch.
func (f *ForkChoiceStore) computeStartSlotAtEpoch(epoch uint64) uint64 {
	return epoch * f.beaconCfg.SlotsPerEpoch
}

// computeSlotsSinceEpochStart calculates the number of slots since the start of the epoch of a given slot.
func (f *ForkChoiceStore) computeSlotsSinceEpochStart(slot uint64) uint64 {
	return slot - f.computeStartSlotAtEpoch(f.computeEpochAtSlot(slot))
}

// ancestorAndChild walks headers only. A tip at or before slot has no child on this path.
func (f *ForkChoiceStore) ancestorAndChild(root common.Hash, slot uint64) (ancestor, child common.Hash, ok bool) {
	for {
		header, found := f.forkGraph.GetHeader(root)
		if !found {
			return common.Hash{}, common.Hash{}, false
		}
		if header.Slot <= slot {
			return root, child, true
		}
		child, root = root, header.ParentRoot
	}
}

func (f *ForkChoiceStore) getAncestor(node ForkChoiceNode, slot uint64) ForkChoiceNode {
	unknown := ForkChoiceNode{PayloadStatus: cltypes.PayloadStatusPending}
	parentRoot, childRoot, ok := f.ancestorAndChild(node.Root, slot)
	if !ok {
		return unknown
	}
	if parentRoot == node.Root {
		return node
	}
	child, hasChild := f.forkGraph.GetBlock(childRoot)
	if !hasChild || child == nil {
		return unknown
	}
	status := f.getParentPayloadStatus(child.Block)
	// Prune runs outside f.mu: re-read the header so a prune between the reads gives its own result, not a mix.
	if _, stillStored := f.forkGraph.GetHeader(parentRoot); !stillStored {
		return unknown
	}
	return ForkChoiceNode{Root: parentRoot, PayloadStatus: status}
}

// IsFinalizedPayloadEmpty requires a finalized descendant that skipped this exact
// payload. The checkpoint block itself has no finalized payload choice yet.
func (f *ForkChoiceStore) IsFinalizedPayloadEmpty(root common.Hash, slot uint64) bool {
	finalized := f.FinalizedCheckpoint()
	if slot >= f.computeStartSlotAtEpoch(finalized.Epoch) || root == finalized.Root {
		return false
	}
	// Avoid walking the retained history for every retry of a pruned root.
	if header, ok := f.forkGraph.GetHeader(root); !ok || header.Slot != slot {
		return false
	}
	parent, child, ok := f.ancestorAndChild(finalized.Root, slot)
	if !ok || parent != root {
		return false
	}
	// The fork-choice default for missing bids and pre-Gloas parents is EMPTY.
	// Dropping a column retry requires positive evidence from both Gloas bids.
	parentBid, childBid := f.executionPayloadBid(parent), f.executionPayloadBid(child)
	return parentBid != nil && childBid != nil && childBid.ParentBlockHash != parentBid.BlockHash
}

type ancestorKey struct {
	root common.Hash
	slot uint64
}

// ancestorCacheSize covers the heads and target slots that gossip attestations name at the same time.
const ancestorCacheSize = 1024

func newAncestorCache() *lru.Cache[ancestorKey, ForkChoiceNode] {
	cache, err := lru.New[ancestorKey, ForkChoiceNode](ancestorCacheSize)
	if err != nil {
		panic(err)
	}
	return cache
}

// Ancestor returns the ancestor of root at slot with its payload status (Gloas:EIP7732). Found ancestors are cached
// by root and slot: blocks never change and pruning removes the oldest slots first, so while the cached ancestor is
// stored, the walk would return it again. The anchor is not cached: it has no block, so pruning keeps its header.
func (f *ForkChoiceStore) Ancestor(root common.Hash, slot uint64) ForkChoiceNode {
	key := ancestorKey{root: root, slot: slot}
	if f.ancestors != nil {
		if node, ok := f.ancestors.Get(key); ok {
			if _, stored := f.forkGraph.GetHeader(node.Root); stored {
				return node
			}
			f.ancestors.Remove(key)
		}
	}
	node := f.getAncestor(ForkChoiceNode{
		Root:          root,
		PayloadStatus: cltypes.PayloadStatusPending,
	}, slot)
	if f.ancestors != nil && node.Root != (common.Hash{}) && node.Root != f.forkGraph.AnchorRoot() {
		f.ancestors.Add(key, node)
	}
	return node
}

// copyDestinationsSize keeps one destination warm for the steady copy of the current state; a
// concurrent reader copies into a new state. Each parked destination stays resident and keeps the
// validator chunks it shared at its last copy.
const copyDestinationsSize = 1

// copyCurrentStatePooledLocked is copyCurrentStateLocked into a destination from
// copyDestinations. It takes one only for a current root, which the replay path does not use.
func (f *ForkChoiceStore) copyCurrentStatePooledLocked(blockRoot common.Hash) (*state.CachingBeaconState, bool, error) {
	if f.forkGraph.CurrentStateLocked(blockRoot) == nil {
		return nil, false, nil
	}
	var reuse *state.CachingBeaconState
	select {
	case reuse = <-f.copyDestinations:
	default:
	}
	return f.copyCurrentStateLocked(blockRoot, reuse)
}

func (f *ForkChoiceStore) putCopyDestination(s *state.CachingBeaconState) {
	select {
	case f.copyDestinations <- s:
	default:
	}
}

// getCheckpointState computes and caches checkpoint states.
func (f *ForkChoiceStore) getCheckpointState(checkpoint solid.Checkpoint) (*checkpointState, error) {
	if cached, ok := f.checkpointStates.Load(checkpoint); ok {
		return cached.(*checkpointState), nil
	}
	if f.forkGraph == nil {
		return nil, errors.New("getCheckpointState: forkGraph not initialized")
	}
	return f.checkpointStateOnce(checkpoint, "current", func() (*checkpointState, error) {
		var cached *checkpointState
		var baseState *state.CachingBeaconState
		var current bool
		var err error
		func() {
			f.mu.RLock()
			defer f.mu.RUnlock()
			if cs, ok := f.checkpointStates.Load(checkpoint); ok {
				cached = cs.(*checkpointState)
				return
			}
			baseState, current, err = f.copyCurrentStatePooledLocked(checkpoint.Root)
		}()
		if cached != nil || err != nil {
			return cached, err
		}
		if !current {
			return f.replayCheckpointStateOnce(checkpoint)
		}
		defer f.putCopyDestination(baseState)
		return f.buildCheckpointState(checkpoint, baseState)
	})
}

func (f *ForkChoiceStore) getCheckpointStateLocked(checkpoint solid.Checkpoint) (*checkpointState, error) {
	if cached, ok := f.checkpointStates.Load(checkpoint); ok {
		return cached.(*checkpointState), nil
	}
	if f.forkGraph == nil {
		return nil, errors.New("getCheckpointState: forkGraph not initialized")
	}
	baseState, current, err := f.copyCurrentStatePooledLocked(checkpoint.Root)
	if err != nil {
		return nil, err
	}
	if current {
		defer f.putCopyDestination(baseState)
		return f.buildCheckpointState(checkpoint, baseState)
	}
	return f.replayCheckpointStateOnce(checkpoint)
}

// replayCheckpointStateOnce never takes f.mu, so callers that hold it can join its flight.
func (f *ForkChoiceStore) replayCheckpointStateOnce(checkpoint solid.Checkpoint) (*checkpointState, error) {
	return f.checkpointStateOnce(checkpoint, "replay", func() (*checkpointState, error) {
		baseState, err := f.forkGraph.ReplayState(checkpoint.Root)
		if err != nil {
			return nil, err
		}
		return f.buildCheckpointState(checkpoint, baseState)
	})
}

func (f *ForkChoiceStore) checkpointStateOnce(checkpoint solid.Checkpoint, flight string, build func() (*checkpointState, error)) (*checkpointState, error) {
	cs, err, _ := f.checkpointStateBuilds.Do(fmt.Sprintf("%s:%d:%x", flight, checkpoint.Epoch, checkpoint.Root), func() (any, error) {
		if cached, ok := f.checkpointStates.Load(checkpoint); ok {
			return cached.(*checkpointState), nil
		}
		return build()
	})
	if err != nil {
		return nil, err
	}
	return cs.(*checkpointState), nil
}

func (f *ForkChoiceStore) buildCheckpointState(checkpoint solid.Checkpoint, baseState *state.CachingBeaconState) (*checkpointState, error) {
	if baseState == nil {
		return nil, errors.New("getCheckpointState: baseState not found in graph")
	}
	// By default use the no change encoding to signal that there is no future epoch here.
	if baseState.Slot() < f.computeStartSlotAtEpoch(checkpoint.Epoch) {
		log.Debug("Long checkpoint detected")
		// If we require to change it then process the future epoch
		if err := transition.DefaultMachine.ProcessSlots(baseState, f.computeStartSlotAtEpoch(checkpoint.Epoch)); err != nil {
			return nil, err
		}
	}
	epoch := state.Epoch(baseState.BeaconState)
	var shuffledSet []uint32
	if f.beaconCfg.MinSeedLookahead == 1 && f.beaconCfg.MaxSeedLookahead >= 1 {
		dependentSlot := computeShufflingDependentSlot(epoch, f.beaconCfg.MinSeedLookahead, f.beaconCfg.SlotsPerEpoch)
		if root, err := baseState.GetBlockRootAtSlot(dependentSlot); err == nil {
			shuffledSet, _ = caches.ShuffledIndiciesCacheGlobal.Get(epoch, root)
		}
	}
	mixes := baseState.RandaoMixes()
	f.publicKeysRegistry.AddState(checkpoint, baseState)
	// A fork upgrade changes the fork of baseState in place, so the checkpoint state keeps a copy.
	checkpointState := newCheckpointState(f.beaconCfg, f.publicKeysRegistry, baseState.ValidatorSet(),
		mixes, baseState.GenesisValidatorsRoot(), baseState.Fork().Copy(), getUnslashedActiveBalance(baseState), epoch, checkpoint, shuffledSet)
	if f.belowFinalized(checkpoint) {
		return checkpointState, nil
	}
	// Cache in memory what we are left with.
	f.storeCheckpointState(checkpoint, checkpointState)
	if f.belowFinalized(checkpoint) {
		f.checkpointStates.Delete(checkpoint)
	}
	return checkpointState, nil
}

func (f *ForkChoiceStore) belowFinalized(checkpoint solid.Checkpoint) bool {
	finalized, ok := f.finalizedCheckpoint.Load().(solid.Checkpoint)
	return ok && checkpoint.Epoch < finalized.Epoch
}

// storeCheckpointState stores the state, then evicts the lowest-epoch entries
// above maxCheckpointStates, but never the current justified state, which is read
// to compute the head, or the state just stored.
func (f *ForkChoiceStore) storeCheckpointState(checkpoint solid.Checkpoint, checkpointState *checkpointState) {
	f.checkpointStatesMu.Lock()
	defer f.checkpointStatesMu.Unlock()

	f.checkpointStates.Store(checkpoint, checkpointState)
	for {
		justified := f.justifiedCheckpoint.Load().(solid.Checkpoint)
		count := 0
		var oldest solid.Checkpoint
		hasOldest := false
		f.checkpointStates.Range(func(key, _ any) bool {
			count++
			candidate := key.(solid.Checkpoint)
			if candidate == justified || candidate == checkpoint {
				return true
			}
			if !hasOldest || candidate.Epoch < oldest.Epoch {
				oldest = candidate
				hasOldest = true
			}
			return true
		})
		if count <= maxCheckpointStates || !hasOldest {
			return
		}
		f.checkpointStates.Delete(oldest)
	}
}

func getUnslashedActiveBalance(beaconState *state.CachingBeaconState) uint64 {
	epoch := state.Epoch(beaconState)
	var total uint64
	beaconState.ForEachValidator(func(validator solid.ValidatorView, _, _ int) bool {
		if validator.Active(epoch) && !validator.Slashed() {
			total += validator.EffectiveBalance()
		}
		return true
	})
	return max(beaconState.BeaconConfig().EffectiveBalanceIncrement, total)
}
