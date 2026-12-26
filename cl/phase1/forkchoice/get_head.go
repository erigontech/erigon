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
	"bytes"
	"errors"
	"math/rand"
	"slices"
	"time"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	log "github.com/erigontech/erigon/common/log/v3"
)

type auxiliaryStateView func(synced_data.ViewHeadStateFn) error

type publishedHead struct {
	ForkChoiceNode
	optimisticFallback bool
}

var errHeadWouldWait = errors.New("head read would wait")

// lockStoreForHead takes f.mu for head selection, runs the slot starts up to the current slot and returns the latest
// slot whose slot start has run. A tick stores the time before it runs or defers the slot start, so the proposer
// boost, the checkpoints and the cached head can still belong to an earlier slot. Head selection must use the returned
// slot, not read the time again. A try call leaves the slot starts to the tick and reports false, because an
// epoch-start promotion can wait for checkpointStatesMu.
func (f *ForkChoiceStore) lockStoreForHead(try bool) (uint64, bool) {
	if !try {
		f.mu.Lock()
	} else if !f.mu.TryLock() {
		return 0, false
	}
	if f.Slot() > f.slotStartsRunThrough {
		if try {
			f.mu.Unlock()
			return 0, false
		}
		f.runSlotStartsToStoreSlotLocked()
	}
	return f.slotStartsRunThrough, true
}

func (f *ForkChoiceStore) rlockStore(try bool) bool {
	if try {
		return f.mu.TryRLock()
	}
	f.mu.RLock()
	return true
}

// accountWeights updates the weights of the validators, given the vote and given an head leaf.
func (f *ForkChoiceStore) accountWeights(votes, weights map[common.Hash]uint64, justifedRoot, leaf common.Hash) {
	curr := leaf
	accumulated := uint64(0)
	for curr != justifedRoot {
		accumulated += votes[curr]
		votes[curr] = 0 // make sure we don't double count
		weights[curr] += accumulated
		if f.cutOffByInvalidation(curr) {
			accumulated = 0
		}
		header, has := f.forkGraph.GetHeader(curr)
		if !has {
			return
		}
		curr = header.ParentRoot
	}
}

const (
	sampleFactor = 100
	sampleBasis  = 80
)

func (f *ForkChoiceStore) computeVotes(justifiedCheckpoint solid.Checkpoint, justificationState *checkpointState, auxilliaryState *state.CachingBeaconState) map[common.Hash]uint64 {
	votes := make(map[common.Hash]uint64)
	if auxilliaryState != nil {
		gen := rand.New(rand.NewSource(time.Now().UnixNano()))
		count := f.latestMessages.latestMessagesCount()
		if validatorCount := auxilliaryState.ValidatorSet().Length(); validatorCount < count {
			count = validatorCount
		}
		startIdx, step := voteSampleBounds(count, f.probabilisticHeadGetter, gen)
		for validatorIndex := startIdx; validatorIndex < count; validatorIndex += step {
			message, hasLatestMessage := f.latestMessages.get(validatorIndex)
			v := auxilliaryState.ValidatorSet().Get(validatorIndex)
			if !v.Active(justifiedCheckpoint.Epoch) || v.Slashed() {
				continue
			}
			if !hasLatestMessage || f.isUnequivocating(uint64(validatorIndex)) {
				continue
			}
			votes[message.Root] += v.EffectiveBalance()
		}
		boostRoot := f.proposerBoostRoot.Load().(common.Hash)
		if boostRoot != (common.Hash{}) {
			var activeBalance uint64
			if cachedState, ok := f.checkpointStates.Load(justifiedCheckpoint); ok {
				activeBalance = cachedState.(*checkpointState).unslashedActiveBalance
			} else {
				activeBalance = getUnslashedActiveBalance(auxilliaryState)
			}
			boost := activeBalance / f.beaconCfg.SlotsPerEpoch
			votes[boostRoot] += (boost * f.beaconCfg.ProposerScoreBoost) / 100
		}
	} else {
		votes = f.voteTally.votes(f, justifiedCheckpoint, justificationState)
		boostRoot := f.proposerBoostRoot.Load().(common.Hash)
		if boostRoot != (common.Hash{}) {
			boost := justificationState.unslashedActiveBalance / justificationState.beaconConfig.SlotsPerEpoch
			votes[boostRoot] += (boost * justificationState.beaconConfig.ProposerScoreBoost) / 100
		}
	}

	return votes
}

func voteSampleBounds(count int, probabilistic bool, gen *rand.Rand) (int, int) {
	if !probabilistic || count == 0 {
		return 0, 1
	}
	startLimit := min(count, sampleBasis)
	return gen.Intn(startLimit), sampleBasis + gen.Intn(sampleFactor)
}

// GetHead returns the head of the fork choice store.
// Dispatches to GLOAS or pre-GLOAS implementation based on current epoch.
func (f *ForkChoiceStore) GetHead(auxilliaryState *state.CachingBeaconState) (common.Hash, uint64, error) {
	var viewAuxiliaryState auxiliaryStateView
	if auxilliaryState != nil {
		viewAuxiliaryState = func(fn synced_data.ViewHeadStateFn) error {
			return fn(auxilliaryState)
		}
	}
	head, slot, err := f.getHeadNode(viewAuxiliaryState, false)
	return head.Root, slot, err
}

// GetHeadWithSyncedHeadState resolves the head using the synced head state when needed.
// Callers must not hold a synced-data lock: the fork-choice lock must come first.
func (f *ForkChoiceStore) GetHeadWithSyncedHeadState() (ForkChoiceNode, uint64, error) {
	return f.getHeadNode(f.syncedDataManager.ViewHeadState, false)
}

func (f *ForkChoiceStore) getHeadNode(viewAuxiliaryState auxiliaryStateView, try bool) (ForkChoiceNode, uint64, error) {
	// The cached head is read under the read lock, so the slot starts run here as in lockStoreForHead.
	for {
		if !f.rlockStore(try) {
			return ForkChoiceNode{}, 0, errHeadWouldWait
		}
		if f.Slot() <= f.slotStartsRunThrough {
			break
		}
		f.mu.RUnlock()
		if _, ok := f.lockStoreForHead(try); !ok {
			return ForkChoiceNode{}, 0, errHeadWouldWait
		}
		f.mu.Unlock()
	}
	if f.headHash != (common.Hash{}) {
		head := ForkChoiceNode{Root: f.headHash, PayloadStatus: f.headPayloadStatus}
		headSlot := f.headSlot
		f.publishSelectedHead(head.Root, headSlot)
		f.mu.RUnlock()
		return head, headSlot, nil
	}
	f.mu.RUnlock()

	// After checkpoint sync the justified root may predate the anchor and
	// not exist in the fork graph. Both getHead and getHeadGloas depend on
	// the justified root being present (for getCheckpointState and
	// getFilteredNodeTree respectively). Return the anchor as head until
	// forward sync produces a resolvable justified checkpoint.
	justifiedCheckpoint := f.justifiedCheckpoint.Load().(solid.Checkpoint)
	if _, hasJustified := f.forkGraph.GetHeader(justifiedCheckpoint.Root); !hasJustified {
		log.Debug("GetHead: justified root not in fork graph, using anchor as head",
			"justifiedRoot", justifiedCheckpoint.Root)
		head, headSlot, ok, err := f.anchorHead(try)
		if ok || err != nil {
			return head, headSlot, err
		}
	}

	currentEpoch := f.computeEpochAtSlot(f.Slot())
	if f.beaconCfg.GetCurrentStateVersion(currentEpoch) >= clparams.GloasVersion {
		return f.getHeadGloas(try)
	}
	if f.fastConfirmation != nil {
		// The shared head cache must use exact checkpoint weights for fast confirmation.
		viewAuxiliaryState = nil
	}
	return f.getHead(viewAuxiliaryState, try)
}

// anchorHead returns the anchor as the head while the justified root is not in the fork graph. It reports false when
// the justified root is in the fork graph once it holds f.mu: a slot start run under the lock can promote it there.
func (f *ForkChoiceStore) anchorHead(try bool) (ForkChoiceNode, uint64, bool, error) {
	if _, ok := f.lockStoreForHead(try); !ok {
		return ForkChoiceNode{}, 0, false, errHeadWouldWait
	}
	defer f.mu.Unlock()
	if _, hasJustified := f.forkGraph.GetHeader(f.justifiedCheckpoint.Load().(solid.Checkpoint).Root); hasJustified {
		return ForkChoiceNode{}, 0, false, nil
	}
	if f.headHash != (common.Hash{}) {
		head := ForkChoiceNode{Root: f.headHash, PayloadStatus: f.headPayloadStatus}
		f.publishSelectedHead(head.Root, f.headSlot)
		return head, f.headSlot, true, nil
	}
	headRoot, headSlot := f.forkGraph.AnchorRoot(), f.forkGraph.AnchorSlot()
	f.headHash = headRoot
	f.headSlot = headSlot
	f.headPayloadStatus = cltypes.PayloadStatusPending
	f.fallbackHead = nil
	f.publishSelectedHead(f.headHash, f.headSlot)
	return ForkChoiceNode{Root: f.headHash, PayloadStatus: f.headPayloadStatus}, f.headSlot, true, nil
}

// GetHeadNode returns the root, payload status, and slot from one head snapshot.
// It recomputes an invalidated cache and publishes the selected head. Reading the status
// separately could pair the root with another head's status or a cache invalidation's PENDING value.
func (f *ForkChoiceStore) GetHeadNode() (ForkChoiceNode, uint64, error) {
	return f.getHeadNode(nil, false)
}

// TryGetHeadNode is GetHeadNode that reports false instead of waiting for the store lock, loading a checkpoint state,
// or running a deferred slot start.
func (f *ForkChoiceStore) TryGetHeadNode() (ForkChoiceNode, bool) {
	head, _, err := f.getHeadNode(nil, true)
	return head, err == nil
}

// getHeadGloas returns the head using GLOAS fork choice rules.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) getHeadGloas(try bool) (ForkChoiceNode, uint64, error) {
	for {
		justifiedCheckpoint := f.justifiedCheckpoint.Load().(solid.Checkpoint)
		getCheckpointState := f.getCheckpointState
		if try {
			getCheckpointState = f.getCachedCheckpointState
		}
		cs, err := f.gloasHeadCheckpointState(justifiedCheckpoint, getCheckpointState)
		if err != nil {
			return ForkChoiceNode{}, 0, err
		}

		head, headSlot, ok, err := func() (ForkChoiceNode, uint64, bool, error) {
			currentSlot, ok := f.lockStoreForHead(try)
			if !ok {
				return ForkChoiceNode{}, 0, false, errHeadWouldWait
			}
			defer f.mu.Unlock()

			// Another reader may have filled the cache while this call waited.
			if f.headHash != (common.Hash{}) {
				head := ForkChoiceNode{Root: f.headHash, PayloadStatus: f.headPayloadStatus}
				f.publishSelectedHead(head.Root, f.headSlot)
				return head, f.headSlot, true, nil
			}
			if f.justifiedCheckpoint.Load().(solid.Checkpoint) != justifiedCheckpoint {
				return ForkChoiceNode{}, 0, false, nil
			}
			head, slot, err := f.computeHeadGloasWithAnchorFallback(justifiedCheckpoint, cs, currentSlot)
			if err != nil {
				return ForkChoiceNode{}, 0, false, err
			}
			f.headHash = head.Root
			f.headSlot = slot
			f.headPayloadStatus = head.PayloadStatus
			f.publishSelectedHead(f.headHash, f.headSlot)
			return head, f.headSlot, true, nil
		}()
		if err != nil {
			return ForkChoiceNode{}, 0, err
		}
		if ok {
			return head, headSlot, nil
		}
		if try {
			return ForkChoiceNode{}, 0, errHeadWouldWait
		}
	}
}

func (f *ForkChoiceStore) getCachedCheckpointState(checkpoint solid.Checkpoint) (*checkpointState, error) {
	cs, ok := f.checkpointStates.Load(f.checkpointForForkChoice(checkpoint))
	if !ok {
		return nil, errHeadWouldWait
	}
	return cs.(*checkpointState), nil
}

func (f *ForkChoiceStore) gloasHeadCheckpointState(justifiedCheckpoint solid.Checkpoint, getCheckpointState func(solid.Checkpoint) (*checkpointState, error)) (*checkpointState, error) {
	cs, err := getCheckpointState(justifiedCheckpoint)
	if err != nil {
		if _, hasJustified := f.forkGraph.GetHeader(justifiedCheckpoint.Root); !hasJustified {
			return nil, nil
		}
	}
	return cs, err
}

func (f *ForkChoiceStore) computeHeadGloasWithAnchorFallback(justifiedCheckpoint solid.Checkpoint, cs *checkpointState, currentSlot uint64) (ForkChoiceNode, uint64, error) {
	if _, hasJustified := f.forkGraph.GetHeader(justifiedCheckpoint.Root); !hasJustified {
		f.fallbackHead = nil
		log.Debug("GetHead: justified root not in fork graph, using anchor as head",
			"justifiedRoot", justifiedCheckpoint.Root)
		return ForkChoiceNode{
			Root:          f.forkGraph.AnchorRoot(),
			PayloadStatus: cltypes.PayloadStatusPending,
		}, f.forkGraph.AnchorSlot(), nil
	}
	return f.computeHeadGloas(justifiedCheckpoint, cs, currentSlot)
}

// computeHeadGloas keeps viability checks, weights and payload tiebreakers on currentSlot, the slot head selection
// evaluates, even when the clock advances during this walk.
func (f *ForkChoiceStore) computeHeadGloas(justifiedCheckpoint solid.Checkpoint, cs *checkpointState, currentSlot uint64) (ForkChoiceNode, uint64, error) {
	nodes, nodeChildren, optimisticFallback := f.getFilteredNodeTree(justifiedCheckpoint, currentSlot)
	f.fallbackHead = nil
	ws := f.gloasWeightTree.prepare(justifiedCheckpoint, cs)
	if len(nodes) == 0 {
		header, hasHeader := f.forkGraph.GetHeader(justifiedCheckpoint.Root)
		if !hasHeader {
			return ForkChoiceNode{}, 0, errors.New("no slot for head is stored")
		}
		// Return the justified root as EMPTY. Publish it as PENDING so descendant
		// queries can still follow children on either payload variant.
		f.fallbackHead = &publishedHead{
			ForkChoiceNode:     ForkChoiceNode{Root: justifiedCheckpoint.Root, PayloadStatus: cltypes.PayloadStatusPending},
			optimisticFallback: optimisticFallback,
		}
		return ForkChoiceNode{
			Root:          justifiedCheckpoint.Root,
			PayloadStatus: cltypes.PayloadStatusEmpty,
		}, header.Slot, nil
	}

	// Start from justified checkpoint with PENDING status
	head := ForkChoiceNode{
		Root:          justifiedCheckpoint.Root,
		PayloadStatus: cltypes.PayloadStatusPending,
	}

	for {
		children := make([]ForkChoiceNode, 0, 2)
		for _, child := range nodeChildren[head] {
			if _, ok := nodes[child]; ok {
				children = append(children, child)
			}
		}
		if len(children) == 0 {
			// No children, head is the result
			header, hasHeader := f.forkGraph.GetHeader(head.Root)
			if !hasHeader {
				return ForkChoiceNode{}, 0, errors.New("no slot for head is stored")
			}
			return head, header.Slot, nil
		}

		// Find best child: max(children, key=(weight, root, tiebreaker))
		bestChild := children[0]
		bestWeight := ws.GetWeight(bestChild, currentSlot)
		bestTiebreaker := f.getPayloadStatusTiebreaker(bestChild, currentSlot)

		for i := 1; i < len(children); i++ {
			child := children[i]
			weight := ws.GetWeight(child, currentSlot)
			tiebreaker := f.getPayloadStatusTiebreaker(child, currentSlot)

			// Compare: weight first, then root, then tiebreaker
			if weight > bestWeight {
				bestChild = child
				bestWeight = weight
				bestTiebreaker = tiebreaker
			} else if weight == bestWeight {
				// Compare by root (lexicographically greater wins)
				rootCmp := bytes.Compare(child.Root[:], bestChild.Root[:])
				if rootCmp > 0 {
					bestChild = child
					bestWeight = weight
					bestTiebreaker = tiebreaker
				} else if rootCmp == 0 {
					// Same root, compare by tiebreaker
					if tiebreaker > bestTiebreaker {
						bestChild = child
						bestWeight = weight
						bestTiebreaker = tiebreaker
					}
				}
			}
		}

		head = bestChild
	}
}

func (f *ForkChoiceStore) getFilteredNodeTree(justifiedCheckpoint solid.Checkpoint, currentSlot uint64) (map[ForkChoiceNode]struct{}, map[ForkChoiceNode][]ForkChoiceNode, bool) {
	nodes := make(map[ForkChoiceNode]struct{})
	nodeChildren := make(map[ForkChoiceNode][]ForkChoiceNode)
	base := justifiedCheckpoint.Root
	currentEpoch := f.computeEpochAtSlot(currentSlot)
	baseHeader, hasBase := f.forkGraph.GetHeader(base)
	if !hasBase {
		return nodes, nodeChildren, false
	}
	bid := f.executionPayloadBid(base)
	baseVersion := f.beaconCfg.GetCurrentStateVersion(f.computeEpochAtSlot(baseHeader.Slot))
	onInvalidBranch := f.invalidPreGloasBlock(base, baseVersion) || (bid != nil && f.executionHashMarkedInvalid(bid.ParentBlockHash))
	finalizedCheckpoint := f.finalizedCheckpoint.Load().(solid.Checkpoint)
	genesisEpoch := f.beaconCfg.GenesisEpoch
	finalizedSlot := f.computeStartSlotAtEpoch(finalizedCheckpoint.Epoch)
	checkpointRoot := base
	if finalizedCheckpoint.Epoch != genesisEpoch && baseHeader.Slot > finalizedSlot {
		checkpointRoot = f.Ancestor(base, finalizedSlot).Root
	}
	type frame struct {
		node           ForkChoiceNode
		children       []ForkChoiceNode
		checkpointRoot common.Hash
	}
	stack := []frame{{
		node:           ForkChoiceNode{Root: base, PayloadStatus: cltypes.PayloadStatusPending},
		checkpointRoot: checkpointRoot,
	}}
	// The justified and finalized checkpoint checks can also leave the tree empty.
	// Mark the fallback optimistic only if an invalidated branch has a leaf that would
	// pass both checks. Defer that search until no viable branch remains.
	var invalidated []frame
	for len(stack) > 0 || len(invalidated) > 0 {
		if len(stack) == 0 {
			if len(nodes) > 0 {
				break
			}
			stack, invalidated = invalidated, nil
			onInvalidBranch = true
		}
		last := len(stack) - 1
		current := stack[last]
		stack = stack[:last]
		if current.children != nil {
			for _, child := range current.children {
				if _, viable := nodes[child]; viable {
					nodes[current.node] = struct{}{}
					break
				}
			}
			continue
		}
		header, hasHeader := f.forkGraph.GetHeader(current.node.Root)
		if !hasHeader {
			continue
		}
		if finalizedCheckpoint.Epoch != genesisEpoch && header.Slot <= finalizedSlot {
			current.checkpointRoot = current.node.Root
		}
		children, cutOff := f.getNodeChildren(current.node)
		if onInvalidBranch {
			// To tell whether invalidation caused the fallback, apply the checkpoint
			// checks to the leaves the branch had before the verdict.
			children = append(children, cutOff...)
		} else {
			for _, child := range cutOff {
				invalidated = append(invalidated, frame{node: child, checkpointRoot: current.checkpointRoot})
			}
		}
		nodeChildren[current.node] = children
		if len(children) == 0 {
			finalizedOK := finalizedCheckpoint.Epoch == genesisEpoch || finalizedCheckpoint.Root == current.checkpointRoot
			if finalizedOK && f.hasCorrectJustification(current.node.Root, header, currentEpoch, justifiedCheckpoint) {
				if onInvalidBranch {
					return nodes, nodeChildren, true
				}
				nodes[current.node] = struct{}{}
			}
			continue
		}
		stack = append(stack, frame{node: current.node, children: children, checkpointRoot: current.checkpointRoot})
		for _, child := range slices.Backward(children) {
			stack = append(stack, frame{node: child, checkpointRoot: current.checkpointRoot})
		}
	}
	return nodes, nodeChildren, false
}

func (f *ForkChoiceStore) ViableForHeadForSpecTest() (map[ForkChoiceNode]uint64, error) {
	if _, _, err := f.GetHeadNode(); err != nil {
		return nil, err
	}
	justifiedCheckpoint := f.justifiedCheckpoint.Load().(solid.Checkpoint)
	cs, err := f.getCheckpointState(justifiedCheckpoint)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	currentSlot := f.slotStartsRunThrough
	nodes, nodeChildren, _ := f.getFilteredNodeTree(justifiedCheckpoint, currentSlot)
	nodes[ForkChoiceNode{Root: justifiedCheckpoint.Root, PayloadStatus: cltypes.PayloadStatusPending}] = struct{}{}
	ws := f.gloasWeightTree.prepare(justifiedCheckpoint, cs)
	leaves := make(map[ForkChoiceNode]uint64)
	for node := range nodes {
		if !slices.ContainsFunc(nodeChildren[node], func(child ForkChoiceNode) bool {
			_, viable := nodes[child]
			return viable
		}) {
			leaves[node] = ws.GetWeight(node, currentSlot)
		}
	}
	return leaves, nil
}

// getHead returns the head using pre-GLOAS fork choice rules.
func (f *ForkChoiceStore) getHead(viewAuxiliaryState auxiliaryStateView, try bool) (ForkChoiceNode, uint64, error) {
	for {
		justifiedCheckpoint := f.justifiedCheckpoint.Load().(solid.Checkpoint)
		head, headSlot, ok, err := f.getHeadOnce(viewAuxiliaryState, justifiedCheckpoint, try)
		if err != nil {
			return ForkChoiceNode{}, 0, err
		}
		if ok {
			return head, headSlot, nil
		}
		if try {
			return ForkChoiceNode{}, 0, errHeadWouldWait
		}
	}
}

// getHeadOnce computes the head for one snapshot of the justified checkpoint. It reports
// ok=false when the checkpoint moved while it waited for f.mu, so the caller retries:
// caching a head computed from a superseded checkpoint would leave it stale until the next
// attestation, tick or block clears it.
func (f *ForkChoiceStore) getHeadOnce(viewAuxiliaryState auxiliaryStateView, justifiedCheckpoint solid.Checkpoint, try bool) (ForkChoiceNode, uint64, bool, error) {
	var justificationState *checkpointState
	var err error
	if viewAuxiliaryState == nil {
		// Compute checkpoint state BEFORE acquiring f.mu: this operation
		// can read a large state from disk, which would block the OnTick
		// goroutine if done under the lock.
		if try {
			justificationState, err = f.getCachedCheckpointState(justifiedCheckpoint)
		} else {
			justificationState, err = f.getCheckpointState(justifiedCheckpoint)
		}
		if err != nil {
			return ForkChoiceNode{}, 0, false, err
		}
	} else if _, cached := f.checkpointStates.Load(justifiedCheckpoint); !cached {
		_, _ = f.getCheckpointState(justifiedCheckpoint)
	}
	currentSlot, ok := f.lockStoreForHead(try)
	if !ok {
		return ForkChoiceNode{}, 0, false, errHeadWouldWait
	}
	// Checkpoint I/O can cross the fork boundary. Do not replace a Gloas head
	// with a result from the pre-fork algorithm.
	if f.beaconCfg.GetCurrentStateVersion(f.computeEpochAtSlot(currentSlot)) >= clparams.GloasVersion {
		f.mu.Unlock()
		// getHeadGloas runs its own checkpoint retry, so its result is final.
		head, headSlot, err := f.getHeadGloas(try)
		return head, headSlot, true, err
	}
	defer f.mu.Unlock()
	if f.headHash != (common.Hash{}) {
		head := ForkChoiceNode{Root: f.headHash, PayloadStatus: f.headPayloadStatus}
		f.publishSelectedHead(head.Root, f.headSlot)
		return head, f.headSlot, true, nil
	}
	if f.justifiedCheckpoint.Load().(solid.Checkpoint) != justifiedCheckpoint {
		return ForkChoiceNode{}, 0, false, nil
	}

	var votes map[common.Hash]uint64
	if viewAuxiliaryState == nil {
		votes = f.computeVotes(justifiedCheckpoint, justificationState, nil)
	} else if err := viewAuxiliaryState(func(auxiliaryState *state.CachingBeaconState) error {
		votes = f.computeVotes(justifiedCheckpoint, justificationState, auxiliaryState)
		return nil
	}); err != nil {
		return ForkChoiceNode{}, 0, false, err
	}

	head, headSlot, weights, err := f.selectHeadLocked(justifiedCheckpoint, votes, currentSlot)
	if err != nil {
		return ForkChoiceNode{}, 0, false, err
	}
	f.headHash, f.headSlot, f.weights = head, headSlot, weights
	f.headPayloadStatus = cltypes.PayloadStatusPending
	f.fallbackHead = nil
	f.publishSelectedHead(f.headHash, f.headSlot)
	return ForkChoiceNode{Root: f.headHash, PayloadStatus: f.headPayloadStatus}, f.headSlot, true, nil
}

// selectHeadLocked runs the pre-Gloas get_head walk from the justified checkpoint over the current store
// and returns the head, its slot and the branch weights. It leaves the cached head unchanged.
func (f *ForkChoiceStore) selectHeadLocked(justifiedCheckpoint solid.Checkpoint, votes map[common.Hash]uint64, currentSlot uint64) (common.Hash, uint64, map[common.Hash]uint64, error) {
	head := justifiedCheckpoint.Root
	blocks := f.getFilteredBlockTree(head, justifiedCheckpoint, currentSlot)
	// Account for weights on each head fork
	weights := make(map[common.Hash]uint64)
	for leaf := range f.headSet {
		f.accountWeights(votes, weights, justifiedCheckpoint.Root, leaf)
	}

	for {
		// Filter out current head children.
		unfilteredChildren := f.children(head)
		children := []common.Hash{}
		for _, child := range unfilteredChildren {
			if _, ok := blocks[child]; ok {
				children = append(children, child)
			}
		}
		// Stop if we dont have any more children
		if len(children) == 0 {
			header, hasHeader := f.forkGraph.GetHeader(head)
			if !hasHeader {
				return common.Hash{}, 0, nil, errors.New("no slot for head is stored")
			}
			return head, header.Slot, weights, nil
		}

		// Average case scenario.
		if len(children) == 1 {
			head = children[0]
			continue
		}
		// Sort children by lexigographical order
		slices.SortFunc(children, func(a, b common.Hash) int {
			return bytes.Compare(a[:], b[:])
		})
		// After sorting is done determine best fit.
		head = children[0]
		maxWeight := weights[children[0]]
		for i := 1; i < len(children); i++ {
			weight := weights[children[i]]
			// Lexicographical order is king.
			if weight >= maxWeight {
				head = children[i]
				maxWeight = weight
			}
		}
	}
}

// headBeforeBlockPreGloasLocked returns the pre-Gloas head before a block of currentSlot is added, or a root
// with the same shuffling dependent root, which is all update_proposer_boost_root reads. The block must not be
// in the tree yet.
func (f *ForkChoiceStore) headBeforeBlockPreGloasLocked(currentSlot uint64) (common.Hash, error) {
	justifiedCheckpoint := f.justifiedCheckpoint.Load().(solid.Checkpoint)
	if root, ok := f.preGloasHeadStandInLocked(justifiedCheckpoint, currentSlot); ok {
		return root, nil
	}
	justificationState, err := f.getCheckpointStateLocked(justifiedCheckpoint)
	if err != nil {
		return common.Hash{}, err
	}
	head, _, _, err := f.selectHeadLocked(justifiedCheckpoint, f.computeVotes(justifiedCheckpoint, justificationState, nil), currentSlot)
	return head, err
}

// preGloasHeadStandInLocked returns a root with the shuffling dependent root of every pre-Gloas head at
// currentSlot, or false if the votes must be counted. Every head descends from the justified checkpoint block,
// so while that block is not older than the dependent slot, it stands in for the head. Without the justified
// block the anchor is the head, as in getHeadNode.
func (f *ForkChoiceStore) preGloasHeadStandInLocked(justifiedCheckpoint solid.Checkpoint, currentSlot uint64) (common.Hash, bool) {
	header, hasJustified := f.forkGraph.GetHeader(justifiedCheckpoint.Root)
	if !hasJustified {
		return f.forkGraph.AnchorRoot(), true
	}
	dependentSlot := computeShufflingDependentSlot(f.computeEpochAtSlot(currentSlot), f.beaconCfg.MinSeedLookahead, f.beaconCfg.SlotsPerEpoch)
	if header.Slot >= dependentSlot {
		return justifiedCheckpoint.Root, true
	}
	return common.Hash{}, false
}

// headCheckpointToWarmLocked returns the justified checkpoint whose state headBeforeBlockPreGloasLocked would
// build under f.mu for a pre-Gloas block of slot called at storeTimeMs, so that the import can build it while
// f.mu is released. It uses the same conditions as applyBlockImportLocked for taking that head.
func (f *ForkChoiceStore) headCheckpointToWarmLocked(slot, storeTimeMs uint64) (solid.Checkpoint, bool) {
	if !f.beforeAttestationDeadline(slot, storeTimeMs) || f.Slot() != slot ||
		f.proposerBoostRoot.Load().(common.Hash) != (common.Hash{}) {
		return solid.Checkpoint{}, false
	}
	justifiedCheckpoint := f.justifiedCheckpoint.Load().(solid.Checkpoint)
	if _, standsIn := f.preGloasHeadStandInLocked(justifiedCheckpoint, slot); standsIn {
		return solid.Checkpoint{}, false
	}
	if _, cached := f.checkpointStates.Load(justifiedCheckpoint); cached {
		return solid.Checkpoint{}, false
	}
	return justifiedCheckpoint, true
}

func (f *ForkChoiceStore) publishSelectedHead(root common.Hash, slot uint64) {
	head := f.fallbackHead
	if head == nil {
		head = &publishedHead{ForkChoiceNode: ForkChoiceNode{Root: root, PayloadStatus: f.headPayloadStatus}}
	}
	f.lastPublishedHead.Store(head)
	f.selectedHead.Store(head)
	if f.syncedDataManager != nil {
		f.syncedDataManager.OnSelectedHead(root, slot)
	}
}

// getFilteredBlockTree keeps branches that pass the justification and finalization checks.
func (f *ForkChoiceStore) getFilteredBlockTree(base common.Hash, justifiedCheckpoint solid.Checkpoint, currentSlot uint64) map[common.Hash]*cltypes.BeaconBlockHeader {
	blocks := make(map[common.Hash]*cltypes.BeaconBlockHeader)
	currentEpoch := f.computeEpochAtSlot(currentSlot)
	f.markViableUncutBlocks(base, blocks, currentEpoch, justifiedCheckpoint)
	return blocks
}

func (f *ForkChoiceStore) isViableLeaf(blockRoot common.Hash, header *cltypes.BeaconBlockHeader, currentEpoch uint64, justifiedCheckpoint solid.Checkpoint) bool {
	finalizedCheckpoint := f.finalizedCheckpoint.Load().(solid.Checkpoint)
	justifiedOk := f.hasCorrectJustification(blockRoot, header, currentEpoch, justifiedCheckpoint)

	genesisEpoch := f.beaconCfg.GenesisEpoch

	// Spec correct_finalized:
	//   store.finalized_checkpoint.epoch == GENESIS_EPOCH
	//   || store.finalized_checkpoint.root == get_checkpoint_block(block_root, finalized.epoch)
	finalizedOk := finalizedCheckpoint.Epoch == genesisEpoch
	if !finalizedOk {
		finalizedSlot := f.computeStartSlotAtEpoch(finalizedCheckpoint.Epoch)
		finalizedOk = finalizedCheckpoint.Root == f.Ancestor(blockRoot, finalizedSlot).Root
	}

	return justifiedOk && finalizedOk
}

func (f *ForkChoiceStore) hasCorrectJustification(blockRoot common.Hash, header *cltypes.BeaconBlockHeader, currentEpoch uint64, justifiedCheckpoint solid.Checkpoint) bool {
	blockEpoch := f.computeEpochAtSlot(header.Slot)
	var votingSource solid.Checkpoint
	var has bool
	if currentEpoch > blockEpoch {
		votingSource, has = f.getUnrealizedJustification(blockRoot)
	} else {
		votingSource, has = f.forkGraph.GetCurrentJustifiedCheckpoint(blockRoot)
	}
	if !has {
		return false
	}

	genesisEpoch := f.beaconCfg.GenesisEpoch

	// Spec correct_justified:
	//   store.justified_checkpoint.epoch == GENESIS_EPOCH
	//   || voting_source.epoch == store.justified_checkpoint.epoch
	//   || voting_source.epoch + 2 >= current_epoch
	justifiedOk := justifiedCheckpoint.Epoch == genesisEpoch ||
		votingSource.Epoch == justifiedCheckpoint.Epoch ||
		votingSource.Epoch+2 >= currentEpoch
	return justifiedOk
}
