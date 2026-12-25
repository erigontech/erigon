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
	"cmp"
	"slices"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

type fastConfirmation struct {
	confirmedRoot      common.Hash
	previousSlotHead   common.Hash
	currentSlotHead    common.Hash
	previousObserved   solid.Checkpoint
	currentObserved    solid.Checkpoint
	greatestUnrealized solid.Checkpoint
}

func newFastConfirmation(finalized solid.Checkpoint) *fastConfirmation {
	return &fastConfirmation{confirmedRoot: finalized.Root, previousSlotHead: finalized.Root, currentSlotHead: finalized.Root, previousObserved: finalized, currentObserved: finalized, greatestUnrealized: finalized}
}

type fcrBalances struct {
	balances      []uint64
	active        []bool
	slashed       []bool
	total         uint64
	proposerScore uint64
}

type fcrVote struct {
	root   common.Hash
	status cltypes.PayloadStatus
	epoch  uint64
}

type fcrView struct {
	slot             uint64
	slotsPerEpoch    uint64
	balanceIncrement uint64
	committees       map[uint64][]uint32
	votes            []fcrVote
	equivocating     []byte
	blocks           map[common.Hash]fcrBlock
	head             common.Hash
	finalized        solid.Checkpoint
	unrealized       solid.Checkpoint
	headBalances     *fcrBalances
	gloas            bool
	izar             bool
	ranges           map[fcrRange]fcrRangeWeights
	scores           map[*fcrBalances]map[common.Hash]uint64
	seen             []uint32
	generation       uint32
}

type fcrRange struct {
	balances   *fcrBalances
	start, end uint64
}

type fcrSupportedNode struct {
	root   common.Hash
	status cltypes.PayloadStatus
}

type fcrRangeWeights struct {
	total, equivocating uint64
	support             map[fcrSupportedNode]uint64
}

func (weights fcrRangeWeights) adversarialWeight() uint64 {
	return fcrSaturatingSub(weights.total/100*clparams.ConfirmationByzantineThreshold, weights.equivocating)
}

func (v *fcrView) rangeWeights(b *fcrBalances, start, end uint64) fcrRangeWeights {
	key := fcrRange{b, start, end}
	if cached, ok := v.ranges[key]; ok {
		return cached
	}
	weights := fcrRangeWeights{support: make(map[fcrSupportedNode]uint64)}
	if start > end {
		return weights
	}
	if len(v.seen) < len(b.balances) {
		v.seen = make([]uint32, len(b.balances))
	}
	v.generation++
	for slot := start; slot <= end; slot++ {
		for _, index := range v.committees[slot] {
			if int(index) >= len(b.balances) || !b.active[index] || v.seen[index] == v.generation {
				continue
			}
			v.seen[index] = v.generation
			balance := b.balances[index]
			weights.total += balance
			if isBitSet(v.equivocating, uint64(index)) {
				weights.equivocating += balance
				continue
			}
			if int(index) >= len(v.votes) {
				continue
			}
			vote := v.votes[index]
			if !b.slashed[index] && vote.root != (common.Hash{}) {
				weights.support[fcrSupportedNode{vote.root, vote.status}] += balance
			}
		}
	}
	if !v.izar && (start+v.slotsPerEpoch-1)/v.slotsPerEpoch < (end+1)/v.slotsPerEpoch {
		weights.total = b.total
	} else {
		weights.total = max(weights.total, v.balanceIncrement)
	}
	if v.ranges != nil {
		v.ranges[key] = weights
	}
	return weights
}

func (v *fcrView) committeeWeight(b *fcrBalances, start, end uint64) uint64 {
	return v.rangeWeights(b, start, end).total
}

func (v *fcrView) invalidFullNode(root common.Hash, status cltypes.PayloadStatus) bool {
	return status == cltypes.PayloadStatusFull && v.blocks[root].fullPayloadInvalid
}

func (v *fcrView) attestationScores(b *fcrBalances) map[common.Hash]uint64 {
	if cached, ok := v.scores[b]; ok {
		return cached
	}
	scores := make(map[common.Hash]uint64)
	for i, vote := range v.votes {
		if v.invalidFullNode(vote.root, vote.status) {
			continue
		}
		if i < len(b.balances) && b.active[i] && !b.slashed[i] && !isBitSet(v.equivocating, uint64(i)) && vote.root != (common.Hash{}) {
			scores[vote.root] += b.balances[i]
		}
	}
	roots := make([]common.Hash, 0, len(v.blocks))
	for root := range v.blocks {
		roots = append(roots, root)
	}
	slices.SortFunc(roots, func(a, b common.Hash) int {
		return cmp.Compare(v.blocks[b].slot, v.blocks[a].slot)
	})
	for _, root := range roots {
		block := v.blocks[root]
		if block.invalidPreGloasBlock {
			delete(scores, root)
			continue
		}
		if block.parent != (common.Hash{}) && !v.invalidFullNode(block.parent, block.parentStatus) {
			scores[block.parent] += scores[root]
		}
	}
	if v.scores != nil {
		v.scores[b] = scores
	}
	return scores
}

func fcrSaturatingSub(a, b uint64) uint64 {
	if a > b {
		return a - b
	}
	return 0
}

type fcrBlock struct {
	slot                 uint64
	parent               common.Hash
	parentStatus         cltypes.PayloadStatus
	fullPayloadInvalid   bool
	invalidPreGloasBlock bool
	valid                bool
	unrealized           solid.Checkpoint
	votingSource         solid.Checkpoint
}

func (v *fcrView) oneConfirmed(b *fcrBalances, root common.Hash) bool {
	block, ok := v.blocks[root]
	if !ok || !block.valid || v.slot == 0 {
		return false
	}
	parent, ok := v.blocks[block.parent]
	if !ok {
		return false
	}
	maximum := v.committeeWeight(b, parent.slot+1, v.slot-1)
	discount := v.emptySlotDiscount(b, root)
	if discount > maximum {
		panic("fast confirmation support discount exceeds committee weight")
	}
	start := block.slot
	if block.slot/v.slotsPerEpoch > parent.slot/v.slotsPerEpoch {
		start = block.slot / v.slotsPerEpoch * v.slotsPerEpoch
	}
	adversarial := v.rangeWeights(b, start, v.slot-1).adversarialWeight()
	threshold := (maximum + b.proposerScore + 2*adversarial - discount) / 2
	return v.attestationScores(b)[root] > threshold
}

func (v *fcrView) emptySlotDiscount(b *fcrBalances, root common.Hash) uint64 {
	block := v.blocks[root]
	parent := v.blocks[block.parent]
	if parent.slot+1 >= block.slot {
		return 0
	}
	weights := v.rangeWeights(b, parent.slot+1, block.slot-1)
	support := weights.support[fcrSupportedNode{block.parent, cltypes.PayloadStatusPending}]
	if v.gloas && block.parentStatus != cltypes.PayloadStatusPending {
		support += weights.support[fcrSupportedNode{block.parent, block.parentStatus}]
	}
	return fcrSaturatingSub(support, weights.adversarialWeight())
}

func (v *fcrView) ancestor(root common.Hash, slot uint64) common.Hash {
	for root != (common.Hash{}) {
		block, ok := v.blocks[root]
		if !ok {
			return common.Hash{}
		}
		if block.slot <= slot {
			return root
		}
		root = block.parent
	}
	return common.Hash{}
}

func (v *fcrView) checkpoint(root common.Hash, epoch uint64) solid.Checkpoint {
	return solid.Checkpoint{Root: v.ancestor(root, epoch*v.slotsPerEpoch), Epoch: epoch}
}

func (v *fcrView) epoch(root common.Hash) uint64 { return v.blocks[root].slot / v.slotsPerEpoch }

func (v *fcrView) chain(root, terminal common.Hash) []common.Hash {
	var roots []common.Hash
	for v.blocks[root].slot > v.blocks[terminal].slot {
		roots = append(roots, root)
		root = v.blocks[root].parent
		if root == terminal {
			slices.Reverse(roots)
			return roots
		}
	}
	return nil
}

func (f *fastConfirmation) updateVariables(v *fcrView) {
	f.previousSlotHead = f.currentSlotHead
	f.currentSlotHead = v.head
	if (v.slot+1)%v.slotsPerEpoch == 0 {
		f.greatestUnrealized = v.unrealized
	}
	if v.slot%v.slotsPerEpoch == 0 {
		f.previousObserved = f.currentObserved
		f.currentObserved = f.greatestUnrealized
	}
}

func (v *fcrView) honestFFGSupport() uint64 {
	b := v.headBalances
	epoch := v.slot / v.slotsPerEpoch
	target := v.checkpoint(v.head, epoch)
	balanceByRoot := make(map[common.Hash]uint64)
	for i, vote := range v.votes {
		if vote.epoch == epoch && i < len(b.balances) && b.active[i] && !b.slashed[i] && !isBitSet(v.equivocating, uint64(i)) && vote.root != (common.Hash{}) {
			balanceByRoot[vote.root] += b.balances[i]
		}
	}
	var support uint64
	for root, balance := range balanceByRoot {
		if v.checkpoint(root, epoch) == target {
			support += balance
		}
	}
	var weights fcrRangeWeights
	if v.slot > 0 {
		weights = v.rangeWeights(b, epoch*v.slotsPerEpoch, v.slot-1)
	}
	return fcrSaturatingSub(support, weights.adversarialWeight()) + (b.total-weights.total)/100*(100-clparams.ConfirmationByzantineThreshold)
}

func (v *fcrView) noConflictingJustification() bool {
	return v.checkpoint(v.head, v.slot/v.slotsPerEpoch) == v.unrealized || 3*v.honestFFGSupport() > v.headBalances.total
}

func (v *fcrView) targetWillBeJustified() bool {
	return 3*v.honestFFGSupport() >= 2*v.headBalances.total
}

func (f *fastConfirmation) latestConfirmed(v *fcrView, previous, current *fcrBalances) common.Hash {
	v.ranges = make(map[fcrRange]fcrRangeWeights)
	v.scores = make(map[*fcrBalances]map[common.Hash]uint64)
	confirmed := f.confirmedRoot
	epoch := v.slot / v.slotsPerEpoch
	epochStart := v.slot%v.slotsPerEpoch == 0
	if v.epoch(confirmed)+1 < epoch || v.ancestor(v.head, v.blocks[confirmed].slot) != confirmed || (epochStart && !f.chainSafe(v, previous, confirmed)) {
		confirmed = v.finalized.Root
	}
	observedSlot := v.blocks[f.currentObserved.Root].slot
	if epochStart && observedSlot/v.slotsPerEpoch+1 == epoch && f.currentObserved == v.blocks[v.head].unrealized && v.blocks[confirmed].slot < observedSlot {
		confirmed = f.currentObserved.Root
	}
	if v.epoch(confirmed)+1 < epoch {
		return confirmed
	}
	return f.latestDescendant(v, current, confirmed)
}

func (f *fastConfirmation) chainSafe(v *fcrView, b *fcrBalances, root common.Hash) bool {
	if f.currentObserved != v.checkpoint(root, f.currentObserved.Epoch) {
		return false
	}
	epoch := v.slot / v.slotsPerEpoch
	terminal := f.currentObserved.Root
	if f.currentObserved.Epoch+1 < epoch {
		terminal = v.ancestor(root, (epoch-1)*v.slotsPerEpoch)
		if v.epoch(terminal)+1 == epoch {
			terminal = v.blocks[terminal].parent
		}
	}
	for _, candidate := range v.chain(root, terminal) {
		if !v.oneConfirmed(b, candidate) {
			return false
		}
	}
	return true
}

func (f *fastConfirmation) latestDescendant(v *fcrView, b *fcrBalances, confirmed common.Hash) common.Hash {
	epoch := v.slot / v.slotsPerEpoch
	epochStart := v.slot%v.slotsPerEpoch == 0
	previous := v.blocks[f.previousSlotHead]
	head := v.blocks[v.head]
	if v.epoch(confirmed)+1 == epoch && previous.votingSource.Epoch+2 >= epoch && (epochStart || (v.noConflictingJustification() && (previous.unrealized.Epoch+1 >= epoch || head.unrealized.Epoch+1 >= epoch))) {
		for _, root := range v.chain(v.head, confirmed) {
			if v.epoch(root) == epoch || v.ancestor(f.previousSlotHead, v.blocks[root].slot) != root || !v.oneConfirmed(b, root) {
				break
			}
			confirmed = root
		}
	}
	if epochStart || head.unrealized.Epoch+1 >= epoch {
		tentative := confirmed
		for _, root := range v.chain(v.head, confirmed) {
			if v.epoch(root) > v.epoch(tentative) && !v.targetWillBeJustified() {
				break
			}
			if !v.oneConfirmed(b, root) {
				break
			}
			tentative = root
		}
		if v.epoch(tentative) == epoch || (v.blocks[tentative].votingSource.Epoch+2 >= epoch && (epochStart || v.noConflictingJustification())) {
			confirmed = tentative
		}
	}
	return confirmed
}
