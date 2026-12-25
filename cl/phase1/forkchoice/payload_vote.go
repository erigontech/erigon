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
	"errors"
	"slices"
	"sync"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/common"
)

// boolToVote converts a bool to the three-state vote representation:
// true → 1, false → -1. Zero means unvoted.
func boolToVote(b bool) int8 {
	if b {
		return 1
	}
	return -1
}

// notifyPtcMessages extracts a list of PayloadAttestationMessage from payload_attestations
// and updates the store with them. These Payload attestations are assumed to be in the
// beacon block hence signature verification is not needed.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) notifyPtcMessages(
	s *state.CachingBeaconState,
	payloadAttestations *solid.ListSSZ[*cltypes.PayloadAttestation],
) {
	if s.Slot() == 0 {
		return
	}
	if payloadAttestations == nil {
		return
	}

	// Pre-compute PTC per unique blockRoot to avoid redundant state lookups
	// for every attesting validator (PtcSize can be 512).
	type cachedPTC struct {
		ptc       []uint64
		positions map[uint64][]int
	}
	ptcCache := make(map[common.Hash]*cachedPTC)

	for i := 0; i < payloadAttestations.Len(); i++ {
		payloadAttestation := payloadAttestations.Get(i)
		if payloadAttestation.Data == nil {
			continue
		}
		data := payloadAttestation.Data
		blockRoot := data.BeaconBlockRoot

		cached, ok := ptcCache[blockRoot]
		if !ok {
			header, ok := f.forkGraph.GetHeader(blockRoot)
			if !ok || header == nil || data.Slot != header.Slot {
				continue
			}
			ptc, err := s.GetPTCFromWindow(data.Slot)
			if err != nil {
				continue
			}
			ptcSize := f.ptcSize(s.Version())
			if uint64(len(ptc)) > ptcSize {
				ptc = ptc[:int(ptcSize)]
			}
			positions := make(map[uint64][]int, len(ptc))
			for position, validatorIndex := range ptc {
				positions[validatorIndex] = append(positions[validatorIndex], position)
			}
			cached = &cachedPTC{ptc: ptc, positions: positions}
			ptcCache[blockRoot] = cached
		}

		if payloadAttestation.AggregationBits == nil {
			continue
		}

		selectedValidators := make(map[uint64]struct{}, len(cached.ptc))
		for position, validatorIndex := range cached.ptc {
			if payloadAttestation.AggregationBits.GetBitAt(position) {
				selectedValidators[validatorIndex] = struct{}{}
			}
		}
		if len(selectedValidators) == 0 {
			continue
		}
		ptcIndices := make([]int, 0, len(cached.ptc))
		for validatorIndex := range selectedValidators {
			ptcIndices = append(ptcIndices, cached.positions[validatorIndex]...)
		}
		f.applyPayloadAttestationVotes(ptcIndices, data, blockRoot)
	}
}

func (f *ForkChoiceStore) applyPayloadAttestationVotes(
	ptcIndices []int,
	data *cltypes.PayloadAttestationData,
	blockRoot common.Hash,
) {
	// Atomically update PTC vote arrays under mutex to prevent concurrent
	// Load→modify→Store from losing votes. See also OnPayloadAttestationMessage.
	f.ptcVoteMu.Lock()
	f.storePayloadVotesLocked(ptcIndices, data, blockRoot)
	f.ptcVoteMu.Unlock()
}

// initPayloadVotes stores empty vote vectors with the PTC size of the block's fork.
func (f *ForkChoiceStore) initPayloadVotes(blockRoot common.Hash, version clparams.StateVersion) {
	ptcSize := f.ptcSize(version)
	f.payloadTimelinessVote.Store(blockRoot, make([]int8, ptcSize))
	f.payloadDataAvailabilityVote.Store(blockRoot, make([]int8, ptcSize))
}

func (f *ForkChoiceStore) ptcSize(version clparams.StateVersion) uint64 {
	ptcSize := f.beaconCfg.PtcSizeForVersion(version)
	if ptcSize == 0 {
		return clparams.MaxPtcSize
	}
	return min(ptcSize, clparams.MaxPtcSize)
}

// storePayloadVotesLocked writes copies of the vote vectors, because readers use stored vectors
// without ptcVoteMu. The caller must hold ptcVoteMu.
func (f *ForkChoiceStore) storePayloadVotesLocked(ptcIndices []int, data *cltypes.PayloadAttestationData, blockRoot common.Hash) {
	timelinessVotes := f.loadPayloadVotes(&f.payloadTimelinessVote, blockRoot)
	dataAvailabilityVotes := f.loadPayloadVotes(&f.payloadDataAvailabilityVote, blockRoot)
	for _, ptcIndex := range ptcIndices {
		if ptcIndex >= len(timelinessVotes) || ptcIndex >= len(dataAvailabilityVotes) {
			continue
		}
		timelinessVotes[ptcIndex] = boolToVote(data.PayloadPresent)
		dataAvailabilityVotes[ptcIndex] = boolToVote(data.BlobDataAvailable)
	}
	f.payloadTimelinessVote.Store(blockRoot, timelinessVotes)
	f.payloadDataAvailabilityVote.Store(blockRoot, dataAvailabilityVotes)
}

func (f *ForkChoiceStore) loadPayloadVotes(votes *sync.Map, blockRoot common.Hash) []int8 {
	if existing, ok := votes.Load(blockRoot); ok {
		return slices.Clone(existing.([]int8))
	}
	return make([]int8, f.ptcSize(clparams.GloasVersion))
}

// PayloadAttestationVotes returns the PTC timeliness and data availability votes
// for the block root (1=true, -1=false, 0=no vote), and whether each vote entry exists.
func (f *ForkChoiceStore) PayloadAttestationVotes(root common.Hash) (
	timeliness, dataAvailability []int8,
	timelinessPresent, dataAvailabilityPresent bool,
) {
	f.ptcVoteMu.Lock()
	defer f.ptcVoteMu.Unlock()
	if votes, ok := f.payloadTimelinessVote.Load(root); ok {
		timeliness = slices.Clone(votes.([]int8))
		timelinessPresent = true
	}
	if votes, ok := f.payloadDataAvailabilityVote.Load(root); ok {
		dataAvailability = slices.Clone(votes.([]int8))
		dataAvailabilityPresent = true
	}
	return timeliness, dataAvailability, timelinessPresent, dataAvailabilityPresent
}

// payloadTimeliness returns whether the PTC voted the payload as timely (timely=true)
// or not timely (timely=false) for the given beacon block root.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) payloadTimeliness(root common.Hash, timely bool) bool {
	voteRaw, ok := f.payloadTimelinessVote.Load(root)
	if !ok {
		return false
	}

	if !f.isPayloadAvailable(root) {
		return !timely
	}
	return f.ptcMajority(voteRaw.([]int8), timely)
}

// payloadDataAvailability returns whether the PTC voted blob data as available (available=true)
// or unavailable (available=false) for the given beacon block root.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) payloadDataAvailability(root common.Hash, available bool) bool {
	voteRaw, ok := f.payloadDataAvailabilityVote.Load(root)
	if !ok {
		return false
	}

	if !f.isPayloadAvailable(root) {
		return !available
	}
	return f.ptcMajority(voteRaw.([]int8), available)
}

// ptcMajority reports whether more than half of the PTC members cast vote in votes.
func (f *ForkChoiceStore) ptcMajority(votes []int8, vote bool) bool {
	target := boolToVote(vote)
	count := 0
	for i := range votes {
		if votes[i] == target {
			count++
		}
	}
	return count > len(votes)/2
}

// PayloadVotesRuleOutFull reports whether the PTC votes recorded for root already mark its payload
// as not timely or its data as not available. ShouldBuildOnFull then stays false for root even
// once its payload is applied.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) PayloadVotesRuleOutFull(root common.Hash) bool {
	f.ptcVoteMu.Lock()
	defer f.ptcVoteMu.Unlock()
	for _, votes := range []*sync.Map{&f.payloadTimelinessVote, &f.payloadDataAvailabilityVote} {
		if raw, ok := votes.Load(root); ok && f.ptcMajority(raw.([]int8), false) {
			return true
		}
	}
	return false
}

// getParentPayloadStatus returns the payload status of the parent block.
// Compares current block's parent_block_hash with parent block's block_hash from their bids.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) getParentPayloadStatus(block *cltypes.BeaconBlock) cltypes.PayloadStatus {
	return parentPayloadStatusFromBid(f.executionPayloadBid(block.ParentRoot), block)
}

func (f *ForkChoiceStore) executionPayloadBid(root common.Hash) *cltypes.ExecutionPayloadBid {
	block, ok := f.forkGraph.GetBlock(root)
	if !ok || block == nil || block.Block == nil || block.Block.Body == nil {
		// The checkpoint anchor has no stored block. Its state may be newer than its last block.
		if bid := f.anchorExecutionPayloadBid; bid != nil && root == f.forkGraph.AnchorRoot() {
			if f.computeEpochAtSlot(bid.Slot) >= f.beaconCfg.GloasForkEpoch {
				return bid
			}
		}
		return nil
	}
	if block.Version() < clparams.GloasVersion {
		return nil
	}
	if bid := block.Block.Body.GetSignedExecutionPayloadBid(); bid != nil {
		return bid.Message
	}
	return nil
}

// ParentPayloadStatusFromBids derives the parent's canonical payload status from its child.
func ParentPayloadStatusFromBids(parentBlock *cltypes.SignedBeaconBlock, block *cltypes.BeaconBlock) cltypes.PayloadStatus {
	if parentBlock == nil || parentBlock.Block == nil || parentBlock.Block.Body == nil {
		return cltypes.PayloadStatusEmpty
	}
	// Pre-Gloas payloads are inline, so there is no separate FULL variant.
	if parentBlock.Version() < clparams.GloasVersion {
		return cltypes.PayloadStatusEmpty
	}
	parentBid := parentBlock.Block.Body.GetSignedExecutionPayloadBid()
	if parentBid == nil {
		return cltypes.PayloadStatusEmpty
	}
	return parentPayloadStatusFromBid(parentBid.Message, block)
}

func parentPayloadStatusFromBid(parentBid *cltypes.ExecutionPayloadBid, block *cltypes.BeaconBlock) cltypes.PayloadStatus {
	if parentBid == nil || block == nil || block.Body == nil {
		return cltypes.PayloadStatusEmpty
	}
	currentBid := block.Body.GetSignedExecutionPayloadBid()
	if currentBid == nil || currentBid.Message == nil {
		return cltypes.PayloadStatusEmpty
	}
	if currentBid.Message.ParentBlockHash == parentBid.BlockHash {
		return cltypes.PayloadStatusFull
	}
	return cltypes.PayloadStatusEmpty
}

// isParentNodeFull returns true if the parent block has a FULL payload status.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) isParentNodeFull(block *cltypes.BeaconBlock) bool {
	return f.getParentPayloadStatus(block) == cltypes.PayloadStatusFull
}

func (f *ForkChoiceStore) getNodeForRoot(root common.Hash) ForkChoiceNode {
	return f.getForkChoiceNode(root, cltypes.PayloadStatusPending)
}

func (f *ForkChoiceStore) getForkChoiceNode(root common.Hash, payloadStatus cltypes.PayloadStatus) ForkChoiceNode {
	return ForkChoiceNode{Root: root, PayloadStatus: payloadStatus}
}

func (f *ForkChoiceStore) getSupportedNode(message LatestMessage) ForkChoiceNode {
	block, has := f.forkGraph.GetBlock(message.Root)
	if !has || block == nil {
		return ForkChoiceNode{Root: common.Hash{}, PayloadStatus: cltypes.PayloadStatusPending}
	}
	if block.Block.Slot >= message.Slot {
		return ForkChoiceNode{Root: message.Root, PayloadStatus: cltypes.PayloadStatusPending}
	}
	if message.PayloadPresent {
		return ForkChoiceNode{Root: message.Root, PayloadStatus: cltypes.PayloadStatusFull}
	}
	return ForkChoiceNode{Root: message.Root, PayloadStatus: cltypes.PayloadStatusEmpty}
}

func (f *ForkChoiceStore) isAncestor(node ForkChoiceNode, ancestor ForkChoiceNode) bool {
	ancestorHeader, has := f.forkGraph.GetHeader(ancestor.Root)
	if !has {
		return false
	}
	nodeAncestor := f.getAncestor(node, ancestorHeader.Slot)
	if nodeAncestor.Root != ancestor.Root {
		return false
	}
	return nodeAncestor.PayloadStatus == ancestor.PayloadStatus ||
		ancestor.PayloadStatus == cltypes.PayloadStatusPending
}

// isPreviousSlotPayloadDecision identifies the special GLOAS fork-choice case
// where EMPTY/FULL variants of a previous-slot block are decided by the payload
// tiebreaker rather than by weight.
func (f *ForkChoiceStore) isPreviousSlotPayloadDecision(node ForkChoiceNode, proposalSlot uint64) bool {
	if node.PayloadStatus != cltypes.PayloadStatusEmpty && node.PayloadStatus != cltypes.PayloadStatusFull {
		return false
	}
	block, has := f.forkGraph.GetBlock(node.Root)
	if !has || block == nil {
		return false
	}
	return block.Block.Slot+1 == proposalSlot
}

// hasPayloadVoteMargin reports whether positive votes exceed negative votes by more than
// ProposerScoreBoost percent of the committee size.
func (f *ForkChoiceStore) hasPayloadVoteMargin(votes []int8) bool {
	score := 0
	for _, vote := range votes {
		score += int(vote)
	}
	return score > len(votes)*int(f.beaconCfg.ProposerScoreBoost)/100
}

func (f *ForkChoiceStore) isIzarBlockRoot(root common.Hash) bool {
	if block, ok := f.forkGraph.GetBlock(root); ok && block != nil && block.Block != nil {
		return f.beaconCfg.GetCurrentStateVersion(f.computeEpochAtSlot(block.Block.Slot)) >= clparams.IzarVersion
	}
	if root == f.forkGraph.AnchorRoot() {
		return f.beaconCfg.GetCurrentStateVersion(f.computeEpochAtSlot(f.forkGraph.AnchorSlot())) >= clparams.IzarVersion
	}
	return false
}

func (f *ForkChoiceStore) payloadVotePasses(votesMap *sync.Map, root common.Hash, requireMargin bool) bool {
	voteRaw, ok := votesMap.Load(root)
	if !ok {
		return false
	}
	votes := voteRaw.([]int8)
	return f.ptcMajority(votes, true) && (!requireMargin || f.hasPayloadVoteMargin(votes))
}

// ShouldExtendPayload returns whether the payload for the given root should be extended.
// Returns true if:
// - The payload is timely AND blob data is available (received enough PTC votes for both), OR
// - There's no proposer boost root, OR
// - The proposer boost root's parent is not this root, OR
// - The proposer boost root's parent node has FULL payload status
// Used by prepare_execution_payload to decide FULL vs EMPTY path.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) ShouldExtendPayload(root common.Hash) bool {
	if !f.isPayloadAvailable(root) {
		return false
	}

	requireMargin := f.isIzarBlockRoot(root)
	if f.payloadVotePasses(&f.payloadTimelinessVote, root, requireMargin) &&
		f.payloadVotePasses(&f.payloadDataAvailabilityVote, root, requireMargin) {
		return true
	}

	// Get proposer boost root
	proposerRoot := f.ProposerBoostRoot()

	// If no proposer boost root, return true
	if proposerRoot == (common.Hash{}) {
		return true
	}

	// Get the proposer boost block
	proposerBlock, has := f.forkGraph.GetBlock(proposerRoot)
	if !has || proposerBlock == nil {
		return true
	}

	// If proposer boost root's parent is not this root, return true
	if proposerBlock.Block.ParentRoot != root {
		return true
	}

	// Check if parent node is full
	return f.isParentNodeFull(proposerBlock.Block)
}

// ShouldBuildOnFull requires a known FULL head. Only a head from the slot immediately before the
// proposal is rechecked for payload timeliness and blob availability; older FULL heads keep their
// resolved status. The proposal slot is explicit because preparation can run before the store
// advances.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) ShouldBuildOnFull(head ForkChoiceNode, slot uint64) bool {
	header, has := f.forkGraph.GetHeader(head.Root)
	if !has || header == nil {
		return false
	}
	if header.Slot+1 != slot {
		return head.PayloadStatus == cltypes.PayloadStatusFull
	}
	if head.PayloadStatus == cltypes.PayloadStatusEmpty {
		return false
	}
	if head.PayloadStatus == cltypes.PayloadStatusPending {
		return false
	}
	// The vote arrays form one decision; separate sync.Map loads are not a snapshot.
	f.ptcVoteMu.Lock()
	defer f.ptcVoteMu.Unlock()
	if f.payloadDataAvailability(head.Root, false) {
		return false
	}
	if f.payloadTimeliness(head.Root, false) {
		return false
	}
	return true
}

// getPayloadStatusTiebreaker returns a tiebreaker value for fork choice comparison.
// Used to decide between chains with different payload statuses.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) getPayloadStatusTiebreaker(node ForkChoiceNode, currentSlot uint64) uint8 {
	if !f.isPreviousSlotPayloadDecision(node, currentSlot) {
		return uint8(node.PayloadStatus)
	}

	if node.PayloadStatus == cltypes.PayloadStatusEmpty {
		return 1
	}
	if f.ShouldExtendPayload(node.Root) {
		return 2
	}
	return 0
}

// getNodeChildren returns child nodes and, separately, branches cut off by an INVALID execution verdict.
// For PENDING nodes, returns EMPTY and possibly FULL variants of the same root.
// For EMPTY/FULL nodes, returns child blocks with PENDING status.
// [New in Gloas:EIP7732]
func (f *ForkChoiceStore) getNodeChildren(node ForkChoiceNode) (children, invalidated []ForkChoiceNode) {
	if node.PayloadStatus == cltypes.PayloadStatusPending {
		children = []ForkChoiceNode{{Root: node.Root, PayloadStatus: cltypes.PayloadStatusEmpty}}
		full := ForkChoiceNode{Root: node.Root, PayloadStatus: cltypes.PayloadStatusFull}
		if f.isPayloadAvailable(node.Root) {
			children = append(children, full)
		} else if !f.IsEnvelopeRejected(node.Root) && f.payloadExecutionHashInvalidated(node.Root) &&
			f.executionPayloadBid(node.Root) != nil {
			// Only a block with a bid could have had a FULL child before invalidation.
			invalidated = append(invalidated, full)
		}
		return children, invalidated
	}

	for _, root := range f.children(node.Root) {
		block, ok := f.forkGraph.GetBlock(root)
		if !ok || block == nil || node.PayloadStatus != f.getParentPayloadStatus(block.Block) {
			continue
		}
		child := ForkChoiceNode{Root: root, PayloadStatus: cltypes.PayloadStatusPending}
		if f.invalidPreGloasBlock(root, block.Version()) {
			invalidated = append(invalidated, child)
		} else {
			children = append(children, child)
		}
	}
	return children, invalidated
}

// Before Gloas the payload is part of the beacon block. Invalidating it cuts off
// the entire branch and its votes, including Gloas descendants reached through EMPTY.
func (f *ForkChoiceStore) invalidPreGloasBlock(root common.Hash, version clparams.StateVersion) bool {
	return version < clparams.GloasVersion && f.forkGraph.IsBlockInvalid(root)
}

func (f *ForkChoiceStore) isPayloadAvailable(root common.Hash) bool {
	if !f.isPayloadLocallyAvailable(root) {
		return false
	}
	status, ok := f.GetRecentExecutionPayloadStatusByRoot(root)
	if !ok {
		return false
	}
	return status == execution_client.PayloadStatusNotValidated || status == execution_client.PayloadStatusValidated
}

func (f *ForkChoiceStore) isPayloadLocallyAvailable(root common.Hash) bool {
	return f.HasEnvelope(root) && !f.forkGraph.IsBlockInvalid(root) && !f.forkGraph.IsPayloadUnavailable(root)
}

var (
	ErrParentPayloadInvalid   = errors.New("parent execution payload is invalid")
	ErrParentEnvelopeRejected = errors.New("parent execution payload envelope is rejected")
)

func (f *ForkChoiceStore) validateParentPayloadPath(block *cltypes.BeaconBlock, requireEngineAcceptance bool) error {
	currentBid := block.Body.GetSignedExecutionPayloadBid()
	if currentBid == nil || currentBid.Message == nil {
		return errors.New("current block missing execution payload bid")
	}

	parentBlockHash := currentBid.Message.ParentBlockHash
	if f.executionHashMarkedInvalid(parentBlockHash) {
		return ErrParentPayloadInvalid
	}

	parentBid := f.executionPayloadBid(block.ParentRoot)
	if parentPayloadStatusFromBid(parentBid, block) == cltypes.PayloadStatusFull {
		if f.IsBlockInvalid(block.ParentRoot) {
			return ErrParentPayloadInvalid
		}
		if f.IsEnvelopeRejected(block.ParentRoot) {
			return ErrParentEnvelopeRejected
		}
		// Missing local data is retryable because sync may persist the envelope later.
		if !f.isPayloadLocallyAvailable(block.ParentRoot) || requireEngineAcceptance && !f.isPayloadAvailable(block.ParentRoot) {
			return ErrParentEnvelopePending
		}
	} else if parentBid != nil && parentBlockHash != parentBid.ParentBlockHash {
		return errors.New("bid parent_block_hash mismatch with parent bid")
	}
	return nil
}
