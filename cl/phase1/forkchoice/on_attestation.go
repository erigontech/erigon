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
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/utils/threading"
	"github.com/erigontech/erigon/common"
)

var ErrIgnore = errors.New("ignore")

// OnAttestation processes incoming attestations.
func (f *ForkChoiceStore) OnAttestation(
	attestation *solid.Attestation,
	fromBlock bool,
	insert bool,
) error {
	if !f.synced.Load() {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.onAttestationLocked(attestation, fromBlock, nil)
}

// blockAttestationSource supplies prepared indices from an importing block's post-state.
type blockAttestationSource struct {
	state            *state.CachingBeaconState
	root             common.Hash
	attestingIndices preparedAttestingIndices
}

// onAttestationLocked validates the attestation and updates latest messages. It takes indices from source when the
// attestation is from the block and source's post-state has the target's shuffling.
func (f *ForkChoiceStore) onAttestationLocked(
	attestation *solid.Attestation,
	fromBlock bool,
	source *blockAttestationSource,
) error {
	f.headHash = common.Hash{} // reset current head hash to force recomputation on next GetHead
	f.headPayloadStatus = cltypes.PayloadStatusPending
	data := attestation.Data
	if err := f.ValidateOnAttestation(attestation); err != nil {
		return err
	}
	currentEpoch := f.computeEpochAtSlot(f.Slot())

	if f.Slot() < data.Slot+1 || data.Target.Epoch > currentEpoch {
		return nil
	}

	if !fromBlock {
		if err := f.validateTargetEpochAgainstCurrentTime(attestation); err != nil {
			return err
		}
	}
	var attestationIndicies []uint64
	var err error
	target := data.Target

	useCheckpointState := f.syncedDataManager.Syncing()
	if source != nil && fromBlock && f.HeadStateHasTargetShuffling(source.state, source.root, target) {
		useCheckpointState = false
		attestationIndicies, err = source.attestingIndices.indices, source.attestingIndices.err
	} else if !useCheckpointState {
		if err := f.syncedDataManager.ViewHeadStateWithIdentity(func(headState *state.CachingBeaconState, headRoot common.Hash, _ uint64) error {
			if !f.HeadStateHasTargetShuffling(headState, headRoot, target) {
				useCheckpointState = true
				return nil
			}
			attestationIndicies, err = f.verifyAttestationWithState(headState, attestation, fromBlock)
			return err
		}); err != nil {
			return err
		}
	}
	if useCheckpointState {
		attestationIndicies, err = f.verifyAttestationWithCheckpointState(
			target,
			attestation,
			fromBlock,
		)
	}
	if err != nil {
		return err
	}

	// Lastly update latest messages.
	f.updateLatestMessages(attestation, attestationIndicies)

	return nil
}

// HeadStateHasTargetShuffling reports whether the head state computes the target's committees.
// The one-epoch window preserves the target's final seed mix; the dependent block then identifies the same committees.
func (f *ForkChoiceStore) HeadStateHasTargetShuffling(headState *state.CachingBeaconState, headRoot common.Hash, target solid.Checkpoint) bool {
	headEpoch := state.Epoch(headState)
	if target.Epoch > headEpoch+1 || target.Epoch+1 < headEpoch {
		return false
	}
	dependentSlot := computeShufflingDependentSlot(target.Epoch, f.beaconCfg.MinSeedLookahead, f.beaconCfg.SlotsPerEpoch)
	// The anchor is the oldest block in the graph and all others descend from it, so they share every dependent block
	// before it.
	dependentSlot = max(dependentSlot, f.forkGraph.AnchorSlot())
	targetDependentRoot := f.Ancestor(target.Root, dependentSlot).Root
	if targetDependentRoot == (common.Hash{}) {
		return false
	}
	return targetDependentRoot == f.Ancestor(headRoot, dependentSlot).Root
}

// ErrTargetCheckpointUnavailable marks a target checkpoint this store refuses to serve right now:
// past the stall horizon, absent from the fork graph, off the finalized chain, or over the build limit.
// Endpoints answer it with 503; every other target-state error is a failed build and stays a 500.
var ErrTargetCheckpointUnavailable = errors.New("target checkpoint is unavailable")

func targetCheckpointUnavailable(reason string) error {
	return fmt.Errorf("%w: %s", ErrTargetCheckpointUnavailable, reason)
}

// TargetCommitteeView returns the committee at a committee index for a slot and the committees per
// slot. It serves one resolved target checkpoint state and never touches the store, so one view
// covers a whole committee walk while the store may evict its cache.
type TargetCommitteeView func(slot, committeeIndex uint64) ([]uint32, uint64)

// ResolveTargetCommittees resolves target once and returns the committees it holds.
// claimBuild is called only by the caller that starts an uncached build, and a false result refuses the build.
func (f *ForkChoiceStore) ResolveTargetCommittees(target solid.Checkpoint, claimBuild func() bool) (TargetCommitteeView, error) {
	targetState, err := f.targetCheckpointState(target, claimBuild)
	if err != nil {
		return nil, err
	}
	if targetState == nil {
		return nil, errors.New("target state does not exist")
	}
	return targetState.beaconCommittee, nil
}

// TargetBeaconCommittee returns a committee from the target checkpoint state.
// claimBuild is called only by the caller that starts an uncached build, and a false result refuses the build.
func (f *ForkChoiceStore) TargetBeaconCommittee(target solid.Checkpoint, slot, committeeIndex uint64, claimBuild func() bool) ([]uint32, uint64, error) {
	view, err := f.ResolveTargetCommittees(target, claimBuild)
	if err != nil {
		return nil, 0, err
	}
	committee, committeesPerSlot := view(slot, committeeIndex)
	return committee, committeesPerSlot, nil
}

type targetStateBuild struct {
	done  chan struct{}
	state *checkpointState
	err   error
}

// CachedTargetCommittees returns the committees of target, or nil if they need a build first. It fails for a target that
// this store never builds, but does not check the build limit.
func (f *ForkChoiceStore) CachedTargetCommittees(target solid.Checkpoint) (TargetCommitteeView, error) {
	cached, err := f.cachedTargetCheckpointState(target)
	if cached == nil {
		return nil, err
	}
	return cached.beaconCommittee, nil
}

func (f *ForkChoiceStore) cachedTargetCheckpointState(target solid.Checkpoint) (*checkpointState, error) {
	header, ok := f.forkGraph.GetHeader(target.Root)
	if !ok {
		return nil, targetCheckpointUnavailable("target checkpoint block does not exist")
	}
	if target.Epoch > StallHorizonEpoch(header.Slot/f.beaconCfg.SlotsPerEpoch) {
		return nil, targetCheckpointUnavailable("target checkpoint block is too old")
	}
	if finalized, ok := f.finalizedCheckpoint.Load().(solid.Checkpoint); ok &&
		f.Ancestor(target.Root, f.computeStartSlotAtEpoch(finalized.Epoch)).Root != finalized.Root {
		return nil, targetCheckpointUnavailable("target checkpoint does not descend from finalized checkpoint")
	}
	if cached, ok := f.checkpointStates.Load(target); ok {
		return cached.(*checkpointState), nil
	}
	return nil, nil
}

func (f *ForkChoiceStore) targetCheckpointState(target solid.Checkpoint, claimBuild func() bool) (*checkpointState, error) {
	if cached, err := f.cachedTargetCheckpointState(target); cached != nil || err != nil {
		return cached, err
	}
	f.targetStateBuildsMu.Lock()
	if build, ok := f.targetStateBuilds[target]; ok {
		f.targetStateBuildsMu.Unlock()
		<-build.done
		return build.state, build.err
	}
	if cached, ok := f.checkpointStates.Load(target); ok {
		f.targetStateBuildsMu.Unlock()
		return cached.(*checkpointState), nil
	}
	if len(f.targetStateBuilds) >= maxConcurrentTargetCommitteeBuilds {
		f.targetStateBuildsMu.Unlock()
		return nil, targetCheckpointUnavailable("too many target committee builds")
	}
	if claimBuild != nil && !claimBuild() {
		f.targetStateBuildsMu.Unlock()
		return nil, targetCheckpointUnavailable("target state build already claimed")
	}
	if f.targetStateBuilds == nil {
		f.targetStateBuilds = make(map[solid.Checkpoint]*targetStateBuild)
	}
	build := &targetStateBuild{done: make(chan struct{})}
	f.targetStateBuilds[target] = build
	f.targetStateBuildsMu.Unlock()

	defer func() {
		f.targetStateBuildsMu.Lock()
		delete(f.targetStateBuilds, target)
		f.targetStateBuildsMu.Unlock()
		close(build.done)
	}()
	// Finality can advance during the claim.
	if _, build.err = f.cachedTargetCheckpointState(target); build.err == nil {
		build.state, build.err = f.getCheckpointState(target)
	}
	return build.state, build.err
}

func (f *ForkChoiceStore) ProcessAttestingIndicies(
	attestation *solid.Attestation,
	attestionIndicies []uint64,
) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fastConfirmation != nil && attestation.Data.Slot < f.Slot() && f.validateTargetEpochAgainstCurrentTime(attestation) != nil {
		return
	}
	f.updateLatestMessages(attestation, attestionIndicies)
}

func (f *ForkChoiceStore) verifyAttestationWithCheckpointState(
	target solid.Checkpoint,
	attestation *solid.Attestation,
	fromBlock bool,
) (attestationIndicies []uint64, err error) {
	targetState, err := f.getCheckpointStateLocked(target)
	if err != nil {
		return nil, err
	}
	// Verify attestation signature.
	if targetState == nil {
		return nil, errors.New("target state does not exist")
	}
	// Now we need to find the attesting indicies.
	attestationIndicies, err = targetState.getAttestingIndicies(
		attestation,
		attestation.AggregationBits.Bytes(),
	)
	if err != nil {
		return nil, err
	}
	if !fromBlock {
		indexedAttestation := state.GetIndexedAttestation(attestation, attestationIndicies)
		valid, err := targetState.isValidIndexedAttestation(indexedAttestation)
		if err != nil {
			return nil, err
		}
		if !valid {
			return nil, errors.New("invalid attestation")
		}
	}
	return attestationIndicies, nil
}

func (f *ForkChoiceStore) verifyAttestationWithState(
	s *state.CachingBeaconState,
	attestation *solid.Attestation,
	fromBlock bool,
) (attestationIndicies []uint64, err error) {
	attestationIndicies, err = s.GetAttestingIndicies(attestation, true)
	if err != nil {
		return nil, err
	}
	if !fromBlock {
		indexedAttestation := state.GetIndexedAttestation(attestation, attestationIndicies)
		valid, err := state.IsValidIndexedAttestation(s, indexedAttestation)
		if err != nil {
			return nil, err
		}
		if !valid {
			return nil, errors.New("invalid attestation")
		}
	}
	return attestationIndicies, nil
}

func (f *ForkChoiceStore) setLatestMessage(index uint64, message LatestMessage) {
	f.latestMessages.set(int(index), message)
	f.gloasWeightTree.update(index)
	f.voteTally.update(f, index)
}

func (f *ForkChoiceStore) trackGloasWeights() bool {
	currentEpoch := f.computeEpochAtSlot(f.Slot())
	return f.beaconCfg.GetCurrentStateVersion(currentEpoch) >= clparams.GloasVersion
}

func (f *ForkChoiceStore) getLatestMessage(validatorIndex uint64) (LatestMessage, bool) {
	return f.latestMessages.get(int(validatorIndex))
}

func (f *ForkChoiceStore) isUnequivocating(validatorIndex uint64) bool {
	return isBitSet(f.equivocatingIndicies, validatorIndex)
}

func isBitSet(bitset []byte, i uint64) bool {
	return i/8 < uint64(len(bitset)) && bitset[i/8]&(1<<(i%8)) != 0
}

func (f *ForkChoiceStore) setUnequivocating(validatorIndex uint64) {
	f.headHash = common.Hash{}
	f.headPayloadStatus = cltypes.PayloadStatusPending
	index := int(validatorIndex) / 8
	if index >= len(f.equivocatingIndicies) {
		if index < cap(f.equivocatingIndicies) {
			f.equivocatingIndicies = f.equivocatingIndicies[:index+1]
		} else {
			nextCap := cap(f.equivocatingIndicies)
			if nextCap == 0 {
				nextCap = 1
			}
			for nextCap <= index {
				nextCap *= 2
			}
			next := make([]byte, index+1, nextCap)
			copy(next, f.equivocatingIndicies)
			f.equivocatingIndicies = next
		}
	}
	subIndex := int(validatorIndex) % 8
	f.equivocatingIndicies[index] |= 1 << uint(subIndex)
	f.hasEquivocator = true
	f.gloasWeightTree.update(validatorIndex)
	f.voteTally.update(f, validatorIndex)
}

func (f *ForkChoiceStore) updateLatestMessages(attestation *solid.Attestation, indices []uint64) {
	data := attestation.Data
	message := LatestMessage{Epoch: data.Target.Epoch, Slot: data.Slot, Root: data.BeaconBlockRoot, PayloadPresent: data.CommitteeIndex == 1}
	if data.Slot >= f.slotStartsRunThrough {
		f.queueVotes(message, indices)
		return
	}
	gloas := f.prepareVoteUpdate(f.slotStartsRunThrough)
	// The filter only pays off when ParallelChunks can split the work.
	var newer []bool
	if len(indices) >= 2*threading.MinItemsPerChunk {
		newer = f.findNewerVotes(message, indices, gloas)
	}
	for i, index := range indices {
		if len(newer) == 0 || newer[i] {
			f.applyLatestMessage(index, message, gloas)
		}
	}
}

// findNewerVotes reports, for each index, whether message would replace its latest vote. Most votes of a block
// are already known from gossip, so this read-only filter runs in parallel. The caller must hold f.mu.
func (f *ForkChoiceStore) findNewerVotes(message LatestMessage, indices []uint64, gloas bool) []bool {
	newer := make([]bool, len(indices))
	f.latestMessages.mu.RLock()
	defer f.latestMessages.mu.RUnlock()
	threading.ParallelChunks(len(indices), func(from, to int) {
		for i := from; i < to; i++ {
			if f.isUnequivocating(indices[i]) {
				continue
			}
			previous, has := f.latestMessages.getRLocked(int(indices[i]))
			newer[i] = isNewerVote(message, previous, has, gloas)
		}
	})
	return newer
}

func isNewerVote(message, previous LatestMessage, has, gloas bool) bool {
	if !has {
		return true
	}
	if gloas {
		return message.Slot > previous.Slot
	}
	return message.Epoch > previous.Epoch
}

func (f *ForkChoiceStore) queueVotes(message LatestMessage, indices []uint64) {
	if f.pendingVotes == nil {
		f.pendingVotes = make(map[uint64]map[uint64]LatestMessage)
	}
	pending := f.pendingVotes[message.Slot]
	if pending == nil {
		pending, f.drainedVotes = f.drainedVotes, nil
		if pending == nil {
			pending = make(map[uint64]LatestMessage)
		}
		f.pendingVotes[message.Slot] = pending
	}
	for _, index := range indices {
		if _, exists := pending[index]; !exists {
			pending[index] = message
		}
	}
}

func (f *ForkChoiceStore) applyPendingVotes(currentSlot uint64) {
	slot := currentSlot - 1
	pending, ok := f.pendingVotes[slot]
	if !ok {
		return
	}
	gloas := f.prepareVoteUpdate(currentSlot)
	for index, message := range pending {
		f.applyLatestMessage(index, message, gloas)
	}
	delete(f.pendingVotes, slot)
	clear(pending)
	f.drainedVotes = pending
}

func (f *ForkChoiceStore) prepareVoteUpdate(slot uint64) bool {
	gloas := f.beaconCfg.GetCurrentStateVersion(f.computeEpochAtSlot(slot)) >= clparams.GloasVersion
	if gloas {
		f.voteTally = voteTally{}
	}
	return gloas
}

func (f *ForkChoiceStore) applyLatestMessage(index uint64, message LatestMessage, gloas bool) {
	if f.isUnequivocating(index) {
		return
	}
	previous, has := f.getLatestMessage(index)
	if !isNewerVote(message, previous, has, gloas) {
		return
	}
	if gloas {
		message.Epoch = 0
	} else {
		message.PayloadPresent = false
	}
	f.setLatestMessage(index, message)
	if gloas || f.fastConfirmation != nil {
		f.invalidateCachedHead()
	}
}

func (f *ForkChoiceStore) ValidateOnAttestation(attestation *solid.Attestation) error {
	target := attestation.Data.Target

	if target.Epoch != f.computeEpochAtSlot(attestation.Data.Slot) {
		return errors.New("mismatching target epoch with slot data")
	}
	if _, has := f.forkGraph.GetHeader(target.Root); !has {
		return errors.New("target root is missing")
	}
	blockHeader, has := f.forkGraph.GetHeader(attestation.Data.BeaconBlockRoot)
	if !has || blockHeader.Slot > attestation.Data.Slot {
		return errors.New("bad attestation data")
	}

	// [New in Gloas:EIP7732] Validate attestation index
	currentEpoch := f.computeEpochAtSlot(f.Slot())
	if f.beaconCfg.GetCurrentStateVersion(currentEpoch) >= clparams.GloasVersion {
		// index must be 0 or 1
		if attestation.Data.CommitteeIndex != 0 && attestation.Data.CommitteeIndex != 1 {
			return errors.New("attestation index must be 0 or 1")
		}
		// if block_slot == attestation_slot, index must be 0
		if blockHeader.Slot == attestation.Data.Slot && attestation.Data.CommitteeIndex != 0 {
			return errors.New("attestation index must be 0 when block_slot equals attestation_slot")
		}
		if attestation.Data.CommitteeIndex == 1 && !f.isPayloadAvailable(attestation.Data.BeaconBlockRoot) {
			return errors.New("attestation with index 1 requires an imported payload")
		}
	}

	// LMD vote must be consistent with FFG vote target
	targetSlot := f.computeStartSlotAtEpoch(target.Epoch)
	ancestorNode := f.Ancestor(attestation.Data.BeaconBlockRoot, targetSlot)
	if ancestorNode.Root == (common.Hash{}) {
		return errors.New("could not retrieve ancestor")
	}
	if ancestorNode.Root != target.Root {
		return errors.New("ancestor root mismatches with target")
	}

	return nil
}

func (f *ForkChoiceStore) validateTargetEpochAgainstCurrentTime(
	attestation *solid.Attestation,
) error {
	target := attestation.Data.Target
	// Attestations must be from the current or previous epoch
	currentEpoch := f.computeEpochAtSlot(f.Slot())
	// Use GENESIS_EPOCH for previous when genesis to avoid underflow
	previousEpoch := currentEpoch - 1
	if currentEpoch <= f.beaconCfg.GenesisEpoch {
		previousEpoch = f.beaconCfg.GenesisEpoch
	}
	if target.Epoch == currentEpoch || target.Epoch == previousEpoch {
		return nil
	}
	return errors.New("verification of attestation against current time failed")
}
