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
	"math"
	"slices"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

var ErrAttesterSlashingsDisabled = errors.New("attester slashings are disabled by EIP-8560")

var ErrAttesterSlashingEmptyIntersection = errors.New("attester slashing has an empty attesting indices intersection")

var ErrNoSlashableValidators = errors.New("no slashable validators in intersection")

// AcceptAttesterSlashings turns off EIP-8560 enforcement. It must be called before the store is used.
func (f *ForkChoiceStore) AcceptAttesterSlashings() {
	f.acceptAttesterSlashings = true
}

// RejectsAttesterSlashings reports whether EIP-8560 is enforced for a block at slot.
func (f *ForkChoiceStore) RejectsAttesterSlashings(slot uint64) bool {
	return !f.acceptAttesterSlashings && f.beaconCfg.AttesterSlashingsDisabled(slot)
}

// RejectsStandaloneAttesterSlashings reports whether EIP-8560 is enforced for an attester slashing outside a block.
// Like the spec's is_future_epoch, it uses the wall clock plus the gossip clock disparity.
func (f *ForkChoiceStore) RejectsStandaloneAttesterSlashings() bool {
	nowMs := uint64(f.ethClock.Now().Add(eth_clock.MaximumClockDisparity).UnixMilli())
	if nowMs < utils.SecondsToMilliseconds(f.genesisTime) {
		return false
	}
	return f.RejectsAttesterSlashings(f.slotAtTimeMs(nowMs))
}

func HasAttesterSlashings(block *cltypes.BeaconBlock) bool {
	return block.Body.AttesterSlashings != nil && block.Body.AttesterSlashings.Len() > 0
}

// OnAttesterSlashing ignores an already known slashing without validating it, unless validateKnown is set.
func (f *ForkChoiceStore) OnAttesterSlashing(attesterSlashing *cltypes.AttesterSlashing, test, validateKnown bool) error {
	return f.onAttesterSlashing(attesterSlashing, test, validateKnown, false)
}

// OnBlockAttesterSlashing processes a slashing from an imported block. The state transition has validated it, so it counts
// as seen even if the head state has already slashed its validators: gossip must not reject a later copy. It is also
// pooled, because a seen slashing is no longer accepted from gossip and must stay available to a branch that can include it.
func (f *ForkChoiceStore) OnBlockAttesterSlashing(attesterSlashing *cltypes.AttesterSlashing) error {
	return f.onAttesterSlashing(attesterSlashing, false, false, true)
}

func (f *ForkChoiceStore) onAttesterSlashing(attesterSlashing *cltypes.AttesterSlashing, test, validateKnown, fromBlock bool) error {
	if attesterSlashing == nil ||
		attesterSlashing.Attestation_1 == nil ||
		attesterSlashing.Attestation_2 == nil ||
		attesterSlashing.Attestation_1.AttestingIndices == nil ||
		attesterSlashing.Attestation_2.AttestingIndices == nil {
		return errors.New("invalid attester slashing")
	}
	if attesterSlashing.Attestation_1.Version() >= clparams.IzarVersion {
		count1 := uint64(attesterSlashing.Attestation_1.AttestingIndices.Length())
		count2 := uint64(attesterSlashing.Attestation_2.AttestingIndices.Length())
		limit := f.beaconCfg.MaxAttesterSlashingSignaturesPerBlock
		if count1 > limit || count2 > limit-count1 {
			return fmt.Errorf("too many attester slashing signatures: %d > %d", count1+count2, limit)
		}
	}
	intersection, err := attesterSlashingIntersection(attesterSlashing)
	if err != nil {
		return err
	}
	if !validateKnown {
		if f.operationsPool.AttesterSlashingsPool.Has(pool.ComputeKeyForAttesterSlashing(attesterSlashing)) {
			return ErrIgnore
		}
		// This IGNORE needs no signature check, so a peer can trigger it with any number of slashings: check it under the
		// read lock. The write-locked path below checks it again.
		f.mu.RLock()
		allSeen := f.allAttesterSlashingIndicesSeen(intersection)
		f.mu.RUnlock()
		if allSeen {
			return ErrIgnore
		}
	}
	defer f.drainQueuedWork()
	f.attesterSlashingMu.Lock()
	defer f.attesterSlashingMu.Unlock()
	inputs, done, err := f.prepareAttesterSlashing(attesterSlashing, intersection, test, validateKnown, fromBlock)
	if err != nil || done {
		return err
	}
	if err := inputs.verify(attesterSlashing); err != nil {
		return err
	}
	return f.finishAttesterSlashing(attesterSlashing, intersection, inputs, validateKnown, fromBlock)
}

// prepareAttesterSlashing either processes the slashing under the lock and returns done,
// or returns the signing inputs to verify after the lock is released.
func (f *ForkChoiceStore) prepareAttesterSlashing(slashing *cltypes.AttesterSlashing, intersection []uint64, test, validateKnown, fromBlock bool) (pending *slashingSigningInputs, done bool, err error) {
	// Only the synced-head path that returns pending inputs may run under the read lock:
	// it reads the seen-index set, copies keys and looks up domains. The syncing and test
	// paths call onProcessAttesterSlashing, which writes the equivocating set, so they need
	// the write lock.
	if f.syncedDataManager.Syncing() || test {
		if f.syncedDataManager.Syncing() && slashing.Attestation_1.Version() >= clparams.IzarVersion {
			return nil, true, f.processIzarAttesterSlashing(slashing, intersection, test, validateKnown, fromBlock)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.syncedDataManager.Syncing() {
			// Verify under the lock: another justified-state lookup after unlocking could replay the state again.
			s, err := f.getStateLocked(f.justifiedCheckpoint.Load().(solid.Checkpoint).Root)
			if err != nil {
				log.Debug("[OnAttesterSlashing] failed to load the justified state", "err", err)
			}
			return nil, true, f.verifyAndProcessSlashingLocked(s, slashing, intersection, test, validateKnown, fromBlock)
		}
		err := f.syncedDataManager.ViewHeadState(func(s *state.CachingBeaconState) error {
			return f.verifyAndProcessSlashingLocked(s, slashing, intersection, test, validateKnown, fromBlock)
		})
		return nil, true, err
	}

	// The seen set needs the read lock. The key copy and the domain lookups only read
	// the head state, so they run after it is released.
	f.mu.RLock()
	allSeen := f.allAttesterSlashingIndicesSeen(intersection)
	f.mu.RUnlock()
	// An API submission is validated in full even when it is known, so only the gossip
	// paths ignore a seen slashing before the signature and slashability checks.
	if allSeen && !validateKnown {
		return nil, false, ErrIgnore
	}
	if slashing.Attestation_1.Version() >= clparams.IzarVersion {
		return nil, true, f.processIzarAttesterSlashing(slashing, intersection, false, validateKnown, fromBlock)
	}
	err = f.syncedDataManager.ViewHeadStateWithVersion(func(s *state.CachingBeaconState, headVersion synced_data.HeadStateVersion) error {
		inputs, err := attesterSlashingInputs(s, slashing)
		if err != nil {
			return err
		}
		inputs.headVersion = headVersion
		pending = inputs
		return nil
	})
	return pending, false, err
}

func (f *ForkChoiceStore) advanceJustifiedStateForIzar(s *state.CachingBeaconState, cp solid.Checkpoint, slashing *cltypes.AttesterSlashing, copyBeforeAdvance bool) (*state.CachingBeaconState, error) {
	targetEpoch := cp.Epoch
	if f.beaconCfg.IzarForkEpoch != math.MaxUint64 && targetEpoch < f.beaconCfg.IzarForkEpoch {
		targetEpoch = f.beaconCfg.IzarForkEpoch
	}
	targetSlot := f.computeStartSlotAtEpoch(targetEpoch)
	if s.Slot() >= targetSlot {
		return s, nil
	}
	if err := validateAttesterSlashingData(s, slashing); err != nil {
		return nil, err
	}
	if copyBeforeAdvance {
		var err error
		s, err = s.Copy()
		if err != nil {
			return nil, err
		}
	}
	if err := transition.DefaultMachine.ProcessSlots(s, targetSlot); err != nil {
		return nil, err
	}
	return s, nil
}

// processIzarAttesterSlashing validates against the justified checkpoint state without holding f.mu,
// advancing justified states to max(cp.Epoch, IzarForkEpoch) before checking XMSS signatures.
func (f *ForkChoiceStore) processIzarAttesterSlashing(slashing *cltypes.AttesterSlashing, intersection []uint64, test, validateKnown, fromBlock bool) error {
	var anySlashable bool
	check := func(s *state.CachingBeaconState) error {
		if err := validateIzarAttesterSlashing(s, slashing, !test); err != nil {
			return err
		}
		var err error
		anySlashable, err = anySlashableIndex(s, intersection)
		return err
	}
	if f.forkGraph != nil {
		cp := f.justifiedCheckpoint.Load().(solid.Checkpoint)
		s, err := f.GetOwnedStateAtBlockRoot(cp.Root, nil)
		if err != nil {
			if f.syncedDataManager.Syncing() {
				log.Debug("[OnAttesterSlashing] failed to load the justified state", "err", err)
				return validateAttesterSlashingData(nil, slashing)
			}
			return err
		}
		if s == nil {
			return validateAttesterSlashingData(nil, slashing)
		}
		s, err = f.advanceJustifiedStateForIzar(s, cp, slashing, false)
		if err != nil {
			return err
		}
		if err := check(s); err != nil {
			return err
		}
	} else if err := f.syncedDataManager.ViewHeadStateForEpoch(f.beaconCfg.IzarForkEpoch, func(s *state.CachingBeaconState, _ common.Hash, _ uint64) error {
		return check(s)
	}); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !validateKnown && f.allAttesterSlashingIndicesSeen(intersection) {
		return ErrIgnore
	}
	return f.recordAttesterSlashingLocked(slashing, intersection, anySlashable, fromBlock)
}

// prepareSlashingInputsLocked returns the signing inputs of a slashable slashing, or
// ErrIgnore if every intersection index was seen and the caller does not ask for
// validation of a known slashing.
func (f *ForkChoiceStore) prepareSlashingInputsLocked(s *state.CachingBeaconState, slashing *cltypes.AttesterSlashing, intersection []uint64, validateKnown bool) (*slashingSigningInputs, error) {
	if !validateKnown && f.allAttesterSlashingIndicesSeen(intersection) {
		return nil, ErrIgnore
	}
	return attesterSlashingInputs(s, slashing)
}

// verifyAndProcessSlashingLocked verifies under the lock, then processes. The test path
// skips verification.
func (f *ForkChoiceStore) verifyAndProcessSlashingLocked(s *state.CachingBeaconState, slashing *cltypes.AttesterSlashing, intersection []uint64, test, validateKnown, fromBlock bool) error {
	if slashing.Attestation_1.Version() >= clparams.IzarVersion {
		if !validateKnown && f.allAttesterSlashingIndicesSeen(intersection) {
			return ErrIgnore
		}
		if s == nil {
			return validateAttesterSlashingData(nil, slashing)
		}
		cp := f.justifiedCheckpoint.Load().(solid.Checkpoint)
		var err error
		s, err = f.advanceJustifiedStateForIzar(s, cp, slashing, true)
		if err != nil {
			return err
		}
		if err := validateIzarAttesterSlashing(s, slashing, !test); err != nil {
			return err
		}
		return f.onProcessAttesterSlashing(s, slashing, intersection, fromBlock)
	}
	inputs, err := f.prepareSlashingInputsLocked(s, slashing, intersection, validateKnown)
	if err != nil {
		return err
	}
	if !test {
		if err := inputs.verify(slashing); err != nil {
			return err
		}
	}
	return f.onProcessAttesterSlashing(s, slashing, intersection, fromBlock)
}

func (f *ForkChoiceStore) finishAttesterSlashing(slashing *cltypes.AttesterSlashing, intersection []uint64, verified *slashingSigningInputs, validateKnown, fromBlock bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.syncedDataManager.ViewHeadStateWithVersion(func(s *state.CachingBeaconState, headVersion synced_data.HeadStateVersion) error {
		seen := f.allAttesterSlashingIndicesSeen(intersection)
		if seen && !validateKnown {
			return ErrIgnore
		}
		if headVersion != verified.headVersion {
			inputs, err := attesterSlashingInputs(s, slashing)
			if err != nil {
				return err
			}
			if !inputs.equal(verified) {
				if err := inputs.verify(slashing); err != nil {
					return err
				}
			}
		}
		return f.onProcessAttesterSlashing(s, slashing, intersection, fromBlock)
	})
}

type slashingSigningInputs struct {
	headVersion  synced_data.HeadStateVersion
	attestations [2]struct {
		domain common.Hash
		keys   []common.Bytes48
	}
}

func (v *slashingSigningInputs) equal(other *slashingSigningInputs) bool {
	for i, att := range v.attestations {
		prev := &other.attestations[i]
		if att.domain != prev.domain || !slices.Equal(att.keys, prev.keys) {
			return false
		}
	}
	return true
}

func (v *slashingSigningInputs) verify(slashing *cltypes.AttesterSlashing) error {
	for i, att := range [2]*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
		input := &v.attestations[i]
		root, err := fork.ComputeSigningRoot(att.Data, input.domain[:])
		if err != nil {
			return fmt.Errorf("unable to get signing root: %w", err)
		}
		keys := make([][]byte, len(input.keys))
		for j := range input.keys {
			keys[j] = input.keys[j][:]
		}
		valid, err := bls.VerifyAggregate(att.Signature[:], root[:], keys)
		if err != nil {
			return fmt.Errorf("error while validating signature: %w", err)
		}
		if !valid {
			return errors.New("invalid aggregate signature")
		}
	}
	return nil
}

func validateAttesterSlashingData(s *state.CachingBeaconState, slashing *cltypes.AttesterSlashing) error {
	attestation1, attestation2 := slashing.Attestation_1, slashing.Attestation_2
	if attestation1.Data == nil || attestation2.Data == nil {
		return errors.New("invalid attester slashing data")
	}
	if !cltypes.IsSlashableAttestationData(attestation1.Data, attestation2.Data) {
		return errors.New("attestation data is not slashable")
	}
	if s == nil {
		if !solid.IsUint64SortedSet(attestation1.AttestingIndices) ||
			!solid.IsUint64SortedSet(attestation2.AttestingIndices) {
			return errors.New("isValidIndexedAttestation: attesting indices are not sorted or are null")
		}
		return fmt.Errorf("%w: no state accessible", synced_data.ErrNotSynced)
	}
	return nil
}

func validateIzarAttesterSlashing(s *state.CachingBeaconState, slashing *cltypes.AttesterSlashing, verifySignature bool) error {
	if err := validateAttesterSlashingData(s, slashing); err != nil {
		return err
	}
	for _, att := range [2]*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
		if verifySignature {
			valid, err := state.IsValidIndexedAttestation(s, att)
			if err != nil {
				return err
			}
			if !valid {
				return errors.New("invalid indexed attestation")
			}
			continue
		}
		indices := att.AttestingIndices
		if err := state.ValidateIndexedAttestationIndices(s.BeaconConfig(), clparams.IzarVersion, indices); err != nil {
			return err
		}
		if last := indices.Get(indices.Length() - 1); last >= uint64(s.ValidatorLength()) {
			return fmt.Errorf("isValidIndexedAttestation: attesting index %d is out of range", last)
		}
	}
	return nil
}

func attesterSlashingInputs(s *state.CachingBeaconState, slashing *cltypes.AttesterSlashing) (*slashingSigningInputs, error) {
	if err := validateAttesterSlashingData(s, slashing); err != nil {
		return nil, err
	}
	if s.Version() >= clparams.IzarVersion {
		return nil, errors.New("attester slashing from before izar: the head state has no bls keys")
	}
	var inputs slashingSigningInputs
	for i, att := range [2]*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
		keys, err := getIndexedAttestationPublicKeys(s, att)
		if err != nil {
			return nil, err
		}
		domain, err := s.GetDomain(s.BeaconConfig().DomainBeaconAttester, att.Data.Target.Epoch)
		if err != nil {
			return nil, fmt.Errorf("unable to get the domain: %w", err)
		}
		inputs.attestations[i].keys = keys
		inputs.attestations[i].domain = common.Hash(domain)
	}
	return &inputs, nil
}

func (f *ForkChoiceStore) onProcessAttesterSlashing(s *state.CachingBeaconState, attesterSlashing *cltypes.AttesterSlashing, intersection []uint64, fromBlock bool) error {
	anySlashable, err := anySlashableIndex(s, intersection)
	if err != nil {
		return err
	}
	return f.recordAttesterSlashingLocked(attesterSlashing, intersection, anySlashable, fromBlock)
}

func anySlashableIndex(s *state.CachingBeaconState, indices []uint64) (bool, error) {
	for _, index := range indices {
		v, err := s.ValidatorForValidatorIndex(int(index))
		if err != nil {
			return false, fmt.Errorf("unable to retrieve state: %w", err)
		}
		if v.IsSlashable(state.Epoch(s)) {
			return true, nil
		}
	}
	return false, nil
}

func (f *ForkChoiceStore) recordAttesterSlashingLocked(attesterSlashing *cltypes.AttesterSlashing, intersection []uint64, anySlashed, fromBlock bool) error {
	// The wall clock can cross the EIP-8560 cutoff during signature verification.
	if !fromBlock && f.RejectsStandaloneAttesterSlashings() {
		return ErrAttesterSlashingsDisabled
	}
	seen := f.allAttesterSlashingIndicesSeen(intersection)
	for _, index := range intersection {
		if !f.isUnequivocating(index) {
			f.setUnequivocating(index)
		}
	}
	if !anySlashed && !fromBlock {
		return ErrNoSlashableValidators
	}
	if seen {
		return ErrIgnore
	}
	f.markAttesterSlashingIndicesSeen(intersection)
	f.operationsPool.AttesterSlashingsPool.Insert(pool.ComputeKeyForAttesterSlashing(attesterSlashing), attesterSlashing)
	// A block slashing with no slashable validator gets no event: it would not pass the gossip rules.
	if anySlashed {
		f.queueEmit(func() { f.emitters.Operation().SendAttesterSlashing(attesterSlashing) })
	}
	return nil
}

func attesterSlashingIntersection(attesterSlashing *cltypes.AttesterSlashing) ([]uint64, error) {
	indices1, indices2 := attesterSlashing.Attestation_1.AttestingIndices, attesterSlashing.Attestation_2.AttestingIndices
	if indices1.Length() > indices1.Cap() || indices2.Length() > indices2.Cap() {
		return nil, errors.New("attesting indices exceed limit")
	}
	intersection := intersectAttestingIndices(indices1, indices2)
	if len(intersection) == 0 {
		return nil, ErrAttesterSlashingEmptyIntersection
	}
	return intersection, nil
}

func intersectAttestingIndices(left, right solid.IterableSSZ[uint64]) []uint64 {
	if left.Length() > right.Length() {
		left, right = right, left
	}
	leftIndices := make(map[uint64]struct{}, left.Length())
	for i := 0; i < left.Length(); i++ {
		leftIndices[left.Get(i)] = struct{}{}
	}
	intersection := make([]uint64, 0, min(left.Length(), right.Length()))
	for i := 0; i < right.Length(); i++ {
		index := right.Get(i)
		if _, ok := leftIndices[index]; ok {
			intersection = append(intersection, index)
			delete(leftIndices, index)
		}
	}
	return intersection
}

func (f *ForkChoiceStore) allAttesterSlashingIndicesSeen(indices []uint64) bool {
	for _, index := range indices {
		if !isBitSet(f.seenAttesterSlashingIndices, index) {
			return false
		}
	}
	return true
}

func (f *ForkChoiceStore) markAttesterSlashingIndicesSeen(indices []uint64) {
	for _, index := range indices {
		if missing := int(index/8) + 1 - len(f.seenAttesterSlashingIndices); missing > 0 {
			f.seenAttesterSlashingIndices = append(f.seenAttesterSlashingIndices, make([]byte, missing)...)
		}
		writeToBitset(f.seenAttesterSlashingIndices, int(index), true)
	}
}

func getIndexedAttestationPublicKeys(b *state.CachingBeaconState, att *cltypes.IndexedAttestation) ([]common.Bytes48, error) {
	inds := att.AttestingIndices
	if err := state.ValidateIndexedAttestationIndices(b.BeaconConfig(), b.Version(), inds); err != nil {
		return nil, err
	}
	pks := make([]common.Bytes48, inds.Length())
	if err := solid.RangeErr[uint64](inds, func(i int, v uint64, _ int) error {
		val, err := b.ValidatorForValidatorIndex(int(v))
		if err != nil {
			return err
		}
		pks[i] = val.PublicKey()
		return nil
	}); err != nil {
		return nil, err
	}
	return pks, nil
}
