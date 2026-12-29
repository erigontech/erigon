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
	"slices"

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

var (
	ErrAttesterSlashingsDisabled         = errors.New("attester slashings are disabled by EIP-8560")
	ErrAttesterSlashingEmptyIntersection = errors.New("attester slashing has an empty attesting indices intersection")
	errAttesterSlashingNotSlashable      = errors.New("no slashable validators in intersection")
)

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
	if attesterSlashing == nil ||
		attesterSlashing.Attestation_1 == nil ||
		attesterSlashing.Attestation_2 == nil ||
		attesterSlashing.Attestation_1.AttestingIndices == nil ||
		attesterSlashing.Attestation_2.AttestingIndices == nil {
		return errors.New("invalid attester slashing")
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
	inputs, done, err := f.prepareAttesterSlashing(attesterSlashing, intersection, test, validateKnown)
	if err != nil || done {
		return err
	}
	if err := inputs.verify(attesterSlashing); err != nil {
		return err
	}
	return f.finishAttesterSlashing(attesterSlashing, intersection, inputs, validateKnown)
}

// prepareAttesterSlashing either processes the slashing under the lock and returns done,
// or returns the signing inputs to verify after the lock is released.
func (f *ForkChoiceStore) prepareAttesterSlashing(slashing *cltypes.AttesterSlashing, intersection []uint64, test, validateKnown bool) (pending *slashingSigningInputs, done bool, err error) {
	// Only the synced-head path that returns pending inputs may run under the read lock:
	// it reads the seen-index set, copies keys and looks up domains. The syncing and test
	// paths call onProcessAttesterSlashing, which writes the equivocating set, so they need
	// the write lock.
	if f.syncedDataManager.Syncing() || test {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.syncedDataManager.Syncing() {
			// The slashing has failed on a justified state, and there is no head state to judge the sender by.
			if !validateKnown && f.isUnappliedSlashingLocked(slashing) {
				return nil, true, ErrIgnore
			}
			// Verify under the lock: another justified-state lookup after unlocking could replay the state again.
			s, err := f.getStateLocked(f.justifiedCheckpoint.Load().(solid.Checkpoint).Root)
			if err != nil {
				log.Debug("[OnAttesterSlashing] failed to load the justified state", "err", err)
			}
			return nil, true, f.verifyAndProcessSlashingLocked(s, slashing, intersection, test, validateKnown)
		}
		err := f.syncedDataManager.ViewHeadState(func(s *state.CachingBeaconState) error {
			return f.verifyAndProcessSlashingLocked(s, slashing, intersection, test, validateKnown)
		})
		return nil, true, err
	}

	// The recorded slashings need the read lock. The key copy and the domain lookups only
	// read the head state, so they run after it is released.
	f.mu.RLock()
	known := f.knownSlashingLocked(slashing, intersection)
	f.mu.RUnlock()
	err = f.syncedDataManager.ViewHeadStateWithVersion(func(s *state.CachingBeaconState, headVersion synced_data.HeadStateVersion) error {
		if !validateKnown {
			if err := known.verdict(s, slashing, intersection); err != nil {
				return err
			}
		}
		inputs, err := attesterSlashingInputs(s, slashing, clparams.Phase0Version)
		if err != nil {
			return err
		}
		inputs.headVersion = headVersion
		pending = inputs
		return nil
	})
	return pending, false, err
}

// prepareSlashingInputsLocked returns the signing inputs of a slashable slashing, or the verdict on a known slashing
// if the caller does not ask for its validation.
func (f *ForkChoiceStore) prepareSlashingInputsLocked(s *state.CachingBeaconState, slashing *cltypes.AttesterSlashing, intersection []uint64, validateKnown bool) (*slashingSigningInputs, error) {
	if !validateKnown {
		if err := f.knownSlashingLocked(slashing, intersection).verdict(s, slashing, intersection); err != nil {
			return nil, err
		}
	}
	return attesterSlashingInputs(s, slashing, clparams.Phase0Version)
}

// verifyAndProcessSlashingLocked verifies under the lock, then processes. The test path
// skips verification.
func (f *ForkChoiceStore) verifyAndProcessSlashingLocked(s *state.CachingBeaconState, slashing *cltypes.AttesterSlashing, intersection []uint64, test, validateKnown bool) error {
	inputs, err := f.prepareSlashingInputsLocked(s, slashing, intersection, validateKnown)
	if err != nil {
		return err
	}
	if !test {
		if err := inputs.verify(slashing); err != nil {
			return err
		}
	}
	return f.onProcessAttesterSlashing(s, slashing, intersection)
}

func (f *ForkChoiceStore) finishAttesterSlashing(slashing *cltypes.AttesterSlashing, intersection []uint64, verified *slashingSigningInputs, validateKnown bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.syncedDataManager.ViewHeadStateWithVersion(func(s *state.CachingBeaconState, headVersion synced_data.HeadStateVersion) error {
		if !validateKnown {
			if err := f.knownSlashingLocked(slashing, intersection).verdict(s, slashing, intersection); err != nil {
				return err
			}
		}
		if headVersion != verified.headVersion {
			inputs, err := attesterSlashingInputs(s, slashing, clparams.Phase0Version)
			if err != nil {
				return err
			}
			if !inputs.equal(verified) {
				if err := inputs.verify(slashing); err != nil {
					return err
				}
			}
		}
		return f.onProcessAttesterSlashing(s, slashing, intersection)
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

// attesterSlashingInputs bounds the attesting indices by the later of the state's fork and slashingVersion, the fork of
// the block that carried the slashing: a block slashing keeps its own limit when it is checked against an older state.
func attesterSlashingInputs(s *state.CachingBeaconState, slashing *cltypes.AttesterSlashing, slashingVersion clparams.StateVersion) (*slashingSigningInputs, error) {
	attestation1, attestation2 := slashing.Attestation_1, slashing.Attestation_2
	if attestation1.Data == nil || attestation2.Data == nil {
		return nil, errors.New("invalid attester slashing data")
	}
	if !cltypes.IsSlashableAttestationData(attestation1.Data, attestation2.Data) {
		return nil, errors.New("attestation data is not slashable")
	}
	if s == nil {
		if !solid.IsUint64SortedSet(attestation1.AttestingIndices) ||
			!solid.IsUint64SortedSet(attestation2.AttestingIndices) {
			return nil, errors.New("isValidIndexedAttestation: attesting indices are not sorted or are null")
		}
		return nil, fmt.Errorf("%w: no state accessible", synced_data.ErrNotSynced)
	}
	var inputs slashingSigningInputs
	for i, att := range [2]*cltypes.IndexedAttestation{attestation1, attestation2} {
		keys, err := getIndexedAttestationPublicKeys(s, att, max(s.Version(), slashingVersion))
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

func (f *ForkChoiceStore) onProcessAttesterSlashing(s *state.CachingBeaconState, attesterSlashing *cltypes.AttesterSlashing, intersection []uint64) error {
	// The wall clock can cross the EIP-8560 cutoff during signature verification.
	if f.RejectsStandaloneAttesterSlashings() {
		return ErrAttesterSlashingsDisabled
	}
	seen := f.allAttesterSlashingIndicesSeen(intersection)
	var anySlashed bool
	for _, index := range intersection {
		if !f.isUnequivocating(index) {
			f.setUnequivocating(index)
		}
		if !anySlashed {
			v, err := s.ValidatorForValidatorIndex(int(index))
			if err != nil {
				return fmt.Errorf("unable to retrieve state: %w", err)
			}
			if v.IsSlashable(state.Epoch(s)) {
				anySlashed = true
			}
		}
	}
	if !anySlashed {
		return errAttesterSlashingNotSlashable
	}
	if seen {
		return ErrIgnore
	}
	f.markAttesterSlashingIndicesSeen(intersection)
	f.operationsPool.AttesterSlashingsPool.Insert(pool.ComputeKeyForAttesterSlashing(attesterSlashing), attesterSlashing)
	f.queueEmit(func() { f.emitters.Operation().SendAttesterSlashing(attesterSlashing) })
	return nil
}

// onBlockAttesterSlashingLocked applies on_attester_slashing for a slashing of an imported block. Like the spec, it
// checks the slashing against the justified state, not the block's pre-state; a slashing that fails there is only
// recorded in unappliedSlashings, and the block stays valid. A slashing with an unseen index is marked seen for gossip
// and pooled, because the block can leave the canonical chain while its validators are still slashable there. It is not
// announced: the attester_slashing event is for slashings from gossip or the API.
func (f *ForkChoiceStore) onBlockAttesterSlashingLocked(attesterSlashing *cltypes.AttesterSlashing, blockVersion clparams.StateVersion, blockSlot uint64) error {
	intersection, err := attesterSlashingIntersection(attesterSlashing)
	if err != nil {
		return err
	}
	if f.allAttesterSlashingIndicesSeen(intersection) {
		return nil
	}
	justified, err := f.getStateLocked(f.justifiedCheckpoint.Load().(solid.Checkpoint).Root)
	if err != nil {
		return fmt.Errorf("failed to load the justified state: %w", err)
	}
	if justified == nil {
		return fmt.Errorf("%w: no justified state", synced_data.ErrNotSynced)
	}
	inputs, err := attesterSlashingInputs(justified, attesterSlashing, blockVersion)
	if err == nil {
		err = inputs.verify(attesterSlashing)
	}
	if err != nil {
		f.recordUnappliedSlashingLocked(attesterSlashing, blockSlot)
		return err
	}
	for _, index := range intersection {
		if !f.isUnequivocating(index) {
			f.setUnequivocating(index)
		}
	}
	f.markAttesterSlashingIndicesSeen(intersection)
	f.operationsPool.AttesterSlashingsPool.Insert(pool.ComputeKeyForAttesterSlashing(attesterSlashing), attesterSlashing)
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
	return allBitsSet(f.seenAttesterSlashingIndices, indices)
}

func allBitsSet(bitset []byte, indices []uint64) bool {
	for _, index := range indices {
		if !isBitSet(bitset, index) {
			return false
		}
	}
	return true
}

// recordUnappliedSlashingLocked also records the swapped order when it is slashable too, as for a double vote: a
// surround vote is directional.
func (f *ForkChoiceStore) recordUnappliedSlashingLocked(slashing *cltypes.AttesterSlashing, blockSlot uint64) {
	if f.unappliedSlashings == nil {
		f.unappliedSlashings = make(map[[sha256.Size]byte]uint64)
	}
	slashings := []*cltypes.AttesterSlashing{slashing}
	if cltypes.IsSlashableAttestationData(slashing.Attestation_2.Data, slashing.Attestation_1.Data) {
		slashings = append(slashings, &cltypes.AttesterSlashing{Attestation_1: slashing.Attestation_2, Attestation_2: slashing.Attestation_1})
	}
	for _, s := range slashings {
		if encoded, err := s.EncodeSSZ(nil); err == nil {
			f.unappliedSlashings[sha256.Sum256(encoded)] = blockSlot
		}
	}
}

func (f *ForkChoiceStore) isUnappliedSlashingLocked(slashing *cltypes.AttesterSlashing) bool {
	if len(f.unappliedSlashings) == 0 {
		return false
	}
	encoded, err := slashing.EncodeSSZ(nil)
	_, ok := f.unappliedSlashings[sha256.Sum256(encoded)]
	return err == nil && ok
}

type knownSlashing struct{ seen, equivocating, unapplied bool }

func (f *ForkChoiceStore) knownSlashingLocked(slashing *cltypes.AttesterSlashing, intersection []uint64) knownSlashing {
	return knownSlashing{
		seen:         f.allAttesterSlashingIndicesSeen(intersection),
		equivocating: allBitsSet(f.equivocatingIndicies, intersection),
		unapplied:    f.isUnappliedSlashingLocked(slashing),
	}
}

// verdict returns the gossip verdict on the slashing on head state s that needs no signature check, or nil. The key of
// a slashed validator can sign any number of slashings that add nothing. Unlike the seen set, the other two conditions
// end when a reorg makes a validator slashable again.
func (k knownSlashing) verdict(s *state.CachingBeaconState, slashing *cltypes.AttesterSlashing, intersection []uint64) error {
	switch {
	case k.seen, k.unapplied && !canSlash(s, slashing, intersection):
		return ErrIgnore
	case k.equivocating && allSlashed(s, intersection):
		return errAttesterSlashingNotSlashable
	}
	return nil
}

func allSlashed(s *state.CachingBeaconState, indices []uint64) bool {
	if s == nil {
		return false
	}
	for _, index := range indices {
		v, err := s.ValidatorForValidatorIndex(int(index))
		if err != nil || !v.Slashed() {
			return false
		}
	}
	return true
}

// canSlash reports whether s knows every signer of the slashing and can slash a validator of its intersection.
func canSlash(s *state.CachingBeaconState, slashing *cltypes.AttesterSlashing, intersection []uint64) bool {
	return HasAttesterSlashingSigners(s, slashing) && slices.ContainsFunc(intersection, func(index uint64) bool {
		v, err := s.ValidatorForValidatorIndex(int(index))
		return err == nil && v.IsSlashable(state.Epoch(s))
	})
}

// HasAttesterSlashingSigners reports whether the registry of s has every signer of the slashing.
func HasAttesterSlashingSigners(s *state.CachingBeaconState, slashing *cltypes.AttesterSlashing) bool {
	for _, att := range [2]*cltypes.IndexedAttestation{slashing.Attestation_1, slashing.Attestation_2} {
		for i := range att.AttestingIndices.Length() {
			if att.AttestingIndices.Get(i) >= uint64(s.ValidatorLength()) {
				return false
			}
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

func getIndexedAttestationPublicKeys(b *state.CachingBeaconState, att *cltypes.IndexedAttestation, indicesVersion clparams.StateVersion) ([]common.Bytes48, error) {
	inds := att.AttestingIndices
	if err := state.ValidateIndexedAttestationIndices(b.BeaconConfig(), indicesVersion, inds); err != nil {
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
