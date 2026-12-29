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
	"github.com/erigontech/erigon/cl/utils/bls"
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

// RejectsAttesterSlashings reports whether EIP-8560 is enforced at slot. A block passes its own slot, a slashing
// outside a block passes the store slot.
func (f *ForkChoiceStore) RejectsAttesterSlashings(slot uint64) bool {
	return !f.acceptAttesterSlashings && f.beaconCfg.AttesterSlashingsDisabled(slot)
}

func HasAttesterSlashings(block *cltypes.BeaconBlock) bool {
	return block.Body.AttesterSlashings != nil && block.Body.AttesterSlashings.Len() > 0
}

func (f *ForkChoiceStore) OnAttesterSlashing(attesterSlashing *cltypes.AttesterSlashing, test bool) error {
	err := f.onAttesterSlashing(attesterSlashing, test, false)
	if errors.Is(err, ErrIgnore) && f.RejectsAttesterSlashings(f.Slot()) {
		return ErrAttesterSlashingsDisabled
	}
	return err
}

func (f *ForkChoiceStore) OnAttesterSlashingFromAPI(slashing *cltypes.AttesterSlashing) error {
	return f.onAttesterSlashing(slashing, false, true)
}

func (f *ForkChoiceStore) onAttesterSlashing(attesterSlashing *cltypes.AttesterSlashing, test, validateKnown bool) error {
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
	f.mu.Lock()
	defer f.drainQueuedWork()
	defer f.mu.Unlock()

	if f.syncedDataManager.Syncing() {
		if !validateKnown && f.isUnappliedSlashingLocked(attesterSlashing) {
			return ErrIgnore
		}
		s, err := f.getStateLocked(f.justifiedCheckpoint.Load().(solid.Checkpoint).Root)
		if err != nil {
			log.Debug("[OnAttesterSlashing] failed to load the justified state", "err", err)
		}
		return f.onProcessAttesterSlashing(attesterSlashing, s, test, validateKnown)
	}

	return f.syncedDataManager.ViewHeadState(func(s *state.CachingBeaconState) error {
		return f.onProcessAttesterSlashing(attesterSlashing, s, test, validateKnown)
	})
}

func (f *ForkChoiceStore) onProcessAttesterSlashing(attesterSlashing *cltypes.AttesterSlashing, s *state.CachingBeaconState, test, validateKnown bool) error {
	// Check if this attestation is even slashable.
	intersection, err := attesterSlashingIntersection(attesterSlashing)
	if err != nil {
		return err
	}
	if !validateKnown {
		switch {
		case f.allAttesterSlashingIndicesSeen(intersection), f.isUnappliedSlashingLocked(attesterSlashing) && !canSlash(s, attesterSlashing, intersection):
			return ErrIgnore
		case allBitsSet(f.equivocatingIndicies, intersection) && allSlashed(s, intersection):
			return errAttesterSlashingNotSlashable
		}
	}
	if err := verifyAttesterSlashing(s, attesterSlashing, clparams.Phase0Version, test); err != nil {
		return err
	}
	// The store can reach the EIP-8560 epoch after the caller checked its slot.
	if f.RejectsAttesterSlashings(f.Slot()) {
		return ErrAttesterSlashingsDisabled
	}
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
	if f.allAttesterSlashingIndicesSeen(intersection) {
		return ErrIgnore
	}
	f.markAttesterSlashingIndicesSeen(intersection)
	f.operationsPool.AttesterSlashingsPool.Insert(pool.ComputeKeyForAttesterSlashing(attesterSlashing), attesterSlashing)
	f.queueEmit(func() { f.emitters.Operation().SendAttesterSlashing(attesterSlashing) })
	return nil
}

func verifyAttesterSlashing(s *state.CachingBeaconState, slashing *cltypes.AttesterSlashing, blockVersion clparams.StateVersion, test bool) error {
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
	attestations := [2]*cltypes.IndexedAttestation{attestation1, attestation2}
	var keys [2][][]byte
	var domains [2][]byte
	var err error
	for i, att := range attestations {
		keys[i], err = getIndexedAttestationPublicKeys(s, att, max(s.Version(), blockVersion))
		if err != nil {
			return err
		}
	}
	for i, att := range attestations {
		domains[i], err = s.GetDomain(s.BeaconConfig().DomainBeaconAttester, att.Data.Target.Epoch)
		if err != nil {
			return fmt.Errorf("unable to get the domain: %w", err)
		}
	}
	if test {
		return nil
	}
	for i, att := range attestations {
		root, err := fork.ComputeSigningRoot(att.Data, domains[i])
		if err != nil {
			return fmt.Errorf("unable to get signing root: %w", err)
		}
		valid, err := bls.VerifyAggregate(att.Signature[:], root[:], keys[i])
		if err != nil {
			return fmt.Errorf("error while validating signature: %w", err)
		}
		if !valid {
			return errors.New("invalid aggregate signature")
		}
	}
	return nil
}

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
	if err := verifyAttesterSlashing(justified, attesterSlashing, blockVersion, false); err != nil {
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
		if index/8 >= uint64(len(bitset)) || !readFromBitset(bitset, int(index)) {
			return false
		}
	}
	return true
}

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
			key := sha256.Sum256(encoded)
			f.unappliedSlashings[key] = max(f.unappliedSlashings[key], blockSlot)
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

func canSlash(s *state.CachingBeaconState, slashing *cltypes.AttesterSlashing, intersection []uint64) bool {
	return HasAttesterSlashingSigners(s, slashing) && slices.ContainsFunc(intersection, func(index uint64) bool {
		v, err := s.ValidatorForValidatorIndex(int(index))
		return err == nil && v.IsSlashable(state.Epoch(s))
	})
}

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

func getIndexedAttestationPublicKeys(b *state.CachingBeaconState, att *cltypes.IndexedAttestation, version clparams.StateVersion) ([][]byte, error) {
	inds := att.AttestingIndices
	if err := state.ValidateIndexedAttestationIndices(b.BeaconConfig(), version, inds); err != nil {
		return nil, err
	}
	pks := make([][]byte, 0, inds.Length())
	if err := solid.RangeErr[uint64](inds, func(_ int, v uint64, _ int) error {
		val, err := b.ValidatorForValidatorIndex(int(v))
		if err != nil {
			return err
		}
		pk := val.PublicKey()
		pks = append(pks, pk[:])
		return nil
	}); err != nil {
		return nil, err
	}
	return pks, nil
}
