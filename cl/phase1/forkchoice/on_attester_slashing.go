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

	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common/log/v3"

	"github.com/erigontech/erigon/cl/cltypes"
)

var ErrAttesterSlashingsDisabled = errors.New("attester slashings are disabled by EIP-8560")

var ErrAttesterSlashingEmptyIntersection = errors.New("attester slashing has an empty attesting indices intersection")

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
	// The pool API publishes a known slashing, so it must not get ErrIgnore if the store reached the EIP-8560 epoch
	// during the call.
	if errors.Is(err, ErrIgnore) && f.RejectsAttesterSlashings(f.Slot()) {
		return ErrAttesterSlashingsDisabled
	}
	return err
}

// OnBlockAttesterSlashing processes a slashing of an imported block, whatever the store slot is.
func (f *ForkChoiceStore) OnBlockAttesterSlashing(attesterSlashing *cltypes.AttesterSlashing) error {
	return f.onAttesterSlashing(attesterSlashing, false, true)
}

func (f *ForkChoiceStore) onAttesterSlashing(attesterSlashing *cltypes.AttesterSlashing, test, fromBlock bool) error {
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
	f.mu.Lock()
	defer f.drainQueuedWork()
	defer f.mu.Unlock()

	if f.syncedDataManager.Syncing() {
		s, err := f.getStateLocked(f.justifiedCheckpoint.Load().(solid.Checkpoint).Root)
		if err != nil {
			log.Debug("[OnAttesterSlashing] failed to load the justified state", "err", err)
		}
		return f.onProcessAttesterSlashing(attesterSlashing, s, test, fromBlock)
	}

	return f.syncedDataManager.ViewHeadState(func(s *state.CachingBeaconState) error {
		return f.onProcessAttesterSlashing(attesterSlashing, s, test, fromBlock)
	})
}

func (f *ForkChoiceStore) onProcessAttesterSlashing(attesterSlashing *cltypes.AttesterSlashing, s *state.CachingBeaconState, test, fromBlock bool) error {
	// Check if this attestation is even slashable.
	attestation1 := attesterSlashing.Attestation_1
	attestation2 := attesterSlashing.Attestation_2
	intersection, err := attesterSlashingIntersection(attesterSlashing)
	if err != nil {
		return err
	}
	if f.allAttesterSlashingIndicesSeen(intersection) {
		return ErrIgnore
	}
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
	attestation1PublicKeys, err := getIndexedAttestationPublicKeys(s, attestation1)
	if err != nil {
		return err
	}
	attestation2PublicKeys, err := getIndexedAttestationPublicKeys(s, attestation2)
	if err != nil {
		return err
	}
	domain1, err := s.GetDomain(s.BeaconConfig().DomainBeaconAttester, attestation1.Data.Target.Epoch)
	if err != nil {
		return fmt.Errorf("unable to get the domain: %w", err)
	}
	domain2, err := s.GetDomain(s.BeaconConfig().DomainBeaconAttester, attestation2.Data.Target.Epoch)
	if err != nil {
		return fmt.Errorf("unable to get the domain: %w", err)
	}

	if !test {
		// Verify validity of slashings (1)
		signingRoot, err := fork.ComputeSigningRoot(attestation1.Data, domain1)
		if err != nil {
			return fmt.Errorf("unable to get signing root: %w", err)
		}

		valid, err := bls.VerifyAggregate(attestation1.Signature[:], signingRoot[:], attestation1PublicKeys)
		if err != nil {
			return fmt.Errorf("error while validating signature: %w", err)
		}
		if !valid {
			return errors.New("invalid aggregate signature")
		}
		// Verify validity of slashings (2)
		signingRoot, err = fork.ComputeSigningRoot(attestation2.Data, domain2)
		if err != nil {
			return fmt.Errorf("unable to get signing root: %w", err)
		}

		valid, err = bls.VerifyAggregate(attestation2.Signature[:], signingRoot[:], attestation2PublicKeys)
		if err != nil {
			return fmt.Errorf("error while validating signature: %w", err)
		}
		if !valid {
			return errors.New("invalid aggregate signature")
		}
	}

	// The store can reach the EIP-8560 epoch after the caller checked its slot.
	if !fromBlock && f.RejectsAttesterSlashings(f.Slot()) {
		return ErrAttesterSlashingsDisabled
	}
	var anySlashed bool
	for _, index := range intersection {
		f.setUnequivocating(index)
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
		return errors.New("no slashable validators in intersection")
	}
	f.operationsPool.AttesterSlashingsPool.Insert(pool.ComputeKeyForAttesterSlashing(attesterSlashing), attesterSlashing)
	f.queueEmit(func() { f.emitters.Operation().SendAttesterSlashing(attesterSlashing) })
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
		if !f.isUnequivocating(index) {
			return false
		}
	}
	return true
}

func getIndexedAttestationPublicKeys(b *state.CachingBeaconState, att *cltypes.IndexedAttestation) ([][]byte, error) {
	inds := att.AttestingIndices
	if err := state.ValidateIndexedAttestationIndices(b.BeaconConfig(), b.Version(), inds); err != nil {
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
