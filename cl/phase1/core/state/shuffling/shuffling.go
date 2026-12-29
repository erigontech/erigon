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

package shuffling

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/common/crypto"
)

// ErrNoValidatorsToSelect is wrapped by every error reporting a validator selection
// (proposer, sync committee, PTC) with no validator to pick from, so callers can check one name.
var ErrNoValidatorsToSelect = errors.New("no validators to select")

// ErrEmptyProposerIndices is returned when a proposer is computed from an empty index list.
var ErrEmptyProposerIndices = fmt.Errorf("ComputeProposerIndex: indices must not be empty: %w", ErrNoValidatorsToSelect)

func ComputeProposerIndex[T uint32 | uint64](b *raw.BeaconState, indices []T, seed [32]byte) (uint64, error) {
	if len(indices) == 0 {
		return 0, ErrEmptyProposerIndices
	}
	if b.Version() >= clparams.ElectraVersion {
		return computeProposerIndexElectra(b, indices, seed)
	}

	// before electra case
	maxRandomByte := uint64(1<<8 - 1)
	i := uint64(0)
	total := uint64(len(indices))
	input := make([]byte, 40)
	preInputs := ComputeShuffledIndexPreInputs(b.BeaconConfig(), seed)
	for {
		shuffled, err := ComputeShuffledIndex(b.BeaconConfig(), i%total, total, seed, preInputs, crypto.Sha256)
		if err != nil {
			return 0, err
		}
		candidateIndex := uint64(indices[shuffled])
		if candidateIndex >= uint64(b.ValidatorLength()) {
			return 0, fmt.Errorf("candidate index out of range: %d for validator set of length: %d", candidateIndex, b.ValidatorLength())
		}
		copy(input, seed[:])
		binary.LittleEndian.PutUint64(input[32:], i/32)
		randomByte := uint64(crypto.Sha256(input)[i%32])
		validator, err := b.ValidatorForValidatorIndex(int(candidateIndex))
		if err != nil {
			return 0, err
		}
		if validator.EffectiveBalance()*maxRandomByte >= b.BeaconConfig().MaxEffectiveBalanceForVersion(b.Version())*randomByte {
			return candidateIndex, nil
		}
		i += 1
	}
}

func computeProposerIndexElectra[T uint32 | uint64](b *raw.BeaconState, indices []T, seed [32]byte) (uint64, error) {
	maxRandomValue := uint64(1<<16 - 1)
	maxEffBal := b.BeaconConfig().MaxEffectiveBalanceForVersion(b.Version())
	i := uint64(0)
	total := uint64(len(indices))

	var buf [40]byte
	copy(buf[:32], seed[:])

	var cachedHash [32]byte
	cachedGroup := ^uint64(0)

	preInputs := ComputeShuffledIndexPreInputs(b.BeaconConfig(), seed)
	for {
		shuffled, err := ComputeShuffledIndex(b.BeaconConfig(), i%total, total, seed, preInputs, crypto.Sha256)
		if err != nil {
			return 0, err
		}
		candidateIndex := uint64(indices[shuffled])
		// [Modified in Electra]
		// random_bytes = hash(seed + uint_to_bytes(i // 16))
		// offset = i % 16 * 2
		// random_value = bytes_to_uint64(random_bytes[offset:offset + 2])
		group := i / 16
		if group != cachedGroup {
			binary.LittleEndian.PutUint64(buf[32:], group)
			cachedHash = crypto.Sha256(buf[:])
			cachedGroup = group
		}
		offset := (i % 16) * 2
		randomValue := binary.LittleEndian.Uint16(cachedHash[offset : offset+2])

		validator, err := b.ValidatorForValidatorIndex(int(candidateIndex))
		if err != nil {
			return 0, err
		}
		if validator.EffectiveBalance()*maxRandomValue >= maxEffBal*uint64(randomValue) {
			return candidateIndex, nil
		}
		i += 1
	}
}

var ErrNoUnslashedProposers = fmt.Errorf("ComputeProposerIndices: no unslashed validators: %w", ErrNoValidatorsToSelect)

func ComputeProposerIndices[T uint32 | uint64](b *raw.BeaconState, epoch uint64, seed [32]byte, indices []T) ([]uint64, error) {
	startSlot := epoch * b.BeaconConfig().SlotsPerEpoch
	proposerIndices := make([]uint64, b.BeaconConfig().SlotsPerEpoch)

	clVersion := b.Version()
	if clVersion >= clparams.GloasVersion {
		var err error
		indices, err = filterSlashedValidators(b, indices)
		if err != nil {
			return nil, err
		}
		if len(indices) == 0 {
			return nil, ErrNoUnslashedProposers
		}
	}
	// Generate seed for each slot
	var wg sync.WaitGroup
	errs := make([]error, len(proposerIndices))
	for i := range proposerIndices {
		wg.Go(func() {
			var input [40]byte
			copy(input[:], seed[:])
			// Hash seed + slot to get per-slot seed
			binary.LittleEndian.PutUint64(input[32:], startSlot+uint64(i))
			slotSeed := crypto.Sha256(input[:])
			if clVersion >= clparams.GloasVersion {
				selected, err := ComputeBalanceWeightedSelection(b, indices, slotSeed, 1, true)
				errs[i] = err
				if err == nil {
					proposerIndices[i] = selected[0]
				}
			} else {
				// Compute proposer index for this slot
				proposerIndices[i], errs[i] = ComputeProposerIndex(b, indices, slotSeed)
			}
		})
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}

	return proposerIndices, nil
}

func ComputeUnslashedBalanceWeightedSelection[T uint32 | uint64](
	s *raw.BeaconState,
	indices []T,
	seed [32]byte,
	size uint64,
	shuffleIndices bool,
) ([]uint64, error) {
	indices, err := filterSlashedValidators(s, indices)
	if err != nil {
		return nil, err
	}
	if len(indices) == 0 {
		return nil, fmt.Errorf("ComputeUnslashedBalanceWeightedSelection: no unslashed validators: %w", ErrNoValidatorsToSelect)
	}
	return ComputeBalanceWeightedSelection(s, indices, seed, size, shuffleIndices)
}

func ComputeUnslashedBalanceWeightedProposerIndex[T uint32 | uint64](s *raw.BeaconState, indices []T, seed [32]byte) (uint64, error) {
	selected, err := ComputeUnslashedBalanceWeightedSelection(s, indices, seed, 1, true)
	if err != nil {
		return 0, err
	}
	return selected[0], nil
}

// ComputeBalanceWeightedSelection returns `size` validator indices sampled by effective balance,
// using `indices` as candidates. If `shuffleIndices` is true, candidate indices are sampled
// from `indices` by shuffling; otherwise `indices` is traversed in order.
func ComputeBalanceWeightedSelection[T uint32 | uint64](
	s *raw.BeaconState,
	indices []T,
	seed [32]byte,
	size uint64,
	shuffleIndices bool,
) ([]uint64, error) {
	total := uint64(len(indices))
	if total == 0 {
		return nil, fmt.Errorf("ComputeBalanceWeightedSelection: indices must not be empty: %w", ErrNoValidatorsToSelect)
	}

	var preInputs [][32]byte
	if shuffleIndices {
		preInputs = ComputeShuffledIndexPreInputs(s.BeaconConfig(), seed)
	}

	maxRandomValue := uint64(1<<16 - 1)
	maxEffectiveBalance := s.BeaconConfig().MaxEffectiveBalanceElectra

	// Stack-allocate the hash input buffer: 32-byte seed + 8-byte counter.
	var buf [40]byte
	copy(buf[:32], seed[:])

	// Cache the SHA256 output per i/16 group (one hash covers 16 iterations).
	var cachedHash [32]byte
	cachedGroup := ^uint64(0) // impossible initial value to force first computation

	selected := make([]uint64, 0, size)
	i := uint64(0)
	for uint64(len(selected)) < size {
		nextIndex := i % total
		if shuffleIndices {
			var err error
			nextIndex, err = ComputeShuffledIndex(
				s.BeaconConfig(), nextIndex, total, seed, preInputs, crypto.Sha256,
			)
			if err != nil {
				return nil, fmt.Errorf("ComputeBalanceWeightedSelection: %w", err)
			}
		}
		candidateIndex := uint64(indices[nextIndex])

		// Inline balance-weighted acceptance with cached hashing.
		// Spec: random_byte = hash(seed + uint_to_bytes(i // 16))[2*(i%16) : 2*(i%16)+2]
		group := i / 16
		if group != cachedGroup {
			binary.LittleEndian.PutUint64(buf[32:], group)
			cachedHash = crypto.Sha256(buf[:])
			cachedGroup = group
		}
		offset := (i % 16) * 2
		randomValue := uint64(binary.LittleEndian.Uint16(cachedHash[offset : offset+2]))

		validator, err := s.ValidatorForValidatorIndex(int(candidateIndex))
		if err != nil {
			return nil, fmt.Errorf("ComputeBalanceWeightedSelection: unable to get validator %d: %w", candidateIndex, err)
		}
		if validator.EffectiveBalance()*maxRandomValue >= maxEffectiveBalance*randomValue {
			selected = append(selected, candidateIndex)
		}
		i++
	}
	return selected, nil
}

func filterSlashedValidators[T uint32 | uint64](s *raw.BeaconState, indices []T) ([]T, error) {
	filtered := make([]T, 0, len(indices))
	for _, index := range indices {
		validator, err := s.ValidatorForValidatorIndex(int(index))
		if err != nil {
			return nil, fmt.Errorf("filterSlashedValidators: unable to get validator %d: %w", index, err)
		}
		if !validator.Slashed() {
			filtered = append(filtered, index)
		}
	}
	return filtered, nil
}
