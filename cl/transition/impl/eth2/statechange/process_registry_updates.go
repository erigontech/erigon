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

package statechange

import (
	"cmp"
	"iter"
	"math/bits"
	"runtime"
	"slices"
	"sync"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/monitor"

	"github.com/erigontech/erigon/cl/phase1/core/state"

	"github.com/erigontech/erigon/cl/clparams"
)

// computeActivationExitEpoch is Implementation of compute_activation_exit_epoch. Defined in https://github.com/ethereum/consensus-specs/blob/dev/specs/phase0/beacon-chain.md#compute_activation_exit_epoch.
func computeActivationExitEpoch(beaconConfig *clparams.BeaconChainConfig, epoch uint64) uint64 {
	return epoch + 1 + beaconConfig.MaxSeedLookahead
}

type minimizeQueuedValidator struct {
	validatorIndex             uint64
	activationEligibilityEpoch uint64
}

// ProcessRegistryUpdates updates every epoch the activation status of validators. Specs at: https://github.com/ethereum/consensus-specs/blob/dev/specs/phase0/beacon-chain.md#registry-updates.
func ProcessRegistryUpdates(s abstract.BeaconState) error {
	defer monitor.ObserveElaspedTime(monitor.ProcessRegistryUpdatesTime).End()
	return processRegistryUpdates(s, nil)
}

func processEpochRegistryUpdates(s abstract.BeaconState) (validatorBitmap, error) {
	defer monitor.ObserveElaspedTime(monitor.ProcessRegistryUpdatesTime).End()
	candidates := epochCandidates(s)
	return candidates, processRegistryUpdates(s, candidates)
}

type validatorBitmap []uint64

func (words validatorBitmap) all(s abstract.BeaconState) iter.Seq2[int, solid.ValidatorView] {
	validators := s.ValidatorSet()
	if words == nil {
		return validators.All(0, validators.Length())
	}
	return func(yield func(int, solid.ValidatorView) bool) {
		for k, word := range words {
			for ; word != 0; word &= word - 1 {
				i := 64*k + bits.TrailingZeros64(word)
				if !yield(i, validators.Get(i)) {
					return
				}
			}
		}
	}
}

func epochCandidates(s abstract.BeaconState) validatorBitmap {
	b, ok := s.(*state.CachingBeaconState)
	if !ok || b.HasRegistryHooks() || b.ValidatorLength() < 32_768 {
		return nil
	}
	cfg := b.BeaconConfig()
	epoch := state.Epoch(b)
	return scanValidators(b.ValidatorSet(), func(_ int, v solid.ValidatorView) bool {
		return v.ActivationEligibilityEpoch() == cfg.FarFutureEpoch || v.ActivationEpoch() == cfg.FarFutureEpoch ||
			(v.EffectiveBalance() <= cfg.EjectionBalance && v.Active(epoch)) ||
			(v.Slashed() && v.WithdrawableEpoch() == epoch+cfg.EpochsPerSlashingsVector/2)
	})
}

func scanValidators(validators *solid.ValidatorSet, match func(int, solid.ValidatorView) bool) validatorBitmap {
	n := validators.Length()
	words := make(validatorBitmap, (n+63)/64)
	workers := min(runtime.GOMAXPROCS(0), len(words))
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			from := int(uint64(w)*uint64(len(words))/uint64(workers)) * 64
			to := min(int(uint64(w+1)*uint64(len(words))/uint64(workers))*64, n)
			for i, v := range validators.All(from, to) {
				if match(i, v) {
					words[i/64] |= 1 << uint(i%64)
				}
			}
		})
	}
	wg.Wait()
	return words
}

func processRegistryUpdates(s abstract.BeaconState, candidates validatorBitmap) error {
	beaconConfig := s.BeaconConfig()
	currentEpoch := state.Epoch(s)
	finalizedEpoch := s.FinalizedCheckpoint().Epoch
	// start also initializing the activation queue.
	activationQueue := make([]minimizeQueuedValidator, 0)
	// Process activation eligibility and ejections.
	for i, validator := range candidates.all(s) {
		if validator.ActivationEligibilityEpoch() == beaconConfig.FarFutureEpoch && state.IsValidatorEligibleForActivationQueue(s, validator) {
			if err := s.SetActivationEligibilityEpochForValidatorAtIndex(i, currentEpoch+1); err != nil {
				return err
			}
		}
		if validator.EffectiveBalance() <= beaconConfig.EjectionBalance && validator.Active(currentEpoch) {
			if err := s.InitiateValidatorExit(uint64(i)); err != nil {
				return err
			}
		}
		// Insert in the activation queue in case.
		activationEligibilityEpoch := validator.ActivationEligibilityEpoch()
		if activationEligibilityEpoch <= finalizedEpoch &&
			validator.ActivationEpoch() == beaconConfig.FarFutureEpoch {
			activationQueue = append(activationQueue, minimizeQueuedValidator{
				validatorIndex:             uint64(i),
				activationEligibilityEpoch: activationEligibilityEpoch,
			})
		}
	}

	if s.Version() <= clparams.DenebVersion {
		// order the queue accordingly.
		slices.SortFunc(activationQueue, func(a, b minimizeQueuedValidator) int {
			if a.activationEligibilityEpoch != b.activationEligibilityEpoch {
				return cmp.Compare(a.activationEligibilityEpoch, b.activationEligibilityEpoch)
			}
			return cmp.Compare(a.validatorIndex, b.validatorIndex)
		})
		activationQueueLength := s.GetValidatorActivationChurnLimit()
		if len(activationQueue) > int(activationQueueLength) {
			activationQueue = activationQueue[:activationQueueLength]
		}
	}

	// Only process up to epoch limit.
	for _, entry := range activationQueue {
		if err := s.SetActivationEpochForValidatorAtIndex(int(entry.validatorIndex), computeActivationExitEpoch(beaconConfig, currentEpoch)); err != nil {
			return err
		}
	}
	return nil
}
