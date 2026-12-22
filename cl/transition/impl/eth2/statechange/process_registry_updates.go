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
	"slices"

	"github.com/erigontech/erigon/cl/abstract"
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
	beaconConfig := s.BeaconConfig()
	currentEpoch := state.Epoch(s)
	finalizedEpoch := s.FinalizedCheckpoint().Epoch
	// start also initializing the activation queue.
	activationQueue := make([]minimizeQueuedValidator, 0)
	// Process activation eligibility and ejections.
	for i, validator := range s.ValidatorSet().All(0, s.ValidatorSet().Length()) {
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
