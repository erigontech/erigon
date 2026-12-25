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
	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/monitor"
	"github.com/erigontech/erigon/cl/phase1/core/state"
)

func GetUnslashedIndiciesSet(cfg *clparams.BeaconChainConfig, previousEpoch uint64, validatorSet *solid.ValidatorSet, previousEpochParticipation *solid.ParticipationBitList) [][]bool {
	weights := cfg.ParticipationWeights()
	flagsUnslashedIndiciesSet := make([][]bool, len(weights))
	for i := range weights {
		flagsUnslashedIndiciesSet[i] = make([]bool, validatorSet.Length())
	}

	for validatorIndex, validator := range validatorSet.All(0, validatorSet.Length()) {
		if !validator.Active(previousEpoch) || validator.Slashed() {
			continue
		}
		participation := cltypes.ParticipationFlags(previousEpochParticipation.Get(validatorIndex))
		for i := range weights {
			flagsUnslashedIndiciesSet[i][validatorIndex] = participation.HasFlag(i)
		}
	}

	return flagsUnslashedIndiciesSet
}

func GetUnslashedIndiciesSetForIndices(cfg *clparams.BeaconChainConfig, activeIndices []uint32, validatorSet *solid.ValidatorSet, previousEpochParticipation *solid.ParticipationBitList) [][]bool {
	weights := cfg.ParticipationWeights()
	flagsUnslashedIndiciesSet := make([][]bool, len(weights))
	for i := range weights {
		flagsUnslashedIndiciesSet[i] = make([]bool, validatorSet.Length())
	}

	for _, idx := range activeIndices {
		validatorIndex := int(idx)
		if validatorIndex < 0 || validatorIndex >= validatorSet.Length() {
			continue
		}
		if validatorSet.Get(validatorIndex).Slashed() {
			continue
		}
		participation := cltypes.ParticipationFlags(previousEpochParticipation.Get(validatorIndex))
		for i := range weights {
			flagsUnslashedIndiciesSet[i][validatorIndex] = participation.HasFlag(i)
		}
	}

	return flagsUnslashedIndiciesSet
}

func GetUnslashedIndiciesSetForState(s abstract.BeaconState) [][]bool {
	prevEpoch := state.PreviousEpoch(s)
	if s.Version() >= clparams.IzarVersion {
		return GetUnslashedIndiciesSetForIndices(s.BeaconConfig(), s.GetActiveValidatorsIndices(prevEpoch), s.ValidatorSet(), s.PreviousEpochParticipation())
	}
	return GetUnslashedIndiciesSet(s.BeaconConfig(), prevEpoch, s.ValidatorSet(), s.PreviousEpochParticipation())
}

// ProcessEpoch process epoch transition.
func ProcessEpoch(s abstract.BeaconState) error {
	defer monitor.ObserveElaspedTime(monitor.EpochProcessingTime).End()
	eligibleValidators := state.EligibleValidatorsIndicies(s)
	var unslashedIndiciesSet [][]bool
	if s.Version() >= clparams.AltairVersion {
		unslashedIndiciesSet = GetUnslashedIndiciesSetForState(s)
	}
	if err := ProcessJustificationBitsAndFinality(s, unslashedIndiciesSet); err != nil {
		return err
	}

	if s.Version() >= clparams.AltairVersion {
		if err := ProcessInactivityScores(s, eligibleValidators, unslashedIndiciesSet); err != nil {
			return err
		}
	}

	if err := ProcessRewardsAndPenalties(s, eligibleValidators, unslashedIndiciesSet); err != nil {
		return err
	}

	if err := ProcessRegistryUpdates(s); err != nil {
		return err
	}

	if err := ProcessSlashings(s); err != nil {
		return err
	}

	if !s.Version().IsHezeLineage() {
		ProcessEth1DataReset(s)
	}
	if s.Version() >= clparams.ElectraVersion {
		if err := ProcessPendingDeposits(s); err != nil {
			return err
		}
		if err := ProcessPendingConsolidations(s); err != nil {
			return err
		}
	}

	if s.Version() >= clparams.GloasVersion {
		ProcessBuilderPendingPayments(s)
	}

	if err := ProcessEffectiveBalanceUpdates(s); err != nil {
		return err
	}

	if err := ProcessSlashingsReset(s); err != nil {
		return err
	}
	if err := ProcessRandaoMixesReset(s); err != nil {
		return err
	}

	if err := ProcessHistoricalRootsUpdate(s); err != nil {
		return err
	}

	if s.Version() == clparams.Phase0Version {
		if err := ProcessParticipationRecordUpdates(s); err != nil {
			return err
		}
	}

	if s.Version() >= clparams.AltairVersion {
		if err := ProcessParticipationFlagUpdates(s); err != nil {
			return err
		}
	}
	if s.Version().HasSyncCommittee() {
		if err := ProcessSyncCommitteeUpdate(s); err != nil {
			return err
		}
	}

	if s.Version() >= clparams.FuluVersion {
		if err := ProcessProposerLookahead(s); err != nil {
			return err
		}
	}

	if s.Version() >= clparams.IzarVersion {
		if err := ProcessAttestingSetUpdate(s); err != nil {
			return err
		}
	}

	if s.Version() >= clparams.GloasVersion {
		if err := ProcessPtcWindow(s); err != nil {
			return err
		}
	}

	return nil
}
