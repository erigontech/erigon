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
	"github.com/erigontech/erigon/cl/monitor"
	"github.com/erigontech/erigon/cl/phase1/core/state"
)

func ProcessSlashings(s abstract.BeaconState) error {
	return processSlashings(s, epochCandidates(s))
}

func processSlashings(s abstract.BeaconState, candidates validatorBitmap) error {
	defer monitor.ObserveElaspedTime(monitor.ProcessSlashingsTime).End()
	if s.Version().AfterOrEqual(clparams.ElectraVersion) {
		// Switch to Electra slashing
		return processSlashingsElectra(s, candidates)
	}

	epoch := state.Epoch(s)
	// Get the total active balance
	totalBalance := s.GetTotalActiveBalance()
	// Calculate the total slashing amount
	// by summing all slashings and multiplying by the provided multiplier
	// Adjust the total slashing amount to be no greater than the total active balance
	slashing := min(totalBalance, state.GetTotalSlashingAmount(s)*s.BeaconConfig().GetProportionalSlashingMultiplier(s.Version()))
	beaconConfig := s.BeaconConfig()
	// Apply penalties to validators who have been slashed and reached the withdrawable epoch
	for i, validator := range candidates.all(s) {
		if !validator.Slashed() || epoch+beaconConfig.EpochsPerSlashingsVector/2 != validator.WithdrawableEpoch() {
			continue
		}
		// Get the effective balance increment
		increment := beaconConfig.EffectiveBalanceIncrement
		// Calculate the penalty numerator by multiplying the validator's effective balance by the total slashing amount
		penaltyNumerator := validator.EffectiveBalance() / increment * slashing
		// Calculate the penalty by dividing the penalty numerator by the total balance and multiplying by the increment
		penalty := penaltyNumerator / totalBalance * increment
		// Decrease the validator's balance by the calculated penalty
		if err := state.DecreaseBalance(s, uint64(i), penalty); err != nil {
			return err
		}
	}
	return nil
}

func processSlashingsElectra(s abstract.BeaconState, candidates validatorBitmap) error {
	// see: https://github.com/ethereum/consensus-specs/blob/dev/specs/electra/beacon-chain.md#modified-process_slashings
	epoch := state.Epoch(s)
	totalBalance := s.GetTotalActiveBalance()
	adjustTotalSlashingBalance := min(
		state.GetTotalSlashingAmount(s)*s.BeaconConfig().GetProportionalSlashingMultiplier(s.Version()),
		totalBalance,
	)
	cfg := s.BeaconConfig()
	increment := cfg.EffectiveBalanceIncrement
	penaltyPerEffectiveBalanceIncr := adjustTotalSlashingBalance / (totalBalance / increment)
	for i, v := range candidates.all(s) {
		if !v.Slashed() || epoch+cfg.EpochsPerSlashingsVector/2 != v.WithdrawableEpoch() {
			continue
		}
		effectiveBalanceIncrements := v.EffectiveBalance() / increment
		penalty := penaltyPerEffectiveBalanceIncr * effectiveBalanceIncrements
		if err := state.DecreaseBalance(s, uint64(i), penalty); err != nil {
			return err
		}
	}
	return nil
}
