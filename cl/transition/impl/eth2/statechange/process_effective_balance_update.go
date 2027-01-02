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
	"runtime"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/monitor"
	"github.com/erigontech/erigon/cl/phase1/core/state"
)

// ProcessEffectiveBalanceUpdates updates the effective balance of validators. Specs at: https://github.com/ethereum/consensus-specs/blob/dev/specs/phase0/beacon-chain.md#effective-balances-updates
func ProcessEffectiveBalanceUpdates(s abstract.BeaconState) error {
	defer monitor.ObserveElaspedTime(monitor.ProcessEffectiveBalanceUpdatesTime).End()
	beaconConfig := s.BeaconConfig()
	// Define non-changing constants to avoid recomputation.
	histeresisIncrement := beaconConfig.EffectiveBalanceIncrement / beaconConfig.HysteresisQuotient
	downwardThreshold := histeresisIncrement * beaconConfig.HysteresisDownwardMultiplier
	upwardThreshold := histeresisIncrement * beaconConfig.HysteresisUpwardMultiplier

	updatedBalance := func(validator solid.ValidatorView, balance uint64) (uint64, bool) {
		eb := validator.EffectiveBalance()
		if balance+downwardThreshold < eb || eb+upwardThreshold < balance {
			// Set new effective balance
			maxEffectiveBalance := state.GetMaxEffectiveBalanceByVersion(validator, s.BeaconConfig(), s.Version())
			effectiveBalance := min(balance-balance%beaconConfig.EffectiveBalanceIncrement, maxEffectiveBalance)
			return effectiveBalance, effectiveBalance != eb
		}
		return eb, false
	}
	current, ok := s.(*state.CachingBeaconState)
	if !ok || current.HasEffectiveBalanceHook() || current.Balances().Length() != current.ValidatorLength() || runtime.GOMAXPROCS(0) == 1 {
		// Iterate over validator set and compute the diff of each validator.
		var err error
		s.ForEachValidator(func(validator solid.ValidatorView, index, total int) bool {
			var balance uint64
			balance, err = s.ValidatorBalance(index)
			if err != nil {
				return false
			}
			if next, changed := updatedBalance(validator, balance); changed {
				err = s.SetEffectiveBalanceForValidatorAtIndex(index, next)
			}
			return err == nil
		})
		return err
	}
	balances := current.Balances()
	words := scanValidators(current.ValidatorSet(), func(i int, v solid.ValidatorView) bool {
		_, changed := updatedBalance(v, balances.Get(i))
		return changed
	})
	for i, v := range words.all(s) {
		next, _ := updatedBalance(v, balances.Get(i))
		if err := s.SetEffectiveBalanceForValidatorAtIndex(i, next); err != nil {
			return err
		}
	}
	return nil
}
