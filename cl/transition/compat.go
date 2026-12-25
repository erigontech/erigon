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

package transition

import (
	"fmt"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/cl/transition/impl/eth2/statechange"
	machine2 "github.com/erigontech/erigon/cl/transition/machine"

	"github.com/erigontech/erigon/cl/cltypes"
)

var _ machine2.Interface = (*eth2.Impl)(nil)

var (
	DefaultMachine    = &eth2.Impl{}
	ValidatingMachine = &eth2.Impl{FullValidation: true}
)

func TransitionState(s abstract.BeaconState, block *cltypes.SignedBeaconBlock, blockRewardsCollector *eth2.BlockRewardsCollector, fullValidation bool) error {
	return TransitionStateWithObserver(s, block, blockRewardsCollector, fullValidation, nil)
}

func TransitionStateWithObserver(s abstract.BeaconState, block *cltypes.SignedBeaconBlock, blockRewardsCollector *eth2.BlockRewardsCollector, fullValidation bool, observer eth2.BlockVerificationObserver) error {
	cvm := &eth2.Impl{FullValidation: fullValidation, BlockRewardsCollector: blockRewardsCollector, BlockVerificationObserver: observer}
	return machine2.TransitionState(cvm, s, block)
}

func TransitionStateForReplay(s abstract.BeaconState, block *cltypes.SignedBeaconBlock, blockRewardsCollector *eth2.BlockRewardsCollector) error {
	impl := &eth2.Impl{BlockRewardsCollector: blockRewardsCollector}
	return machine2.TransitionStateForReplay(impl, s, block)
}

func TransitionStateFromPrecomputedEpochState(s abstract.BeaconState, block *cltypes.SignedBeaconBlock, blockRewardsCollector *eth2.BlockRewardsCollector, fullValidation bool) error {
	return TransitionStateFromPrecomputedEpochStateWithObserver(s, block, blockRewardsCollector, fullValidation, nil)
}

func TransitionStateFromPrecomputedEpochStateWithObserver(s abstract.BeaconState, block *cltypes.SignedBeaconBlock, blockRewardsCollector *eth2.BlockRewardsCollector, fullValidation bool, observer eth2.BlockVerificationObserver) error {
	cvm := &eth2.Impl{FullValidation: fullValidation, BlockRewardsCollector: blockRewardsCollector, BlockVerificationObserver: observer}
	return machine2.TransitionStateFromPrecomputedEpochState(cvm, s, block)
}

// AdvanceToEpochStart processes s to the first slot of an epoch and prepares it as the pre-state of a block import
// there: it warms the target balances and hashes the state, so the import under the fork-choice lock does not.
func AdvanceToEpochStart(s *state.CachingBeaconState, slot uint64) error {
	if err := DefaultMachine.ProcessSlots(s, slot); err != nil {
		return fmt.Errorf("advance state to slot %d: %w", slot, err)
	}
	_, _, _ = statechange.WarmTargetBalances(s)
	if _, err := s.HashSSZ(); err != nil {
		return fmt.Errorf("hash state at slot %d: %w", slot, err)
	}
	return nil
}
