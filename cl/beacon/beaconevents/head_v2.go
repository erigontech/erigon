// Copyright 2026 The Erigon Authors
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

package beaconevents

import (
	"errors"
	"fmt"

	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
)

// BuildHeadV2Data derives a head_v2 event from one head-state snapshot.
func BuildHeadV2Data(
	beaconCfg *clparams.BeaconChainConfig,
	headState abstract.BeaconState,
	headSlot uint64,
	headRoot common.Hash,
	stateRoot common.Hash,
	payloadStatus string,
	executionOptimistic bool,
) (*HeadV2Data, error) {
	if beaconCfg == nil || beaconCfg.SlotsPerEpoch == 0 {
		return nil, errors.New("invalid beacon configuration")
	}
	if headState == nil {
		return nil, errors.New("nil head state")
	}

	headEpoch := headSlot / beaconCfg.SlotsPerEpoch
	dependentRoot := func(epoch uint64) (common.Hash, error) {
		slot := DutyDependentRootSlot(beaconCfg, epoch, true)
		if slot >= headSlot {
			return headRoot, nil
		}
		return headState.GetBlockRootAtSlot(slot)
	}
	currentDependentRoot, err := dependentRoot(headEpoch)
	if err != nil {
		return nil, fmt.Errorf("get current epoch dependent root: %w", err)
	}
	nextDependentRoot, err := dependentRoot(headEpoch + 1)
	if err != nil {
		return nil, fmt.Errorf("get next epoch dependent root: %w", err)
	}

	return &HeadV2Data{
		Version: headState.Version().String(),
		Data: HeadV2Content{
			Slot:                      headSlot,
			Block:                     headRoot,
			State:                     stateRoot,
			PayloadStatus:             payloadStatus,
			EpochTransition:           headSlot%beaconCfg.SlotsPerEpoch == 0,
			CurrentEpochDependentRoot: currentDependentRoot,
			NextEpochDependentRoot:    nextDependentRoot,
			ExecutionOptimistic:       executionOptimistic,
		},
	}, nil
}

// DutyDependentRootSlot is the slot of the block that the duties of epoch depend on. The Izar upgrade reads the state
// at the end of the epoch before the fork, so the duties of the fork epoch depend on the last block before it.
func DutyDependentRootSlot(cfg *clparams.BeaconChainConfig, epoch uint64, usePreviousEpochRule bool) uint64 {
	if epoch == cfg.IzarForkEpoch {
		usePreviousEpochRule = false
	}
	switch {
	case epoch == 0:
		return 0
	case usePreviousEpochRule && epoch <= 1:
		return 0
	case usePreviousEpochRule:
		return (epoch-1)*cfg.SlotsPerEpoch - 1
	default:
		return epoch*cfg.SlotsPerEpoch - 1
	}
}
