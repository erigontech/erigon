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

package forkexport

import (
	"context"
	"fmt"
	"math"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
)

// CutEpoch converts the cut block's timestamp into the parent's beacon epoch,
// which is what says how far the parent's fork schedule had run when the fork
// was taken.
func CutEpoch(parentGenesisTime, cutBlockTime uint64, cfg *clparams.BeaconChainConfig) (uint64, error) {
	if cfg.SecondsPerSlot == 0 || cfg.SlotsPerEpoch == 0 {
		return 0, fmt.Errorf("parent config has no slot timing")
	}
	if cutBlockTime < parentGenesisTime {
		return 0, fmt.Errorf("cut block time %d precedes the parent's genesis at %d", cutBlockTime, parentGenesisTime)
	}
	slot := (cutBlockTime - parentGenesisTime) / cfg.SecondsPerSlot
	return slot / cfg.SlotsPerEpoch, nil
}

// flattenForkScheduleAt rewrites a fork's consensus fork schedule for a chain
// whose genesis is the parent's state at cutEpoch. Every fork the parent had
// already activated by then starts at the fork's own epoch 0; the rest are put
// out of reach until an operator schedules them deliberately.
//
// Without this the fork inherits the parent's epoch numbers and reads them
// against its own clock, where epoch 0 precedes them all — so its genesis
// would be a Phase 0 state driving a post-merge execution layer.
func flattenForkScheduleAt(cfg *clparams.BeaconChainConfig, cutEpoch uint64) {
	for _, forkEpoch := range []*uint64{
		&cfg.AltairForkEpoch,
		&cfg.BellatrixForkEpoch,
		&cfg.CapellaForkEpoch,
		&cfg.DenebForkEpoch,
		&cfg.ElectraForkEpoch,
		&cfg.FuluForkEpoch,
		&cfg.GloasForkEpoch,
	} {
		if *forkEpoch <= cutEpoch {
			*forkEpoch = 0
		} else {
			*forkEpoch = math.MaxUint64
		}
	}
	cfg.InitializeForkSchedule()
}

// ForkConfigAtCut is ForkBeaconConfig for a cut named by its execution block's
// timestamp, which is what a node transitioning onto the fork actually holds.
func ForkConfigAtCut(parentChain, forkChainName string, cutBlockTime uint64) (clparams.BeaconChainConfig, error) {
	_, parentCfg, parentNetworkID, err := clparams.GetConfigsByNetworkName(parentChain)
	if err != nil {
		return clparams.BeaconChainConfig{}, fmt.Errorf("get parent CL config: %w", err)
	}
	if !initial_state.IsGenesisStateSupported(parentNetworkID) {
		return clparams.BeaconChainConfig{}, fmt.Errorf("parent chain %q has no genesis-state source (network id %d)", parentChain, parentNetworkID)
	}
	parentGenesis, err := initial_state.GetGenesisState(context.Background(), parentNetworkID)
	if err != nil {
		return clparams.BeaconChainConfig{}, fmt.Errorf("fetch parent genesis state: %w", err)
	}
	cutEpoch, err := CutEpoch(parentGenesis.GenesisTime(), cutBlockTime, parentCfg)
	if err != nil {
		return clparams.BeaconChainConfig{}, err
	}
	return ForkBeaconConfig(parentChain, forkChainName, cutEpoch)
}

// ForkBeaconConfig is the fork's consensus config: the parent's parameters,
// named for the fork, with the schedule flattened to the fork taken at
// cutEpoch. The yaml written to the datadir and the genesis state built for it
// both come from here, because Caplin loads the two together and a
// disagreement between them is not recoverable at runtime.
func ForkBeaconConfig(parentChain, forkChainName string, cutEpoch uint64) (clparams.BeaconChainConfig, error) {
	_, beaconCfg, _, err := clparams.GetConfigsByNetworkName(parentChain)
	if err != nil {
		return clparams.BeaconChainConfig{}, fmt.Errorf("get parent CL config: %w", err)
	}
	cfg := *beaconCfg // copy so we don't mutate the package-level default
	cfg.ConfigName = forkChainName
	flattenForkScheduleAt(&cfg, cutEpoch)
	return cfg, nil
}
