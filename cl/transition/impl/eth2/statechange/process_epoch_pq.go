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

package statechange

import (
	"github.com/erigontech/erigon/cl/abstract"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
)

// ProcessAggregationCommitteeWindow shifts the window by one epoch and fills its last epoch with the
// aggregation committees of current_epoch + MIN_SEED_LOOKAHEAD + 1.
func ProcessAggregationCommitteeWindow(s abstract.BeaconState) error {
	cfg := s.BeaconConfig()
	slotsPerEpoch := int(cfg.SlotsPerEpoch)
	window := s.GetAggregationCommitteeWindow()
	shifted := window.Length() - slotsPerEpoch

	newWindow := solid.NewAggregationCommitteeWindow(window.Length())
	for i := range shifted {
		newWindow.Set(i, window.Get(i+slotsPerEpoch))
	}
	startSlot := (state.Epoch(s) + cfg.MinSeedLookahead + 1) * cfg.SlotsPerEpoch
	for i := range slotsPerEpoch {
		committees, err := s.ComputeAggregationCommittees(startSlot + uint64(i))
		if err != nil {
			return err
		}
		newWindow.Set(shifted+i, committees)
	}
	s.SetAggregationCommitteeWindow(newWindow)
	return nil
}
