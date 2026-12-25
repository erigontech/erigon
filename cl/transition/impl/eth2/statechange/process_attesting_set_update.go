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

func ProcessAttestingSetUpdate(s abstract.BeaconState) error {
	cfg := s.BeaconConfig()
	epoch := state.Epoch(s) + cfg.MinSeedLookahead + 1
	core, err := state.ComputeCoreIndicesAndUpdateChurn(s, epoch)
	if err != nil {
		return err
	}
	coreSet := make(map[uint64]struct{}, len(core))
	for _, index := range core {
		coreSet[index] = struct{}{}
	}
	var orbitCandidates []uint64
	for _, index := range state.GetAttestingCandidates(s, epoch) {
		if _, inCore := coreSet[index]; !inCore {
			orbitCandidates = append(orbitCandidates, index)
		}
	}
	orbit, err := state.ComputeOrbitIndices(s, epoch, orbitCandidates)
	if err != nil {
		return err
	}

	epochs := int(cfg.AttestingSetEpochs)
	limit := int(cfg.AttestingSetLimit)
	sets := s.GetAttestingSets()
	if sets == nil || sets.Length() != epochs {
		sets = solid.NewAttestingSets(epochs, limit)
	}
	sets.Set(int(epoch%cfg.AttestingSetEpochs), solid.NewAttestingSet(
		epoch,
		solid.NewAttestingSetIndices(limit, core...),
		solid.NewAttestingSetIndices(limit, orbit...),
		uint64(len(orbitCandidates)),
	))
	s.SetAttestingSets(sets)
	return nil
}
