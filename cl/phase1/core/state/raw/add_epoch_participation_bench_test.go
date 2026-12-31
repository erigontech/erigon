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

package raw

import (
	"math/rand"
	"testing"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
)

func BenchmarkAddEpochParticipation(b *testing.B) {
	const validators, attesters = 1 << 20, 30_000
	s := New(&clparams.MainnetBeaconConfig)
	s.SetVersion(clparams.ElectraVersion)
	for range validators {
		if err := s.AddValidator(solid.NewValidatorFromParameters([48]byte{}, [32]byte{}, 32_000_000_000, false, 0, 0, 1<<62, 1<<62), 0); err != nil {
			b.Fatal(err)
		}
		s.AddCurrentEpochParticipationFlags(0)
	}
	perm := rand.New(rand.NewSource(1)).Perm(validators)[:attesters]
	indices := make([]uint64, attesters)
	for i, v := range perm {
		indices[i] = uint64(v)
	}
	for b.Loop() {
		b.StopTimer()
		for _, i := range perm {
			s.CurrentEpochParticipation().Set(i, 0)
		}
		b.StartTimer()
		if _, _, err := s.AddEpochParticipation(true, indices, 7); err != nil {
			b.Fatal(err)
		}
	}
}
