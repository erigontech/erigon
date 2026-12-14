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

package state

import (
	"math/rand/v2"
	"testing"

	"github.com/erigontech/erigon/cl/clparams"
)

const pubkeyIndexBenchmarkKeys = 2_420_000

func BenchmarkPubkeyIndex2420k(b *testing.B) {
	rng := rand.New(rand.NewPCG(1, 2))
	keys := make([][48]byte, pubkeyIndexBenchmarkKeys)
	for i := range keys {
		keys[i] = randomPubkey(rng)
	}
	beaconState := New(&clparams.MainnetBeaconConfig)
	beaconState.SetValidators(validatorSetOfKeys(keys))
	validators := beaconState.ValidatorSet()

	b.Run("build", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			newPubkeyIndex(validators)
		}
		b.StopTimer()
		b.ReportMetric(retainedMiB(func() *CachingBeaconState {
			return &CachingBeaconState{publicKeyIndices: newPubkeyIndex(validators)}
		}), "retained-MiB")
	})

	const lookups = 512
	present := make([][48]byte, len(keys))
	for i, j := range rng.Perm(len(keys)) {
		present[i] = keys[j]
	}
	absent := make([][48]byte, 2*lookups)
	for i := range absent {
		absent[i] = randomPubkey(rng)
		if i%2 == 1 {
			copy(absent[i][:8], keys[rng.IntN(len(keys))][:8])
		}
	}
	run := func(b *testing.B, probes [][48]byte, wantFound bool) {
		b.ReportAllocs()
		position := 0
		for range b.N {
			for range lookups {
				if _, found := beaconState.ValidatorIndexByPubkey(probes[position]); found != wantFound {
					b.Fatalf("lookup %d: found = %v", position, found)
				}
				position = (position + 1) % len(probes)
			}
		}
	}
	b.Run("sync-aggregate-512", func(b *testing.B) { run(b, present, true) })
	b.Run("missing-512", func(b *testing.B) { run(b, absent, false) })
}
