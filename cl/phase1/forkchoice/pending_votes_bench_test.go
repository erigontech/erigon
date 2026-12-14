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

package forkchoice

import (
	"testing"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

// A slot of a network with one million validators: 64 committees, and 16 aggregates of each.
func BenchmarkPendingVotes(b *testing.B) {
	const (
		validators    = 1_000_000
		committees    = 64
		committeeSize = validators / 32 / committees
		aggregates    = 16
	)
	indices := make([][]uint64, committees)
	for c := range indices {
		for i := range uint64(committeeSize) {
			indices[c] = append(indices[c], (uint64(c)*committeeSize+i)*32)
		}
	}
	for name, gloas := range map[string]bool{"pre-Gloas": false, "Gloas": true} {
		f := newPendingVotesTestStore(gloas)
		f.latestMessages = newLatestMessagesStore(validators)
		slot, epoch := uint64(1), uint64(0)
		queue := func() {
			epoch++
			for range aggregates {
				for c := range indices {
					f.updateLatestMessages(&solid.Attestation{Data: &solid.AttestationData{
						Slot: slot, BeaconBlockRoot: common.Hash{1}, Target: solid.Checkpoint{Epoch: epoch},
					}}, indices[c])
				}
			}
		}
		b.Run(name+"/queue", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				queue()
				b.StopTimer()
				clear(f.pendingVotes)
				b.StartTimer()
			}
		})
		b.Run(name+"/apply", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				queue()
				b.StartTimer()
				slot++
				f.applyPendingVotes(slot)
			}
		})
	}
}
