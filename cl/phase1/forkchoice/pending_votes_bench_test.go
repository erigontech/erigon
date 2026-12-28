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

// A slot of a network with one million validators: 64 committees, and 16 aggregates of each. Apply runs on a cold
// store; BenchmarkSlotStartHeadGloas measures it with a warm Gloas weight tree.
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
	f := newPendingVotesTestStore(false)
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
	b.Run("queue", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			queue()
			b.StopTimer()
			slot++
			f.applyPendingVotes(slot)
			b.StartTimer()
		}
	})
	b.Run("apply", func(b *testing.B) {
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

// The proposer reads the head at the slot start, which first applies the votes of the previous slot. Each vote also
// updates the warm Gloas weight tree under f.mu.
func BenchmarkSlotStartHeadGloas(b *testing.B) {
	v := newViabilityTree(b)
	f := v.store
	v.graph.currentJustified = v.justified
	parent := v.justified.Root
	var roots []common.Hash
	for i := range 96 {
		root := common.Hash{0x03, byte(i)}
		v.add(root, parent, uint64(33+i), true, true)
		roots = append(roots, root)
		parent = root
	}
	slot := uint64(33 + 95)
	f.setTimeWithSlotStartsRun((slot + 1) * f.beaconCfg.SecondsPerSlot * 1000)
	votes := newHeadBenchVotes(f, roots[len(roots)-32:], func(root common.Hash) LatestMessage {
		return LatestMessage{Slot: slot, Root: root, PayloadPresent: true}
	})
	f.checkpointStates.Store(v.justified, votes.cs)
	getHead := func() {
		if _, _, err := f.getHeadGloas(false); err != nil {
			b.Fatal(err)
		}
	}
	getHead()
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		slot++
		f.mu.Lock()
		for range len(votes.active) / 32 {
			index := uint64(votes.active[votes.rng.Intn(len(votes.active))])
			root := votes.recent[votes.rng.Intn(len(votes.recent))]
			f.updateLatestMessages(&solid.Attestation{Data: &solid.AttestationData{Slot: slot, BeaconBlockRoot: root, CommitteeIndex: 1}}, []uint64{index})
		}
		f.mu.Unlock()
		f.timeMs.Store((slot + 1) * f.beaconCfg.SecondsPerSlot * 1000)
		b.StartTimer()
		getHead()
	}
}
