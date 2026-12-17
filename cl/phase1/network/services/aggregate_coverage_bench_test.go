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

package services

import (
	"encoding/binary"
	"testing"

	"github.com/erigontech/erigon/common"
)

const (
	benchAggregatesPerSlot = 700
	benchCommittees        = 64
	benchCommitteeSize     = 450
)

// benchAggregate returns the i-th validated aggregate: committees get distinct keys and the aggregates of one key
// carry distinct single bits, so none covers another and every key keeps benchAggregatesPerSlot/benchCommittees entries.
func benchAggregate(i int) (aggregateCoverageKey, []byte) {
	var key aggregateCoverageKey
	binary.BigEndian.PutUint64(key.dataRoot[:], uint64(i%benchCommittees))
	key.committeeIndex = uint64(i % benchCommittees)
	return key, bitlistOf(benchCommitteeSize, i/benchCommittees).Bytes()
}

type benchInput struct {
	key  aggregateCoverageKey
	bits []byte
}

func benchInputs() []benchInput {
	inputs := make([]benchInput, benchAggregatesPerSlot)
	for i := range inputs {
		inputs[i].key, inputs[i].bits = benchAggregate(i)
	}
	return inputs
}

func admitBenchAggregates(b *testing.B, s *seenAggregators, inputs []benchInput) {
	b.Helper()
	for i, in := range inputs {
		if err := s.admit(seenAggregateIndex{epoch: 5, index: uint64(i)}, common.Hash{}, in.key, in.bits, false); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSeenAggregatorsCovered(b *testing.B) {
	s := newTestSeenAggregators()
	admitBenchAggregates(b, s, benchInputs())
	lastKey, _ := benchAggregate(benchAggregatesPerSlot - 1)
	lastEntry := (benchAggregatesPerSlot - 1) / benchCommittees
	for _, tc := range []struct {
		name    string
		key     aggregateCoverageKey
		bit     int
		covered bool
	}{
		{"early hit", lastKey, 0, true},
		{"late hit", lastKey, lastEntry, true},
		{"miss", lastKey, benchCommitteeSize - 1, false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			bits := bitlistOf(benchCommitteeSize, tc.bit).Bytes()
			if s.covered(5, tc.key, bits) != tc.covered {
				b.Fatalf("covered != %v", tc.covered)
			}
			b.ReportAllocs()
			for b.Loop() {
				s.covered(5, tc.key, bits)
			}
		})
	}
}

func BenchmarkSeenAggregatorsAdmit(b *testing.B) {
	inputs := benchInputs()
	b.ReportAllocs()
	for b.Loop() {
		admitBenchAggregates(b, newTestSeenAggregators(), inputs)
	}
}
