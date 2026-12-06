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

package pool

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCyclingReusesFloorBuffer(t *testing.T) {
	p := NewCycling(2, 1<<20, 1<<20)
	b := p.Get(100)
	require.Len(t, b, 100)
	b[0] = 0xff
	p.Put(b)
	// Steady reuse: the next same-or-smaller Get draws the same backing array from the floor.
	b2 := p.Get(50)
	require.Len(t, b2, 50)
	require.Equal(t, &b[:1][0], &b2[:1][0], "steady path must reuse the floor buffer, not allocate")
}

func TestCyclingReservoirAbsorbsBurstPastFloor(t *testing.T) {
	p := NewCycling(1, 1<<20, 1<<20)
	// A burst of 3 concurrent checkouts past the floor of 1.
	b1, b2, b3 := p.Get(64), p.Get(64), p.Get(64)
	p.Put(b1)
	p.Put(b2) // floor is full after b1; b2 goes to the reservoir
	p.Put(b3) // reservoir
	// All three must be recyclable without growing an unbounded resident set.
	require.LessOrEqual(t, len(p.floor), 1, "floor stays bounded")
	got := p.Get(64)
	require.NotNil(t, got)
}

func TestCyclingDropsOversized(t *testing.T) {
	p := NewCycling(4, 128, 128)
	big := p.Get(256)
	p.Put(big) // over maxCap -> dropped, not retained
	require.Equal(t, 0, len(p.floor), "oversized buffer must not be retained in the floor")
}

func TestCyclingConcurrent(t *testing.T) {
	p := NewCycling(8, 1<<20, 1<<20)
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() {
			for range 1000 {
				b := p.Get(128)
				b[0] = 1
				p.Put(b)
			}
		})
	}
	wg.Wait()
}
