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

import "sync"

// Cycling recycles []byte buffers for a cycling workload — one where buffers are
// acquired, used briefly, and released over and over at a steady rate. It is two
// tiers behind one Get/Put:
//
//   - a fixed floor: a bounded, always-resident set of buffers sized to the
//     steady-state concurrency. The steady path is served from here with no
//     allocation and no GC involvement.
//   - a reservoir: a sync.Pool overflow that absorbs bursts past the floor
//     without hitting the allocator, and that the GC can reclaim when idle, so a
//     transient spike does not permanently pin memory.
//
// Only past both tiers does Get allocate. This keeps the steady path churn-free
// (fixed floor) while bounding resident memory (the floor) and letting bursts be
// recycled yet reclaimable (the reservoir).
type Cycling struct {
	floor       chan []byte
	res         sync.Pool
	floorMaxCap int
	maxCap      int
}

// NewCycling returns a Cycling pool. The fixed floor holds up to floorSize
// buffers whose capacity is at most floorMaxCap, so only small, hot buffers stay
// resident; larger buffers (up to maxCap) are kept in the GC-reclaimable
// reservoir instead of pinning memory. A buffer larger than maxCap is dropped on
// Put, so one oversized use cannot pin memory anywhere.
func NewCycling(floorSize, floorMaxCap, maxCap int) *Cycling {
	return &Cycling{
		floor:       make(chan []byte, floorSize),
		floorMaxCap: floorMaxCap,
		maxCap:      maxCap,
	}
}

// Get returns a buffer of length n (capacity >= n), drawn from the floor, then
// the reservoir, allocating only if both miss or hold a buffer too small.
func (p *Cycling) Get(n int) []byte {
	select {
	case b := <-p.floor:
		if cap(b) >= n {
			return b[:n]
		}
	default:
		if v := p.res.Get(); v != nil {
			if b := *v.(*[]byte); cap(b) >= n {
				return b[:n]
			}
		}
	}
	return make([]byte, n)
}

// Put returns b for reuse: to the floor if there is room, else the reservoir,
// unless it has grown past maxCap, in which case it is dropped to the GC.
func (p *Cycling) Put(b []byte) {
	c := cap(b)
	if c > p.maxCap {
		return
	}
	b = b[:0]
	if c <= p.floorMaxCap {
		select {
		case p.floor <- b:
			return
		default:
		}
	}
	p.putReservoir(b)
}

// putReservoir is kept separate (and not inlined) so the floor fast path in Put
// never has the address of b taken: &b here would otherwise make escape analysis
// heap-allocate the slice header on every Put, even when the floor accepts it.
//
//go:noinline
func (p *Cycling) putReservoir(b []byte) {
	p.res.Put(&b)
}
