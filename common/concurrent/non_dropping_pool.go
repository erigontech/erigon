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

package concurrent

import (
	"runtime"
	_ "unsafe" // for go:linkname
)

// NonDroppingPool is a bounded pool for items that must be released explicitly, such as handles to C resources.
// Unlike sync.Pool it never drops an item: Put refuses when the pool is full, so the caller releases the item.
// It is sharded by P because one channel serializes every Get and Put on its lock under parallel load.
type NonDroppingPool[T any] struct {
	shards []chan T
}

func NewNonDroppingPool[T any](size int) *NonDroppingPool[T] {
	return newNonDroppingPool[T](size, runtime.GOMAXPROCS(0))
}

func newNonDroppingPool[T any](size, shards int) *NonDroppingPool[T] {
	shards = min(shards, size)
	p := &NonDroppingPool[T]{shards: make([]chan T, shards)}
	for i := range p.shards {
		n := size / shards
		if i < size%shards {
			n++
		}
		p.shards[i] = make(chan T, n)
	}
	return p
}

// Get takes an item, trying the current P's shard first. A probe of an empty shard takes no lock.
func (p *NonDroppingPool[T]) Get() (v T, ok bool) {
	start := currentP()
	for i := range p.shards {
		select {
		case v = <-p.shards[(start+i)%len(p.shards)]:
			return v, true
		default:
		}
	}
	return v, false
}

// Put returns false if every shard is full. A probe of a full shard takes no lock.
func (p *NonDroppingPool[T]) Put(v T) bool {
	start := currentP()
	for i := range p.shards {
		select {
		case p.shards[(start+i)%len(p.shards)] <- v:
			return true
		default:
		}
	}
	return false
}

func (p *NonDroppingPool[T]) Len() (n int) {
	for _, s := range p.shards {
		n += len(s)
	}
	return n
}

//go:linkname procPin runtime.procPin
func procPin() int

//go:linkname procUnpin runtime.procUnpin
func procUnpin()

// currentP is the id of the P this goroutine runs on; it may be stale by the time it is used.
func currentP() int {
	id := procPin()
	procUnpin()
	return id
}
