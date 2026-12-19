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

package common

import (
	"fmt"
	"sync/atomic"
)

// DirectMapped is a fixed-size, lock-free cache: each key has one slot, and a new entry replaces the one in it.
// An entry is never changed after it is stored, so a reader sees its key and value together.
type DirectMapped[K comparable, V any] struct {
	slots []atomic.Pointer[directMappedEntry[K, V]]
}

type directMappedEntry[K comparable, V any] struct {
	key K
	val V
}

func NewDirectMapped[K comparable, V any](size int) *DirectMapped[K, V] {
	if size <= 0 || size&(size-1) != 0 {
		panic(fmt.Sprintf("DirectMapped size %d is not a power of two", size))
	}
	return &DirectMapped[K, V]{slots: make([]atomic.Pointer[directMappedEntry[K, V]], size)}
}

// Get returns the value of key if its slot, picked from slot bits, still holds it.
func (t *DirectMapped[K, V]) Get(slot uint64, key K) (v V, ok bool) {
	e := t.slots[slot&uint64(len(t.slots)-1)].Load()
	if e == nil || e.key != key {
		return v, false
	}
	return e.val, true
}

func (t *DirectMapped[K, V]) Put(slot uint64, key K, val V) {
	t.slots[slot&uint64(len(t.slots)-1)].Store(&directMappedEntry[K, V]{key: key, val: val})
}
