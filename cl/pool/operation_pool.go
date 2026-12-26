// Copyright 2024 The Erigon Authors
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
	"time"

	"github.com/erigontech/erigon/cl/phase1/core/state/lru"
)

const lifeSpan = 30 * time.Minute

type OperationPool[K comparable, T any] struct {
	pool         *lru.Cache[K, T] // Map the Signature to the underlying object
	recentlySeen map[K]time.Time
	lastPruned   time.Time
	mu           sync.Mutex
}

func NewOperationPool[K comparable, T any](capacity int, matricName string) *OperationPool[K, T] {
	pool, err := lru.New[K, T](matricName, capacity)
	if err != nil {
		panic(err)
	}
	return &OperationPool[K, T]{
		pool:         pool,
		recentlySeen: make(map[K]time.Time),
	}
}

// A key inserted within lifeSpan is skipped, even if the pool has dropped it since.
func (o *OperationPool[K, T]) Insert(k K, operation T) (stored bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.insert(k, operation)
}

func (o *OperationPool[K, T]) insert(k K, operation T) (stored bool) {
	if _, ok := o.recentlySeen[k]; ok {
		return false
	}
	now := time.Now()
	o.recentlySeen[k] = now
	o.pool.Add(k, operation)
	if o.lastPruned.IsZero() || now.Sub(o.lastPruned) > lifeSpan {
		for seenKey, seenAt := range o.recentlySeen {
			if now.Sub(seenAt) > lifeSpan {
				delete(o.recentlySeen, seenKey)
			}
		}
		o.lastPruned = now
	}
	return true
}

func (o *OperationPool[K, T]) InsertAfterEviction(k K, operation T) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.pool.Contains(k) {
		return false
	}
	delete(o.recentlySeen, k)
	return o.insert(k, operation)
}

func (o *OperationPool[K, T]) DeleteIfExist(k K) (removed bool) {
	return o.pool.Remove(k)
}

func (o *OperationPool[K, T]) Has(k K) (hash bool) {
	return o.pool.Contains(k)
}

func (o *OperationPool[K, T]) Raw() []T {
	return o.pool.Values()
}

func (o *OperationPool[K, T]) Len() int {
	return o.pool.Len()
}

func (o *OperationPool[K, T]) Get(k K) (T, bool) {
	return o.pool.Get(k)
}
