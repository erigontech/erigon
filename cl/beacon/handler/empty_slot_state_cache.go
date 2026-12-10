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

package handler

import (
	"context"
	"sync"
	"time"

	"github.com/erigontech/erigon/cl/phase1/core/state"
)

const emptySlotStateTTL = time.Minute

// emptySlotStateCache keeps the state of the empty slot requested last, until
// it is not used for emptySlotStateTTL. Requests for one empty slot build its
// state once, and only one state is built at a time. The kept state is shared
// between requests, so they must only read it.
type emptySlotStateCache struct {
	building chan struct{}

	mu     sync.Mutex
	key    emptySlot
	st     *state.CachingBeaconState
	expiry *time.Timer
}

func newEmptySlotStateCache() *emptySlotStateCache {
	return &emptySlotStateCache{building: make(chan struct{}, 1)}
}

func (c *emptySlotStateCache) get(ctx context.Context, key emptySlot, build func() (*state.CachingBeaconState, error)) (*state.CachingBeaconState, error) {
	if st := c.load(key); st != nil {
		return st, nil
	}
	select {
	case c.building <- struct{}{}:
		defer func() { <-c.building }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if st := c.load(key); st != nil {
		return st, nil
	}
	st, err := build()
	if err != nil {
		return nil, err
	}
	c.store(key, st)
	return st, nil
}

func (c *emptySlotStateCache) load(key emptySlot) *state.CachingBeaconState {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.st == nil || c.key != key {
		return nil
	}
	c.expiry.Reset(emptySlotStateTTL)
	return c.st
}

func (c *emptySlotStateCache) store(key emptySlot, st *state.CachingBeaconState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.key, c.st = key, st
	if c.expiry == nil {
		c.expiry = time.AfterFunc(emptySlotStateTTL, c.drop)
		return
	}
	c.expiry.Reset(emptySlotStateTTL)
}

func (c *emptySlotStateCache) drop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.st = nil
}
