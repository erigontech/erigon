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
	"github.com/erigontech/erigon/common"
)

const emptySlotStateTTL = time.Minute

// emptySlotStateCache keeps the state of the empty slot requested last, until
// it is not used for emptySlotStateTTL. Requests for one empty slot build its
// state once, and only one state is built or hashed at a time. The kept state
// is shared between requests, so they must only read it.
type emptySlotStateCache struct {
	working chan struct{}

	mu      sync.Mutex
	key     emptySlot
	st      *state.CachingBeaconState
	root    common.Hash
	hasRoot bool
	used    time.Time
	expiry  *time.Timer
}

func newEmptySlotStateCache() *emptySlotStateCache {
	return &emptySlotStateCache{working: make(chan struct{}, 1)}
}

func (c *emptySlotStateCache) get(ctx context.Context, key emptySlot, build func() (*state.CachingBeaconState, error)) (*state.CachingBeaconState, error) {
	if st := c.load(key); st != nil {
		return st, nil
	}
	select {
	case c.working <- struct{}{}:
		defer func() { <-c.working }()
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

// stateRoot returns the root of st, and computes it with hash once for a kept state.
func (c *emptySlotStateCache) stateRoot(ctx context.Context, st *state.CachingBeaconState, hash func() (common.Hash, error)) (common.Hash, error) {
	if root, ok := c.loadRoot(st); ok {
		return root, nil
	}
	select {
	case c.working <- struct{}{}:
		defer func() { <-c.working }()
	case <-ctx.Done():
		return common.Hash{}, ctx.Err()
	}
	if root, ok := c.loadRoot(st); ok {
		return root, nil
	}
	root, err := hash()
	if err != nil {
		return common.Hash{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.st == st {
		c.root, c.hasRoot = root, true
	}
	return root, nil
}

func (c *emptySlotStateCache) load(key emptySlot) *state.CachingBeaconState {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.st == nil || c.key != key {
		return nil
	}
	c.used = time.Now()
	return c.st
}

func (c *emptySlotStateCache) loadRoot(st *state.CachingBeaconState) (common.Hash, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.root, c.hasRoot && c.st == st
}

func (c *emptySlotStateCache) store(key emptySlot, st *state.CachingBeaconState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.key, c.st, c.hasRoot, c.used = key, st, false, time.Now()
	if c.expiry == nil {
		c.expiry = time.AfterFunc(emptySlotStateTTL, c.drop)
		return
	}
	c.expiry.Reset(emptySlotStateTTL)
}

// drop runs when the expiry timer fires, which may be after the state was used again.
func (c *emptySlotStateCache) drop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.st == nil {
		return
	}
	if idle := time.Since(c.used); idle < emptySlotStateTTL {
		c.expiry.Reset(emptySlotStateTTL - idle)
		return
	}
	c.st, c.hasRoot = nil, false
}
