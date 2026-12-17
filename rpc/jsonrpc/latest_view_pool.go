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

package jsonrpc

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

const (
	latestViewPoolMaxIdle   = 16
	latestViewSweepInterval = 250 * time.Millisecond
)

// latestViewKey names the head a read tx resolved "latest" to: the head moves
// only with a database commit or an overlay publish, so a tx opened under the
// same key still sees the current head.
type latestViewKey struct {
	db      kv.TemporalRoDB
	commit  uint64
	overlay uint64
}

// latestView is a read tx with its "latest" state reader, used by one request at a time.
type latestView struct {
	key    latestViewKey
	born   time.Time
	tx     kv.TemporalTx
	reader state.StateReader
}

// latestViewPool keeps read txs on the current head, so point reads at
// "latest" skip opening a tx and resolving the head on every request.
// An idle tx is closed once the head moves, the database starts closing or
// the tx is older than maxAge, so the pool never holds old pages or files for long.
type latestViewPool struct {
	filters *rpchelper.Filters
	maxAge  time.Duration

	mu       sync.Mutex
	idle     []*latestView
	sweeping bool

	hits, misses atomic.Uint64
}

type commitGenerator interface {
	CommitGeneration() (gen uint64, ok bool)
}

func currentLatestViewKey(filters *rpchelper.Filters, db kv.TemporalRoDB) (latestViewKey, bool) {
	g, ok := db.(commitGenerator)
	if !ok {
		return latestViewKey{}, false
	}
	commit, ok := g.CommitGeneration()
	if !ok {
		return latestViewKey{}, false
	}
	_, overlay := filters.OverlaySnapshot()
	return latestViewKey{db: db, commit: commit, overlay: overlay}, true
}

// lease returns the reader of a pooled view on the current head, or opens one
// with open. release must be called once the reader is no longer used.
func (p *latestViewPool) lease(
	ctx context.Context, db kv.TemporalRoDB,
	open func(context.Context) (kv.TemporalTx, state.StateReader, error),
) (state.StateReader, func(), error) {
	key, keyed := currentLatestViewKey(p.filters, db)
	if !keyed {
		tx, reader, err := open(ctx)
		if err != nil {
			return nil, nil, err
		}
		return reader, tx.Rollback, nil
	}
	if v := p.take(key); v != nil {
		p.hits.Add(1)
		return v.reader, func() { p.put(v) }, nil
	}
	p.misses.Add(1)

	// The tx may serve later requests, so it must not end with this one.
	tx, reader, err := open(context.WithoutCancel(ctx))
	if err != nil {
		return nil, nil, err
	}
	if !p.current(key) {
		return reader, tx.Rollback, nil
	}
	v := &latestView{key: key, born: time.Now(), tx: tx, reader: reader}
	return reader, func() { p.put(v) }, nil
}

func (p *latestViewPool) current(key latestViewKey) bool {
	now, ok := currentLatestViewKey(p.filters, key.db)
	return ok && now == key
}

func (p *latestViewPool) usable(v *latestView, now time.Time) bool {
	return p.current(v.key) && now.Sub(v.born) < p.maxAge
}

func (p *latestViewPool) take(key latestViewKey) *latestView {
	now := time.Now()
	var stale []*latestView
	var found *latestView
	p.mu.Lock()
	for len(p.idle) > 0 {
		v := p.idle[len(p.idle)-1]
		p.idle[len(p.idle)-1] = nil
		p.idle = p.idle[:len(p.idle)-1]
		if v.key == key && now.Sub(v.born) < p.maxAge {
			found = v
			break
		}
		stale = append(stale, v)
	}
	p.mu.Unlock()
	for _, v := range stale {
		v.tx.Rollback()
	}
	return found
}

func (p *latestViewPool) put(v *latestView) {
	if p.usable(v, time.Now()) {
		p.mu.Lock()
		if len(p.idle) < latestViewPoolMaxIdle {
			p.idle = append(p.idle, v)
			if !p.sweeping {
				p.sweeping = true
				go p.sweep()
			}
			p.mu.Unlock()
			return
		}
		p.mu.Unlock()
	}
	v.tx.Rollback()
}

// sweep closes idle views that are no longer usable and stops once the pool is empty.
func (p *latestViewPool) sweep() {
	ticker := time.NewTicker(latestViewSweepInterval)
	defer ticker.Stop()
	for now := range ticker.C {
		var old []*latestView
		p.mu.Lock()
		kept := p.idle[:0]
		for _, v := range p.idle {
			if p.usable(v, now) {
				kept = append(kept, v)
			} else {
				old = append(old, v)
			}
		}
		clear(p.idle[len(kept):])
		p.idle = kept
		empty := len(p.idle) == 0
		if empty {
			p.sweeping = false
		}
		p.mu.Unlock()
		for _, v := range old {
			v.tx.Rollback()
		}
		if empty {
			return
		}
	}
}

func (p *latestViewPool) idleCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.idle)
}

// latestValue keeps a value computed on the "latest" view under one
// latestViewKey, so a caller skips the read tx while the head does not move.
type latestValue[T any] struct {
	filters *rpchelper.Filters
	last    atomic.Pointer[latestEntry[T]]

	hits, misses atomic.Uint64
}

type latestEntry[T any] struct {
	key   latestViewKey
	value T
}

// get returns the value cached under the current key, or the one read returns,
// which it caches when the head did not move while read ran.
func (c *latestValue[T]) get(ctx context.Context, db kv.TemporalRoDB, read func(context.Context) (T, error)) (T, error) {
	key, keyed := currentLatestViewKey(c.filters, db)
	if keyed {
		if last := c.last.Load(); last != nil && last.key == key {
			c.hits.Add(1)
			return last.value, nil
		}
	}
	c.misses.Add(1)
	value, err := read(ctx)
	if err != nil {
		var zero T
		return zero, err
	}
	if keyed {
		if now, ok := currentLatestViewKey(c.filters, db); ok && now == key {
			c.last.Store(&latestEntry[T]{key: key, value: value})
		}
	}
	return value, nil
}
