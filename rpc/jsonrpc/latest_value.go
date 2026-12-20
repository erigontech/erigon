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
	"sync/atomic"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// latestViewKey names the head that "latest" resolves to: the head moves only
// with a database commit or an overlay publish.
type latestViewKey struct {
	db      kv.TemporalRoDB
	commit  uint64
	overlay uint64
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

// latestValue keeps a value computed on the "latest" view under one
// latestViewKey, so a caller skips the read tx while the head does not move.
type latestValue[T any] struct {
	filters *rpchelper.Filters
	last    atomic.Pointer[latestEntry[T]]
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
			return last.value, nil
		}
	}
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
