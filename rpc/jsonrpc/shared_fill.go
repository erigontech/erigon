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
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/erigontech/erigon/db/kv"
)

// sharedFillTimeout bounds a shared fill, which no caller can cancel: a stalled fill would hold its
// read transaction and keep later callers of the same key waiting.
const sharedFillTimeout = 30 * time.Second

// sharedFill runs fill once for all the concurrent callers of key, and lets each caller leave on
// cancellation of its own context. The fill outlives the caller that started it, so it must open
// its own read transaction instead of using one of the caller's.
func sharedFill[T any](ctx context.Context, group *singleflight.Group, key string, fill func(context.Context) (T, error)) (T, error) {
	results := group.DoChan(key, func() (v any, err error) {
		// DoChan re-panics in a goroutine of its own, where no RPC handler can recover it.
		defer func() {
			if r := recover(); r != nil {
				err = &fillPanic{value: r, stack: debug.Stack()}
			}
		}()
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sharedFillTimeout)
		defer cancel()
		return fill(ctx)
	})
	var zero T
	select {
	case res := <-results:
		if p, ok := errors.AsType[*fillPanic](res.Err); ok {
			panic(p)
		}
		if res.Err != nil {
			return zero, res.Err
		}
		return res.Val.(T), nil
	case <-ctx.Done():
		return zero, ctx.Err()
	}
}

// beginFillTx opens the read tx of a shared fill. The callers of a fill wait for it while each holds
// a read tx, so the fill must not wait for a read tx slot: with none free it returns no tx, and the
// callers read with their own.
func (api *APIImpl) beginFillTx(ctx context.Context) (kv.TemporalTx, error) {
	tx, err := api.filters.BeginTemporalRoWithOverlay(kv.WithNonBlockingAcquire(ctx), api.db)
	if errors.Is(err, kv.ErrReadTxLimitExceeded) {
		return nil, nil
	}
	return tx, err
}

type fillPanic struct {
	value any
	stack []byte
}

func (p *fillPanic) Error() string {
	return fmt.Sprintf("%v\n\n%s", p.value, p.stack)
}
