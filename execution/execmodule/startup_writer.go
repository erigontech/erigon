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

package execmodule

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/erigontech/erigon/db/kv"
)

const startupFlushEvery = time.Second

// startupWriter owns the only write tx while a startup batch executes over a read-only tx. It prunes and commits
// first, so MDBX can reuse the freed pages later. Then it opens the batch's write tx and flushes the batch's buffered
// writes into it as they come; the batch commits in that tx, once, at its end. MDBX binds a write tx to its OS
// thread, so the commit runs on the writer's goroutine.
type startupWriter struct {
	commit chan func(kv.TemporalRwTx) error
	done   chan error
	cancel context.CancelFunc
}

func startWriter(ctx context.Context, db kv.TemporalRwDB, prune, flush func(context.Context, kv.RwTx) error) *startupWriter {
	ctx, cancel := context.WithCancel(ctx)
	w := &startupWriter{commit: make(chan func(kv.TemporalRwTx) error), done: make(chan error, 1), cancel: cancel}
	go func() { w.done <- w.run(ctx, db, prune, flush) }()
	return w
}

func (w *startupWriter) run(ctx context.Context, db kv.TemporalRwDB, prune, flush func(context.Context, kv.RwTx) error) error {
	if err := pruneAndCommit(ctx, db, prune); err != nil {
		return fmt.Errorf("prune: %w", err)
	}
	tx, err := db.BeginTemporalRw(ctx) //nolint:gocritic
	if err != nil {
		return err
	}
	defer tx.Rollback()
	tick := time.NewTicker(startupFlushEvery)
	defer tick.Stop()
	for {
		select {
		case commit := <-w.commit:
			return commit(tx)
		case <-tick.C:
			if err := flush(ctx, tx); err != nil {
				return fmt.Errorf("flush: %w", err)
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func pruneAndCommit(ctx context.Context, db kv.TemporalRwDB, prune func(context.Context, kv.RwTx) error) error {
	tx, err := db.BeginTemporalRw(ctx) //nolint:gocritic
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := prune(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

// commitBatch runs commit in the batch's write tx and returns its result. Call commitBatch or stop once. It does not
// cancel the context: block retirement started by the prune keeps running on it.
func (w *startupWriter) commitBatch(commit func(kv.TemporalRwTx) error) error {
	select {
	case w.commit <- commit:
		return <-w.done
	case err := <-w.done:
		if err == nil {
			err = errors.New("startup writer ended before the batch commit")
		}
		return err
	}
}

// stop cancels the writer and waits for it to end. The batch's write tx rolls back.
func (w *startupWriter) stop() {
	w.cancel()
	<-w.done
}
