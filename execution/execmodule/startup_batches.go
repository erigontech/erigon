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

	"github.com/erigontech/erigon/db/kv"
)

var errBatchWriterStopped = errors.New("startup batch writer stopped")

// batchWriter owns the write txs of the startup batches that execute over a read-only tx. For each batch it opens a
// write tx and prunes while the batch executes, then commits the batch in that tx. The txs live on the writer's
// goroutine because MDBX binds a write tx to the thread that opened it.
type batchWriter struct {
	batches chan batchCommit // closed when no batch follows
	done    chan error       // one result per batch; closed when the writer stops
	cancel  context.CancelFunc
}

type batchCommit struct {
	commit func(kv.TemporalRwTx) error // must commit the tx
	more   bool                        // another batch follows
}

func startBatchWriter(ctx context.Context, db kv.TemporalRwDB, prune func(context.Context, kv.RwTx) error) *batchWriter {
	pruneCtx, cancel := context.WithCancel(ctx)
	w := &batchWriter{batches: make(chan batchCommit, 1), done: make(chan error, 1), cancel: cancel}
	go func() {
		defer close(w.done)
		for more := true; more; {
			var err error
			if more, err = w.write(ctx, pruneCtx, db, prune); err != nil {
				w.done <- err
				return
			}
		}
	}()
	return w
}

// write prunes in a new write tx, then commits the next batch in it. It reports whether another batch follows.
// The tx uses ctx and not pruneCtx: the tx's range reads check its context, and stop must not fail a handed-over commit.
func (w *batchWriter) write(ctx, pruneCtx context.Context, db kv.TemporalRwDB, prune func(context.Context, kv.RwTx) error) (more bool, err error) {
	tx, err := db.BeginTemporalRw(ctx) //nolint:gocritic
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if err := prune(pruneCtx, tx); err != nil {
		return false, err
	}
	b, ok := <-w.batches
	if !ok {
		return false, nil
	}
	if err := b.commit(tx); err != nil {
		return false, err
	}
	w.done <- nil
	return b.more, nil
}

// commit hands over the executed batch; wait returns the result of its commit.
func (w *batchWriter) commit(commit func(kv.TemporalRwTx) error, more bool) {
	w.batches <- batchCommit{commit: commit, more: more}
}

func (w *batchWriter) wait() error {
	if err, ok := <-w.done; ok {
		return err
	}
	return errBatchWriterStopped
}

// stop cancels a prune in progress, rolls back the write tx of a batch that was not handed over and waits for the
// writer to exit. A batch already handed over still commits.
func (w *batchWriter) stop() {
	w.cancel()
	close(w.batches)
	for range w.done {
	}
}
