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
// first, then calls pruned, so the batch's read txs reopen and MDBX can reuse the freed pages. Then it opens the batch's write tx and flushes into it the writes
// that the exec loop and the commitment calculator hand off; the batch commits in that tx, once, at its end. MDBX
// binds a write tx to its OS thread, so the commit runs on the writer's goroutine.
type startupWriter struct {
	commit   chan func(kv.TemporalRwTx) error
	done     chan error
	cancel   context.CancelFunc
	handOffs handOffs
}

// handOffs are the channels of SharedDomains.SetBufferedOut. Each has one sender, so the writes on one channel flush
// in the order they were handed off.
type handOffs struct{ buffered, commitment <-chan kv.BufferedWrites }

func startWriter(ctx context.Context, db kv.TemporalRwDB, prune func(context.Context, kv.RwTx) error, pruned func(), handOffs handOffs) *startupWriter {
	ctx, cancel := context.WithCancel(ctx)
	w := &startupWriter{commit: make(chan func(kv.TemporalRwTx) error), done: make(chan error, 1), cancel: cancel, handOffs: handOffs}
	go func() { w.done <- w.run(ctx, db, prune, pruned) }()
	return w
}

func (w *startupWriter) run(ctx context.Context, db kv.TemporalRwDB, prune func(context.Context, kv.RwTx) error, pruned func()) error {
	if err := pruneAndCommit(ctx, db, prune); err != nil {
		return fmt.Errorf("prune: %w", err)
	}
	pruned()
	tx, err := db.BeginTemporalRw(ctx) //nolint:gocritic
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for {
		var b kv.BufferedWrites
		select {
		case b = <-w.handOffs.buffered:
		case b = <-w.handOffs.commitment:
		case commit := <-w.commit:
			// The exec loop and the calculator are done: writes they handed off last are older than the batch's own.
			for _, queued := range []<-chan kv.BufferedWrites{w.handOffs.buffered, w.handOffs.commitment} {
				select {
				case b := <-queued:
					if err := flush(ctx, tx, b); err != nil {
						return err
					}
				default:
				}
			}
			return commit(tx)
		case <-ctx.Done():
			return ctx.Err()
		}
		if err := flush(ctx, tx, b); err != nil {
			return err
		}
	}
}

func flush(ctx context.Context, tx kv.RwTx, b kv.BufferedWrites) error {
	if err := b.Flush(ctx, tx); err != nil {
		return fmt.Errorf("flush: %w", err)
	}
	return nil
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
	defer w.dropBuffered()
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
	w.dropBuffered()
}

// dropBuffered closes writes the writer ended without flushing. Call it once the exec loop and the writer are done.
func (w *startupWriter) dropBuffered() {
	for _, queued := range []<-chan kv.BufferedWrites{w.handOffs.buffered, w.handOffs.commitment} {
		select {
		case b := <-queued:
			b.Close()
		default:
		}
	}
}
