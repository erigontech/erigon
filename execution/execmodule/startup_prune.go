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

	"github.com/erigontech/erigon/db/kv"
)

// startupPrune prunes in its own write tx while a startup batch executes over a read-only tx. MDBX allows one write tx
// at a time, so the batch opens its write tx only after the prune has committed.
type startupPrune struct {
	done   chan error
	cancel context.CancelFunc
}

func startPrune(ctx context.Context, db kv.TemporalRwDB, prune func(context.Context, kv.RwTx) error) *startupPrune {
	ctx, cancel := context.WithCancel(ctx)
	p := &startupPrune{done: make(chan error, 1), cancel: cancel}
	go func() { p.done <- pruneAndCommit(ctx, db, prune) }()
	return p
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

// wait returns the result of the prune. Call wait or stop once. It does not cancel the context: block retirement
// started by the prune keeps running on it.
func (p *startupPrune) wait() error {
	return <-p.done
}

// stop cancels the prune and waits for it to end.
func (p *startupPrune) stop() {
	p.cancel()
	<-p.done
}
