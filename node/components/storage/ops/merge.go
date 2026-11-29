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

// Package ops holds one component per storage operation. A component owns
// the operation's goroutines and the identity its work is recorded under,
// so what an operation produced is answered by the thing that ran it
// rather than inferred from a notification that names only file paths.
package ops

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// Merger runs one pass of state-file consolidation and returns when there
// is nothing further to merge.
type Merger interface {
	MergeLoop(ctx context.Context) error
}

// Merge owns the merge operation: its goroutine and the identity its
// output is recorded under.
type Merge struct {
	merger Merger
	actor  snapshot.ActorID
	log    log.Logger

	mu      sync.Mutex
	started bool
	cancel  context.CancelFunc
	done    chan struct{}
}

// NewMerge returns an unstarted component. The inventory issues the
// identity; without one the component claims nobody, which is what tools
// and tests that build half the storage stack should record.
func NewMerge(inv *snapshot.Inventory, merger Merger, logger log.Logger) *Merge {
	m := &Merge{merger: merger, log: logger}
	if m.log == nil {
		m.log = log.Root()
	}
	if inv != nil {
		m.actor = inv.IssueActor(snapshot.Merger, "merge")
	}
	return m
}

// Actor is the identity this component records its work under.
func (m *Merge) Actor() snapshot.ActorID { return m.actor }

// Start runs a merge pass in the background. The pass ends on its own
// once nothing is left to merge; Close ends it sooner.
func (m *Merge) Start(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.started {
		return errors.New("merge component already started")
	}
	if m.merger == nil {
		return fmt.Errorf("merge component: no merger")
	}

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	m.cancel, m.done, m.started = cancel, done, true

	go func() {
		defer close(done)
		if err := m.merger.MergeLoop(runCtx); err != nil && !errors.Is(err, context.Canceled) {
			m.log.Error("[storage-ops] merge", "actor", m.actor, "err", err)
		}
	}()
	return nil
}

// Close ends the merge pass and returns once it has stopped. Nothing may
// rewrite the bytes of a file something else holds open, so the caller
// needs this to be a drain, not a signal.
func (m *Merge) Close() error {
	m.mu.Lock()
	if !m.started {
		m.mu.Unlock()
		return nil
	}
	cancel, done := m.cancel, m.done
	m.started, m.cancel, m.done = false, nil, nil
	m.mu.Unlock()

	cancel()
	<-done
	return nil
}
