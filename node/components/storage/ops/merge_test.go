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

package ops

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

type fakeMerger struct {
	ran     atomic.Int32
	release chan struct{}
	entered chan struct{}
}

func newFakeMerger() *fakeMerger {
	return &fakeMerger{release: make(chan struct{}), entered: make(chan struct{}, 1)}
}

// MergeLoop ignores cancellation until released: a real merge finishes the
// file it is writing before it looks at the context again.
func (f *fakeMerger) MergeLoop(context.Context) error {
	f.ran.Add(1)
	select {
	case f.entered <- struct{}{}:
	default:
	}
	<-f.release
	return nil
}

func TestMerge_RunsThePassUnderAnIssuedMergerIdentity(t *testing.T) {
	inv := snapshot.NewInventory()
	merger := newFakeMerger()
	close(merger.release)

	m := NewMerge(inv, merger, log.New())
	require.NoError(t, m.Start(context.Background()))
	t.Cleanup(func() { _ = m.Close() })

	select {
	case <-merger.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("merge pass never ran")
	}

	require.Equal(t, snapshot.Merger, m.Actor().Role(),
		"the component acts as the merger")
	require.NotEqual(t, snapshot.ActorID{}, m.Actor(),
		"the identity must be one the inventory issued, not a zero value")
}

func TestMerge_CloseWaitsForThePassToFinish(t *testing.T) {
	merger := newFakeMerger()
	m := NewMerge(snapshot.NewInventory(), merger, log.New())
	require.NoError(t, m.Start(context.Background()))

	select {
	case <-merger.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("merge pass never ran")
	}

	closed := make(chan struct{})
	go func() {
		_ = m.Close()
		close(closed)
	}()

	select {
	case <-closed:
		t.Fatal("Close returned while the merge pass was still running")
	case <-time.After(150 * time.Millisecond):
	}

	close(merger.release)
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return after the merge pass finished")
	}
}

func TestMerge_WithoutAnInventoryTheComponentClaimsNobody(t *testing.T) {
	merger := newFakeMerger()
	close(merger.release)

	m := NewMerge(nil, merger, log.New())
	require.NoError(t, m.Start(context.Background()))
	t.Cleanup(func() { _ = m.Close() })

	require.Equal(t, snapshot.ActorID{}, m.Actor(),
		"no inventory, no issued identity")
}
