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

package v3

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/internal/commitmenttest/runner"
)

func TestStorageWorkerCountHonoursTheCap(t *testing.T) {
	require.Equal(t, 16*storageOversubscribe, storageWorkerCount(0, 16, 0), "no cap: procs oversubscribed")
	require.Equal(t, 15, storageWorkerCount(0, 16, 15), "the cap bounds the oversubscribed count")
	require.Equal(t, 4, storageWorkerCount(4, 16, 15), "explicit workers below the cap")
	require.Equal(t, 2, storageWorkerCount(4, 16, 2), "the cap bounds explicit workers")
}

type waitingStorageContext struct {
	commitment.PatriciaContext
	ctx      context.Context
	released chan struct{}
	account  bool
}

func (c *waitingStorageContext) Branch(key []byte) ([]byte, kv.Step, error) {
	if key[0] == tagStorageNode {
		select {
		case <-c.released:
		case <-c.ctx.Done():
			return nil, 0, c.ctx.Err()
		}
	} else {
		c.account = true
	}
	return c.PatriciaContext.Branch(key)
}

func TestAccountFoldWorkerContexts(t *testing.T) {
	var seed, update, split commitment.Feed
	account := func(first, second byte, nonce uint64) commitment.FeedAccount {
		return commitment.FeedAccount{Hash: [32]byte{first, second}, Update: &commitment.Update{Flags: commitment.NonceUpdate, Nonce: nonce}}
	}
	for i := range byte(16) {
		nib := i << 4
		seed.Accounts = append(seed.Accounts, account(nib, 0, 1), account(nib, 0x10, 1), account(nib+1, 0, 1))
		update.Accounts = append(update.Accounts, account(nib, 0, 2))
		split.Accounts = append(split.Accounts, account(nib+1, 0x10, 3))
	}
	for _, feed := range []*commitment.Feed{&seed, &update, &split} {
		feed.Keys = len(feed.Accounts)
	}
	seedTrie := func(t *testing.T) (*Trie, *runner.Memory) {
		t.Helper()
		mem := runner.NewMemory(runner.ContextSpec{Borrowed: true, CheckPrevious: true})
		tr := newFactoryTrie(1, mem, nil)
		t.Cleanup(tr.Release)
		_, err := tr.ProcessFeed(t.Context(), &seed, nil)
		require.NoError(t, err)
		tr.SetDeferCommitmentUpdates(true)
		return tr, mem
	}
	run := func(t *testing.T, workers int, feed *commitment.Feed) ([]byte, []commitment.BranchDelta, int32) {
		t.Helper()
		tr, mem := seedTrie(t)
		var opens, closes, reads atomic.Int32
		tr.scheduleWorkers = workers
		tr.SetTrieContextFactory(func(ctx context.Context) (commitment.PatriciaContext, func()) {
			opens.Add(1)
			reader, _ := mem.Open(ctx)
			return failAfterReads{PatriciaContext: reader, reads: &reads, after: 16, err: errors.New("extra branch read")}, func() { closes.Add(1) }
		})
		root, err := tr.ProcessFeed(t.Context(), feed, nil)
		require.NoError(t, err)
		if workers > 1 {
			require.Equal(t, int32(16), reads.Load())
		}
		require.Equal(t, opens.Load(), closes.Load())
		return root, slices.Concat(tr.TakeDeferredDeltas()...), opens.Load()
	}
	for _, tc := range []struct {
		name    string
		feed    *commitment.Feed
		workers int
		passes  int
	}{
		{"loaded", &update, 16, 1},
		{"reuse", &update, 2, 1},
		{"split", &split, 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, deltas, _ := run(t, 1, tc.feed)
			root, got, calls := run(t, tc.workers, tc.feed)
			require.Equal(t, want, root)
			require.NotEmpty(t, deltas)
			require.Equal(t, deltas, got)
			require.Positive(t, calls)
			require.LessOrEqual(t, calls, int32(tc.workers*tc.passes))
		})
	}
	t.Run("split_read_error", func(t *testing.T) {
		tr, mem := seedTrie(t)
		want := errors.New("previous branch read failed")
		var opens, closes atomic.Int32
		tr.scheduleWorkers = 2
		tr.SetTrieContextFactory(func(context.Context) (commitment.PatriciaContext, func()) {
			opens.Add(1)
			return failingReadContext{PatriciaContext: mem, err: want}, func() { closes.Add(1) }
		})
		_, err := tr.ProcessFeed(t.Context(), &split, nil)
		require.ErrorIs(t, err, want)
		require.Empty(t, tr.TakeDeferredDeltas())
		require.Equal(t, opens.Load(), closes.Load())
		require.LessOrEqual(t, opens.Load(), int32(4))
	})
	t.Run("release_before_storage_wait", func(t *testing.T) {
		tr, mem := seedTrie(t)
		released := make(chan struct{})
		var opens atomic.Int32
		tr.scheduleWorkers = 2
		tr.SetTrieContextFactory(func(ctx context.Context) (commitment.PatriciaContext, func()) {
			opens.Add(1)
			reader, _ := mem.Open(ctx)
			worker := &waitingStorageContext{PatriciaContext: reader, ctx: ctx, released: released}
			return worker, func() {
				if worker.account {
					close(released)
				}
			}
		})
		dirty := account(0x11, 0, 2)
		dirty.Slots = []commitment.FeedSlot{{Hash: [32]byte{1}, Value: []byte{1}}}
		feed := commitment.Feed{Accounts: []commitment.FeedAccount{account(1, 0x10, 3), dirty}, Keys: 3}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_, err := tr.ProcessFeed(ctx, &feed, nil)
		require.NoError(t, err)
		require.LessOrEqual(t, opens.Load(), int32(4))
	})
}

func TestStorageFoldWorkerContexts(t *testing.T) {
	var paths [][]byte
	for nib := range byte(16) {
		paths = append(paths, slotPath(nib, 1), slotPath(nib, 2))
	}
	task := storageTaskFor([32]byte{1}, storageOps(paths))
	serial := newMockContext()
	want, parts, err := runStorageTaskWithPlan(t.Context(), serial, task, foldPlan{})
	require.NoError(t, err)
	for _, full := range []bool{false, true} {
		var opens, closes atomic.Int32
		factory := func(ctx context.Context) (commitment.PatriciaContext, func()) {
			opens.Add(1)
			cleanup := func() { closes.Add(1) }
			if !kv.IsNonBlockingAcquire(ctx) {
				t.Error("nested worker requested a blocking read")
			}
			if full {
				return nil, cleanup
			}
			return newMockContext(), cleanup
		}
		plan := foldPlan{ctx: t.Context(), factory: factory, workers: 2, tryAcquire: true, fanOutMin: 1}
		caller := newMockContext()
		root, got, err := runStorageTaskWithPlan(t.Context(), caller, task, plan)
		require.NoError(t, err)
		require.Equal(t, want, root)
		require.Equal(t, slices.Concat(parts...), slices.Concat(got...))
		require.Equal(t, opens.Load(), closes.Load())
		require.Positive(t, opens.Load())
		if full {
			require.Equal(t, serial.branchCalls, caller.branchCalls)
		} else {
			require.Len(t, caller.branchCalls, 1)
			require.LessOrEqual(t, opens.Load(), int32(2*plan.workers))
		}
	}
}

func TestFoldWorkerCleanupOnError(t *testing.T) {
	want := errors.New("worker failed")
	var opens, closes atomic.Int32
	plan := foldPlan{ctx: t.Context(), workers: 2, factory: func(context.Context) (commitment.PatriciaContext, func()) {
		opens.Add(1)
		return newMockContext(), func() { closes.Add(1) }
	}}
	err := plan.run(newMockContext(), []int{0, 1, 2, 3}, func(_ commitment.PatriciaContext, k, _ int) error {
		if k == 2 {
			return want
		}
		return nil
	})
	require.ErrorIs(t, err, want)
	require.Equal(t, opens.Load(), closes.Load())
	require.LessOrEqual(t, opens.Load(), int32(plan.workers))
}
