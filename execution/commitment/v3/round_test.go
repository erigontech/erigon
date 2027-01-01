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
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	keccak "github.com/erigontech/fastkeccak"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/internal/commitmenttest"
	"github.com/erigontech/erigon/internal/commitmenttest/runner"
)

func TestPartition(t *testing.T) {
	path := func(n byte) []byte { return commitmenttest.Path(nil, n) }
	nonce := &commitment.Update{Flags: commitment.NonceUpdate, Nonce: 7}
	deleted := &commitment.Update{Flags: commitment.DeleteUpdate}
	for _, tc := range []struct {
		name     string
		stream   []phaseAInput
		accounts []accountEntry
		slots    int
		wipe     bool
	}{
		{"E34/PartitionStoragePrefixAndAccounts", []phaseAInput{
			{hashedKey: append(path(1), path(3)...), update: storageUpdate([]byte{1})},
			{hashedKey: append(path(1), path(4)...), update: storageUpdate([]byte{2})},
			{hashedKey: path(1), update: nonce},
			{hashedKey: path(2)},
		}, []accountEntry{{hashedKey: path(1), update: &commitment.Update{Flags: commitment.NonceUpdate, Nonce: 7}, storageIndex: 0}, {hashedKey: path(2), storageIndex: -1}}, 2, false},
		{"E34/PhaseAStorageOnlyUpdateKeepsAccountEntrySeparate", []phaseAInput{{hashedKey: append(path(9), path(2)...), update: storageUpdate([]byte{0xaa})}}, []accountEntry{{hashedKey: path(9), storageIndex: 0}}, 1, false},
		{"E35/PartitionAccountDeleteCreatesWipeJob", []phaseAInput{{hashedKey: path(3), update: deleted}}, []accountEntry{{hashedKey: path(3), update: &commitment.Update{Flags: commitment.DeleteUpdate}, storageIndex: -1}}, 0, true},
		{"E35/PartitionDeleteWithStorageWriteStillWipes", []phaseAInput{{hashedKey: path(4), update: deleted}, {hashedKey: append(path(4), path(5)...), update: storageUpdate([]byte{1})}}, []accountEntry{{hashedKey: path(4), update: &commitment.Update{Flags: commitment.DeleteUpdate}, storageIndex: 0}}, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage, accounts := partition(tc.stream)
			require.Equal(t, tc.accounts, accounts)
			require.Len(t, storage, 1)
			require.Len(t, storage[0].entries, tc.slots)
			require.Equal(t, tc.wipe, storage[0].wipe)
			require.Equal(t, PackPath(tc.accounts[0].hashedKey, nil), storage[0].addrHash[:])
		})
	}
	t.Run("E35/DeleteThenWriteClearsWipe", func(t *testing.T) {
		PartitionWipeCase(t, false, func(updates *commitment.Updates) {
			addr := string(bytes.Repeat([]byte{0xe5}, 20))
			for _, op := range []commitmenttest.Op{{Delete: true}, {Account: &commitmenttest.AccountValue{Fields: commitmenttest.BalanceField}}} {
				updates.TouchPlainKeyDirect(addr, runner.Update(op))
			}
		})
	})
	t.Run("EmptyStorageUpdateIsInvalid", func(t *testing.T) {
		p := &partitioner{}
		err := p.add(append(path(1), path(2)...), &commitment.Update{})
		require.ErrorIs(t, err, errPhaseAUpdate)
	})
	t.Run("OversizedStorageLenIsInvalid", func(t *testing.T) {
		p := &partitioner{}
		err := p.add(append(path(1), path(2)...), &commitment.Update{Flags: commitment.StorageUpdate, StorageLen: 33})
		require.ErrorIs(t, err, errPhaseAUpdate)
	})
	t.Run("E34/E63/PartitionFeedMatchesSerialPartition", func(t *testing.T) {
		items := make([]feedEntry, 0, hashParallelMin*3)
		for i := range hashParallelMin {
			addr := commitmenttest.Key(commitmenttest.KeySpec{Kind: "bench-address", Size: 20}, i)
			op := commitmenttest.Op{Key: addr, Account: &commitmenttest.AccountValue{Fields: commitmenttest.BalanceField}, Delete: i%7 == 0}
			items = append(items, feedEntry{plainKey: string(op.Key), update: runner.Update(op)})
			for j := range i % 4 {
				key := append(bytes.Clone(addr), commitmenttest.Key(commitmenttest.KeySpec{Kind: "bench-slot", Size: 32}, i*8+j)...)
				items = append(items, feedEntry{plainKey: string(key), update: runner.Update(commitmenttest.Op{Storage: []byte{}})})
			}
		}
		hashFeed(items, 1)
		sorted := slices.Clone(items)
		slices.SortFunc(sorted, compareFeed)
		serial := &partitioner{}
		for _, e := range sorted {
			require.NoError(t, serial.add(e.hashedKey, e.update))
		}
		wantStorage, wantAccounts := serial.done()
		gotStorage, gotAccounts, seen, err := partitionFeed(slices.Clone(items), 8)
		require.NoError(t, err)
		require.Equal(t, len(items), seen)
		require.Len(t, gotAccounts, len(wantAccounts))
		for i, want := range wantAccounts {
			require.Equal(t, want.hashedKey, gotAccounts[i].hashedKey)
			require.Equal(t, want.storageIndex >= 0, gotAccounts[i].storageIndex >= 0)
			if task := gotAccounts[i].storageIndex; task >= 0 {
				require.Equal(t, hashAddressPath(want.hashedKey), gotStorage[task].addrHash)
			}
			require.Same(t, want.update, gotAccounts[i].update)
		}
		byAddr := func(tasks []storageTask) map[[32]byte]storageTask {
			out := make(map[[32]byte]storageTask, len(tasks))
			for _, task := range tasks {
				out[task.addrHash] = task
			}
			return out
		}
		want, got := byAddr(wantStorage), byAddr(gotStorage)
		require.Len(t, gotStorage, len(wantStorage))
		require.Len(t, got, len(want))
		for addr, w := range want {
			g := got[addr]
			require.Equal(t, w.wipe, g.wipe)
			require.Len(t, g.entries, len(w.entries))
			for i := range w.entries {
				require.Equal(t, w.entries[i].path, g.entries[i].path)
			}
		}
	})
}

func TestStorageTransitions(t *testing.T) {
	path := func(first, fill byte) []byte { return commitmenttest.Path([]byte{first}, fill) }
	put := func(p []byte, value byte) commitmenttest.Op { return commitmenttest.Op{Key: p, Storage: []byte{value}} }
	del := commitmenttest.DeleteAt
	for _, live := range []bool{false, true} {
		t.Run(fmt.Sprintf("split-extension-live=%v", live), func(t *testing.T) {
			ctx := runner.NewMemory(runner.ContextSpec{Borrowed: true, ForbidStateReads: true})
			addr := [32]byte{0x35}
			seed := storageOps([][]byte{slotPath(3, 5, 1), slotPath(3, 5, 8, 0), slotPath(3, 5, 8, 1)})
			storageRound(t, ctx, addr, seed)
			key := StorageNodeKey(addr, []byte{3, 5}, nil)
			require.NotEmpty(t, ctx.Records()[string(key)])
			ops := []commitmenttest.Op{del(slotPath(3, 5, 1)), put(slotPath(3, 9), 9)}
			if live {
				ops = append(ops[:1], put(slotPath(3, 5, 2), 2), ops[1])
			}
			root, parts, err := runStorageTaskWithPlan(t.Context(), ctx, storageTaskFor(addr, ops), foldPlan{})
			require.NoError(t, err)
			for _, part := range parts {
				for _, delta := range part {
					if live && bytes.Equal(delta.Key, key) {
						require.NotEmpty(t, delta.Data, "live record must not be tombstoned")
					}
				}
			}
			require.NoError(t, applyDeltas(parts, ctx.PutBranch, nil))
			if live {
				require.NotEmpty(t, ctx.Records()[string(key)])
			} else {
				require.Empty(t, ctx.Records()[string(key)])
			}
			state := make(commitmenttest.State)
			state.Apply(seed)
			state.Apply(ops)
			requireStorageState(t, ctx, addr, state)
			fresh := runner.NewMemory(runner.ContextSpec{})
			require.Equal(t, storageRound(t, fresh, addr, state.Ops()), root)
			requireLiveRecords(t, fresh.Records(), ctx.Records(), "split extension")
		})
	}
	for _, tc := range []struct {
		name     string
		addr     byte
		rounds   [][]commitmenttest.Op
		forms    []string
		relation string
		value    []byte
	}{
		{"E36/leaf-branch-leaf-empty", 0x42, [][]commitmenttest.Op{{put(path(1, 2), 1)}, {put(path(1, 3), 2)}, {del(path(1, 3))}, {del(path(1, 2))}}, []string{"leaf", "branch", "leaf", "empty"}, "", nil},
		{"E38/absent-delete", 0, [][]commitmenttest.Op{{del(path(1, 2))}}, []string{"missing"}, "", nil},
		{"E38/colliding-delete", 0x42, [][]commitmenttest.Op{{put(path(0, 5), 1), put(path(1, 2), 2)}, {del(path(1, 3))}}, nil, "equal", nil},
		{"E36/E56/batch-independent", 0x91, [][]commitmenttest.Op{{put(path(4, 5), 1)}, {put(path(6, 7), 2)}}, nil, "bulk", nil},
		{"E35/delete-rewrite", 0x37, [][]commitmenttest.Op{{put(path(8, 9), 0x11)}, {del(path(8, 9)), put(path(8, 9), 0x22)}}, nil, "different", []byte{0x22}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := runner.NewMemory(runner.ContextSpec{Borrowed: true, ForbidStateReads: true})
			addr := [32]byte{tc.addr}
			state := make(commitmenttest.State)
			var first, root [32]byte
			for i, ops := range tc.rounds {
				root = storageRound(t, ctx, addr, ops)
				state.Apply(ops)
				requireStorageState(t, ctx, addr, state)
				if i == 0 {
					first = root
				}
				if len(tc.forms) == 0 {
					continue
				}
				data, exists := ctx.Records()[string(StorageNodeKey(addr, nil, nil))]
				switch tc.forms[i] {
				case "missing":
					require.False(t, exists)
					require.Empty(t, data)
				case "empty":
					require.True(t, exists)
					require.Empty(t, data)
				default:
					require.NotEqual(t, empty.RootHash, root)
					require.NoError(t, Validate(data, 0))
					require.Equal(t, tc.forms[i] == "leaf", Record{data: data}.isLeafRoot())
				}
			}
			switch tc.relation {
			case "equal":
				require.Equal(t, first, root)
			case "different":
				require.NotEqual(t, first, root)
			case "bulk":
				bulk := runner.NewMemory(runner.ContextSpec{})
				require.Equal(t, storageRound(t, bulk, addr, state.Ops()), root)
				key := StorageNodeKey(addr, nil, nil)
				require.Equal(t, bulk.Records()[string(key)], ctx.Records()[string(key)])
			}
			if tc.value != nil {
				require.Equal(t, tc.value, ctx.Records()[string(StorageNodeKey(addr, nil, nil))][34:])
			}
		})
	}
	for _, tc := range []struct {
		name     string
		addr     byte
		paths    [][]byte
		drop     []int
		reinsert bool
	}{
		{"E36/delete/sole sibling leaves", 0x5a, [][]byte{slotPath(0), slotPath(1)}, []int{1}, false},
		{"E36/delete/collapse nested branch", 0x5a, [][]byte{slotPath(1, 2, 3), slotPath(1, 2, 4), slotPath(9)}, []int{1}, false},
		{"E36/delete/drop middle of three", 0x5a, [][]byte{slotPath(1), slotPath(2), slotPath(3)}, []int{1}, false},
		{"E36/delete/drop one of deep pair", 0x5a, [][]byte{slotPath(5, 5, 1), slotPath(5, 5, 2), slotPath(5, 6)}, []int{0}, false},
		{"E36/delete/drop deep pair, keep far leaf", 0x5a, [][]byte{slotPath(5, 5, 1), slotPath(5, 5, 2), slotPath(5, 6)}, []int{0, 1}, false},
		{"E36/delete/drop deep pair, two far leaves", 0x5a, [][]byte{slotPath(5, 5, 1), slotPath(5, 5, 2), slotPath(5, 6), slotPath(8)}, []int{0, 1}, false},
		{"E36/delete/drop deep pair, no far leaf", 0x5a, [][]byte{slotPath(5, 5, 1), slotPath(5, 5, 2)}, []int{0, 1}, false},
		{"E36/delete/drop all but one", 0x5a, [][]byte{slotPath(7), slotPath(8), slotPath(9)}, []int{0, 2}, false},
		{"E35/E36/reinsert", 0x7c, [][]byte{slotPath(2), slotPath(3, 1), slotPath(3, 2)}, []int{1}, true},
		{"E36/E59/exact-paths/2", 0x42, [][]byte{slotPath(5, 5, 1), slotPath(5, 6)}, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := [32]byte{tc.addr}
			ctx := runner.NewMemory(runner.ContextSpec{Borrowed: true, ForbidStateReads: true})
			ops := storageOps(tc.paths)
			before := storageRound(t, ctx, addr, ops)
			records := liveStorageRecords(ctx.Records())
			state := make(commitmenttest.State)
			state.Apply(ops)
			requireStorageState(t, ctx, addr, state)
			if tc.drop == nil {
				return
			}
			deletes := make([]commitmenttest.Op, len(tc.drop))
			for i, at := range tc.drop {
				deletes[i] = del(tc.paths[at])
			}
			root := storageRound(t, ctx, addr, deletes)
			state.Apply(deletes)
			requireStorageState(t, ctx, addr, state)
			if tc.reinsert {
				root = storageRound(t, ctx, addr, []commitmenttest.Op{ops[tc.drop[0]]})
				require.Equal(t, before, root)
				require.Equal(t, records, liveStorageRecords(ctx.Records()))
			} else {
				fresh := runner.NewMemory(runner.ContextSpec{})
				require.Equal(t, storageRound(t, fresh, addr, state.Ops()), root)
				requireLiveRecords(t, fresh.Records(), ctx.Records(), tc.name)
			}
		})
	}
}

func TestStorageWipe(t *testing.T) {
	for _, tc := range []struct {
		name       string
		addr       byte
		paths      [][]byte
		minRecords int
		borrowed   bool
	}{
		{"E37/E39/masks", 0xa1, [][]byte{commitmenttest.Path([]byte{2, 3}, 4), commitmenttest.Path([]byte{2, 5}, 6)}, 2, false},
		{"E37/missing", 0xb2, nil, 0, false},
		{"E33/E37/aliasing", 0xd4, [][]byte{
			commitmenttest.Path([]byte{1, 1}, 4), commitmenttest.Path([]byte{1, 2}, 4),
			commitmenttest.Path([]byte{1, 3}, 4), commitmenttest.Path([]byte{1, 4}, 4),
			commitmenttest.Path([]byte{5, 7, 1}, 6), commitmenttest.Path([]byte{5, 7, 2}, 6),
		}, 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := [32]byte{tc.addr}
			ctx := newMockContext()
			if tc.paths != nil {
				ops := make([]commitmenttest.Op, len(tc.paths))
				for i, path := range tc.paths {
					size := 1
					if tc.borrowed {
						size = 32
					}
					ops[i] = commitmenttest.Op{Key: path, Storage: bytes.Repeat([]byte{byte(i + 1)}, size)}
				}
				storageRound(t, ctx, addr, ops)
			}
			before := slices.Collect(maps.Keys(ctx.branches))
			require.GreaterOrEqual(t, len(before), tc.minRecords)
			ctx.branchCalls, ctx.accountCalls, ctx.storageCalls = nil, 0, 0
			if tc.borrowed {
				ctx.branchBuf = make([]byte, 0, 4096)
			}
			_, err := runStorageTask(ctx, storageTask{addrHash: addr, wipe: true})
			require.NoError(t, err)
			for _, key := range before {
				require.Contains(t, ctx.branches, key)
				require.Empty(t, ctx.branches[key], "record %x survived the wipe", key)
			}
			require.Zero(t, ctx.accountCalls)
			require.Zero(t, ctx.storageCalls)
			if tc.paths == nil {
				require.Empty(t, ctx.branches)
			} else {
				require.Contains(t, ctx.branches, string(StorageNodeKey(addr, nil, nil)))
				require.NotEmpty(t, ctx.branchCalls)
			}
		})
	}
	t.Run("missing-child", func(t *testing.T) {
		addr := [32]byte{1}
		ctx := newMockContext()
		storageRound(t, ctx, addr, storageOps([][]byte{slotPath(1, 2), slotPath(1, 3), slotPath(8, 2)}))
		childKey := string(StorageNodeKey(addr, []byte{1}, nil))
		require.NotEmpty(t, ctx.branches[childKey])
		delete(ctx.branches, childKey)
		_, err := runStorageTask(ctx, storageTask{addrHash: addr, wipe: true})
		require.ErrorIs(t, err, errWipeRecord)
	})
	t.Run("E25/E37/malformed-child", func(t *testing.T) {
		var address [32]byte
		address[0] = 0xc3
		root := fork(nil)
		root.setStoredChild(2, bytes.Repeat([]byte{1}, 32), nil)
		root.setStoredChild(3, bytes.Repeat([]byte{2}, 32), nil)
		ctx := newMockContext()
		ctx.branches[string(StorageNodeKey(address, nil, nil))] = encodeRecord(root, 0, nil)
		ctx.branches[string(StorageNodeKey(address, []byte{2}, nil))] = []byte{recordFormat}

		_, err := runStorageTask(ctx, storageTask{addrHash: address, wipe: true})
		require.ErrorIs(t, err, ErrRecordTruncated)
	})
}

func TestDeletedAccountWipesStorageWrittenInTheSameBatch(t *testing.T) {
	addr := parityAddress(7)
	slotA, slotB := commitmenttest.SlotKey(addr, paritySlot(8)), commitmenttest.SlotKey(addr, paritySlot(9))
	differential(t, commitmenttest.Case{
		ID: "delete-with-slot-write",
		Rounds: [][]commitmenttest.Op{
			{parityAccount(addr, 7), commitmenttest.StorageAt(slotA, 8), commitmenttest.StorageAt(slotB, 9)},
			{commitmenttest.StorageAt(slotA, 80), commitmenttest.DeleteAt(addr)},
			{parityAccount(addr, 70)},
		},
	}, []runner.RunSpec{{Name: "v3", Mode: commitment.ModeCollect, Workers: 1}})
}

type barrierContext struct {
	commitment.PatriciaContext
	arrived bool
	want    int32
	seen    *atomic.Int32
	release chan struct{}
}

func (c *barrierContext) Branch(key []byte) ([]byte, kv.Step, error) {
	if !c.arrived {
		c.arrived = true
		if c.seen.Add(1) == c.want {
			close(c.release)
		}
		select {
		case <-c.release:
		case <-time.After(15 * time.Second):
			return nil, 0, fmt.Errorf("only %d of %d storage workers ever claimed a task", c.seen.Load(), c.want)
		}
	}
	return c.PatriciaContext.Branch(key)
}

type failingReadContext struct {
	commitment.PatriciaContext
	err error
}

func (c failingReadContext) Branch([]byte) ([]byte, kv.Step, error) {
	return nil, 0, c.err
}

func TestScheduling(t *testing.T) {
	storage := benchEntries("storage", 256)
	t.Run("storage_read_error_returns", func(t *testing.T) {
		wantErr := errors.New("storage read failed")
		ctx := newShardedContext()
		trie := newFactoryTrie(2, ctx, func(context.Context) (commitment.PatriciaContext, func()) {
			return failingReadContext{PatriciaContext: ctx, err: wantErr}, nil
		})
		feed := &commitment.Feed{Accounts: []commitment.FeedAccount{
			{Hash: [32]byte{0x10}, Update: testAccountUpdate(commitmenttest.AccountValue{Nonce: 1}), Slots: []commitment.FeedSlot{{Hash: [32]byte{1}, Value: []byte{1}}}},
			{Hash: [32]byte{0x80}, Update: testAccountUpdate(commitmenttest.AccountValue{Nonce: 2})},
		}}
		done := make(chan error, 1)
		go func() {
			_, err := trie.ProcessFeed(t.Context(), feed, nil)
			done <- err
		}()
		var err error
		var returned bool
		select {
		case err = <-done:
			returned = true
		case <-time.After(5 * time.Second):
		}
		require.True(t, returned, "ProcessFeed must return the storage read error within 5s")
		require.ErrorIs(t, err, wantErr)
		trie.Release()
	})
	t.Run("account_root_read_error_cancels_storage", func(t *testing.T) {
		wantErr := errors.New("account root read failed")
		trie := newFactoryTrie(2, failingReadContext{PatriciaContext: newShardedContext(), err: wantErr}, func(ctx context.Context) (commitment.PatriciaContext, func()) {
			<-ctx.Done()
			return nil, nil
		})
		feed := &commitment.Feed{Accounts: []commitment.FeedAccount{
			{Hash: [32]byte{0x10}, Update: testAccountUpdate(commitmenttest.AccountValue{Nonce: 1}), Slots: []commitment.FeedSlot{{Hash: [32]byte{1}, Value: []byte{1}}}},
		}}
		done := make(chan error, 1)
		go func() {
			_, err := trie.ProcessFeed(t.Context(), feed, nil)
			done <- err
		}()
		select {
		case err := <-done:
			require.ErrorIs(t, err, wantErr)
		case <-time.After(5 * time.Second):
			t.Fatal("ProcessFeed must cancel the storage phase on an account root read error")
		}
		trie.Release()
	})
	t.Run("account_plan_read_error_cancels_storage", func(t *testing.T) {
		wantErr := errors.New("account child read failed")
		seeded := newShardedContext()
		runV3(t, seeded, v3Config{}, storage)
		var reads atomic.Int32
		main := failAfterReads{PatriciaContext: seeded, reads: &reads, after: 1, err: wantErr}
		trie := newFactoryTrie(2, main, func(ctx context.Context) (commitment.PatriciaContext, func()) {
			<-ctx.Done()
			return nil, nil
		})
		feed := &commitment.Feed{Accounts: []commitment.FeedAccount{
			{Hash: [32]byte{0x10}, Update: testAccountUpdate(commitmenttest.AccountValue{Nonce: 1}), Slots: []commitment.FeedSlot{{Hash: [32]byte{1}, Value: []byte{1}}}},
		}}
		done := make(chan error, 1)
		go func() {
			_, err := trie.ProcessFeed(t.Context(), feed, nil)
			done <- err
		}()
		select {
		case err := <-done:
			require.ErrorIs(t, err, wantErr)
		case <-time.After(5 * time.Second):
			t.Fatal("ProcessFeed must cancel the storage phase on an account read error")
		}
		trie.Release()
	})
	t.Run("deferred_builds_worker_contexts", func(t *testing.T) {
		_, _, calls := runV3(t, newShardedContext(), v3Config{deferred: true}, storage)
		require.Greater(t, calls, int32(1), "deferred rounds must still build per-worker contexts for the storage phase")
	})

	t.Run("worker_bound_during_trie_process", func(t *testing.T) {
		first := commitment.KeyToHexNibbleHash(parityAddress(0))[0]
		entries := make([]commitmenttest.Op, 0, 16)
		for i := 0; i < 256 && len(entries) < 16; i++ {
			address := parityAddress(i)
			if commitment.KeyToHexNibbleHash(address)[0] != first {
				continue
			}
			entries = append(entries, parityAccount(address, i), commitmenttest.StorageAt(commitmenttest.SlotKey(address, paritySlot(i)), i))
		}
		require.Len(t, entries, 16)
		_, _, calls := runV3(t, newShardedContext(), v3Config{workers: 2}, entries)
		require.Equal(t, int32(2), calls)
	})

	t.Run("storage_phase_spreads_tasks_across_workers", func(t *testing.T) {
		const workers = 4
		var seen atomic.Int32
		release := make(chan struct{})
		runV3(t, newShardedContext(), v3Config{workers: workers, wrap: func(ctx commitment.PatriciaContext) commitment.PatriciaContext {
			return &barrierContext{PatriciaContext: ctx, want: workers, seen: &seen, release: release}
		}}, benchEntries("storage", 2*workers))
	})

	t.Run("storage_phase_worker_contexts", func(t *testing.T) {
		calls := func(tasks []storageTask, workers, fanOutMin int) int32 {
			var calls atomic.Int32
			factory := func(context.Context) (commitment.PatriciaContext, func()) {
				calls.Add(1)
				return newMockContext(), nil
			}
			require.NoError(t, runStoragePhase(context.Background(), newMockContext(), factory, tasks, make([][32]byte, len(tasks)), make([]deltaParts, len(tasks)), workers, fanOutMin, func(int) {})())
			return calls.Load()
		}
		wipes := make([]storageTask, 64)
		for i := range wipes {
			wipes[i].wipe = true
			wipes[i].addrHash[0] = byte(i)
		}
		wide := func() []storageTask {
			task := storageTask{addrHash: [32]byte{1}}
			for i := range 64 {
				path := make([]byte, 64)
				path[0], path[1] = byte(i%16), byte(i/16)
				task.entries = append(task.entries, storageEntry{path: path, value: []byte{byte(i + 1)}})
			}
			return []storageTask{task}
		}
		require.Equal(t, int32(4), calls(wipes, 4, 0))
		require.Equal(t, int32(1), calls(wide(), 2, 1<<20))
		require.Greater(t, calls(wide(), 2, 16), int32(1))
	})

	t.Run("self_extended_whale_matches_serial", func(t *testing.T) {
		addr := [32]byte{0x73}
		seed := storageOps([][]byte{slotPath(3, 5, 1), slotPath(3, 5, 8)})
		paths := make([][]byte, defaultStorageFanOutMin)
		for i := range paths {
			paths[i] = slotPath(byte(i%16), byte(i/16%16), byte(i/256%16), byte(i/4096%16), 9)
		}
		task := storageTaskFor(addr, storageOps(paths))
		serial, parallel := newShardedContext(), newShardedContext()
		storageRound(t, serial, addr, seed)
		storageRound(t, parallel, addr, seed)
		record, _, err := parallel.Branch(StorageNodeKey(addr, nil, nil))
		require.NoError(t, err)
		require.NotEmpty(t, (Record{data: record}).SelfExt())
		want, _, err := runStorageTaskWithPlan(t.Context(), serial, task, foldPlan{})
		require.NoError(t, err)
		roots, parts := make([][32]byte, 1), make([]deltaParts, 1)
		require.NoError(t, runStoragePhase(context.Background(), parallel, parallel.factory, []storageTask{task}, roots, parts, 2, defaultStorageFanOutMin, func(int) {})())
		require.Equal(t, want, roots[0])
	})

	t.Run("field_update_preserves_storage_root", func(t *testing.T) {
		address := parityAddress(3)
		ctx := newShardedContext()
		storageRoot := func() []byte {
			root, err := unfold(ctx, nil, PlaneAccount, nil)
			require.NoError(t, err)
			value, ok, _ := accountLeafAt(root, commitment.KeyToHexNibbleHash(address))
			require.True(t, ok)
			_, _, _, storageRoot, err := decodeAccountLeaf(value)
			require.NoError(t, err)
			return storageRoot
		}
		runV3(t, ctx, v3Config{workers: 1}, []commitmenttest.Op{parityAccount(address, 3), commitmenttest.StorageAt(commitmenttest.SlotKey(address, paritySlot(3)), 3)})
		before := storageRoot()
		runV3(t, ctx, v3Config{workers: 1}, []commitmenttest.Op{{Key: address, Account: &commitmenttest.AccountValue{Fields: commitmenttest.BalanceField, Balance: *uint256.NewInt(99)}}})
		require.Equal(t, before, storageRoot())
	})

	whale := benchAddr(7)
	whaleSeed := []commitmenttest.Op{parityAccount(whale, 7)}
	whaleNext := []commitmenttest.Op{parityAccount(whale, 8)}
	for i := range 5 * defaultStorageFanOutMin {
		slot := commitmenttest.SlotKey(whale, benchSlot(i))
		switch {
		case i >= 4*defaultStorageFanOutMin:
			whaleNext = append(whaleNext, commitmenttest.StorageAt(slot, i))
		case i%3 == 0:
			whaleNext = append(whaleNext, commitmenttest.DeleteAt(slot))
		case i%3 == 1:
			whaleNext = append(whaleNext, commitmenttest.StorageAt(slot, i+1))
		}
		if i < 4*defaultStorageFanOutMin {
			whaleSeed = append(whaleSeed, commitmenttest.StorageAt(slot, i))
		}
	}

	var sparse, dense []int
	for i := 0; len(dense) < 1500 || len(sparse) < 2; i++ {
		h := commitment.KeyToHexNibbleHash(incrAddress(i))
		switch {
		case h[0] > 1:
			if len(dense) < 1500 {
				dense = append(dense, i)
			}
		case h[0] == 0 && len(sparse) == 0:
			sparse = append(sparse, i)
		case h[0] == 0 && len(sparse) == 1 && h[1] == commitment.KeyToHexNibbleHash(incrAddress(sparse[0]))[1] && h[2] != commitment.KeyToHexNibbleHash(incrAddress(sparse[0]))[2]:
			sparse = append(sparse, i)
		}
	}
	groupSeed := make([]commitmenttest.Op, 0, 2*len(dense))
	for _, i := range append(append([]int(nil), dense...), sparse...) {
		groupSeed = append(groupSeed, parityAccount(incrAddress(i), i))
		if i%3 == 0 {
			groupSeed = append(groupSeed, commitmenttest.StorageAt(commitmenttest.SlotKey(incrAddress(i), paritySlot(i)), i))
		}
	}
	groupNext := []commitmenttest.Op{commitmenttest.DeleteAt(incrAddress(sparse[0])), commitmenttest.DeleteAt(incrAddress(dense[3]))}
	for k, i := range dense[10:400] {
		groupNext = append(groupNext, parityAccount(incrAddress(i), i+1))
		if k%4 == 0 {
			groupNext = append(groupNext, commitmenttest.StorageAt(commitmenttest.SlotKey(incrAddress(i), paritySlot(i+7)), i+2))
		}
	}
	for i := 100000; i < 100200; i++ {
		if commitment.KeyToHexNibbleHash(incrAddress(i))[0] > 1 {
			groupNext = append(groupNext, parityAccount(incrAddress(i), i))
		}
	}

	rng := rand.New(rand.NewSource(35))
	diverging := craftKey(rng, 20, []byte{0, (commitment.KeyToHexNibbleHash(incrAddress(sparse[0]))[1] + 1) % 16})
	groupNext = append(groupNext, parityAccount(diverging, 1701))

	for i := range 1200 {
		prefix := []byte{byte(i % 2), 8}
		if prefix[0] == 0 {
			prefix[1] = commitment.KeyToHexNibbleHash(incrAddress(sparse[0]))[1]
		}
		key := craftKey(rng, 20, prefix)
		groupSeed = append(groupSeed, parityAccount(key, i+2000))
		groupNext = append(groupNext, parityAccount(key, i+4000))
	}
	groupNext = append(groupNext, parityAccount(craftKey(rng, 20, []byte{1, 0}), 6000))
	buckets := [][]commitmenttest.Op{benchEntries("storage", 4096)}
	var before, after []commitmenttest.Op
	for i := range 5 {
		addr := craftKey(rng, 20, []byte{byte(min(i, 1)), 2, byte(i)})
		key := commitmenttest.SlotKey(addr, paritySlot(i))
		before = append(before, parityAccount(addr, i+1), commitmenttest.StorageAt(key, i+1))
		op := parityAccount(addr, i+10)
		op.DeleteStorageSubtree = i == 1 || i == 3
		if i == 4 {
			op = commitmenttest.DeleteAt(addr)
		}
		after = append(after, op)
		if i != 1 {
			after = append(after, commitmenttest.StorageAt(key, i+10))
		}
	}

	for _, tc := range []struct {
		name   string
		base   []commitmenttest.Op
		rounds [][]commitmenttest.Op
		a, b   v3Config
	}{
		{"deferred_matches_inline", nil, [][]commitmenttest.Op{storage}, v3Config{}, v3Config{deferred: true}},
		{"feed_serial", nil, buckets, v3Config{workers: 1}, v3Config{workers: 1, feed: true}},
		{"feed_parallel", nil, buckets, v3Config{workers: 1}, v3Config{workers: 4, feed: true}},
		{"feed_wipes", before, [][]commitmenttest.Op{after}, v3Config{workers: 1, deferred: true}, v3Config{workers: 4, feed: true, deferred: true}},
		{"account_fold_parallel_matches_serial", nil, [][]commitmenttest.Op{benchEntries("storage", 512)}, v3Config{workers: 1}, v3Config{workers: 8}},
		{"storage_fan_out_matches_serial", nil, [][]commitmenttest.Op{whaleSeed, whaleNext}, v3Config{workers: 1}, v3Config{workers: 8}},
		{"pipelined_account_groups_match_serial", groupSeed, [][]commitmenttest.Op{groupNext}, v3Config{workers: 1}, v3Config{workers: 4}},
	} {
		t.Run(tc.name, func(t *testing.T) { requireSameRuns(t, tc.base, tc.a, tc.b, tc.rounds...) })
	}
}

type leafRefContext struct {
	*mockContext
	corrupt bool
}

func (c *leafRefContext) LeafRefs(key, data []byte) *commitment.LeafRefs {
	refs, _ := ComputeLeafRefs(key, data)
	if refs != nil && c.corrupt {
		for i := range refs.Refs {
			refs.Refs[i][0] ^= 0xff
		}
	}
	return refs
}

func TestPrefetch(t *testing.T) {
	serial := v3Config{workers: 1}
	seeded := func(t *testing.T, contracts int) (*mockContext, *Trie) {
		seed := make([]commitmenttest.Op, 0, contracts*3)
		for i := range contracts {
			seed = append(seed, parityAccount(benchAddr(i), i))
			for j := range 2 {
				seed = append(seed, commitmenttest.StorageAt(commitmenttest.SlotKey(benchAddr(i), benchSlot(i*2+j)), i+j))
			}
		}
		ctx := newMockContext()
		tr := &Trie{}
		t.Cleanup(tr.Release)
		runV3(t, ctx, v3Config{workers: 1, trie: tr}, seed)
		return ctx, tr
	}

	t.Run("path_covers_round_reads", func(t *testing.T) {
		const contracts = 3000
		ctx, tr := seeded(t, contracts)
		cases := []struct{ account, slot int }{
			{7, 14},
			{1234, 2468},
			{2999, 5998},
			{contracts + 5, 0},
			{11, contracts*2 + 11},
			{contracts + 17, contracts*2 + 17},
		}
		for i := range contracts {
			first, second := keccak.Sum256(benchSlot(i*2)), keccak.Sum256(benchSlot(i*2+1))
			if first[0]>>4 == second[0]>>4 {
				cases = append(cases, struct{ account, slot int }{i, i * 2})
				break
			}
		}
		require.Len(t, cases, 7)
		for _, c := range cases {
			addr, slot := benchAddr(c.account), benchSlot(c.slot)
			addrHash, slotHash := keccak.Sum256(addr), keccak.Sum256(slot)
			prefetched := map[string]bool{}
			read := func(key []byte) []byte {
				prefetched[string(key)] = true
				return ctx.branches[string(key)]
			}
			PrefetchPath(read, addrHash[:], nil)
			PrefetchPath(read, addrHash[:], slotHash[:])

			ctx.branchCalls = nil
			runV3(t, ctx, v3Config{workers: 1, trie: tr}, []commitmenttest.Op{
				parityAccount(addr, c.account+1),
				commitmenttest.StorageAt(commitmenttest.SlotKey(addr, slot), c.slot+5),
			})
			require.NotEmpty(t, ctx.branchCalls)
			for _, key := range ctx.branchCalls {
				require.Truef(t, prefetched[string(key)], "account %d slot %d: round read %x was not prefetched", c.account, c.slot, key)
			}
		}
	})

	t.Run("path_node_keys_cover_flat_reads", func(t *testing.T) {
		const contracts, flatDepth = 3000, 2
		ctx, _ := seeded(t, contracts)
		for _, c := range []struct{ account, slot int }{{7, 14}, {1234, 2468}, {contracts + 5, 0}} {
			addr, slot := benchAddr(c.account), benchSlot(c.slot)
			addrHash, slotHash := keccak.Sum256(addr), keccak.Sum256(slot)
			batch := map[string]bool{}
			for _, key := range PathNodeKeys(nil, commitment.KeyToHexNibbleHash(addr), flatDepth) {
				batch[string(key)] = true
			}
			for _, key := range PathNodeKeys(nil, commitment.KeyToHexNibbleHash(append(slices.Clone(addr), slot...)), flatDepth) {
				batch[string(key)] = true
			}
			var flatReads int
			read := func(key []byte) []byte {
				if int(key[len(key)-1]) <= flatDepth {
					flatReads++
					require.Truef(t, batch[string(key)], "account %d slot %d: path read %x is not in the batch", c.account, c.slot, key)
				}
				return ctx.branches[string(key)]
			}
			PrefetchPath(read, addrHash[:], nil)
			PrefetchPath(read, addrHash[:], slotHash[:])
			require.NotZero(t, flatReads)
		}
	})

	t.Run("leaf_refs_keep_roots_and_records", func(t *testing.T) {
		const contracts = 2000
		base, _ := seeded(t, contracts)
		next := make([]commitmenttest.Op, 0, 600)
		for i := 0; i < contracts; i += 10 {
			next = append(next,
				parityAccount(benchAddr(i), i+3),
				commitmenttest.StorageAt(commitmenttest.SlotKey(benchAddr(i), benchSlot(i*2)), i+7),
				parityAccount(benchAddr(contracts+i), i+11))
		}
		run := func(refs, corrupt bool) ([]byte, map[string][]byte) {
			clone := newMockContext()
			maps.Copy(clone.branches, base.branches)
			var ctx commitment.PatriciaContext = clone
			if refs {
				ctx = &leafRefContext{mockContext: clone, corrupt: corrupt}
			}
			roots, _, _ := runV3(t, ctx, serial, next)
			return roots[0], clone.branches
		}
		plainRoot, plainBranches := run(false, false)
		refRoot, refBranches := run(true, false)
		require.Equal(t, plainRoot, refRoot)
		require.Equal(t, plainBranches, refBranches)

		corruptRoot, _ := run(true, true)
		require.NotEqual(t, plainRoot, corruptRoot)
	})
}

func TestWarmup(t *testing.T) {
	t.Run("step_self_extension_and_truncated", func(t *testing.T) {
		record := commitmenttest.Record(&commitmenttest.RecordSpec{Flags: hdrHasSelfExt, ChildMask: 1 << 4, SelfExtension: extFixture([]byte{1, 2})})
		hashedKey := make([]byte, 64)
		copy(hashedKey, []byte{1, 2, 4})
		nextDepth, stop := warmupStepV3(record, hashedKey, 0)
		require.False(t, stop)
		require.Equal(t, 2, nextDepth)

		hashedKey[1] = 5
		nextDepth, stop = warmupStepV3(record, hashedKey, 0)
		require.True(t, stop)
		require.Zero(t, nextDepth)

		require.NotPanics(t, func() {
			nextDepth, stop = warmupStepV3([]byte{hdrHasSelfExt}, hashedKey, 0)
		})
		require.True(t, stop)
		require.Zero(t, nextDepth)
	})

	t.Run("step_extension_length", func(t *testing.T) {
		record := commitmenttest.Record(&commitmenttest.RecordSpec{Flags: hdrHasChildExt, ChildMask: 1 << 4, ExtensionMask: 1 << 4, Extensions: [16][]byte{4: extFixture([]byte{1, 2})}})
		hashedKey := make([]byte, 64)
		hashedKey[0] = 4
		nextDepth, stop := warmupStepV3(record, hashedKey, 0)
		require.False(t, stop)
		require.Equal(t, 3, nextDepth)

		leafRecord := commitmenttest.Record(&commitmenttest.RecordSpec{ChildMask: 1 << 4, LeafMask: 1 << 4, Leaves: [16]commitmenttest.Leaf{4: {Suffix: bytes.Repeat([]byte{0x0c}, 31), Value: []byte{9}}}})
		_, stop = warmupStepV3(leafRecord, hashedKey, 0)
		require.True(t, stop, "a storage-plane leaf must end the descent, not restart it")
	})

	t.Run("step_stops_on_empty_or_missing_record", func(t *testing.T) {
		_, stop := warmupStepV3([]byte{0}, make([]byte, 64), 0)
		require.True(t, stop)
		_, stop = warmupStepV3(nil, make([]byte, 64), 0)
		require.True(t, stop)
	})

	t.Run("prefetch_stops_on_truncated_extension", func(t *testing.T) {
		record := commitmenttest.Record(&commitmenttest.RecordSpec{
			Flags:         hdrHasChildExt,
			ChildMask:     1 << 4,
			ExtensionMask: 1 << 4,
			Extensions:    [16][]byte{4: extFixture([]byte{1, 2, 3})},
		})
		record = record[:len(record)-1]
		addrHash := make([]byte, 32)
		addrHash[0] = 0x40
		require.NotPanics(t, func() {
			PrefetchPath(func([]byte) []byte { return record }, addrHash, nil)
		})
	})
}

func TestMetrics(t *testing.T) {
	names := []string{"commitment_keys_total", "commitment_branch_read_bytes_total", "commitment_branch_write_bytes_total", "commitment_branch_writes_total"}
	read := func() []uint64 {
		values := make([]uint64, len(names))
		for i, name := range names {
			values[i] = metrics.GetOrCreateCounter(name).GetValueUint64()
		}
		return values
	}

	t.Run("process", func(t *testing.T) {
		c := newShardedContext()
		cfg := v3Config{trie: &Trie{}}
		defer cfg.trie.Release()
		runV3(t, c, cfg, benchEntries("storage", 64))
		grown := benchEntries("storage", 128)
		before := read()
		runV3(t, c, cfg, grown)
		after := read()
		require.EqualValues(t, len(grown), after[0]-before[0], "commitment_keys_total counts each key of the round once")
		for i := 1; i < len(names); i++ {
			require.Positive(t, after[i]-before[i], "%s moved", names[i])
		}
	})

	t.Run("trace_does_not_bill_writes", func(t *testing.T) {
		tr := &Trie{ctx: newMockContext(), scheduleWorkers: 1}
		seed := testUpdates(t, commitment.ModeCollect, []commitmenttest.Op{parityAccount(parityAddress(1), 1), parityAccount(parityAddress(2), 2)})
		_, err := tr.Process(t.Context(), seed, "", nil, commitment.WarmupConfig{})
		require.NoError(t, err)
		updates := testUpdates(t, commitment.ModeCollect, []commitmenttest.Op{parityAccount(parityAddress(1), 3)})
		before := read()
		_, err = tr.TraceCollapsesRoot(t.Context(), updates, func([]byte, []byte) {})
		require.NoError(t, err)
		after := read()
		require.Equal(t, before[2:], after[2:])
	})

	t.Run("deferred_bills_branch_writes", func(t *testing.T) {
		before := read()
		runV3(t, newShardedContext(), v3Config{deferred: true}, benchEntries("storage", 64))
		after := read()
		for i := 2; i < len(names); i++ {
			require.Positive(t, after[i]-before[i], "deferred rounds still bill %s", names[i])
		}
	})
}

func TestMeteredContextCountsBranchLoads(t *testing.T) {
	ctx := &meteredContext{PatriciaContext: newMockContext(), meterCounts: new(meterCounts)}
	_, _, err := ctx.BranchOwned([]byte{1})
	require.NoError(t, err)
	m := new(commitment.Metrics)
	m.AddBranchLoad(ctx.branchLoads.Load())
	require.Positive(t, m.AsValues().LoadBranch)
}

type failingPutContext struct {
	*mockContext
	calls  int
	failAt int
}

func (c *failingPutContext) PutBranch(key, data, prev []byte) error {
	if c.calls == c.failAt {
		c.calls++
		return errors.New("put failed")
	}
	c.calls++
	return c.mockContext.PutBranch(key, data, prev)
}

func TestFailedPutBillsOnlyAppliedWrites(t *testing.T) {
	ctx := &failingPutContext{mockContext: newMockContext(), failAt: 1}
	tr := &Trie{scheduleWorkers: 1}
	tr.ResetContext(ctx)
	updates := testUpdates(t, commitment.ModeCollect, benchEntries("storage", 64))
	before := metrics.GetOrCreateCounter("commitment_branch_writes_total").GetValueUint64()
	_, err := tr.Process(context.Background(), updates, "", nil, commitment.WarmupConfig{})
	after := metrics.GetOrCreateCounter("commitment_branch_writes_total").GetValueUint64()
	require.Error(t, err)
	require.EqualValues(t, 1, after-before)
}

type slotFactory struct {
	ctx   commitment.PatriciaContext
	slots chan struct{}
}

func (f *slotFactory) factory(ctx context.Context) (commitment.PatriciaContext, func()) {
	if kv.IsNonBlockingAcquire(ctx) {
		select {
		case f.slots <- struct{}{}:
		default:
			return nil, nil
		}
	} else {
		select {
		case f.slots <- struct{}{}:
		case <-ctx.Done():
			return nil, nil
		}
	}
	return f.ctx, func() { <-f.slots }
}

func requireFinishes(t *testing.T, label string, run func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- run() }()
	select {
	case err := <-done:
		require.NoError(t, err, label)
	case <-time.After(10 * time.Second):
		t.Fatalf("%s: hung with a two-slot context factory", label)
	}
}

func TestBoundedContextFactoryNeverDeadlocks(t *testing.T) {
	entries := benchEntries("storage", 40)
	updates := updatesOf(entries)
	want, _, _ := runV3(t, newShardedContext(), v3Config{workers: 1}, entries)
	for i := range 20 {
		c := newShardedContext()
		f := &slotFactory{ctx: c, slots: make(chan struct{}, 2)}
		tr := newFactoryTrie(2, c, f.factory)
		u := benchUpdatesIn(t.TempDir(), commitment.ModeCollect, entries, updates)
		var root []byte
		requireFinishes(t, fmt.Sprintf("process run %d", i), func() error {
			var err error
			root, err = tr.Process(context.Background(), u, "", nil, commitment.WarmupConfig{})
			return err
		})
		u.Close()
		require.Equal(t, want[0], root)
		tr.Release()
	}

	paths := make([][]byte, 64)
	for i := range paths {
		paths[i] = commitmenttest.Path([]byte{byte(i % 16), byte(i / 16)}, 5)
	}
	tasks := []storageTask{storageTaskFor([32]byte{1}, storageOps(paths)), storageTaskFor([32]byte{2}, storageOps(paths))}
	wantRoots, wantParts := make([][32]byte, len(tasks)), make([]deltaParts, len(tasks))
	unbounded := newShardedContext()
	require.NoError(t, runStoragePhase(context.Background(), unbounded, unbounded.factory, tasks, wantRoots, wantParts, 2, 16, func(int) {})())
	flatten := func(parts deltaParts) map[string]recordDelta {
		out := make(map[string]recordDelta)
		for _, part := range parts {
			for _, delta := range part {
				out[string(delta.Key)] = delta
			}
		}
		return out
	}
	for i := range 20 {
		c := newShardedContext()
		f := &slotFactory{ctx: c, slots: make(chan struct{}, 2)}
		roots, parts := make([][32]byte, len(tasks)), make([]deltaParts, len(tasks))
		requireFinishes(t, fmt.Sprintf("storage phase run %d", i), func() error {
			return runStoragePhase(context.Background(), c, f.factory, tasks, roots, parts, 2, 16, func(int) {})()
		})
		require.Equal(t, wantRoots, roots)
		for j := range parts {
			require.Equal(t, flatten(wantParts[j]), flatten(parts[j]))
		}
	}
}

type failingSplitContext struct {
	commitment.PatriciaContext
	storageErr error
}

func (c failingSplitContext) Branch(key []byte) ([]byte, kv.Step, error) {
	if bytes.Equal(key, AccountNodeKey([]byte{2, 1}, nil)) {
		return nil, 0, errors.New("split read failed")
	}
	if key[0] == tagStorageNode {
		return nil, 0, c.storageErr
	}
	return c.PatriciaContext.Branch(key)
}

func requireFoldHoldingSlot(t *testing.T, tr *Trie, f *slotFactory, feed *commitment.Feed, want []byte, deltas []commitment.BranchDelta) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	root, err := tr.ProcessFeed(ctx, feed, nil)
	require.NoError(t, ctx.Err(), "fold waited for the caller's read slot")
	require.NoError(t, err)
	require.Equal(t, want, root)
	require.Equal(t, deltas, slices.Concat(tr.TakeDeferredDeltas()...))
	require.Len(t, f.slots, 1)
}

func TestFoldWithCallerHoldingReadSlot(t *testing.T) {
	caller := newMockContext()
	tr := newFactoryTrie(1, caller, nil)
	defer tr.Release()
	nonce := &commitment.Update{Flags: commitment.NonceUpdate, Nonce: 1}
	seed := commitment.Feed{Keys: 6, Accounts: []commitment.FeedAccount{
		{Hash: [32]byte{0x10}, Update: nonce},
		{Hash: [32]byte{0x10, 0x10}, Update: nonce, Slots: []commitment.FeedSlot{{Value: []byte{1}}}},
		{Hash: [32]byte{0x11}, Update: nonce},
		{Hash: [32]byte{0x20}, Update: nonce},
		{Hash: [32]byte{0x21}, Update: nonce},
	}}
	_, err := tr.ProcessFeed(t.Context(), &seed, nil)
	require.NoError(t, err)

	feed := commitment.Feed{Keys: 4, Accounts: []commitment.FeedAccount{
		{Hash: [32]byte{0x10, 0x10}, Update: &commitment.Update{Flags: commitment.DeleteUpdate}},
		{Hash: [32]byte{0x11, 0x10}, Update: nonce, Slots: []commitment.FeedSlot{{Value: []byte{2}}}},
		{Hash: [32]byte{0x21, 0x10}, Update: nonce},
	}}
	tr.SetDeferCommitmentUpdates(true)
	want, err := tr.ProcessFeed(t.Context(), &feed, nil)
	require.NoError(t, err)
	deltas := slices.Concat(tr.TakeDeferredDeltas()...)
	require.NotEmpty(t, deltas)
	require.NotEmpty(t, deltas[0].Prev)
	require.Empty(t, deltas[0].Data)

	tr.scheduleWorkers = 2
	for _, free := range []int{0, 1} {
		t.Run(fmt.Sprintf("free=%d", free), func(t *testing.T) {
			f := &slotFactory{ctx: &mockContext{branches: caller.branches}, slots: make(chan struct{}, free+1)}
			f.slots <- struct{}{}
			tr.SetTrieContextFactory(f.factory)
			requireFoldHoldingSlot(t, tr, f, &feed, want, deltas)
		})
	}
	f := &slotFactory{ctx: caller, slots: make(chan struct{}, 1)}
	f.slots <- struct{}{}
	tr.SetTrieContextFactory(f.factory)
	t.Run("resume_after_stored_child", func(t *testing.T) {
		feed := commitment.Feed{Keys: 3, Accounts: []commitment.FeedAccount{
			{Hash: [32]byte{0x10, 0x20}, Update: nonce},
			{Hash: [32]byte{0x11, 0x10}, Update: nonce},
			{Hash: [32]byte{0x22}, Update: nonce},
		}}
		serial := newFactoryTrie(1, caller, nil)
		defer serial.Release()
		serial.SetDeferCommitmentUpdates(true)
		want, err := serial.ProcessFeed(t.Context(), &feed, nil)
		require.NoError(t, err)
		deltas := slices.Concat(serial.TakeDeferredDeltas()...)
		require.Len(t, deltas, 5)
		require.Equal(t, AccountNodeKey([]byte{1, 0}, nil), deltas[0].Key)
		require.NotEmpty(t, deltas[0].Prev)
		require.Equal(t, AccountNodeKey([]byte{1, 1}, nil), deltas[1].Key)
		require.Empty(t, deltas[1].Prev)

		requireFoldHoldingSlot(t, tr, f, &feed, want, deltas)
	})
	t.Run("zero_slots_match_serial_error", func(t *testing.T) {
		failing := failingSplitContext{PatriciaContext: caller, storageErr: errors.New("storage read failed")}
		serial := newFactoryTrie(1, failing, nil)
		defer serial.Release()
		serial.SetDeferCommitmentUpdates(true)
		_, serialErr := serial.ProcessFeed(t.Context(), &feed, nil)
		require.ErrorIs(t, serialErr, failing.storageErr)
		require.Empty(t, serial.TakeDeferredDeltas())

		tr.ResetContext(failing)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_, err := tr.ProcessFeed(ctx, &feed, nil)
		require.NoError(t, ctx.Err())
		require.ErrorIs(t, err, serialErr)
		require.Empty(t, tr.TakeDeferredDeltas())
	})
}

func TestStorageFallbackDeltaOrder(t *testing.T) {
	mem := runner.NewMemory(runner.ContextSpec{Borrowed: true, CheckPrevious: true})
	tr := newFactoryTrie(2, mem, mem.Open)
	defer tr.Release()
	tr.SetStorageFanOutMin(1)
	addr := [32]byte{0x10}
	prefixes := []byte{0x10, 0x11, 0x20, 0x21, 0x30, 0x31}
	slots := make([]commitment.FeedSlot, len(prefixes))
	for i, first := range prefixes {
		slots[i] = commitment.FeedSlot{Hash: [32]byte{first}, Value: []byte{1}}
	}
	seed := commitment.Feed{Keys: len(slots), Accounts: []commitment.FeedAccount{{Hash: addr, Slots: slots}}}
	_, err := tr.ProcessFeed(t.Context(), &seed, nil)
	require.NoError(t, err)

	feed := commitment.Feed{Keys: 3, Accounts: []commitment.FeedAccount{{Hash: addr, Slots: []commitment.FeedSlot{
		{Hash: [32]byte{0x10}},
		{Hash: [32]byte{0x20}, Value: []byte{2}},
		{Hash: [32]byte{0x30}, Value: []byte{3}},
	}}}}
	tr.SetDeferCommitmentUpdates(true)
	want, err := tr.ProcessFeed(t.Context(), &feed, nil)
	require.NoError(t, err)
	deltas := slices.Concat(tr.TakeDeferredDeltas()...)
	f := &slotFactory{ctx: mem, slots: make(chan struct{}, 1)}
	f.slots <- struct{}{}
	tr.SetTrieContextFactory(f.factory)
	requireFoldHoldingSlot(t, tr, f, &feed, want, deltas)
}

func TestWipeRebuildKeepsRecordsEqualToTheWipedOnes(t *testing.T) {
	ctx := newMockContext()
	var addr [32]byte
	addr[0] = 0x07
	a := appendPath(nil, 5, append([]byte{5, 1}, bytes.Repeat([]byte{4}, 61)...))
	b := appendPath(nil, 5, append([]byte{5, 2}, bytes.Repeat([]byte{4}, 61)...))
	ops := storageOps([][]byte{a, b})
	root := storageRound(t, ctx, addr, ops)
	before := maps.Clone(ctx.branches)
	require.NotEmpty(t, before)

	task := storageTaskFor(addr, ops)
	task.wipe = true
	got, err := runStorageTask(ctx, task)
	require.NoError(t, err)
	require.Equal(t, root, got)
	for key, data := range before {
		require.Equal(t, data, ctx.branches[key], "record %x", key)
	}
}

type cancelAfterReads struct {
	*mockContext
	cancel context.CancelFunc
	after  int
}

func (c cancelAfterReads) Branch(key []byte) ([]byte, kv.Step, error) {
	if len(c.branchCalls) >= c.after {
		c.cancel()
	}
	return c.mockContext.Branch(key)
}

// A storage task that is already running must stop soon after its phase is cancelled.
func TestStorageTaskStopsOnCancel(t *testing.T) {
	addr, fresh := [32]byte{0x42}, [32]byte{0x43}
	ops := make([]commitmenttest.Op, 1<<16)
	for i := range ops {
		ops[i] = commitmenttest.Op{Key: commitmenttest.Path([]byte{byte(i >> 12), byte(i >> 8 & 15), byte(i >> 4 & 15), byte(i & 15)}, 1), Storage: []byte{byte(i) | 1}}
	}
	updated := slices.Clone(ops)
	for i := range updated {
		updated[i].Storage = []byte{byte(i>>8) | 1, 2}
	}
	for _, tc := range []struct {
		name string
		task func() storageTask
	}{
		{"wipe", func() storageTask { return storageTask{addrHash: addr, wipe: true} }},
		{"update", func() storageTask { return storageTaskFor(addr, updated) }},
		{"fresh insert", func() storageTask { return storageTaskFor(fresh, ops) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newMockContext()
			storageRound(t, ctx, addr, ops)
			records := len(ctx.branches)
			ctx.branchCalls = nil
			runCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			err := runStoragePhase(runCtx, cancelAfterReads{ctx, cancel, 32}, nil, []storageTask{tc.task()}, make([][32]byte, 1), make([]deltaParts, 1), 1, 0, func(int) {})()
			require.ErrorIs(t, err, context.Canceled)
			require.Less(t, len(ctx.branchCalls), records/4, "reads after cancellation")
		})
	}
	for _, tc := range []struct {
		name string
		task storageTask
	}{
		{"fanned update", storageTaskFor(addr, updated)},
		{"fanned fresh insert", storageTaskFor(fresh, ops)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := runner.NewMemory(runner.ContextSpec{})
			storageRound(t, mem, addr, ops)
			records := int32(len(mem.Records()))
			runCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var reads atomic.Int32
			counted := func(c commitment.PatriciaContext) commitment.PatriciaContext {
				return cancelAfterSharedReads{PatriciaContext: c, reads: &reads, cancel: cancel, after: 32}
			}
			factory := func(ctx context.Context) (commitment.PatriciaContext, func()) {
				c, cleanup := mem.Open(ctx)
				return counted(c), cleanup
			}
			err := runStoragePhase(runCtx, counted(mem), factory, []storageTask{tc.task}, make([][32]byte, 1), make([]deltaParts, 1), 2, 1, func(int) {})()
			require.ErrorIs(t, err, context.Canceled)
			require.Less(t, reads.Load(), records/4, "reads after cancellation")
		})
	}
}

type cancelAfterSharedReads struct {
	commitment.PatriciaContext
	reads  *atomic.Int32
	cancel context.CancelFunc
	after  int32
}

func (c cancelAfterSharedReads) Branch(key []byte) ([]byte, kv.Step, error) {
	if c.reads.Add(1) > c.after {
		c.cancel()
	}
	return c.PatriciaContext.Branch(key)
}

type failAfterReads struct {
	commitment.PatriciaContext
	reads *atomic.Int32
	after int32
	err   error
}

func (c failAfterReads) Branch(key []byte) ([]byte, kv.Step, error) {
	if c.reads.Add(1) > c.after {
		return nil, 0, c.err
	}
	return c.PatriciaContext.Branch(key)
}

func TestBatchPathNodeKeysSkipsSharedPrefixes(t *testing.T) {
	slot := make([]byte, 128)
	other := slices.Clone(slot)
	other[63] = 1
	for _, depth := range []int{0, 8, 64} {
		single := PathNodeKeys(nil, slot, depth)
		require.Equal(t, single, BatchPathNodeKeys([][]byte{slot, slot}, depth))
		next := PathNodeKeys(nil, other, depth)
		shared := min(depth+1, 64)
		want := slices.Concat(single, next[shared:])
		require.Equal(t, want, BatchPathNodeKeys([][]byte{slot, other}, depth))
	}
}
