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

package state

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/db/state/kvmetrics"
)

// A reorg unwind restores domain values from the diffset, so a domain missing
// from GetDiffset is silently never rolled back.
func TestGetDiffsetCoversAllDomains(t *testing.T) {
	cs := &changeset.StateChangeSet{}
	for d := range kv.DomainLen {
		cs.Diffs[d].DomainUpdate([]byte{byte(d)}, 0, []byte("prev"))
	}

	sd := &TemporalMemBatch{}
	blockHash := common.Hash{1}
	sd.SavePastChangesetAccumulator(blockHash, 1, cs)

	diffs, ok, err := sd.GetDiffset(nil, blockHash, 1)
	require.NoError(t, err)
	require.True(t, ok)
	for d := range kv.DomainLen {
		require.NotEmpty(t, diffs[d], "domain %s missing from GetDiffset", d)
	}
}

func TestTemporalMemBatchConcurrentDomainAccess(t *testing.T) {
	t.Parallel()
	sd := &TemporalMemBatch{
		stepSize: 16,
		metrics:  &kvmetrics.DomainMetrics{Domains: map[kv.Domain]*kvmetrics.DomainIOMetrics{}},
	}

	const keysPerDomain = 200
	const cutoff = uint64(keysPerDomain / 2)
	var wg sync.WaitGroup
	for d := range kv.DomainLen {
		domain := kv.Domain(d)
		wg.Go(func() {
			for i := range keysPerDomain {
				key := fmt.Sprintf("%s-%03d", domain, i)
				sd.putLatest(domain, key, []byte(key), uint64(i))
			}
		})
		wg.Go(func() {
			for i := range keysPerDomain {
				key := fmt.Sprintf("%s-%03d", domain, i)
				if v, _, ok := sd.GetLatest(domain, []byte(key)); ok && string(v) != key {
					t.Errorf("domain %s key %s: got %q", domain, key, v)
				}
			}
		})
	}
	wg.Go(func() {
		for range 50 {
			sd.Unwind(cutoff, nil)
		}
	})
	wg.Wait()

	sd.Unwind(cutoff, nil)
	for d := range kv.DomainLen {
		domain := kv.Domain(d)
		for i := range keysPerDomain {
			key := fmt.Sprintf("%s-%03d", domain, i)
			_, _, ok := sd.GetLatest(domain, []byte(key))
			require.Equal(t, uint64(i) < cutoff, ok, "domain %s key %s", domain, key)
		}
	}
}

// A published batch keeps serving RPC reads while it is flushed, so Flush must
// not exclude readers. The executor goroutine stays inside Flush until the RPC
// reader goroutine has finished its reads.
func TestFlushDoesNotBlockReaders(t *testing.T) {
	t.Parallel()
	_, tx := mdbxtest.NewTestTx(t)
	sd := &TemporalMemBatch{
		stepSize: 16,
		metrics:  &kvmetrics.DomainMetrics{Domains: map[kv.Domain]*kvmetrics.DomainIOMetrics{}},
	}
	sd.putLatest(kv.AccountsDomain, "acc", []byte("v"), 1)

	flushing := make(chan struct{})
	readerDone := make(chan struct{})
	flushErr := make(chan error, 1)
	go func() { // executor
		flushErr <- sd.Flush(context.Background(), tx, kv.WithFlushCallback(kv.AccountsDomain, func([]byte, []byte, kv.Step, uint64) {
			close(flushing)
			<-readerDone
		}))
	}()

	const reads = 1000
	readsDone := make(chan int, 1)
	go func() { // RPC reader
		<-flushing
		n := 0
		for range reads {
			if v, _, ok := sd.GetLatest(kv.AccountsDomain, []byte("acc")); ok && string(v) == "v" {
				n++
			}
		}
		readsDone <- n
	}()

	select {
	case n := <-readsDone:
		require.Equal(t, reads, n)
	case <-time.After(5 * time.Second):
		t.Error("RPC reader blocked by an in-progress Flush")
	}
	close(readerDone)
	require.NoError(t, <-flushErr)
}

// Exec workers read storage while the apply loop writes it, so a write must not
// wait for a reader of another account's slots.
func TestStorageWriteDoesNotWaitForOtherAccountReader(t *testing.T) {
	t.Parallel()
	sd := &TemporalMemBatch{
		stepSize: 16,
		metrics:  &kvmetrics.DomainMetrics{Domains: map[kv.Domain]*kvmetrics.DomainIOMetrics{}},
	}
	key := func(addr byte) string {
		return string(append(bytes.Repeat([]byte{addr}, length.Addr), make([]byte, length.Hash)...))
	}
	reading := key(1)
	writing := key(2)
	for b := byte(3); latestShardIndex(writing[:length.Addr]) == latestShardIndex(reading[:length.Addr]); b++ {
		writing = key(b)
	}
	sh := sd.shard(kv.StorageDomain, reading)
	sh.RLock()
	defer sh.RUnlock()

	written := make(chan struct{})
	go func() {
		sd.putLatest(kv.StorageDomain, writing, []byte{1}, 1)
		close(written)
	}()
	select {
	case <-written:
	case <-time.After(5 * time.Second):
		t.Fatal("storage write waited for a reader of another account")
	}
}

type txWithAggTx struct {
	kv.Tx
	aggTx *AggregatorRoTx
}

func (tx txWithAggTx) AggTx() any { return tx.aggTx }

// A storage scan of one account must not stop writes to accounts in other shards.
func TestStoragePrefixScanDoesNotBlockOtherAccountWrite(t *testing.T) {
	t.Parallel()
	db, agg := testDbAndAggregatorv3(t, 16)
	roTx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer roTx.Rollback()
	aggTx := agg.BeginFilesRo()
	defer aggTx.Close()
	sd := &TemporalMemBatch{
		stepSize: 16,
		metrics:  &kvmetrics.DomainMetrics{Domains: map[kv.Domain]*kvmetrics.DomainIOMetrics{}},
	}
	key := func(addr byte) string {
		return string(append(bytes.Repeat([]byte{addr}, length.Addr), make([]byte, length.Hash)...))
	}
	scanned := key(1)
	writing := key(2)
	for b := byte(3); latestShardIndex(writing[:length.Addr]) == latestShardIndex(scanned[:length.Addr]); b++ {
		writing = key(b)
	}
	sd.putLatest(kv.StorageDomain, scanned, []byte{1}, 1)

	written := make(chan struct{})
	err = sd.IteratePrefix(kv.StorageDomain, []byte(scanned[:length.Addr]), txWithAggTx{roTx, aggTx}, func(k, v []byte) (bool, error) {
		go func() {
			sd.putLatest(kv.StorageDomain, writing, []byte{1}, 1)
			close(written)
		}()
		select {
		case <-written:
		case <-time.After(5 * time.Second):
			t.Error("storage write waited for a prefix scan of another account")
		}
		return false, nil
	})
	require.NoError(t, err)
	<-written
}

// Commit borrows the batch's value buffers instead of copying, which is only
// sound while a later write to the same key leaves the earlier bytes alone.
func TestPutLatest_NeverRewritesValuesInPlace(t *testing.T) {
	t.Parallel()

	// inMemHistoryReads picks which arm a later txNum takes: append, or overwrite
	// the slot in place. Both must leave the earlier bytes alone.
	for _, inMemHistoryReads := range []bool{true, false} {
		t.Run(fmt.Sprintf("inMemHistoryReads=%v", inMemHistoryReads), func(t *testing.T) {
			t.Parallel()

			sd := &TemporalMemBatch{
				stepSize:          16,
				metrics:           &kvmetrics.DomainMetrics{Domains: map[kv.Domain]*kvmetrics.DomainIOMetrics{}},
				inMemHistoryReads: inMemHistoryReads,
			}

			// Each case is the FIRST write after the borrow, so the slot still holds
			// the borrowed buffer when the arm runs. A shorter value fits that buffer,
			// which is what an arm recycling it would overwrite.
			for _, next := range []struct {
				name  string
				val   string
				txNum uint64
			}{
				{"same txNum", "second", 1},
				{"later txNum", "third", 2},
			} {
				for _, domain := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain, kv.CodeDomain} {
					key := "k-" + domain.String() + "-" + next.name
					const want = "first-and-long-enough-to-be-reused"
					sd.putLatest(domain, key, []byte(want), 1)
					borrowed, _, ok := sd.GetLatest(domain, []byte(key))
					require.True(t, ok)
					require.Equal(t, want, string(borrowed))

					sd.putLatest(domain, key, []byte(next.val), next.txNum)

					require.Equal(t, want, string(borrowed),
						"%s/%s: a borrowed value must survive a later write to its key", domain, next.name)
				}
			}
		})
	}
}

func TestMergeRejectedBatchKeepsReceiverUnchanged(t *testing.T) {
	t.Parallel()
	newBatch := func() *TemporalMemBatch {
		return &TemporalMemBatch{
			stepSize: 16,
			metrics:  &kvmetrics.DomainMetrics{Domains: map[kv.Domain]*kvmetrics.DomainIOMetrics{}},
		}
	}
	for _, receiverHasAccumulator := range []bool{false, true} {
		sd, other := newBatch(), newBatch()
		other.putLatest(kv.AccountsDomain, "k", []byte("v"), 1)
		if receiverHasAccumulator {
			sd.currentChangesAccumulator = &changeset.StateChangeSet{}
		} else {
			other.currentChangesAccumulator = &changeset.StateChangeSet{}
		}

		require.Error(t, sd.Merge(other))
		_, _, ok := sd.GetLatest(kv.AccountsDomain, []byte("k"))
		require.False(t, ok, "receiverHasAccumulator=%v", receiverHasAccumulator)
	}
}

func TestTemporalMemBatchStorageRemovalMarks(t *testing.T) {
	t.Parallel()
	newBatch := func() *TemporalMemBatch {
		return &TemporalMemBatch{stepSize: 16, metrics: &kvmetrics.DomainMetrics{Domains: map[kv.Domain]*kvmetrics.DomainIOMetrics{}}}
	}
	addr := common.HexToAddress("0x05")
	loc := common.Hash{31: 1}
	slot := slices.Concat(addr[:], loc[:])
	hidden := func(sd *TemporalMemBatch) bool {
		_, _, ok := sd.GetLatest(kv.StorageDomain, slot)
		return ok
	}

	t.Run("unwind drops a later mark", func(t *testing.T) {
		sd := newBatch()
		sd.MarkStorageRemoved(addr[:], 10)
		sd.Unwind(5, nil)
		require.False(t, hidden(sd))
	})
	t.Run("unwind keeps an earlier mark of the same address", func(t *testing.T) {
		sd := newBatch()
		sd.MarkStorageRemoved(addr[:], 3)
		sd.MarkStorageRemoved(addr[:], 10)
		sd.Unwind(5, nil)
		require.True(t, hidden(sd))
	})
	t.Run("merge refuses a marked batch", func(t *testing.T) {
		marked := newBatch()
		marked.MarkStorageRemoved(addr[:], 1)
		require.ErrorIs(t, newBatch().Merge(marked), errStorageRemovalMarks)
	})
	t.Run("prefix shorter than an address", func(t *testing.T) {
		sd := newBatch()
		sd.MarkStorageRemoved(addr[:], 1)
		err := sd.IteratePrefix(kv.StorageDomain, addr[:length.Addr-1], nil, func(k, v []byte) (bool, error) { return true, nil })
		require.ErrorIs(t, err, errStorageRemovalMarks)
	})
}
