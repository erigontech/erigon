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

package state_test

import (
	"encoding/binary"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/changeset"
)

func TestReceiptBackfillAbortPreservesDataAndCheckpoints(t *testing.T) {
	ctx := t.Context()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(5))
	blocks := freezeblocks.NewBlockReader(db.(freezeblocks.HasBlockFiles).DebugBlockFiles())
	db.(state.HasAgg).Agg().(*state.Aggregator).EnableDomain(kv.RCacheDomain)
	const target = 20
	domains := []kv.Domain{kv.ReceiptDomain, kv.RCacheDomain}
	// The two domains can reach different checkpoints in separate invocations.
	for i, domain := range domains {
		tx, doms := temporaltest.NewTestTxSD(t, db)
		end := uint64((i + 1) * 5)
		batch, err := state.BeginReceiptBackfill(tx, []kv.Domain{domain}, end)
		require.NoError(t, err)
		require.NoError(t, batch.Replace(ctx, end, end))
		putter := batch.WriterForBlock(doms, tx, 1, common.Hash{1})
		require.NoError(t, putter.DomainPut(domain, []byte{0}, []byte{1}, end-2, nil))
		require.NoError(t, doms.Commit(ctx, tx, func(kv.RwTx) error { return batch.Finish(ctx, blocks) }))
	}
	// Both domains also contain newer live values in the range about to be replaced.
	tx, doms := temporaltest.NewTestTxSD(t, db)
	hash := common.Hash{1}
	require.NoError(t, rawdbv3.TxNums.Append(tx, 0, 1))
	require.NoError(t, rawdbv3.TxNums.Append(tx, 1, target-1))
	require.NoError(t, rawdb.WriteCanonicalHash(tx, hash, 1))
	require.NoError(t, changeset.WriteDiffSet(tx, 1, hash, &changeset.StateChangeSet{}))
	for _, domain := range domains {
		require.NoError(t, doms.DomainPut(domain, tx, []byte{0}, []byte{2}, 11, nil))
		require.NoError(t, doms.DomainPut(domain, tx, []byte{0}, []byte{3}, 13, nil))
	}
	require.NoError(t, doms.Commit(ctx, tx))

	tx, doms = temporaltest.NewTestTxSD(t, db)
	batch, err := state.BeginReceiptBackfill(tx, domains, target)
	require.NoError(t, err)
	require.EqualValues(t, 5, batch.FirstTxNum())
	require.Error(t, batch.Replace(ctx, 12, target), "an unfinished batch must end at a step boundary")
	require.NoError(t, batch.Replace(ctx, 15, target))
	require.True(t, batch.Contains(kv.ReceiptDomain, 5))
	require.False(t, batch.Contains(kv.RCacheDomain, 5))
	require.True(t, batch.Contains(kv.RCacheDomain, 10))
	putter := batch.WriterForBlock(doms, tx, 1, hash)
	for _, domain := range domains {
		require.NoError(t, putter.DomainPut(domain, []byte{0}, []byte{4}, 12, nil))
	}
	stop := errors.New("abort after flushing receipts")
	err = doms.Commit(ctx, tx, func(kv.RwTx) error {
		require.NoError(t, batch.Finish(ctx, blocks))
		diffs, found, readErr := changeset.ReadDiffSet(tx, 1, hash)
		require.NoError(t, readErr)
		require.True(t, found)
		var want kv.DomainDiff
		want.DomainUpdate([]byte{0}, 2, []byte{1})
		want.DomainUpdate([]byte{0}, 3, []byte{4})
		for _, domain := range domains {
			require.Subset(t, diffs[domain], want.GetDiffSet(), "%s", domain)
		}
		return stop
	})
	require.ErrorIs(t, err, stop)
	tx.Rollback()

	require.NoError(t, db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		diffs, found, err := changeset.ReadDiffSet(tx, 1, hash)
		require.NoError(t, err)
		require.True(t, found)
		for i, domain := range domains {
			require.Empty(t, diffs[domain])
			next, end, ok, err := state.ReceiptBackfillProgress(tx, domain)
			require.NoError(t, err)
			require.True(t, ok)
			require.EqualValues(t, (i+1)*5, next)
			require.Equal(t, next, end)
			for _, tc := range []struct {
				at   uint64
				want byte
			}{{11, 1}, {12, 2}, {14, 3}} {
				value, _, err := tx.GetAsOf(domain, []byte{0}, tc.at)
				require.NoError(t, err)
				require.Equal(t, []byte{tc.want}, value, "%s before tx %d", domain, tc.at)
			}
		}
		return nil
	}))
}

func TestReceiptBackfillPreservesSparseLiveValues(t *testing.T) {
	ctx := t.Context()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(5))
	blocks := freezeblocks.NewBlockReader(db.(freezeblocks.HasBlockFiles).DebugBlockFiles())
	const end, target = 10, 20
	tx, doms := temporaltest.NewTestTxSD(t, db)
	pruned, head, fork := common.Hash{1}, common.Hash{2}, common.Hash{3}
	require.NoError(t, rawdbv3.TxNums.Append(tx, 0, 1))
	require.NoError(t, rawdbv3.TxNums.Append(tx, 1, end-1))
	require.NoError(t, rawdbv3.TxNums.Append(tx, 2, target-1))
	require.NoError(t, rawdb.WriteCanonicalHash(tx, pruned, 1))
	require.NoError(t, rawdb.WriteCanonicalHash(tx, head, 2))
	require.NoError(t, rawtemporaldb.AppendReceiptMetadata(doms.AsPutDel(tx), 1, 17, 131072, 3))
	logKey := rawtemporaldb.LogIndexAfterTxKey
	require.NoError(t, doms.DomainPut(kv.ReceiptDomain, tx, logKey, []byte{3}, end, nil))
	require.NoError(t, doms.DomainPut(kv.ReceiptDomain, tx, logKey, []byte{5}, end+1, nil))
	require.NoError(t, doms.DomainPut(kv.ReceiptDomain, tx, logKey, []byte{4}, 16, nil))
	var original changeset.StateChangeSet
	original.Diffs[kv.ReceiptDomain].DomainUpdate(logKey, 2, []byte{1})
	original.Diffs[kv.ReceiptDomain].DomainUpdate(logKey, 3, []byte{5})
	account := common.Address{1}
	original.Diffs[kv.CodeDomain].DomainUpdate(account[:], 2, []byte{5})
	require.NoError(t, changeset.WriteDiffSet(tx, 2, head, &original))
	var forkChanges changeset.StateChangeSet
	forkChanges.Diffs[kv.ReceiptDomain].DomainUpdate(logKey, 1, []byte{9})
	require.NoError(t, changeset.WriteDiffSet(tx, 1, fork, &forkChanges))
	require.NoError(t, doms.Commit(ctx, tx))

	tx, doms = temporaltest.NewTestTxSD(t, db)
	batch, err := state.BeginReceiptBackfill(tx, []kv.Domain{kv.ReceiptDomain}, target)
	require.NoError(t, err)
	require.NoError(t, batch.Replace(ctx, end, target))
	require.NoError(t, rawtemporaldb.AppendReceiptMetadata(batch.WriterForBlock(doms, tx, 1, pruned), 3, 42, 262144, 3))
	require.NoError(t, doms.Commit(ctx, tx, func(kv.RwTx) error { return batch.Finish(ctx, blocks) }))

	require.NoError(t, db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		for _, tc := range []struct {
			at, gas, blobGas uint64
			logIndex         uint32
		}{
			{end, 42, 262144, 3},
			{end + 1, 17, 131072, 3},
			{end + 2, 17, 131072, 5},
			{target, 17, 131072, 4},
		} {
			gas, blobGas, logIndex, err := rawtemporaldb.ReceiptAsOf(tx, tc.at)
			require.NoError(t, err)
			require.Equal(t, tc.gas, gas, "before tx %d", tc.at)
			require.Equal(t, tc.blobGas, blobGas, "before tx %d", tc.at)
			require.Equal(t, tc.logIndex, logIndex, "before tx %d", tc.at)
		}
		rows, err := tx.Debug().TraceKey(kv.ReceiptDomain, rawtemporaldb.LogIndexAfterTxKey, end, end+1)
		require.NoError(t, err)
		defer rows.Close()
		require.False(t, rows.HasNext(), "an unchanged log index needs no history entry at the boundary")

		_, found, err := changeset.ReadDiffSet(tx, 1, pruned)
		require.NoError(t, err)
		require.False(t, found, "the pruned canonical changeset must stay pruned")
		side, found, err := changeset.ReadDiffSet(tx, 1, fork)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, forkChanges.Diffs[kv.ReceiptDomain].GetDiffSet(), side[kv.ReceiptDomain])

		diff, found, err := changeset.ReadDiffSet(tx, 2, head)
		require.NoError(t, err)
		require.True(t, found)
		var want kv.DomainDiff
		want.DomainUpdate(logKey, 3, []byte{5})
		want.DomainUpdate(logKey, 2, []byte{3}) // The first live write now repeats the replayed value.
		want.DomainUpdate(rawtemporaldb.CumulativeGasUsedInBlockKey, 2, []byte{42})
		want.DomainUpdate(rawtemporaldb.CumulativeBlobGasUsedInBlockKey, 2, binary.AppendUvarint(nil, 262144))
		require.Equal(t, want.GetDiffSet(), diff[kv.ReceiptDomain])
		require.Equal(t, original.Diffs[kv.CodeDomain].GetDiffSet(), diff[kv.CodeDomain])
		return nil
	}))
}

func TestReceiptBackfillClearsStaleStepValues(t *testing.T) {
	const stepSize, target = 5, 10
	ctx := t.Context()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(stepSize))
	blocks := freezeblocks.NewBlockReader(db.(freezeblocks.HasBlockFiles).DebugBlockFiles())
	tx, doms := temporaltest.NewTestTxSD(t, db)
	require.NoError(t, doms.DomainPut(kv.ReceiptDomain, tx, rawtemporaldb.LogIndexAfterTxKey, []byte{7}, stepSize+1, nil))
	require.NoError(t, doms.Commit(ctx, tx))

	// Both steps replay the same log index, so the second step has no new row to overwrite the stale one.
	for _, end := range []uint64{stepSize, target} {
		tx, doms = temporaltest.NewTestTxSD(t, db)
		batch, err := state.BeginReceiptBackfill(tx, []kv.Domain{kv.ReceiptDomain}, target)
		require.NoError(t, err)
		require.NoError(t, batch.Replace(ctx, end, target))
		putter := batch.WriterForBlock(doms, tx, 1, common.Hash{1})
		require.NoError(t, rawtemporaldb.AppendReceiptMetadata(putter, 3, 21_000, 0, batch.FirstTxNum()+1))
		require.NoError(t, doms.Commit(ctx, tx, func(kv.RwTx) error { return batch.Finish(ctx, blocks) }))
	}

	require.NoError(t, db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		_, _, logIndex, err := rawtemporaldb.ReceiptAsOf(tx, target)
		require.NoError(t, err)
		require.EqualValues(t, 3, logIndex)
		return nil
	}))
}
