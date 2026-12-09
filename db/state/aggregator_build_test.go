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
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/state/statecfg"
)

type snapshotTestEntry struct {
	key   byte
	txNum uint64
}

func writeSnapshotTestValues(ctx context.Context, db kv.RwDB, dt *DomainRoTx, entries ...snapshotTestEntry) error {
	return db.Update(ctx, func(tx kv.RwTx) error {
		w := dt.NewWriter(db)
		defer w.Close()
		for _, e := range entries {
			if err := w.PutWithPrev([]byte{e.key}, []byte("receipt data"), e.txNum, nil); err != nil {
				return err
			}
		}
		return w.Flush(ctx, tx)
	})
}

func buildStepZeroThenEnableDomain(t *testing.T, db kv.RoDB, agg *Aggregator, domain kv.Domain) {
	t.Helper()
	agg.d[domain].Enabled = false
	require.NoError(t, agg.buildFiles(t.Context(), db, 0, collateAll, nil))
	agg.EnableDomain(domain)
}

func requireSnapshotTestValues(t *testing.T, db kv.RoDB, agg *Aggregator, domain kv.Domain, entries ...snapshotTestEntry) {
	t.Helper()
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		at := agg.BeginFilesRo()
		defer at.Close()
		for _, e := range entries {
			got, _, found, err := at.GetLatest(domain, []byte{e.key}, tx, kv.GetLatestOptions{})
			require.NoError(t, err)
			require.Truef(t, found, "missing %s key %d written at txNum %d", domain, e.key, e.txNum)
			require.Equal(t, []byte("receipt data"), got)
		}
		return nil
	}))
}

func TestAggregatorBuildKeepsBackfilledReceiptVisible(t *testing.T) {
	const stepSize = uint64(10)
	const buildEnd = 2 * stepSize
	for _, tc := range []struct {
		name     string
		domain   kv.Domain
		receipts []snapshotTestEntry
		filesEnd uint64
	}{
		{
			name: "older_receipt_on_different_key", domain: kv.ReceiptDomain,
			receipts: []snapshotTestEntry{{key: 2, txNum: 1}, {key: 1, txNum: stepSize}},
		},
		{
			name: "receipt_cache_with_older_value_after_history_prune", domain: kv.RCacheDomain,
			receipts: []snapshotTestEntry{{key: 0, txNum: 1}},
		},
		{
			name: "receipt_cache_values_in_older_and_build_steps", domain: kv.RCacheDomain,
			receipts: []snapshotTestEntry{{key: 0, txNum: 1}, {key: 0, txNum: stepSize}},
		},
		{name: "empty_receipt_domain", domain: kv.ReceiptDomain},
		{
			name: "first_receipt_in_next_step", domain: kv.ReceiptDomain,
			receipts: []snapshotTestEntry{{key: 1, txNum: buildEnd}},
		},
		{
			name: "receipt_at_start_of_build_step", domain: kv.ReceiptDomain,
			receipts: []snapshotTestEntry{{key: 1, txNum: stepSize}, {key: 2, txNum: buildEnd}}, filesEnd: buildEnd,
		},
		{
			name: "receipt_cache_with_pruned_history", domain: kv.RCacheDomain,
			receipts: []snapshotTestEntry{{key: 0, txNum: stepSize}}, filesEnd: buildEnd,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db, agg := testDbAndAggregatorv3(t, stepSize)
			buildStepZeroThenEnableDomain(t, db, agg, tc.domain)
			require.Equal(t, stepSize, agg.EndTxNumMinimax())

			at := agg.BeginFilesRo()
			require.Zero(t, at.TxNumsInFiles(tc.domain))
			require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[tc.domain], tc.receipts...))
			if tc.domain == kv.RCacheDomain {
				// The receipt cache can retain its values after its recent history is pruned.
				require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
					tick := time.NewTicker(time.Minute)
					defer tick.Stop()
					_, err := at.d[tc.domain].ht.prune(ctx, tx, 0, buildEnd, 0, true, tick)
					return err
				}))
			}
			// A write in the next step lets the background builder collate the target step.
			require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[kv.AccountsDomain],
				snapshotTestEntry{1, stepSize}, snapshotTestEntry{2, buildEnd}))
			at.Close()

			requireSnapshotTestValues(t, db, agg, tc.domain, tc.receipts...)
			done, started := agg.buildFilesInBackground(db, buildEnd, false, collateAll)
			require.True(t, started)
			<-done
			requireSnapshotTestValues(t, db, agg, tc.domain, tc.receipts...)
			testAggregatorPrune(t, db, agg)
			requireSnapshotTestValues(t, db, agg, tc.domain, tc.receipts...)

			at = agg.BeginFilesRo()
			defer at.Close()
			require.Equal(t, buildEnd, at.TxNumsInFiles(kv.AccountsDomain))
			require.Equal(t, tc.filesEnd, at.TxNumsInFiles(tc.domain))
		})
	}
}

func TestFirstReceiptSnapshotKeepsHistoryAfterUnwind(t *testing.T) {
	saved := statecfg.Schema.RCacheDomain
	statecfg.EnableHistoricalRCache()
	t.Cleanup(func() { statecfg.Schema.RCacheDomain = saved })

	ctx := t.Context()
	db, agg := testDbAndAggregatorv3(t, 10)
	buildStepZeroThenEnableDomain(t, db, agg, kv.RCacheDomain)
	at := agg.BeginFilesRo()
	defer at.Close()
	rcache := at.d[kv.RCacheDomain]
	key, receipt := rawtemporaldb.ReceiptCacheKey, []byte("receipt at tx 2")
	var removed kv.DomainDiff
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		w := rcache.NewWriter(db)
		defer w.Close()
		require.NoError(t, w.PutWithPrev(key, receipt, 2, nil))
		require.NoError(t, w.PutWithPrev(key, []byte{}, 4, receipt))
		require.NoError(t, w.PutWithPrevDiff(key, []byte("receipt at tx 7"), 7, []byte{}, &removed))
		return w.Flush(ctx, tx)
	}))
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		diffs := new([kv.DomainLen][]kv.DomainEntryDiff)
		diffs[kv.RCacheDomain] = removed.GetDiffSet()
		require.NoError(t, at.Unwind(ctx, tx, 6, diffs))
		// The unwind removed the only step-0 value row. Transaction 2 still has a receipt in history.
		w := rcache.NewWriter(db)
		defer w.Close()
		require.NoError(t, w.PutWithPrev(key, []byte("receipt at tx 11"), 11, nil))
		return w.Flush(ctx, tx)
	}))

	requireReceipt := func() {
		t.Helper()
		files := agg.BeginFilesRo()
		defer files.Close()
		require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
			got, _, err := files.GetAsOf(kv.RCacheDomain, key, 3, tx)
			require.NoError(t, err)
			require.Equal(t, receipt, got)
			return nil
		}))
	}
	requireReceipt()
	require.NoError(t, agg.buildFiles(ctx, db, 1, collateAll, nil))
	testAggregatorPrune(t, db, agg)
	requireReceipt()
}
