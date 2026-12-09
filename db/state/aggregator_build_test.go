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
	"math"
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

func requireBuildStep(t *testing.T, db kv.RwDB, agg *Aggregator, step kv.Step) {
	t.Helper()
	require.NoError(t, agg.buildFiles(t.Context(), db, step, collateAll, nil, nil))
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
			agg.d[tc.domain].Enabled = false
			requireBuildStep(t, db, agg, 0)
			agg.EnableDomain(tc.domain)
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
	agg.d[kv.RCacheDomain].Enabled = false
	requireBuildStep(t, db, agg, 0)
	agg.EnableDomain(kv.RCacheDomain)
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
	requireBuildStep(t, db, agg, 1)
	testAggregatorPrune(t, db, agg)
	requireReceipt()
}

func TestLateFirstSnapshotProtectsWriters(t *testing.T) {
	const size = uint64(10)
	for _, domain := range []kv.Domain{kv.ReceiptDomain, kv.CommitmentDomain} {
		t.Run(domain.String(), func(t *testing.T) {
			ctx := t.Context()
			db, agg := testDbAndAggregatorv3(t, size)
			if domain == kv.CommitmentDomain {
				agg.DisableInterDomainDependencies()
			}
			defer agg.Unalign(domain)()
			agg.d[domain].Enabled = false
			require.NoError(t, agg.BuildFiles2(ctx, db, 0, 2, collateAll, false))
			agg.WaitForFiles()
			agg.EnableDomain(domain)
			before := agg.BeginFilesRo()
			defer before.Close()
			entry := snapshotTestEntry{1, 24}
			require.NoError(t, writeSnapshotTestValues(ctx, db, before.d[domain], entry, snapshotTestEntry{1, 29}))
			requireBuildStep(t, db, agg, 2)
			for _, txNum := range []uint64{1, 20, 29} {
				require.ErrorContains(t, writeSnapshotTestValues(ctx, db, before.d[domain], snapshotTestEntry{2, txNum}), "snapshot already covers")
			}
			next := snapshotTestEntry{2, 30}
			err := writeSnapshotTestValues(ctx, db, before.d[domain], snapshotTestEntry{2, 29}, next)
			require.ErrorContains(t, err, "cannot write "+domain.String()+" step 2", "the earliest write in the batch is frozen")
			require.NoError(t, writeSnapshotTestValues(ctx, db, before.d[domain], next))
			if domain == kv.ReceiptDomain {
				// Downloaded receipt files have no local build reservation.
				require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
					return tx.Delete(kv.TblPruningValsProg, snapshotStartKey(agg.d[domain].ValuesTable))
				}))
			}
			files := agg.BeginFilesRo()
			defer files.Close()
			require.EqualValues(t, 30, files.TxNumsInFiles(domain))
			for _, n := range []uint64{1, 29} {
				require.ErrorContains(t, writeSnapshotTestValues(ctx, db, files.d[domain], snapshotTestEntry{2, n}), "cannot write")
			}
			requireSnapshotTestValues(t, db, agg, domain, entry, next)
		})
	}
}

type backfillBeforeSnapshotReservation struct {
	kv.RwDB
	backfill func() error
}

func (db backfillBeforeSnapshotReservation) Update(ctx context.Context, f func(kv.RwTx) error) error {
	if err := db.backfill(); err != nil {
		return err
	}
	return db.RwDB.Update(ctx, f)
}

func TestFirstSnapshotIncludesEarlierCommittedBatch(t *testing.T) {
	for _, domain := range []kv.Domain{kv.ReceiptDomain, kv.CommitmentDomain} {
		t.Run(domain.String(), func(t *testing.T) {
			const stepSize = uint64(10)
			ctx := t.Context()
			db, agg := testDbAndAggregatorv3(t, stepSize)
			if domain == kv.CommitmentDomain {
				defer agg.Unalign(domain)()
			}
			at := agg.BeginFilesRo()
			defer at.Close()
			d := at.d[domain]
			require.NoError(t, writeSnapshotTestValues(ctx, db, d, snapshotTestEntry{1, 24}))

			// Step 2 is eligible in the initial read. Commit an earlier batch immediately
			// before the builder gets the MDBX writer lock to reserve it.
			earlier := snapshotTestEntry{2, 11}
			racingDB := backfillBeforeSnapshotReservation{
				RwDB:     db,
				backfill: func() error { return writeSnapshotTestValues(ctx, db, d, earlier) },
			}
			requireBuildStep(t, racingDB, agg, 2)
			files := agg.BeginFilesRo()
			require.Zero(t, files.TxNumsInFiles(domain))
			files.Close()
			requireSnapshotTestValues(t, db, agg, domain, earlier)
			ready, err := d.d.prepareSnapshotStep(ctx, db, 0, 1, true)
			require.NoError(t, err)
			require.True(t, ready)
		})
	}
}

func TestFirstReceiptSnapshotRejectsBackfillBeforePublication(t *testing.T) {
	const domain = kv.ReceiptDomain
	db, agg := testDbAndAggregatorv3(t, 10)
	agg.d[domain].Enabled = false
	requireBuildStep(t, db, agg, 0)
	agg.EnableDomain(domain)

	receipt := snapshotTestEntry{key: 1, txNum: 12}
	before := agg.BeginFilesRo()
	defer before.Close()
	require.NoError(t, writeSnapshotTestValues(t.Context(), db, before.d[domain], receipt))

	var backfillErr error
	agg.SetMaintenanceObserver(func(ctx context.Context, event MaintenanceEvent) {
		if event.Point != MaintenanceFilesBuilt {
			return
		}
		files := agg.BeginFilesRo()
		defer files.Close()
		require.Zero(t, files.TxNumsInFiles(domain), "the first receipt file must still be unpublished")
		backfillErr = writeSnapshotTestValues(ctx, db, files.d[domain], snapshotTestEntry{key: 2, txNum: 3})
	})
	requireBuildStep(t, db, agg, 1)
	require.ErrorContains(t, backfillErr, "snapshot already covers txNums below 20")

	published := agg.BeginFilesRo()
	defer published.Close()
	require.EqualValues(t, 20, published.TxNumsInFiles(domain))
	requireSnapshotTestValues(t, db, agg, domain, receipt)
}

func TestReceiptSnapshotCannotSkipBackfill(t *testing.T) {
	const stepSize = uint64(10)
	for _, tc := range []struct {
		name          string
		partial       bool
		explicitBuild bool
	}{
		{name: "write_before_publication"},
		{name: "write_before_publication_explicit", explicitBuild: true},
		{name: "partial_backfill", partial: true},
		{name: "partial_backfill_explicit", partial: true, explicitBuild: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db, agg := testDbAndAggregatorv3(t, stepSize)
			// Receipts being backfilled may lag the state snapshots used for replay.
			defer agg.Unalign(kv.ReceiptDomain)()
			if tc.partial {
				requireBuildStep(t, db, agg, 0)
			}
			agg.d[kv.ReceiptDomain].Enabled = false
			for step := range kv.Step(2) {
				requireBuildStep(t, db, agg, step)
			}
			agg.EnableDomain(kv.ReceiptDomain)
			require.Equal(t, 2*stepSize, agg.EndTxNumMinimax())

			at := agg.BeginFilesRo()
			defer at.Close()
			require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[kv.AccountsDomain],
				snapshotTestEntry{1, 2 * stepSize}, snapshotTestEntry{2, 3 * stepSize}))
			entry := snapshotTestEntry{key: 2, txNum: 1}
			if tc.partial {
				entry.txNum += stepSize
				require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[kv.ReceiptDomain], entry))
			}
			hold, release := context.WithTimeout(ctx, time.Minute)
			defer release()
			built := make(chan struct{})
			if !tc.partial {
				agg.SetMaintenanceObserver(func(ctx context.Context, ev MaintenanceEvent) {
					if ev.Point == MaintenanceFilesBuilt {
						close(built)
						select {
						case <-hold.Done():
						case <-ctx.Done():
						}
					}
				})
			}

			if tc.explicitBuild {
				require.NoError(t, agg.BuildFiles2(ctx, db, 2, 3, collateAll, false))
			} else {
				_, started := agg.buildFilesInBackground(db, 3*stepSize, false, collateAll)
				require.True(t, started)
			}
			if !tc.partial {
				select {
				case <-built:
				case <-hold.Done():
					t.Fatal("snapshot build did not reach publication")
				}
				require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[kv.ReceiptDomain], entry))
				release()
			}
			agg.WaitForFiles()
			requireSnapshotTestValues(t, db, agg, kv.ReceiptDomain, entry)
			testAggregatorPrune(t, db, agg)
			requireSnapshotTestValues(t, db, agg, kv.ReceiptDomain, entry)

			files := agg.BeginFilesRo()
			next := files.d[kv.ReceiptDomain].FirstStepNotInFiles()
			require.Equal(t, kv.Step(entry.txNum/stepSize), next)
			require.Equal(t, 3*stepSize, files.TxNumsInFiles(kv.AccountsDomain))
			files.Close()

			agg.SetMaintenanceObserver(nil)
			require.NoError(t, agg.BuildFiles2(ctx, db, next, 3, collateAll, false))
			agg.WaitForFiles()
			testAggregatorPrune(t, db, agg)
			requireSnapshotTestValues(t, db, agg, kv.ReceiptDomain, entry)
			files = agg.BeginFilesRo()
			defer files.Close()
			require.Equal(t, 3*stepSize, files.TxNumsInFiles(kv.ReceiptDomain))
		})
	}
}

func TestOrdinaryReceiptSnapshotBuildWhileExecutionHoldsWriter(t *testing.T) {
	ctx := t.Context()
	db, agg := testDbAndAggregatorv3(t, 10)
	at := agg.BeginFilesRo()
	require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[kv.AccountsDomain], snapshotTestEntry{1, 1}, snapshotTestEntry{2, 20}))
	at.Close()

	writer, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer writer.Rollback()
	attempted := make(chan struct{}, 1)
	buildDB := backfillBeforeSnapshotReservation{db, func() error {
		select {
		case attempted <- struct{}{}:
		default:
		}
		return nil
	}}
	done := agg.BuildFilesInBackground(buildDB, 20, math.MaxUint64)
	select {
	case <-done:
	case <-attempted:
		writer.Rollback()
		<-done
		t.Fatal("an ordinary snapshot build waited for the execution writer")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.EqualValues(t, 20, agg.EndTxNumMinimax())
}

func TestLateReceiptReservationSurvivesRestartUntilReset(t *testing.T) {
	ctx := t.Context()
	db, agg := testDbAndAggregatorv3(t, 10)
	at := agg.BeginFilesRo()
	d := at.d[kv.ReceiptDomain]
	require.NoError(t, writeSnapshotTestValues(ctx, db, d, snapshotTestEntry{1, 24}))
	ready, err := d.d.prepareSnapshotStep(ctx, db, 0, 2, true)
	require.NoError(t, err)
	require.True(t, ready)
	at.Close()
	dirs := agg.Dirs()
	agg.Close()

	reopened := NewTest(dirs).StepSize(10).MustOpen(ctx)
	t.Cleanup(reopened.Close)
	require.NoError(t, reopened.OpenFolder(db))
	files := reopened.BeginFilesRo()
	defer files.Close()
	require.Zero(t, files.TxNumsInFiles(kv.ReceiptDomain))
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		diffs := new([kv.DomainLen][]kv.DomainEntryDiff)
		require.ErrorContains(t, files.Unwind(ctx, tx, 25, diffs), "reservation ends at 30")
		require.NoError(t, ResetSnapshotProgress(tx, files.d[kv.ReceiptDomain].d.ValuesTable))
		return files.Unwind(ctx, tx, 25, diffs)
	}))
}

func TestFirstStorageSnapshotTracksEarlierCommittedBatch(t *testing.T) {
	const stepSize = uint64(10)
	ctx := t.Context()
	db, agg := testDbAndAggregatorv3(t, stepSize)
	at := agg.BeginFilesRo()
	defer at.Close()
	d := at.d[kv.StorageDomain]
	for _, entry := range []snapshotTestEntry{{1, 24}, {2, 11}} {
		require.NoError(t, writeSnapshotTestValues(ctx, db, d, entry))
		require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
			start, found, err := readSnapshotStart(tx, d.d.ValuesTable)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, entry.txNum-entry.txNum%stepSize, start.firstTxNum)
			require.Zero(t, start.frozenEnd)
			return nil
		}))
	}
	ready, err := d.d.prepareSnapshotStep(ctx, db, 0, 1, false)
	require.NoError(t, err)
	require.False(t, ready, "aligned storage must still start at step zero")
}
