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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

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
			name: "backfilled_receipt_cache", domain: kv.RCacheDomain,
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
			require.NoError(t, agg.buildFiles(ctx, db, 0, 1, nil, nil))
			agg.EnableDomain(tc.domain)
			require.Equal(t, stepSize, agg.EndTxNumMinimax())

			at := agg.BeginFilesRo()
			require.Zero(t, at.TxNumsInFiles(tc.domain))
			for _, entry := range tc.receipts {
				require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[tc.domain], entry))
			}
			if tc.domain == kv.RCacheDomain {
				// The receipt cache can retain its values after its recent history is pruned.
				require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
					return at.d[tc.domain].clearReceiptHistory(ctx, tx, 0, buildEnd)
				}))
			}
			require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
				_, found, err := readSnapshotStart(tx, agg.d[tc.domain].ValuesTable)
				require.False(t, found, "ordinary receipt writes must not record the first snapshot step")
				return err
			}))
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
		require.NoError(t, w.Flush(ctx, tx))
		// An upgraded datadir has the receipts but no snapshot start record.
		return tx.Delete(kv.TblPruningValsProg, snapshotStartKey(rcache.d.ValuesTable))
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
	require.NoError(t, agg.buildFiles(ctx, db, 1, 2, nil, nil))
	testAggregatorPrune(t, db, agg)
	requireReceipt()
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
				require.NoError(t, agg.buildFiles(ctx, db, 0, 1, nil, nil))
			}
			agg.d[kv.ReceiptDomain].Enabled = false
			for step := range kv.Step(2) {
				require.NoError(t, agg.buildFiles(ctx, db, step, step+1, nil, nil))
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
			agg.background.Wait()
			requireSnapshotTestValues(t, db, agg, kv.ReceiptDomain, entry)
			testAggregatorPrune(t, db, agg)
			requireSnapshotTestValues(t, db, agg, kv.ReceiptDomain, entry)

			files := agg.BeginFilesRo()
			next := files.d[kv.ReceiptDomain].FirstStepNotInFiles()
			require.Equal(t, kv.Step(entry.txNum/stepSize), next)
			require.Equal(t, 3*stepSize, files.TxNumsInFiles(kv.AccountsDomain))
			files.Close()

			agg.SetMaintenanceObserver(nil)
			require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
				return saveReceiptBackfillProgress(tx, kv.ReceiptDomain, 3*stepSize, 3*stepSize)
			}))
			require.NoError(t, agg.BuildFiles2(ctx, db, next, 3, collateAll, false))
			agg.background.Wait()
			testAggregatorPrune(t, db, agg)
			requireSnapshotTestValues(t, db, agg, kv.ReceiptDomain, entry)
			files = agg.BeginFilesRo()
			defer files.Close()
			require.Equal(t, 3*stepSize, files.TxNumsInFiles(kv.ReceiptDomain))
		})
	}
}

func TestReceiptSnapshotWaitsForCompletedStep(t *testing.T) {
	const size = uint64(10)
	for _, tc := range []struct {
		name       string
		step       kv.Step
		filePrefix bool
	}{
		{"first_step", 0, false},
		{"next_step", 1, true},
		{"late_first_step", 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db, agg := testDbAndAggregatorv3(t, size)
			defer agg.Unalign(kv.ReceiptDomain)()
			start := tc.step.ToTxNum(size)
			end := start + size
			if tc.step != 0 {
				if !tc.filePrefix {
					agg.d[kv.ReceiptDomain].Enabled = false
				}
				require.NoError(t, agg.buildFiles(ctx, db, 0, 1, nil, nil))
				agg.EnableDomain(kv.ReceiptDomain)
			}
			at := agg.BeginFilesRo()
			defer at.Close()
			if tc.filePrefix {
				require.Equal(t, start, at.TxNumsInFiles(kv.ReceiptDomain))
			} else {
				require.Zero(t, at.TxNumsInFiles(kv.ReceiptDomain))
			}
			first, second := snapshotTestEntry{1, start + 1}, snapshotTestEntry{2, start + 5}
			require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
				w := at.d[kv.ReceiptDomain].NewWriter(db)
				defer w.Close()
				require.NoError(t, w.PutWithPrev([]byte{first.key}, []byte("receipt data"), first.txNum, nil))
				require.NoError(t, w.Flush(ctx, tx))
				return saveReceiptBackfillProgress(tx, kv.ReceiptDomain, first.txNum+1, end)
			}))
			require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[kv.AccountsDomain], snapshotTestEntry{1, start + 1}, snapshotTestEntry{2, end}))

			write := make(chan error, 1)
			agg.SetMaintenanceObserver(func(ctx context.Context, ev MaintenanceEvent) {
				if ev.Point == MaintenanceFilesBuilt {
					write <- writeSnapshotTestValues(ctx, db, at.d[kv.ReceiptDomain], second)
				}
			})
			done, started := agg.buildFilesInBackground(db, end, false, collateAll)
			require.True(t, started)
			<-done
			require.Len(t, write, 1, "builder must reach publication")
			require.NoError(t, <-write)

			after := snapshotTestEntry{3, start + 7}
			fresh := agg.BeginFilesRo()
			require.Less(t, fresh.TxNumsInFiles(kv.ReceiptDomain), end)
			require.NoError(t, writeSnapshotTestValues(ctx, db, fresh.d[kv.ReceiptDomain], after))
			fresh.Close()
			testAggregatorPrune(t, db, agg)
			requireSnapshotTestValues(t, db, agg, kv.ReceiptDomain, first, second, after)

			// Once the producer completes the step, even this older writer must
			// see its reservation between collation and publication.
			require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
				return saveReceiptBackfillProgress(tx, kv.ReceiptDomain, end, end)
			}))
			require.NoError(t, agg.buildFiles(ctx, db, tc.step, tc.step+1, nil, nil))
			require.Len(t, write, 1)
			require.ErrorContains(t, <-write, "snapshot already covers")
			testAggregatorPrune(t, db, agg)
			requireSnapshotTestValues(t, db, agg, kv.ReceiptDomain, first, second, after)
			fresh = agg.BeginFilesRo()
			defer fresh.Close()
			require.Equal(t, end, fresh.TxNumsInFiles(kv.ReceiptDomain))
		})
	}
}

func TestSnapshotBuildWaitsForAlignedReceipts(t *testing.T) {
	const stepSize = uint64(10)
	const end = 2 * stepSize
	for _, domain := range []kv.Domain{kv.ReceiptDomain, kv.RCacheDomain} {
		t.Run(domain.String(), func(t *testing.T) {
			ctx := t.Context()
			db, agg := testDbAndAggregatorv3(t, stepSize)
			agg.EnableDomain(kv.RCacheDomain)
			entry := snapshotTestEntry{key: 0, txNum: 11}
			at := agg.BeginFilesRo()
			require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[domain], entry))
			require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[kv.AccountsDomain],
				snapshotTestEntry{1, 11}, snapshotTestEntry{2, end}))
			at.Close()
			require.NoError(t, agg.buildFiles(ctx, db, 0, 1, nil, nil))
			files := agg.BeginFilesRo()
			require.Equal(t, stepSize, files.TxNumsInFiles(domain))
			files.Close()

			build := func(buildDB kv.RwDB) {
				t.Helper()
				_, started := agg.buildFilesInBackground(buildDB, end, false, collateAll)
				require.True(t, started)
				// The completion channel can close before the worker clears the build flag.
				agg.background.Wait()
			}
			// Backfill starts after the builder's first read and remains paused on the retry.
			racingDB := backfillBeforeSnapshotReservation{RwDB: db, backfill: func() error {
				return db.Update(ctx, func(tx kv.RwTx) error {
					return saveReceiptBackfillProgress(tx, domain, 15, end)
				})
			}}
			for _, buildDB := range []kv.RwDB{racingDB, db} {
				build(buildDB)
				// Visibility alone cannot tell us whether the builder wrote a hidden file.
				require.NoFileExists(t, agg.d[kv.AccountsDomain].kvNewFilePath(1, 2))
			}
			// A blocked receipt cache must also leave the regular receipt writer open.
			at = agg.BeginFilesRo()
			require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[kv.ReceiptDomain], snapshotTestEntry{1, end - 1}))
			at.Close()
			require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
				return saveReceiptBackfillProgress(tx, domain, end, end)
			}))
			build(db)
			files = agg.BeginFilesRo()
			require.Equal(t, end, files.TxNumsInFiles(domain))
			require.Equal(t, end, files.TxNumsInFiles(kv.AccountsDomain))
			files.Close()
			testAggregatorPrune(t, db, agg)
			requireSnapshotTestValues(t, db, agg, domain, entry)
		})
	}
}

func TestSnapshotBuildPublishesReadyStepsWhileExecutionHoldsWriter(t *testing.T) {
	const stepSize = uint64(10)
	const end = 9 * stepSize
	ctx := t.Context()
	db, agg := testDbAndAggregatorv3(t, stepSize)
	at := agg.BeginFilesRo()
	require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[kv.AccountsDomain],
		snapshotTestEntry{1, 1}, snapshotTestEntry{2, end}))
	at.Close()

	permit := semaphore.NewWeighted(1)
	agg.SetSnapshotBuildSema(permit)
	permitAvailable := func() bool {
		if !permit.TryAcquire(1) {
			return false
		}
		permit.Release(1)
		return true
	}
	startedBuild, writerHeld := make(chan struct{}), make(chan struct{})
	buildDB := backfillBeforeSnapshotReservation{RwDB: db, backfill: func() error {
		if !permitAvailable() {
			t.Error("waiting for MDBX must leave the shared snapshot permit available")
		}
		select {
		case <-writerHeld:
			t.Error("publishing already eligible steps needed a second MDBX writer")
			return context.Canceled
		default:
			return nil
		}
	}}
	var first sync.Once
	agg.SetMaintenanceObserver(func(_ context.Context, event MaintenanceEvent) {
		if permitAvailable() {
			t.Errorf("shared build permit was free at maintenance point %d", event.Point)
		}
		if event.Point == MaintenanceBuildStarted {
			first.Do(func() {
				close(startedBuild)
				<-writerHeld
			})
		}
	})

	done, started := agg.buildFilesInBackground(buildDB, end, false, collateAll)
	require.True(t, started)
	select {
	case <-startedBuild:
	case <-done:
		t.Fatal("build stopped before the first step")
	}
	tx, err := db.BeginRw(ctx)
	if err != nil {
		close(writerHeld)
		t.Fatal(err)
	}
	defer tx.Rollback()
	close(writerHeld)
	<-done
	require.Equal(t, end, agg.EndTxNumMinimax())
	require.True(t, permitAvailable(), "the last step must release the permit")
}

func TestReceiptReservationStopsAtPublishableStep(t *testing.T) {
	const size = uint64(10)
	for _, tc := range []struct {
		name       string
		unaligned  bool
		collateTo  uint64
		receiptEnd uint64
		cacheEnd   uint64
	}{
		{"pending_aligned_cache", false, collateAll, 30, 30},
		{"pending_unaligned_cache", true, collateAll, 90, 30},
		{"incomplete_final_step", true, 28, 20, 20},
		{"last_transaction_of_step", true, 29, 30, 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db, agg := testDbAndAggregatorv3(t, size)
			agg.EnableDomain(kv.RCacheDomain)
			if tc.unaligned {
				defer agg.Unalign(kv.RCacheDomain)()
			}
			require.NoError(t, agg.BuildFiles2(ctx, db, 0, 1, collateAll, false))
			agg.background.Wait()
			require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
				return saveReceiptBackfillProgress(tx, kv.RCacheDomain, 36, 100)
			}))
			require.NoError(t, agg.BuildFiles2(ctx, db, 1, 9, tc.collateTo, false))
			agg.background.Wait()
			files := agg.BeginFilesRo()
			defer files.Close()
			require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
				for id, end := range map[kv.Domain]uint64{kv.ReceiptDomain: tc.receiptEnd, kv.RCacheDomain: tc.cacheEnd} {
					require.Equal(t, end, files.TxNumsInFiles(id), "%s files", id)
					start, _, err := readSnapshotStart(tx, agg.d[id].ValuesTable)
					require.NoError(t, err)
					require.Equal(t, end, start.frozenEnd, "%s reservation", id)
				}
				return nil
			}))
		})
	}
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
			agg.background.Wait()
			agg.EnableDomain(domain)
			before := agg.BeginFilesRo()
			defer before.Close()
			entry := snapshotTestEntry{1, 24}
			require.NoError(t, writeSnapshotTestValues(ctx, db, before.d[domain], entry, snapshotTestEntry{1, 29}))
			require.NoError(t, agg.buildFiles(ctx, db, 2, 3, nil, nil))
			for _, txNum := range []uint64{1, 20, 29} {
				require.ErrorContains(t, writeSnapshotTestValues(ctx, db, before.d[domain], snapshotTestEntry{2, txNum}), "snapshot already covers")
			}
			next := snapshotTestEntry{2, 30}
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

func TestReadOnlyBuildNeedsExistingReceiptReservation(t *testing.T) {
	db, agg := testDbAndAggregatorv3(t, 10)
	files := agg.BeginFilesRo()
	defer files.Close()
	ro := struct{ kv.RoDB }{db}
	domains, err := files.prepareBuildStep(t.Context(), ro, 0, 1)
	require.NoError(t, err)
	require.Contains(t, domains, agg.d[kv.AccountsDomain])
	require.NotContains(t, domains, agg.d[kv.ReceiptDomain])
	_, err = files.prepareBuildStep(t.Context(), db, 0, 1)
	require.NoError(t, err)
	domains, err = files.prepareBuildStep(t.Context(), ro, 0, 1)
	require.NoError(t, err)
	require.Contains(t, domains, agg.d[kv.ReceiptDomain])
}

func TestPausedReceiptBackfillSurvivesRestart(t *testing.T) {
	const size = uint64(10)
	ctx := t.Context()
	db, agg := testDbAndAggregatorv3(t, size)
	at := agg.BeginFilesRo()
	first, resumed, live := snapshotTestEntry{1, 11}, snapshotTestEntry{2, 15}, snapshotTestEntry{3, 80}
	require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[kv.ReceiptDomain], first))
	require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[kv.AccountsDomain], first))
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		return saveReceiptBackfillProgress(tx, kv.ReceiptDomain, 12, 81)
	}))
	require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[kv.ReceiptDomain], live))
	at.Close()
	dirs := agg.Dirs()
	agg.Close()

	reopened := NewTest(dirs).StepSize(size).MustOpen(ctx)
	t.Cleanup(reopened.Close)
	require.NoError(t, reopened.OpenFolder(db))
	require.NoError(t, reopened.buildFiles(ctx, db, 1, 2, nil, nil))
	require.NoFileExists(t, reopened.d[kv.AccountsDomain].kvNewFilePath(1, 2), "aligned state files must start at step zero")
	at = reopened.BeginFilesRo()
	defer at.Close()
	require.Zero(t, at.TxNumsInFiles(kv.ReceiptDomain))
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		next, err := at.beginReceiptBackfill(tx, kv.ReceiptDomain, 81)
		require.Equal(t, uint64(12), next)
		return err
	}))
	require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[kv.ReceiptDomain], resumed))
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		return saveReceiptBackfillProgress(tx, kv.ReceiptDomain, 20, 81)
	}))
	require.NoError(t, reopened.buildFiles(ctx, db, 1, 2, nil, nil))
	testAggregatorPrune(t, db, reopened)
	requireSnapshotTestValues(t, db, reopened, kv.ReceiptDomain, first, resumed, live)
	files := reopened.BeginFilesRo()
	defer files.Close()
	require.Equal(t, uint64(20), files.TxNumsInFiles(kv.ReceiptDomain))
}

func TestReceiptSnapshotWaitsOnlyForPendingBackfill(t *testing.T) {
	const buildEnd = kv.Step(2)
	db, agg := testDbAndAggregatorv3(t, 10)
	d := agg.d[kv.ReceiptDomain]
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		end, err := d.receiptBuildEnd(tx, buildEnd)
		require.NoError(t, err)
		require.Equal(t, buildEnd, end, "ordinary execution needs no backfill checkpoint")

		for _, tc := range []struct {
			next, target uint64
			end          kv.Step
		}{
			{0, 20, 0},
			{19, 30, 1}, // Transaction 19 still belongs to step 1.
			{20, 30, 2},
			{19, 19, 2}, // The backfill finished before the end of the step.
		} {
			require.NoError(t, saveReceiptBackfillProgress(tx, d.Name, tc.next, tc.target))
			end, err := d.receiptBuildEnd(tx, buildEnd)
			require.NoError(t, err)
			require.Equal(t, tc.end, end, "next %d, target %d", tc.next, tc.target)
		}
		return nil
	}))
}

func TestReceiptBackfillProgressFollowsUnwind(t *testing.T) {
	ctx := t.Context()
	db, agg := testDbAndAggregatorv3(t, 10)
	at := agg.BeginFilesRo()
	defer at.Close()
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		require.NoError(t, saveReceiptBackfillProgress(tx, kv.ReceiptDomain, 25, 35))
		require.NoError(t, saveReceiptBackfillProgress(tx, kv.RCacheDomain, 35, 35))
		require.NoError(t, at.Unwind(ctx, tx, 20, new([kv.DomainLen][]kv.DomainEntryDiff)))
		for _, domain := range []kv.Domain{kv.ReceiptDomain, kv.RCacheDomain} {
			next, target, found, err := ReceiptBackfillProgress(tx, domain)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, uint64(20), next)
			if domain == kv.RCacheDomain {
				require.Equal(t, next, target, "a completed backfill can hand off to execution")
			} else {
				require.Greater(t, target, next, "an interrupted replay still owns its range")
			}
		}
		return nil
	}))
}

func TestUnwindRespectsReceiptSnapshotReservation(t *testing.T) {
	const stepSize = uint64(10)
	for _, domain := range []kv.Domain{kv.ReceiptDomain, kv.RCacheDomain} {
		t.Run(domain.String(), func(t *testing.T) {
			ctx := t.Context()
			db, agg := testDbAndAggregatorv3(t, stepSize)
			agg.EnableDomain(domain)
			at := agg.BeginFilesRo()
			require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[domain], snapshotTestEntry{1, 19}))
			require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
				return saveReceiptBackfillProgress(tx, kv.ReceiptDomain, 25, 30)
			}))
			domains, err := at.prepareBuildStep(ctx, db, 1, 2)
			require.NoError(t, err)
			require.Contains(t, domains, agg.d[domain])
			at.Close()

			// Reopen after the reservation commits, before the builder creates the file.
			dirs := agg.Dirs()
			agg.Close()
			reopened := NewTest(dirs).StepSize(stepSize).MustOpen(ctx)
			t.Cleanup(reopened.Close)
			reopened.EnableDomain(domain)
			require.NoError(t, reopened.OpenFolder(db))
			require.NoFileExists(t, reopened.d[domain].kvNewFilePath(1, 2))
			at = reopened.BeginFilesRo()
			defer at.Close()
			require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
				diffs := new([kv.DomainLen][]kv.DomainEntryDiff)
				require.ErrorContains(t, at.Unwind(ctx, tx, 15, diffs), domain.String()+" snapshot reservation ends at 20")
				next, _, _, err := ReceiptBackfillProgress(tx, kv.ReceiptDomain)
				require.NoError(t, err)
				require.EqualValues(t, 25, next, "either reservation must protect regular receipt replay")
				kept, err := at.HistoryRecordedInDB(domain, 19, 20, tx)
				require.NoError(t, err)
				require.True(t, kept, "the receipt at txNum 19 must remain in history")

				require.NoError(t, at.Unwind(ctx, tx, 20, diffs))
				next, _, _, err = ReceiptBackfillProgress(tx, kv.ReceiptDomain)
				require.NoError(t, err)
				require.EqualValues(t, 20, next)
				return nil
			}))
		})
	}
}

func TestFirstSnapshotReservationSurvivesRestart(t *testing.T) {
	const stepSize = uint64(10)
	ctx := t.Context()
	db, agg := testDbAndAggregatorv3(t, stepSize)
	at := agg.BeginFilesRo()
	first, last := snapshotTestEntry{1, 24}, snapshotTestEntry{2, 49}
	require.NoError(t, writeSnapshotTestValues(ctx, db, at.d[kv.ReceiptDomain], first, last))

	// A crash can leave the MDBX reservation durable before the first file exists.
	domains, err := at.prepareBuildStep(ctx, db, 2, 5)
	require.NoError(t, err)
	require.Contains(t, domains, agg.d[kv.ReceiptDomain])
	at.Close()
	dirs := agg.Dirs()
	agg.Close()
	reopened := NewTest(dirs).StepSize(stepSize).MustOpen(ctx)
	t.Cleanup(reopened.Close)
	require.NoError(t, reopened.OpenFolder(db))

	require.NoError(t, reopened.buildFiles(ctx, db, 0, 1, nil, nil))
	at = reopened.BeginFilesRo()
	require.Zero(t, at.TxNumsInFiles(kv.ReceiptDomain), "the reserved domain must keep its original start")
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		next, beginErr := at.beginReceiptBackfill(tx, kv.ReceiptDomain, 60)
		require.EqualValues(t, 50, next, "replay must leave the unpublished reservation intact")
		return beginErr
	}))
	err = writeSnapshotTestValues(ctx, db, at.d[kv.ReceiptDomain], snapshotTestEntry{2, 1})
	require.ErrorContains(t, err, "snapshot already covers")
	at.Close()
	require.NoError(t, reopened.BuildFiles2(ctx, db, 1, 5, collateAll, false))
	reopened.background.Wait()
	at = reopened.BeginFilesRo()
	require.Equal(t, 5*stepSize, at.TxNumsInFiles(kv.ReceiptDomain))
	at.Close()
	requireSnapshotTestValues(t, db, reopened, kv.ReceiptDomain, first, last)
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
			domains, err := at.prepareBuildStep(ctx, racingDB, 2, 3)
			require.NoError(t, err)
			require.NotContains(t, domains, d.d)
			requireSnapshotTestValues(t, db, agg, domain, earlier)
			domains, err = at.prepareBuildStep(ctx, db, 1, 2)
			require.NoError(t, err)
			require.Contains(t, domains, d.d)
		})
	}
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
	domains, err := at.prepareBuildStep(ctx, db, 1, 2)
	require.NoError(t, err)
	require.NotContains(t, domains, d.d, "aligned storage must still start at step zero")
}
