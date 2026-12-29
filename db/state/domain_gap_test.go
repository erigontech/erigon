// Copyright 2025 The Erigon Authors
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
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/state/statecfg"
)

// A gap has two causes and they do not share an answer. While an accessor is
// still to be built the data is on disk and the node makes it readable without
// an operator, so waiting is correct. With every accessor in place the only
// thing that can shorten coverage is a data file the datadir does not hold,
// and no work of the node's brings it back.
func TestCheckFilesDBGapChecksHistory(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	for _, tc := range []struct {
		path string
		want error
		hint string
	}{
		{"accessor/v2.0-accounts.2-3.vi", ErrFilesUnreadable, "snapshots index"},
		{"accessor/v2.0-accounts.1-2.vi", ErrFilesUnreadable, "snapshots index"},
		{"history/v1.0-accounts.2-3.v", ErrFilesDBGap, "snapshots reset"},
		{"history/v1.0-accounts.1-2.v", ErrFilesDBGap, "snapshots reset"},
		{"idx/v1.0-accounts.2-3.ef", ErrFilesDBGap, "snapshots reset"},
		{"idx/v1.0-accounts.1-2.ef", ErrFilesDBGap, "snapshots reset"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			db, agg := testDbAndAggregatorv3(t, 10)
			ranges := []testFileRange{{0, 1}, {1, 2}, {2, 3}}
			generateStateFiles(t, agg.Dirs(), ranges)
			generateCommitmentFile(t, agg.Dirs(), ranges)
			require.NoError(t, dir.RemoveFile(filepath.Join(agg.Dirs().Snap, filepath.FromSlash(tc.path))))
			require.NoError(t, agg.OpenFolder(db))
			tx, err := db.BeginRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			require.NoError(t, SavePruneValProgress(tx, agg.d[kv.AccountsDomain].History.ValuesTable, &prune.Stat{TxTo: 30}))
			at := agg.BeginFilesRo()
			defer at.Close()
			err = at.CheckFilesDBGap(tx)
			require.ErrorContains(t, err, "history accounts")
			require.ErrorIs(t, err, tc.want)
			require.ErrorContains(t, err, tc.hint)
		})
	}
}

// The two sentinels must stay disjoint: every handler branches on one of them,
// and an error matching both would take the repairable path at the index
// builder and the fatal path at execution for the same datadir.
func TestFilesDBGapSentinelsAreDisjoint(t *testing.T) {
	require.NotErrorIs(t, ErrFilesUnreadable, ErrFilesDBGap)
	require.NotErrorIs(t, ErrFilesDBGap, ErrFilesUnreadable)
}

// TestDomain_RmStateLatestHole reproduces the silent files<->DB gap that
// `snapshots rm-state --latest` opens when run without `stage_exec --reset`:
// once a value is collated into a file and pruned from the DB, deleting that
// newest file leaves the value in neither files nor DB. GetLatest then silently
// returns a STALE older value instead of surfacing the gap.
func TestDomain_RmStateLatestHole(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	logEvery := time.NewTicker(time.Hour)
	defer logEvery.Stop()

	const aggStep = uint64(4)
	db, d := testDbAndDomainOfStep(t, statecfg.Schema.AccountsDomain, aggStep)

	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	k := []byte("hole-key")
	v1, v2 := []byte("v1-old"), []byte("v2-latest")

	drt := d.beginForTests()
	w := drt.NewWriter(db)
	require.NoError(t, w.PutWithPrev(k, v1, 1, nil))        // step 0
	require.NoError(t, w.PutWithPrev(k, v2, aggStep+1, v1)) // step 1 (the true latest)
	require.NoError(t, w.Flush(ctx, tx))
	w.Close()
	drt.Close()

	// Collate both steps into files, then prune the DB so the values live only in files.
	require.NoError(t, d.collateBuildIntegrate(ctx, 0, tx, background.NewProgressSet()))
	require.NoError(t, d.collateBuildIntegrate(ctx, 1, tx, background.NewProgressSet()))
	drt = d.beginForTests()
	_, err = drt.Prune(ctx, tx, 0, 0, 2*aggStep, math.MaxUint64, logEvery)
	require.NoError(t, err)
	drt.Close()

	// Sanity: latest is v2 (from the step-1 file), and no gap is reported.
	drt = d.beginForTests()
	got, _, found, err := drt.GetLatest(k, tx)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, v2, got)
	require.NoError(t, drt.checkFilesDBGap(tx), "no gap before the file is removed")
	drt.Close()

	// `rm-state --latest`: drop the newest file (step 1), the one holding v2.
	d.closeFilesAfterStep(1)

	drt = d.beginForTests()
	defer drt.Close()

	// The read itself is silently wrong: v2 is gone from both files and DB, yet
	// GetLatest returns the stale v1 with found=true and no error.
	got, _, found, err = drt.GetLatest(k, tx)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, v1, got, "stale value served from below the hole")

	// The gap check catches what GetLatest cannot.
	gapErr := drt.checkFilesDBGap(tx)
	require.ErrorContains(t, gapErr, "gap between snapshot files and DB")
	require.ErrorIs(t, gapErr, ErrFilesDBGap, "a set-level gap must be identifiable, not only readable")
}

// TestInvertedIndex_RmStateLatestHole verifies the standalone-index gap check with
// a real prune. The II has no internal TxTo clamp (unlike a domain); its safety is
// the aggregator invariant that it prunes every index to EndTxNumMinimax, which for
// an aligned index equals its files' end — so a healthy index has TxTo == filesEnd
// and never false-positives. Removing the newest file breaks that and is caught.
func TestInvertedIndex_RmStateLatestHole(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	logEvery := time.NewTicker(time.Hour)
	defer logEvery.Stop()

	const aggStep = uint64(4)
	db, ii := testDbAndInvertedIndex(t, aggStep)
	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	ic := ii.beginForTests()
	w := ic.NewWriter(db)
	require.NoError(t, w.Add([]byte("k"), 1))         // step 0
	require.NoError(t, w.Add([]byte("k"), aggStep+1)) // step 1
	require.NoError(t, w.Flush(ctx, tx))
	w.close()
	ic.Close()

	require.NoError(t, ii.collateBuildIntegrate(ctx, 0, tx, background.NewProgressSet()))
	require.NoError(t, ii.collateBuildIntegrate(ctx, 1, tx, background.NewProgressSet()))

	ic = ii.beginForTests()
	filesEnd := ic.files.EndTxNum() // = 2*aggStep
	// Prune exactly as the aggregator does: txTo = EndTxNumMinimax, which for an
	// aligned index equals filesEnd. This persists TxTo = filesEnd.
	_, err = ic.TableScanningPrune(ctx, tx, 0, filesEnd, math.MaxUint64, logEvery, false, nil, nil, nil, prune.DefaultStorageMode)
	require.NoError(t, err)
	require.NoError(t, ic.checkFilesDBGap(tx), "healthy: pruned to filesEnd, no gap")
	ic.Close()

	// `rm-state --latest`: drop the newest index file (step 1).
	ii.dirtyFiles.CloseIf(func(item *FilesItem) bool { return item.StartStep(aggStep) >= 1 })

	ic = ii.beginForTests()
	defer ic.Close()
	require.Less(t, ic.files.EndTxNum(), filesEnd, "newest file dropped")
	gapErr := ic.checkFilesDBGap(tx)
	require.ErrorContains(t, gapErr, "gap between snapshot files and DB")
	require.ErrorIs(t, gapErr, ErrFilesDBGap, "a set-level gap must be identifiable, not only readable")
}

// TestDomain_UnwindTruncatedVisibleSetIsNotAGap reproduces the soak failure of
// 2026-12-02: a deep unwind truncates the visible file set to the unwind
// target, so the newest files are correctly hidden while still sitting on
// disk. Comparing that truncated view against the DB's prune progress — which
// still records where pruning had reached before the unwind — reported a hole
// that did not exist, and the aggregator ended the process over it.
//
// The datadir question is whether the data is THERE, which is about the files
// on disk, not about which of them a particular view has chosen to show.
func TestDomain_UnwindTruncatedVisibleSetIsNotAGap(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	logEvery := time.NewTicker(time.Hour)
	defer logEvery.Stop()

	const aggStep = uint64(4)
	db, d := testDbAndDomainOfStep(t, statecfg.Schema.AccountsDomain, aggStep)

	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	k := []byte("unwind-key")
	drt := d.beginForTests()
	w := drt.NewWriter(db)
	require.NoError(t, w.PutWithPrev(k, []byte("v1"), 1, nil))
	require.NoError(t, w.PutWithPrev(k, []byte("v2"), aggStep+1, []byte("v1")))
	require.NoError(t, w.Flush(ctx, tx))
	w.Close()
	drt.Close()

	require.NoError(t, d.collateBuildIntegrate(ctx, 0, tx, background.NewProgressSet()))
	require.NoError(t, d.collateBuildIntegrate(ctx, 1, tx, background.NewProgressSet()))
	drt = d.beginForTests()
	_, err = drt.Prune(ctx, tx, 0, 0, 2*aggStep, math.MaxUint64, logEvery)
	require.NoError(t, err)
	drt.Close()

	// Steady state: both files visible, pruned up to where they end.
	drt = d.beginForTests()
	require.NoError(t, drt.checkFilesDBGap(tx), "healthy datadir")
	drt.Close()

	// What an unwind does: build a view whose ceiling is the unwind target, so
	// the step-1 file is hidden. Nothing is removed from disk.
	dv, hv, iv := d.calcVisibleFiles(aggStep)
	unwound := &DomainRoTx{}
	d.initFilesRo(unwound, &HistoryRoTx{}, &InvertedIndexRoTx{}, dv, hv, iv)
	defer unwound.Close()
	require.Less(t, unwound.files.EndTxNum(), 2*aggStep,
		"the unwind view must really be truncated, or this test proves nothing")

	require.NoError(t, unwound.checkFilesDBGap(tx),
		"the files are on disk; a view that hides them is not a hole in the datadir")
}

// TestDomain_HistoryBehindDomainKeepsDomainFiles pins the mechanism behind the
// cycle-2 leg-M soak failure. A deep unwind downloads history for a bounded
// walk range, which can end below where the domain's own .kv files reach. The
// guard against history files running AHEAD of the domain thresholded on the
// minimum of the two, so history reaching less far closed the domain's newest
// files instead — files that are on disk and correct. The following scan put
// them back, so coverage flapped and anything that read it in between saw a
// hole that was never there.
func TestDomain_HistoryBehindDomainKeepsDomainFiles(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	const aggStep = uint64(4)
	db, d := testDbAndDomainOfStep(t, statecfg.Schema.AccountsDomain, aggStep)

	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	k := []byte("behind-key")
	drt := d.beginForTests()
	w := drt.NewWriter(db)
	require.NoError(t, w.PutWithPrev(k, []byte("v1"), 1, nil))
	require.NoError(t, w.PutWithPrev(k, []byte("v2"), aggStep+1, []byte("v1")))
	require.NoError(t, w.Flush(ctx, tx))
	w.Close()
	drt.Close()

	require.NoError(t, d.collateBuildIntegrate(ctx, 0, tx, background.NewProgressSet()))
	require.NoError(t, d.collateBuildIntegrate(ctx, 1, tx, background.NewProgressSet()))

	// What an on-demand history download leaves behind: history covering the
	// walk range only, while the domain's own files reach the current step.
	behind := func(item *FilesItem) bool { return item.StartStep(aggStep) >= 1 }
	d.History.dirtyFiles.CloseIf(behind)
	d.History.InvertedIndex.dirtyFiles.CloseIf(behind)

	require.Equal(t, 2*aggStep, d.dirtyFiles.EndTxNumMax(),
		"precondition: the domain's own files cover both steps")
	require.Less(t, d.History.dirtyFilesEndTxNumMinimax(), 2*aggStep,
		"precondition: history must really reach less far, or this test proves nothing")

	d.protectFromHistoryFilesAheadOfDomainFiles()

	require.Equal(t, 2*aggStep, d.dirtyFiles.EndTxNumMax(),
		"history reaching less far than the domain is normal on a pruned node; "+
			"it must not close the domain's own files")
}

// TestDomain_HistoryBehindDomainIsNotAValuesGap covers the other half of the
// same confusion. The check reads the domain VALUES table's prune mark, so the
// coverage it must be measured against is the domain's own .kv files. History
// is a separate entity with its own prune mark and is routinely sparser — an
// unwind downloads only the range its walk needs — so folding it into the
// measurement reports a hole in values the .kv files cover in full.
func TestDomain_HistoryBehindDomainIsNotAValuesGap(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	logEvery := time.NewTicker(time.Hour)
	defer logEvery.Stop()

	const aggStep = uint64(4)
	db, d := testDbAndDomainOfStep(t, statecfg.Schema.AccountsDomain, aggStep)

	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	k := []byte("values-gap-key")
	drt := d.beginForTests()
	w := drt.NewWriter(db)
	require.NoError(t, w.PutWithPrev(k, []byte("v1"), 1, nil))
	require.NoError(t, w.PutWithPrev(k, []byte("v2"), aggStep+1, []byte("v1")))
	require.NoError(t, w.Flush(ctx, tx))
	w.Close()
	drt.Close()

	require.NoError(t, d.collateBuildIntegrate(ctx, 0, tx, background.NewProgressSet()))
	require.NoError(t, d.collateBuildIntegrate(ctx, 1, tx, background.NewProgressSet()))
	drt = d.beginForTests()
	_, err = drt.Prune(ctx, tx, 0, 0, 2*aggStep, math.MaxUint64, logEvery)
	require.NoError(t, err)
	drt.Close()

	behind := func(item *FilesItem) bool { return item.StartStep(aggStep) >= 1 }
	d.History.dirtyFiles.CloseIf(behind)
	d.History.InvertedIndex.dirtyFiles.CloseIf(behind)
	require.Less(t, d.History.dirtyFilesEndTxNumMinimax(), 2*aggStep,
		"precondition: history must really reach less far, or this test proves nothing")

	drt = d.beginForTests()
	defer drt.Close()
	require.NoError(t, drt.checkFilesDBGap(tx),
		"every value the DB pruned is in a .kv file; sparser history is not a hole in them")
}

// TestHistory_FilesDBGapIsIdentifiable covers the history variant of the gap
// check, which reports READABLE coverage: a history file whose accessor has not
// been built yet does not count, so the readable end sits below the files on
// disk while the DB prune mark has already moved past it. That is the shape
// seen in a running node, and the one the lifecycle must not charge to the file
// it happened to be building.
func TestHistory_FilesDBGapIsIdentifiable(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	logEvery := time.NewTicker(time.Hour)
	defer logEvery.Stop()

	const aggStep = uint64(4)
	db, d := testDbAndDomainOfStep(t, statecfg.Schema.AccountsDomain, aggStep)

	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	k := []byte("gap-key")
	drt := d.beginForTests()
	w := drt.NewWriter(db)
	require.NoError(t, w.PutWithPrev(k, []byte("v1"), 1, nil))
	require.NoError(t, w.Flush(ctx, tx))
	w.Close()
	drt.Close()

	require.NoError(t, d.collateBuildIntegrate(ctx, 0, tx, background.NewProgressSet()))

	drt = d.beginForTests()
	defer drt.Close()
	require.NoError(t, drt.ht.checkFilesDBGap(tx), "healthy: prune mark within readable coverage")

	// Move the history prune mark past where the readable files end.
	historyEnd, _ := coverageEndFrom(drt.ht.files, drt.ht.h.readFrontier.Load())
	require.NoError(t, SavePruneValProgress(tx, drt.ht.h.ValuesTable,
		&prune.Stat{TxFrom: 0, TxTo: historyEnd + aggStep}))

	gapErr := drt.ht.checkFilesDBGap(tx)
	require.ErrorIs(t, gapErr, ErrFilesDBGap, "a set-level gap must be identifiable, not only readable")
	require.ErrorContains(t, gapErr, "readable files end at")
}
