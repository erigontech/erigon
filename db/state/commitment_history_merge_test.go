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
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/statecfg"
)

func TestAggregator_CommitmentHistoryWiderThanValues(t *testing.T) {
	for _, v3 := range []bool{false, true} {
		t.Run(fmt.Sprintf("v3=%t", v3), func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(v3))
			statecfg.EnableHistoricalCommitment()
			testCommitmentHistoryWiderThanValues(t)
		})
	}
}

func testCommitmentHistoryWiderThanValues(t *testing.T) {
	const domain = kv.CommitmentDomain
	const stepSize = uint64(10)
	const wideEnd, end = 4 * stepSize, 6 * stepSize
	ctx := t.Context()
	db, builder := testDbAndAggregatorv3(t, stepSize)
	builder.ForTestReferencesInCommitmentBranches(domain, false)
	builder.SetErigondbDomainStepsInFrozenFile(1)
	key := []byte("key")
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		at := builder.BeginFilesRo()
		defer at.Close()
		w := at.d[domain].NewWriter(db)
		defer w.Close()
		var prev []byte
		for txNum := range end {
			value := []byte{byte(txNum + 1)}
			require.NoError(t, w.PutWithPrev(key, value, txNum, prev))
			prev = value
		}
		return w.Flush(ctx, tx)
	}))
	for step := range kv.Step(6) {
		require.NoError(t, builder.buildFiles(ctx, db, step, collateAll, nil))
	}
	merged, mergeErr := builder.mergeLoopStep(ctx, wideEnd)
	require.NoError(t, mergeErr)
	require.True(t, merged)
	gap := builder.d[domain].History.vNewFilePath(4, 5)
	dirs := builder.Dirs()
	builder.Close()

	require.NoError(t, os.Rename(gap, gap+".missing"))
	agg := NewTest(dirs).StepSize(stepSize).MustOpen(ctx)
	t.Cleanup(agg.Close)
	agg.ForTestReferencesInCommitmentBranches(domain, false)
	require.NoError(t, agg.OpenFolder(db))
	requireVisibleEnd(t, agg, wideEnd)
	before := agg.BeginFilesRo()
	defer before.Close()
	require.ErrorContains(t, before.AssertFilesGap(), "a gap in files")
	require.Equal(t, kv.Step(4), before.d[domain].ht.FirstStepNotInFiles())
	require.Equal(t, kv.Step(4), before.d[domain].ht.iit.FirstStepNotInFiles())
	before.Close()

	require.NoError(t, os.Rename(gap+".missing", gap))
	require.NoError(t, agg.OpenFolder(db))
	requireVisibleEnd(t, agg, end)
	agg.DisableInterDomainDependencies()
	defer agg.Unalign(domain)()

	at := agg.BeginFilesRo()
	defer at.Close()
	require.NoError(t, at.AssertFilesGap())
	d := at.d[domain]
	require.Len(t, d.files, 6)
	for step := range kv.Step(6) {
		value, found, from, to, err := d.getLatestFromFiles(key, nil, step)
		require.NoError(t, err)
		require.True(t, found, "step %d", step)
		require.Equal(t, step.ToTxNum(stepSize), from)
		require.Equal(t, (step + 1).ToTxNum(stepSize), to)
		require.Equal(t, []byte{byte(to)}, value)
	}
	want := [][2]uint64{{0, wideEnd}, {wideEnd, 5 * stepSize}, {5 * stepSize, end}}
	require.Equal(t, want, fileRangesUpTo(d.ht.files, end))
	require.Equal(t, want, fileRangesUpTo(d.ht.iit.files, end))
	for _, txNum := range []uint64{wideEnd - 1, wideEnd, 5*stepSize - 1, 5 * stepSize, end - 1} {
		value, found, err := d.ht.historySeekInFiles(key, txNum)
		require.NoError(t, err)
		require.True(t, found, "txNum %d", txNum)
		require.Equal(t, []byte{byte(txNum)}, value, "txNum %d", txNum)
	}
	_, found, err := d.ht.historySeekInFiles(key, end)
	require.NoError(t, err)
	require.False(t, found)
	t.Logf("visible commitment files .kv=%d .v=%d .ef=%d", len(d.files), len(d.ht.files), len(d.ht.iit.files))

	checkInputs := func(want testFileRange, mr MergeRange, files []*FilesItem) {
		t.Helper()
		require.Equal(t, want.fromStep < want.toStep, mr.needMerge)
		require.Len(t, files, int(want.toStep-want.fromStep))
		if !mr.needMerge {
			return
		}
		require.Equal(t, want.fromStep*stepSize, mr.from)
		require.Equal(t, want.toStep*stepSize, mr.to)
		for i, f := range files {
			from := (want.fromStep + uint64(i)) * stepSize
			require.Equal(t, from, f.startTxNum)
			require.Equal(t, from+stepSize, f.endTxNum)
		}
	}
	merge := func(values, history testFileRange) {
		t.Helper()
		source := agg.BeginFilesRo()
		defer source.Close()
		ranges := source.findMergeRange(end, stepSize, agg.StepsInFrozenFile())
		inputs, err := source.filesInRange(ranges)
		require.NoError(t, err)
		r := ranges.domain[domain]
		checkInputs(values, r.values, inputs.d[domain])
		checkInputs(history, r.history.history, inputs.dHist[domain])
		checkInputs(history, r.history.index, inputs.dIdx[domain])
		t.Logf("commitment %s inputs .kv=%d .v=%d .ef=%d", r.String(),
			len(inputs.d[domain]), len(inputs.dHist[domain]), len(inputs.dIdx[domain]))
		merged, err := agg.mergeLoopStep(ctx, end)
		require.NoError(t, err)
		require.True(t, merged)
	}
	merge(testFileRange{0, 4}, testFileRange{})
	merge(testFileRange{4, 6}, testFileRange{})
	merge(testFileRange{}, testFileRange{4, 6})

	after := agg.BeginFilesRo()
	defer after.Close()
	require.False(t, after.findMergeRange(end, stepSize, agg.StepsInFrozenFile()).domain[domain].any())
	ht := after.d[domain].ht
	want = [][2]uint64{{0, wideEnd}, {wideEnd, end}}
	require.Equal(t, want, fileRangesUpTo(after.d[domain].files, end))
	require.Equal(t, want, fileRangesUpTo(ht.files, end))
	require.Equal(t, want, fileRangesUpTo(ht.iit.files, end))
	require.Same(t, d.ht.files[0].src, ht.files[0].src)
	require.Same(t, d.ht.iit.files[0].src, ht.iit.files[0].src)
	t.Logf("preserved [0,4) history %d bytes, index %d bytes", ht.files[0].src.decompressor.Size(), ht.iit.files[0].src.decompressor.Size())
}
