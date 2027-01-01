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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/statecfg"
)

func TestAggregator_CommitmentHistoryWiderThanValues(t *testing.T) {
	previousSchema := statecfg.Schema
	t.Cleanup(func() { statecfg.Schema = previousSchema })
	statecfg.EnableHistoricalCommitment()
	const domain = kv.CommitmentDomain
	const stepSize = uint64(10)
	const wideEnd, end = 4 * stepSize, 6 * stepSize
	ctx := t.Context()
	db, agg := testDbAndAggregatorv3(t, stepSize)
	agg.ForTestReferencesInCommitmentBranches(domain, false)
	agg.SetErigondbDomainStepsInFrozenFile(1)
	key := []byte("key")
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		at := agg.BeginFilesRo()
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
		require.NoError(t, agg.buildFiles(ctx, db, step, collateAll, nil, false))
	}
	merged, err := agg.mergeLoopStep(ctx, wideEnd)
	require.NoError(t, err)
	require.True(t, merged)
	agg.SetErigondbDomainStepsInFrozenFile(0)

	requireFiles := func(values, history [][2]uint64) {
		t.Helper()
		at := agg.BeginFilesRo()
		defer at.Close()
		d := at.d[domain]
		require.Equal(t, values, fileRangesUpTo(d.files, end))
		require.Equal(t, history, fileRangesUpTo(d.ht.files, end))
		require.Equal(t, history, fileRangesUpTo(d.ht.iit.files, end))
		for _, txNum := range []uint64{39, 40, 49, 50, 59} {
			value, found, err := d.ht.historySeekInFiles(key, txNum)
			require.NoError(t, err)
			require.True(t, found, "txNum %d", txNum)
			require.Equal(t, []byte{byte(txNum)}, value, "txNum %d", txNum)
		}
		_, found, err := d.ht.historySeekInFiles(key, end)
		require.NoError(t, err)
		require.False(t, found)
	}

	requireFiles(
		[][2]uint64{{0, 10}, {10, 20}, {20, 30}, {30, 40}, {40, 50}, {50, 60}},
		[][2]uint64{{0, wideEnd}, {wideEnd, 50}, {50, end}},
	)
	for range 3 {
		merged, err := agg.mergeLoopStep(ctx, end)
		require.NoError(t, err)
		require.True(t, merged)
	}
	want := [][2]uint64{{0, wideEnd}, {wideEnd, end}}
	requireFiles(want, want)
}
