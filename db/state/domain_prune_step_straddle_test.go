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
	"encoding/binary"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/statecfg"
)

func countTableRows(tb testing.TB, tx kv.Tx, table string) int {
	tb.Helper()
	c, err := tx.Cursor(table)
	require.NoError(tb, err)
	defer c.Close()
	rows := 0
	for k, _, err := c.First(); k != nil; k, _, err = c.Next() {
		require.NoError(tb, err)
		rows++
	}
	return rows
}

// A domain value is step-keyed: one row stands for every write that landed in
// its step. How far files reach decides whether a row may go, and how far the
// caller asked to prune is a different question — these pin both.
//
// Files ending mid-step is what a boundary file cut at an unwind target
// leaves. Deleting the straddling row then drops the writes above the cut from
// both files and DB, and reads fall through to an older file and answer with a
// value from before it.
func TestDomainPruneAgainstFilesReach(t *testing.T) {
	t.Parallel()

	const stepSize = uint64(100)
	for _, tc := range []struct {
		name      string
		filesEnd  uint64
		askTxTo   uint64
		wantRows  int
		assertion string
	}{
		{"files cut inside the step", 250, 250, 2, "the straddling step's row has writes no file holds"},
		{"files reach past the step", 300, 250, 0, "every step files cover goes, bound or no bound"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			db, d := testDbAndDomainOfStep(t, statecfg.Schema.AccountsDomain, stepSize)
			d.HistoryLargeValues = false

			rwTx, err := db.BeginRw(ctx)
			require.NoError(t, err)
			defer rwTx.Rollback()

			dt := d.beginForTests()
			defer dt.Close()
			writer := dt.NewWriter(db)
			defer writer.Close()

			// Two keys in each of steps 0, 1 and 2.
			var k, v [8]byte
			for keyNum := range uint64(2) {
				binary.BigEndian.PutUint64(k[:], keyNum)
				for step := range uint64(3) {
					binary.BigEndian.PutUint64(v[:], step)
					require.NoError(t, writer.PutWithPrev(k[:], v[:], step*stepSize+1, nil))
				}
			}
			require.NoError(t, writer.Flush(ctx, rwTx))
			require.Equal(t, 6, countTableRows(t, rwTx, d.ValuesTable), "two keys in three steps each")

			// No history files, so the history sub-prune is a no-op and the
			// domain's own values prune is what the bound reaches.
			dt.files = visibleFiles{{startTxNum: 0, endTxNum: tc.filesEnd}}

			logEvery := time.NewTicker(time.Hour)
			defer logEvery.Stop()
			_, err = dt.Prune(ctx, rwTx, kv.Step(2), 0, tc.askTxTo, math.MaxUint64, logEvery)
			require.NoError(t, err)

			require.Equal(t, tc.wantRows, countTableRows(t, rwTx, d.ValuesTable), tc.assertion)
		})
	}
}
