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
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/statecfg"
)

func TestHistoryFilterWave(t *testing.T) {
	db, d := testDbAndDomain(t)
	d.InvertedIndex.FileVersion = statecfg.Schema.AccountsDomain.Hist.IiCfg.FileVersion
	fillDomain(t, d, db)
	encode := func(n uint64) []byte { return binary.BigEndian.AppendUint64(nil, n) }
	func() {
		dt := d.beginForTests()
		defer dt.Close()
		w := dt.NewWriter(db)
		defer w.Close()
		for key, txNum := range map[uint64]uint64{101: 20, 108: 130, 109: 150} {
			require.NoError(t, w.PutWithPrev(encode(key), encode(1), txNum, nil))
		}
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error { return w.Flush(t.Context(), tx) }))
	}()
	type query struct {
		key  []byte
		tx   uint64
		file int
	}
	cases := []query{
		{encode(1), 0, 0},
		{encode(1), 15, 0},
		{encode(1), 16, 1},
		{encode(31), 17, 1},
		{encode(31), 143, 9},
		{encode(1), 159, 9},
		{encode(1), 160, -1},
		{encode(32), 0, -1},
		{encode(101), 0, 1},
		{encode(108), 0, 8},
		{encode(109), 0, 9},
		{encode(109), 16, 9},
	}
	type result struct {
		value []byte
		ok    bool
	}
	read := func(t *testing.T, q query, dt *DomainRoTx, ro kv.Tx) []result {
		var out []result
		for _, lookup := range []func([]byte, uint64, kv.Tx) ([]byte, bool, error){dt.ht.HistorySeek, dt.GetAsOf} {
			v, ok, err := lookup(q.key, q.tx, ro)
			require.NoError(t, err)
			out = append(out, result{bytes.Clone(v), ok})
		}
		return out
	}
	var want [][]result
	func() {
		dt := d.beginForTests()
		defer dt.Close()
		require.Empty(t, dt.ht.iit.files)
		tx, err := db.BeginRw(t.Context())
		require.NoError(t, err)
		defer tx.Rollback()
		for _, q := range cases {
			want = append(want, read(t, q, dt, tx))
		}
		for step := range kv.Step(10) {
			require.NoError(t, d.collateBuildIntegrate(t.Context(), step, tx, background.NewProgressSet()))
		}
	}()
	cacheEnabled, after := iiGetFromFileCacheEnabled, iiPrefetchAfter
	t.Cleanup(func() { iiGetFromFileCacheEnabled, iiPrefetchAfter = cacheEnabled, after })
	iiGetFromFileCacheEnabled = false
	dv, hv, iv := d.calcVisibleFiles(d.dirtyFilesEndTxNumMinimax())
	for after, end := range map[time.Duration]int{0: 9, time.Hour: 10} {
		t.Run(after.String(), func(t *testing.T) {
			iiPrefetchAfter = after
			for worker := range 8 {
				t.Run(fmt.Sprint(worker), func(t *testing.T) {
					t.Parallel()
					ro := beginRo(t, db)
					dt := &DomainRoTx{}
					d.initFilesRo(dt, &HistoryRoTx{}, &InvertedIndexRoTx{}, dv, hv, iv)
					defer dt.Close()
					iit := dt.ht.iit
					require.Len(t, iit.files, 10)
					for j, q := range cases {
						hi, _ := iit.hashKey(q.key)
						require.Equal(t, 8, iit.prefetchHistoryFilters(0, hi, time.Time{}))
						require.Equal(t, 10, iit.prefetchHistoryFilters(8, hi, time.Time{}))
						require.Equal(t, end, iit.prefetchHistoryFilters(1, hi, time.Now()))
						require.Equal(t, want[j], read(t, q, dt, ro), "query %d", j)
						found, pos, err := iit.seekInFiles(q.key, q.tx)
						require.NoError(t, err)
						require.Equal(t, q.file >= 0, found, "query %d", j)
						if found {
							require.Equal(t, q.file, pos.fileIdx, "query %d", j)
						}
					}
				})
			}
		})
	}
}
