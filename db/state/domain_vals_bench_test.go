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
	"math/rand/v2"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/state/statecfg"
)

// BenchmarkDomainVals writes and prunes one step per iteration, the way a node
// in catch-up does: a few commits per step. DOMAIN_VALS_STEPS steps stay in the DB.
func BenchmarkDomainVals(b *testing.B) {
	const (
		stepSize       = uint64(1000)
		commitsPerStep = 3
		hotKeys        = 70_000
		hotPerCommit   = 60_000
		coldPerCommit  = 125_000
	)
	keep := uint64(dbg.EnvInt("DOMAIN_VALS_STEPS", 1))
	_, d := testDbAndDomainOfStep(b, statecfg.Schema.CommitmentDomain, stepSize)
	db := mdbx.New(dbcfg.ChainDB, log.New()).Path(b.TempDir()).PageSize(4 * datasize.KB).MapSize(32 * datasize.GB).MustOpen()
	b.Cleanup(db.Close)
	dt := d.beginForTests()
	defer dt.Close()
	logEvery := time.NewTicker(time.Hour)
	defer logEvery.Stop()

	rnd := rand.New(rand.NewPCG(1, 2))
	newKey := func() []byte { return append(binary.BigEndian.AppendUint64(nil, rnd.Uint64()), 1, 2, 3, 4) }
	hot := make([][]byte, hotKeys)
	for i := range hot {
		hot[i] = newKey()
	}
	pages := func() uint64 {
		info, err := db.(*mdbx.MdbxKV).Env().Info(nil)
		require.NoError(b, err)
		return info.PageOps.Cow + info.PageOps.Newly
	}
	written := func() uint64 { // bytes this process sent to disk
		io, err := os.ReadFile("/proc/self/io")
		require.NoError(b, err)
		_, after, _ := strings.Cut(string(io), "\nwrite_bytes: ")
		line, _, _ := strings.Cut(after, "\n")
		n, err := strconv.ParseUint(line, 10, 64)
		require.NoError(b, err)
		return n
	}
	var flushTook, pruneTook time.Duration
	writeStep := func(step uint64) {
		for range commitsPerStep {
			w := dt.NewWriter(db)
			put := func(k []byte) {
				require.NoError(b, w.PutWithPrev(k, make([]byte, 300+rnd.IntN(500)), step*stepSize, nil))
			}
			for range hotPerCommit {
				put(hot[rnd.IntN(hotKeys)])
			}
			for range coldPerCommit {
				put(newKey())
			}
			start := time.Now()
			require.NoError(b, db.Update(b.Context(), func(tx kv.RwTx) error { return w.Flush(b.Context(), tx) }))
			flushTook += time.Since(start)
			w.Close()
		}
	}
	var flushed, pruned uint64
	step := uint64(0)
	iterate := func() {
		before := pages()
		writeStep(step)
		flushed += pages() - before
		if step >= keep {
			before = pages()
			start := time.Now()
			require.NoError(b, db.Update(b.Context(), func(tx kv.RwTx) error {
				_, err := dt.prune(b.Context(), tx, 0, 0, (step-keep+1)*stepSize, math.MaxUint64, logEvery)
				return err
			}))
			pruneTook += time.Since(start)
			pruned += pages() - before
		}
		step++
	}
	for range keep + 2 {
		iterate()
	}
	b.Run("write+prune", func(b *testing.B) {
		flushed, pruned, flushTook, pruneTook = 0, 0, 0, 0
		var wrote uint64
		if runtime.GOOS == "linux" {
			wrote = written()
		}
		for range b.N {
			iterate()
		}
		if runtime.GOOS == "linux" {
			b.ReportMetric(float64(written()-wrote)/1e6/float64(b.N), "disk-MB/op")
		}
		b.ReportMetric(float64(flushed)/float64(b.N), "flush-pages/op")
		b.ReportMetric(float64(flushTook.Milliseconds())/float64(b.N), "flush-ms/op")
		b.ReportMetric(float64(pruned)/float64(b.N), "prune-pages/op")
		b.ReportMetric(float64(pruneTook.Milliseconds())/float64(b.N), "prune-ms/op")
	})

	for _, tc := range []struct {
		name string
		key  func() []byte
	}{
		{"get/hit", func() []byte { return hot[rnd.IntN(hotKeys)] }},
		{"get/miss", newKey},
	} {
		b.Run(tc.name, func(b *testing.B) {
			tx, err := db.BeginRo(b.Context())
			require.NoError(b, err)
			defer tx.Rollback()
			rt := d.beginForTests()
			defer rt.Close()
			rt.files = visibleFiles{{endTxNum: (step - keep) * stepSize}} // older steps are in files
			defer func() { rt.files = nil }()
			keys := make([][]byte, 100_000)
			for i := range keys {
				keys[i] = tc.key()
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if _, _, _, err := rt.getLatestFromDb(keys[i%len(keys)], tx, kv.NoStepBound); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
