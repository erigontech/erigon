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

package mapreduce

import (
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

const testMapArg = "otto-test-map"

// The test binary doubles as the maps under test: run with testMapArg it is the named map.
var testMaps = map[string]func() int{
	"copy": func() int {
		if _, err := io.Copy(os.Stdout, os.Stdin); err != nil {
			return 1
		}
		return 0
	},
	"sum": sumCounts,
	"fail": func() int {
		_, _ = os.Stdout.WriteString("half a partial")
		_, _ = os.Stderr.WriteString("map gave up")
		return 1
	},
}

func TestMain(m *testing.M) {
	if len(os.Args) == 3 && os.Args[1] == testMapArg {
		os.Exit(testMaps[os.Args[2]]())
	}
	os.Exit(m.Run())
}

func testMap(name string) Subprocess {
	return Subprocess{Path: os.Args[0], Args: []string{testMapArg, name}}
}

var countSchema = arrow.NewSchema([]arrow.Field{
	{Name: "key", Type: arrow.BinaryTypes.String},
	{Name: "count", Type: arrow.PrimitiveTypes.Int64},
}, nil)

// sumCounts sums the counts of each key, emitted in key order so that its output is a function of
// the counts alone.
func sumCounts() int {
	r, err := ipc.NewReader(os.Stdin)
	if err != nil {
		return 1
	}
	defer r.Release()
	sums := map[string]int64{}
	for r.Next() {
		rec := r.RecordBatch()
		keys, counts := rec.Column(0).(*array.String), rec.Column(1).(*array.Int64)
		for i := range int(rec.NumRows()) {
			sums[keys.Value(i)] += counts.Value(i)
		}
	}
	if r.Err() != nil {
		return 1
	}
	keys := slices.Sorted(func(yield func(string) bool) {
		for k := range sums {
			if !yield(k) {
				return
			}
		}
	})
	counts := make([]int64, len(keys))
	for i, k := range keys {
		counts[i] = sums[k]
	}
	if err := writeCounts(os.Stdout, keys, counts); err != nil {
		return 1
	}
	return 0
}

func writeCounts(w io.Writer, keys []string, counts []int64) error {
	b := array.NewRecordBuilder(memory.DefaultAllocator, countSchema)
	defer b.Release()
	b.Field(0).(*array.StringBuilder).AppendValues(keys, nil)
	b.Field(1).(*array.Int64Builder).AppendValues(counts, nil)
	rec := b.NewRecordBatch()
	defer rec.Release()
	iw := ipc.NewWriter(w, ipc.WithSchema(countSchema))
	if err := iw.Write(rec); err != nil {
		return err
	}
	return iw.Close()
}

func writePartial(t *testing.T, dir, name string, keys []string, counts []int64) string {
	t.Helper()
	path := filepath.Join(dir, name)
	f, err := os.Create(path)
	require.NoError(t, err)
	defer f.Close()
	require.NoError(t, writeCounts(f, keys, counts))
	return path
}

func readCounts(t *testing.T, path string) map[string]int64 {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	r, err := ipc.NewReader(f)
	require.NoError(t, err)
	defer r.Release()
	got := map[string]int64{}
	for r.Next() {
		rec := r.RecordBatch()
		keys, counts := rec.Column(0).(*array.String), rec.Column(1).(*array.Int64)
		for i := range int(rec.NumRows()) {
			got[keys.Value(i)] += counts.Value(i)
		}
	}
	require.NoError(t, r.Err())
	return got
}
