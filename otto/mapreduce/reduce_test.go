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
	"os"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

func prebuiltPartials(t *testing.T) []string {
	t.Helper()
	dir := t.TempDir()
	return []string{
		writePartial(t, dir, "a.arrow", []string{"swap", "transfer"}, []int64{1, 2}),
		writePartial(t, dir, "b.arrow", []string{"transfer"}, []int64{3}),
		writePartial(t, dir, "c.arrow", []string{"blob", "swap"}, []int64{4, 5}),
		writePartial(t, dir, "d.arrow", []string{"approve"}, []int64{6}),
		writePartial(t, dir, "e.arrow", []string{"swap"}, []int64{7}),
	}
}

func TestReduceTreeMatchesASinglePass(t *testing.T) {
	partials := prebuiltPartials(t)
	single, err := Reduce(t.Context(), testMap("sum"), partials, len(partials), t.TempDir())
	require.NoError(t, err)
	tree, err := Reduce(t.Context(), testMap("sum"), partials, 2, t.TempDir())
	require.NoError(t, err)

	require.Equal(t, map[string]int64{"approve": 6, "blob": 4, "swap": 13, "transfer": 5}, readCounts(t, single))
	singleBytes, err := os.ReadFile(single)
	require.NoError(t, err)
	treeBytes, err := os.ReadFile(tree)
	require.NoError(t, err)
	require.Equal(t, singleBytes, treeBytes, "re-reducing partials of partials gives what one pass over the range gives")
}

func TestReduceRefusesPartialsOfAnotherSchema(t *testing.T) {
	partials := prebuiltPartials(t)
	other := arrow.NewSchema([]arrow.Field{{Name: "key", Type: arrow.BinaryTypes.String}}, nil)
	f, err := os.Create(partials[0] + ".other")
	require.NoError(t, err)
	b := array.NewRecordBuilder(memory.DefaultAllocator, other)
	b.Field(0).(*array.StringBuilder).Append("swap")
	rec := b.NewRecordBatch()
	w := ipc.NewWriter(f, ipc.WithSchema(other))
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())
	rec.Release()
	b.Release()

	_, err = Reduce(t.Context(), testMap("sum"), append(partials, f.Name()), len(partials)+1, t.TempDir())
	require.ErrorContains(t, err, "schema")
}

func TestReduceNeedsAFanInOfTwo(t *testing.T) {
	_, err := Reduce(t.Context(), testMap("sum"), prebuiltPartials(t), 1, t.TempDir())
	require.ErrorContains(t, err, "fan-in")
}
