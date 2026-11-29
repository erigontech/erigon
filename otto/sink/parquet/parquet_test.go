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

package parquet

import (
	"bytes"
	"context"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/stretchr/testify/require"
)

var nested = arrow.NewSchema([]arrow.Field{
	{Name: "number", Type: arrow.PrimitiveTypes.Uint64},
	{Name: "transactions", Type: arrow.ListOf(arrow.StructOf(
		arrow.Field{Name: "index", Type: arrow.PrimitiveTypes.Uint32},
		arrow.Field{Name: "to", Type: &arrow.FixedSizeBinaryType{ByteWidth: 20}, Nullable: true},
	))},
}, &bundleMetadata)

var bundleMetadata = arrow.NewMetadata([]string{"otto.bundle.version"}, []string{"1"})

func TestWriteKeepsEveryBatchAsARowGroup(t *testing.T) {
	var stream bytes.Buffer
	w := ipc.NewWriter(&stream, ipc.WithSchema(nested))
	for batch := range 2 {
		require.NoError(t, w.Write(batchOf(t, uint64(batch*10), 3)))
	}
	require.NoError(t, w.Close())

	var out bytes.Buffer
	require.NoError(t, Write(&stream, &out))

	pf, err := file.NewParquetReader(bytes.NewReader(out.Bytes()))
	require.NoError(t, err)
	require.Equal(t, 2, pf.NumRowGroups())
	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	require.NoError(t, err)
	table, err := fr.ReadTable(context.Background())
	require.NoError(t, err)
	defer table.Release()
	require.EqualValues(t, 6, table.NumRows())
	schema, err := fr.Schema()
	require.NoError(t, err)
	version, ok := schema.Metadata().GetValue("otto.bundle.version")
	require.True(t, ok)
	require.Equal(t, "1", version)
	numbers := table.Column(0).Data().Chunk(0).(*array.Uint64)
	require.Equal(t, uint64(10), numbers.Value(3))
	txs := table.Column(1).Data().Chunk(0).(*array.List)
	start, end := txs.ValueOffsets(5)
	require.EqualValues(t, 2, end-start, "block 12 holds two transactions")
}

type closeRecorder struct {
	bytes.Buffer
	closed bool
}

func (c *closeRecorder) Close() error { c.closed = true; return nil }

func TestWriteLeavesTheWriterOpen(t *testing.T) {
	var stream bytes.Buffer
	w := ipc.NewWriter(&stream, ipc.WithSchema(nested))
	require.NoError(t, w.Write(batchOf(t, 0, 1)))
	require.NoError(t, w.Close())
	out := &closeRecorder{}
	require.NoError(t, Write(&stream, out))
	require.False(t, out.closed, "the caller owns the writer")
}

func TestWriteRefusesAStreamThatEndsBadly(t *testing.T) {
	var stream bytes.Buffer
	w := ipc.NewWriter(&stream, ipc.WithSchema(nested))
	require.NoError(t, w.Write(batchOf(t, 0, 3)))
	require.NoError(t, w.Close())
	cut := stream.Bytes()[:stream.Len()-20]
	require.Error(t, Write(bytes.NewReader(cut), &bytes.Buffer{}))
}

// batchOf builds n blocks numbered from first; block first+i holds i transactions.
func batchOf(t *testing.T, first uint64, n int) arrow.RecordBatch {
	t.Helper()
	b := array.NewRecordBuilder(memory.DefaultAllocator, nested)
	defer b.Release()
	txs := b.Field(1).(*array.ListBuilder)
	tx := txs.ValueBuilder().(*array.StructBuilder)
	for i := range n {
		b.Field(0).(*array.Uint64Builder).Append(first + uint64(i))
		txs.Append(true)
		for j := range i {
			tx.Append(true)
			tx.FieldBuilder(0).(*array.Uint32Builder).Append(uint32(j))
			tx.FieldBuilder(1).(*array.FixedSizeBinaryBuilder).AppendNull()
		}
	}
	return b.NewRecordBatch()
}
