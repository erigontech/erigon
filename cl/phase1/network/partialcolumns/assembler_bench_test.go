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
package partialcolumns

import (
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/das"
)

// BenchmarkVerifyPartialCells shows the fixed cost of a KZG call, which is why the assembler makes batches.
func BenchmarkVerifyPartialCells(b *testing.B) {
	cells := realCells(b, 21, 32)
	for _, n := range []int{1, 21, 168, maxBatchCells} {
		b.Run(fmt.Sprintf("cells=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := das.VerifyPartialCells(cells[:n]); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N*n), "us/cell")
		})
	}
}

// BenchmarkAssembler assembles the columns of a supernode without the KZG cost. Two sources send every cell.
func BenchmarkAssembler(b *testing.B) {
	const blobs, columns, sources = 21, 128, 2
	info := blockInfo{slot: 10, version: clparams.GloasVersion, blobs: blobs}
	messages := make([][]das.PartialCell, columns)
	for column := range messages {
		info.columns = append(info.columns, uint64(column))
		messages[column] = testCells(uint64(column), blobs)
	}
	stored := make(chan int, columns)
	a := newAssembler(b.Context(), func(_ context.Context, sidecars []*cltypes.DataColumnSidecar) error {
		stored <- len(sidecars)
		return nil
	}, nil)
	a.verify = func([]das.PartialCell) error { return nil }
	b.ReportAllocs()
	for b.Loop() {
		info.slot++
		binary.BigEndian.PutUint64(info.root[:], info.slot)
		a.addBlock(info)
		for source := range sources {
			for _, cells := range messages {
				if err := a.addCells(fmt.Sprint(source), info.root, slices.Clone(cells)); err != nil {
					b.Fatal(err)
				}
			}
		}
		for n := 0; n < columns; {
			n += <-stored
		}
	}
}
