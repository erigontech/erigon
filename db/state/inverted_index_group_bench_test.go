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
	"os"
	"slices"
	"testing"

	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

// BenchmarkIIWriterStream replays a recorded writer stream (env II_STREAM), or a synthetic one when unset.
func BenchmarkIIWriterStream(b *testing.B) {
	ops := syntheticIIStream(50_000, 2_000)
	if path := os.Getenv("II_STREAM"); path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			b.Fatal(err)
		}
		if ops, err = parseIIStream(data); err != nil {
			b.Fatal(err)
		}
		ops = slices.DeleteFunc(ops, func(op iiStreamOp) bool { _, ok := iiStreamTables[op.name]; return !ok })
	}
	for _, arm := range []struct {
		name string
		arm  iiArm
		ops  []iiStreamOp
	}{
		{"A", iiArmMain, ops},
		{"B", iiArmMain, dedupIIStream(ops)},
		{"C", iiArmGroup, ops},
		{"Cdedup", iiArmGroup, dedupIIStream(ops)},
		{"D", iiArmRoaring, ops},
		{"D32", iiArmRoaring32, ops},
	} {
		b.Run(arm.name, func(b *testing.B) {
			b.ReportAllocs()
			var collects, puts uint64
			for b.Loop() {
				b.StopTimer()
				db := mdbxtest.New(b, b.TempDir(), dbcfg.ChainDB)
				tmpdir := b.TempDir()
				b.StartTimer()
				c, p, err := replayIIStream(b.Context(), db, arm.ops, arm.arm, iiGroupRAM, tmpdir)
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				db.Close()
				collects, puts = collects+c, puts+p
				b.StartTimer()
			}
			b.ReportMetric(float64(collects)/float64(b.N), "collects/op")
			b.ReportMetric(float64(puts)/float64(b.N), "puts/op")
		})
	}
}
