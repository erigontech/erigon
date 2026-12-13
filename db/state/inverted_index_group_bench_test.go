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

	"github.com/c2h5oh/datasize"

	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

// BenchmarkIIWriterStream replays a synthetic writer stream.
func BenchmarkIIWriterStream(b *testing.B) {
	ops := syntheticIIStream(50_000, 2_000)
	for _, arm := range []struct {
		name     string
		groupRAM datasize.ByteSize
	}{{"group", iiGroupRAM}, {"etl", 0}} {
		b.Run(arm.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				db := mdbxtest.New(b, b.TempDir(), dbcfg.ChainDB)
				b.Cleanup(db.Close)
				tmpdir := b.TempDir()
				b.StartTimer()
				err := replayIIStream(b.Context(), db, ops, arm.groupRAM, tmpdir)
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				db.Close()
				b.StartTimer()
			}
		})
	}
}
