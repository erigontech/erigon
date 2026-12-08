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
	"errors"
	"os"
	"slices"
	"testing"

	"github.com/c2h5oh/datasize"

	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

// parseIIStream decodes records 'A'|'F', name length, name, then for 'A': txNum u64, key length u16, key.
func parseIIStream(data []byte) ([]iiStreamOp, error) {
	var ops []iiStreamOp
	for len(data) > 0 {
		if len(data) < 2 || len(data) < 2+int(data[1]) || (data[0] != 'A' && data[0] != 'F') {
			return nil, errors.New("bad stream record")
		}
		op := iiStreamOp{flush: data[0] == 'F', name: string(data[2 : 2+data[1]])}
		data = data[2+data[1]:]
		if !op.flush {
			if len(data) < 10 || len(data) < 10+int(binary.BigEndian.Uint16(data[8:])) {
				return nil, errors.New("truncated stream add")
			}
			op.txNum = binary.BigEndian.Uint64(data)
			keyLen := int(binary.BigEndian.Uint16(data[8:]))
			op.key, data = data[10:10+keyLen], data[10+keyLen:]
		}
		ops = append(ops, op)
	}
	return ops, nil
}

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
		name     string
		groupRAM datasize.ByteSize
	}{{"group", iiGroupRAM}, {"etl", 0}} {
		b.Run(arm.name, func(b *testing.B) {
			b.ReportAllocs()
			iiSpills.Store(0)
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
			b.ReportMetric(float64(iiSpills.Load())/float64(b.N), "spills/op")
		})
	}
}
