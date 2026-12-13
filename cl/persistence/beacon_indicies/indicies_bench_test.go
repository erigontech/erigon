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

package beacon_indicies

import (
	"runtime"
	"testing"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

func BenchmarkWriteBeaconBlock(b *testing.B) {
	db := mdbxtest.NewTestDB(b, dbcfg.ChainDB)
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
	block.Block.Slot = 42
	block.EncodingSizeSSZ()

	b.Run("warm", func(b *testing.B) {
		tx, err := db.BeginRw(b.Context())
		if err != nil {
			b.Fatal(err)
		}
		defer tx.Rollback()
		b.ReportAllocs()
		for b.Loop() {
			if err := WriteBeaconBlock(tx, block); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("gcBetweenWrites", func(b *testing.B) {
		tx, err := db.BeginRw(b.Context())
		if err != nil {
			b.Fatal(err)
		}
		defer tx.Rollback()
		b.ReportAllocs()
		for b.Loop() {
			b.StopTimer()
			runtime.GC()
			runtime.GC()
			b.StartTimer()
			if err := WriteBeaconBlock(tx, block); err != nil {
				b.Fatal(err)
			}
		}
	})
}
