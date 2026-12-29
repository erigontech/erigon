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
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
	btree2 "github.com/tidwall/btree"

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/statecfg"
)

// BenchmarkDomainIteratePrefix walks one contract's storage over 8 files and 3 DB steps, as a self-destruct does.
func BenchmarkDomainIteratePrefix(b *testing.B) {
	const (
		stepSize      = uint64(16)
		fileSteps     = 8
		dbSteps       = 3
		smallPerStep  = 20_000 // contracts with 1 slot
		mediumPerStep = 100    // contracts with 100 slots
	)
	db, d := testDbAndDomainOfStep(b, statecfg.Schema.StorageDomain, stepSize)
	rnd := rand.New(rand.NewPCG(1, 2))
	newBytes := func(n int) []byte {
		k := make([]byte, n)
		for i := range k {
			k[i] = byte(rnd.Uint32())
		}
		return k
	}
	medium := make([][]byte, mediumPerStep)
	for i := range medium {
		medium[i] = newBytes(length.Addr)
	}
	absent := make([][]byte, 10_000)
	for i := range absent {
		absent[i] = newBytes(length.Addr)
	}

	tx, err := db.BeginRw(b.Context())
	require.NoError(b, err)
	defer tx.Rollback()
	dt := d.beginForTests()
	for step := range uint64(fileSteps + dbSteps) {
		w := dt.NewWriter(db)
		for range smallPerStep {
			require.NoError(b, w.PutWithPrev(newBytes(length.Addr+length.Hash), newBytes(8), step*stepSize, nil))
		}
		for _, addr := range medium {
			for range 100 {
				require.NoError(b, w.PutWithPrev(append(addr[:length.Addr:length.Addr], newBytes(length.Hash)...), newBytes(8), step*stepSize, nil))
			}
		}
		require.NoError(b, w.Flush(b.Context(), tx))
		w.Close()
	}
	dt.Close()
	for step := range kv.Step(fileSteps) {
		require.NoError(b, d.collateBuildIntegrate(b.Context(), step, tx, background.NewProgressSet()))
	}

	dt = d.beginForTests()
	defer dt.Close()
	require.Len(b, dt.files, fileSteps)
	for _, tc := range []struct {
		name     string
		prefixes [][]byte
		slots    int
	}{
		{"absent", absent, 0},
		{fmt.Sprintf("slots=%d", 100*(fileSteps+dbSteps)), medium, 100 * (fileSteps + dbSteps)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := range b.N {
				var ramIter btree2.MapIter[string, []dataWithTxNum]
				slots := 0
				if err := dt.debugIteratePrefixLatest(tc.prefixes[i%len(tc.prefixes)], ramIter, func(k, v []byte) (bool, error) {
					slots++
					return true, nil
				}, tx); err != nil {
					b.Fatal(err)
				}
				if slots != tc.slots {
					b.Fatalf("got %d slots, want %d", slots, tc.slots)
				}
			}
		})
	}
}
