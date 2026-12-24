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

package snapshotsync

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
)

func BenchmarkPQRegistrationsReplayAddDiff(b *testing.B) {
	cfg := hezeAtSlot4Config()
	for _, size := range []int{1_000, 100_000, 1_000_000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			pre := solid.NewPQRegistrations(1<<20, 1<<20)
			for i := range size {
				pre.Validators.Append(&solid.ValidatorPQRegistration{ValidatorIndex: uint64(i)})
			}
			post := solid.NewPQRegistrations(1<<20, 1<<20)
			for i := range size {
				post.Validators.Append(&solid.ValidatorPQRegistration{ValidatorIndex: uint64(i)})
			}
			post.Validators.Get(0).PQData[0] = 1
			full, diff := pqFullRowOf(b, base_encoding.PQRegistrationsNoPreviousRow, pre), pqDiffRowOf(b, 4, pre, post)

			replay := NewPQRegistrationsReplay(cfg)
			require.NoError(b, replay.Add(4, full))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				replay.lastRow = 4
				require.NoError(b, replay.Add(10, diff))
			}
		})
	}
}
