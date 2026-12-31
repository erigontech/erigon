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

package accounts

import (
	"encoding/binary"
	"runtime"
	"testing"
	"time"

	"github.com/erigontech/erigon/common"
)

func BenchmarkCanonToWeak(b *testing.B) {
	keys := int64(1 << 20)
	if testing.Short() {
		keys = 1 << 16
	}
	for b.Loop() {
		b.StopTimer()
		c := newCanonTable[common.Hash](keys + 1)
		for i := range keys {
			var k common.Hash
			binary.BigEndian.PutUint64(k[:], uint64(i))
			c.intern(k)
		}
		old := c.swap()
		runtime.GC()
		b.StartTimer()
		c.toWeak(old)
		b.StopTimer()
		for c.weak.Size() > 0 { // cleanups run after runtime.GC returns; they must not overlap the next timed migration
			runtime.GC()
			time.Sleep(time.Millisecond)
		}
		b.StartTimer()
	}
}
