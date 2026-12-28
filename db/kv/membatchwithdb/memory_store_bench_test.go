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

package membatchwithdb

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

func BenchmarkMemStoreCursorNext(b *testing.B) {
	const rows = 10_000
	s := newMemStore()
	k, v := make([]byte, 32), make([]byte, 64)
	for i := range rows {
		binary.BigEndian.PutUint64(k, uint64(i))
		require.NoError(b, s.Put("test", k, v))
	}
	c, err := s.Cursor("test")
	require.NoError(b, err)
	defer c.Close()
	for b.Loop() {
		n := 0
		for k, _, err := c.First(); k != nil; k, _, err = c.Next() {
			if err != nil {
				b.Fatal(err)
			}
			n++
		}
		if n != rows {
			b.Fatalf("read %d rows, want %d", n, rows)
		}
	}
}
