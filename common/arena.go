// Copyright 2021 The Erigon Authors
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

package common

// Arena copies byte slices into shared chunks, so many small copies cost one allocation per chunk.
// A slice it returns is valid until Reset, which reuses the last chunk.
type Arena struct {
	buf []byte
}

// Grows geometrically: a fresh arena is often built per block, so a block touching two keys must not pay the full chunk.
const (
	arenaChunkMin = 1024
	arenaChunkMax = 64 * 1024
)

func (a *Arena) Intern(b []byte) []byte {
	if len(b) > arenaChunkMax {
		return append([]byte(nil), b...)
	}
	if cap(a.buf)-len(a.buf) < len(b) {
		next := max(cap(a.buf)*2, arenaChunkMin)
		a.buf = make([]byte, 0, min(max(next, len(b)), arenaChunkMax))
	}
	off := len(a.buf)
	a.buf = append(a.buf, b...)
	return a.buf[off : off+len(b) : off+len(b)]
}

func (a *Arena) Reset() { a.buf = a.buf[:0] }
