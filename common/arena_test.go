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

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestArenaGrowsGeometrically(t *testing.T) {
	var a Arena
	a.Intern([]byte("addr"))
	require.Equal(t, arenaChunkMin, cap(a.buf), "a fresh arena must not pay for a full chunk")

	block := make([]byte, arenaChunkMin)
	a.Intern(block)
	require.Equal(t, 2*arenaChunkMin, cap(a.buf), "each chunk must double the previous one")

	for cap(a.buf) < arenaChunkMax {
		a.Intern(block)
	}
	require.Equal(t, arenaChunkMax, cap(a.buf))
	for range 128 {
		a.Intern(block)
	}
	require.Equal(t, arenaChunkMax, cap(a.buf), "chunk size must stay capped")

	a.Reset()
	require.Empty(t, a.buf)
	require.Positive(t, cap(a.buf), "reset must keep the grown capacity")
}
