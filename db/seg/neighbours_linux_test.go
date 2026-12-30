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

package seg

import (
	"os"
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestLoadNeighbours(t *testing.T) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	page := os.Getpagesize()
	data, err := unix.Mmap(-1, 0, 3*page, unix.PROT_NONE, unix.MAP_PRIVATE|unix.MAP_ANON)
	require.NoError(t, err)
	defer func() { require.NoError(t, unix.Munmap(data)) }()
	middle := data[page : 2*page]
	require.NoError(t, unix.Mprotect(middle, unix.PROT_READ))
	const header = 137
	g := Getter{data: data[header:], dataOffset: header}
	for _, pos := range []int{page, 2*page - 1} {
		g.Reset(uint64(pos - header))
		require.NotPanics(t, g.LoadNeighbours, "file offset %d", pos)
	}
	require.NoError(t, unix.Mprotect(middle, unix.PROT_NONE))
	g.Reset(uint64(page + 512 - header))
	require.Panics(t, g.LoadNeighbours, "no load inside the page")
}
