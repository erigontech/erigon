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

package btindex

import (
	"os"
	"runtime/debug"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/erigontech/erigon/common/mmap"
	"github.com/erigontech/erigon/db/recsplit/eliasfano32"
	"github.com/erigontech/erigon/db/seg"
)

func TestJumpLoad(t *testing.T) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	page := os.Getpagesize()
	data, err := unix.Mmap(-1, 0, 2*page, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	require.NoError(t, err)
	defer func() { require.NoError(t, unix.Munmap(data)) }()
	ef := eliasfano32.NewEliasFano(1, 0)
	ef.AddOffset(0)
	ef.Build()
	b := bucketTree(t, 1, 0, false, false, 64)
	b.offt, _ = eliasfano32.ReadEliasFano(ef.AppendBytes(data[page-32 : page-32]))
	require.Zero(t, b.offt.Get(0))
	jump := data[page:]
	require.NoError(t, unix.Madvise(jump, unix.MADV_DONTNEED))
	require.NoError(t, unix.Mprotect(jump, unix.PROT_NONE))

	key := b.nodeKey(0)
	g := seg.NewReader(new(seg.Getter), seg.CompressNone)
	g.SetProbe(new(mmap.Probe))
	require.PanicsWithValue(t, mmap.ColdPage(uintptr(unsafe.Pointer(&jump[0]))), func() {
		_, _, _, _ = b.Get(g, key, nil)
	})
	require.Panics(t, func() { b.bs(key, nil) }, "no early jump load")
}
