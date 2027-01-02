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

package mmap

import (
	"fmt"
	"os"

	mmapgo "github.com/edsrzf/mmap-go"
)

// Ro is a read-only file mapping. Writing through it faults.
type Ro []byte

// Rw is a read-write file mapping. Changes reach the file lazily; call Sync to
// force them out.
type Rw []byte

// Scratch is a writable view of a temporary file. [Scratch.Unmap] releases
// the view without forcing dirty pages to disk.
type Scratch []byte

// OpenRo by-default sets MADV_RANDOM - because all files size >> RAM
// mmap 1 file multiple times with different `madv` - is ok (Linux supports)
// mmap 1 file-region multiple times with different `madv` - is ok (Linux supports)
func OpenRo(f *os.File, size int) (Ro, error) {
	if err := checkSize(f, size); err != nil {
		return nil, err
	}
	m, err := mmapgo.MapRegion(f, size, mmapgo.RDONLY, 0, 0)
	if err != nil {
		return nil, err
	}
	if err := MadviseRandom(m); err != nil { // ENOSYS is already tolerated inside
		_ = m.Unmap()
		return nil, err
	}
	registerMapping(m, f)
	return Ro(m), nil
}

// OpenRw returns a writable file mapping. On Windows, [Rw.Unmap] flushes the
// file through its original handle, so keep f open until Unmap returns.
// Use [OpenScratch] for disposable work files.
func OpenRw(f *os.File, size int) (Rw, error) {
	if err := checkSize(f, size); err != nil {
		return nil, err
	}
	m, err := mmapgo.MapRegion(f, size, mmapgo.RDWR, 0, 0)
	if err != nil {
		return nil, err
	}
	return Rw(m), nil
}

// checkSize requires an explicit positive length. mmap-go treats a negative
// length as the size of the whole file. On Windows, a zero length can map a
// non-empty file but leave the Go slice empty. Unmap would then skip the view
// and leak it.
func checkSize(f *os.File, size int) error {
	if size <= 0 {
		return fmt.Errorf("mmap %s: size must be positive, got %d", f.Name(), size)
	}
	return nil
}

// Unmap releases the mapping and nils m, so a use-after-unmap panics on a nil slice instead of
// reading whatever the kernel put at that address next.
func (m *Ro) Unmap() error {
	if len(*m) == 0 {
		*m = nil
		return nil
	}
	unregisterMapping(*m)
	return (*mmapgo.MMap)(m).Unmap()
}

func (m *Rw) Unmap() error {
	if len(*m) == 0 {
		*m = nil
		return nil
	}
	return (*mmapgo.MMap)(m).Unmap()
}

func (m Rw) Sync() error { return mmapgo.MMap(m).Flush() }
