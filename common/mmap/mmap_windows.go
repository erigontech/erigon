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

package mmap

import (
	"os"
	"runtime"
	"unsafe"

	"golang.org/x/sys/windows"
)

// OpenScratch maps the first size bytes of f for temporary use.
// The size must be positive. The file must be open for reading and writing
// and already contain at least size bytes.
//
// After OpenScratch succeeds, you may close f and keep using the view.
// To release it, call [Scratch.Unmap] on the original slice.
func OpenScratch(f *os.File, size int) (Scratch, error) {
	if err := checkSize(f, size); err != nil {
		return nil, err
	}
	// mmap-go calls FlushFileBuffers under a process-wide lock when it unmaps
	// a writable file. Map scratch files directly to avoid that flush.
	section, err := windows.CreateFileMapping(windows.Handle(f.Fd()), nil, windows.PAGE_READWRITE, 0, 0, nil)
	runtime.KeepAlive(f)
	if err != nil {
		return nil, os.NewSyscallError("CreateFileMapping", err)
	}
	addr, err := windows.MapViewOfFile(section, windows.FILE_MAP_WRITE, 0, 0, uintptr(size))
	// The view keeps the section alive after its handle is closed.
	_ = windows.CloseHandle(section)
	if err != nil {
		return nil, os.NewSyscallError("MapViewOfFile", err)
	}
	// MapViewOfFile returns a Windows-owned pointer encoded as a uintptr.
	base := *(**byte)(unsafe.Pointer(&addr))
	return unsafe.Slice(base, size), nil
}

func (m *Scratch) Unmap() error {
	if len(*m) > 0 {
		addr := uintptr(unsafe.Pointer(unsafe.SliceData(*m)))
		if err := windows.UnmapViewOfFile(addr); err != nil {
			return os.NewSyscallError("UnmapViewOfFile", err)
		}
	}
	*m = nil
	return nil
}

func MadviseSequential(mmapHandle1 []byte) error { return nil }
func MadviseNormal(mmapHandle1 []byte) error     { return nil }
func MadviseWillNeed(mmapHandle1 []byte) error   { return nil }
func MadviseRandom(mmapHandle1 []byte) error     { return nil }
