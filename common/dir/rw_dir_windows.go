// Copyright 2024 The Erigon Authors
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

//go:build windows

package dir

import (
	"errors"
	"os"
	"path/filepath"
	"unsafe"

	"golang.org/x/sys/windows"
)

func ReadDir(name string) ([]os.DirEntry, error) {
	files, err := os.ReadDir(name)
	if err != nil {
		// some windows remote drived return this error
		// when they are empty - should really be handled
		// in os.ReadDir but is not
		// - looks likely fixed in go 1.22
		if errors.Is(err, windows.ERROR_NO_MORE_FILES) {
			return nil, nil
		}
	}
	return files, err
}

func renameAtomic(tmpPath, path string) error {
	err := os.Rename(tmpPath, path)
	if !errors.Is(err, windows.ERROR_ACCESS_DENIED) {
		return err
	}
	src, srcErr := windows.UTF16PtrFromString(tmpPath)
	name, nameErr := windows.UTF16FromString(filepath.Base(path))
	if srcErr != nil || nameErr != nil || len(name) > windows.MAX_PATH {
		return err
	}
	h, openErr := windows.CreateFile(src, windows.DELETE, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if openErr != nil {
		return err
	}
	defer func() { _ = windows.CloseHandle(h) }()
	info := struct {
		Flags          uint32
		RootDirectory  windows.Handle
		FileNameLength uint32
		FileName       [windows.MAX_PATH]uint16
	}{
		Flags:          windows.FILE_RENAME_REPLACE_IF_EXISTS | windows.FILE_RENAME_POSIX_SEMANTICS | windows.FILE_RENAME_IGNORE_READONLY_ATTRIBUTE,
		FileNameLength: uint32(len(name)-1) * 2,
	}
	copy(info.FileName[:], name)
	const fileRenameInformationEx = 65
	if renameErr := windows.NtSetInformationFile(h, &windows.IO_STATUS_BLOCK{}, (*byte)(unsafe.Pointer(&info)), uint32(unsafe.Sizeof(info)), fileRenameInformationEx); renameErr != nil {
		return err
	}
	return nil
}
