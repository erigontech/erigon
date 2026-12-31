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

//go:build linux

package disk

import (
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStorageGaugesMatchProcStorageBytes(t *testing.T) {
	r, w, err := os.Pipe()
	require.NoError(t, err)
	defer r.Close()
	defer w.Close()
	page := make([]byte, 4096)
	for range 16 {
		_, err = w.Write(page)
		require.NoError(t, err)
		_, err = io.ReadFull(r, page)
		require.NoError(t, err)
	}

	f, err := os.Create(filepath.Join(t.TempDir(), "storage"))
	require.NoError(t, err)
	defer f.Close()
	_, err = f.Write(page[:1])
	require.NoError(t, err)
	require.NoError(t, f.Sync())

	readBytes.SetUint64(math.MaxUint32)
	writeBytes.SetUint64(math.MaxUint32)
	readFrom, writtenFrom := procStorageBytes(t)
	require.NoError(t, UpdatePrometheusDiskStats())
	readTo, writtenTo := procStorageBytes(t)

	read, written := readBytes.GetValueUint64(), writeBytes.GetValueUint64()
	require.GreaterOrEqual(t, read, readFrom)
	require.LessOrEqual(t, read, readTo)
	require.GreaterOrEqual(t, written, writtenFrom)
	require.LessOrEqual(t, written, writtenTo)
}

func procStorageBytes(t *testing.T) (read, written uint64) {
	t.Helper()
	data, err := os.ReadFile("/proc/self/io")
	require.NoError(t, err)
	var rchar, wchar, syscr, syscw uint64
	_, err = fmt.Sscanf(string(data), "rchar: %d\nwchar: %d\nsyscr: %d\nsyscw: %d\nread_bytes: %d\nwrite_bytes: %d\n",
		&rchar, &wchar, &syscr, &syscw, &read, &written)
	require.NoError(t, err)
	return read, written
}
