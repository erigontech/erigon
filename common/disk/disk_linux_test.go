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
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStorageGaugesExcludePipeTraffic(t *testing.T) {
	const payload = 8 << 20
	r, w, err := os.Pipe()
	require.NoError(t, err)
	defer r.Close()
	defer w.Close()

	require.NoError(t, UpdatePrometheusDiskStats())
	readGaugeBefore, writtenGaugeBefore := readBytes.GetValueUint64(), writeBytes.GetValueUint64()

	writeErr := make(chan error, 1)
	go func() {
		_, pipeErr := w.Write(make([]byte, payload))
		writeErr <- pipeErr
	}()
	_, err = io.CopyN(io.Discard, r, payload)
	require.NoError(t, err)
	require.NoError(t, <-writeErr)

	readFrom, writtenFrom := procStorageBytes(t)
	require.NoError(t, UpdatePrometheusDiskStats())
	readTo, writtenTo := procStorageBytes(t)

	read, written := readBytes.GetValueUint64(), writeBytes.GetValueUint64()
	require.Less(t, read-readGaugeBefore, uint64(payload), "pipe reads counted as storage reads")
	require.Less(t, written-writtenGaugeBefore, uint64(payload), "pipe writes counted as storage writes")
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
