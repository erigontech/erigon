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

//go:build unix

package vm

import (
	"os"
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// The code past the limit lies on a page that faults when read, so a scan that reads past
// the limit and cuts the count afterwards fails the test.
func TestLeadingJumpdestsReadsNoBytePastTheLimit(t *testing.T) {
	t.Parallel()
	page := os.Getpagesize()
	mem, err := unix.Mmap(-1, 0, 2*page, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_ANON|unix.MAP_PRIVATE)
	require.NoError(t, err)
	defer func() { require.NoError(t, unix.Munmap(mem)) }()
	for i := range mem[:page] {
		mem[i] = byte(JUMPDEST)
	}
	require.NoError(t, unix.Mprotect(mem[page:], unix.PROT_NONE))
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	for _, limit := range []int{0, 1, 7, 8, 9, 16, 21} {
		require.Equal(t, uint64(limit), leadingJumpdests(mem[page-limit:], uint64(limit)), "limit %d", limit)
	}
}
