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
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// The code past the limit lies on a page that faults when read, so a scan that reads past
// the limit and cuts the count afterwards fails the test.
func TestLeadingJumpdestsReadsNoBytePastTheLimit(t *testing.T) {
	t.Parallel()
	page := os.Getpagesize()
	mem, err := syscall.Mmap(-1, 0, 2*page, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	require.NoError(t, err)
	defer func() { require.NoError(t, syscall.Munmap(mem)) }()
	for i := range mem[page:] {
		mem[page+i] = byte(JUMPDEST)
	}
	require.NoError(t, syscall.Mprotect(mem[page:], syscall.PROT_NONE))
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	for _, limit := range []int{1, 7, 8, 9, 16, 21} {
		code := mem[page-limit:]
		for i := range code[:limit] {
			code[i] = byte(JUMPDEST)
		}
		require.Equal(t, uint64(limit), leadingJumpdests(code, uint64(limit)), "limit %d", limit)
	}
}
