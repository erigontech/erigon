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

package exec

import (
	"os"
	"runtime/debug"
	"testing"
	"unsafe"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
)

type mappedValueTx struct {
	kv.TemporalTx
	value []byte
}

func (tx *mappedValueTx) GetLatest(kv.Domain, []byte, kv.GetLatestOptions) ([]byte, kv.Step, error) {
	return tx.value, 1, nil
}

func TestBranchPrefetchLoadsLeafValueLastPage(t *testing.T) {
	page := os.Getpagesize()
	mem, err := unix.Mmap(-1, 0, 2*page, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_ANON|unix.MAP_PRIVATE)
	require.NoError(t, err)
	defer func() { require.NoError(t, unix.Munmap(mem)) }()
	require.NoError(t, unix.Mprotect(mem[page:], unix.PROT_NONE))

	seen, err := lru.New[string, struct{}](16)
	require.NoError(t, err)
	c := &branchPrefetchContext{
		balCommitmentContext: &balCommitmentContext{tx: &mappedValueTx{value: mem[page-8 : page+1]}},
		seen:                 seen,
	}
	acc := common.Address{19: 0x01}

	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	faultAddr := func() (addr uintptr) {
		defer func() {
			if r := recover(); r != nil {
				fault, ok := r.(interface{ Addr() uintptr })
				if !ok {
					panic(r)
				}
				addr = fault.Addr()
			}
		}()
		c.PrefetchLeaf(make([]byte, 64), acc[:], nil)
		return 0
	}()
	protected := uintptr(unsafe.Pointer(&mem[page]))
	require.True(t, faultAddr >= protected && faultAddr < protected+uintptr(page),
		"the leaf prefetch must load the last page of a value that crosses a page boundary, fault at %#x, protected page at %#x", faultAddr, protected)
}
