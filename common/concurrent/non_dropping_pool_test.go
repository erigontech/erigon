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

package concurrent

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNonDroppingPoolIsBoundedAndKeepsItems(t *testing.T) {
	p := newNonDroppingPool[int](8, 3)
	for i := range 8 {
		require.True(t, p.Put(i))
	}
	require.False(t, p.Put(8), "a full pool must refuse, so the caller releases the item")
	require.Equal(t, 8, p.Len())

	seen := map[int]bool{}
	for v, ok := p.Get(); ok; v, ok = p.Get() {
		seen[v] = true
	}
	require.Len(t, seen, 8)
}

func TestNonDroppingPoolDisabled(t *testing.T) {
	p := NewNonDroppingPool[int](0)
	require.False(t, p.Put(1))
	_, ok := p.Get()
	require.False(t, ok)
}

func TestNonDroppingPoolParallelLosesNothing(t *testing.T) {
	const size = 64
	p := newNonDroppingPool[*int](size, 16)
	for range size {
		require.True(t, p.Put(new(int)))
	}
	var wg sync.WaitGroup
	var refused atomic.Int64 // a refused Put hands the item back to the caller
	for range 16 {
		wg.Go(func() {
			for range 10_000 {
				if v, ok := p.Get(); ok && !p.Put(v) {
					refused.Add(1)
				}
			}
		})
	}
	wg.Wait()
	require.Equal(t, size, p.Len()+int(refused.Load()))
}

// GOMAXPROCS can grow after NewNonDroppingPool, so currentP can exceed the shard count.
func TestNonDroppingPoolGOMAXPROCSGrows(t *testing.T) {
	prev := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(prev)
	const size = 8
	p := NewNonDroppingPool[*int](size)
	runtime.GOMAXPROCS(16)
	for range size {
		require.True(t, p.Put(new(int)))
	}
	var refused atomic.Int64
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			for range 5_000 {
				if v, ok := p.Get(); ok && !p.Put(v) {
					refused.Add(1)
				}
			}
		})
	}
	wg.Wait()
	require.Equal(t, size, p.Len()+int(refused.Load()))
}
