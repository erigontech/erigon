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

package common

import (
	"runtime"
	"sync"
)

// ParallelChunks calls fn on consecutive ranges [lo, hi) that cover [0, n), in parallel, and
// returns when all calls return. A range holds at least minChunk items, so small n runs on the
// calling goroutine.
func ParallelChunks(n, minChunk int, fn func(lo, hi int)) {
	chunk := max(minChunk, (n+runtime.GOMAXPROCS(0)-1)/runtime.GOMAXPROCS(0))
	if n <= chunk {
		if n > 0 {
			fn(0, n)
		}
		return
	}
	var wg sync.WaitGroup
	for lo := chunk; lo < n; lo += chunk {
		wg.Go(func() { fn(lo, min(lo+chunk, n)) })
	}
	fn(0, chunk)
	wg.Wait()
}
