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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestShardedCounterSumsAcrossShards(t *testing.T) {
	var c ShardedCounter
	require.Zero(t, c.Sum())
	shard := c.Add(3)
	c.AddAt(shard, -1)
	require.Equal(t, int64(2), c.Sum())
}

// Adds and releases on different Ps, and after GOMAXPROCS grows, still sum exactly.
func TestShardedCounterParallel(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(2))
	var c ShardedCounter
	c.Add(0)
	runtime.GOMAXPROCS(16)
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			for range 10_000 {
				c.Add(1)
				runtime.Gosched()
				c.Add(-1)
			}
			c.Add(1)
		})
	}
	wg.Wait()
	require.Equal(t, int64(32), c.Sum())
}
