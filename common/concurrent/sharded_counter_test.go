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
	"time"

	"github.com/stretchr/testify/require"
)

func TestShardedCounterLoadSumsShards(t *testing.T) {
	var c ShardedCounter
	require.Zero(t, c.Load())
	c.Add(3)
	c.Add(-1)
	require.Equal(t, int64(2), c.Load())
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
	require.Equal(t, int64(32), c.Load())
}

// Holders on different Ps take turns: each drops the pin of the one before it, then takes a pin
// for the one after it. The true count never falls below 1, but the subtraction and the add of a
// turn land on a shard other than those of the next turn.
func TestShardedCounterLoadSeesAPinHandedOver(t *testing.T) {
	holders := max(min(runtime.NumCPU()-2, 8), 2)
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(256)) // many shards make a Load slow enough to span several turns
	var c ShardedCounter
	c.Add(2)
	var turn atomic.Int64
	var stop atomic.Bool
	var wg sync.WaitGroup
	for h := range holders {
		wg.Go(func() {
			for !stop.Load() {
				if turn.Load() != int64(h) {
					continue
				}
				c.Add(-1)
				c.Add(1)
				turn.Store(int64((h + 1) % holders))
			}
		})
	}
	defer func() {
		stop.Store(true)
		wg.Wait()
	}()
	deadline := time.Now().Add(time.Second)
	for i := 0; time.Now().Before(deadline); i++ {
		if sum := c.Load(); sum < 1 {
			t.Fatalf("Load = %d at read %d, but a pin was always held", sum, i)
		}
	}
}

func TestShardedCounterLoadOfUnusedCounterAllocatesNoShards(t *testing.T) {
	var c ShardedCounter
	require.Zero(t, c.Load())
	require.Nil(t, c.shards.Load())
}
