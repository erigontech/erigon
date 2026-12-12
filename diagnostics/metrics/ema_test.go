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

package metrics

import (
	"math"
	"sync"
	"testing"
)

func TestEMAConcurrentUpdates(t *testing.T) {
	const (
		workers = 32
		rounds  = 32
	)

	want := 1 - math.Ldexp(1, -workers)
	for round := range rounds {
		ema := NewEma[float64](0, 0.5)
		ema.Set(0)

		start := make(chan struct{})
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() {
				<-start
				ema.Update(1)
			})
		}
		close(start)
		wg.Wait()

		if got := ema.Get(); got != want {
			t.Fatalf("round %d: EMA = %.17g, want %.17g", round+1, got, want)
		}
	}
}
