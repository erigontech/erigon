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

package forkchoice

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/common"
)

func BenchmarkAttesterSlashingLock(b *testing.B) {
	store, s, slashing := signedAttesterSlashingFixture(b)
	var readerWait time.Duration
	begin := make(chan struct{})
	ready := make(chan struct{})
	wait := make(chan time.Duration, 1)
	defer close(begin)
	go func() {
		for range begin {
			start := time.Now()
			ready <- struct{}{}
			store.mu.RLock()
			elapsed := time.Since(start)
			store.mu.RUnlock()
			wait <- elapsed
		}
	}()
	var firstView bool
	store.forkGraph = slashingStateGraph{current: func() *state.CachingBeaconState {
		if firstView {
			firstView = false
			begin <- struct{}{}
			<-ready
		}
		return s
	}}
	for b.Loop() {
		store.equivocatingIndicies = nil
		store.operationsPool.AttesterSlashingsPool = pool.NewOperationPool[common.Bytes96, *cltypes.AttesterSlashing](1, "attesterSlashingsPool")
		firstView = true
		require.NoError(b, store.OnAttesterSlashing(slashing, false))
		readerWait += <-wait
	}
	b.ReportMetric(float64(readerWait.Nanoseconds())/float64(b.N), "ns/reader-wait")
}
