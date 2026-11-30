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
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/common"
)

func BenchmarkAttesterSlashingLock(b *testing.B) {
	store, s, slashing := signedAttesterSlashingFixture(b)
	require.NoError(b, store.syncedDataManager.OnOwnedHeadStateWithBlockRoot(s, common.Hash{1}))
	stop := make(chan struct{})
	readerWait := make(chan time.Duration, 1)
	go func() {
		ticker := time.NewTicker(50 * time.Microsecond)
		defer ticker.Stop()
		var longestWait time.Duration
		for {
			select {
			case <-stop:
				readerWait <- longestWait
				return
			case <-ticker.C:
				start := time.Now()
				store.mu.RLock()
				longestWait = max(longestWait, time.Since(start))
				store.mu.RUnlock()
			}
		}
	}()
	defer func() {
		close(stop)
		b.ReportMetric(float64((<-readerWait).Nanoseconds()), "max-ns/reader-wait")
	}()

	for b.Loop() {
		store.equivocatingIndicies = nil
		store.operationsPool.AttesterSlashingsPool = pool.NewOperationPool[common.Bytes96, *cltypes.AttesterSlashing](1, "attesterSlashingsPool")
		require.NoError(b, store.OnAttesterSlashing(slashing, false))
	}
}
