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

package freezeblocks

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/snapshotsync"
)

// Every block of a range, including when the range length is not a multiple of the cadence.
func TestBlockTxNumLookupCacheFindsEveryBlock(t *testing.T) {
	for _, r := range []snapshotsync.Range{snapshotsync.NewRange(0, 1000), snapshotsync.NewRange(0, 999), snapshotsync.NewRange(5, 15), snapshotsync.NewRange(7, 8)} {
		maxTxNum := func(blockNum uint64) (uint64, error) { // block b holds txNums 2(b-from) and 2(b-from)+1
			require.GreaterOrEqual(t, blockNum, r.From())
			require.Less(t, blockNum, r.To())
			return 2*(blockNum-r.From()) + 1, nil
		}
		cache := NewBlockTxNumLookupCache(20)
		for blockNum := r.From(); blockNum < r.To(); blockNum++ {
			for _, txNum := range []uint64{2 * (blockNum - r.From()), 2*(blockNum-r.From()) + 1} {
				got, err := cache.Find(r, txNum, maxTxNum)
				require.NoError(t, err)
				require.Equal(t, blockNum, got, "range %d-%d txNum %d", r.From(), r.To(), txNum)
			}
		}
	}
}

func TestBlockTxNumLookupCacheFind(t *testing.T) {
	t.Parallel()
	// Block b owns txNums [2b, 2b+1]. 1024 is an epoch segment size, which the cadence does not divide.
	maxTxNum := func(b uint64) (uint64, error) { return 2*b + 1, nil }
	for _, r := range []snapshotsync.Range{snapshotsync.NewRange(0, 1000), snapshotsync.NewRange(0, 1024), snapshotsync.NewRange(1024, 2048)} {
		cache := NewBlockTxNumLookupCache(20)
		for b := r.From(); b < r.To(); b++ {
			for _, txNum := range []uint64{2 * b, 2*b + 1} {
				got, err := cache.Find(r, txNum, maxTxNum)
				require.NoError(t, err)
				require.Equal(t, b, got, "range %d-%d, txNum %d", r.From(), r.To(), txNum)
			}
		}
	}
}
