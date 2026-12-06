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

package state

import (
	"context"

	"github.com/erigontech/erigon/db/kv"
)

// PruneForTest runs one prune pass of at most limit rows per table, as one small batch of PruneSmallBatches does.
func PruneForTest(ctx context.Context, tx kv.RwTx, limit uint64) (prunedNothing bool, err error) {
	stat, err := AggTx(tx).prune(ctx, tx, limit, false, nil)
	return stat == nil || stat.PrunedNothing(), err
}
