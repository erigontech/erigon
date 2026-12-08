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

package stagedsync

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
)

func TestCustomTraceIndexOnlyReplayAdvancesPastEmptyBatch(t *testing.T) {
	ctx := t.Context()
	db, tx := temporaltest.NewTestTx(t)
	reader := freezeblocks.NewBlockReader(db.(freezeblocks.HasBlockFiles).DebugBlockFiles())
	cfg := CustomTraceCfg{
		db:       db,
		ExecArgs: &exec.ExecArgs{BlockReader: reader},
		Produce:  Produce{LogAddr: true},
	}

	// The first batch starts at genesis. One more empty block forces a second batch without advancing the log index.
	const head = maxIndexReplayBlocksPerBatch
	for block := uint64(0); block <= head; block++ {
		require.NoError(t, rawdbv3.TxNums.Append(tx, block, block*2+1))
	}
	require.NoError(t, stages.SaveStageProgress(tx, stages.Execution, head))

	first, err := cfg.prepareCustomTraceRange(ctx, tx, 0, math.MaxUint64)
	require.NoError(t, err)
	require.Less(t, first.end, first.target)
	second, err := cfg.prepareCustomTraceRange(ctx, tx, first.end, first.target)
	require.NoError(t, err)
	require.Equal(t, first.end, second.from)
	require.Equal(t, first.target, second.end)
}
