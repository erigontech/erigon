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

package execmodule_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/execmodule"
)

// A setHead unrolls the canonical chain, so nothing competes for the heights it
// gives up and the blocks above the target are not a side chain. They are kept
// all the same, and not as an oversight: the forkchoice that follows
// re-canonicalises them out of the db, which is what lets a node come back to
// where it was without the consensus layer re-supplying the blocks. Mode B
// gives that up and needs the gap bridged; mode A does not.
//
// The cost is that those bodies hold identifiers the canonical chain has
// stopped counting, so every bound on kv.EthTx has to come from the body.
func TestSetHeadKeepsTheBlocksSoTheForkchoiceCanComeBack(t *testing.T) {
	m, chainPack := bulkInsertChain(t, 16)
	ctx := context.Background()

	_, err := m.InsertBlocks(ctx, chainPack.Blocks)
	require.NoError(t, err)
	headHeader := chainPack.Blocks[len(chainPack.Blocks)-1].Header()
	res, err := m.UpdateForkChoice(ctx, headHeader)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, res.Status)

	head := headHeader.Number.Uint64()
	target := head - 6
	require.NoError(t, m.ExecModule.SetHead(ctx, target))

	roTx, err := m.DB.BeginRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	above := chainPack.Blocks[len(chainPack.Blocks)-1]
	body, err := rawdb.ReadBodyForStorageByKey(roTx, dbutils.BlockBodyKey(above.NumberU64(), above.Hash()))
	require.NoError(t, err)
	require.NotNil(t, body, "block %d must still be readable for the forkchoice to re-canonicalise it", above.NumberU64())
	roTx.Rollback()

	res, err = m.UpdateForkChoice(ctx, headHeader)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, res.Status,
		"the chain must return to its head from the db alone")
}

// The other case: blocks stored but not canonical. Their bodies took
// identifiers when they were written, and the canonical count skips them, so
// the two counters part - and every bound on kv.EthTx has to come from the body
// rather than from the txNums.
func TestStoredNonCanonicalBodiesPartTheCounters(t *testing.T) {
	m, chainPack := bulkInsertChain(t, 16)
	ctx := context.Background()

	// Every body is written, so every block takes its identifiers.
	_, err := m.InsertBlocks(ctx, chainPack.Blocks)
	require.NoError(t, err)

	// Only the first six become canonical.
	const head = uint64(6)
	res, err := m.UpdateForkChoice(ctx, chainPack.Blocks[head-1].Header())
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, res.Status)

	roTx, err := m.DB.BeginRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()

	above := chainPack.Blocks[len(chainPack.Blocks)-1]
	aboveBody, err := rawdb.ReadBodyForStorageByKey(roTx, dbutils.BlockBodyKey(above.NumberU64(), above.Hash()))
	require.NoError(t, err)
	require.NotNil(t, aboveBody, "a stored non-canonical block keeps its body and its identifiers")

	lastTxNum, err := rawdbv3.TxNums.Max(ctx, roTx, head)
	require.NoError(t, err)
	anchor, err := roTx.ReadSequence(kv.EthTx)
	require.NoError(t, err)

	t.Logf("canonical head %d ends at txNum %d; the assignment point is at %d", head, lastTxNum, anchor)
	require.Greater(t, anchor, lastTxNum+1,
		"the identifiers the non-canonical bodies hold sit above what the canonical chain counts")
}
