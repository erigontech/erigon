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

package rawdb_test

import (
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

const rcacheFilesEnd = 32 // two steps of 16

// rcacheChain is a chain whose receipt of txNum n has CumulativeGasUsed n, with a system tx at both ends of each block.
type rcacheChain struct {
	users  [][]uint64 // txNums of the user txs of each block
	values [][]byte   // encoded receipt cache value of each txNum
}

func newRCacheChain(t *testing.T, txsPerBlock []int) rcacheChain {
	t.Helper()
	var c rcacheChain
	for _, n := range txsPerBlock {
		c.values = append(c.values, []byte{})
		var users []uint64
		for i := range n {
			txNum := uint64(len(c.values))
			v, err := rlp.EncodeToBytes((*types.ReceiptForStorage)(&types.Receipt{
				Status: types.ReceiptStatusSuccessful, CumulativeGasUsed: txNum, TransactionIndex: uint(i)}))
			require.NoError(t, err)
			c.values = append(c.values, v)
			users = append(users, txNum)
		}
		c.values = append(c.values, []byte{})
		c.users = append(c.users, users)
	}
	return c
}

func (c rcacheChain) end() uint64 { return uint64(len(c.values)) }

func (c rcacheChain) write(t *testing.T, tx kv.TemporalRwTx, sd *execctx.SharedDomains, from, to uint64, firstPrev []byte) {
	t.Helper()
	put := sd.AsPutDel(tx)
	for txNum := from; txNum < to; txNum++ {
		prev := firstPrev
		if txNum != from {
			prev = nil
		}
		require.NoError(t, put.DomainPut(kv.RCacheDomain, rawtemporaldb.ReceiptCacheKey, c.values[txNum], txNum, prev))
	}
}

func enableHistoricalRCache(t *testing.T) {
	saved := statecfg.Schema.RCacheDomain
	statecfg.EnableHistoricalRCache()
	t.Cleanup(func() { statecfg.Schema.RCacheDomain = saved })
}

// newRCacheHoleDB keeps the receipt cache of [0, rcacheFilesEnd) in files and of [dbStart, end) in the DB. The
// first DB row takes its previous value from the files, as after a download, or from the DB, as after a prune.
func newRCacheHoleDB(t *testing.T, c rcacheChain, dbStart uint64, pruned bool) kv.TemporalRwDB {
	t.Helper()
	enableHistoricalRCache(t)
	ctx := t.Context()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))

	update := func(f func(tx kv.TemporalRwTx, sd *execctx.SharedDomains)) {
		tx, err := db.BeginTemporalRw(ctx)
		require.NoError(t, err)
		defer tx.Rollback()
		sd, err := execctx.NewSharedDomains(ctx, tx, log.New())
		require.NoError(t, err)
		defer sd.Close()
		f(tx, sd)
		require.NoError(t, sd.Flush(ctx, tx))
		sd.Close()
		require.NoError(t, tx.Commit())
	}
	update(func(tx kv.TemporalRwTx, sd *execctx.SharedDomains) {
		var maxTxNum uint64
		for b, users := range c.users {
			maxTxNum += uint64(len(users)) + 2
			require.NoError(t, rawdbv3.TxNums.Append(tx, uint64(b), maxTxNum-1))
		}
		c.write(t, tx, sd, 0, rcacheFilesEnd, nil)
		_, err := sd.ComputeCommitment(ctx, tx, true, 0, rcacheFilesEnd-1, "", nil)
		require.NoError(t, err)
	})
	agg := db.(state.HasAgg).Agg().(*state.Aggregator)
	require.NoError(t, agg.BuildFiles2(ctx, db, 0, rcacheFilesEnd/16, math.MaxUint64, false))
	agg.WaitForFiles()
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		for _, table := range db.Debug().DomainTables(kv.RCacheDomain) {
			if err := tx.ClearTable(table); err != nil {
				return err
			}
		}
		return nil
	}))
	update(func(tx kv.TemporalRwTx, sd *execctx.SharedDomains) {
		var firstPrev []byte
		if pruned {
			firstPrev = c.values[dbStart-1]
		}
		c.write(t, tx, sd, dbStart, c.end(), firstPrev)
	})
	return db
}

// checkSingle reads the receipt of every user tx. A served receipt must be its own, and the txs in want must be
// served or missed as given.
func checkSingle(t *testing.T, tx kv.TemporalTx, c rcacheChain, want map[uint64]bool) {
	t.Helper()
	served := map[uint64]bool{}
	for b, users := range c.users {
		for i, txNum := range users {
			r, ok, err := rawdb.ReadReceiptCacheV2(tx, rawdb.RCacheV2Query{BlockNum: uint64(b), TxNum: txNum, DontCalcBloom: true}, i)
			require.NoError(t, err)
			if ok {
				require.Equal(t, txNum, r.CumulativeGasUsed, "txNum %d is served the receipt of txNum %d", txNum, r.CumulativeGasUsed)
				served[txNum] = true
			}
		}
	}
	for txNum, hit := range want {
		require.Equal(t, hit, served[txNum], "txNum %d served", txNum)
	}
}

// checkBlocks reads the receipts of every block. A returned receipt must be the one of its position, and the blocks
// in full must return all their receipts.
func checkBlocks(t *testing.T, tx kv.TemporalTx, c rcacheChain, full ...uint64) {
	t.Helper()
	for b, users := range c.users {
		res, err := rawdb.ReadBlockReceiptsCacheV2(t.Context(), tx, uint64(b), rawdbv3.TxNums)
		require.NoError(t, err)
		require.LessOrEqual(t, len(res), len(users), "block %d", b)
		for i, r := range res {
			require.Equal(t, users[i], r.CumulativeGasUsed, "block %d position %d is the receipt of txNum %d", b, i, r.CumulativeGasUsed)
		}
	}
	for _, b := range full {
		res, err := rawdb.ReadBlockReceiptsCacheV2(t.Context(), tx, b, rawdbv3.TxNums)
		require.NoError(t, err)
		require.Len(t, res, len(c.users[b]), "block %d", b)
	}
}

func checkStream(t *testing.T, tx kv.TemporalTx, c rcacheChain) {
	t.Helper()
	it, err := rawdb.ReceiptCacheV2Stream(tx, 0, c.end())
	require.NoError(t, err)
	defer it.Close()
	for it.HasNext() {
		txNum, r, err := it.Next()
		require.NoError(t, err)
		if r != nil {
			require.Equal(t, txNum, r.CumulativeGasUsed, "txNum %d is streamed the receipt of txNum %d", txNum, r.CumulativeGasUsed)
		}
	}
}

func TestReceiptCacheDownloadHole(t *testing.T) {
	// Blocks 0-9 hold txNums 0-29, E-1 = 31 and E = 32 are users of block 10, and block 12 is the empty block of
	// S-1 = 37 and S = 38.
	c := newRCacheChain(t, append(slices.Repeat([]int{1}, 10), 2, 1, 0, 2, 1, 1))
	db := newRCacheHoleDB(t, c, 38, false)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	t.Run("single", func(t *testing.T) {
		checkSingle(t, tx, c, map[uint64]bool{28: true, 31: false, 32: false, 35: false, 40: true, 41: true, 44: true})
	})
	t.Run("block", func(t *testing.T) { checkBlocks(t, tx, c, 9, 13, 14) })
	t.Run("stream", func(t *testing.T) { checkStream(t, tx, c) })
}

func TestReceiptCachePrunedHole(t *testing.T) {
	// Block 10 is the empty block of E-1 = 31, block 11 starts at E = 32, and S-1 = 37 is the user of block 12.
	c := newRCacheChain(t, append(slices.Repeat([]int{1}, 10), 0, 2, 1, 2, 1, 1))
	db := newRCacheHoleDB(t, c, 38, true)
	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	t.Run("single", func(t *testing.T) {
		checkSingle(t, tx, c, map[uint64]bool{28: true, 33: false, 34: false, 37: false, 40: true, 41: true, 44: true})
	})
	t.Run("block", func(t *testing.T) { checkBlocks(t, tx, c, 9, 13, 14) })
	t.Run("stream", func(t *testing.T) { checkStream(t, tx, c) })
}

// Receipts of blocks that the block overlay holds in memory are served through the overlay view, not through a
// plain DB tx. The DB part keeps the download hole.
func TestReceiptCacheOverlayView(t *testing.T) {
	c := newRCacheChain(t, append(slices.Repeat([]int{1}, 10), 2, 1, 0, 2, 1, 1, 1, 2))
	inMemory := uint64(49) // blocks 16 and 17
	db := newRCacheHoleDB(t, rcacheChain{users: c.users[:16], values: c.values[:inMemory]}, 38, false)
	ctx := t.Context()

	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	sd, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	c.write(t, rwTx, sd, inMemory, c.end(), nil)
	require.NoError(t, sd.InitBlockOverlay(rwTx))
	defer sd.CloseBlockOverlay()
	require.NoError(t, rawdbv3.TxNums.Append(sd.BlockOverlay(), 16, 51))
	require.NoError(t, rawdbv3.TxNums.Append(sd.BlockOverlay(), 17, 55))

	tx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	view := sd.BlockOverlayTemporalTx(tx)

	t.Run("plain", func(t *testing.T) {
		checkSingle(t, tx, c, map[uint64]bool{28: true, 35: false, 44: true, 50: false, 53: false, 54: false})
	})
	t.Run("overlay", func(t *testing.T) {
		checkSingle(t, view, c, map[uint64]bool{28: true, 35: false, 44: true, 50: true, 53: true, 54: true})
		checkBlocks(t, view, c, 9, 13, 14, 16, 17)
	})
}
