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
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/types"
)

const (
	holeStepSize  = 10
	holeFilesEnd  = 2 * holeStepSize // the receipt cache files end here
	holeStateEnd  = 4 * holeStepSize // the state files end here
	holeLastTxNum = 6 * holeStepSize
)

// holeReceipt is the receipt of txNum: every block holds one transaction, and CumulativeGasUsed names its txNum.
func holeReceipt(txNum uint64) *types.Receipt {
	return &types.Receipt{Status: types.ReceiptStatusSuccessful, CumulativeGasUsed: txNum, GasUsed: 1}
}

func writeHoleReceipts(t *testing.T, db kv.TemporalRwDB, from, to uint64) {
	t.Helper()
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
	require.NoError(t, err)
	defer sd.Close()
	for txNum := from; txNum < to; txNum++ {
		require.NoError(t, rawdbv3.TxNums.Append(tx, txNum, txNum))
		require.NoError(t, rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), holeReceipt(txNum), txNum))
		require.NoError(t, sd.AsPutDel(tx).DomainPut(kv.AccountsDomain, []byte("account"), fmt.Appendf(nil, "%d", txNum), txNum, nil))
		if (txNum+1)%holeStepSize == 0 {
			_, err = sd.ComputeCommitment(t.Context(), tx, true, txNum, txNum, "test", nil)
			require.NoError(t, err)
		}
	}
	require.NoError(t, sd.Flush(t.Context(), tx))
	require.NoError(t, tx.Commit())
}

// receiptCacheWithHole leaves the receipt cache with no entry in [holeFilesEnd, holeStateEnd): its files end at
// holeFilesEnd inside the state files, and its DB rows start at holeStateEnd.
func receiptCacheWithHole(t *testing.T, pruned bool) kv.TemporalRwDB {
	t.Helper()
	schema := statecfg.Schema
	t.Cleanup(func() { statecfg.Schema = schema })
	statecfg.EnableHistoricalRCache()
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs, temporaltest.WithStepSize(holeStepSize))
	agg := db.(state.HasAgg).Agg().(*state.Aggregator)

	writeHoleReceipts(t, db, 0, holeStateEnd)
	require.NoError(t, agg.BuildFiles2(t.Context(), db, 0, holeStateEnd/holeStepSize, holeStateEnd, false))
	<-agg.WaitForBuildAndMerge(t.Context())
	for step := uint64(holeFilesEnd / holeStepSize); step < holeStateEnd/holeStepSize; step++ {
		for _, d := range []string{dirs.SnapDomain, dirs.SnapHistory, dirs.SnapIdx, dirs.SnapAccessors} {
			files, err := filepath.Glob(filepath.Join(d, fmt.Sprintf("*-rcache.%d-%d.*", step, step+1)))
			require.NoError(t, err)
			for _, f := range files {
				require.NoError(t, dir.RemoveFile(f))
			}
		}
	}
	require.NoError(t, agg.OpenFolder(db))

	if pruned {
		writeHoleReceipts(t, db, holeStateEnd, holeLastTxNum)
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			_, err := tx.(kv.TemporalRwTx).PruneSmallBatches(t.Context(), time.Hour)
			return err
		}))
	} else { // a fresh node: the DB holds nothing the downloaded files cover, and execution starts at the state's end
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			for _, table := range []string{kv.TblRCacheVals, kv.TblRCacheHistoryKeys, kv.TblRCacheHistoryVals, kv.TblRCacheIdx} {
				if err := tx.ClearTable(table); err != nil {
					return err
				}
			}
			return nil
		}))
		writeHoleReceipts(t, db, holeStateEnd, holeLastTxNum)
	}

	tx, err := db.BeginTemporalRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	require.EqualValues(t, holeStateEnd, tx.Debug().TxNumsInFiles(kv.AccountsDomain), "fixture: the state files end at the state's end")
	require.EqualValues(t, holeFilesEnd, tx.Debug().TxNumsInFiles(kv.RCacheDomain), "fixture: the receipt cache files end inside the state files")
	return db
}

// A receipt cache lookup in a hole of the cache must miss: the history row after the hole holds another
// transaction's receipt.
func TestReceiptCacheReadersMissInAHole(t *testing.T) {
	inHole := []uint64{holeFilesEnd - 1, holeFilesEnd + 5, holeStateEnd - 2}
	for _, pruned := range []bool{true, false} {
		t.Run(map[bool]string{true: "pruned hole", false: "download hole"}[pruned], func(t *testing.T) {
			db := receiptCacheWithHole(t, pruned)
			tx, err := db.BeginTemporalRo(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()

			t.Run("ReadReceiptCacheV2", func(t *testing.T) {
				for _, txNum := range inHole {
					r, ok, err := rawdb.ReadReceiptCacheV2(tx, rawdb.RCacheV2Query{BlockNum: txNum, TxNum: txNum}, 0)
					require.NoError(t, err)
					if ok {
						require.Equal(t, txNum, r.CumulativeGasUsed, "txNum %d", txNum)
					}
				}
				for _, txNum := range []uint64{holeFilesEnd - 2, holeStateEnd + 5} {
					r, ok, err := rawdb.ReadReceiptCacheV2(tx, rawdb.RCacheV2Query{BlockNum: txNum, TxNum: txNum}, 0)
					require.NoError(t, err)
					require.True(t, ok, "a receipt outside the hole is served, txNum %d", txNum)
					require.Equal(t, txNum, r.CumulativeGasUsed)
				}
			})
			t.Run("ReadBlockReceiptsCacheV2", func(t *testing.T) {
				for _, txNum := range inHole {
					rs, err := rawdb.ReadBlockReceiptsCacheV2(t.Context(), tx, txNum, rawdbv3.TxNums)
					require.NoError(t, err)
					for _, r := range rs {
						require.Equal(t, txNum, r.CumulativeGasUsed, "block %d", txNum)
					}
				}
			})
			t.Run("ReceiptCacheV2Stream", func(t *testing.T) {
				it, err := rawdb.ReceiptCacheV2Stream(tx, holeFilesEnd-1, holeStateEnd+1)
				require.NoError(t, err)
				defer it.Close()
				for it.HasNext() {
					txNum, r, err := it.Next()
					require.NoError(t, err)
					if r != nil {
						require.Equal(t, txNum, r.CumulativeGasUsed, "txNum %d", txNum)
					}
				}
			})
		})
	}
}
