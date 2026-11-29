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
	"context"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/types"
)

// A custom trace that stops early leaves receipt cache rows that no file holds yet: the next prune must keep them.
func TestProduceUnalignedKeepsUnbuiltReceiptCacheRowsOnError(t *testing.T) {
	const stepSize, filesEnd, stateEnd = 10, 10, 40
	schema := statecfg.Schema
	t.Cleanup(func() { statecfg.Schema = schema })
	statecfg.EnableHistoricalRCache()
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs, temporaltest.WithStepSize(stepSize))
	agg := db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)

	require.NoError(t, db.UpdateTemporal(t.Context(), func(tx kv.TemporalRwTx) error {
		sd, err := execctx.NewSharedDomains(t.Context(), tx, log.New())
		if err != nil {
			return err
		}
		defer sd.Close()
		for txNum := uint64(0); txNum < stateEnd; txNum++ {
			receipt := &types.Receipt{Status: types.ReceiptStatusSuccessful, CumulativeGasUsed: txNum}
			if err := rawdb.WriteReceiptCacheV2(sd.AsPutDel(tx), receipt, txNum); err != nil {
				return err
			}
			if err := sd.AsPutDel(tx).DomainPut(kv.AccountsDomain, []byte("account"), fmt.Appendf(nil, "%d", txNum), txNum, nil); err != nil {
				return err
			}
			if (txNum+1)%stepSize == 0 {
				if _, err := sd.ComputeCommitment(t.Context(), tx, true, txNum, txNum, "test", nil); err != nil {
					return err
				}
			}
		}
		return sd.Flush(t.Context(), tx)
	}))
	require.NoError(t, agg.BuildFiles2(t.Context(), db, 0, stateEnd/stepSize, stateEnd, false))
	<-agg.WaitForBuildAndMerge(t.Context())
	for step := uint64(filesEnd / stepSize); step < stateEnd/stepSize; step++ {
		for _, d := range []string{dirs.SnapDomain, dirs.SnapHistory, dirs.SnapIdx, dirs.SnapAccessors} {
			files, err := filepath.Glob(filepath.Join(d, fmt.Sprintf("*-rcache.%d-%d.*", step, step+1)))
			require.NoError(t, err)
			for _, f := range files {
				require.NoError(t, dir.RemoveFile(f))
			}
		}
	}
	require.NoError(t, agg.OpenFolder(db))

	err := produceUnaligned(agg, NewProduce([]string{kv.RCacheDomain.String()}), func() error { return context.Canceled })
	require.ErrorIs(t, err, context.Canceled)

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		_, err := tx.(kv.TemporalRwTx).PruneSmallBatches(t.Context(), time.Hour)
		return err
	}))
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		first, err := kv.FirstKey(tx, kv.TblRCacheHistoryKeys)
		require.NoError(t, err)
		require.Len(t, first, 8, "the rows no file holds are gone")
		require.EqualValues(t, filesEnd, binary.BigEndian.Uint64(first))
		return nil
	}))
}
