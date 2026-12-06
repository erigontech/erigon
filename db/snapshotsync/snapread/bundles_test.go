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

package snapread

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/era"
	"github.com/erigontech/erigon/db/era/eratest"
	"github.com/erigontech/erigon/db/snapshotsync/snapread/snapreadtest"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
)

func TestBundles(t *testing.T) {
	ctx := t.Context()
	r, err := Open(ctx, Options{Dirs: snapreadtest.EraImport(t, true), DBReadConcurrency: 4}, log.New())
	require.NoError(t, err)
	defer r.Close()
	head := BlockNum(r.Served().Head.Number.Uint64())
	require.Greater(t, uint64(head), uint64(era.MaxBlocksPerFile), "receipts reach into the second archive file")

	t.Run("each block with its receipts", func(t *testing.T) {
		var got []BlockNum
		for b, err := range r.Bundles(ctx, head-2, head+1) {
			require.NoError(t, err)
			num := b.Block.NumberU64()
			got = append(got, BlockNum(num))
			require.Len(t, b.Receipts, 2, "block %d", num)
			for i, rc := range b.Receipts {
				require.Equal(t, types.ReceiptStatusSuccessful, rc.Status)
				require.Equal(t, uint64((i+1)*21_000), rc.CumulativeGasUsed)
				require.Equal(t, b.Block.Transactions()[i].Hash(), rc.TxHash)
				require.Equal(t, num, rc.BlockNumber.Uint64())
				require.Len(t, rc.Logs, 1)
				require.Equal(t, eratest.LogAddress(num, i), rc.Logs[0].Address)
				require.Equal(t, eratest.LogTopic(num, i), rc.Logs[0].Topics[0])
			}
		}
		require.Equal(t, []BlockNum{head - 2, head - 1, head}, got)
	})

	t.Run("stops when the consumer does", func(t *testing.T) {
		n := 0
		for _, err := range r.Bundles(ctx, 1, head+1) {
			require.NoError(t, err)
			if n++; n == 3 {
				break
			}
		}
		require.Equal(t, 3, n)
	})

	t.Run("refuses blocks past the served head", func(t *testing.T) {
		var errs []error
		for _, err := range r.Bundles(ctx, head, head+2) {
			errs = append(errs, err)
		}
		require.Len(t, errs, 2, "the head is served, then the iteration ends on the error")
		require.NoError(t, errs[0])
		require.ErrorContains(t, errs[1], "past the served head")
	})
}

func TestTxNums(t *testing.T) {
	ctx := t.Context()
	r, err := Open(ctx, Options{Dirs: snapreadtest.EraImport(t, false), DBReadConcurrency: 4}, log.New())
	require.NoError(t, err)
	defer r.Close()

	for _, c := range []struct {
		from, to BlockNum
		want     TxNumRange
	}{
		{0, 1, TxNumRange{0, 2}},
		{1, 3, TxNumRange{2, 10}},
	} {
		got, txErr := r.TxNums(ctx, c.from, c.to)
		require.NoError(t, txErr)
		require.Equal(t, c.want, got, "blocks [%d, %d)", c.from, c.to)
	}
	_, err = r.TxNums(ctx, 1, BlockNum(r.Served().Head.Number.Uint64())+2)
	require.ErrorContains(t, err, "past the served head")
}

func TestOpenWithoutBlockZeroWhenTheChainIsNamed(t *testing.T) {
	ctx := t.Context()
	dirs := snapreadtest.EraImport(t, true)
	const firstHeld = BlockNum(8 * 1024)
	full, err := Open(ctx, Options{Dirs: dirs, DBReadConcurrency: 4}, log.New())
	require.NoError(t, err)
	wantTxNums, err := full.TxNums(ctx, firstHeld, firstHeld+2)
	full.Close()
	require.NoError(t, err)
	segs, err := filepath.Glob(filepath.Join(dirs.Snap, "*-000000-000008-*"))
	require.NoError(t, err)
	require.NotEmpty(t, segs)
	for _, f := range segs {
		require.NoError(t, dir.RemoveFile(f))
	}

	_, err = Open(ctx, Options{Dirs: dirs, DBReadConcurrency: 4}, log.New())
	require.ErrorContains(t, err, "block 0", "an unnamed chain is identified by block 0")

	named := Options{Dirs: dirs, Snap: ethconfig.BlocksFreezing{ChainName: snapreadtest.ChainName}, DBReadConcurrency: 4}
	r, err := Open(ctx, named, log.New())
	require.NoError(t, err)
	defer r.Close()
	require.Equal(t, snapreadtest.ChainName, r.Spec.Name)
	gotTxNums, err := r.TxNums(ctx, firstHeld, firstHeld+2)
	require.NoError(t, err)
	require.Equal(t, wantTxNums, gotTxNums, "the first held block's txNums come from its own body")
	head := BlockNum(r.Served().Head.Number.Uint64())
	for _, from := range []BlockNum{firstHeld, head - 1} {
		for b, err := range r.Bundles(ctx, from, from+2) {
			require.NoError(t, err)
			require.Len(t, b.Receipts, 2)
		}
	}
}

func TestBundlesRefuseBlocksWithoutReceipts(t *testing.T) {
	ctx := t.Context()
	r, err := Open(ctx, Options{Dirs: snapreadtest.EraImport(t, false), DBReadConcurrency: 4}, log.New())
	require.NoError(t, err)
	defer r.Close()
	require.False(t, r.Served().Receipts)

	for _, err := range r.Bundles(ctx, 1, 2) {
		require.ErrorContains(t, err, "receipts of block 1", "a block is never yielded with its receipts missing")
	}
}
