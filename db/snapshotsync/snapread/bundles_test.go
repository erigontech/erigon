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
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/era"
	"github.com/erigontech/erigon/db/era/eratest"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/types"
)

func TestBundles(t *testing.T) {
	ctx := t.Context()
	r, err := Open(ctx, Options{Dirs: eraImport(t, true), DBReadConcurrency: 4}, log.New())
	require.NoError(t, err)
	defer r.Close()
	head := BlockNum(r.Served.Head.Number.Uint64())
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

func TestBundlesRefuseBlocksWithoutReceipts(t *testing.T) {
	ctx := t.Context()
	r, err := Open(ctx, Options{Dirs: eraImport(t, false), DBReadConcurrency: 4}, log.New())
	require.NoError(t, err)
	defer r.Close()
	require.False(t, r.Served.Receipts)

	for _, err := range r.Bundles(ctx, 1, 2) {
		require.ErrorContains(t, err, "receipts of block 1", "a block is never yielded with its receipts missing")
	}
}

// eraImport leaves in a bare datadir what era-import does: epoch block segments built from two
// archive files of two transactions per block and, withReceipts, the receipts and log indexes
// imported from them.
func eraImport(t *testing.T, withReceipts bool) datadir.Dirs {
	t.Helper()
	ctx := t.Context()
	logger := log.New()
	eraDir := t.TempDir()
	archive := eratest.NewChain(t, 0)
	for range 2 {
		archive.WriteFile(t, eraDir, era.MaxBlocksPerFile, 2)
	}
	cfg := registerableConfig(t, chainspec.Mainnet.Config, "snapreadera")
	chainspec.RegisterChainSpec(cfg.ChainName, chainspec.Spec{Name: cfg.ChainName, GenesisHash: archive.Genesis(), Genesis: &types.Genesis{Config: cfg}, Config: cfg})

	dirs := datadir.New(t.TempDir())
	receiptDirs := dirs.EraReceipts()
	require.NoError(t, os.MkdirAll(receiptDirs.Snap, 0o755))
	settings := []byte("step_size = 5000\nsteps_in_frozen_file = 4\n")
	require.NoError(t, os.WriteFile(filepath.Join(receiptDirs.Snap, dbstate.ERIGONDB_SETTINGS_FILE), settings, 0o644))
	snCfg, _ := snapcfg.KnownCfg("mainnet")
	require.NoError(t, freezeblocks.ImportEra(ctx, eraDir, dirs, chainspec.Mainnet.Config, snCfg, archive.Genesis(), 1, logger))
	if withReceipts {
		require.NoError(t, freezeblocks.ImportEraReceipts(ctx, eraDir, dirs, chainspec.Mainnet.Config, logger))
	}
	return dirs
}

// registerableConfig copies base under a chain name of its own, so that the test chain can be
// registered and found by its genesis.
func registerableConfig(t *testing.T, base *chain.Config, name string) *chain.Config {
	t.Helper()
	raw, err := json.Marshal(base)
	require.NoError(t, err)
	cfg := &chain.Config{}
	require.NoError(t, json.Unmarshal(raw, cfg))
	cfg.ChainName, cfg.ChainID = name, uint256.NewInt(1_337_002)
	return cfg
}
