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

package extract

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/era"
	"github.com/erigontech/erigon/db/era/eratest"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snapshotsync/snapread"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/otto/mapreduce"
)

const copyMapArg = "otto-extract-copy-map"

func TestMain(m *testing.M) {
	if len(os.Args) == 2 && os.Args[1] == copyMapArg {
		if _, err := io.Copy(os.Stdout, os.Stdin); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestMapRangeReadsTheDatadir(t *testing.T) {
	ctx := t.Context()
	r, err := snapread.Open(ctx, snapread.Options{Dirs: eraImport(t), DBReadConcurrency: 4}, log.New())
	require.NoError(t, err)
	defer r.Close()

	m := mapreduce.Subprocess{Path: os.Args[0], Args: []string{copyMapArg}}
	path, err := MapRange(ctx, r, m, mapreduce.Range{From: 1, To: 4}, t.TempDir())
	require.NoError(t, err)

	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	ir, err := ipc.NewReader(f)
	require.NoError(t, err)
	defer ir.Release()
	var numbers []uint64
	for ir.Next() {
		rec := ir.RecordBatch()
		col := func(name string) arrow.Array { return rec.Column(rec.Schema().FieldIndices(name)[0]) }
		txs := col("transactions").(*array.List)
		tx := txs.ListValues().(*array.Struct)
		logsIdx, _ := tx.DataType().(*arrow.StructType).FieldIdx("logs")
		logs := tx.Field(logsIdx).(*array.List)
		for row := range int(rec.NumRows()) {
			num := col("number").(*array.Uint64).Value(row)
			numbers = append(numbers, num)
			from, to := txs.ValueOffsets(row)
			require.Equal(t, int64(2), to-from, "block %d", num)
			for i := range int(to - from) {
				logFrom, _ := logs.ValueOffsets(int(from) + i)
				address := logs.ListValues().(*array.Struct).Field(1).(*array.FixedSizeBinary).Value(int(logFrom))
				want := eratest.LogAddress(num, i)
				require.Equal(t, want[:], address, "block %d txn %d", num, i)
			}
		}
	}
	require.NoError(t, ir.Err())
	require.Equal(t, []uint64{1, 2, 3}, numbers)
}

// eraImport leaves in a bare datadir what era-import does: epoch block segments built from two
// archive files of two transactions per block, and the receipts and log indexes imported from them.
func eraImport(t *testing.T) datadir.Dirs {
	t.Helper()
	ctx := t.Context()
	logger := log.New()
	eraDir := t.TempDir()
	archive := eratest.NewChain(t, 0)
	for range 2 {
		archive.WriteFile(t, eraDir, era.MaxBlocksPerFile, 2)
	}
	raw, err := json.Marshal(chainspec.Mainnet.Config)
	require.NoError(t, err)
	cfg := &chain.Config{}
	require.NoError(t, json.Unmarshal(raw, cfg))
	cfg.ChainName, cfg.ChainID = "ottoextract", uint256.NewInt(1_337_003)
	chainspec.RegisterChainSpec(cfg.ChainName, chainspec.Spec{Name: cfg.ChainName, GenesisHash: archive.Genesis(), Genesis: &types.Genesis{Config: cfg}, Config: cfg})

	dirs := datadir.New(t.TempDir())
	receiptDirs := dirs.EraReceipts()
	require.NoError(t, os.MkdirAll(receiptDirs.Snap, 0o755))
	settings := []byte("step_size = 5000\nsteps_in_frozen_file = 4\n")
	require.NoError(t, os.WriteFile(filepath.Join(receiptDirs.Snap, dbstate.ERIGONDB_SETTINGS_FILE), settings, 0o644))
	snCfg, _ := snapcfg.KnownCfg("mainnet")
	require.NoError(t, freezeblocks.ImportEra(ctx, eraDir, dirs, chainspec.Mainnet.Config, snCfg, archive.Genesis(), 1, logger))
	require.NoError(t, freezeblocks.ImportEraReceipts(ctx, eraDir, dirs, chainspec.Mainnet.Config, logger))
	return dirs
}
