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

package snapreadtest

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

// ChainName is the name EraImport registers its chain under.
const ChainName = "snapreadera"

// EraImport leaves in a bare datadir what era-import does: epoch block segments built from two
// archive files of two transactions per block and, withReceipts, the receipts and log indexes
// imported from them.
func EraImport(t *testing.T, withReceipts bool) datadir.Dirs {
	t.Helper()
	ctx := t.Context()
	logger := log.New()
	eraDir := t.TempDir()
	archive := eratest.NewChain(t, 0)
	for range 2 {
		archive.WriteFile(t, eraDir, era.MaxBlocksPerFile, 2)
	}
	cfg := registerableConfig(t, chainspec.Mainnet.Config, ChainName)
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
