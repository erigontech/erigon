// Copyright 2024 The Erigon Authors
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

package main

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
)

func TestSelectReference(t *testing.T) {
	current := kv.DBSchemaVersion.Minor
	primary := newReference(t, current+1, 1, 120, true)
	for _, test := range []struct {
		name    string
		minor   uint32
		chainID uint64
		height  uint64
		history bool
		errText string
	}{
		{name: "older compatible schema", minor: 0, chainID: 1, height: 130, history: true},
		{name: "newer", minor: current + 1, chainID: 1, height: 130, history: true, errText: "incompatible schema"},
		{name: "short", minor: current, chainID: 1, height: 119, history: true, errText: "only reaches block 119"},
		{name: "foreign chain", minor: current, chainID: 100, height: 130, history: true, errText: "needs Ethereum mainnet"},
		{name: "no commitment history", minor: current, chainID: 1, height: 130, errText: "needs Ethereum mainnet and commitment history"},
	} {
		t.Run(test.name, func(t *testing.T) {
			fallback := newReference(t, test.minor, test.chainID, test.height, test.history)
			selected, stage, err := selectReference(t.Context(), primary, fallback)
			if test.errText != "" {
				require.ErrorContains(t, err, test.errText)
				return
			}
			require.NoError(t, err)
			require.True(t, stage)
			resolved, err := filepath.EvalSymlinks(fallback)
			require.NoError(t, err)
			require.Equal(t, resolved, selected.datadir)
			require.Equal(t, test.height, selected.height)
		})
	}

	primary = newReference(t, current, 1, 120, true)
	selected, stage, err := selectReference(t.Context(), primary, "")
	require.NoError(t, err)
	require.False(t, stage)
	require.EqualValues(t, 120, selected.height)
}

func newReference(t *testing.T, minor uint32, chainID, height uint64, history bool) string {
	t.Helper()
	path := t.TempDir()
	db, err := mdbx.New(dbcfg.ChainDB, log.New()).Path(filepath.Join(path, "chaindata")).Open(t.Context())
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		var version [12]byte
		binary.BigEndian.PutUint32(version[:], kv.DBSchemaVersion.Major)
		binary.BigEndian.PutUint32(version[4:], minor)
		require.NoError(t, tx.Put(kv.DatabaseInfo, kv.DBSchemaVersionKey, version[:]))
		require.NoError(t, rawdb.WriteDBCommitmentHistoryEnabled(tx, history))
		require.NoError(t, stages.SaveStageProgress(tx, stages.Execution, height))
		genesis := common.HexToHash("0x42")
		require.NoError(t, rawdb.WriteCanonicalHash(tx, genesis, 0))
		return rawdb.WriteChainConfig(tx, genesis, &chain.Config{ChainID: uint256.NewInt(chainID)})
	}))
	return path
}

func TestMain(m *testing.M) {
	if os.Getenv("QA_RPC_REFERENCE_FAKE_MDBX_COPY") == "1" {
		data, err := os.ReadFile(filepath.Join(os.Args[2], "mdbx.dat"))
		if err == nil {
			err = os.WriteFile(os.Args[3], data, 0o644)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestStageDatadirCopiesConsensusDB(t *testing.T) {
	t.Setenv("QA_RPC_REFERENCE_FAKE_MDBX_COPY", "1")
	newSource := func(t *testing.T, dbs ...string) string {
		source := t.TempDir()
		for _, db := range dbs {
			require.NoError(t, os.MkdirAll(filepath.Join(source, db), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(source, db, "mdbx.dat"), []byte(db), 0o644))
		}
		require.NoError(t, os.Mkdir(filepath.Join(source, "snapshots"), 0o755))
		return source
	}
	t.Run("no chaindata", func(t *testing.T) {
		source := newSource(t, "aura")
		err := stageDatadir(t.Context(), source, filepath.Join(t.TempDir(), "staged"), os.Args[0])
		require.ErrorContains(t, err, "copy chaindata")
	})
	for _, withAura := range []bool{true, false} {
		t.Run(fmt.Sprintf("aura=%t", withAura), func(t *testing.T) {
			dbs := []string{"chaindata"}
			if withAura {
				dbs = append(dbs, "aura")
			}
			source := newSource(t, dbs...)
			dest := filepath.Join(t.TempDir(), "staged")
			require.NoError(t, stageDatadir(t.Context(), source, dest, os.Args[0]))
			for _, db := range dbs {
				body, err := os.ReadFile(filepath.Join(dest, db, "mdbx.dat"))
				require.NoError(t, err)
				require.Equal(t, db, string(body))
			}
			if !withAura {
				require.NoDirExists(t, filepath.Join(dest, "aura"))
			}
		})
	}
}

func TestStageSnapshotsWithRelativeSource(t *testing.T) {
	t.Chdir(t.TempDir())
	source := filepath.Join("reference", "snapshots")
	require.NoError(t, os.MkdirAll(source, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(source, "blocks.seg"), []byte("snapshot"), 0o644))
	require.NoError(t, os.Mkdir("staged", 0o755))
	dest := filepath.Join("staged", "snapshots")
	require.NoError(t, stageSnapshots(source, dest))
	body, err := os.ReadFile(filepath.Join(dest, "blocks.seg"))
	require.NoError(t, err)
	require.Equal(t, "snapshot", string(body))
}
