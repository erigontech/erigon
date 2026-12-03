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

package app

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
)

func legacyChaindataUnderV3(t *testing.T, withV3 bool) datadir.Dirs {
	t.Helper()
	for _, name := range []string{"COMMITMENT_V3", "ERIGON_COMMITMENT_V3"} {
		t.Setenv(name, "")
		require.NoError(t, os.Unsetenv(name))
	}
	t.Cleanup(statecfg.SetCommitmentV3(statecfg.ExperimentalCommitmentV3))

	statecfg.SetCommitmentV3(false)
	dirs := datadir.New(t.TempDir())
	writeTestErigonDBSettings(t, dirs, 16, 2)
	for _, name := range []string{"salt-blocks.txt", "salt-state.txt"} {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), []byte{0, 0, 0, 0}, 0o644))
	}
	settings, err := state.ResolveErigonDBSettings(dirs, log.New(), true)
	require.NoError(t, err)
	db, closeDB := openTestTemporalDB(t, dirs, settings)
	writeChainMetadata(t, t.Context(), db, networkname.Test, 1)
	writeAccountSteps(t, db, 64)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		const head = 200
		for blockNum := range uint64(head) {
			if err := rawdbv3.TxNums.Append(tx, blockNum, blockNum); err != nil {
				return err
			}
		}
		if withV3 {
			if err := tx.Put(kv.TblCommitmentVals, commitment.KeyCommitmentV3State, []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfb, 1}); err != nil {
				return err
			}
		}
		if err := stages.SaveStageProgress(tx, stages.Execution, head-1); err != nil {
			return err
		}
		return stages.SaveStageProgress(tx, stages.Senders, head-1)
	}))
	closeDB()
	statecfg.SetCommitmentV3(true)
	return dirs
}

func TestRetireRefusesLegacyChaindataCommitmentUnderV3(t *testing.T) {
	for _, tc := range []struct {
		name   string
		withV3 bool
	}{
		{"legacy state", false},
		{"legacy and v3 state", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := legacyChaindataUnderV3(t, tc.withV3)
			retireErr := doRetireCommand(t.Context(), &cli.Command{}, dirs)
			commitmentFiles, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-commitment.*"))
			require.NoError(t, err)
			require.Empty(t, commitmentFiles, "retire err: %v", retireErr)
			require.ErrorContains(t, retireErr, "chaindata "+dirs.Chaindata+" holds legacy commitment state, but the commitment v3 trie is selected: to run with the commitment v3 trie, either run `integration stage_exec --reset` or remove chaindata (`rm -rf "+strconv.Quote(dirs.Chaindata)+"`)")
		})
	}
}

func TestSegLSOpensStateOfChaindataOfTheOtherTrie(t *testing.T) {
	dirs := legacyChaindataUnderV3(t, false)
	var out bytes.Buffer
	logger := log.New()
	logger.SetHandler(log.StreamHandler(&out, log.LogfmtFormat()))
	require.NoError(t, lsDatadir(t.Context(), dirs, logger))
	require.NotContains(t, out.String(), "state aggregator unavailable")
}

func TestSegCommandsRefuseLegacyChaindataUnderV3(t *testing.T) {
	for _, tc := range []struct {
		args []string
		file func(datadir.Dirs) string
	}{
		{[]string{"verify-state"}, func(d datadir.Dirs) string { return filepath.Join(d.SnapAccessors, "v2.0-accounts.0-1.vi") }},
		{[]string{"export-preimages"}, func(d datadir.Dirs) string { return filepath.Join(d.SnapAccessors, "v2.0-accounts.0-1.vi") }},
		{[]string{"accessor", "--rebuild"}, func(d datadir.Dirs) string { return filepath.Join(d.SnapAccessors, "v2.0-accounts.0-1.vi") }},
		{[]string{"accessor"}, func(d datadir.Dirs) string { return filepath.Join(d.Snap, "v2.0-000000-000100-headers.idx") }},
		{[]string{"squeeze", "--type=blocks"}, func(d datadir.Dirs) string { return filepath.Join(d.Snap, "v1.1-000000-000100-headers.seg") }},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			dirs := legacyChaindataUnderV3(t, false)
			file := tc.file(dirs)
			require.NoError(t, os.WriteFile(file, nil, 0o644))
			app := &cli.Command{Name: "erigon", Commands: []*cli.Command{&snapshotCommand}}
			err := app.Run(t.Context(), append([]string{"erigon", "seg"}, append(tc.args, "--log.dir.disable", "--datadir", dirs.DataDir)...))
			require.ErrorContains(t, err, "chaindata "+dirs.Chaindata+" holds legacy commitment state")
			require.FileExists(t, file)
		})
	}
}
