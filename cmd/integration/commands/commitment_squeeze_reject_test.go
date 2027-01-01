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

package commands

import (
	"os"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/node/debug"
	"github.com/erigontech/erigon/node/logging"
)

func withRebuildFlags(t *testing.T, set func()) {
	t.Helper()
	previous := struct {
		squeeze, clear, resume, noHistory, reset bool
		datadir                                  string
	}{squeeze, clearCommitment, resume, noHistory, reset, datadirCli}
	t.Cleanup(func() {
		squeeze, clearCommitment, resume, noHistory, reset, datadirCli = previous.squeeze, previous.clear, previous.resume, previous.noHistory, previous.reset, previous.datadir
	})
	squeeze, clearCommitment, resume, noHistory, reset = false, false, false, false, false
	datadirCli = t.TempDir()
	if set != nil {
		set()
	}
}

func binSourceDatadirFixture(t *testing.T) datadir.Dirs {
	t.Helper()
	dirs := hexBinSourceDatadirFixture(t)
	settings, err := dbstate.ReadErigonDBSettings(dirs)
	require.NoError(t, err)
	variant := dbstate.TrieVariantBin
	settings.TrieVariant = &variant
	require.NoError(t, dbstate.WriteErigonDBSettings(dirs, settings))
	return dirs
}

func TestCommitmentRebuildRunRefusesBinTrie(t *testing.T) {
	unsetCommitmentV3Env(t)
	for _, tc := range []struct {
		name    string
		source  func(*testing.T) datadir.Dirs
		binFlag bool
	}{
		{name: "hex-bin datadir", source: hexBinSourceDatadirFixture},
		{name: "bin datadir", source: binSourceDatadirFixture},
		{name: "process configured for bin", source: sourceDatadirFixture, binFlag: true},
	} {
		modes := []string{"plain", "clear"}
		if tc.binFlag {
			modes = append(modes, "reset")
		}
		for _, mode := range modes {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				src := tc.source(t)
				if tc.binFlag {
					withBinCommitmentProcess(t, "")
				}
				chainDirs := datadir.New(t.TempDir())
				require.NoError(t, os.MkdirAll(chainDirs.Chaindata, 0o755))
				sourceDB := temporaltest.NewTestDB(nil, chainDirs, temporaltest.WithOpenExisting())
				sourceDB.Close()
				previousChaindata := chaindata
				t.Cleanup(func() { chaindata = previousChaindata })
				withRebuildFlags(t, func() {
					datadirCli = src.DataDir
					chaindata = chainDirs.Chaindata
					clearCommitment = mode == "clear"
					reset = mode == "reset"
				})
				before := snapshotTree(t, src.DataDir)
				cmd := &cobra.Command{Use: "rebuild", RunE: cmdCommitmentRebuild.RunE}
				utils.CobraFlags(cmd, debug.Flags, utils.MetricFlags, logging.Flags)
				cmd.Flags().AddFlagSet(cmd.PersistentFlags())
				cmd.SetContext(t.Context())
				var err error
				require.NotPanics(t, func() { err = cmd.RunE(cmd, nil) })
				require.ErrorContains(t, err, "use commitment convert-pbt")
				require.Equal(t, before, snapshotTree(t, src.DataDir))
			})
		}
	}
}

func TestCommitmentRebuildRefusesFlagCombinations(t *testing.T) {
	for _, test := range []struct {
		name    string
		set     func()
		wantErr string
	}{
		{name: "clear-commitment with resume", set: func() { clearCommitment, resume = true, true }, wantErr: "--resume"},
		{name: "clear-commitment with no-history", set: func() { clearCommitment, noHistory = true, true }, wantErr: "--no-history"},
	} {
		t.Run(test.name, func(t *testing.T) {
			withRebuildFlags(t, test.set)
			require.ErrorContains(t, commitmentRebuild(nil, t.Context(), log.New()), test.wantErr)
		})
	}
}
