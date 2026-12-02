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
	"os"
	"path/filepath"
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

func TestRetireRefusesLegacyChaindataCommitmentUnderV3(t *testing.T) {
	for _, tc := range []struct {
		name   string
		withV3 bool
	}{
		{"legacy state", false},
		{"legacy and v3 state", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
				if tc.withV3 {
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
			retireErr := doRetireCommand(t.Context(), &cli.Command{}, dirs)
			commitmentFiles, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-commitment.*"))
			require.NoError(t, err)
			require.Empty(t, commitmentFiles, "retire err: %v", retireErr)
			require.ErrorContains(t, retireErr, "chaindata "+dirs.Chaindata+" holds legacy commitment state, but the commitment v3 trie is selected: remove "+dirs.Chaindata)
		})
	}
}
