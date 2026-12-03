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

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment"
)

func TestSqueezeCodeRefusesChaindataOfTheOtherTrie(t *testing.T) {
	for _, name := range []string{"COMMITMENT_V3", "ERIGON_COMMITMENT_V3"} {
		t.Setenv(name, "")
		require.NoError(t, os.Unsetenv(name))
	}
	t.Cleanup(statecfg.SetCommitmentV3(true))
	dirs := datadir.New(t.TempDir())
	writeTestErigonDBSettings(t, dirs, 16, 2)
	for _, name := range []string{"salt-blocks.txt", "salt-state.txt"} {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), []byte{0, 0, 0, 0}, 0o644))
	}
	chainDB := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	require.NoError(t, chainDB.Update(t.Context(), func(tx kv.RwTx) error {
		if err := rawdb.WriteDBSchemaVersion(tx); err != nil {
			return err
		}
		return tx.Put(kv.TblCommitmentVals, append([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe}, commitment.KeyCommitmentState...), []byte{1})
	}))
	chainDB.Close()

	require.ErrorContains(t, squeezeCode(t.Context(), dirs, log.New()), "chaindata "+dirs.Chaindata+" holds legacy commitment state")
}
