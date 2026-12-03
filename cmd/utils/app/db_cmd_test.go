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
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/c2h5oh/datasize"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	erigoncli "github.com/erigontech/erigon/node/cli"
)

func TestDBCompactPageSize(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	open := func() datasize.ByteSize {
		db, err := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).PageSize(16 * datasize.KB).Open(t.Context())
		require.NoError(t, err)
		defer db.Close()
		return db.PageSize()
	}
	require.Equal(t, 16*datasize.KB, open())
	cfgFile := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(cfgFile, []byte("\"db.pagesize\" = \"8kb\"\n"), 0o600))
	compact := func(args ...string) error {
		app := MakeApp("erigon", func(context.Context, *cli.Command) error { return nil }, erigoncli.DefaultFlags)
		return app.Run(t.Context(), append([]string{"erigon", "--log.dir.disable", "--config", cfgFile, "db", "compact", "--datadir", dirs.DataDir}, args...))
	}

	require.NoError(t, compact())
	require.Equal(t, 16*datasize.KB, open(), "only the command's own flag may change the page size")
	require.NoError(t, compact("--db.pagesize", "32kb"))
	require.Equal(t, 32*datasize.KB, open())
}

func TestParseCompactPageSizeRejectsInvalid(t *testing.T) {
	for _, s := range []string{"12kb", "1kb", "128kb", "0", "x"} {
		_, err := parseCompactPageSize(s)
		require.Error(t, err, s)
	}
}
