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

package main

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cmd/utils/app"
	erigoncli "github.com/erigontech/erigon/node/cli"
)

func TestRunErigonRefusesPQBeforeNodeSetup(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	cmd := app.MakeApp("erigon", runErigon, erigoncli.DefaultFlags)
	cmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
	err := cmd.Run(t.Context(), []string{
		"erigon", "--chain=hoodi", "--datadir=" + dir, "--downloader.api.addr=127.0.0.1:9093",
		"--caplin.custom-config=../../cl/clparams/testdata/pq.yaml", "--caplin.custom-genesis=" + filepath.Join(dir, "genesis.ssz"),
	})
	require.EqualError(t, err, "PQ support is incomplete: PQ_FORK_EPOCH is scheduled at 5")
	require.NoDirExists(t, dir)
}

func TestRunErigonDevIgnoresOverriddenCaplinPaths(t *testing.T) {
	cmd := app.MakeApp("erigon", runErigon, erigoncli.DefaultFlags)
	cmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
	err := cmd.Run(t.Context(), []string{
		"erigon", "--chain=dev", "--datadir=" + t.TempDir(), "--log.dir.disable", "--db.pagesize=3",
		"--caplin.custom-config=../../cl/clparams/testdata/pq.yaml",
	})
	require.ErrorContains(t, err, "invalid --db.pagesize")
}
