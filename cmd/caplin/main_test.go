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

	"github.com/erigontech/erigon/cmd/caplin/caplincli"
	"github.com/erigontech/erigon/cmd/caplin/caplinflags"
	"github.com/erigontech/erigon/cmd/sentinel/sentinelcli"
	"github.com/erigontech/erigon/cmd/sentinel/sentinelflags"
	"github.com/erigontech/erigon/cmd/utils/app"
)

func TestRunCaplinRefusesPQBeforeNodeSetup(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	cmd := app.MakeApp("caplin", runCaplinNode, append(caplinflags.CliFlags, sentinelflags.CliFlags...))
	cmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
	err := cmd.Run(t.Context(), []string{
		"caplin", "--chain=hoodi", "--datadir=" + dir,
		"--custom-config=../../cl/clparams/testdata/pq.yaml", "--custom-genesis-state=" + filepath.Join(dir, "genesis.ssz"),
	})
	require.EqualError(t, err, "PQ support is incomplete: PQ_FORK_EPOCH is scheduled at 5")
	require.NoDirExists(t, dir)
}

func TestCaplinSentinelBindFlags(t *testing.T) {
	for _, test := range []struct {
		name string
		args []string
		host string
		port uint64
	}{
		{name: "defaults", host: "localhost", port: 7777},
		{name: "custom", args: []string{"--sentinel.addr=127.0.0.2", "--sentinel.port=8888"}, host: "127.0.0.2", port: 8888},
		{name: "ephemeral", args: []string{"--sentinel.addr=127.0.0.1", "--sentinel.port=0"}, host: "127.0.0.1", port: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			addr := sentinelflags.SentinelServerAddr
			port := sentinelflags.SentinelServerPort
			cmd := &cli.Command{
				Flags: []cli.Flag{&addr, &port},
				Action: func(_ context.Context, cmd *cli.Command) error {
					cliConfig := &caplincli.CaplinCliCfg{
						SentinelCliCfg: &sentinelcli.SentinelCliCfg{},
					}
					config := newCaplinConfig(cmd, cliConfig)
					require.Equal(t, test.host, config.SentinelAddr)
					require.Equal(t, test.port, config.SentinelPort)
					return nil
				},
			}
			require.NoError(t, cmd.Run(t.Context(), append([]string{"caplin"}, test.args...)))
		})
	}
}
