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

package sentinelcli

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cmd/sentinel/sentinelflags"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/logging"
)

func TestSetupSentinelCliVerbosity(t *testing.T) {
	for _, test := range []struct {
		name string
		args []string
		want log.Lvl
	}{
		{"default", nil, log.LvlDebug},
		{"numeric info", []string{"--verbosity=3"}, log.LvlInfo},
		{"info", []string{"--verbosity=info"}, log.LvlInfo},
		{"numeric crit", []string{"--verbosity=0"}, log.LvlCrit},
		{"crit", []string{"--verbosity=crit"}, log.LvlCrit},
		{"console", []string{"--log.console.verbosity=warn"}, log.LvlWarn},
		{"console takes precedence", []string{"--verbosity=debug", "--log.console.verbosity=info"}, log.LvlInfo},
		{"invalid console", []string{"--verbosity=trace", "--log.console.verbosity=invalid"}, log.LvlDebug},
	} {
		t.Run(test.name, func(t *testing.T) {
			verbosity := logging.LogVerbosityFlag
			console := logging.LogConsoleVerbosityFlag
			cmd := &cli.Command{Flags: []cli.Flag{&verbosity, &console}}
			cmd.Action = func(_ context.Context, cmd *cli.Command) error {
				cfg, err := SetupSentinelCli(cmd)
				require.NoError(t, err)
				require.Equal(t, test.want, log.Lvl(cfg.LogLvl))
				return nil
			}
			require.NoError(t, cmd.Run(t.Context(), append([]string{"caplin"}, test.args...)))
		})
	}
}

func TestSetupSentinelCliUsesIndependentQUICPort(t *testing.T) {
	discoveryPort := sentinelflags.SentinelDiscoveryPort
	tcpPort := sentinelflags.SentinelTcpPort
	quicPort := sentinelflags.SentinelQUICPort
	verbosity := logging.LogVerbosityFlag
	cmd := &cli.Command{Flags: []cli.Flag{&discoveryPort, &tcpPort, &quicPort, &verbosity}}
	cmd.Action = func(_ context.Context, cmd *cli.Command) error {
		cfg, err := SetupSentinelCli(cmd)
		require.NoError(t, err)
		require.Equal(t, uint(9000), cfg.Port)
		require.Equal(t, uint(9000), cfg.ServerTcpPort)
		require.Equal(t, uint(9001), cfg.ServerQUICPort)
		return nil
	}

	require.NoError(t, cmd.Run(t.Context(), []string{
		"caplin",
		"--discovery.port=9000",
		"--sentinel.tcp.port=9000",
		"--sentinel.quic.port=9001",
	}))
}

func TestSetupSentinelCliReadsQUICDisableFlag(t *testing.T) {
	quicDisable := sentinelflags.SentinelQUICDisable
	verbosity := logging.LogVerbosityFlag
	cmd := &cli.Command{Flags: []cli.Flag{&quicDisable, &verbosity}}
	cmd.Action = func(_ context.Context, cmd *cli.Command) error {
		cfg, err := SetupSentinelCli(cmd)
		require.NoError(t, err)
		require.True(t, cfg.ServerQUICDisable)
		return nil
	}

	require.NoError(t, cmd.Run(t.Context(), []string{"caplin", "--sentinel.quic.disable"}))
}

func TestSetupSentinelCliQUICDisableDefaultsFalse(t *testing.T) {
	quicDisable := sentinelflags.SentinelQUICDisable
	verbosity := logging.LogVerbosityFlag
	cmd := &cli.Command{Flags: []cli.Flag{&quicDisable, &verbosity}}
	cmd.Action = func(_ context.Context, cmd *cli.Command) error {
		cfg, err := SetupSentinelCli(cmd)
		require.NoError(t, err)
		require.False(t, cfg.ServerQUICDisable)
		return nil
	}

	require.NoError(t, cmd.Run(t.Context(), []string{"caplin"}))
}
