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

package sentinelcli

import (
	"fmt"

	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cmd/sentinel/sentinelflags"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/logging"
)

type SentinelCliCfg struct {
	Port              uint     `json:"port"`
	Addr              string   `json:"address"`
	ServerAddr        string   `json:"server_addr"`
	ServerProtocol    string   `json:"server_protocol"`
	ServerTcpPort     uint     `json:"server_tcp_port"`
	ServerQUICPort    uint     `json:"server_quic_port"`
	ServerQUICDisable bool     `json:"server_quic_disable"`
	LogLvl            uint     `json:"log_level"`
	NoDiscovery       bool     `json:"no_discovery"`
	LocalDiscovery    bool     `json:"local_discovery"`
	Bootnodes         []string `json:"bootnodes"`
	StaticPeers       []string `json:"static_peers"`
}

func SetupSentinelCli(ctx *cli.Command) (*SentinelCliCfg, error) {
	cfg := &SentinelCliCfg{}

	cfg.ServerAddr = fmt.Sprintf("%s:%d", ctx.String(sentinelflags.SentinelServerAddr.Name), ctx.Int(sentinelflags.SentinelServerPort.Name))
	cfg.ServerProtocol = "tcp"

	cfg.Port = uint(ctx.Int(sentinelflags.SentinelDiscoveryPort.Name))
	cfg.Addr = ctx.String(sentinelflags.SentinelDiscoveryAddr.Name)
	cfg.ServerTcpPort = uint(ctx.Uint(sentinelflags.SentinelTcpPort.Name))
	cfg.ServerQUICPort = uint(ctx.Uint(sentinelflags.SentinelQUICPort.Name))
	cfg.ServerQUICDisable = ctx.Bool(sentinelflags.SentinelQUICDisable.Name)

	verbosity := ctx.String(logging.LogVerbosityFlag.Name)
	lvl, err := logging.GetLogLevel(verbosity)
	if err != nil {
		return nil, fmt.Errorf("invalid --%s value %q: %w", logging.LogVerbosityFlag.Name, verbosity, err)
	}
	cfg.LogLvl = uint(log.LvlDebug)
	if ctx.IsSet(logging.LogConsoleVerbosityFlag.Name) {
		if console, err := logging.GetLogLevel(ctx.String(logging.LogConsoleVerbosityFlag.Name)); err == nil {
			cfg.LogLvl = uint(console)
		}
	} else if ctx.IsSet(logging.LogVerbosityFlag.Name) {
		cfg.LogLvl = uint(lvl)
	}
	cfg.NoDiscovery = ctx.Bool(sentinelflags.NoDiscovery.Name)
	cfg.LocalDiscovery = ctx.Bool(sentinelflags.LocalDiscovery.Name)

	// Process bootnodes
	if ctx.String(sentinelflags.BootnodesFlag.Name) != "" {
		cfg.Bootnodes = common.CliString2Array(ctx.String(sentinelflags.BootnodesFlag.Name))
	}
	if ctx.IsSet(sentinelflags.SentinelStaticPeersFlag.Name) {
		cfg.StaticPeers = common.CliString2Array(ctx.String(sentinelflags.SentinelStaticPeersFlag.Name))
		if cfg.StaticPeers == nil {
			cfg.StaticPeers = []string{}
		}
	}
	return cfg, nil
}
