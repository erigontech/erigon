// Copyright 2022 The Erigon Authors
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
	"fmt"
	"os"

	"github.com/c2h5oh/datasize"
	"github.com/urfave/cli/v3"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format/getters"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cmd/caplin/caplin1"
	"github.com/erigontech/erigon/cmd/caplin/caplincli"
	"github.com/erigontech/erigon/cmd/caplin/caplinflags"
	"github.com/erigontech/erigon/cmd/sentinel/sentinelflags"
	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/cmd/utils/app"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/disk"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/diagnostics/mem"
	"github.com/erigontech/erigon/node/debug"
)

func main() {
	app := app.MakeApp("caplin", runCaplinNode, append(caplinflags.CliFlags, sentinelflags.CliFlags...))
	if err := app.Run(context.Background(), os.Args); err != nil {
		_, printErr := fmt.Fprintln(os.Stderr, err)
		if printErr != nil {
			log.Warn("Fprintln error", "err", printErr)
		}
		os.Exit(1)
	}
}

func runCaplinNode(ctx context.Context, cliCtx *cli.Command) error {
	devnet, err := clparams.ReadDevnetConfig(cliCtx.String(caplinflags.CustomConfig.Name), cliCtx.String(caplinflags.CustomGenesisState.Name))
	if err != nil {
		return err
	}

	cfg, err := caplincli.SetupCaplinCli(cliCtx)
	if err != nil {
		log.Error("[Phase1] Could not initialize caplin", "err", err)
		return err
	}
	var executionEngine execution_client.ExecutionEngine
	if cfg.RunEngineAPI {
		cc, err := execution_client.NewExecutionClientEngineRPC(cfg.JwtSecret, cfg.EngineAPIAddr, cfg.EngineAPIPort, nil)
		if err != nil {
			return fmt.Errorf("could not start Engine API client: %w", err)
		}
		defer cc.Close()
		executionEngine = cc
	}
	if _, err := debug.SetupSimple(ctx, cliCtx, true /* root logger */); err != nil {
		return err
	}
	rcfg := beacon_router_configuration.RouterConfiguration{
		Protocol:                  cfg.BeaconProtocol,
		Address:                   cfg.BeaconAddr,
		ReadTimeTimeout:           cfg.BeaconApiReadTimeout,
		WriteTimeout:              cfg.BeaconApiWriteTimeout,
		IdleTimeout:               cfg.BeaconApiWriteTimeout,
		AllowedOrigins:            cfg.AllowedOrigins,
		AllowedMethods:            cfg.AllowedMethods,
		AllowCredentials:          cfg.AllowCredentials,
		PreserveGraffiti:          cfg.PreserveGraffiti,
		DisablePayloadPreparation: cfg.DisablePayloadPreparation,
	}
	if err := rcfg.UnwrapEndpointsList(cfg.AllowedEndpoints); err != nil {
		return err
	}
	log.Root().SetHandler(log.LvlFilterHandler(log.Lvl(cfg.LogLvl), log.StderrHandler))
	log.Info("[Phase1]", "chain", cliCtx.String(utils.ChainFlag.Name))
	log.Info("[Phase1] Running Caplin")
	if executionEngine != nil {
		log.Info("Started Engine API RPC Client", "addr", cfg.EngineAPIAddr)
	}

	// setup periodic logging and prometheus updates
	go mem.LogMemStats(ctx, log.Root())
	go disk.UpdateDiskStats(ctx, log.Root())

	// Either start from genesis or a checkpoint
	ctx, cn := context.WithCancel(ctx)
	defer cn()

	chainName := cliCtx.String(utils.ChainFlag.Name)
	_, _, networkId, err := clparams.GetConfigsByNetworkName(chainName)
	if err != nil {
		log.Info("Could not get network id from chain name, setting it to custom network id")
		networkId = clparams.CustomNetwork
	}

	blockSnapBuildSema := semaphore.NewWeighted(int64(dbg.BuildSnapshotAllowance))

	config := newCaplinConfig(cliCtx, cfg)
	config.Devnet = devnet
	config.BeaconAPIRouter = rcfg
	config.NetworkId = networkId
	if err := caplin1.ResolveCaplinRetention(ctx, cfg.Dirs, chainName, &config, nil, log.Root()); err != nil {
		return fmt.Errorf("resolve Caplin retention: %w", err)
	}
	if config.Retention != (clparams.CaplinRetention{}) {
		return fmt.Errorf("standalone Caplin keeps only the minimal Caplin retention, but the datadir stores %s. Reset the Caplin data, or run it inside erigon", config.Retention.Flags())
	}
	return caplin1.RunCaplinService(ctx, executionEngine, config, cfg.Dirs, getters.NewExecutionEngineReader(ctx, executionEngine), nil, nil, blockSnapBuildSema)
}

func newCaplinConfig(cliCtx *cli.Command, cfg *caplincli.CaplinCliCfg) clparams.CaplinConfig {
	return clparams.CaplinConfig{
		EnableFastConfirmation:    cfg.EnableFastConfirmation,
		AcceptAttesterSlashings:   cfg.AcceptAttesterSlashings,
		SentinelAddr:              cliCtx.String(sentinelflags.SentinelServerAddr.Name),
		SentinelPort:              uint64(cliCtx.Int(sentinelflags.SentinelServerPort.Name)),
		CaplinDiscoveryAddr:       cfg.Addr,
		CaplinDiscoveryPort:       uint64(cfg.Port),
		CaplinDiscoveryTCPPort:    uint64(cfg.ServerTcpPort),
		CaplinDiscoveryQUICPort:   uint64(cfg.ServerQUICPort),
		CaplinDisableQUIC:         cfg.ServerQUICDisable,
		LocalDiscovery:            cfg.LocalDiscovery,
		CaplinNAT:                 cliCtx.String(utils.CaplinNATFlag.Name),
		MevRelayUrl:               cfg.MevRelayUrl,
		AllowPrivateBuilderURLs:   cfg.AllowPrivateBuilderURLs,
		CustomConfigPath:          cfg.CustomConfig,
		CustomGenesisStatePath:    cfg.CustomGenesisState,
		MaxPeerCount:              cfg.MaxPeerCount,
		DisableIPBlockLimits:      cfg.DisableIPBlockLimits,
		TrustedCIDRs:              cfg.TrustedCIDRs,
		SubscribeAllTopics:        cfg.SubscribeAllTopics,
		MaxInboundTrafficPerPeer:  datasize.MB,
		MaxOutboundTrafficPerPeer: datasize.MB,
		BootstrapNodes:            cfg.Bootnodes,
		StaticPeers:               cfg.StaticPeers,
	}
}
