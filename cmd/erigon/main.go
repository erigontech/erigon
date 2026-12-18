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

package main

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"slices"

	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/common"

	"github.com/erigontech/erigon/cmd/erigon/node"
	erigonapp "github.com/erigontech/erigon/cmd/utils/app"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv/backup"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/diagnostics/syscheck"
	"github.com/erigontech/erigon/eez"
	eezrpc "github.com/erigontech/erigon/eez/rpc"
	"github.com/erigontech/erigon/execution/types"
	erigoncli "github.com/erigontech/erigon/node/cli"
	"github.com/erigontech/erigon/node/debug"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/nodecfg"
)

func main() {
	var err error
	common.WithProfilersMain(func() {
		app := erigonapp.MakeApp("erigon", runErigon, slices.Concat(erigoncli.DefaultFlags, eez.Flags))
		err = app.Run(context.Background(), os.Args)
		if err != nil {
			_, printErr := fmt.Fprintln(os.Stderr, err)
			if printErr != nil {
				log.Warn("Fprintln error", "err", printErr)
			}
		}
	})
	if err != nil {
		os.Exit(1)
	}
}

func runErigon(ctx context.Context, cliCtx *cli.Command) (err error) {
	eezCfg, err := eez.ConfigFromCLI(cliCtx)
	if err != nil {
		return err
	}
	if eezCfg != nil {
		if err := eezCfg.CheckNode(); err != nil {
			return err
		}
	}

	logger, tracer, metricsMux, pprofMux, err := debug.Setup(ctx, cliCtx, true /* rootLogger */)
	if err != nil {
		return
	}

	syscheck.CheckKernelAllocationHints(ctx, logger)
	go crypto.PrefaultKeccakCache()
	go types.PrefaultSenderCache()

	debugMux := cmp.Or(metricsMux, pprofMux)

	// Log the full command used to start the program (with sensitive info like URLs and IP addresses redacted)
	logger.Info("Startup command", "cmd", log.RedactArgs(os.Args))

	// initializing the node and providing the current git commit there

	logger.Info("Build info", "git_branch", version.GitBranch, "git_tag", version.GitTag, "git_commit", version.GitCommit)
	erigonInfoGauge := metrics.GetOrCreateGauge(fmt.Sprintf(`erigon_info{version=%q,commit=%q}`, version.VersionNoMeta, version.GitCommit))
	erigonInfoGauge.Set(1)

	nodeCfg, err := node.NewNodConfigUrfave(cliCtx, debugMux, logger)
	if err != nil {
		return err
	}
	standalone := eezCfg != nil && !eezCfg.AllInOne()
	if standalone {
		if err := configureFollowerNode(nodeCfg); err != nil {
			return err
		}
	}
	if err := backup.ApplyMigrations(ctx, nodeCfg.Dirs, logger); err != nil {
		return err
	}

	ethCfg, downloaderCfg := node.NewEthConfigUrfave(ctx, cliCtx, nodeCfg, logger)
	var eezAPI *eezrpc.API
	var l2NodeCfg *nodecfg.Config
	var l2EthCfg *ethconfig.Config
	if eezCfg != nil {
		eezAPI = eezrpc.NewAPI()
		eezAPI.AttachEvents(eezrpc.TapEvents(log.Root()))
	}
	if standalone {
		ethCfg.ExtraAPIs = append(ethCfg.ExtraAPIs, eezAPI.API())
		configureFollowerEth(ethCfg, eezCfg.Sequencer != nil || eezCfg.Composer != nil)
	} else if eezCfg != nil {
		if l2NodeCfg, l2EthCfg, err = allInOneConfigs(ctx, nodeCfg, ethCfg, eezCfg, logger); err != nil {
			return err
		}
		l2EthCfg.ExtraAPIs = append(l2EthCfg.ExtraAPIs, eezAPI.API())
		if err := backup.ApplyMigrations(ctx, l2NodeCfg.Dirs, logger); err != nil {
			return err
		}
	}

	if standalone {
		if err := configureFollowerNetwork(ctx, cliCtx, nodeCfg, ethCfg, logger); err != nil {
			return err
		}
	}

	ethNode, err := node.New(ctx, nodeCfg, ethCfg, downloaderCfg, logger, tracer)
	if err != nil {
		log.Error("Erigon startup", "err", err)
		return err
	}
	var followerSvc interface{ Err() error }
	if standalone {
		followerSvc, err = startStandalone(ctx, ethNode, nodeCfg, eezCfg, eezAPI, ethCfg.Sync.LoopBlockLimit, logger)
	} else if eezCfg != nil {
		followerSvc, err = startAllInOne(ctx, ethNode, nodeCfg, l2NodeCfg, l2EthCfg, eezCfg, eezAPI, logger, cliCtx)
	}
	if err != nil {
		ethNode.Close()
		return err
	}

	//diagnostics.Setup(cliCtx, ethNode, metricsMux, pprofMux)

	err = ethNode.Serve()
	if err != nil {
		log.Error("error while serving an Erigon node", "err", err)
	}
	if followerSvc != nil && err == nil {
		err = haltError(followerSvc.Err())
	}
	return err
}
