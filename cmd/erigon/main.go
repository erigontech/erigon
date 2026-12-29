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
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/common"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cmd/erigon/node"
	"github.com/erigontech/erigon/cmd/utils"
	erigonapp "github.com/erigontech/erigon/cmd/utils/app"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv/backup"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/diagnostics/syscheck"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/execution/types"
	erigoncli "github.com/erigontech/erigon/node/cli"
	"github.com/erigontech/erigon/node/debug"
	"github.com/erigontech/erigon/spec/ruletrace"
)

func main() {
	var err error
	common.WithProfilersMain(func() {
		app := erigonapp.MakeApp("erigon", runErigon, erigoncli.DefaultFlags)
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
	var devnet *clparams.DevnetConfig
	if !cliCtx.Bool(utils.ExternalConsensusFlag.Name) && cliCtx.String(utils.ChainFlag.Name) != networkname.Dev {
		devnet, err = clparams.ReadDevnetConfig(cliCtx.String(utils.CaplinCustomConfigFlag.Name), cliCtx.String(utils.CaplinCustomGenesisFlag.Name))
		if err != nil {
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
	if err := backup.ApplyMigrations(ctx, nodeCfg.Dirs, logger); err != nil {
		return err
	}

	ethCfg, downloaderCfg := node.NewEthConfigUrfave(ctx, cliCtx, nodeCfg, logger)
	ethCfg.CaplinConfig.Devnet = devnet

	// After the flags are applied, so --spec.trace and SPEC_TRACE_COMPONENTS
	// decide this together. Components resolve the provider when they report,
	// not when they are built, so installing it here still reaches them.
	if len(dbg.SpecTraceComponents) > 0 {
		ruletrace.ReportExercised(logger)
		logger.Info("[spec] reporting the rules these components exercise",
			"components", strings.Join(dbg.SpecTraceComponents, ","))
	}

	ethNode, err := node.New(ctx, nodeCfg, ethCfg, downloaderCfg, logger, tracer)
	if err != nil {
		log.Error("Erigon startup", "err", err)
		return err
	}

	//diagnostics.Setup(cliCtx, ethNode, metricsMux, pprofMux)

	err = ethNode.Serve()
	if err != nil {
		log.Error("error while serving an Erigon node", "err", err)
	}
	return err
}
