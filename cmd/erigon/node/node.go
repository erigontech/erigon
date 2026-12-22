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

// Package node contains classes for running an Erigon node.
package node

/*
#include <stdlib.h>
*/
import "C"

import (
	"context"
	"net/http"

	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/node"
	erigoncli "github.com/erigontech/erigon/node/cli"
	"github.com/erigontech/erigon/node/eth"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gdbme"
	"github.com/erigontech/erigon/node/nodecfg"
)

// ErigonNode represents a single node, that runs sync and p2p network.
// it also can export the private endpoint for RPC daemon, etc.
type ErigonNode struct {
	ctx     context.Context
	stack   *node.Node
	backend *eth.Ethereum
}

// Serve runs the node and blocks until it is closed; the end of ctx, which a shutdown signal brings, closes it.
func (eri *ErigonNode) Serve() error {
	defer eri.Close()

	eri.run()
	// Only after Start: closing a node that has not started skips its lifecycles' Stop, and the backend already started
	// work when it was created.
	stop := context.AfterFunc(eri.ctx, eri.Close)
	defer stop()

	eri.stack.Wait()

	return nil
}

func (eri *ErigonNode) Close() {
	eri.stack.Close()
}

// Backend returns the node's execution backend.
func (eri *ErigonNode) Backend() *eth.Ethereum { return eri.backend }

// Start starts the node's services. With Stop it makes the node a lifecycle
// of another, which then starts it after and stops it before its own
// services registered earlier.
func (eri *ErigonNode) Start() error { return eri.stack.Start() }

// Stop stops the node's services and closes it.
func (eri *ErigonNode) Stop() error { return eri.stack.Close() }

// RegisterLifecycle adds l to the node; it starts after the backend and
// stops before it.
func (eri *ErigonNode) RegisterLifecycle(l node.Lifecycle) { eri.stack.RegisterLifecycle(l) }

func (eri *ErigonNode) run() {
	node.StartNode(eri.stack)
	// we don't have accounts locally and we don't do mining
	// so these parts are ignored
	// see cmd/geth/daemon.go#startNode for full implementation
}

// Params contains optional parameters for creating a node.
// * GitCommit is a commit from which then node was built.
// * CustomBuckets is a `map[string]dbutils.TableCfgItem`, that contains bucket name and its properties.
//
// NB: You have to declare your custom buckets here to be able to use them in the app.
type Params struct {
	CustomBuckets kv.TableCfg
}

func NewNodConfigUrfave(ctx *cli.Command, debugMux *http.ServeMux, logger log.Logger) (*nodecfg.Config, error) {
	// If we're running a known preset, log it for convenience.
	chain := ctx.String(utils.ChainFlag.Name)
	switch chain {
	case networkname.Sepolia:
		logger.Info("Starting Erigon on Sepolia testnet...")
	case networkname.Hoodi:
		logger.Info("Starting Erigon on Hoodi testnet...")
	case networkname.Dev:
		logger.Info("Starting Erigon in ephemeral dev mode...")
	case networkname.Gnosis:
		logger.Info("Starting Erigon on Gnosis Mainnet...")
	case networkname.Chiado:
		logger.Info("Starting Erigon on Chiado testnet...")
	case "", networkname.Mainnet:
		if !ctx.IsSet(utils.NetworkIdFlag.Name) {
			logger.Info("Starting Erigon on Ethereum mainnet...")
		}
	default:
		logger.Info("Starting Erigon on", "devnet", chain)
	}

	nodeConfig := NewNodeConfig(debugMux)
	err := utils.SetNodeConfig(ctx, nodeConfig, logger)
	if err != nil {
		return nil, err
	}
	erigoncli.ApplyFlagsForNodeConfig(ctx, nodeConfig, logger)

	if ctx.Bool(utils.GDBMeFlag.Name) {
		gdbme.RestartUnderGDB()
	}

	return nodeConfig, nil
}

func NewEthConfigUrfave(nodeCtx context.Context, ctx *cli.Command, nodeConfig *nodecfg.Config, logger log.Logger) (*ethconfig.Config, *downloadercfg.Cfg) {
	ethConfig := ethconfig.Defaults // Needs to be a copy, not pointer
	downloaderCfg := erigoncli.BuildEthConfig(nodeCtx, ctx, nodeConfig, &ethConfig, logger)
	return &ethConfig, downloaderCfg
}

// New creates a new `ErigonNode`.
func New(
	ctx context.Context,
	nodeConfig *nodecfg.Config,
	ethConfig *ethconfig.Config,
	downloaderCfg *downloadercfg.Cfg,
	logger log.Logger,
	tracer *tracers.Tracer,
) (*ErigonNode, error) {
	//prepareBuckets(optionalParams.CustomBuckets)
	node, err := node.New(ctx, nodeConfig, logger)
	if err != nil {
		utils.Fatalf("Failed to create Erigon node: %v", err)
	}

	ethereum, err := eth.New(ctx, node, ethConfig, downloaderCfg, logger, tracer)
	if err != nil {
		return nil, err
	}
	err = ethereum.Init(node, ethConfig)
	if err != nil {
		return nil, err
	}
	return &ErigonNode{ctx: ctx, stack: node, backend: ethereum}, nil
}

func NewNodeConfig(debugMux *http.ServeMux) *nodecfg.Config {
	nodeConfig := nodecfg.DefaultConfig
	// see similar changes in `cmd/geth/config.go#defaultNodeConfig`
	if commit := version.GitCommit; commit != "" {
		nodeConfig.Version = version.VersionWithCommit(commit)
	} else {
		nodeConfig.Version = version.VersionNoMeta
	}
	nodeConfig.IPCPath = "" // force-disable IPC endpoint
	nodeConfig.Name = "erigon"
	nodeConfig.DebugMux = debugMux
	return &nodeConfig
}
