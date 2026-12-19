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
	"fmt"
	"net/http"

	rpcdaemoncli "github.com/erigontech/erigon/cmd/rpcdaemon/cli"
	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez"
	"github.com/erigontech/erigon/eez/ingress"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/node"
	"github.com/erigontech/erigon/rpc"
)

// l1Side is how an EEZ node reaches its L1.
type l1Side struct {
	// reader is what the follower derives from.
	reader l1.ChainReader
	// blobs, when set, is the store of the L1's consensus layer in this
	// process.
	blobs l1.BeaconStore
	// node, when set, is the L1 chain of this process, which settles and
	// composes without --eez.l1.rpc.
	node localNode
}

// localNode returns the node of a chain of this process, and the handler of
// the requests a cross-chain front forwards to it.
type localNode func() (l1.Node, http.Handler, error)

// dial returns the node at url and the handler forwarding to it, the chain of
// this process without a url.
func (n localNode) dial(ctx context.Context, url string, logger log.Logger) (l1.Node, http.Handler, error) {
	if url == "" {
		return n()
	}
	node, err := l1.DialRPC(ctx, url, logger)
	if err != nil {
		return nil, nil, err
	}
	return node, ingress.Remote(url, logger), nil
}

// serveEth returns a server of the eth methods among apis to this process, and
// a handler that serves them to others as the chain's HTTP endpoint of cfg
// does, under its method allow list and its limits. flag is the API list of
// that endpoint.
func serveEth(apis []rpc.API, cfg *httpcfg.HttpCfg, flag string, logger log.Logger) (*rpc.Server, http.Handler, error) {
	own := *cfg
	own.RpcAllowListFilePath = ""
	server, err := rpcdaemoncli.NewRpcServer(&own, logger)
	if err != nil {
		return nil, nil, err
	}
	public, err := rpcdaemoncli.NewRpcServer(cfg, logger)
	if err != nil {
		return nil, nil, err
	}
	served := false
	for _, api := range apis {
		if api.Namespace != "eth" {
			continue
		}
		served = true
		for _, s := range []*rpc.Server{server, public} {
			if err := s.RegisterAPI(api); err != nil {
				return nil, nil, err
			}
		}
	}
	if !served {
		return nil, nil, fmt.Errorf("%w: --%s reads the chain in this process through its eth API, which --%s leaves out", eez.ErrConfig, eez.ComposerFlag.Name, flag)
	}
	return server, node.NewHTTPHandlerStack(public, nil, nil, false, false, cfg.RpcConcurrencyLimit(), true), nil
}
