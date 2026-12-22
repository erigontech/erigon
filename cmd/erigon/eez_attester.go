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

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez"
	"github.com/erigontech/erigon/eez/attester"
	"github.com/erigontech/erigon/eez/l1"
	eezrpc "github.com/erigontech/erigon/eez/rpc"
	"github.com/erigontech/erigon/execution/chain"
)

// newAttester returns the attester a configures, which checks the windows it
// signs on the L1 of node.
func newAttester(ctx context.Context, chainConfig *chain.Config, a *eez.OwnAttester, node l1.Node, logger log.Logger) (*attester.Service, error) {
	s, err := attester.New(ctx, attester.Config{
		Chain: chainConfig, ProofSystem: a.ProofSystem, VKey: a.VKey, Key: a.Key, Attester: a.Address,
		L1: node, Limits: attester.DefaultLimits, Logger: logger,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: --%s: %w", eez.ErrConfig, eez.AttesterKeyFileFlag.Name, err)
	}
	return s, nil
}

// attesterServer serves the attester of this node to other composers. Its
// sessions are apart from those of this node's composer, which no other can
// take up.
type attesterServer struct {
	ctx      context.Context
	stop     context.CancelFunc
	endpoint *attester.Endpoint
	// service returns the attester served.
	service func(ctx context.Context) (*attester.Service, error)
	api     *eezrpc.API
	done    chan struct{}
	logger  log.Logger
}

// newAttesterServer returns the server of the attester a configures, which
// reads L1 from node; api reports on it once it is served.
func newAttesterServer(ctx context.Context, chainConfig *chain.Config, a *eez.OwnAttester, node l1.Node, api *eezrpc.API, logger log.Logger) *attesterServer {
	s := &attesterServer{endpoint: a.Endpoint, api: api, done: make(chan struct{}), logger: logger}
	s.ctx, s.stop = context.WithCancel(ctx)
	s.service = func(ctx context.Context) (*attester.Service, error) {
		return newAttester(ctx, chainConfig, a, node, logger)
	}
	return s
}

func (s *attesterServer) Start() error {
	service, err := s.service(s.ctx)
	if err != nil {
		return err
	}
	ln, err := s.endpoint.Listen(s.ctx)
	if err != nil {
		return err
	}
	s.api.AttachAttester(service)
	go func() {
		defer close(s.done)
		if err := s.endpoint.Serve(s.ctx, service, ln); err != nil {
			s.logger.Error("[eez] attester stopped serving other composers", "err", err)
		}
	}()
	return nil
}

func (s *attesterServer) Stop() error {
	s.stop()
	<-s.done
	return nil
}
