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
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez"
	"github.com/erigontech/erigon/eez/compose"
	"github.com/erigontech/erigon/eez/composer"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/follower"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/overlay"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/node/eth"
)

// dialSequencer returns the composer process of c, subscribing as the chain
// of chainConfig whose genesis chain stores to the heads signer signs, and
// has the follower of fc take its unsafe head from it: the sequencer's
// signed heads and the blocks under them. A refusal closes stop.
func dialSequencer(ctx context.Context, chainConfig *chain.Config, chain *deriver.ExecChain, c *eez.ComposerProcessConfig, signer common.Address, fc *follower.Config, stop interface{ Close() }, logger log.Logger) (*compose.Process, error) {
	link, err := composeConfig(ctx, chainConfig, chain)
	if err != nil {
		return nil, err
	}
	domain, err := headDomain(chainConfig)
	if err != nil {
		return nil, err
	}
	client, err := compose.NewClient(c.Sequencer, c.SequencerTLS, link, signer, domain, c.Name, logger)
	if err != nil {
		return nil, fmt.Errorf("%w: --%s: %w", eez.ErrConfig, eez.ComposerSequencerFlag.Name, err)
	}
	p := compose.NewProcess(client, overlay.HeadsBuffer, func(error) { go stop.Close() }, logger)
	fc.Heads, fc.Fetcher, fc.OnL2Head = p.Heads(), follower.NewSourceFetcher(client, chain), p.Moved
	return p, nil
}

// buildProcess has p build its blocks on f from the pool of backend and
// compose the effects of the transactions held under engine, for the
// sequencer of c, this node's own when c names none. It returns the fronts of
// c taking the cross-chain transactions, the composer and its stop. node, l1RPC
// and l2Node are newComposer's.
func buildProcess(ctx context.Context, p *compose.Process, chainConfig *chain.Config, engine rules.Engine, c *eez.ComposerProcessConfig, node l1.Node, l1RPC http.Handler, l2Node localNode, backend *eth.Ethereum, held *composer.HeldPool, chain *deriver.ExecChain, f *follower.Follower, l1Moved <-chan struct{}, logger log.Logger) ([]front, *composer.Composer, func(), error) {
	pool := backend.TxPool()
	if pool == nil {
		return nil, nil, nil, errors.New("the composer needs the txpool")
	}
	proposer, err := sequencer.NewProposer(chainConfig, sequencer.ProposerConfig{
		FeeRecipient: c.FeeRecipient, DABudget: processBudget(chainConfig.L2.(*config.L2Config), c), Held: held.Holds, Refused: chain.Refusals().Refuses,
	}, f, pool, logger)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("%w: %w", eez.ErrConfig, err)
	}
	comp, fronts, stop, err := newComposer(ctx, chainConfig, engine, c.Fronts, node, l1RPC, l2Node, proposer.Inputs, f, chain, held, l1Moved, c.Sequencer != "", logger)
	if err != nil {
		return nil, nil, nil, err
	}
	p.Produce(compose.ProducerConfig{Header: chain.HeaderByHash, Propose: proposer.Propose, Composer: comp, Refuse: chain.Refusals().Refuse})
	return fronts, comp, stop, nil
}

// processBudget is the DA budget of a block of the composer process of c:
// the sequencer's for the same --eez.batch.maxgas, since it refuses a block
// over its own.
func processBudget(l2 *config.L2Config, c *eez.ComposerProcessConfig) int {
	k := sequencer.Timing{L1: time.Duration(l2.L1BlockTime) * time.Second, L2: time.Duration(l2.BlockInterval) * time.Second}.K()
	return sequencer.DABudget(k, c.MaxGas)
}
