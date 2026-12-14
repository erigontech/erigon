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
	"sync"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez"
	"github.com/erigontech/erigon/eez/compose"
	"github.com/erigontech/erigon/eez/composer"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/follower"
	"github.com/erigontech/erigon/eez/seqsig"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/node/eth"
)

// headQueue bounds the link's verified heads waiting for the follower, and
// requestQueue its frames waiting for the producer.
const headQueue, requestQueue = 64, 64

// composerProcess is a composer process of a remote sequencer: the client
// of the sequencer's compose.v1 link, whose signed heads the follower takes
// and whose tickets and frames the producer serves. A sequencer that
// refuses it stops the node.
type composerProcess struct {
	client   *compose.Client
	producer *compose.Producer
	heads    chan *seqsig.VerifiedHead
	requests chan compose.Request
	newest   *compose.NewestTicket
	watch    *compose.HeadWatch
	// stop is the node, closed on a refusal; closeL1 releases the
	// composer's L1 node.
	stop    interface{ Close() }
	closeL1 func()
	logger  log.Logger

	cancel context.CancelFunc
	wg     sync.WaitGroup
	mu     sync.Mutex
	err    error
}

// dialSequencer returns the composer process of c, subscribing as the
// chain of chainConfig whose genesis chain stores to the heads signer signs;
// a refusal closes stop.
func dialSequencer(ctx context.Context, chainConfig *chain.Config, chain *deriver.ExecChain, c *eez.ComposerProcessConfig, signer common.Address, stop interface{ Close() }, logger log.Logger) (*composerProcess, error) {
	link, err := composeConfig(ctx, chainConfig, chain)
	if err != nil {
		return nil, err
	}
	domain, err := headDomain(chainConfig)
	if err != nil {
		return nil, err
	}
	client, err := compose.NewClient(c.Sequencer, link, signer, domain, c.Name, logger)
	if err != nil {
		return nil, fmt.Errorf("%w: --%s: %w", eez.ErrConfig, eez.ComposerSequencerFlag.Name, err)
	}
	return &composerProcess{
		client: client, heads: make(chan *seqsig.VerifiedHead, headQueue), requests: make(chan compose.Request, requestQueue),
		newest: compose.NewNewestTicket(), watch: compose.NewHeadWatch(), stop: stop, logger: logger,
	}, nil
}

// follow has the follower of fc take its unsafe head from the link: the
// sequencer's signed heads, the blocks under them from the sequencer.
func (p *composerProcess) follow(fc *follower.Config, chain *deriver.ExecChain) {
	fc.Heads, fc.Fetcher, fc.OnL2Head = p.heads, compose.NewFetcher(p.client, chain), p.watch.Moved
}

// build returns the fronts of the composer process of c, which builds its
// blocks on f from the pool of backend and composes their effects under
// engine.
func (p *composerProcess) build(ctx context.Context, chainConfig *chain.Config, engine rules.Engine, c *eez.ComposerProcessConfig, backend *eth.Ethereum, chain *deriver.ExecChain, f *follower.Follower) ([]front, error) {
	pool := backend.TxPool()
	if pool == nil {
		return nil, errors.New("the composer process needs the txpool")
	}
	l2 := chainConfig.L2.(*config.L2Config)
	budget := processBudget(l2, c)
	held := composer.NewHeldPool()
	proposer, err := sequencer.NewProposer(chainConfig, sequencer.ProposerConfig{FeeRecipient: c.FeeRecipient, DABudget: budget, Held: held.Holds, Refused: chain.Refusals().Refuses}, f, pool, p.logger)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", eez.ErrConfig, err)
	}
	// The node has yet to start the pool, so the limit applies to the
	// transactions it reloads too.
	pool.SetMaxTxnSize(sequencer.MaxTxnSize(budget))
	comp, fronts, closeL1, err := newComposer(ctx, chainConfig, engine, composing{c.L1, c.L1Front, c.L2Front, c.L2RPC}, proposer.Inputs, f, chain, held, p.logger)
	if err != nil {
		return nil, err
	}
	p.closeL1 = closeL1
	p.producer = compose.NewProducer(compose.ProducerConfig{
		Header:   chain.HeaderByHash,
		Propose:  proposer.Propose,
		Composer: comp,
		Refuse: func(ctx context.Context, txs []common.Hash) {
			head, err := chain.Head(ctx)
			if err != nil {
				p.logger.Warn("[eez] transactions the sequencer refuses not refused: no head", "count", len(txs), "err", err)
				return
			}
			chain.Refusals().Refuse(txs, head.Number.Uint64())
		},
	}, p.client, p.requests, p.newest, p.watch, p.logger)
	p.logger.Info("[eez] composer process mode", "sequencer", c.Sequencer, "instance", p.client.Instance(), "name", c.Name,
		"feeRecipient", c.FeeRecipient, "maxGas", c.MaxGas, "l1Front", c.L1Front, "l2Front", c.L2Front)
	return fronts, nil
}

func (p *composerProcess) Start() error {
	ctx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel
	p.wg.Go(func() { p.producer.Run(ctx) })
	p.wg.Go(func() {
		err := p.client.Follow(ctx, p.heads, p.requests, p.newest)
		if !errors.Is(err, compose.ErrRefused) {
			return
		}
		p.mu.Lock()
		p.err = err
		p.mu.Unlock()
		p.logger.Crit("[eez] the sequencer refused this composer, stopping the node", "err", err)
		go p.stop.Close()
	})
	return nil
}

func (p *composerProcess) Stop() error {
	if p.cancel != nil {
		p.cancel()
	}
	p.wg.Wait()
	if p.closeL1 != nil {
		p.closeL1()
	}
	return p.client.Close()
}

// Err returns the sequencer's refusal, nil while there is none.
func (p *composerProcess) Err() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.err
}

// processBudget is the DA budget of a block of the composer process of c:
// the sequencer's for the same --eez.batch.maxgas, since it refuses a block
// over its own.
func processBudget(l2 *config.L2Config, c *eez.ComposerProcessConfig) int {
	k := sequencer.Timing{L1: time.Duration(l2.L1BlockTime) * time.Second, L2: time.Duration(l2.BlockInterval) * time.Second}.K()
	return sequencer.DABudget(k, c.MaxGas)
}
