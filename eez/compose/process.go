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

package compose

import (
	"context"
	"errors"
	"sync"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/seqsig"
)

// requestQueue bounds the frames waiting for the producer.
const requestQueue = 64

// Process is a composer's link to its sequencer, in the same process or
// another: the client, whose verified heads and blocks the follower of another
// process takes, and the producer of the blocks the sequencer asks for. A
// sequencer that refuses it halts it.
type Process struct {
	client   *Client
	heads    chan *seqsig.VerifiedHead
	requests chan Request
	newest   *NewestTicket
	watch    *HeadWatch
	producer *Producer
	halt     func(error)
	logger   log.Logger

	cancel context.CancelFunc
	wg     sync.WaitGroup
	mu     sync.Mutex
	err    error
}

// NewProcess returns the process of client, handing up to heads verified
// heads to the follower ahead of it, none with zero, on the sequencer's own
// chain; halt receives the sequencer's refusal.
func NewProcess(client *Client, heads int, halt func(error), logger log.Logger) *Process {
	p := &Process{
		client: client, requests: make(chan Request, requestQueue),
		newest: NewNewestTicket(), watch: NewHeadWatch(), halt: halt, logger: logger,
	}
	if heads > 0 {
		p.heads = make(chan *seqsig.VerifiedHead, heads)
	}
	return p
}

// Heads returns the sequencer's verified heads, for the follower.
func (p *Process) Heads() <-chan *seqsig.VerifiedHead { return p.heads }

// Client returns the client, the follower's source of the blocks under the
// heads.
func (p *Process) Client() *Client { return p.client }

// Moved takes the report of a move of the chain's head; it does not block.
func (p *Process) Moved(hash common.Hash) { p.watch.Moved(hash) }

// Produce has the process build and compose with cfg; it must be called
// before Start.
func (p *Process) Produce(cfg ProducerConfig) {
	p.producer = NewProducer(cfg, p.client, p.requests, p.newest, p.watch, p.logger)
}

func (p *Process) Start() error {
	ctx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel
	p.wg.Go(func() { p.producer.Run(ctx) })
	p.wg.Go(func() {
		err := p.client.Follow(ctx, p.heads, p.requests, p.newest)
		if !errors.Is(err, ErrRefused) {
			return
		}
		p.mu.Lock()
		p.err = err
		p.mu.Unlock()
		p.logger.Crit("[eez] the sequencer refused this composer, stopping the node", "err", err)
		p.halt(err)
	})
	return nil
}

func (p *Process) Stop() error {
	if p.cancel != nil {
		p.cancel()
	}
	p.wg.Wait()
	return p.client.Close()
}

// Err returns the sequencer's refusal, nil while there is none.
func (p *Process) Err() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.err
}
