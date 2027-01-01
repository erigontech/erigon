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

package p2p

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/p2p/sentry/libsentry"
)

const penaltyTimeout = time.Second

// A direct sentry may ignore cancellation. Count calls until they actually return.
const maxPendingPenalties = 64

func NewPeerPenalizer(sentryClient sentryproto.SentryClient) *PeerPenalizer {
	sources := libsentry.Sources(sentryClient)
	p := &PeerPenalizer{sources: make([]penaltySource, len(sources))}
	for i, source := range sources {
		p.sources[i].sentryClient = source
		p.sources[i].slots = make(chan struct{}, maxPendingPenalties)
	}
	return p
}

type PeerPenalizer struct {
	sources []penaltySource
	async   sync.Map // PeerId to the current inbound kick
}

// A stalled direct RPC holds capacity only on its own sentry.
type penaltySource struct {
	sentryClient sentryproto.SentryClient
	slots        chan struct{}
}

func (p *penaltySource) kick(ctx context.Context, id PeerId) error {
	defer func() { <-p.slots }()
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := p.sentryClient.PenalizePeer(ctx, &sentryproto.PenalizePeerRequest{PeerId: id.H512(), Penalty: sentryproto.PenaltyKind_Kick})
	return err
}

func (p *PeerPenalizer) Penalize(ctx context.Context, peerId *PeerId) error {
	ctx, cancel := context.WithTimeout(ctx, penaltyTimeout)
	defer cancel()
	if len(p.sources) == 1 {
		return p.sources[0].penalize(ctx, *peerId)
	}
	var wg sync.WaitGroup
	errs := make([]error, len(p.sources))
	for i := range p.sources {
		wg.Go(func() { errs[i] = p.sources[i].penalize(ctx, *peerId) })
	}
	wg.Wait()
	return errors.Join(errs...)
}

func (p *penaltySource) penalize(ctx context.Context, id PeerId) error {
	select {
	case p.slots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	// Each caller owns its deadline and can kick a replacement connection.
	done := make(chan error, 1)
	go func() { done <- p.kick(ctx, id) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *PeerPenalizer) penalizeAsync(ctx context.Context, peerId *PeerId, logger log.Logger) {
	id := *peerId
	token := new(byte)
	if _, loaded := p.async.LoadOrStore(id, token); loaded {
		return
	}
	// Coalesce a burst for this connection, but release each sentry's
	// capacity as soon as its own call returns.
	ctx, cancel := context.WithTimeout(ctx, penaltyTimeout)
	done := make(chan struct{}, len(p.sources))
	started := 0
	for i := range p.sources {
		source := &p.sources[i]
		select {
		case source.slots <- struct{}{}:
		default:
			logger.Debug("Too many pending peer penalties", "peerId", peerId, "source", i)
			continue
		}
		started++
		go func() {
			if err := source.kick(ctx, id); err != nil {
				logger.Debug("Peer penalty failed", "peerId", &id, "source", i, "err", err)
			}
			done <- struct{}{}
		}()
	}
	if started == 0 {
		cancel()
		p.async.CompareAndDelete(id, token)
		return
	}
	go func() {
		defer cancel()
		defer p.async.CompareAndDelete(id, token)
		for range started {
			select {
			case <-done:
			case <-ctx.Done():
				return
			}
		}
	}()
}
