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
}

// A stalled direct RPC holds capacity only on its own sentry.
type penaltySource struct {
	sentryClient sentryproto.SentryClient
	slots        chan struct{}
	async        sync.Map // PeerId to the current inbound kick on this sentry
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
	ctx, cancel := context.WithTimeout(ctx, penaltyTimeout)
	defer cancel()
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

func (p *PeerPenalizer) reconnected(id PeerId) {
	for i := range p.sources {
		p.sources[i].async.Delete(id)
	}
}

func (p *PeerPenalizer) penalizeAsync(ctx context.Context, peerId *PeerId, logger log.Logger) {
	// Message and Connect events use independent streams. A finished kick
	// must not stay pending just because another sentry is slow.
	for i := range p.sources {
		source := &p.sources[i]
		id := *peerId
		token := new(byte)
		if _, loaded := source.async.LoadOrStore(id, token); loaded {
			continue
		}
		select {
		case source.slots <- struct{}{}:
		default:
			source.async.CompareAndDelete(id, token)
			logger.Debug("Too many pending peer penalties", "peerId", peerId, "source", i)
			continue
		}
		go func() {
			defer source.async.CompareAndDelete(id, token)
			ctx, cancel := context.WithTimeout(ctx, penaltyTimeout)
			defer cancel()
			if err := source.kick(ctx, id); err != nil {
				logger.Debug("Peer penalty failed", "peerId", &id, "source", i, "err", err)
			}
		}()
	}
}
