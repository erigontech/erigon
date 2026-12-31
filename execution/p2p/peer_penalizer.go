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
)

const penaltyTimeout = time.Second

// Even an in-process sentry that ignores cancellation must not leave an
// unbounded number of calls behind. Concurrent kicks for one peer share work.
const maxPendingPenalties = 64

type pendingPenalty struct {
	done chan struct{}
	err  error
}

func NewPeerPenalizer(sentryClient sentryproto.SentryClient) *PeerPenalizer {
	return &PeerPenalizer{sentryClient: sentryClient, pending: make(map[PeerId]*pendingPenalty)}
}

type PeerPenalizer struct {
	sentryClient sentryproto.SentryClient
	mu           sync.Mutex
	pending      map[PeerId]*pendingPenalty
}

func (p *PeerPenalizer) Penalize(ctx context.Context, peerId *PeerId) error {
	ctx, cancel := context.WithTimeout(ctx, penaltyTimeout)
	defer cancel()
	call, err := p.start(ctx, *peerId, nil)
	if err != nil {
		return err
	}
	select {
	case <-call.done:
		return call.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *PeerPenalizer) penalizeAsync(ctx context.Context, peerId *PeerId, logger log.Logger) {
	if _, err := p.start(ctx, *peerId, logger); err != nil {
		logger.Debug("Could not start peer penalty", "peerId", peerId, "err", err)
	}
}

func (p *PeerPenalizer) start(ctx context.Context, id PeerId, logger log.Logger) (*pendingPenalty, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if call := p.pending[id]; call != nil {
		return call, nil
	}
	if len(p.pending) >= maxPendingPenalties {
		return nil, errors.New("too many pending peer penalties")
	}
	call := &pendingPenalty{done: make(chan struct{})}
	p.pending[id] = call
	go func() {
		ctx, cancel := context.WithTimeout(ctx, penaltyTimeout)
		defer cancel()
		_, call.err = p.sentryClient.PenalizePeer(ctx, &sentryproto.PenalizePeerRequest{PeerId: id.H512(), Penalty: sentryproto.PenaltyKind_Kick})
		p.mu.Lock()
		delete(p.pending, id)
		close(call.done)
		p.mu.Unlock()
		if logger != nil && call.err != nil {
			logger.Debug("Peer penalty failed", "peerId", &id, "err", call.err)
		}
	}()
	return call, nil
}
