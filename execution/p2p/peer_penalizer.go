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
	"sync"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
)

const penaltyTimeout = time.Second

// A direct sentry may ignore cancellation. Count calls until they actually return.
const maxPendingPenalties = 64

func NewPeerPenalizer(sentryClient sentryproto.SentryClient) *PeerPenalizer {
	return &PeerPenalizer{sentryClient: sentryClient, slots: make(chan struct{}, maxPendingPenalties)}
}

type PeerPenalizer struct {
	sentryClient sentryproto.SentryClient
	slots        chan struct{}
	async        sync.Map // PeerId to the current inbound kick
}

func (p *PeerPenalizer) kick(ctx context.Context, id PeerId) error {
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
	select {
	case p.slots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	// Each caller owns its deadline and can kick a replacement connection.
	done := make(chan error, 1)
	id := *peerId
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
	select {
	case p.slots <- struct{}{}:
	default:
		p.async.CompareAndDelete(id, token)
		logger.Debug("Too many pending peer penalties", "peerId", peerId)
		return
	}
	go func() {
		defer p.async.CompareAndDelete(id, token)
		ctx, cancel := context.WithTimeout(ctx, penaltyTimeout)
		defer cancel()
		if err := p.kick(ctx, id); err != nil {
			logger.Debug("Peer penalty failed", "peerId", &id, "err", err)
		}
	}()
}
