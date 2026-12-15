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

package bscp2p

import (
	"context"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/event"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/p2p"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/p2p/protocols/eth"
)

// NewService builds the BSC fetchers on the node's shared execution-p2p
// components, which the sentry provider runs.
func NewService(logger log.Logger, listener *p2p.MessageListener, tracker *p2p.PeerTracker, sender *p2p.MessageSender, penalizer *p2p.PeerPenalizer, tmpDir string) *Service {
	var fetcher p2p.Fetcher
	fetcher = p2p.NewFetcher(logger, listener, sender)
	fetcher = p2p.NewPenalizingFetcher(logger, fetcher, penalizer)
	fetcher = p2p.NewTrackingFetcher(fetcher, tracker)
	return &Service{
		fetcher:         fetcher,
		messageListener: listener,
		peerPenalizer:   penalizer,
		peerTracker:     tracker,
		bbd:             p2p.NewBackwardBlockDownloader(logger, fetcher, tracker, tmpDir),
	}
}

type Service struct {
	fetcher         p2p.Fetcher
	messageListener *p2p.MessageListener
	peerPenalizer   *p2p.PeerPenalizer
	peerTracker     *p2p.PeerTracker
	bbd             *p2p.BackwardBlockDownloader
}

func (s *Service) ListPeersMayHaveBlockNum(blockNum uint64) []*p2p.PeerId {
	return s.peerTracker.ListPeersMayHaveBlockNum(blockNum)
}

func (s *Service) FetchHeaders(ctx context.Context, start, end uint64, peerId *p2p.PeerId, opts ...p2p.FetcherOption) (p2p.FetcherResponse[[]*types.Header], error) {
	return s.fetcher.FetchHeaders(ctx, start, end, peerId, opts...)
}

func (s *Service) FetchBodies(ctx context.Context, headers []*types.Header, peerId *p2p.PeerId, opts ...p2p.FetcherOption) (p2p.FetcherResponse[[]*types.Body], error) {
	return s.fetcher.FetchBodies(ctx, headers, peerId, opts...)
}

func (s *Service) FetchBlocksBackwards(ctx context.Context, hash common.Hash, hr p2p.BbdHeaderReader, opts ...p2p.BbdOption) (p2p.BbdResultFeed, error) {
	return s.bbd.DownloadBlocksBackwards(ctx, hash, hr, opts...)
}

func (s *Service) Penalize(ctx context.Context, peerId *p2p.PeerId) error {
	return s.peerPenalizer.Penalize(ctx, peerId)
}

func (s *Service) RegisterNewBlockObserver(o event.Observer[*p2p.DecodedInboundMessage[*eth.NewBlockPacket]]) event.UnregisterFunc {
	return s.messageListener.RegisterNewBlockObserver(o)
}

func (s *Service) RegisterNewBlockHashesObserver(o event.Observer[*p2p.DecodedInboundMessage[*eth.NewBlockHashesPacket]]) event.UnregisterFunc {
	return s.messageListener.RegisterNewBlockHashesObserver(o)
}
