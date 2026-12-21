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

package sentinel

import (
	"context"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/p2p"
)

const (
	statusRefreshWorkers = 8
	statusRefreshTimeout = 10 * time.Second
)

func statusRefreshInterval(cfg *clparams.BeaconChainConfig) time.Duration {
	return time.Duration(cfg.SlotsPerEpoch*cfg.SecondsPerSlot) * time.Second / 2
}

// statusRefreshLoop refreshes the head sample of every dialed peer: immediately, then on each tick.
// A pass runs in the loop goroutine, so passes never overlap.
func (s *Sentinel) statusRefreshLoop(ticks <-chan time.Time) {
	for {
		s.refreshPeerStatuses()
		select {
		case <-s.ctx.Done():
			return
		case <-ticks:
		}
	}
}

func (s *Sentinel) refreshPeerStatuses() {
	var group errgroup.Group
	group.SetLimit(statusRefreshWorkers)
	net := s.p2p.Host().Network()
	for _, pid := range net.Peers() {
		group.Go(func() error {
			if !p2p.IsDialedPeer(net, pid) {
				return nil
			}
			ctx, cancel := context.WithTimeout(network.WithNoDial(s.ctx, "status refresh"), statusRefreshTimeout)
			defer cancel()
			_, _ = s.handshaker.ValidatePeer(ctx, pid)
			return nil
		})
	}
	_ = group.Wait()
}
