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

// Package tracker serves a BitTorrent tracker from inside the node.
//
// A tracker answers "who has this info-hash" in one round trip, where a DHT
// lookup is an iterative crawl. That matters for the documents on the trust
// gate's decision path, which are rare info-hashes held by one or two nodes —
// where the DHT is at its slowest.
package tracker

import (
	"context"
	"fmt"
	"net/netip"
	"sync"
	"time"

	"github.com/anacrolix/generics"
	trackerServer "github.com/anacrolix/torrent/tracker/server"
	"github.com/anacrolix/torrent/tracker/shared"
	"github.com/anacrolix/torrent/tracker/udp"
	"github.com/anacrolix/torrent/types/infohash"
)

var _ trackerServer.AnnounceTracker = (*Registry)(nil)

// DefaultAnnounceTTL is how long an announce stands for. A tracker that never
// forgets points dialers at nodes that have gone.
const DefaultAnnounceTTL = 30 * time.Minute

type peerState struct {
	at     time.Time
	seeder bool
}

// Registry remembers who announced what, and for how long ago.
type Registry struct {
	// Allow decides who may announce and who may be answered. Nil is an open
	// tracker, which is right for a public chain; on a private one an open
	// tracker tells a stranger which info-hashes the swarm holds, just as a
	// DHT announce would.
	Allow func(netip.Addr) bool

	ttl time.Duration
	now func() time.Time

	mu    sync.Mutex
	swarm map[infohash.T]map[netip.AddrPort]peerState
	// completed counts announces that reported finishing, which is the only
	// number a scrape reports that is not derivable from the live set.
	completed map[infohash.T]int32
}

func NewRegistry(ttl time.Duration) *Registry {
	if ttl <= 0 {
		ttl = DefaultAnnounceTTL
	}
	return &Registry{
		ttl:       ttl,
		now:       time.Now,
		swarm:     map[infohash.T]map[netip.AddrPort]peerState{},
		completed: map[infohash.T]int32{},
	}
}

// TrackAnnounce records one announce.
//
// The dialable address is the source IP with the port the announce carries:
// the source port is whatever ephemeral socket the peer announced from and is
// no use to a dialer.
func (r *Registry) TrackAnnounce(_ context.Context, req udp.AnnounceRequest, from trackerServer.AnnounceAddr) error {
	if !r.allowed(from.Addr()) {
		return fmt.Errorf("tracker: %s may not announce here", from.Addr())
	}
	peer := netip.AddrPortFrom(from.Addr(), req.Port)

	r.mu.Lock()
	defer r.mu.Unlock()

	if req.Event == shared.Stopped {
		if swarm, ok := r.swarm[req.InfoHash]; ok {
			delete(swarm, peer)
			if len(swarm) == 0 {
				delete(r.swarm, req.InfoHash)
			}
		}
		return nil
	}
	if req.Event == shared.Completed {
		r.completed[req.InfoHash]++
	}
	swarm := r.swarm[req.InfoHash]
	if swarm == nil {
		swarm = map[netip.AddrPort]peerState{}
		r.swarm[req.InfoHash] = swarm
	}
	swarm[peer] = peerState{at: r.now(), seeder: req.Left == 0}
	return nil
}

// GetPeers answers an announce with who is in the swarm, the asker included.
//
// It cannot leave the asker out: the address here is the source of the UDP
// packet, whose ephemeral port never matches the listen port the announce
// carried, and the peer id is not passed. Matching on IP alone would hide
// peers from each other whenever two nodes share a host, which is how we run
// them. A client drops its own address, as BitTorrent clients do.
func (r *Registry) GetPeers(
	_ context.Context,
	ih trackerServer.InfoHash,
	opts trackerServer.GetPeersOpts,
	remote trackerServer.AnnounceAddr,
) trackerServer.ServerAnnounceResult {
	if !r.allowed(remote.Addr()) {
		return trackerServer.ServerAnnounceResult{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	live, seeders, leechers := r.livePeersLocked(ih)
	out := make([]trackerServer.PeerInfo, 0, len(live))
	for _, peer := range live {
		if want, ok := opts.MaxCount.AsTuple(); ok && uint(len(out)) >= want {
			break
		}
		out = append(out, trackerServer.PeerInfo{AnnounceAddr: peer})
	}
	return trackerServer.ServerAnnounceResult{
		Peers:    out,
		Seeders:  generics.Some(seeders),
		Leechers: generics.Some(leechers),
	}
}

// Scrape reports the swarm sizes without joining.
func (r *Registry) Scrape(_ context.Context, hashes []trackerServer.InfoHash) ([]udp.ScrapeInfohashResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make([]udp.ScrapeInfohashResult, 0, len(hashes))
	for _, ih := range hashes {
		_, seeders, leechers := r.livePeersLocked(ih)
		out = append(out, udp.ScrapeInfohashResult{
			Seeders:   seeders,
			Leechers:  leechers,
			Completed: r.completed[ih],
		})
	}
	return out, nil
}

func (r *Registry) allowed(addr netip.Addr) bool {
	return r.Allow == nil || r.Allow(addr)
}

// livePeersLocked drops the announces that have aged out as it reads them, so
// a swarm nobody announces to stops costing anything.
func (r *Registry) livePeersLocked(ih infohash.T) (peers []netip.AddrPort, seeders, leechers int32) {
	swarm, ok := r.swarm[ih]
	if !ok {
		return nil, 0, 0
	}
	cutoff := r.now().Add(-r.ttl)
	for peer, state := range swarm {
		if state.at.Before(cutoff) {
			delete(swarm, peer)
			continue
		}
		peers = append(peers, peer)
		if state.seeder {
			seeders++
		} else {
			leechers++
		}
	}
	if len(swarm) == 0 {
		delete(r.swarm, ih)
	}
	return peers, seeders, leechers
}
