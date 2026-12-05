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

package downloader

import (
	"net"
	"strconv"

	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

// TrackerPermit reports whether a node may be used as one of the swarm's
// trackers. Announcing names every info-hash this node holds to whoever runs
// the tracker, so the answer comes from a grant traceable to a trust root,
// never from the node's own record.
type TrackerPermit func(enode.ID) bool

// DiscoveredTrackers returns the announce URLs of the nodes advertising a
// tracker, so the swarm's trackers are learned from the records we already
// have rather than configured.
//
// A nil permit admits nothing: a caller with no trust context must not be the
// reason an ungranted tracker is used.
func DiscoveredTrackers(nodes []*enode.Node, permit TrackerPermit) []string {
	if permit == nil {
		return nil
	}
	seen := make(map[string]struct{}, len(nodes))
	urls := make([]string, 0, len(nodes))
	for _, node := range nodes {
		var port enr.Tracker
		if err := node.Record().Load(&port); err != nil || port == 0 {
			continue
		}
		if !permit(node.ID()) {
			continue
		}
		ip := node.IP()
		if ip == nil {
			continue
		}
		url := "udp://" + net.JoinHostPort(ip.String(), strconv.Itoa(int(port))) + "/announce"
		if _, dup := seen[url]; dup {
			continue
		}
		seen[url] = struct{}{}
		urls = append(urls, url)
	}
	return urls
}

// publishDiscoveredTrackers hands the trackers found in these records to
// addTo, and returns how many it found.
//
// Unlike peers, trackers go on completed torrents too: a peer is a dial
// target, and re-dialling one that has everything is wasted, but a tracker is
// how someone else finds what we have finished.
func publishDiscoveredTrackers(nodes []*enode.Node, permit TrackerPermit, addTo func(announce [][]string)) int {
	urls := DiscoveredTrackers(nodes, permit)
	if len(urls) == 0 {
		return 0
	}
	addTo([][]string{urls})
	return len(urls)
}
