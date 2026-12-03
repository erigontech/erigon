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

// DiscoveredTrackers returns the announce URLs of the nodes advertising a
// tracker, so the swarm's trackers are learned from the records we already
// have rather than configured.
func DiscoveredTrackers(nodes []*enode.Node) []string {
	seen := make(map[string]struct{}, len(nodes))
	urls := make([]string, 0, len(nodes))
	for _, node := range nodes {
		var port enr.Tracker
		if err := node.Record().Load(&port); err != nil || port == 0 {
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
