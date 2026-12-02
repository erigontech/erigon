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

package snapfetch

import (
	"errors"
	"fmt"
	"sync"

	"github.com/erigontech/erigon/node/app/event"
	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/p2p/enode"
)

// allRefused delivers the reasons once every one of peers has had a manifest refused and none has
// had one accepted.
func allRefused(bus event.EventBus, peers []*enode.Node) (<-chan error, error) {
	var (
		mu       sync.Mutex
		accepted bool
		reasons  error
		open     = map[string]struct{}{}
		out      = make(chan error, 1)
	)
	for _, p := range peers {
		open[p.ID().String()] = struct{}{}
	}
	err := bus.Subscribe(func(flow.PeerManifestReceived) {
		mu.Lock()
		defer mu.Unlock()
		accepted = true
	})
	if err != nil {
		return nil, err
	}
	err = bus.Subscribe(func(e flow.PeerManifestRefused) {
		mu.Lock()
		defer mu.Unlock()
		if _, ok := open[e.PeerID]; !ok {
			return
		}
		delete(open, e.PeerID)
		reasons = errors.Join(reasons, fmt.Errorf("peer %s refused: %s", e.PeerID, e.Reason))
		if len(open) == 0 && !accepted {
			out <- reasons
		}
	})
	return out, err
}
