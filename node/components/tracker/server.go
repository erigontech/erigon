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

package tracker

import (
	"context"
	"errors"
	"fmt"
	"net"

	trackerServer "github.com/anacrolix/torrent/tracker/server"
	"github.com/anacrolix/torrent/tracker/udp"
	udpserver "github.com/anacrolix/torrent/tracker/udp/server"
)

// Serve answers UDP tracker requests on pc until the context is done or the
// socket closes.
//
// Peers reach this with the node's IP from its ENR and the port in the "tr"
// entry, so a swarm's trackers are the nodes in it and need no configuration.
func Serve(ctx context.Context, pc net.PacketConn, registry *Registry, conns *Connections) error {
	if registry == nil || conns == nil {
		return fmt.Errorf("tracker: serve needs a registry and a connection tracker")
	}
	server := &udpserver.Server{
		ConnTracker: conns,
		SendResponse: func(_ context.Context, data []byte, addr net.Addr) (int, error) {
			return pc.WriteTo(data, addr)
		},
		Announce: &trackerServer.AnnounceHandler{AnnounceTracker: registry},
	}
	family := udp.AddrFamily(udp.AddrFamilyIpv4)
	if addr, ok := pc.LocalAddr().(*net.UDPAddr); ok && addr.IP.To4() == nil {
		family = udp.AddrFamily(udp.AddrFamilyIpv6)
	}
	err := udpserver.RunSimple(ctx, server, pc, family)
	// A closed socket is how shutdown arrives, not a failure.
	if errors.Is(err, net.ErrClosed) || errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
