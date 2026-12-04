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

package p2p

import (
	"bytes"
	"crypto/ecdsa"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/p2p/enode"
)

// heldTransport keeps a connection open until the server closes it.
type heldTransport struct {
	pubkey *ecdsa.PublicKey
	phs    protoHandshake
	closed chan struct{}
	once   sync.Once
}

func (h *heldTransport) doEncHandshake(*ecdsa.PrivateKey) (*ecdsa.PublicKey, error) {
	return h.pubkey, nil
}

func (h *heldTransport) doProtoHandshake(*protoHandshake) (*protoHandshake, error) {
	return &h.phs, nil
}
func (h *heldTransport) close(error)        { h.once.Do(func() { close(h.closed) }) }
func (h *heldTransport) WriteMsg(Msg) error { return nil }
func (h *heldTransport) ReadMsg() (Msg, error) {
	<-h.closed
	return Msg{}, errors.New("transport closed")
}

func (h *heldTransport) isClosed() bool {
	select {
	case <-h.closed:
		return true
	default:
		return false
	}
}

// keysOrdered returns two keys whose node IDs sort lower first.
func keysOrdered() (lower, higher *ecdsa.PrivateKey) {
	a, b := newkey(), newkey()
	ida, idb := enode.PubkeyToIDV4(&a.PublicKey), enode.PubkeyToIDV4(&b.PublicKey)
	if bytes.Compare(ida[:], idb[:]) < 0 {
		return a, b
	}
	return b, a
}

// dupTestServer starts a server whose every connection to remote is held open.
func dupTestServer(t *testing.T, local, remote *ecdsa.PrivateKey) (*Server, func() []*heldTransport) {
	var (
		mu         sync.Mutex
		transports []*heldTransport
	)
	config := Config{
		PrivateKey:      local,
		MaxPeers:        10,
		MaxPendingPeers: 10,
		NoDial:          true,
		NoDiscovery:     true,
		Protocols:       []Protocol{discard},
	}
	srv := &Server{
		Config: config,
		newTransport: func(net.Conn, *ecdsa.PublicKey) transport {
			h := &heldTransport{
				pubkey: &remote.PublicKey,
				phs:    protoHandshake{Pubkey: crypto.MarshalPubkey(&remote.PublicKey), Caps: []Cap{discard.cap()}},
				closed: make(chan struct{}),
			}
			mu.Lock()
			transports = append(transports, h)
			mu.Unlock()
			return h
		},
	}
	require.NoError(t, srv.TestStart(log.New()))
	t.Cleanup(srv.Stop)
	return srv, func() []*heldTransport {
		mu.Lock()
		defer mu.Unlock()
		return append([]*heldTransport(nil), transports...)
	}
}

func setupHeldConn(t *testing.T, srv *Server, flags connFlag, dest *enode.Node) error {
	fd, other := net.Pipe()
	t.Cleanup(func() { fd.Close(); other.Close() })
	return srv.SetupConn(fd, flags, dest)
}

// When two nodes dial each other at once, each side must keep the same
// connection — the one the lower node ID dialled — or each closes the one the
// other kept and the pair ends with none.
func TestServerKeepsTheConnectionTheLowerIDDialled(t *testing.T) {
	remote, local := keysOrdered()
	srv, transports := dupTestServer(t, local, remote)
	remoteNode := enode.NewV4(&remote.PublicKey, net.IP{127, 0, 0, 1}, 30303, 30303)

	require.NoError(t, setupHeldConn(t, srv, dynDialedConn, remoteNode))
	require.NoError(t, setupHeldConn(t, srv, inboundConn, nil))

	require.Eventually(t, func() bool {
		ps := srv.Peers()
		return len(ps) == 1 && ps[0].Inbound()
	}, 2*time.Second, 10*time.Millisecond, "the inbound connection, dialled by the lower ID, is the peer")
	ts := transports()
	require.Len(t, ts, 2)
	require.True(t, ts[0].isClosed(), "the connection this node dialled was closed")
	require.False(t, ts[1].isClosed(), "the connection the lower ID dialled stays open")
}

func TestServerRefusesADuplicateTheHigherIDDialled(t *testing.T) {
	local, remote := keysOrdered()
	srv, transports := dupTestServer(t, local, remote)
	remoteNode := enode.NewV4(&remote.PublicKey, net.IP{127, 0, 0, 1}, 30303, 30303)

	require.NoError(t, setupHeldConn(t, srv, dynDialedConn, remoteNode))
	require.ErrorIs(t, setupHeldConn(t, srv, inboundConn, nil), DiscAlreadyConnected)

	ps := srv.Peers()
	require.Len(t, ps, 1)
	require.False(t, ps[0].Inbound())
	require.False(t, transports()[0].isClosed())
}
