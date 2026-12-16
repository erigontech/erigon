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
	pubkey      *ecdsa.PublicKey
	phs         protoHandshake
	beforeProto func()
	closed      chan struct{}
	once        sync.Once
}

func (h *heldTransport) doEncHandshake(*ecdsa.PrivateKey) (*ecdsa.PublicKey, error) {
	return h.pubkey, nil
}

func (h *heldTransport) doProtoHandshake(*protoHandshake) (*protoHandshake, error) {
	if h.beforeProto != nil {
		h.beforeProto()
	}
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

// dupTestServer starts a server whose every connection is held open. Each
// connection takes the key and capabilities of the next connect call.
func dupTestServer(t *testing.T, local *ecdsa.PrivateKey, mod func(*Config)) (*Server, *heldConns) {
	h := &heldConns{}
	config := Config{
		PrivateKey:      local,
		MaxPeers:        10,
		MaxPendingPeers: 10,
		NoDial:          true,
		NoDiscovery:     true,
		Protocols:       []Protocol{discard},
	}
	if mod != nil {
		mod(&config)
	}
	srv := &Server{
		Config: config,
		newTransport: func(net.Conn, *ecdsa.PublicKey) transport {
			h.mu.Lock()
			defer h.mu.Unlock()
			tr := &heldTransport{
				pubkey:      &h.key.PublicKey,
				phs:         protoHandshake{Pubkey: crypto.MarshalPubkey(&h.key.PublicKey), Caps: h.caps},
				beforeProto: h.beforeProto,
				closed:      make(chan struct{}),
			}
			h.transports = append(h.transports, tr)
			return tr
		},
	}
	require.NoError(t, srv.TestStart(log.New()))
	t.Cleanup(srv.Stop)
	h.srv = srv
	return srv, h
}

type heldConns struct {
	srv         *Server
	mu          sync.Mutex
	key         *ecdsa.PrivateKey
	caps        []Cap
	beforeProto func() // runs between the encryption and the protocol handshake
	transports  []*heldTransport
}

// connect sets up a connection to key. Outbound connections dial its node.
func (h *heldConns) connect(t *testing.T, flags connFlag, key *ecdsa.PrivateKey, caps []Cap) error {
	h.mu.Lock()
	h.key, h.caps = key, caps
	h.mu.Unlock()
	var dest *enode.Node
	if flags&inboundConn == 0 {
		dest = enode.NewV4(&key.PublicKey, net.IP{127, 0, 0, 1}, 30303, 30303)
	}
	fd, other := net.Pipe()
	t.Cleanup(func() { fd.Close(); other.Close() })
	return h.srv.SetupConn(fd, flags, dest)
}

func (h *heldConns) get() []*heldTransport {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*heldTransport(nil), h.transports...)
}

// When two nodes dial each other at once, each side must keep the same
// connection — the one the lower node ID dialled — or each closes the one the
// other kept and the pair ends with none.
func TestServerKeepsTheConnectionTheLowerIDDialled(t *testing.T) {
	remote, local := keysOrdered()
	srv, conns := dupTestServer(t, local, nil)

	require.NoError(t, conns.connect(t, dynDialedConn, remote, []Cap{discard.cap()}))
	require.NoError(t, conns.connect(t, inboundConn, remote, []Cap{discard.cap()}))

	ps := srv.Peers()
	require.Len(t, ps, 1)
	require.True(t, ps[0].Inbound(), "the inbound connection, dialled by the lower ID, is the peer")
	ts := conns.get()
	require.Len(t, ts, 2)
	require.True(t, ts[0].isClosed(), "the connection this node dialled was closed")
	require.False(t, ts[1].isClosed(), "the connection the lower ID dialled stays open")
}

// Subscribers track peers by node ID, so the replacement must not start before
// the Drop event of the peer it replaces is published.
func TestServerPublishesTheDropBeforeTheReplacementStarts(t *testing.T) {
	remote, local := keysOrdered()
	srv, conns := dupTestServer(t, local, nil)
	replacementStarted := make(chan struct{})
	srv.newPeerHook = func(p *Peer) {
		if p.Inbound() {
			close(replacementStarted)
		}
	}
	events, _ := subscribe(t, srv)
	errc := startReplacement(t, srv, conns, remote, events)

	select {
	case <-replacementStarted:
		t.Fatal("the replacement started before the Drop of the peer it replaces was published")
	case <-time.After(200 * time.Millisecond):
	}
	require.Equal(t, PeerEventTypeDrop, recvEvent(t, events).Type)
	require.Equal(t, PeerEventTypeAdd, recvEvent(t, events).Type)
	require.NoError(t, <-errc)
}

func TestServerStopsWithReplacementWaitingForDropEvent(t *testing.T) {
	remote, local := keysOrdered()
	srv, conns := dupTestServer(t, local, nil)
	events, _ := subscribe(t, srv) // never read after the Add: the Drop stays unpublished
	errc := startReplacement(t, srv, conns, remote, events)

	stopped := make(chan struct{})
	go func() { srv.Stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop waits for the Drop event of the superseded peer")
	}
	require.ErrorIs(t, <-errc, errServerStopped)
}

// The final admission check of a replacement uses the trust the node has when
// the peer it replaces is gone, not the trust at its handshake.
func TestServerRechecksTrustWhenTheReplacementIsAdded(t *testing.T) {
	remote, local := keysOrdered()
	remoteNode := enode.NewV4(&remote.PublicKey, net.IP{127, 0, 0, 1}, 30303, 30303)
	srv, conns := dupTestServer(t, local, func(c *Config) {
		c.MaxPeers, c.NoDial, c.DialRatio = 2, false, 2 // one inbound slot
		c.TrustedNodes = []*enode.Node{remoteNode}
	})
	events, _ := subscribe(t, srv)
	require.NoError(t, conns.connect(t, dynDialedConn, remote, []Cap{discard.cap()}))
	require.NoError(t, conns.connect(t, inboundConn, newkey(), []Cap{discard.cap()}))
	require.Equal(t, PeerEventTypeAdd, recvEvent(t, events).Type)
	require.Equal(t, PeerEventTypeAdd, recvEvent(t, events).Type)

	errc := make(chan error, 1)
	go func() { errc <- conns.connect(t, inboundConn, remote, []Cap{discard.cap()}) }()
	require.Eventually(t, func() bool { return conns.get()[0].isClosed() }, 2*time.Second, 10*time.Millisecond)
	srv.RemoveTrustedPeer(remoteNode)
	require.Equal(t, PeerEventTypeDrop, recvEvent(t, events).Type)
	require.ErrorIs(t, <-errc, DiscTooManyPeers)
}

// subscribe returns an unbuffered event channel, so an event stays unpublished
// until it is read, and drain, which starts reading every later event.
func subscribe(t *testing.T, srv *Server) (events chan *PeerEvent, drain func()) {
	events = make(chan *PeerEvent)
	sub := srv.SubscribeEvents(events)
	t.Cleanup(sub.Unsubscribe)
	return events, func() {
		go func() {
			for {
				select {
				case <-events:
				case <-sub.Err():
					return
				}
			}
		}()
	}
}

// startReplacement adds an outbound peer to remote, then connects inbound from
// remote, and returns once the outbound peer has left the peer set. The inbound
// connection's result goes to the returned channel.
func startReplacement(t *testing.T, srv *Server, conns *heldConns, remote *ecdsa.PrivateKey, events <-chan *PeerEvent) <-chan error {
	t.Helper()
	errc := make(chan error, 1)
	go func() { errc <- conns.connect(t, dynDialedConn, remote, []Cap{discard.cap()}) }()
	require.Equal(t, PeerEventTypeAdd, recvEvent(t, events).Type)
	require.NoError(t, <-errc)
	go func() { errc <- conns.connect(t, inboundConn, remote, []Cap{discard.cap()}) }()
	require.Eventually(t, func() bool {
		for _, p := range srv.Peers() {
			if !p.Inbound() {
				return false
			}
		}
		return true
	}, 2*time.Second, 10*time.Millisecond, "the superseded peer is removed")
	return errc
}

func recvEvent(t *testing.T, events <-chan *PeerEvent) *PeerEvent {
	t.Helper()
	select {
	case ev := <-events:
		return ev
	case <-time.After(5 * time.Second):
		t.Fatal("no peer event")
		return nil
	}
}

func TestServerRefusesADuplicateTheHigherIDDialled(t *testing.T) {
	local, remote := keysOrdered()
	srv, conns := dupTestServer(t, local, nil)

	require.NoError(t, conns.connect(t, dynDialedConn, remote, []Cap{discard.cap()}))
	require.ErrorIs(t, conns.connect(t, inboundConn, remote, []Cap{discard.cap()}), DiscAlreadyConnected)

	ps := srv.Peers()
	require.Len(t, ps, 1)
	require.False(t, ps[0].Inbound())
	require.False(t, conns.get()[0].isClosed())
}

// A preferred duplicate the server would not admit must not evict the peer it
// duplicates, or the pair ends with no connection.
func TestServerKeepsThePeerWhenThePreferredDuplicateIsRefused(t *testing.T) {
	tests := []struct {
		name    string
		mod     func(*Config)
		prepare func(t *testing.T, conns *heldConns)
		caps    []Cap
		wantErr error
	}{
		{name: "no matching capabilities", wantErr: DiscAlreadyConnected},
		{
			name: "inbound quota full",
			mod:  func(c *Config) { c.MaxPeers, c.NoDial, c.DialRatio = 2, false, 2 },
			prepare: func(t *testing.T, conns *heldConns) {
				require.NoError(t, conns.connect(t, inboundConn, newkey(), []Cap{discard.cap()}))
			},
			caps:    []Cap{discard.cap()},
			wantErr: DiscTooManyPeers,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			remote, local := keysOrdered()
			srv, conns := dupTestServer(t, local, tt.mod)
			require.NoError(t, conns.connect(t, dynDialedConn, remote, []Cap{discard.cap()}))
			if tt.prepare != nil {
				tt.prepare(t, conns)
			}
			require.ErrorIs(t, conns.connect(t, inboundConn, remote, tt.caps), tt.wantErr)

			require.False(t, conns.get()[0].isClosed(), "the working peer stays connected")
			kept := false
			for _, p := range srv.Peers() {
				if p.ID() == enode.PubkeyToIDV4(&remote.PublicKey) {
					kept = !p.Inbound()
				}
			}
			require.True(t, kept, "the outbound peer stays")
		})
	}
}

func TestServerReplacementKeepsItsPeerSlotWhileWaitingForDrop(t *testing.T) {
	remote, local := keysOrdered()
	srv, conns := dupTestServer(t, local, func(c *Config) { c.MaxPeers = 1 })
	events, drain := subscribe(t, srv)
	errc := startReplacement(t, srv, conns, remote, events)

	otherErr := conns.connect(t, dynDialedConn, newkey(), []Cap{discard.cap()})
	require.ErrorIs(t, otherErr, DiscTooManyPeers, "the waiting replacement holds the only peer slot")
	drain()
	require.NoError(t, <-errc)
}

// While a replacement waits for the Drop event of the peer it replaces, another
// connection to the same node must not take the node's place.
func TestServerRefusesAThirdConnectionWhileTheReplacementWaits(t *testing.T) {
	remote, local := keysOrdered()
	srv, conns := dupTestServer(t, local, nil)
	events, drain := subscribe(t, srv)
	errc := startReplacement(t, srv, conns, remote, events)

	require.ErrorIs(t, conns.connect(t, dynDialedConn, remote, []Cap{discard.cap()}), DiscAlreadyConnected)
	drain()
	require.NoError(t, <-errc, "the replacement the lower ID dialled is the peer")
}

// The peer to replace may still be publishing its Add event, so asking it to
// disconnect must not block the server loop.
func TestServerReplacesAPeerWhoseAddIsUnpublished(t *testing.T) {
	remote, local := keysOrdered()
	srv, conns := dupTestServer(t, local, nil)
	_, drain := subscribe(t, srv) // unread until drain: the Add stays unpublished

	require.NoError(t, conns.connect(t, dynDialedConn, remote, []Cap{discard.cap()}))
	errc := make(chan error, 1)
	go func() { errc <- conns.connect(t, inboundConn, remote, []Cap{discard.cap()}) }()

	loopFree := make(chan struct{})
	go func() {
		for range 20 {
			srv.Peers()
			time.Sleep(10 * time.Millisecond)
		}
		close(loopFree)
	}()
	select {
	case <-loopFree:
	case <-time.After(5 * time.Second):
		t.Fatal("the server loop is blocked while it disconnects the peer to replace")
	}
	drain()
	require.NoError(t, <-errc)
}

// Local lower ID: this node's dial replaces the inbound peer, and the inbound
// slot is given back.
func TestServerOutboundReplacesInboundAndFreesTheSlot(t *testing.T) {
	local, remote := keysOrdered()
	srv, conns := dupTestServer(t, local, func(c *Config) { c.MaxPeers, c.NoDial, c.DialRatio = 2, false, 2 }) // one inbound slot
	require.NoError(t, conns.connect(t, inboundConn, remote, []Cap{discard.cap()}))
	require.NoError(t, conns.connect(t, dynDialedConn, remote, []Cap{discard.cap()}))
	ps := srv.Peers()
	require.Len(t, ps, 1)
	require.False(t, ps[0].Inbound())
	require.True(t, conns.get()[0].isClosed())
	require.NoError(t, conns.connect(t, inboundConn, newkey(), []Cap{discard.cap()}), "the inbound slot is free again")
}

// Trust removed after the encryption handshake must count before the peer to
// replace is disconnected, or the duplicate is refused only after that and the
// pair has no connection.
func TestServerRechecksTrustBeforeDisconnectingThePeerToReplace(t *testing.T) {
	remote, local := keysOrdered()
	remoteNode := enode.NewV4(&remote.PublicKey, net.IP{127, 0, 0, 1}, 30303, 30303)
	srv, conns := dupTestServer(t, local, func(c *Config) {
		c.MaxPeers, c.NoDial, c.DialRatio = 2, false, 2 // one inbound slot
		c.TrustedNodes = []*enode.Node{remoteNode}
	})
	require.NoError(t, conns.connect(t, dynDialedConn, remote, []Cap{discard.cap()}))
	require.NoError(t, conns.connect(t, inboundConn, newkey(), []Cap{discard.cap()}))

	conns.mu.Lock()
	conns.beforeProto = func() { srv.RemoveTrustedPeer(remoteNode) }
	conns.mu.Unlock()
	require.ErrorIs(t, conns.connect(t, inboundConn, remote, []Cap{discard.cap()}), DiscTooManyPeers)
	require.False(t, conns.get()[0].isClosed(), "the outbound peer stays")
}
