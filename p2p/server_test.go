// Copyright 2014 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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
	"crypto/ecdsa"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/mclock"
	"github.com/erigontech/erigon/p2p/discover"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
	"github.com/erigontech/erigon/p2p/nat"
	"github.com/erigontech/erigon/p2p/rlpx"
)

type testTransport struct {
	*rlpxTransport
	rpub     *ecdsa.PublicKey
	closeErr error
}

func newTestTransport(rpub *ecdsa.PublicKey, fd net.Conn, dialDest *ecdsa.PublicKey) transport {
	wrapped := newRLPX(fd, dialDest).(*rlpxTransport)
	wrapped.conn.InitWithSecrets(rlpx.Secrets{
		AES:        make([]byte, 16),
		MAC:        make([]byte, 16),
		EgressMAC:  sha256.New(),
		IngressMAC: sha256.New(),
	})
	return &testTransport{rpub: rpub, rlpxTransport: wrapped}
}

func (c *testTransport) doEncHandshake(prv *ecdsa.PrivateKey) (*ecdsa.PublicKey, error) {
	return c.rpub, nil
}

func (c *testTransport) doProtoHandshake(our *protoHandshake) (*protoHandshake, error) {
	pubkey := crypto.MarshalPubkey(c.rpub)
	return &protoHandshake{Pubkey: pubkey, Name: "test"}, nil
}

func (c *testTransport) close(err error) {
	c.conn.Close()
	c.closeErr = err
}

func startTestServer(t *testing.T, remoteKey *ecdsa.PublicKey, pf func(*Peer), logger log.Logger) *Server {
	config := Config{
		Name:            "test",
		MaxPeers:        10,
		MaxPendingPeers: 10,
		ListenAddr:      "127.0.0.1:0",
		NoDiscovery:     true,
		PrivateKey:      newkey(),
	}
	server := &Server{
		Config:      config,
		newPeerHook: pf,
		newTransport: func(fd net.Conn, dialDest *ecdsa.PublicKey) transport {
			return newTestTransport(remoteKey, fd, dialDest)
		},
	}
	if err := server.TestStart(logger); err != nil {
		t.Fatalf("Could not start server: %v", err)
	}
	return server
}

func (srv *Server) TestStart(logger log.Logger) error {
	return srv.Start(context.Background(), logger)
}

func TestServerListen(t *testing.T) {
	logger := log.New()
	// start the test server
	connected := make(chan *Peer)
	remid := &newkey().PublicKey
	srv := startTestServer(t, remid, func(p *Peer) {
		if p.ID() != enode.PubkeyToIDV4(remid) {
			t.Error("peer func called with wrong node id")
		}
		connected <- p
	}, logger)
	defer close(connected)
	defer srv.Stop()

	// dial the test server
	dialer := net.Dialer{Timeout: 5 * time.Second}
	conn, err := dialer.DialContext(t.Context(), "tcp", srv.ListenAddr)
	if err != nil {
		t.Fatalf("could not dial: %v", err)
	}
	defer conn.Close()

	select {
	case peer := <-connected:
		if peer.LocalAddr().String() != conn.RemoteAddr().String() {
			t.Errorf("peer started with wrong conn: got %v, want %v",
				peer.LocalAddr(), conn.RemoteAddr())
		}
		peers := srv.Peers()
		if !reflect.DeepEqual(peers, []*Peer{peer}) {
			t.Errorf("GoodPeers mismatch: got %v, want %v", peers, []*Peer{peer})
		}
	case <-time.After(1 * time.Second):
		t.Error("server did not accept within one second")
	}
}

func TestServerDial(t *testing.T) {
	logger := log.New()
	// run a one-shot TCP server to handle the connection.
	listener, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx
	if err != nil {
		t.Fatalf("could not setup listener: %v", err)
	}
	defer listener.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		accepted <- conn
	}()

	// start the server
	connected := make(chan *Peer)
	remid := &newkey().PublicKey
	srv := startTestServer(t, remid, func(p *Peer) { connected <- p }, logger)
	defer close(connected)
	defer srv.Stop()

	// tell the server to connect
	tcpAddr := listener.Addr().(*net.TCPAddr)
	node := enode.NewV4(remid, tcpAddr.IP, tcpAddr.Port, 0)
	srv.AddPeer(node)

	select {
	case conn := <-accepted:
		defer conn.Close()

		select {
		case peer := <-connected:
			if peer.ID() != enode.PubkeyToIDV4(remid) {
				t.Errorf("peer has wrong id")
			}
			if peer.Name() != "test" {
				t.Errorf("peer has wrong name")
			}
			if peer.RemoteAddr().String() != conn.LocalAddr().String() {
				t.Errorf("peer started with wrong conn: got %v, want %v",
					peer.RemoteAddr(), conn.LocalAddr())
			}
			peers := srv.Peers()
			if !reflect.DeepEqual(peers, []*Peer{peer}) {
				t.Errorf("GoodPeers mismatch: got %v, want %v", peers, []*Peer{peer})
			}

			// Test AddTrustedPeer/RemoveTrustedPeer and changing Trusted flags
			// Particularly for race conditions on changing the flag state.
			if p := srv.Peers()[0]; p.Info().Network.Trusted {
				t.Errorf("peer is trusted prematurely: %v", p)
			}
			done := make(chan bool)
			go func() {
				srv.AddTrustedPeer(node)
				if p := srv.Peers()[0]; !p.Info().Network.Trusted {
					t.Errorf("peer is not trusted after AddTrustedPeer: %v", p)
				}
				srv.RemoveTrustedPeer(node)
				if p := srv.Peers()[0]; p.Info().Network.Trusted {
					t.Errorf("peer is trusted after RemoveTrustedPeer: %v", p)
				}
				done <- true
			}()
			// Trigger potential race conditions
			peer = srv.Peers()[0]
			_ = peer.Inbound()
			_ = peer.Info()
			<-done
		case <-time.After(1 * time.Second):
			t.Error("server did not launch peer within one second")
		}

	case <-time.After(1 * time.Second):
		t.Error("server did not connect within one second")
	}
}

// This test checks that RemovePeer disconnects the peer if it is connected.
func TestServerRemovePeerDisconnect(t *testing.T) {
	logger := log.New()
	srv1 := &Server{Config: Config{
		PrivateKey:      newkey(),
		MaxPeers:        1,
		MaxPendingPeers: 1,
		NoDiscovery:     true,
	}}
	srv2 := &Server{Config: Config{
		PrivateKey:      newkey(),
		MaxPeers:        1,
		MaxPendingPeers: 1,
		NoDiscovery:     true,
		NoDial:          true,
		ListenAddr:      "127.0.0.1:0",
	}}
	if err := srv1.TestStart(logger); err != nil {
		t.Fatal("cant start srv1")
	}
	defer srv1.Stop()
	if err := srv2.TestStart(logger); err != nil {
		t.Fatal("cant start srv2")
	}
	defer srv2.Stop()

	if !syncAddPeer(srv1, srv2.Self()) {
		t.Fatal("peer not connected")
	}
	srv1.RemovePeer(srv2.Self())
	if srv1.PeerCount() > 0 {
		t.Fatal("removed peer still connected")
	}
}

// This test checks that connections are disconnected just after the encryption handshake
// when the server is at capacity. Trusted connections should still be accepted.
func TestServerAtCap(t *testing.T) {
	logger := log.New()
	trustedNode := newkey()
	trustedID := enode.PubkeyToIDV4(&trustedNode.PublicKey)
	srv := &Server{
		Config: Config{
			PrivateKey:      newkey(),
			MaxPeers:        10,
			MaxPendingPeers: 10,
			NoDial:          true,
			NoDiscovery:     true,
			TrustedNodes:    []*enode.Node{newNode(trustedID, "")},
		},
	}
	if err := srv.TestStart(logger); err != nil {
		t.Fatalf("could not start: %v", err)
	}
	defer srv.Stop()

	newconn := func(id enode.ID) *conn {
		fd, _ := net.Pipe()
		tx := newTestTransport(&trustedNode.PublicKey, fd, nil)
		node := enode.SignNull(new(enr.Record), id)
		return &conn{fd: fd, transport: tx, flags: inboundConn, node: node, cont: make(chan error)}
	}

	// Inject a few connections to fill up the peer set.
	for i := 0; i < srv.Config.MaxPeers; i++ {
		c := newconn(randomID())
		if err := srv.checkpoint(c, srv.checkpointAddPeer); err != nil {
			t.Fatalf("could not add conn %d: %v", i, err)
		}
	}

	// Try inserting a non-trusted connection.
	anotherID := randomID()
	c := newconn(anotherID)
	if err := srv.checkpoint(c, srv.checkpointPostHandshake); err != nil {
		t.Error("unexpected error @ checkpointPostHandshake:", err)
	}
	if err := srv.checkpoint(c, srv.checkpointAddPeer); !errors.Is(err, DiscTooManyPeers) {
		t.Error("wrong error for insert:", err)
	}

	// Try inserting a trusted connection.
	c = newconn(trustedID)
	if err := srv.checkpoint(c, srv.checkpointPostHandshake); err != nil {
		t.Error("unexpected error @ checkpointPostHandshake:", err)
	}
	if err := srv.checkpoint(c, srv.checkpointAddPeer); err != nil {
		t.Error("unexpected error for trusted conn:", err)
	}
	if !c.is(trustedConn) {
		t.Error("Server did not set trusted flag")
	}

	// Remove from trusted set and try again
	srv.RemoveTrustedPeer(newNode(trustedID, ""))
	c = newconn(trustedID)
	if err := srv.checkpoint(c, srv.checkpointPostHandshake); err != nil {
		t.Error("unexpected error @ checkpointPostHandshake:", err)
	}
	if err := srv.checkpoint(c, srv.checkpointAddPeer); !errors.Is(err, DiscTooManyPeers) {
		t.Error("wrong error for insert:", err)
	}

	// Add anotherID to trusted set and try again
	srv.AddTrustedPeer(newNode(anotherID, ""))
	c = newconn(anotherID)
	if err := srv.checkpoint(c, srv.checkpointPostHandshake); err != nil {
		t.Error("unexpected error @ checkpointPostHandshake:", err)
	}
	if err := srv.checkpoint(c, srv.checkpointAddPeer); err != nil {
		t.Error("unexpected error for trusted conn:", err)
	}
	if !c.is(trustedConn) {
		t.Error("Server did not set trusted flag")
	}
}

func TestServerPeerLimits(t *testing.T) {
	logger := log.New()
	srvkey := newkey()
	clientkey := newkey()
	clientnode := enode.NewV4(&clientkey.PublicKey, nil, 0, 0)

	tp := &setupTransport{
		pubkey: &clientkey.PublicKey,
		phs: protoHandshake{
			Pubkey: crypto.MarshalPubkey(&clientkey.PublicKey),
			Caps:   []Cap{discard.cap()},
		},
		lock: sync.Mutex{},
	}

	srv := &Server{
		Config: Config{
			PrivateKey:      srvkey,
			MaxPeers:        0,
			MaxPendingPeers: 50,
			NoDial:          true,
			NoDiscovery:     true,
			Protocols:       []Protocol{discard},
		},
		newTransport: func(fd net.Conn, dialDest *ecdsa.PublicKey) transport { return tp },
	}
	if err := srv.TestStart(logger); err != nil {
		t.Fatalf("couldn't start server: %v", err)
	}
	defer srv.Stop()

	// Check that server is full (MaxPeers=0)
	flags := dynDialedConn
	dialDest := clientnode
	conn, _ := net.Pipe()
	err := srv.SetupConn(conn, flags, dialDest)
	_ = conn.Close()
	if !errors.Is(err, DiscTooManyPeers) {
		t.Fatalf("expected DiscTooManyPeers, but got error: %q", err)
	}

	srv.AddTrustedPeer(clientnode)

	// Check that server allows a trusted peer despite being full.
	conn, _ = net.Pipe()
	err = srv.SetupConn(conn, flags, dialDest)
	_ = conn.Close()
	if err != nil {
		t.Fatalf("failed to bypass MaxPeers with trusted node: %q", err)
	}

	srv.RemoveTrustedPeer(clientnode)

	// Check that server is full again.
	conn, _ = net.Pipe()
	err = srv.SetupConn(conn, flags, dialDest)
	_ = conn.Close()
	if !errors.Is(err, DiscTooManyPeers) {
		t.Fatalf("expected DiscTooManyPeers, but got error: %q", err)
	}
}

func TestServerSetupConn(t *testing.T) {
	logger := log.New()
	var (
		clientkey, srvkey = newkey(), newkey()
		clientpub         = &clientkey.PublicKey
		srvpub            = &srvkey.PublicKey
	)
	tests := []struct {
		dontstart bool
		tt        *setupTransport
		flags     connFlag
		dialDest  *enode.Node

		wantCloseErr error
		wantCalls    string
	}{
		{
			dontstart:    true,
			tt:           &setupTransport{pubkey: clientpub},
			wantCalls:    "close,",
			wantCloseErr: errServerStopped,
		},
		{
			tt:           &setupTransport{pubkey: clientpub, encHandshakeErr: errors.New("read error")},
			flags:        inboundConn,
			wantCalls:    "doEncHandshake,close,",
			wantCloseErr: errors.New("read error"),
		},
		{
			tt:           &setupTransport{pubkey: clientpub, phs: protoHandshake{Pubkey: randomID().Bytes()}},
			dialDest:     enode.NewV4(clientpub, nil, 0, 0),
			flags:        dynDialedConn,
			wantCalls:    "doEncHandshake,doProtoHandshake,close,",
			wantCloseErr: DiscUnexpectedIdentity,
		},
		{
			tt:           &setupTransport{pubkey: clientpub, protoHandshakeErr: errors.New("foo")},
			dialDest:     enode.NewV4(clientpub, nil, 0, 0),
			flags:        dynDialedConn,
			wantCalls:    "doEncHandshake,doProtoHandshake,close,",
			wantCloseErr: errors.New("foo"),
		},
		{
			tt:           &setupTransport{pubkey: srvpub, phs: protoHandshake{Pubkey: crypto.MarshalPubkey(srvpub)}},
			flags:        inboundConn,
			wantCalls:    "doEncHandshake,doProtoHandshake,close,",
			wantCloseErr: DiscSelf,
		},
		{
			tt:           &setupTransport{pubkey: clientpub, phs: protoHandshake{Pubkey: crypto.MarshalPubkey(clientpub)}},
			flags:        inboundConn,
			wantCalls:    "doEncHandshake,doProtoHandshake,close,",
			wantCloseErr: DiscUselessPeer,
		},
	}

	for i, test := range tests {
		t.Run(test.wantCalls, func(t *testing.T) {
			cfg := Config{
				PrivateKey:      srvkey,
				MaxPeers:        10,
				MaxPendingPeers: 10,
				NoDial:          true,
				NoDiscovery:     true,
				Protocols:       []Protocol{discard},
			}
			srv := &Server{
				Config:       cfg,
				newTransport: func(fd net.Conn, dialDest *ecdsa.PublicKey) transport { return test.tt },
			}
			if !test.dontstart {
				if err := srv.TestStart(logger); err != nil {
					t.Fatalf("couldn't start server: %v", err)
				}
				defer srv.Stop()
			}
			p1, _ := net.Pipe()
			_ = srv.SetupConn(p1, test.flags, test.dialDest)
			if !reflect.DeepEqual(test.tt.closeErr, test.wantCloseErr) {
				t.Errorf("test %d: close error mismatch: got %q, want %q", i, test.tt.closeErr, test.wantCloseErr)
			}
			if test.tt.calls != test.wantCalls {
				t.Errorf("test %d: calls mismatch: got %q, want %q", i, test.tt.calls, test.wantCalls)
			}
		})
	}
}

type setupTransport struct {
	pubkey            *ecdsa.PublicKey
	encHandshakeErr   error
	phs               protoHandshake
	protoHandshakeErr error

	calls    string
	closeErr error
	lock     sync.Mutex
}

func (c *setupTransport) doEncHandshake(prv *ecdsa.PrivateKey) (*ecdsa.PublicKey, error) {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.calls += "doEncHandshake,"
	return c.pubkey, c.encHandshakeErr
}

func (c *setupTransport) doProtoHandshake(our *protoHandshake) (*protoHandshake, error) {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.calls += "doProtoHandshake,"
	if c.protoHandshakeErr != nil {
		return nil, c.protoHandshakeErr
	}
	return &c.phs, nil
}

func (c *setupTransport) close(err error) {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.calls += "close,"
	c.closeErr = err
}

// setupConn shouldn't write to/read from the connection.
func (c *setupTransport) WriteMsg(Msg) error {
	return errors.New("WriteMsg called on setupTransport")
}

func (c *setupTransport) ReadMsg() (Msg, error) {
	return Msg{}, errors.New("ReadMsg called on setupTransport")
}

func newkey() *ecdsa.PrivateKey {
	key, err := crypto.GenerateKey()
	if err != nil {
		panic("couldn't generate key: " + err.Error())
	}
	return key
}

func randomID() (id enode.ID) {
	for i := range id {
		id[i] = byte(rand.Intn(255))
	}
	return id
}

// TestServerInboundUsesStaticEnode covers the inbound-stub-enode bug:
// a peer that's been registered as a static peer should keep its full
// ENR record after an inbound connection completes, not be silently
// downgraded to a stub enode containing only pubkey + remote addr.
//
// Without the fix at server.setupConn, the acceptor side of an inbound
// handshake constructs a fresh enode via nodeFromConn, dropping every
// custom ENR entry the dialer originally advertised. With the fix the
// acceptor consults the static-peer table and reuses the registered
// enode, preserving entries needed by downstream consumers (e.g.
// chain.toml.v2 InfoHash, BT torrent port).
func TestServerInboundUsesStaticEnode(t *testing.T) {
	logger := log.New()

	// The remote peer's key. The static-peer enode advertises a custom
	// "ct" (chain-toml v2 stand-in) entry that should survive the
	// inbound handshake.
	remoteKey := newkey()
	remoteCustom := enr.WithEntry("ct", uint64(0xabcdef))

	var rec enr.Record
	rec.Set(enode.Secp256k1(remoteKey.PublicKey))
	rec.Set(enr.IP(net.IP{127, 0, 0, 1}))
	rec.Set(enr.TCP(0))
	rec.Set(remoteCustom)
	rec.SetSeq(1)
	require.NoError(t, enode.SignV4(&rec, remoteKey))
	staticEnode, err := enode.New(enode.ValidSchemes, &rec)
	require.NoError(t, err)

	connected := make(chan *Peer, 1)
	srv := startTestServer(t, &remoteKey.PublicKey, func(p *Peer) {
		connected <- p
	}, logger)
	defer srv.Stop()

	// Register the remote as a static peer with its full enode (custom
	// ENR entry intact). The acceptor's setupConn is expected to look
	// this up by pubkey when the inbound handshake produces no
	// dialDest.
	srv.AddPeer(staticEnode)

	// Drive an inbound connection.
	dialer := net.Dialer{Timeout: 5 * time.Second}
	conn, err := dialer.DialContext(t.Context(), "tcp", srv.ListenAddr)
	require.NoError(t, err)
	defer conn.Close()

	select {
	case peer := <-connected:
		var got uint64
		err := peer.Node().Record().Load(enr.WithEntry("ct", &got))
		if err != nil || got != 0xabcdef {
			t.Fatalf("inbound peer enode lost custom ENR entry: err=%v got=%x", err, got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not accept within two seconds")
	}
}

// This test checks that inbound connections are throttled by IP.
func TestServerInboundThrottle(t *testing.T) {
	logger := log.New()
	const timeout = 5 * time.Second
	newTransportCalled := make(chan struct{})
	srv := &Server{
		Config: Config{
			PrivateKey:      newkey(),
			ListenAddr:      "127.0.0.1:0",
			MaxPeers:        10,
			MaxPendingPeers: 10,
			NoDial:          true,
			NoDiscovery:     true,
			Protocols:       []Protocol{discard},
		},
		newTransport: func(fd net.Conn, dialDest *ecdsa.PublicKey) transport {
			newTransportCalled <- struct{}{}
			return newRLPX(fd, dialDest)
		},
		listenFunc: func(network, laddr string) (net.Listener, error) {
			fakeAddr := &net.TCPAddr{IP: net.IP{95, 33, 21, 2}, Port: 4444}
			return listenFakeAddr(network, laddr, fakeAddr)
		},
	}
	if err := srv.TestStart(logger); err != nil {
		t.Fatal("can't start: ", err)
	}
	defer srv.Stop()

	// Dial the test server.
	dialer := net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(t.Context(), "tcp", srv.ListenAddr)
	if err != nil {
		t.Fatalf("could not dial: %v", err)
	}
	select {
	case <-newTransportCalled:
		// OK
	case <-time.After(timeout):
		t.Error("newTransport not called")
	}
	conn.Close()

	// Dial again. This time the server should close the connection immediately.
	connClosed := make(chan struct{}, 1)
	conn, err = dialer.DialContext(t.Context(), "tcp", srv.ListenAddr)
	if err != nil {
		t.Fatalf("could not dial: %v", err)
	}
	defer conn.Close()
	go func() {
		if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
			t.Errorf("SetDeadline: %v", err)
		}
		buf := make([]byte, 10)
		if n, err := conn.Read(buf); !errors.Is(err, io.EOF) || n != 0 {
			t.Errorf("expected io.EOF and n == 0, got error %q and n == %d", err, n)
		}
		connClosed <- struct{}{}
	}()
	select {
	case <-connClosed:
		// OK
	case <-newTransportCalled:
		t.Error("newTransport called for second attempt")
	case <-time.After(timeout):
		t.Error("connection not closed within timeout")
	}
}

func listenFakeAddr(network, laddr string, remoteAddr net.Addr) (net.Listener, error) {
	l, err := net.Listen(network, laddr) //nolint:noctx
	if err == nil {
		l = &fakeAddrListener{l, remoteAddr}
	}
	return l, err
}

// fakeAddrListener is a listener that creates connections with a mocked remote address.
type fakeAddrListener struct {
	net.Listener
	remoteAddr net.Addr
}

type fakeAddrConn struct {
	net.Conn
	remoteAddr net.Addr
}

func (l *fakeAddrListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &fakeAddrConn{c, l.remoteAddr}, nil
}

func (c *fakeAddrConn) RemoteAddr() net.Addr {
	return c.remoteAddr
}

func syncAddPeer(srv *Server, node *enode.Node) bool {
	var (
		ch      = make(chan *PeerEvent)
		sub     = srv.SubscribeEvents(ch)
		timeout = time.After(2 * time.Second)
	)
	defer sub.Unsubscribe()
	srv.AddPeer(node)
	for {
		select {
		case ev := <-ch:
			if ev.Type == PeerEventTypeAdd && ev.Peer == node.ID() {
				return true
			}
		case <-timeout:
			return false
		}
	}
}

// listenWithUDPTaken listens on a TCP port whose UDP counterpart is in use.
func listenWithUDPTaken(t *testing.T) func(network, addr string) (net.Listener, error) {
	return func(network, addr string) (net.Listener, error) {
		// Windows reserves port ranges per protocol, and a run of ephemeral ports from one
		// protocol can all fall into a range reserved for the other, so alternate which picks.
		var err error
		for i := range 50 {
			var listener net.Listener
			var udp *net.UDPConn
			if listener, udp, err = listenTCPAndUDP(network, i%2 == 0); err == nil {
				t.Cleanup(func() { udp.Close() })
				return listener, nil
			}
		}
		return nil, fmt.Errorf("no port free for both TCP and UDP: %w", err)
	}
}

func listenTCPAndUDP(network string, tcpFirst bool) (net.Listener, *net.UDPConn, error) {
	loopback := net.IPv4(127, 0, 0, 1)
	if tcpFirst {
		listener, err := net.Listen(network, "127.0.0.1:0") //nolint:noctx
		if err != nil {
			return nil, nil, err
		}
		udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: loopback, Port: listener.Addr().(*net.TCPAddr).Port})
		if err != nil {
			listener.Close()
			return nil, nil, err
		}
		return listener, udp, nil
	}
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: loopback})
	if err != nil {
		return nil, nil, err
	}
	listener, err := net.Listen(network, net.JoinHostPort("127.0.0.1", strconv.Itoa(udp.LocalAddr().(*net.UDPAddr).Port))) //nolint:noctx
	if err != nil {
		udp.Close()
		return nil, nil, err
	}
	return listener, udp, nil
}

func TestServerAnyPortWithUDPTaken(t *testing.T) {
	srv := &Server{
		Config: Config{
			PrivateKey:      newkey(),
			MaxPeers:        1,
			MaxPendingPeers: 1,
			NoDial:          true,
			DiscoveryV5:     true,
			ListenAddr:      "127.0.0.1:0",
			TmpDir:          t.TempDir(),
		},
		listenFunc: listenWithUDPTaken(t),
	}
	t.Cleanup(srv.Stop)
	require.NoError(t, srv.TestStart(log.New()))
	self := srv.Self()
	require.Equal(t, srv.listener.Addr().(*net.TCPAddr).Port, self.TCP())
	require.NotZero(t, self.UDP())
	require.NotEqual(t, self.TCP(), self.UDP())
}

func TestServerStartFailureReleasesListeners(t *testing.T) {
	for _, v5 := range []bool{false, true} {
		incomplete := []*enode.Node{newNode(randomID(), "")}
		srv := &Server{Config: Config{
			PrivateKey:       newkey(),
			MaxPeers:         1,
			MaxPendingPeers:  1,
			NoDial:           true,
			DiscoveryV4:      !v5,
			DiscoveryV5:      v5,
			BootstrapNodes:   incomplete,
			BootstrapNodesV5: incomplete,
			ListenAddr:       "127.0.0.1:0",
			TmpDir:           t.TempDir(),
		}}
		require.ErrorContains(t, srv.TestStart(log.New()), "bad bootstrap node")
		require.Error(t, srv.quitCtx.Err())

		// Unlike Accept, SetDeadline does not block on a listener left open.
		require.ErrorIs(t, srv.listener.(*net.TCPListener).SetDeadline(time.Now()), net.ErrClosed)
		conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: srv.localnode.Node().UDP()})
		require.NoError(t, err, "the discovery socket is still open")
		conn.Close()
	}
}

// slowNAT answers ExternalIP late.
type slowNAT struct {
	nat.ExtIP
	answered atomic.Bool
}

func (n *slowNAT) ExternalIP() (net.IP, error) {
	time.Sleep(200 * time.Millisecond)
	n.answered.Store(true)
	return nil, errors.New("no external IP")
}

func TestServerStartFailureWaitsForNAT(t *testing.T) {
	slow := new(slowNAT)
	srv := &Server{Config: Config{
		PrivateKey:       newkey(),
		MaxPeers:         1,
		MaxPendingPeers:  1,
		NoDial:           true,
		DiscoveryV5:      true,
		BootstrapNodesV5: []*enode.Node{newNode(randomID(), "")},
		ListenAddr:       "127.0.0.1:0",
		NAT:              slow,
		TmpDir:           t.TempDir(),
	}}
	require.ErrorContains(t, srv.TestStart(log.New()), "bad bootstrap node")
	require.True(t, slow.answered.Load(), "Start returned before its NAT goroutine")
}

func TestServerFollowsNATExternalIP(t *testing.T) {
	first, second := net.IP{33, 44, 55, 66}, net.IP{33, 44, 55, 67}
	srv := &Server{Config: Config{
		PrivateKey:      newkey(),
		MaxPeers:        1,
		MaxPendingPeers: 1,
		NoDial:          true,
		NoDiscovery:     true,
		ListenAddr:      "127.0.0.1:0",
		NAT:             &fakeNAT{results: []fakeResult{{ip: first}, {ip: second}}},
		TmpDir:          t.TempDir(),
	}, natRefresh: 10 * time.Millisecond}
	require.NoError(t, srv.TestStart(log.New()))
	defer srv.Stop()
	require.Eventually(t, func() bool { return srv.Self().IP().Equal(second) }, 10*time.Second, 5*time.Millisecond)
}

type blockingNAT struct {
	fakeNAT
	first, later net.IP
	asked        chan struct{}
	release      chan struct{}
	calls        int
}

func (n *blockingNAT) ExternalIP() (net.IP, error) {
	if n.calls++; n.calls == 1 {
		return n.first, nil
	}
	if n.calls == 2 {
		close(n.asked)
	}
	<-n.release
	return n.later, nil
}

func startServerWithBlockedNATRefresh(t *testing.T, first net.IP) (*Server, *blockingNAT) {
	t.Helper()
	n := &blockingNAT{first: first, later: net.IP{33, 44, 55, 67}, asked: make(chan struct{}), release: make(chan struct{})}
	srv := &Server{Config: Config{
		PrivateKey:      newkey(),
		MaxPeers:        1,
		MaxPendingPeers: 1,
		NoDial:          true,
		NoDiscovery:     true,
		ListenAddr:      "127.0.0.1:0",
		NAT:             n,
		TmpDir:          t.TempDir(),
	}, natRefresh: 10 * time.Millisecond}
	require.NoError(t, srv.TestStart(log.New()))
	<-n.asked
	return srv, n
}

func TestServerIgnoresPrivateNATExternalIP(t *testing.T) {
	srv, n := startServerWithBlockedNATRefresh(t, net.ParseIP("192.168.1.1"))
	require.Equal(t, "127.0.0.1", srv.localnode.Node().IP().String())
	close(n.release)
	srv.Stop()
}

func TestServerDropsNATAnswerAfterStop(t *testing.T) {
	first := net.IP{33, 44, 55, 66}
	srv, n := startServerWithBlockedNATRefresh(t, first)
	go func() {
		<-srv.quit
		close(n.release)
	}()
	srv.Stop()
	require.True(t, srv.localnode.Node().IP().Equal(first), "an answer after Stop must not change the node record")
}

type remappingNAT struct {
	nat.ExtIP
	release chan struct{}
}

func (n remappingNAT) AddMapping(protocol string, _, _ int, _ string, _ time.Duration) (uint16, error) {
	<-n.release
	if protocol == "tcp" {
		return 4001, nil
	}
	return 4002, nil
}
func (remappingNAT) SupportsMapping() bool { return true }

func startRemappedServer(t *testing.T, n remappingNAT) *Server {
	t.Helper()
	srv := &Server{Config: Config{
		PrivateKey:      newkey(),
		MaxPeers:        1,
		MaxPendingPeers: 1,
		NoDial:          true,
		DiscoveryV4:     true,
		ListenAddr:      "0.0.0.0:0",
		NAT:             n,
		TmpDir:          t.TempDir(),
	}}
	require.NoError(t, srv.TestStart(log.New()))
	t.Cleanup(srv.Stop)
	return srv
}

func TestServerAdvertisesMappedPorts(t *testing.T) {
	n := remappingNAT{ExtIP: nat.ExtIP{33, 44, 55, 66}, release: make(chan struct{})}
	close(n.release)
	srv := startRemappedServer(t, n)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		self := srv.Self()
		assert.Equal(c, 4001, self.TCP())
		assert.Equal(c, 4002, self.UDP())
		assert.Equal(c, self.URLv4(), *srv.localnodeAddrCache.Load())
	}, 10*time.Second, 5*time.Millisecond)

	var tcp6 enr.TCP6
	require.NoError(t, srv.Self().Load(&tcp6))
	require.EqualValues(t, srv.listener.Addr().(*net.TCPAddr).Port, tcp6, "a mapping does not change the IPv6 port")
}

func TestServerDropsMappedPortsAfterStop(t *testing.T) {
	n := remappingNAT{ExtIP: nat.ExtIP{33, 44, 55, 66}, release: make(chan struct{})}
	srv := startRemappedServer(t, n)
	tcp, udp := srv.Self().TCP(), srv.Self().UDP()
	go func() {
		<-srv.quit
		close(n.release)
	}()
	srv.Stop()
	require.Equal(t, tcp, srv.Self().TCP(), "an answer after Stop must not change the node record")
	require.Equal(t, udp, srv.Self().UDP(), "an answer after Stop must not change the node record")
}

func TestServerWithoutProtocolsKeepsRunningAfterStatsLog(t *testing.T) {
	srv := &Server{
		Config: Config{
			PrivateKey:      newkey(),
			MaxPeers:        1,
			MaxPendingPeers: 1,
			NoDiscovery:     true,
			NoDial:          true,
			ListenAddr:      "127.0.0.1:0",
			TmpDir:          t.TempDir(),
		},
		statsLogInterval: time.Millisecond,
	}
	require.NoError(t, srv.TestStart(log.New()))
	t.Cleanup(srv.Stop)
	time.Sleep(50 * time.Millisecond)

	count := make(chan int, 1)
	go func() { count <- srv.PeerCount() }()
	select {
	case n := <-count:
		require.Zero(t, n)
	case <-time.After(5 * time.Second):
		t.Fatal("the server loop stopped")
	}
}

// DNS discovery sets DialCandidates on the protocols; nodes found through
// the DHT must still be dialed.
func TestServerDialsDHTNodesWithProtocolDialCandidates(t *testing.T) {
	for _, v5 := range []bool{false, true} {
		t.Run(fmt.Sprintf("v5=%v", v5), func(t *testing.T) {
			logger := log.New()

			l, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx
			require.NoError(t, err)
			target := l.(*net.TCPListener)
			t.Cleanup(func() { target.Close() })

			db, err := enode.OpenDBEx(context.Background(), "", t.TempDir(), logger)
			require.NoError(t, err)
			t.Cleanup(db.Close)
			key := newkey()
			ln := enode.NewLocalNode(db, key)
			ln.SetStaticIP(net.IPv4(127, 0, 0, 1))
			ln.Set(enr.TCP(target.Addr().(*net.TCPAddr).Port))
			ln.Set(enr.WithEntry("test", uint(1)))
			udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
			require.NoError(t, err)
			ln.SetFallbackUDP(udp.LocalAddr().(*net.UDPAddr).Port)
			discCfg := discover.Config{PrivateKey: key, Log: logger}
			if v5 {
				disc, err := discover.ListenV5(t.Context(), udp, ln, discCfg)
				require.NoError(t, err)
				t.Cleanup(disc.Close)
			} else {
				disc, err := discover.ListenV4(udp, ln, discCfg)
				require.NoError(t, err)
				t.Cleanup(disc.Close)
			}

			srv := &Server{Config: Config{
				PrivateKey:       newkey(),
				MaxPeers:         10,
				MaxPendingPeers:  10,
				DiscoveryV4:      !v5,
				DiscoveryV5:      v5,
				BootstrapNodes:   []*enode.Node{ln.Node()},
				BootstrapNodesV5: []*enode.Node{ln.Node()},
				ListenAddr:       "127.0.0.1:0",
				TmpDir:           t.TempDir(),
				Protocols:        []Protocol{{Name: "test", DialCandidates: enode.IterNodes(nil)}},
			}}
			require.NoError(t, srv.TestStart(logger))
			t.Cleanup(srv.Stop)

			require.NoError(t, target.SetDeadline(time.Now().Add(10*time.Second)))
			conn, err := target.Accept()
			require.NoError(t, err, "the DHT node was not dialed")
			conn.Close()
		})
	}
}

func TestServerHasProtocolEntry(t *testing.T) {
	srv := &Server{Config: Config{Protocols: []Protocol{{Name: "test"}}}}
	nodeWith := func(e enr.Entry) *enode.Node {
		var r enr.Record
		r.Set(e)
		require.NoError(t, enode.SignV4(&r, newkey()))
		n, err := enode.New(enode.ValidSchemes, &r)
		require.NoError(t, err)
		return n
	}
	require.True(t, srv.hasProtocolEntry(nodeWith(enr.WithEntry("test", uint(1)))))
	require.False(t, srv.hasProtocolEntry(nodeWith(enr.WithEntry("eth2", uint(1)))))
}

// When a node is listed more than once in StaticNodes, dials and inbound connections use the first entry.
func TestServerDuplicateStaticNodes(t *testing.T) {
	t.Parallel()

	key := &newkey().PublicKey
	first := enode.NewV4(key, net.IP{127, 0, 0, 1}, 30303, 30303)
	second := enode.NewV4(key, net.IP{127, 0, 0, 2}, 30303, 30303)
	clock := new(mclock.Simulated)
	dialer := newDialTestDialer()
	srv := &Server{Config: Config{
		PrivateKey:      newkey(),
		MaxPeers:        10,
		MaxPendingPeers: 10,
		NoDiscovery:     true,
		Protocols:       []Protocol{discard},
		StaticNodes:     []*enode.Node{first, second},
		Dialer:          dialer,
		TmpDir:          t.TempDir(),
		clock:           clock,
	}}
	require.NoError(t, srv.Start(t.Context(), log.New()))
	defer srv.Stop()

	require.Equal(t, first, srv.dialsched.lookupStatic(first.ID()))
	require.NoError(t, dialer.waitForDials([]*enode.Node{first}))
	require.NoError(t, dialer.completeDials([]enode.ID{first.ID()}, errors.New("dial failed")))
	clock.WaitForTimers(1)
	clock.Run(dialHistoryExpiration + time.Second)
	require.NoError(t, dialer.waitForDials([]*enode.Node{first}))
}

func TestServerDNSOnlyDiscoveryWithoutUDP(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx
	require.NoError(t, err)
	target := l.(*net.TCPListener)
	t.Cleanup(func() { target.Close() })
	candidate := enode.NewV4(&newkey().PublicKey, net.IPv4(127, 0, 0, 1), target.Addr().(*net.TCPAddr).Port, 0)

	srv := &Server{Config: Config{
		PrivateKey:      newkey(),
		MaxPeers:        10,
		MaxPendingPeers: 10,
		ListenAddr:      "127.0.0.1:0",
		TmpDir:          t.TempDir(),
		Protocols:       []Protocol{{Name: "test", DialCandidates: enode.IterNodes([]*enode.Node{candidate})}},
	}}
	require.NoError(t, srv.TestStart(log.New()))
	t.Cleanup(srv.Stop)
	require.Zero(t, srv.localnode.Node().UDP(), "DNS-only discovery opened a UDP socket")

	require.NoError(t, target.SetDeadline(time.Now().Add(10*time.Second)))
	conn, err := target.Accept()
	require.NoError(t, err, "the protocol dial candidate was not dialed")
	conn.Close()
}
