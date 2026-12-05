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

package swarmauth

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"sync"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

const (
	// alpn keeps an authorized swarm off the path of anything else sharing
	// this UDP port, including a future unauthorized one.
	alpn = "erigon-swarm/1"

	// exporterLabel is not registered with IANA, so it carries the prefix
	// RFC 5705 reserves for labels that are not.
	exporterLabel = "EXPERIMENTAL erigon swarm channel binding"

	exporterLen      = 32
	handshakeTimeout = 15 * time.Second

	// maxFrameLen bounds a hello before any of it is parsed. A bundle grows
	// with the chain it carries and with post-quantum signatures, so the
	// bound is generous; it is here to stop an unauthenticated peer naming
	// an allocation, not to size anything.
	maxFrameLen = 1 << 20

	errUnauthorized quic.ApplicationErrorCode = 0x100
)

// Config is what a socket needs to speak for this node and to judge others.
type Config struct {
	Addr   string
	DID    string
	Signer scid.Signer
	// Bundle is asked on every handshake rather than once, so a renewed
	// grant reaches the wire without a restart.
	Bundle func(ctx context.Context) ([]byte, error)
	Gate   Gate
	Now    func() time.Time
	Logger log.Logger
}

// Socket is an authenticated QUIC transport for the torrent client: it
// satisfies the client's Listener and Dialer, and hands it only connections
// whose peer showed a chain to a configured trust root.
//
// One UDP socket serves both directions, so turning authorization on does not
// widen the process's port footprint.
type Socket struct {
	cfg       Config
	udp       net.PacketConn
	transport *quic.Transport
	listener  *quic.Listener
	tlsServer *tls.Config
	tlsClient *tls.Config
	quicCfg   *quic.Config

	ctx      context.Context
	cancel   context.CancelFunc
	accepted chan net.Conn

	mu     sync.Mutex
	dialed map[string]*quic.Conn
	closed bool
}

// Listen binds the socket and starts admitting peers.
func Listen(ctx context.Context, cfg Config) (*Socket, error) {
	if cfg.Signer == nil {
		return nil, fmt.Errorf("swarm socket: no signer, so this node cannot say who it is")
	}
	if cfg.Bundle == nil {
		return nil, fmt.Errorf("swarm socket: no proof bundle source, so this node can prove nothing")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = log.Root()
	}
	cert, err := selfSignedCertificate()
	if err != nil {
		return nil, fmt.Errorf("swarm socket: %w", err)
	}
	// The certificate is a key carrier and nothing more: it is self-signed by
	// a key thrown away at startup, and this node's identity is proved on the
	// first stream instead, bound to the session that TLS just established.
	// Verifying it would check a name nobody issued.
	common := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{alpn},
	}
	tlsServer := common.Clone()
	tlsServer.ClientAuth = tls.RequireAnyClientCert
	tlsClient := common.Clone()
	tlsClient.InsecureSkipVerify = true //nolint:gosec // see above: identity is the hello's job, not the certificate's

	udp, err := (&net.ListenConfig{}).ListenPacket(ctx, "udp", cfg.Addr)
	if err != nil {
		return nil, fmt.Errorf("swarm socket: listen %s: %w", cfg.Addr, err)
	}
	quicCfg := &quic.Config{
		MaxIdleTimeout:  2 * time.Minute,
		KeepAlivePeriod: 30 * time.Second,
	}
	transport := &quic.Transport{Conn: udp}
	listener, err := transport.Listen(tlsServer, quicCfg)
	if err != nil {
		udp.Close()
		return nil, fmt.Errorf("swarm socket: %w", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	s := &Socket{
		cfg: cfg, udp: udp, transport: transport, listener: listener,
		tlsServer: tlsServer, tlsClient: tlsClient, quicCfg: quicCfg,
		ctx: runCtx, cancel: cancel,
		accepted: make(chan net.Conn),
		dialed:   map[string]*quic.Conn{},
	}
	go s.acceptConnections()
	return s, nil
}

// Addr is the address peers reach this node on, and so the port announced to
// trackers.
func (s *Socket) Addr() net.Addr { return s.listener.Addr() }

func (s *Socket) DialerNetwork() string { return "quic" }

// Accept hands the torrent client the next peer connection from an admitted
// swarm member.
func (s *Socket) Accept() (net.Conn, error) {
	select {
	case conn, ok := <-s.accepted:
		if !ok {
			return nil, net.ErrClosed
		}
		return conn, nil
	case <-s.ctx.Done():
		return nil, net.ErrClosed
	}
}

// Dial reaches a peer, proving this node's membership and checking the
// peer's, before the torrent client speaks a word to it.
//
// Several torrents to one peer share its QUIC connection, so membership is
// proved once per peer rather than once per torrent.
func (s *Socket) Dial(ctx context.Context, addr string) (net.Conn, error) {
	conn, err := s.member(ctx, addr)
	if err != nil {
		return nil, err
	}
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		s.forget(addr, conn)
		return nil, err
	}
	return wrapStream(stream, conn), nil
}

func (s *Socket) member(ctx context.Context, addr string) (*quic.Conn, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, net.ErrClosed
	}
	if conn, ok := s.dialed[addr]; ok {
		s.mu.Unlock()
		select {
		case <-conn.Context().Done():
			s.forget(addr, conn)
		default:
			return conn, nil
		}
	} else {
		s.mu.Unlock()
	}

	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}
	conn, err := s.transport.Dial(ctx, udpAddr, s.tlsClient, s.quicCfg)
	if err != nil {
		return nil, err
	}
	member, err := s.handshake(ctx, conn, true)
	if err != nil {
		_ = conn.CloseWithError(errUnauthorized, "swarm authorization failed")
		return nil, err
	}
	s.cfg.Logger.Debug("[swarmauth] dialed an admitted member", "addr", addr, "did", member.DID, "root", member.Root)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		_ = conn.CloseWithError(0, "closing")
		return nil, net.ErrClosed
	}
	if existing, ok := s.dialed[addr]; ok {
		_ = conn.CloseWithError(0, "duplicate")
		return existing, nil
	}
	s.dialed[addr] = conn
	return conn, nil
}

func (s *Socket) forget(addr string, conn *quic.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dialed[addr] == conn {
		delete(s.dialed, addr)
	}
}

func (s *Socket) acceptConnections() {
	for {
		conn, err := s.listener.Accept(s.ctx)
		if err != nil {
			return
		}
		go s.admit(conn)
	}
}

func (s *Socket) admit(conn *quic.Conn) {
	member, err := s.handshake(s.ctx, conn, false)
	if err != nil {
		s.cfg.Logger.Debug("[swarmauth] refused a peer", "addr", conn.RemoteAddr(), "err", err)
		_ = conn.CloseWithError(errUnauthorized, "swarm authorization failed")
		return
	}
	s.cfg.Logger.Debug("[swarmauth] admitted a member", "addr", conn.RemoteAddr(), "did", member.DID, "root", member.Root)
	for {
		stream, err := conn.AcceptStream(s.ctx)
		if err != nil {
			return
		}
		select {
		case s.accepted <- wrapStream(stream, conn):
		case <-s.ctx.Done():
			return
		}
	}
}

// handshake proves membership both ways on the connection's first stream.
//
// The dialer opens it and speaks first, so neither side waits on the other
// and the stream the torrent client later sees is never this one.
func (s *Socket) handshake(ctx context.Context, conn *quic.Conn, dialing bool) (*Member, error) {
	ctx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()

	state := conn.ConnectionState().TLS
	exporter, err := state.ExportKeyingMaterial(exporterLabel, nil, exporterLen)
	if err != nil {
		return nil, fmt.Errorf("swarm handshake: no channel binding: %w", err)
	}
	bundle, err := s.cfg.Bundle(ctx)
	if err != nil {
		return nil, fmt.Errorf("swarm handshake: own bundle: %w", err)
	}
	ours, err := Greet(ctx, s.cfg.DID, s.cfg.Signer, bundle, exporter)
	if err != nil {
		return nil, err
	}

	var stream *quic.Stream
	if dialing {
		stream, err = conn.OpenStreamSync(ctx)
	} else {
		stream, err = conn.AcceptStream(ctx)
	}
	if err != nil {
		return nil, fmt.Errorf("swarm handshake: authorization stream: %w", err)
	}
	defer stream.Close()
	if deadline, ok := ctx.Deadline(); ok {
		if setDeadlineErr := stream.SetDeadline(deadline); setDeadlineErr != nil {
			return nil, setDeadlineErr
		}
	}

	if dialing {
		if writeFrameErr := writeFrame(stream, ours); writeFrameErr != nil {
			return nil, fmt.Errorf("swarm handshake: sending hello: %w", writeFrameErr)
		}
		theirs, readErr := readFrame(stream)
		if readErr != nil {
			return nil, fmt.Errorf("swarm handshake: %w", readErr)
		}
		return s.cfg.Gate.Admit(theirs, exporter, s.cfg.Now())
	}

	theirs, err := readFrame(stream)
	if err != nil {
		return nil, fmt.Errorf("swarm handshake: %w", err)
	}
	// Judged before this node says anything about itself. A refused peer is
	// then refused the same way whichever side it dialed from, and it learns
	// neither this node's identity nor the chain behind it.
	member, err := s.cfg.Gate.Admit(theirs, exporter, s.cfg.Now())
	if err != nil {
		return nil, err
	}
	if err := writeFrame(stream, ours); err != nil {
		return nil, fmt.Errorf("swarm handshake: sending hello: %w", err)
	}
	return member, nil
}

// Close releases the socket. Admitted connections go with it.
func (s *Socket) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	dialed := make([]*quic.Conn, 0, len(s.dialed))
	for _, conn := range s.dialed {
		dialed = append(dialed, conn)
	}
	s.dialed = map[string]*quic.Conn{}
	s.mu.Unlock()

	s.cancel()
	for _, conn := range dialed {
		_ = conn.CloseWithError(0, "closing")
	}
	err := s.listener.Close()
	if terr := s.transport.Close(); err == nil {
		err = terr
	}
	if cerr := s.udp.Close(); err == nil && !errors.Is(cerr, net.ErrClosed) {
		err = cerr
	}
	return err
}

func writeFrame(w io.Writer, payload []byte) error {
	if len(payload) > maxFrameLen {
		return fmt.Errorf("frame is %d bytes, over the %d limit", len(payload), maxFrameLen)
	}
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(payload)))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

func readFrame(r io.Reader) ([]byte, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(header[:])
	if length == 0 || length > maxFrameLen {
		return nil, fmt.Errorf("frame claims %d bytes, want 1 to %d", length, maxFrameLen)
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}
	return payload, nil
}

// streamConn is one QUIC stream presented as the net.Conn the torrent client
// expects. Close tears down both directions: a half-closed stream would leave
// the peer's sender with nobody reading.
type streamConn struct {
	*quic.Stream
	local  net.Addr
	remote net.Addr
}

func wrapStream(stream *quic.Stream, conn *quic.Conn) net.Conn {
	return &streamConn{Stream: stream, local: conn.LocalAddr(), remote: conn.RemoteAddr()}
}

func (c *streamConn) LocalAddr() net.Addr  { return c.local }
func (c *streamConn) RemoteAddr() net.Addr { return c.remote }

func (c *streamConn) Close() error {
	c.Stream.CancelRead(0)
	return c.Stream.Close()
}

func selfSignedCertificate() (tls.Certificate, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return tls.Certificate{}, err
	}
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: alpn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().AddDate(100, 0, 0),
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, priv)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}, nil
}
