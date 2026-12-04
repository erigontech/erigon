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
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
)

// PublicObfuscationPolicy keeps a PublicTCP's handshakes readable.
var PublicObfuscationPolicy = torrent.HeaderObfuscationPolicy{Preferred: false, RequirePreferred: true}

// PublicTCP is the torrent client's TCP socket on a node that also holds
// private torrents.
type PublicTCP struct {
	listener net.Listener
	private  func(metainfo.Hash) bool
}

// ListenPublic binds addr for the torrents private does not claim.
func ListenPublic(addr string, private func(metainfo.Hash) bool) (*PublicTCP, error) {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	return &PublicTCP{listener: l, private: private}, nil
}

func (p *PublicTCP) Addr() net.Addr        { return p.listener.Addr() }
func (p *PublicTCP) Close() error          { return p.listener.Close() }
func (p *PublicTCP) DialerNetwork() string { return "tcp" }

func (p *PublicTCP) Accept() (net.Conn, error) {
	conn, err := p.listener.Accept()
	if err != nil {
		return nil, err
	}
	return &gatedConn{Conn: conn, private: p.private}, nil
}

func (p *PublicTCP) Dial(ctx context.Context, addr string) (net.Conn, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	return &gatedConn{Conn: conn, private: p.private}, nil
}

const (
	btProtocol   = "BitTorrent protocol"
	infoHashFrom = 1 + len(btProtocol) + 8
	handshakeLen = infoHashFrom + 20
)

var errUnreadableHandshake = errors.New("not a plaintext BitTorrent handshake")

// handshake collects one direction's handshake up to the info-hash.
type handshake struct {
	buf  []byte
	done bool
}

func (h *handshake) feed(b []byte, private func(metainfo.Hash) bool) error {
	if h.done {
		return nil
	}
	h.buf = append(h.buf, b[:min(len(b), handshakeLen-len(h.buf))]...)
	if h.buf[0] != byte(len(btProtocol)) {
		return errUnreadableHandshake
	}
	if n := min(len(h.buf), 1+len(btProtocol)); !bytes.Equal(h.buf[1:n], []byte(btProtocol)[:n-1]) {
		return errUnreadableHandshake
	}
	if len(h.buf) < handshakeLen {
		return nil
	}
	h.done = true
	var ih metainfo.Hash
	copy(ih[:], h.buf[infoHashFrom:handshakeLen])
	if private(ih) {
		return fmt.Errorf("torrent %s is private to this fork", ih.HexString())
	}
	return nil
}

// gatedConn reads both handshakes, and fails the connection before the
// info-hash leaves or any message follows when the torrent is private. The
// protocol header ahead of the info-hash names nothing, so it goes out at once
// and a peer that waits for it does not deadlock.
type gatedConn struct {
	net.Conn
	private func(metainfo.Hash) bool

	inMu  sync.Mutex
	in    handshake
	outMu sync.Mutex
	out   handshake
	held  []byte
}

func (c *gatedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.inMu.Lock()
		ferr := c.in.feed(p[:n], c.private)
		c.inMu.Unlock()
		if ferr != nil {
			c.Conn.Close()
			return 0, ferr
		}
	}
	return n, err
}

func (c *gatedConn) Write(p []byte) (int, error) {
	c.outMu.Lock()
	defer c.outMu.Unlock()
	if c.out.done {
		return c.Conn.Write(p)
	}
	before := len(c.out.buf)
	if err := c.out.feed(p, c.private); err != nil {
		c.Conn.Close()
		return 0, err
	}
	free := 0
	if before < infoHashFrom {
		free = min(len(p), infoHashFrom-before)
	}
	if _, err := c.Conn.Write(p[:free]); err != nil {
		return 0, err
	}
	c.held = append(c.held, p[free:]...)
	if c.out.done {
		held := c.held
		c.held = nil
		if _, err := c.Conn.Write(held); err != nil {
			return 0, err
		}
	}
	return len(p), nil
}
