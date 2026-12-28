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

package partialcolumns

import (
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// Limits for encoded cells in the outbound queues of pubsub, which only limits the number of messages.
const (
	maxOutboundBytes        = 128 << 20
	maxOutboundBytesPerPeer = 8 << 20 // about 190 full columns of 21 blobs
)

// outbound counts the bytes of the encoded cells that wait in the outbound queues of pubsub. After a peer reconnects, the
// count can miss a message of the old stream.
type outbound struct {
	mu      sync.Mutex
	streams map[peer.ID]*outboundStream
	bytes   int // of all streams
}

// outboundStream identifies one outbound stream to a peer. Its fields are guarded by outbound.mu.
type outboundStream struct {
	bytes   int
	emptied time.Time // when the last queued cells were written, zero before that
}

func newOutbound() *outbound {
	return &outbound{streams: make(map[peer.ID]*outboundStream)}
}

// open also replaces a stream that pubsub did not report as closed. This happens if the stream closed before pubsub reported
// it as open.
func (o *outbound) open(id peer.ID) {
	o.close(id)
	o.mu.Lock()
	defer o.mu.Unlock()
	o.streams[id] = &outboundStream{}
}

func (o *outbound) close(id peer.ID) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if s := o.streams[id]; s != nil {
		o.bytes -= s.bytes
		delete(o.streams, id)
	}
}

// stream returns nil if no stream to the peer is open.
func (o *outbound) stream(id peer.ID) *outboundStream {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.streams[id]
}

// reserve counts cells that are about to be queued for the peer. It returns false if they are above a limit.
func (o *outbound) reserve(id peer.ID, size int) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	s := o.streams[id]
	if s == nil || s.bytes+size > maxOutboundBytesPerPeer || o.bytes+size > maxOutboundBytes {
		return false
	}
	s.bytes += size
	o.bytes += size
	return true
}

// release takes back a reservation for cells that were not queued.
func (o *outbound) release(id peer.ID, size int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.remove(o.streams[id], size)
}

// idle reports whether no cells are queued for the peer, and since when.
func (o *outbound) idle(id peer.ID) (since time.Time, ok bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	s := o.streams[id]
	if s == nil || s.bytes > 0 {
		return time.Time{}, false
	}
	return s.emptied, true
}

// written notes that queued cells were written to the stream.
func (o *outbound) written(id peer.ID, size int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if s := o.streams[id]; o.remove(s, size) && s.bytes == 0 {
		s.emptied = time.Now()
	}
}

// remove returns whether some of the bytes were counted for the stream.
func (o *outbound) remove(s *outboundStream, size int) bool {
	if s == nil {
		return false
	}
	size = min(size, s.bytes)
	s.bytes -= size
	o.bytes -= size
	return size > 0
}
