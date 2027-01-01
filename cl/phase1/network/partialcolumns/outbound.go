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
	"maps"
	"sync"
	"sync/atomic"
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
	bytes int
	batch *outboundBatch // the last one, nil before the first cells
}

// outboundBatch is the cells that were queued for a peer from one time without queued cells to the next.
type outboundBatch struct {
	written atomic.Pointer[time.Time] // nil while some of the cells are queued
}

func (b *outboundBatch) writtenBefore(t time.Time) bool {
	written := b.written.Load()
	return written != nil && !written.After(t)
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
	o.drop(id)
}

// closeLost closes the streams of peers that pubsub no longer has. If a stream closed before pubsub reported it as open, and
// pubsub then cannot open another one, it never reports the stream as closed.
func (o *outbound) closeLost(peers func() []peer.ID) {
	o.mu.Lock()
	lost := maps.Clone(o.streams)
	o.mu.Unlock()
	if len(lost) == 0 {
		return
	}
	for _, id := range peers() {
		delete(lost, id)
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	for id, s := range lost {
		if o.streams[id] == s { // not a newer stream
			o.drop(id)
		}
	}
}

// drop is called with the lock.
func (o *outbound) drop(id peer.ID) {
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

// reserve counts cells that are about to be queued for the peer. It returns nil if they are above a limit.
func (o *outbound) reserve(id peer.ID, size int) *outboundBatch {
	o.mu.Lock()
	defer o.mu.Unlock()
	s := o.streams[id]
	if s == nil || s.bytes+size > maxOutboundBytesPerPeer || o.bytes+size > maxOutboundBytes {
		return nil
	}
	if s.bytes == 0 {
		s.batch = &outboundBatch{}
	}
	s.bytes += size
	o.bytes += size
	return s.batch
}

// remove takes off cells that were written, or that were not queued after reserve.
func (o *outbound) remove(id peer.ID, size int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	s := o.streams[id]
	if s == nil || s.bytes == 0 {
		return
	}
	size = min(size, s.bytes)
	s.bytes -= size
	o.bytes -= size
	if s.bytes == 0 {
		now := time.Now()
		s.batch.written.Store(&now)
	}
}
