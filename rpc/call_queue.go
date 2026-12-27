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

package rpc

import (
	"errors"
	"sync"
)

const (
	// maxCallsInFlight bounds the calls of one connection that run or wait to write their answer.
	// A batch counts as many calls as it has, and one with more calls than the limit runs alone.
	maxCallsInFlight = 1024
	// maxQueuedBytes bounds the requests of one connection that wait for the calls in flight.
	maxQueuedBytes = 16 << 20
	// queuedCallOverhead is about what a parsed call holds besides its bytes.
	queuedCallOverhead = 256
)

var errCallQueueFull = errors.New("too many requests are waiting on this connection")

// callQueue starts the requests of one connection in the order they arrive, as many as fit in
// the limit of calls in flight. The others wait in the queue, not in the read loop: only a
// server that keeps reading answers pings and sees that the client left.
type callQueue struct {
	maxInFlight int64
	maxBytes    int64
	connClosed  <-chan any

	mu       sync.Mutex
	inFlight int64
	bytes    int64 // held by the waiting requests
	first    *queuedRequest
	last     *queuedRequest
	starting bool // a goroutine is in startReady, which serves the others too
	closed   bool
}

// queuedRequest is a message or a batch.
type queuedRequest struct {
	calls   int64
	bytes   int64
	start   func(done func()) // done is called once the answer is written
	release func()            // frees the request, may be nil
	next    *queuedRequest
}

// add starts the request, or queues it behind the calls in flight. It fails when the queue is
// full; one waiting request always fits, whatever its size.
func (q *callQueue) add(r *queuedRequest) error {
	r.calls = min(r.calls, q.maxInFlight)
	q.mu.Lock()
	if q.first != nil && q.bytes+r.bytes > q.maxBytes {
		q.mu.Unlock()
		r.free()
		return errCallQueueFull
	}
	if q.first == nil {
		q.first = r
	} else {
		q.last.next = r
	}
	q.last = r
	q.bytes += r.bytes
	q.mu.Unlock()
	q.startReady()
	return nil
}

// startReady starts the requests at the head of the queue that fit in the limit.
func (q *callQueue) startReady() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.starting {
		return
	}
	q.starting = true
	defer func() { q.starting = false }()
	for q.first != nil && !q.isClosed() && q.inFlight+q.first.calls <= q.maxInFlight {
		r := q.first
		q.first = r.next
		q.bytes -= r.bytes
		q.inFlight += r.calls
		q.mu.Unlock()
		r.start(func() { q.finish(r) })
		q.mu.Lock()
	}
}

func (q *callQueue) finish(r *queuedRequest) {
	r.free()
	q.mu.Lock()
	q.inFlight -= r.calls
	q.mu.Unlock()
	q.startReady()
}

func (q *callQueue) isClosed() bool {
	select {
	case <-q.connClosed:
		return true
	default:
		return q.closed
	}
}

// close drops the waiting requests.
func (q *callQueue) close() {
	q.mu.Lock()
	q.closed = true
	r := q.first
	q.first, q.bytes = nil, 0
	q.mu.Unlock()
	for ; r != nil; r = r.next {
		r.free()
	}
}

func (r *queuedRequest) free() {
	if r.release != nil {
		r.release()
	}
}
