// Copyright 2025 The Erigon Authors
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

package jsonstream

import (
	"bytes"
	"io"
	"sync"

	"github.com/c2h5oh/datasize"
)

const (
	InitialBufferSize = 4096

	// FlushThreshold is where a stream hands its buffer over, so it bounds write syscalls at
	// one per this many bytes. It does not bound the buffer: flushIfFull checks the length
	// after the write that crossed it, and Get keeps whatever capacity the stream came back
	// with, so an in-flight response can hold up to maxPooledBufferSize.
	FlushThreshold = int(256 * datasize.KB)

	// maxPooledBufferSize bounds what a stream carries back into the pool, and with it how much
	// an in-flight response may hold. It needs headroom over FlushThreshold: a stream that
	// crossed the threshold has already grown past it, so at cap == threshold exactly the
	// streaming responses are dropped and only small ones stay pooled.
	maxPooledBufferSize = int(1 * datasize.MB)

	// sinkThreshold is where a sink is handed the buffer: as late as still leaves room for one more
	// value below FlushThreshold, with up to 1 KiB of field name and separators before it, in a buffer
	// the pool keeps. A response below it never reaches the sink, so it is built and sent as on a
	// stream without a writer.
	sinkThreshold = maxPooledBufferSize - FlushThreshold - int(datasize.KB)
)

// MaxPooledBufferSize is what Put admits back into the pool.
func MaxPooledBufferSize() int { return maxPooledBufferSize }

const _ = uint(maxPooledBufferSize - 2*FlushThreshold)

// flushIfFull hands the buffer over once it is full, so a large response streams
// instead of being held whole.
func flushIfFull(s *Stream) {
	if len(s.stream.Buffer()) >= FlushThreshold {
		flushFull(s)
	}
}

// flushFull is outlined so the threshold check stays inlinable into every value write.
//
//go:noinline
func flushFull(s *Stream) {
	if s.sink {
		if buf := s.stream.Buffer(); len(buf) >= sinkThreshold {
			s.drain()
		} else if cap(buf) < maxPooledBufferSize {
			// One growth to what the pool keeps, where append's own steps can end past it.
			s.stream.SetBuffer(append(make([]byte, 0, maxPooledBufferSize), buf...))
		}
		return
	}
	if err := s.stream.Flush(); err != nil {
		// Discarded, not retried: jsoniter latches err on the stream, so every
		// later Flush returns it without draining and these bytes can never
		// reach the client. Keeping them would hold the whole response for a
		// client that stopped reading, which is what this bound exists to prevent.
		s.stream.SetBuffer(s.stream.Buffer()[:0])
	}
}

// New builds an unpooled stream. Request paths use Get.
func New(out io.Writer) *Stream {
	return newStream(out, InitialBufferSize)
}

var streamPool = sync.Pool{New: func() any { return newStream(nil, InitialBufferSize) }}

// Get is New over a pool. Put the stream back once its bytes have left it;
// skipping Put only costs the recycling.
func Get(out io.Writer) *Stream {
	s := streamPool.Get().(*Stream)
	s.Reset(out)
	return s
}

// GetSink is Get for a writer that never fails, such as a spool. It is handed the buffer only once it
// holds sinkThreshold, or with whatever it holds right before a large value that goes to the sink in
// one piece, not at a Flush. What is left at the end stays in Buffer for the caller. It also takes the
// bytes written after an encoding error latched, so it gets the same bytes as a stream without a
// writer keeps. A nil out is Get(nil).
func GetSink(out io.Writer) *Stream {
	s := Get(out)
	s.sink = out != nil
	return s
}

// OwnedWriter is a sink that can keep a buffer it is handed. It gets a buffer of twice what the pool keeps,
// or more, through WriteOwned. When it reports that it kept p, the stream starts a new buffer.
type OwnedWriter interface {
	io.Writer
	WriteOwned(p []byte) (kept bool)
}

// Put returns a stream to the pool. The caller must hold no view of Buffer()
// afterwards, and must not write to the stream again.
func Put(s *Stream) {
	if cap(s.stream.Buffer()) > maxPooledBufferSize {
		return
	}
	s.Reset(nil) // the writer goes too, so an idle stream pins no connection
	streamPool.Put(s)
}

// Marshaler is a value that writes its own JSON.
type Marshaler interface {
	MarshalFastJSONTo(*Stream) error
}

// MarshalTo encodes v straight to w: a value past FlushThreshold streams instead of being held.
func MarshalTo(w io.Writer, v Marshaler) error {
	s := Get(w)
	defer Put(s)
	if err := v.MarshalFastJSONTo(s); err != nil {
		return err
	}
	if err := s.Err(); err != nil {
		return err
	}
	return s.Flush()
}

// Marshal encodes v into a byte slice the caller owns.
func Marshal(v Marshaler) ([]byte, error) {
	s := Get(nil)
	defer Put(s)
	if err := v.MarshalFastJSONTo(s); err != nil {
		return nil, err
	}
	if err := s.Err(); err != nil { // a latched write error left a placeholder in the buffer
		return nil, err
	}
	return bytes.Clone(s.Buffer()), nil
}
