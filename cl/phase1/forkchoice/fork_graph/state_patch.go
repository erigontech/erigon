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

package fork_graph

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"

	"github.com/erigontech/erigon/cl/cltypes/solid"
)

// patchStep is the size of the blocks that a patch compares.
const patchStep = 512

// stateSpans keeps the bytes of a state as EncodeSSZTo writes them. The validator chunks are kept apart, so that a
// longer validator list does not shift the other fields.
type stateSpans struct {
	fields, chunks [][]byte
}

func (s *stateSpans) Write(b []byte) (int, error) {
	s.fields = append(s.fields, bytes.Clone(b))
	return len(b), nil
}

// WriteValidators borrows v's chunks: after SharingSnapshot, v copies a chunk before its next write to it.
func (s *stateSpans) WriteValidators(v *solid.ValidatorSet) error {
	return v.SharingSnapshot().EncodeSSZTo(spanChunks{s})
}

type spanChunks struct{ s *stateSpans }

func (c spanChunks) Write(b []byte) (int, error) {
	c.s.chunks = append(c.s.chunks, b)
	return len(b), nil
}

// patchWriter takes the writes of a new state and writes to w the operations that turn base into it. An operation is
// the offset in the new state, the number of base bytes to skip, the number of new bytes and the new bytes.
type patchWriter struct {
	w            io.Writer
	base         *stateSpans
	field, chunk int
	offset       int
	ops          uint32
}

func (p *patchWriter) op(offset, skip int, b []byte) error {
	p.ops++
	var header [12]byte
	binary.LittleEndian.PutUint32(header[:], uint32(offset))
	binary.LittleEndian.PutUint32(header[4:], uint32(skip))
	binary.LittleEndian.PutUint32(header[8:], uint32(len(b)))
	if _, err := p.w.Write(header[:]); err != nil {
		return err
	}
	_, err := p.w.Write(b)
	return err
}

func (p *patchWriter) diff(old, b []byte) error {
	for off := 0; off < len(b); off += patchStep {
		end := min(off+patchStep, len(b))
		if end <= len(old) && bytes.Equal(b[off:end], old[off:end]) {
			continue
		}
		if err := p.op(p.offset+off, max(0, min(len(old), end)-off), b[off:end]); err != nil {
			return err
		}
	}
	if len(old) > len(b) {
		if err := p.op(p.offset+len(b), len(old)-len(b), nil); err != nil {
			return err
		}
	}
	p.offset += len(b)
	return nil
}

func (p *patchWriter) Write(b []byte) (int, error) {
	if p.field >= len(p.base.fields) {
		return 0, errors.New("state has more fields than its base")
	}
	p.field++
	return len(b), p.diff(p.base.fields[p.field-1], b)
}

type patchChunks struct{ p *patchWriter }

func (c patchChunks) Write(b []byte) (int, error) {
	var old []byte
	if c.p.chunk < len(c.p.base.chunks) {
		old = c.p.base.chunks[c.p.chunk]
	}
	c.p.chunk++
	return len(b), c.p.diff(old, b)
}

func (p *patchWriter) WriteValidators(v *solid.ValidatorSet) error {
	if err := v.EncodeSSZTo(patchChunks{p}); err != nil {
		return err
	}
	return p.finishChunks()
}

// finishChunks skips the base chunks that the new state does not have.
func (p *patchWriter) finishChunks() error {
	for ; p.chunk < len(p.base.chunks); p.chunk++ {
		if err := p.op(p.offset, len(p.base.chunks[p.chunk]), nil); err != nil {
			return err
		}
	}
	return nil
}

// close writes the empty operation that ends a patch, then the number of operations before it. The count finds a
// snappy frame that was lost without a checksum error.
func (p *patchWriter) close() error {
	var count [4]byte
	binary.LittleEndian.PutUint32(count[:], p.ops)
	if err := p.op(p.offset, 0, nil); err != nil {
		return err
	}
	_, err := p.w.Write(count[:])
	return err
}

// patchReader streams the new state from base and the operations of a patch.
type patchReader struct {
	base, patch io.Reader
	pos         int // the offset in the new state where the loaded operation ends
	ops         uint32
	// bytes left to copy from base, to drop from base and to take from patch
	keep, skip, insert int
	end                bool
}

// noEOF reports an end of input that comes too early as an error.
func noEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

func (r *patchReader) Read(dst []byte) (int, error) {
	for {
		switch {
		case r.keep > 0:
			n, err := io.ReadFull(r.base, dst[:min(len(dst), r.keep)])
			r.keep -= n
			return n, noEOF(err)
		case r.skip > 0:
			if _, err := io.CopyN(io.Discard, r.base, int64(r.skip)); err != nil {
				return 0, noEOF(err)
			}
			r.skip = 0
		case r.insert > 0:
			n, err := io.ReadFull(r.patch, dst[:min(len(dst), r.insert)])
			r.insert -= n
			return n, noEOF(err)
		case r.end:
			return 0, io.EOF
		default:
			if err := r.load(); err != nil {
				return 0, err
			}
		}
	}
}

func (r *patchReader) load() error {
	var header [12]byte
	if _, err := io.ReadFull(r.patch, header[:]); err != nil {
		return noEOF(err)
	}
	offset := int(binary.LittleEndian.Uint32(header[:]))
	r.skip = int(binary.LittleEndian.Uint32(header[4:]))
	r.insert = int(binary.LittleEndian.Uint32(header[8:]))
	if offset < r.pos {
		return errors.New("corrupt patch: operation out of order")
	}
	r.keep, r.pos = offset-r.pos, offset+r.insert
	if r.skip > 0 || r.insert > 0 {
		r.ops++
		return nil
	}
	var count [4]byte
	if _, err := io.ReadFull(r.patch, count[:]); err != nil {
		return noEOF(err)
	}
	if binary.LittleEndian.Uint32(count[:]) != r.ops || !atEOF(r.patch) {
		return errors.New("corrupt patch: bad end")
	}
	r.end = true
	return nil
}

func atEOF(r io.Reader) bool {
	var b [1]byte
	_, err := io.ReadFull(r, b[:])
	return errors.Is(err, io.EOF)
}
