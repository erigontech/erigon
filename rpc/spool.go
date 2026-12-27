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
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/c2h5oh/datasize"
	"github.com/shirou/gopsutil/v4/disk"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/pool"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

// spoolLimit is how many bytes of answers a server keeps on disk at a time; past it they stay in memory.
// The spool's pages sit in the page cache, which counts toward a container's memory limit and cannot be
// reclaimed while under writeback, so by default it also stays within a sixty-fourth of the memory: the
// pages come on top of a heap that may already sit at GOMEMLIMIT. A value that does not parse stops
// the node at start, as every dbg.EnvDataSize setting does. It is read where a server gets its spool,
// not when the package loads.
func spoolLimit() int64 {
	return int64(dbg.EnvDataSize("RPC_SPOOL_LIMIT", min(1*datasize.GB, datasize.ByteSize(estimate.TotalMemory()/64))))
}

const spoolFilePrefix = "rpc-answer-"

// answerSpool is where a server's WS and IPC answers that outgrow the stream's buffer wait until they
// are complete, so the connection is taken only to write them, as an answer built in memory is.
type answerSpool struct {
	dir   string       // "" keeps every answer in memory
	limit int64        // spoolLimit when the server got its spool
	left  atomic.Int64 // bytes its answers may still put on disk, from limit
}

// removeLeftovers removes the answer files an earlier process left in the dir: where an open file cannot
// be removed, a file keeps its name until its answer is done, so a crash leaves it behind.
func (s *answerSpool) removeLeftovers() {
	names, _ := dir.Glob(filepath.Join(s.dir, spoolFilePrefix+"*")) // the dir is not read as a pattern
	for _, name := range names {
		removeSpoolFile(name)
	}
}

// take takes n bytes of the room if it has them. The room never goes below zero, so a piece that does
// not fit does not hide the room from an answer written at the same time.
func (s *answerSpool) take(n int64) bool {
	for {
		left := s.left.Load()
		if left < n {
			return false
		}
		if s.left.CompareAndSwap(left, left-n) {
			return true
		}
	}
}

// spooledAnswer is one answer in the spool: a temp file, then in memory what the file did not take
// (no room, no file, disk full), so the client gets the same bytes either way.
type spooledAnswer struct {
	spool  *answerSpool
	f      *os.File
	size   int64    // bytes in f
	mem    [][]byte // what follows f, or the whole answer without f, in the pieces it came in
	named  bool     // f still has its name, as where an open file cannot be removed
	noFile bool     // the disk or the dir could not take a file, or a write to it failed
}

// Write takes the answer in the pieces the stream hands over. An answer asks for a file once, with its
// first piece. Once a piece is in memory, the rest follows it, so the order holds.
func (a *spooledAnswer) Write(p []byte) (int, error) {
	a.write(p, false)
	return len(p), nil
}

// WriteOwned is Write for a piece the stream offers to give away. It reports whether it kept p: what the
// file does not take stays in memory without a copy if it is more than half of p's buffer, so a short rest
// does not hold a large buffer.
func (a *spooledAnswer) WriteOwned(p []byte) bool { return a.write(p, true) }

// write reports whether the answer kept p itself.
func (a *spooledAnswer) write(p []byte, owned bool) bool {
	buffer := cap(p)
	if a.f == nil && a.mem == nil {
		a.create(int64(len(p)))
	}
	if a.f != nil && a.mem == nil {
		p = a.toFile(p)
		if a.size == 0 { // no room or a failed write: an empty file is not kept open for the answer
			a.dropFile()
			a.f = nil
		}
	}
	if len(p) == 0 {
		return false
	}
	if owned = owned && len(p) > buffer/2; !owned {
		p = bytes.Clone(p) // the stream writes its buffer again
	}
	a.mem = append(a.mem, p)
	return owned
}

// toFile writes p to the file if the spool has room for it and returns what the file did not take.
func (a *spooledAnswer) toFile(p []byte) []byte {
	n := int64(len(p))
	if !a.spool.take(n) {
		return p
	}
	written, err := a.f.Write(p) // a short write always comes with an error
	a.size += int64(written)
	a.noFile = err != nil
	a.spool.left.Add(n - int64(written))
	return p[written:]
}

// create opens the file if the spool has room for need bytes, and for a full buffer when the answer
// starts with less, and the disk would keep the limit free even with all the room in use.
func (a *spooledAnswer) create(need int64) {
	room := a.spool.left.Load()
	if room < max(need, int64(jsonstream.FlushThreshold)) {
		return
	}
	if u, err := disk.Usage(a.spool.dir); err == nil && u.Free >= uint64(room+a.spool.limit) {
		a.f, _ = os.CreateTemp(a.spool.dir, spoolFilePrefix) // nil when it fails
	}
	if a.f == nil {
		a.noFile = true
		return
	}
	// The open file outlives its name, so nothing is left if the process dies.
	a.named = !removeSpoolFile(a.f.Name())
}

// removeSpoolFile reports whether no file is left under name.
func removeSpoolFile(name string) bool {
	err := dir.RemoveFile(name)
	return err == nil || errors.Is(err, fs.ErrNotExist)
}

// dropFile closes the answer's file and gives its room back once the file is gone, so the room never
// counts less than what is on disk.
func (a *spooledAnswer) dropFile() {
	_ = a.f.Close()
	if !a.named || removeSpoolFile(a.f.Name()) {
		a.spool.left.Add(a.size)
	} else {
		log.Warn("[rpc] spool file not removed, its room stays taken", "file", a.f.Name(), "size", a.size)
	}
}

// answer is what to send for the response in s once the method has returned: the stream's buffer when
// none of it reached the spool, else the spooled answer with the rest of the buffer taken in.
func (a *spooledAnswer) answer(s *jsonstream.Stream) any {
	if a.f == nil && a.mem == nil {
		return rawResponse(s.Buffer())
	}
	_, _ = a.Write(s.Buffer())
	return a
}

// writeTo copies the answer to w: the file, then the pieces in memory. A socket takes the file by
// sendfile where the OS has it, anything else in pieces of the stream's flush threshold from a pooled buffer.
func (a *spooledAnswer) writeTo(w io.Writer) error {
	if a.f != nil {
		var err error
		if c, ok := w.(*heldConn); ok {
			err = c.writeFile(a.f)
		} else {
			buf := pool.GetBuffer()
			buf.Grow(jsonstream.FlushThreshold)
			_, err = io.CopyBuffer(w, io.NewSectionReader(a.f, 0, a.size), buf.AvailableBuffer()[:jsonstream.FlushThreshold])
			pool.PutBuffer(buf)
		}
		if err != nil {
			return err
		}
	}
	for _, p := range a.mem {
		if _, err := w.Write(p); err != nil {
			return err
		}
	}
	return nil
}

// close drops the answer's file and counts the answer by where it ended up.
func (a *spooledAnswer) close() {
	if a.f != nil {
		a.dropFile()
	}
	switch {
	case a.size > 0 && a.mem != nil:
		spoolPartial.Inc()
	case a.size > 0:
		spoolFile.Inc()
	case a.noFile:
		spoolNoDisk.Inc()
	case a.mem != nil:
		spoolNoRoom.Inc()
	}
}
