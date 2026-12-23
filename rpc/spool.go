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
	"io"
	"math"
	"os"
	rtmetrics "runtime/metrics"
	"slices"
	"sync/atomic"

	"github.com/c2h5oh/datasize"
	"github.com/shirou/gopsutil/v4/disk"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

// spoolLimit is how many bytes of answers a server keeps on disk at a time; past it they stay in memory.
// The spool's pages sit in the page cache, which counts toward a container's memory limit and cannot be
// reclaimed while under writeback, so by default it also stays within a sixteenth of the memory, well
// inside the headroom GOMEMLIMIT leaves. A value that does not parse stops the node at start, as every
// dbg.EnvDataSize setting does.
var spoolLimit = int64(dbg.EnvDataSize("RPC_SPOOL_LIMIT", min(1*datasize.GB, datasize.ByteSize(estimate.TotalMemory()/16))))

// answerSpool is where a server's WS and IPC answers that outgrow the stream's buffer wait until they
// are complete, so the connection is taken only to write them, as an answer built in memory is.
type answerSpool struct {
	dir   string       // "" keeps every answer in memory
	limit int64        // spoolLimit when the server was made
	left  atomic.Int64 // bytes its answers may still put on disk, from limit
}

// spooledAnswer is one answer in the spool: a temp file, then in memory what the file did not take
// (no room, no file, disk full), so the client gets the same bytes either way.
type spooledAnswer struct {
	spool  *answerSpool
	f      *os.File
	size   int64  // bytes in f
	mem    []byte // bytes after f, or all of them while there is no f
	buf    []byte // the stream's buffer, to copy f to a connection that does not take the file
	named  bool   // f still has its name, as where an open file cannot be removed
	noFile bool   // the disk or the dir cannot take a file, so this answer does not try again
	partly bool   // a part is in memory after the file: the room ran out or a write failed
}

// Write keeps an answer in memory until it outgrows the stream's buffer, as a block trace that flushes
// after every transaction may stay small. Once a part is in memory after the file, the rest follows it.
func (a *spooledAnswer) Write(p []byte) (int, error) {
	n := len(p)
	if a.f == nil && !a.noFile && len(a.mem)+n >= jsonstream.FlushThreshold && a.create(int64(len(a.mem)+n)) {
		a.mem = append([]byte(nil), a.toFile(a.mem)...) // nil when all of it went, so p can follow
	}
	if a.f != nil && len(a.mem) == 0 {
		p = a.toFile(p)
	}
	a.partly = a.partly || a.f != nil && len(a.mem)+len(p) > 0
	a.mem = append(a.mem, p...)
	return n, nil
}

// toFile writes p to the file if the spool has room for it and returns what the file did not take.
func (a *spooledAnswer) toFile(p []byte) []byte {
	n := int64(len(p))
	if a.spool.left.Add(-n) < 0 {
		a.spool.left.Add(n)
		return p
	}
	written, _ := a.f.Write(p) // a short write always comes with an error
	a.size += int64(written)
	a.spool.left.Add(n - int64(written))
	return p[written:]
}

// create opens the file if the spool has room for need bytes, the Go runtime has memory left for the
// spool's bytes, and the disk has the room plus the limit free, so the spool never takes the disk below
// the limit free, even with all its room in use. Room and memory can come back while the answer grows;
// a disk below that or a dir that cannot hold a file is not tried again for this answer.
func (a *spooledAnswer) create(need int64) bool {
	room := a.spool.left.Load()
	if room < need || goMemoryLeft() < a.spool.limit-room+need {
		return false
	}
	if u, err := disk.Usage(a.spool.dir); err == nil && u.Free >= uint64(room+a.spool.limit) {
		a.f, _ = os.CreateTemp(a.spool.dir, "rpc-answer-") // nil when it fails
	}
	if a.f == nil {
		a.noFile = true
		spoolNoDisk.Inc()
		return false
	}
	// The open file outlives its name, so nothing is left if the process dies.
	a.named = dir.RemoveFile(a.f.Name()) != nil
	return true
}

// goMemoryLeft is how far the Go runtime's memory is below GOMEMLIMIT. A file starts only while the
// spool's bytes on disk fit in it too. With the heap at the limit, the file's pages come out of the
// headroom the limit leaves, and a handler that waits on the disk keeps its heap while others go on:
// a 2 GB node under saturating load was OOM killed that way.
func goMemoryLeft() int64 {
	s := []rtmetrics.Sample{{Name: "/gc/gomemlimit:bytes"}, {Name: "/memory/classes/total:bytes"}, {Name: "/memory/classes/heap/released:bytes"}}
	rtmetrics.Read(s)
	if s[0].Value.Uint64() >= math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(s[0].Value.Uint64()) - int64(s[1].Value.Uint64()-s[2].Value.Uint64())
}

// used reports whether any of the answer reached the spool, in its file or in memory.
func (a *spooledAnswer) used() bool { return a.f != nil || a.mem != nil }

// writeTo copies the answer to w: the file, then the rest from memory. A socket takes the file by
// sendfile where the OS has it, anything else through buf.
func (a *spooledAnswer) writeTo(w io.Writer) error {
	if a.f != nil {
		var err error
		if c, ok := w.(*heldConn); ok {
			err = c.writeFile(a.f)
		} else {
			// A stream that never filled its buffer has a small one, which would copy the file in small pieces.
			buf := slices.Grow(a.buf, jsonstream.FlushThreshold)
			_, err = io.CopyBuffer(w, io.NewSectionReader(a.f, 0, a.size), buf[:cap(buf)])
		}
		if err != nil {
			return err
		}
	}
	_, err := w.Write(a.mem)
	return err
}

// close drops the answer's file and then gives its room back, so the room never counts a file that is still on disk.
func (a *spooledAnswer) close() {
	if a.f != nil {
		_ = a.f.Close()
		if a.named {
			_ = dir.RemoveFile(a.f.Name())
		}
		a.spool.left.Add(a.size)
		if a.partly {
			spoolPartial.Inc()
		} else {
			spoolFile.Inc()
		}
	} else if !a.noFile && len(a.mem) >= jsonstream.FlushThreshold {
		spoolNoRoom.Inc() // it asked for a file at every write and the room or the memory never had it
	}
}
