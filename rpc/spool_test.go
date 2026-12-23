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
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/shirou/gopsutil/v4/disk"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

// spooledBytes is what a holds: the file part, then the memory part.
func spooledBytes(t *testing.T, a *spooledAnswer) []byte {
	var b []byte
	if a.f != nil {
		var err error
		b, err = io.ReadAll(io.NewSectionReader(a.f, 0, a.size))
		assert.NoError(t, err) // also called off the test goroutine
	}
	return append(b, a.mem...)
}

// spoolCounts is how many answers the spool counted so far, by what became of them.
func spoolCounts() map[metrics.Counter]uint64 {
	return map[metrics.Counter]uint64{
		spoolFile: spoolFile.GetValueUint64(), spoolPartial: spoolPartial.GetValueUint64(),
		spoolNoRoom: spoolNoRoom.GetValueUint64(), spoolNoDisk: spoolNoDisk.GetValueUint64(),
	}
}

func newTestSpool(dir string, room int64) *answerSpool {
	s := &answerSpool{dir: dir, limit: room}
	s.left.Store(room)
	return s
}

// Answers written at the same time never hold more than the room on disk, and give it all back.
func TestSpooledAnswerRoom(t *testing.T) {
	const room = 1 << 20
	spool := newTestSpool(t.TempDir(), room)
	counts := spoolCounts()
	answer := bytes.Repeat([]byte("0123456789abcdef"), 32<<10) // 512 KiB: 16 answers ask 8 times the room
	const piece = 64 << 10
	var onDisk, peak atomic.Int64
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			a := &spooledAnswer{spool: spool}
			defer a.close()
			for i := 0; i < len(answer); i += piece {
				before := a.size
				n, err := a.Write(answer[i : i+piece])
				assert.NoError(t, err)
				assert.Equal(t, piece, n)
				now := onDisk.Add(a.size - before)
				for p := peak.Load(); now > p && !peak.CompareAndSwap(p, now); p = peak.Load() {
				}
				runtime.Gosched()
			}
			assert.Equal(t, string(answer), string(spooledBytes(t, a)))
			onDisk.Add(-a.size)
		})
	}
	wg.Wait()
	require.LessOrEqual(t, peak.Load(), int64(room))
	require.Equal(t, int64(room), spool.left.Load())
	var counted uint64
	for c, n := range spoolCounts() {
		counted += n - counts[c]
	}
	require.EqualValues(t, 16, counted) // each answer once, whatever became of it
}

// A file starts only while the Go runtime has memory left under its limit for the spool's bytes on disk
// and the answer; without it the answer stays in memory and counts as one that found no room.
func TestSpooledAnswerNeedsMemory(t *testing.T) {
	const limit, left = 64 << 20, 16 << 20
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(math.MaxInt64))
	require.EqualValues(t, math.MaxInt64, goMemoryLeft()) // no limit never keeps an answer off the disk
	// Memory given back to the OS is not in use: with some given back, the limit is what Go holds now and left more.
	runtime.KeepAlive(make([]byte, 4*left))
	debug.FreeOSMemory()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	require.Greater(t, m.HeapReleased, uint64(2*left))
	debug.SetMemoryLimit(int64(m.Sys-m.HeapReleased) + left)
	answer := bytes.Repeat([]byte("ab"), 300<<10)
	for _, tt := range []struct {
		name    string
		onDisk  int64
		file    bool
		counted metrics.Counter
	}{
		{"the answer fits in the memory left", 0, true, spoolFile},
		{"the spool's bytes on disk and the answer do not", limit / 2, false, spoolNoRoom},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spool := newTestSpool(t.TempDir(), limit-tt.onDisk)
			spool.limit = limit
			counts := spoolCounts()
			a := &spooledAnswer{spool: spool}
			_, err := a.Write(answer)
			require.NoError(t, err)
			require.Equal(t, tt.file, a.f != nil)
			require.Equal(t, string(answer), string(spooledBytes(t, a)))
			a.close()
			require.Equal(t, limit-tt.onDisk, spool.left.Load())
			counts[tt.counted]++
			require.Equal(t, counts, spoolCounts())
		})
	}
}

// The spool keeps an answer in memory when the disk would go below the limit free with all its room
// in use, when its dir cannot hold a file, and when the limit is 0.
func TestSpooledAnswerNoFile(t *testing.T) {
	notDir := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(notDir, nil, 0o600))
	usage, err := disk.Usage(t.TempDir())
	require.NoError(t, err)
	free := int64(usage.Free)
	answer := bytes.Repeat([]byte("ab"), 300<<10)
	for _, tt := range []struct {
		name        string
		dir         string
		limit, room int64
		size        int
		counted     metrics.Counter
	}{
		{"free space below the limit", t.TempDir(), 1 << 62, 1 << 20, len(answer), spoolNoDisk},
		{"free space below the limit and room", t.TempDir(), free / 4 * 3, free / 2, len(answer), spoolNoDisk},
		{"dir is a file", notDir, 1 << 30, 1 << 30, len(answer), spoolNoDisk},
		{"limit 0", t.TempDir(), 0, 0, len(answer), spoolNoRoom},
		{"limit 0, an answer of exactly the threshold", t.TempDir(), 0, 0, jsonstream.FlushThreshold, spoolNoRoom},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spool := newTestSpool(tt.dir, tt.room)
			spool.limit = tt.limit
			counts := spoolCounts()
			a := &spooledAnswer{spool: spool}
			answer := answer[:tt.size]
			for i := range 2 { // the second write asks for a file again only if the first found no room
				_, err := a.Write(answer[i*len(answer)/2 : (i+1)*len(answer)/2])
				require.NoError(t, err)
			}
			require.Nil(t, a.f)
			require.Equal(t, string(answer), string(a.mem))
			a.close()
			require.Equal(t, tt.room, spool.left.Load())
			counts[tt.counted]++
			require.Equal(t, counts, spoolCounts())
		})
	}
}

// Once a part of an answer is in memory, later parts follow it there even if room comes back.
func TestSpooledAnswerKeepsOrder(t *testing.T) {
	const piece = 256 << 10
	spool := newTestSpool(t.TempDir(), piece+piece/2)
	counts := spoolCounts()
	a := &spooledAnswer{spool: spool}
	var answer []byte
	for i := range 3 {
		p := bytes.Repeat([]byte{'a' + byte(i)}, piece)
		answer = append(answer, p...)
		_, err := a.Write(p)
		require.NoError(t, err)
		if i == 1 {
			spool.left.Add(piece) // another answer ends and frees room after the second part went to memory
		}
	}
	require.Equal(t, int64(piece), a.size)
	require.Equal(t, string(answer), string(spooledBytes(t, a)))
	a.close()
	counts[spoolPartial]++
	require.Equal(t, counts, spoolCounts())
}

// An answer stays in memory until it outgrows the stream's buffer, then all of it goes to the file.
func TestSpooledAnswerSmallStaysInMemory(t *testing.T) {
	spool := newTestSpool(t.TempDir(), 1<<20)
	counts := spoolCounts()
	a := &spooledAnswer{spool: spool}
	piece := bytes.Repeat([]byte("ab"), jsonstream.FlushThreshold/8) // four make the threshold
	var answer []byte
	for range 3 {
		answer = append(answer, piece...)
		_, err := a.Write(piece)
		require.NoError(t, err)
		require.Nil(t, a.f)
	}
	require.Equal(t, counts, spoolCounts())
	answer = append(answer, piece...)
	_, err := a.Write(piece)
	require.NoError(t, err)
	require.NotNil(t, a.f)
	require.Nil(t, a.mem)
	require.Equal(t, string(answer), string(spooledBytes(t, a)))
	require.Equal(t, int64(1<<20-len(answer)), spool.left.Load())
	small := &spooledAnswer{spool: spool}
	_, err = small.Write(piece)
	require.NoError(t, err)
	small.close() // an answer that never outgrew the buffer is not counted
	require.Equal(t, counts, spoolCounts())
	a.close() // counted when it ends, once it is known whether the file took all of it
	counts[spoolFile]++
	require.Equal(t, counts, spoolCounts())
}

// What a failing file does not take stays in memory, and its room is given back.
func TestSpooledAnswerWriteError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "answer")
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	f, err := os.Open(path) // read only: every write fails
	require.NoError(t, err)
	spool := newTestSpool(t.TempDir(), 1<<20)
	counts := spoolCounts()
	a := &spooledAnswer{spool: spool, f: f}
	answer := bytes.Repeat([]byte("ab"), 300<<10)
	n, err := a.Write(answer)
	require.NoError(t, err)
	require.Equal(t, len(answer), n)
	require.Equal(t, string(answer), string(spooledBytes(t, a)))
	_, err = a.Write([]byte("cd"))
	require.NoError(t, err)
	require.Equal(t, string(answer)+"cd", string(spooledBytes(t, a)))
	require.Equal(t, int64(1<<20), spool.left.Load())
	a.close()
	require.Equal(t, int64(1<<20), spool.left.Load())
	counts[spoolPartial]++
	require.Equal(t, counts, spoolCounts())
}

// The spool file has no name while it is open where the system allows it, and none after close.
func TestSpooledAnswerFileName(t *testing.T) {
	dir := t.TempDir()
	a := &spooledAnswer{spool: newTestSpool(dir, 1<<20)}
	_, err := a.Write(make([]byte, jsonstream.FlushThreshold))
	require.NoError(t, err)
	require.NotNil(t, a.f)
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	if runtime.GOOS != "windows" { // Windows cannot remove an open file
		require.Empty(t, files)
	}
	a.close()
	require.ErrorIs(t, a.f.Close(), os.ErrClosed)
	files, err = os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, files)

	// A file that still has its name at close, as on Windows, is removed then.
	f, err := os.CreateTemp(dir, "rpc-answer-")
	require.NoError(t, err)
	(&spooledAnswer{spool: newTestSpool(dir, 0), f: f, named: true}).close()
	files, err = os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, files)

	// A file that lost its name at create leaves its old name alone at close: it may be someone else's now.
	if runtime.GOOS != "windows" {
		a = &spooledAnswer{spool: newTestSpool(dir, 1<<20)}
		_, err = a.Write(make([]byte, jsonstream.FlushThreshold))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(a.f.Name(), nil, 0o600))
		a.close()
		_, err = os.Stat(a.f.Name())
		require.NoError(t, err)
	}
}

// An answer whose dir cannot take a file stays in memory to its end, even if the dir comes back.
func TestSpooledAnswerNoFileOnce(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "spool")
	a := &spooledAnswer{spool: newTestSpool(dir, 1<<20)}
	defer a.close()
	piece := make([]byte, jsonstream.FlushThreshold)
	_, err := a.Write(piece)
	require.NoError(t, err)
	require.Nil(t, a.f)
	require.NoError(t, os.Mkdir(dir, 0o700))
	_, err = a.Write(piece)
	require.NoError(t, err)
	require.Nil(t, a.f, "tried the file again")
	require.Len(t, a.mem, 2*len(piece))
}
