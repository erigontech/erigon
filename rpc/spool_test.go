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
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shirou/gopsutil/v4/disk"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/race"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

// spooledBytes is what a holds: the file part, then the memory part.
func spooledBytes(t *testing.T, a *spooledAnswer) []byte {
	var b []byte
	if a.f != nil {
		info, err := a.f.Stat()
		assert.NoError(t, err) // also called off the test goroutine
		assert.Equal(t, a.size, info.Size(), "a socket is sent the file to its end")
		b, err = io.ReadAll(io.NewSectionReader(a.f, 0, a.size))
		assert.NoError(t, err)
	}
	return append(b, bytes.Join(a.mem, nil)...)
}

// spoolCounts is how many answers the spool counted so far, by what became of them.
func spoolCounts() map[metrics.Counter]uint64 {
	return map[metrics.Counter]uint64{
		spoolFile: spoolFile.GetValueUint64(), spoolPartial: spoolPartial.GetValueUint64(),
		spoolNoRoom: spoolNoRoom.GetValueUint64(), spoolNoDisk: spoolNoDisk.GetValueUint64(),
	}
}

// waitSpoolCounts waits until the spool has counted want: an answer is counted after it is sent.
func waitSpoolCounts(t *testing.T, want map[metrics.Counter]uint64) {
	t.Helper()
	require.Eventually(t, func() bool { return assert.ObjectsAreEqual(want, spoolCounts()) }, 10*time.Second, time.Millisecond, "spool counts")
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
		counted     metrics.Counter
	}{
		{"free space below the limit", t.TempDir(), 1 << 62, 1 << 20, spoolNoDisk},
		{"free space below the limit and room", t.TempDir(), free / 4 * 3, free / 2, spoolNoDisk},
		{"dir is a file", notDir, 1 << 30, 1 << 30, spoolNoDisk},
		{"limit 0", t.TempDir(), 0, 0, spoolNoRoom},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spool := newTestSpool(tt.dir, tt.room)
			spool.limit = tt.limit
			counts := spoolCounts()
			a := &spooledAnswer{spool: spool}
			for i := range 2 { // the second write does not ask for a file again
				_, err := a.Write(answer[i*len(answer)/2 : (i+1)*len(answer)/2])
				require.NoError(t, err)
			}
			require.Nil(t, a.f)
			require.Equal(t, string(answer), string(bytes.Join(a.mem, nil)))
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

// An answer asks for a file once, with its first piece: one that found no room then stays in memory even
// if room comes back, and one that got its file is counted when it ends.
func TestSpooledAnswerAsksOnce(t *testing.T) {
	piece := bytes.Repeat([]byte("ab"), jsonstream.FlushThreshold/2)
	exact := &spooledAnswer{spool: newTestSpool(t.TempDir(), int64(len(piece)))}
	_, err := exact.Write(piece)
	require.NoError(t, err)
	require.NotNil(t, exact.f, "room for exactly the piece is room")
	exact.close()
	spool := newTestSpool(t.TempDir(), int64(len(piece))-1)
	counts := spoolCounts()
	late := &spooledAnswer{spool: spool}
	_, err = late.Write(piece)
	require.NoError(t, err)
	spool.left.Store(1 << 20) // another answer ends and frees room
	_, err = late.Write(piece)
	require.NoError(t, err)
	require.Nil(t, late.f)
	require.Len(t, late.mem, 2)
	require.Equal(t, string(piece)+string(piece), string(spooledBytes(t, late)))

	a := &spooledAnswer{spool: spool}
	for range 2 {
		_, err = a.Write(piece)
		require.NoError(t, err)
	}
	require.NotNil(t, a.f)
	require.Nil(t, a.mem)
	require.Equal(t, string(piece)+string(piece), string(spooledBytes(t, a)))
	require.Equal(t, int64(1<<20-2*len(piece)), spool.left.Load())
	require.Equal(t, counts, spoolCounts()) // counted when it ends, once it is known where all of it went
	a.close()
	counts[spoolFile]++
	require.Equal(t, counts, spoolCounts())
	late.close()
	counts[spoolNoRoom]++
	require.Equal(t, counts, spoolCounts())
	require.Equal(t, int64(1<<20), spool.left.Load())
}

// A connection that fails in the part held in memory ends the copy with its error.
func TestSpooledAnswerWriteToError(t *testing.T) {
	a := &spooledAnswer{mem: [][]byte{[]byte("ab"), []byte("cd"), []byte("ef")}}
	var got bytes.Buffer
	failed := errors.New("gone")
	err := a.writeTo(writerFunc(func(p []byte) (int, error) {
		if got.Len() > 0 {
			return 0, failed
		}
		return got.Write(p)
	}))
	require.ErrorIs(t, err, failed)
	require.Equal(t, "ab", got.String())
}

type writerFunc func(p []byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// What a failing file does not take stays in memory, and its room is given back. A file that took
// nothing counts as no disk, not as a partial answer.
func TestSpooledAnswerWriteError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "answer")
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	readOnly, err := os.Open(path)
	require.NoError(t, err)
	files := map[metrics.Counter]*os.File{spoolNoDisk: readOnly}
	if runtime.GOOS != "windows" { // a failed pipe write need not report there what the pipe took
		r, w, err := os.Pipe()
		require.NoError(t, err)
		go func() {
			_, _ = r.Read(make([]byte, 1)) // the pipe has taken a part of the piece, which is larger than its buffer
			_ = r.Close()
		}()
		files[spoolPartial] = w
	}
	answer := bytes.Repeat([]byte("ab"), 300<<10)
	for counted, f := range files {
		spool := newTestSpool(t.TempDir(), 1<<20)
		counts := spoolCounts()
		a := &spooledAnswer{spool: spool, f: f}
		n, err := a.Write(answer)
		require.NoError(t, err)
		require.Equal(t, len(answer), n)
		_, err = a.Write([]byte("cd"))
		require.NoError(t, err)
		require.Equal(t, string(answer[a.size:])+"cd", string(bytes.Join(a.mem, nil)))
		require.Equal(t, int64(1<<20)-a.size, spool.left.Load())
		a.close()
		require.Equal(t, int64(1<<20), spool.left.Load())
		counts[counted]++
		require.Equal(t, counts, spoolCounts())
	}
}

// An answer that got its file and then lost the room to another answer before its first piece is all
// in memory, and counts as no room.
func TestSpooledAnswerLostRoom(t *testing.T) {
	spool := newTestSpool(t.TempDir(), 1<<20)
	counts := spoolCounts()
	a := &spooledAnswer{spool: spool}
	piece := bytes.Repeat([]byte("ab"), jsonstream.FlushThreshold/2)
	a.create(int64(len(piece)))
	require.NotNil(t, a.f)
	spool.left.Store(0) // another answer takes the room first
	for range 2 {
		_, err := a.Write(piece)
		require.NoError(t, err)
	}
	require.Zero(t, a.size)
	require.Nil(t, a.f, "the empty file is kept open")
	require.Equal(t, string(piece)+string(piece), string(spooledBytes(t, a)))
	a.close()
	require.Zero(t, spool.left.Load())
	counts[spoolNoRoom]++
	require.Equal(t, counts, spoolCounts())
}

// A piece that does not fit the room never takes it from an answer written at the same time, whose
// pieces all fit.
func TestSpooledAnswerRoomNotHidden(t *testing.T) {
	const pieces = 20_000
	spool := newTestSpool(t.TempDir(), pieces)
	file := func() *os.File {
		f, err := os.CreateTemp(t.TempDir(), "answer-")
		require.NoError(t, err)
		t.Cleanup(func() { f.Close() })
		return f
	}
	fits, tooBig := &spooledAnswer{spool: spool, f: file()}, &spooledAnswer{spool: spool, f: file()}
	var done atomic.Bool
	var wg sync.WaitGroup
	wg.Go(func() {
		big := make([]byte, pieces+1)
		for !done.Load() {
			tooBig.toFile(big)
		}
	})
	inMemory := 0
	for range pieces {
		inMemory += len(fits.toFile([]byte{'x'}))
	}
	done.Store(true)
	wg.Wait()
	require.Zero(t, inMemory)
	require.Zero(t, tooBig.size)
	require.Equal(t, int64(pieces), fits.size)
	require.Zero(t, spool.left.Load())
}

// An answer copied from its file to a writer that is not the socket, as a WS message is, takes its
// buffer from the pool: no new one for each answer.
func TestSpooledAnswerWriteToPooledBuffer(t *testing.T) {
	spool := newTestSpool(t.TempDir(), 1<<20)
	a := &spooledAnswer{spool: spool}
	defer a.close()
	answer := bytes.Repeat([]byte("ab"), jsonstream.FlushThreshold)
	_, err := a.Write(answer)
	require.NoError(t, err)
	require.Equal(t, int64(len(answer)), a.size)
	var largest, total int
	w := writerFunc(func(p []byte) (int, error) {
		largest = max(largest, len(p))
		total += len(p)
		return len(p), nil
	})
	require.NoError(t, a.writeTo(w)) // warms the pool
	require.Equal(t, jsonstream.FlushThreshold, largest, "the socket is written a threshold at a time")
	require.Equal(t, len(answer), total)
	defer debug.SetGCPercent(debug.SetGCPercent(-1)) // a collection empties the pool
	const runs = 16
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range runs {
		require.NoError(t, a.writeTo(w))
	}
	runtime.ReadMemStats(&after)
	if !race.Enabled { // the race detector drops sync.Pool puts at random
		require.Less(t, (after.TotalAlloc-before.TotalAlloc)/runs, uint64(jsonstream.FlushThreshold/8))
	}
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
	f, err := os.CreateTemp(dir, spoolFilePrefix)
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

// A file that still has its name and cannot be removed keeps its room, since it is still on disk. One that
// is gone already gives it back.
func TestSpooledAnswerKeepsRoomOfFileLeftOnDisk(t *testing.T) {
	spool := newTestSpool(t.TempDir(), 0)
	full := filepath.Join(spool.dir, "full") // a dir with a file in it, which no system removes
	require.NoError(t, os.Mkdir(full, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(full, "file"), nil, 0o600))
	stuck, err := os.Open(full)
	require.NoError(t, err)
	(&spooledAnswer{spool: spool, f: stuck, size: 5, named: true}).close()
	require.Zero(t, spool.left.Load())

	gone, err := os.CreateTemp(spool.dir, spoolFilePrefix)
	require.NoError(t, err)
	require.NoError(t, gone.Close())
	require.NoError(t, dir.RemoveFile(gone.Name()))
	(&spooledAnswer{spool: spool, f: gone, size: 5, named: true}).close()
	require.Equal(t, int64(5), spool.left.Load())
}

// A piece the stream offers to give away stays in memory as it is where the room cannot take it, and is left
// to the stream where the file takes it. Any other piece is copied.
func TestSpooledAnswerKeepsOwnedPiece(t *testing.T) {
	a := &spooledAnswer{spool: newTestSpool(t.TempDir(), 0)}
	defer a.close()
	owned, lent := []byte("owned"), []byte("lent")
	require.True(t, a.WriteOwned(owned))
	_, err := a.Write(lent)
	require.NoError(t, err)
	require.Same(t, &owned[0], &a.mem[0][0])
	require.NotSame(t, &lent[0], &a.mem[1][0])
	require.Equal(t, "ownedlent", string(spooledBytes(t, a)))

	short := make([]byte, 8, 16) // half of its buffer: copied, so it does not hold the rest
	require.False(t, a.WriteOwned(short))
	require.NotSame(t, &short[0], &a.mem[2][0])

	onDisk := &spooledAnswer{spool: newTestSpool(t.TempDir(), 1<<20)}
	defer onDisk.close()
	require.False(t, onDisk.WriteOwned(make([]byte, jsonstream.FlushThreshold)))
	require.Empty(t, onDisk.mem)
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
	require.Len(t, a.mem, 2)
}
