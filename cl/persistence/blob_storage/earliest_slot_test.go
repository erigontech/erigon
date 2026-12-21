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

package blob_storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

func requireEarliest(t *testing.T, s DataColumnStorage, want uint64) {
	t.Helper()
	slot, found, err := s.EarliestStoredSlot()
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, want, slot)
}

func writeLoose(t *testing.T, s DataColumnStorage, root common.Hash, slot uint64) {
	t.Helper()
	require.NoError(t, s.WriteColumnSidecars(t.Context(), root, 0, createTestDataColumnSidecar(slot, 0)))
}

func TestEarliestStoredSlotIsTheFirstStoredColumn(t *testing.T) {
	t.Run("loose files", func(t *testing.T) {
		s := newBatchHarness(t, afero.NewMemMapFs()).storage
		writeLoose(t, s, common.Hash{1}, 38_000)
		writeLoose(t, s, common.Hash{2}, 35_123)
		requireEarliest(t, s, 35_123)
	})
	t.Run("packs", func(t *testing.T) {
		s := newBatchHarness(t, afero.NewMemMapFs()).storage
		require.NoError(t, s.WriteColumnSidecarsBatch(t.Context(), common.Hash{1}, batchTestSidecars(38_000, 0, 1)))
		require.NoError(t, s.WriteColumnSidecarsBatch(t.Context(), common.Hash{2}, batchTestSidecars(35_123, 0, 1)))
		requireEarliest(t, s, 35_123)
	})
}

func TestEarliestStoredSlotReadsTheGloasLayout(t *testing.T) {
	s := newBatchHarness(t, afero.NewMemMapFs()).storage
	sidecar := cltypes.NewDataColumnSidecarWithVersion(clparams.GloasVersion)
	sidecar.Slot = 35_123
	require.NoError(t, s.WriteColumnSidecars(t.Context(), common.Hash{1}, 0, sidecar))
	requireEarliest(t, newBatchHarness(t, s.(*dataColumnStorageImpl).fs).storage, 35_123)
}

func TestEarliestStoredSlotFollowsWrites(t *testing.T) {
	s := newBatchHarness(t, afero.NewMemMapFs()).storage
	writeLoose(t, s, common.Hash{1}, 38_000)
	requireEarliest(t, s, 38_000)
	writeLoose(t, s, common.Hash{2}, 35_123)
	requireEarliest(t, s, 35_123)
	writeLoose(t, s, common.Hash{3}, 39_000)
	requireEarliest(t, s, 35_123)
}

func TestEarliestStoredSlotFollowsRemovalsAndPrunes(t *testing.T) {
	s := newBatchHarness(t, afero.NewMemMapFs()).storage
	writeLoose(t, s, common.Hash{1}, 38_000)
	writeLoose(t, s, common.Hash{2}, 35_123)
	requireEarliest(t, s, 35_123)

	require.NoError(t, s.RemoveColumnSidecars(t.Context(), 35_123, common.Hash{2}, 0))
	requireEarliest(t, s, 38_000)

	writeLoose(t, s, common.Hash{3}, 45_500)
	requireEarliest(t, s, 38_000)
	require.NoError(t, s.PruneBelow(40_000))
	requireEarliest(t, s, 45_500)
}

func TestEarliestStoredSlotOfAReopenedStore(t *testing.T) {
	mem := afero.NewMemMapFs()
	s := newBatchHarness(t, mem).storage
	writeLoose(t, s, common.Hash{1}, 38_000)
	writeLoose(t, s, common.Hash{2}, 35_123)
	requireEarliest(t, newBatchHarness(t, mem).storage, 35_123)
}

func TestEarliestStoredSlotDoesNotRescanWithoutChanges(t *testing.T) {
	fs := newCountingFs(afero.NewMemMapFs())
	s := newBatchHarness(t, fs).storage
	writeLoose(t, s, common.Hash{1}, 38_000)
	requireEarliest(t, s, 38_000)

	fs.reset()
	requireEarliest(t, s, 38_000)
	writeLoose(t, s, common.Hash{2}, 49_000)
	require.NoError(t, s.RemoveColumnSidecars(t.Context(), 49_000, common.Hash{2}, 0))
	require.NoError(t, s.PruneBelow(5_000))
	fs.reset()
	requireEarliest(t, s, 38_000)
	require.Zero(t, fs.count(opOpen))
}

type openHookFs struct {
	afero.Fs
	mu     sync.Mutex
	onOpen func(name string)
}

func (f *openHookFs) setOnOpen(fn func(name string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onOpen = fn
}

func (f *openHookFs) Open(name string) (afero.File, error) {
	f.mu.Lock()
	fn := f.onOpen
	f.mu.Unlock()
	if fn != nil {
		fn(name)
	}
	return f.Fs.Open(name)
}

func TestEarliestStoredSlotIsNotLoweredByAWriteThatWasRemovedBeforeItIsRecorded(t *testing.T) {
	s := newBatchHarness(t, afero.NewMemMapFs()).storage.(*dataColumnStorageImpl)
	writeLoose(t, s, common.Hash{1}, 38_000)
	requireEarliest(t, s, 38_000)

	root := common.Hash{2}
	removed := make(chan error, 1)
	remove := func() error { return s.RemoveColumnSidecars(t.Context(), 35_123, root, 0) }
	s.earliest.beforeWritten = func() {
		lock := s.forRoot(root)
		if lock.TryLock() {
			lock.Unlock()
			removed <- remove()
			return
		}
		go func() { removed <- remove() }()
	}
	writeLoose(t, s, root, 35_123)
	select {
	case err := <-removed:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the write was never recorded")
	}

	requireEarliest(t, s, 38_000)
}

func TestEarliestStoredSlotCountsAWriteDuringAScan(t *testing.T) {
	fs := &openHookFs{Fs: afero.NewMemMapFs()}
	s := newBatchHarness(t, fs).storage
	writeLoose(t, s, common.Hash{1}, 38_000)
	fs.setOnOpen(func(name string) {
		if name != "3" {
			return
		}
		fs.setOnOpen(nil)
		writeLoose(t, s, common.Hash{2}, 25_000)
	})

	requireEarliest(t, s, 25_000)
	requireEarliest(t, s, 25_000)
}

func TestEarliestStoredSlotRescansAfterARemovalDuringAScan(t *testing.T) {
	fs := &openHookFs{Fs: afero.NewMemMapFs()}
	s := newBatchHarness(t, fs).storage
	first := common.Hash{1}
	writeLoose(t, s, first, 38_000)
	writeLoose(t, s, common.Hash{2}, 45_500)
	fs.setOnOpen(func(name string) {
		if name != "3/packs" {
			return
		}
		fs.setOnOpen(nil)
		require.NoError(t, s.RemoveColumnSidecars(t.Context(), 38_000, first, 0))
	})

	_, _, err := s.EarliestStoredSlot()
	require.NoError(t, err)
	requireEarliest(t, s, 45_500)
}

// vanishingFs reports the first opened file whose name matches as already removed.
type vanishingFs struct {
	afero.Fs
	match func(name string) bool
	done  bool
}

func (f *vanishingFs) Open(name string) (afero.File, error) {
	if !f.done && f.match != nil && f.match(name) {
		f.done = true
		return nil, os.ErrNotExist
	}
	return f.Fs.Open(name)
}

func TestEarliestStoredSlotCountsAPackThatVanishedBeforeItIsOpenedAsAbsent(t *testing.T) {
	fs := &vanishingFs{Fs: afero.NewMemMapFs()}
	s := newBatchHarness(t, fs).storage
	require.NoError(t, s.WriteColumnSidecarsBatch(t.Context(), common.Hash{1}, batchTestSidecars(35_123, 0, 1)))
	fs.match = func(name string) bool { return strings.HasSuffix(name, packSuffix) }

	_, found, err := s.EarliestStoredSlot()
	require.NoError(t, err)
	require.False(t, found)
}

func TestEarliestStoredSlotCountsALooseColumnThatVanishedBeforeItIsOpenedAsAbsent(t *testing.T) {
	fs := &vanishingFs{Fs: afero.NewMemMapFs()}
	s := newBatchHarness(t, fs).storage
	writeLoose(t, s, common.Hash{1}, 35_123)
	fs.match = func(name string) bool { return strings.HasSuffix(name, "_0") }

	_, found, err := s.EarliestStoredSlot()
	require.NoError(t, err)
	require.False(t, found)
}

func TestEarliestStoredSlotPagesThroughManyUnpeekableEntries(t *testing.T) {
	mem := afero.NewMemMapFs()
	s := newBatchHarness(t, mem).storage
	writeLoose(t, s, common.Hash{0xff}, 35_123)
	for i := range 3 * listBatch {
		require.NoError(t, afero.WriteFile(mem, fmt.Sprintf("3/%064x_0%s", i, tmpSuffix), []byte{1}, 0o644))
	}
	requireEarliest(t, newBatchHarness(t, mem).storage, 35_123)
}

type openFailingOnceFs struct {
	afero.Fs
	match  func(name string) bool
	armed  bool
	always bool
}

func (f *openFailingOnceFs) Open(name string) (afero.File, error) {
	if f.armed && f.match(name) {
		f.armed = f.always
		return nil, os.ErrPermission
	}
	return f.Fs.Open(name)
}

// requireIncompleteThenRetried expects the first call to return provisional, the calls up to the rescan
// period to repeat it, and a rescan within the period to return want.
func requireIncompleteThenRetried(t *testing.T, s DataColumnStorage, provisional, want uint64) {
	t.Helper()
	requireEarliest(t, s, provisional)
	for range earliestRescanCalls - 1 {
		requireEarliest(t, s, provisional)
	}
	requireEarliest(t, s, want)
}

func TestEarliestStoredSlotRetriesAfterALooseColumnFailsToOpen(t *testing.T) {
	first := common.Hash{1}
	fs := &openFailingOnceFs{Fs: afero.NewMemMapFs(), match: func(name string) bool {
		return strings.HasPrefix(name, "3/"+first.String()) && strings.HasSuffix(name, "_0")
	}}
	s := newBatchHarness(t, fs).storage
	writeLoose(t, s, first, 35_123)
	writeLoose(t, s, common.Hash{2}, 38_000)
	fs.armed = true

	requireIncompleteThenRetried(t, s, 38_000, 35_123)
}

func TestEarliestStoredSlotRetriesAfterABucketFailsToOpen(t *testing.T) {
	fs := &openFailingOnceFs{Fs: afero.NewMemMapFs(), match: func(name string) bool { return name == "3" }}
	s := newBatchHarness(t, fs).storage
	writeLoose(t, s, common.Hash{1}, 35_123)
	writeLoose(t, s, common.Hash{2}, 45_500)
	fs.armed = true

	requireIncompleteThenRetried(t, s, 45_500, 35_123)
}

func TestEarliestStoredSlotRetriesAfterAReadError(t *testing.T) {
	t.Run("loose file", func(t *testing.T) {
		fs := &readFailingOnceFs{Fs: afero.NewMemMapFs(), match: func(name string) bool {
			return strings.HasPrefix(name, "3/") && strings.HasSuffix(name, "_0")
		}}
		s := newBatchHarness(t, fs).storage
		writeLoose(t, s, common.Hash{1}, 35_123)
		writeLoose(t, s, common.Hash{2}, 45_500)
		fs.armed = true

		requireIncompleteThenRetried(t, s, 45_500, 35_123)
	})
	t.Run("pack frame", func(t *testing.T) {
		fs := &readFailingOnceFs{Fs: afero.NewMemMapFs(), match: func(name string) bool { return strings.HasSuffix(name, packSuffix) && strings.HasPrefix(name, "3/") }}
		s := newBatchHarness(t, fs).storage
		require.NoError(t, s.WriteColumnSidecarsBatch(t.Context(), common.Hash{1}, batchTestSidecars(35_123, 0, 1)))
		require.NoError(t, s.WriteColumnSidecarsBatch(t.Context(), common.Hash{2}, batchTestSidecars(45_500, 0, 1)))
		fs.armed = true
		fs.skipReads = 2

		requireIncompleteThenRetried(t, s, 45_500, 35_123)
	})
}

func TestEarliestStoredSlotDoesNotRescanAPersistentlyUnreadableBucketOnEveryCall(t *testing.T) {
	mem := afero.NewMemMapFs()
	require.NoError(t, mem.MkdirAll("2", 0o755))
	fs := newCountingFs(openFailingFs{Fs: mem, name: "2"})
	s := newBatchHarness(t, fs).storage
	for i := range 200 {
		writeLoose(t, s, common.Hash{byte(i), 1}, 35_123)
	}

	requireEarliest(t, s, 35_123)
	for range earliestRescanCalls - 1 {
		fs.reset()
		requireEarliest(t, s, 35_123)
		require.Zero(t, fs.count(opOpen))
	}
	fs.reset()
	requireEarliest(t, s, 35_123)
	require.NotZero(t, fs.count(opOpen))
}

func requireNoRescanFor(t *testing.T, s DataColumnStorage, fs *countingFs, want uint64) {
	t.Helper()
	for range 2 * earliestRescanCalls {
		fs.reset()
		requireEarliest(t, s, want)
		require.Zero(t, fs.count(opOpen))
	}
}

func TestEarliestStoredSlotDoesNotCountAVanishedLooseColumnAsIncomplete(t *testing.T) {
	first := common.Hash{1}
	vanishing := &vanishingFs{Fs: afero.NewMemMapFs()}
	fs := newCountingFs(vanishing)
	s := newBatchHarness(t, fs).storage
	writeLoose(t, s, first, 35_123)
	writeLoose(t, s, common.Hash{2}, 36_000)
	vanishing.match = func(name string) bool {
		return strings.HasPrefix(name, "3/"+first.String()) && strings.HasSuffix(name, "_0")
	}

	requireEarliest(t, s, 36_000)
	requireNoRescanFor(t, s, fs, 36_000)
}

func TestEarliestStoredSlotDoesNotCountUndecodableFilesAsIncomplete(t *testing.T) {
	mem := afero.NewMemMapFs()
	fs := newCountingFs(mem)
	s := newBatchHarness(t, fs).storage
	writeLoose(t, s, common.Hash{1}, 35_123)
	badSnappy := append([]byte{5}, make([]byte, 12)...)
	for i := range badSnappy[1:] {
		badSnappy[1+i] = 0xff
	}
	require.NoError(t, afero.WriteFile(mem, "3/"+common.Hash{2}.String()+"_0", badSnappy, 0o644))
	require.NoError(t, afero.WriteFile(mem, "3/"+common.Hash{3}.String()+"_0", nil, 0o644))

	requireEarliest(t, s, 35_123)
	requireNoRescanFor(t, s, fs, 35_123)
}

func TestEarliestStoredSlotCachesAScanThatEndsInAnError(t *testing.T) {
	mem := afero.NewMemMapFs()
	failing := &openFailingOnceFs{Fs: mem, always: true, match: func(name string) bool {
		return strings.HasPrefix(name, "3/") && strings.HasSuffix(name, "_0")
	}}
	fs := newCountingFs(failing)
	s := newBatchHarness(t, fs).storage
	for i := range 50 {
		writeLoose(t, s, common.Hash{byte(i), 1}, 35_123)
	}
	failing.armed = true

	_, _, err := s.EarliestStoredSlot()
	require.ErrorIs(t, err, os.ErrPermission)
	for range earliestRescanCalls - 1 {
		fs.reset()
		_, found, err := s.EarliestStoredSlot()
		require.ErrorIs(t, err, os.ErrPermission)
		require.False(t, found)
		require.Zero(t, fs.count(opOpen))
	}
	fs.reset()
	_, _, err = s.EarliestStoredSlot()
	require.ErrorIs(t, err, os.ErrPermission)
	require.NotZero(t, fs.count(opOpen))

	require.NoError(t, s.WriteColumnSidecars(t.Context(), common.Hash{0xaa}, 1, createTestDataColumnSidecar(36_000, 1)))
	requireEarliest(t, s, 36_000)
}

func TestEarliestStoredSlotRetriesAfterAPackDirectoryFailsToOpen(t *testing.T) {
	newStore := func(t *testing.T) (*openFailingOnceFs, DataColumnStorage) {
		fs := &openFailingOnceFs{Fs: afero.NewMemMapFs(), match: func(name string) bool { return name == "3/packs" }}
		s := newBatchHarness(t, fs).storage
		require.NoError(t, s.WriteColumnSidecarsBatch(t.Context(), common.Hash{1}, batchTestSidecars(35_123, 0, 1)))
		return fs, s
	}
	t.Run("a later column elsewhere", func(t *testing.T) {
		fs, s := newStore(t)
		writeLoose(t, s, common.Hash{2}, 45_500)
		fs.armed = true

		requireIncompleteThenRetried(t, s, 45_500, 35_123)
	})
	t.Run("the only holder", func(t *testing.T) {
		fs, s := newStore(t)
		fs.armed, fs.always = true, true

		_, found, err := s.EarliestStoredSlot()
		require.ErrorIs(t, err, os.ErrPermission)
		require.False(t, found)
	})
}

func TestEarliestStoredSlotIgnoresAColumnWhoseSlotIsOutsideItsBucket(t *testing.T) {
	mem := afero.NewMemMapFs()
	s := newBatchHarness(t, mem).storage
	misplacedRoot := common.Hash{1}
	writeLoose(t, s, misplacedRoot, 5_000)
	_, file := s.(*dataColumnStorageImpl).path(5_000, misplacedRoot, 0)
	require.NoError(t, mem.MkdirAll("3", 0o755))
	require.NoError(t, mem.Rename(file, "3/"+path.Base(file)))
	writeLoose(t, s, common.Hash{2}, 35_123)

	requireEarliest(t, newBatchHarness(t, mem).storage, 35_123)
}

func TestEarliestStoredSlotPeeksLaterFramesOfAPackWhoseFirstFrameIsDamaged(t *testing.T) {
	const slot = 35_123
	mem := afero.NewMemMapFs()
	root := common.Hash{1}
	require.NoError(t, newBatchHarness(t, mem).storage.WriteColumnSidecarsBatch(t.Context(), root, batchTestSidecars(slot, 0, 1)))
	frames := packFrames(t, mem, slot, root, 128)
	data, err := afero.ReadFile(mem, testPackFile(slot, root))
	require.NoError(t, err)
	data[frames[0].off+uint64(frames[0].n)/2] ^= 0xff
	require.NoError(t, afero.WriteFile(mem, testPackFile(slot, root), data, 0o644))

	requireEarliest(t, newBatchHarness(t, mem).storage, slot)
}

// readFailingOnceFs fails every Read and ReadAt, after skipReads reads succeeded, of the first matching file
// opened while armed.
type readFailingOnceFs struct {
	afero.Fs
	match     func(name string) bool
	armed     bool
	skipReads int
	mu        sync.Mutex
}

func (f *readFailingOnceFs) Open(name string) (afero.File, error) {
	fh, err := f.Fs.Open(name)
	if err != nil || !f.match(name) {
		return fh, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.armed {
		return fh, nil
	}
	f.armed = false
	return &failingReadFile{File: fh, skip: f.skipReads}, nil
}

type failingReadFile struct {
	afero.File
	skip int
}

func (f *failingReadFile) fail() bool {
	if f.skip > 0 {
		f.skip--
		return false
	}
	return true
}

func (f *failingReadFile) Read(p []byte) (int, error) {
	if f.fail() {
		return 0, syscall.EIO
	}
	return f.File.Read(p)
}

func (f *failingReadFile) ReadAt(p []byte, off int64) (int, error) {
	if f.fail() {
		return 0, syscall.EIO
	}
	return f.File.ReadAt(p, off)
}

func requireScansAtMostOncePerPeriod(t *testing.T, s DataColumnStorage, fs *countingFs, floor, want uint64, wantErr error) {
	t.Helper()
	scans := 0
	for range earliestRescanCalls {
		_ = s.PruneBelow(floor)
		fs.reset()
		slot, _, err := s.EarliestStoredSlot()
		if wantErr != nil {
			require.ErrorIs(t, err, wantErr)
		} else {
			require.NoError(t, err)
			require.Equal(t, want, slot)
		}
		if fs.count(opOpen) > 0 {
			scans++
		}
	}
	require.LessOrEqual(t, scans, 2)
}

func TestEarliestStoredSlotDoesNotRescanAPersistentErrorOnEveryPrune(t *testing.T) {
	fs := newCountingFs(openFailingFs{Fs: afero.NewMemMapFs(), name: "3"})
	s := newBatchHarness(t, fs).storage
	for i := range 50 {
		writeLoose(t, s, common.Hash{byte(i), 1}, 35_123)
	}
	requireScansAtMostOncePerPeriod(t, s, fs, 15_000, 0, os.ErrPermission)
}

func TestEarliestStoredSlotDoesNotRescanOnEveryFailedPrune(t *testing.T) {
	mem := afero.NewMemMapFs()
	rm := newRemoveAllFailingFs(mem)
	rm.failOn["3"] = syscall.EPERM
	fs := newCountingFs(rm)
	s := newBatchHarness(t, fs).storage
	writeLoose(t, s, common.Hash{1}, 35_123)
	writeLoose(t, s, common.Hash{2}, 45_500)
	requireScansAtMostOncePerPeriod(t, s, fs, 40_000, 35_123, nil)
}

func requireUndecodableFileIsNotIncomplete(t *testing.T, content func(t *testing.T, s DataColumnStorage, mem afero.Fs) []byte) {
	t.Helper()
	mem := afero.NewMemMapFs()
	fs := newCountingFs(mem)
	s := newBatchHarness(t, fs).storage
	writeLoose(t, s, common.Hash{1}, 35_123)
	require.NoError(t, afero.WriteFile(mem, "3/"+common.Hash{2}.String()+"_0", content(t, s, mem), 0o644))

	requireEarliest(t, s, 35_123)
	requireNoRescanFor(t, s, fs, 35_123)
}

func writtenLooseFile(t *testing.T, s DataColumnStorage, mem afero.Fs) []byte {
	t.Helper()
	writeLoose(t, s, common.Hash{9}, 36_000)
	_, file := s.(*dataColumnStorageImpl).path(36_000, common.Hash{9}, 0)
	data, err := afero.ReadFile(mem, file)
	require.NoError(t, err)
	return data
}

func TestEarliestStoredSlotDoesNotCountAStreamShorterThanTheSlotPrefixAsIncomplete(t *testing.T) {
	requireUndecodableFileIsNotIncomplete(t, func(t *testing.T, _ DataColumnStorage, _ afero.Fs) []byte {
		var buf bytes.Buffer
		buf.WriteByte(10)
		w := snappy.NewBufferedWriter(&buf)
		_, err := w.Write(make([]byte, 10))
		require.NoError(t, err)
		require.NoError(t, w.Close())
		return buf.Bytes()
	})
}

func TestEarliestStoredSlotDoesNotCountACorruptSnappyChecksumAsIncomplete(t *testing.T) {
	requireUndecodableFileIsNotIncomplete(t, func(t *testing.T, s DataColumnStorage, mem afero.Fs) []byte {
		data := writtenLooseFile(t, s, mem)
		_, varintLen := binary.Uvarint(data)
		data[varintLen+10+4] ^= 0xff
		return data
	})
}

func TestEarliestStoredSlotDoesNotCountAnOverlongVarintAsIncomplete(t *testing.T) {
	requireUndecodableFileIsNotIncomplete(t, func(*testing.T, DataColumnStorage, afero.Fs) []byte {
		return bytes.Repeat([]byte{0xff}, 10)
	})
}

func TestEarliestStoredSlotRetriesAfterTheStoreRootFailsToOpen(t *testing.T) {
	fs := &openFailingOnceFs{Fs: afero.NewMemMapFs(), match: func(name string) bool { return name == "." }}
	s := newBatchHarness(t, fs).storage
	writeLoose(t, s, common.Hash{1}, 35_123)
	fs.armed = true

	_, _, err := s.EarliestStoredSlot()
	require.ErrorIs(t, err, os.ErrPermission)
	for range earliestRescanCalls - 1 {
		_, _, err := s.EarliestStoredSlot()
		require.ErrorIs(t, err, os.ErrPermission)
	}
	requireEarliest(t, s, 35_123)
}

func TestEarliestStoredSlotIsNotRescannedByRemovingAColumnThatIsNotStored(t *testing.T) {
	fs := newCountingFs(afero.NewMemMapFs())
	s := newBatchHarness(t, fs).storage
	writeLoose(t, s, common.Hash{1}, 35_123)
	writeLoose(t, s, common.Hash{2}, 38_000)
	requireEarliest(t, s, 35_123)

	fs.reset()
	for range earliestRescanCalls {
		require.NoError(t, s.RemoveColumnSidecars(t.Context(), 35_123, common.Hash{1}, 5))
		requireEarliest(t, s, 35_123)
	}
	require.NotContains(t, fs.paths(opOpen), "3")

	require.NoError(t, s.RemoveColumnSidecars(t.Context(), 35_123, common.Hash{1}, 0))
	requireEarliest(t, s, 38_000)
}

func TestEarliestStoredSlotFollowsARemovalThatFailedAfterDeletingAColumn(t *testing.T) {
	rm := newRemoveFailingFs(afero.NewMemMapFs())
	s := newBatchHarness(t, rm).storage
	root := common.Hash{1}
	writeLoose(t, s, root, 35_123)
	writeLoose(t, s, common.Hash{2}, 38_000)
	requireEarliest(t, s, 35_123)

	_, failing := s.(*dataColumnStorageImpl).path(35_123, root, 1)
	rm.failOn[failing] = syscall.EPERM
	require.Error(t, s.RemoveColumnSidecars(t.Context(), 35_123, root, 0, 1))
	requireEarliest(t, s, 38_000)
}

func writeThreeBuckets(t *testing.T, s DataColumnStorage) {
	t.Helper()
	writeLoose(t, s, common.Hash{1}, 35_123)
	writeLoose(t, s, common.Hash{2}, 45_500)
	writeLoose(t, s, common.Hash{3}, 55_500)
}

func TestEarliestStoredSlotRescansAfterAFailedPruneRemovedTheCachedBucket(t *testing.T) {
	rm := newRemoveAllFailingFs(afero.NewMemMapFs())
	rm.failOn["5"] = syscall.EPERM
	s := newBatchHarness(t, rm).storage
	writeThreeBuckets(t, s)
	requireEarliest(t, s, 35_123)

	require.Error(t, s.PruneBelow(60_000))
	var last uint64
	for range earliestRescanCalls + 1 {
		last, _, _ = s.EarliestStoredSlot()
	}
	require.Equal(t, uint64(55_500), last)
}

func TestEarliestStoredSlotRescansAfterAFailedPruneDuringAScan(t *testing.T) {
	rm := newRemoveAllFailingFs(afero.NewMemMapFs())
	rm.failOn["5"] = syscall.EPERM
	fs := &openHookFs{Fs: rm}
	s := newBatchHarness(t, fs).storage
	writeThreeBuckets(t, s)
	fs.setOnOpen(func(name string) {
		if name != "3/packs" {
			return
		}
		fs.setOnOpen(nil)
		require.Error(t, s.PruneBelow(60_000))
	})

	_, _, err := s.EarliestStoredSlot()
	require.NoError(t, err)
	requireEarliest(t, s, 55_500)
}

func TestEarliestStoredSlotTreatsABucketThatVanishedBeforeItIsOpenedAsAbsent(t *testing.T) {
	fs := &vanishingFs{Fs: afero.NewMemMapFs()}
	s := newBatchHarness(t, fs).storage
	writeLoose(t, s, common.Hash{1}, 35_123)
	fs.match = func(name string) bool { return name == "3" }

	_, found, err := s.EarliestStoredSlot()
	require.NoError(t, err)
	require.False(t, found)
}

func TestEarliestStoredSlotReadsThePreGloasLayoutWithTheLongInclusionProof(t *testing.T) {
	mem := afero.NewMemMapFs()
	s := newBatchHarness(t, mem).storage
	legacy := createTestDataColumnSidecar(35_123, 1)
	legacy.KzgCommitmentsInclusionProof = solid.NewHashVector(cltypes.CommitmentBranchSize)
	require.NoError(t, s.WriteColumnSidecars(t.Context(), common.Hash{1}, 1, legacy))
	requireEarliest(t, newBatchHarness(t, mem).storage, 35_123)
}

func TestEarliestStoredSlotPeeksALaterFileOfARootWhoseFirstFileIsDamaged(t *testing.T) {
	mem := afero.NewMemMapFs()
	s := newBatchHarness(t, mem).storage
	root := common.Hash{1}
	require.NoError(t, s.WriteColumnSidecars(t.Context(), root, 0, createTestDataColumnSidecar(35_123, 0)))
	require.NoError(t, s.WriteColumnSidecars(t.Context(), root, 1, createTestDataColumnSidecar(35_123, 1)))
	writeLoose(t, s, common.Hash{2}, 38_000)
	_, file := s.(*dataColumnStorageImpl).path(35_123, root, 0)
	require.NoError(t, afero.WriteFile(mem, file, bytes.Repeat([]byte{0xff}, 10), 0o644))

	requireEarliest(t, newBatchHarness(t, mem).storage, 35_123)
}

func TestEarliestStoredSlotRetriesAfterTheStoreRootFailsDuringAScanThatSawAWrite(t *testing.T) {
	fs := &rootFailHookFs{Fs: afero.NewMemMapFs()}
	s := newBatchHarness(t, fs).storage
	writeLoose(t, s, common.Hash{1}, 35_123)
	fs.hook = func() { writeLoose(t, s, common.Hash{2}, 45_500) }

	requireEarliest(t, s, 45_500)
	for range earliestRescanCalls {
		_, _, err := s.EarliestStoredSlot()
		require.NoError(t, err)
	}
	requireEarliest(t, s, 35_123)
}

type rootFailHookFs struct {
	afero.Fs
	hook func()
}

func (f *rootFailHookFs) Open(name string) (afero.File, error) {
	if name == "." && f.hook != nil {
		hook := f.hook
		f.hook = nil
		hook()
		return nil, os.ErrPermission
	}
	return f.Fs.Open(name)
}

func TestEarliestStoredSlotIsNotRescannedByEveryRemovalOutsideTheEarliestBucket(t *testing.T) {
	hook := &openHookFs{Fs: afero.NewMemMapFs()}
	fs := newCountingFs(hook)
	s := newBatchHarness(t, fs).storage
	writeLoose(t, s, common.Hash{1}, 35_123)
	requireEarliest(t, s, 35_123)
	require.NoError(t, s.RemoveColumnSidecars(t.Context(), 35_123, common.Hash{1}, 0))
	writeLoose(t, s, common.Hash{1, 1}, 36_000)

	scans := 0
	for i := range earliestRescanCalls {
		head := common.Hash{9, byte(i)}
		headSlot := 95_000 + uint64(i)
		writeLoose(t, s, head, headSlot)
		hook.setOnOpen(func(name string) {
			if name != "3" {
				return
			}
			hook.setOnOpen(nil)
			require.NoError(t, s.RemoveColumnSidecars(t.Context(), headSlot, head, 0))
		})
		fs.reset()
		requireEarliest(t, s, 36_000)
		if fs.count(opOpen) > 0 {
			scans++
		}
		hook.setOnOpen(nil)
	}
	require.LessOrEqual(t, scans, 2)
}

func TestEarliestStoredSlotFollowsDroppingFramesOfAPack(t *testing.T) {
	s := newBatchHarness(t, afero.NewMemMapFs()).storage
	require.NoError(t, s.WriteColumnSidecarsBatch(t.Context(), common.Hash{1}, batchTestSidecars(35_123, 0, 1)))
	writeLoose(t, s, common.Hash{2}, 38_000)
	requireEarliest(t, s, 35_123)

	require.NoError(t, s.RemoveColumnSidecars(t.Context(), 35_123, common.Hash{1}, 0, 1))
	requireEarliest(t, s, 38_000)
}

func TestEarliestStoredSlotRescansWithinThePeriodDespiteRepeatedFailedPrunes(t *testing.T) {
	rm := newRemoveAllFailingFs(afero.NewMemMapFs())
	rm.failOn["3"] = syscall.EPERM
	fs := newCountingFs(rm)
	s := newBatchHarness(t, fs).storage
	writeLoose(t, s, common.Hash{1}, 35_123)
	requireEarliest(t, s, 35_123)

	scans := 0
	for range 2 * earliestRescanCalls {
		require.Error(t, s.PruneBelow(40_000))
		fs.reset()
		requireEarliest(t, s, 35_123)
		if fs.count(opOpen) > 0 {
			scans++
		}
	}
	require.GreaterOrEqual(t, scans, 1)
	require.LessOrEqual(t, scans, 2)
}

func TestEarliestStoredSlotIsNotRescannedByEverySuccessfulPrune(t *testing.T) {
	fs := newCountingFs(afero.NewMemMapFs())
	s := newBatchHarness(t, fs).storage
	writeLoose(t, s, common.Hash{1}, 40_000)
	writeLoose(t, s, common.Hash{2}, 45_000)
	require.NoError(t, s.PruneBelow(40_000))
	requireEarliest(t, s, 40_000)

	for range earliestRescanCalls {
		require.NoError(t, s.PruneBelow(40_000))
		fs.reset()
		requireEarliest(t, s, 40_000)
		require.Zero(t, fs.count(opOpen))
	}
}

func TestEarliestStoredSlotIsNotRescannedByRemovingAColumnMissingFromAPack(t *testing.T) {
	fs := newCountingFs(afero.NewMemMapFs())
	s := newBatchHarness(t, fs).storage
	require.NoError(t, s.WriteColumnSidecarsBatch(t.Context(), common.Hash{1}, batchTestSidecars(35_123, 0, 1)))
	writeLoose(t, s, common.Hash{2}, 38_000)
	requireEarliest(t, s, 35_123)

	fs.reset()
	require.NoError(t, s.RemoveColumnSidecars(t.Context(), 35_123, common.Hash{1}, 5))
	requireEarliest(t, s, 35_123)
	require.NotContains(t, fs.paths(opOpen), "3")
}

func TestEarliestStoredSlotReturnsTheReadErrorOfTheOnlyStoredColumn(t *testing.T) {
	fs := &readFailingOnceFs{Fs: afero.NewMemMapFs(), match: func(name string) bool {
		return strings.HasPrefix(name, "3/") && strings.HasSuffix(name, "_0")
	}}
	s := newBatchHarness(t, fs).storage
	writeLoose(t, s, common.Hash{1}, 35_123)
	fs.armed = true

	_, found, err := s.EarliestStoredSlot()
	require.ErrorIs(t, err, syscall.EIO)
	require.False(t, found)
}

func TestEarliestStoredSlotIgnoresAColumnWithAnUnknownFirstOffset(t *testing.T) {
	requireUndecodableFileIsNotIncomplete(t, func(t *testing.T, _ DataColumnStorage, _ afero.Fs) []byte {
		raw := make([]byte, 28)
		binary.LittleEndian.PutUint32(raw[8:12], 0xffffffff)
		binary.LittleEndian.PutUint64(raw[20:28], 30_001)
		var buf bytes.Buffer
		buf.WriteByte(byte(len(raw)))
		w := snappy.NewBufferedWriter(&buf)
		_, err := w.Write(raw)
		require.NoError(t, err)
		require.NoError(t, w.Close())
		return buf.Bytes()
	})
}

type readdirFailingFs struct {
	afero.Fs
	dir string
}

func (f *readdirFailingFs) Open(name string) (afero.File, error) {
	fh, err := f.Fs.Open(name)
	if err != nil || name != f.dir {
		return fh, err
	}
	return &readdirFailingFile{File: fh}, nil
}

type readdirFailingFile struct {
	afero.File
	calls int
}

func (f *readdirFailingFile) Readdir(n int) ([]os.FileInfo, error) {
	f.calls++
	if f.calls == 1 {
		return f.File.Readdir(n)
	}
	return nil, syscall.EIO
}

func TestEarliestStoredSlotKeepsTheColumnsFoundBeforeABucketListingFails(t *testing.T) {
	mem := afero.NewMemMapFs()
	s := newBatchHarness(t, mem).storage
	writeLoose(t, s, common.Hash{1}, 35_000)
	require.NoError(t, s.WriteColumnSidecarsBatch(t.Context(), common.Hash{2}, batchTestSidecars(35_123, 0, 1)))
	writeLoose(t, s, common.Hash{3}, 45_500)

	slot, found, err := newBatchHarness(t, &readdirFailingFs{Fs: mem, dir: "3"}).storage.EarliestStoredSlot()
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, uint64(35_000), slot)
}

func TestEarliestStoredSlotFollowsARemovalThroughAnotherSlotOfTheBucket(t *testing.T) {
	s := newBatchHarness(t, afero.NewMemMapFs()).storage
	writeLoose(t, s, common.Hash{1}, 35_123)
	writeLoose(t, s, common.Hash{2}, 38_000)
	requireEarliest(t, s, 35_123)

	require.NoError(t, s.RemoveColumnSidecars(t.Context(), 35_000, common.Hash{1}, 0))
	requireEarliest(t, s, 38_000)
}

func TestEarliestStoredSlotIgnoresPackedColumnsShadowedByUndecodableLooseFiles(t *testing.T) {
	mem := afero.NewMemMapFs()
	s := newBatchHarness(t, mem).storage
	root := common.Hash{1}
	require.NoError(t, s.WriteColumnSidecarsBatch(t.Context(), root, batchTestSidecars(35_123, 0, 1)))
	writeLoose(t, s, common.Hash{2}, 38_000)
	for _, idx := range []string{"_0", "_1"} {
		require.NoError(t, afero.WriteFile(mem, "3/"+root.String()+idx, []byte("x"), 0o644))
	}

	requireEarliest(t, newBatchHarness(t, mem).storage, 38_000)
}

func TestEarliestStoredSlotDoesNotOpenThePackOfARootWithAReadableLooseColumn(t *testing.T) {
	fs := &openHookFs{Fs: afero.NewMemMapFs()}
	s := newBatchHarness(t, fs).storage
	root := common.Hash{1}
	require.NoError(t, s.WriteColumnSidecarsBatch(t.Context(), root, batchTestSidecars(35_123, 1, 2)))
	writeLoose(t, s, root, 35_123)
	var opened []string
	fs.setOnOpen(func(name string) { opened = append(opened, name) })

	requireEarliest(t, s, 35_123)
	require.Contains(t, opened, "3/"+root.String()+"_0")
	require.NotContains(t, opened, "3/packs/"+root.String()+packSuffix)
}

type statFailingFs struct {
	afero.Fs
	prefix string
}

func (f *statFailingFs) Stat(name string) (os.FileInfo, error) {
	if f.prefix != "" && strings.HasPrefix(name, f.prefix) {
		return nil, syscall.EIO
	}
	return f.Fs.Stat(name)
}

func TestEarliestStoredSlotRetriesAfterALooseColumnFailsToStat(t *testing.T) {
	fs := &statFailingFs{Fs: afero.NewMemMapFs()}
	s := newBatchHarness(t, fs).storage
	root := common.Hash{1}
	require.NoError(t, s.WriteColumnSidecarsBatch(t.Context(), root, batchTestSidecars(35_123, 0, 1)))
	writeLoose(t, s, common.Hash{2}, 38_000)
	fs.prefix = "3/" + root.String()

	requireEarliest(t, s, 38_000)
	fs.prefix = ""
	for range earliestRescanCalls - 1 {
		requireEarliest(t, s, 38_000)
	}
	requireEarliest(t, s, 35_123)
}

func TestEarliestStoredSlotRetriesAfterAFailedRemovalUncoversAPackedColumn(t *testing.T) {
	mem := afero.NewMemMapFs()
	s := newBatchHarness(t, mem).storage
	root := common.Hash{1}
	require.NoError(t, s.WriteColumnSidecarsBatch(t.Context(), root, batchTestSidecars(35_123, 0, 1)))
	for _, idx := range []string{"_0", "_1"} {
		require.NoError(t, afero.WriteFile(mem, "3/"+root.String()+idx, []byte("x"), 0o644))
	}
	writeLoose(t, s, common.Hash{2}, 45_500)
	s = newBatchHarness(t, newRenameFailingFs(mem, syscall.EIO)).storage
	requireEarliest(t, s, 45_500)

	require.Error(t, s.RemoveColumnSidecars(t.Context(), 35_123, root, 0))
	for range earliestRescanCalls - 1 {
		requireEarliest(t, s, 45_500)
	}
	requireEarliest(t, s, 35_123)
}

type statHookFs struct {
	afero.Fs
	onStat func(name string)
}

func (f *statHookFs) Stat(name string) (os.FileInfo, error) {
	if f.onStat != nil {
		f.onStat(name)
	}
	return f.Fs.Stat(name)
}

func TestEarliestStoredSlotRetriesAnEmptyScanThatOverlapsAFailedRemoval(t *testing.T) {
	mem := afero.NewMemMapFs()
	root := common.Hash{1}
	require.NoError(t, newBatchHarness(t, mem).storage.WriteColumnSidecarsBatch(t.Context(), root, batchTestSidecars(35_123, 0, 1)))
	for _, idx := range []string{"_0", "_1"} {
		require.NoError(t, afero.WriteFile(mem, "3/"+root.String()+idx, []byte("x"), 0o644))
	}
	fs := &statHookFs{Fs: newRenameFailingFs(mem, syscall.EIO)}
	s := newBatchHarness(t, fs).storage
	removals := 0
	fs.onStat = func(name string) {
		if name != "3/"+root.String()+"_1" || removals > 0 {
			return
		}
		removals++
		require.Error(t, s.RemoveColumnSidecars(t.Context(), 35_123, root, 0))
	}

	for range earliestRescanCalls {
		_, found, err := s.EarliestStoredSlot()
		require.NoError(t, err)
		require.False(t, found)
	}
	require.Equal(t, 1, removals)
	requireEarliest(t, s, 35_123)
}

func TestEarliestStoredSlotKeepsAScanThatOverlapsAFailedRemovalInAnotherBucket(t *testing.T) {
	mem := afero.NewMemMapFs()
	first, other := common.Hash{1}, common.Hash{2}
	setup := newBatchHarness(t, mem).storage
	writeLoose(t, setup, first, 35_123)
	require.NoError(t, setup.WriteColumnSidecarsBatch(t.Context(), other, batchTestSidecars(45_500, 0, 1)))
	fs := &openHookFs{Fs: newRenameFailingFs(mem, syscall.EIO)}
	s := newBatchHarness(t, fs).storage
	scans := 0
	fs.setOnOpen(func(name string) {
		if name == "3/"+first.String()+"_0" {
			scans++
			require.Error(t, s.RemoveColumnSidecars(t.Context(), 45_500, other, 0))
		}
	})

	for range earliestRescanCalls {
		requireEarliest(t, s, 35_123)
	}
	require.Equal(t, 1, scans)
	requireEarliest(t, s, 35_123)
	require.Equal(t, 2, scans)
}
