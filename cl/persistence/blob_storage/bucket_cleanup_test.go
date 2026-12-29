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
	"context"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

type slowUnlinkFS struct{ afero.Fs }

func (fs slowUnlinkFS) RemoveAll(name string) error {
	time.Sleep(32 * time.Second)
	return fs.Fs.RemoveAll(name)
}

func (fs slowUnlinkFS) Remove(name string) error {
	time.Sleep(32 * time.Second)
	return fs.Fs.Remove(name)
}

func TestPruneBelowDoesNotWaitForUnlink(t *testing.T) {
	fs := slowUnlinkFS{afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())}
	makeBuckets(t, fs, "1", "2")
	for _, name := range []string{"1/a", "1/b"} {
		require.NoError(t, afero.WriteFile(fs, name, nil, 0o600))
	}

	columns := NewDataColumnStore(fs, &clparams.MainnetBeaconConfig, beaconevents.NewEventEmitter())
	synctest.Test(t, func(t *testing.T) {
		stop := StartBucketCleanup(t.Context(), nil, columns, nil)
		defer stop()
		synctest.Wait() // let the startup scan finish
		start := time.Now()
		require.NoError(t, columns.PruneBelow(t.Context(), 2*subdivisionSlot))
		require.Zero(t, time.Since(start), "physical deletion stalled the stage")
		_, err := fs.Stat("1")
		require.ErrorIs(t, err, os.ErrNotExist)
		synctest.Wait()
		remaining, err := afero.ReadDir(fs, retiredPrefix+"1")
		require.NoError(t, err)
		require.Len(t, remaining, 2, "unlink should still be in progress")
		// A live write sharing the same stripe must not wait for deletion.
		live := uint64((1 + rwLocksCount) * subdivisionSlot)
		require.NoError(t, columns.WriteColumnSidecars(t.Context(), common.Hash{1}, 0, createTestDataColumnSidecar(live, 0)))
		require.NoError(t, columns.WriteColumnSidecars(t.Context(), common.Hash{2}, 0, createTestDataColumnSidecar(subdivisionSlot, 0)))
		require.NoError(t, columns.PruneBelow(t.Context(), 2*subdivisionSlot))
		require.Zero(t, time.Since(start))
		require.Equal(t, []string{retiredPrefix + "1", "2", strconv.FormatUint(live/subdivisionSlot, 10)}, rootEntryNames(t, fs))
		stop()
		require.Equal(t, 32*time.Second, time.Since(start), "stop should wait for the running unlink and start no other")
	})
}

func TestBucketCleanupInterruptedThenRestarted(t *testing.T) {
	fs := afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())
	makeBuckets(t, fs, "1/packs", "chaindata", ".pruning-01", ".pruning-old", ".pruning-1-old")
	for i := range 600 {
		require.NoError(t, afero.WriteFile(fs, "1/"+strconv.Itoa(i), nil, 0o600))
	}
	require.NoError(t, afero.WriteFile(fs, "1/packs/column.pack", nil, 0o600))
	synctest.Test(t, func(t *testing.T) {
		columns := NewDataColumnStore(fs, &clparams.MainnetBeaconConfig, nil)
		stop := StartBucketCleanup(t.Context(), nil, columns, nil)
		require.NoError(t, columns.PruneBelow(t.Context(), 2*subdivisionSlot))
		synctest.Wait()
		before := bucketCleanupErrors.GetValue()
		stop()
		require.Equal(t, before, bucketCleanupErrors.GetValue(), "shutdown must not count as a failed deletion")
		remaining, err := afero.ReadDir(fs, retiredPrefix+"1")
		require.NoError(t, err)
		require.NotEmpty(t, remaining)
		require.Less(t, len(remaining), 601)
		// A replacement under the old numeric name is not retired.
		makeBuckets(t, fs, "1")
		columns = NewDataColumnStore(fs, &clparams.MainnetBeaconConfig, nil)
		stop = StartBucketCleanup(t.Context(), nil, columns, nil)
		defer stop()
		time.Sleep(time.Second)
		synctest.Wait()
		require.Equal(t, []string{".pruning-01", ".pruning-1-old", ".pruning-old", "1", "chaindata"}, rootEntryNames(t, fs))
	})
}

func TestBucketCleanupDoesNotFollowSymlinks(t *testing.T) {
	root := t.TempDir()
	fs := afero.NewBasePathFs(afero.NewOsFs(), root)
	makeBuckets(t, fs, ".pruning-1", "2")
	require.NoError(t, afero.WriteFile(fs, "2/live", nil, 0o600))
	for _, name := range []string{".pruning-1/packs", ".pruning-3"} {
		require.NoError(t, os.Symlink(filepath.Join(root, "2"), filepath.Join(root, name)))
	}
	store := newBucketStore(t, fs)
	require.NoError(t, os.Symlink("missing", filepath.Join(root, ".pruning-4")))
	makeBuckets(t, fs, "3", "4")
	require.NoError(t, store.retireBucket("4"))
	require.DirExists(t, filepath.Join(root, ".pruning-4-1"))
	require.NoError(t, store.retireBucket("3"))
	cleanRetiredBuckets(t.Context(), store)
	require.Equal(t, []string{".pruning-3", ".pruning-4", "2"}, rootEntryNames(t, fs))
	_, err := fs.Stat("2/live")
	require.NoError(t, err)
}

func TestBucketCleanupRetiresRecreatedBucket(t *testing.T) {
	fs := newRemoveFailingFs(afero.NewBasePathFs(afero.NewOsFs(), t.TempDir()))
	fs.failOn[".pruning-1/old"] = os.ErrPermission
	// A write after restart can recreate a bucket while its older copies are not deleted yet.
	makeBuckets(t, fs, ".pruning-1", ".pruning-1-1", "1")
	for _, name := range []string{".pruning-1/old", "1/new"} {
		require.NoError(t, afero.WriteFile(fs, name, nil, 0o600))
	}
	store := newBucketStore(t, fs)
	store.kind = "recreated-test"
	store.wakeCleanup = make(chan struct{}, 1)

	require.NoError(t, store.pruneBetween(t.Context(), 0, 2*subdivisionSlot))
	require.Equal(t, []string{".pruning-1", ".pruning-1-1", ".pruning-1-2"}, rootEntryNames(t, fs))
	cleanRetiredBuckets(t.Context(), store)
	require.Equal(t, uint64(1), bucketsPending.WithLabelValues(store.kind).GetValueUint64())
	require.Equal(t, []string{".pruning-1"}, rootEntryNames(t, fs))
}

func TestBucketCleanupRenameFailure(t *testing.T) {
	fs := newRenameFailingFs(afero.NewBasePathFs(afero.NewOsFs(), t.TempDir()), syscall.EIO)
	makeBuckets(t, fs, "1", "2")
	columns := NewDataColumnStore(fs, &clparams.MainnetBeaconConfig, nil)
	var floors []uint64
	stop := StartBucketCleanup(t.Context(), nil, columns, func(slot uint64) { floors = append(floors, slot) })
	defer stop()
	require.ErrorIs(t, columns.PruneBelow(t.Context(), 2*subdivisionSlot), syscall.EIO)
	require.Equal(t, []string{"1", "2"}, rootEntryNames(t, fs))
	fs.err = nil
	// The clock moved back, and the caller may have lowered its own floors.
	require.NoError(t, columns.PruneBelow(t.Context(), 2*subdivisionSlot-32))
	require.Equal(t, []uint64{2 * subdivisionSlot, 2 * subdivisionSlot}, floors)
	_, err := fs.Stat("1")
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestBucketCleanupFallsBackToDeletionInPlace(t *testing.T) {
	for _, cause := range []error{syscall.ENOSPC, syscall.EDQUOT, syscall.EXDEV} {
		t.Run(cause.Error(), func(t *testing.T) {
			removals := newRemoveAllFailingFs(afero.NewMemMapFs())
			removals.failOn["1"] = syscall.EIO
			fs := newRenameFailingFs(removals, &os.LinkError{Op: "rename", Err: cause})
			makeBuckets(t, fs, "1/packs", "2")
			store := newBucketStore(t, fs)
			store.kind = "fallback-test"
			last := bucketLastSuccess.WithLabelValues(store.kind)
			last.Set(0)
			store.wakeCleanup = make(chan struct{}, 1)
			require.ErrorIs(t, store.pruneBetween(t.Context(), 0, 2*subdivisionSlot), syscall.EIO)
			require.Equal(t, []string{"1", "2"}, rootEntryNames(t, fs))
			require.Zero(t, last.GetValueUint64())
			delete(removals.failOn, "1")
			require.NoError(t, store.pruneBetween(t.Context(), 0, 2*subdivisionSlot))
			require.Positive(t, last.GetValueUint64())
			require.Equal(t, []string{"2"}, rootEntryNames(t, fs))
		})
	}
}

func TestPendingBucketsIncludeRetirementsDuringADeletion(t *testing.T) {
	fs := slowUnlinkFS{afero.NewMemMapFs()}
	makeBuckets(t, fs, "1", "2", "3")
	columns := NewDataColumnStore(fs, &clparams.MainnetBeaconConfig, nil)
	pending := bucketsPending.WithLabelValues("column")
	synctest.Test(t, func(t *testing.T) {
		stop := StartBucketCleanup(t.Context(), nil, columns, nil)
		defer stop()
		require.NoError(t, columns.PruneBelow(t.Context(), 2*subdivisionSlot))
		synctest.Wait()
		require.Equal(t, uint64(1), pending.GetValueUint64())
		require.NoError(t, columns.PruneBelow(t.Context(), 4*subdivisionSlot))
		require.Equal(t, uint64(3), pending.GetValueUint64())
		time.Sleep(3 * time.Minute)
		synctest.Wait()
		require.Zero(t, pending.GetValueUint64())
	})
}

type pendingLockFS struct {
	afero.Fs
	dir  string
	hook func()
}

func (fs *pendingLockFS) Open(name string) (afero.File, error) {
	f, err := fs.Fs.Open(name)
	if err != nil || name != fs.dir || fs.hook == nil {
		return f, err
	}
	return &afterListingFile{File: f, hook: fs.hook}, nil
}

type afterListingFile struct {
	afero.File
	hook func()
}

func (f *afterListingFile) Readdir(n int) ([]os.FileInfo, error) {
	infos, err := f.File.Readdir(n)
	f.hook()
	return infos, err
}

func (fs *pendingLockFS) Rename(oldName, newName string) error {
	fs.hook()
	return fs.Fs.Rename(oldName, newName)
}

func TestPendingBucketsSerializeListingAndRename(t *testing.T) {
	fs := &pendingLockFS{Fs: afero.NewMemMapFs(), dir: "."}
	makeBuckets(t, fs, "1")
	store := newBucketStore(t, fs)
	store.kind = "listing-test"
	calls := 0
	fs.hook = func() {
		calls++
		if store.pendingMu.TryLock() {
			store.pendingMu.Unlock()
			t.Error("listing and rename must both hold pendingMu")
		}
	}
	cleanRetiredBuckets(t.Context(), store)
	require.NoError(t, store.retireBucket("1"))
	require.Equal(t, 2, calls)
	require.Equal(t, uint64(1), bucketsPending.WithLabelValues(store.kind).GetValueUint64())
}

func TestPendingBucketsCountColumnsBeforeBlobDeletion(t *testing.T) {
	blobFS := slowUnlinkFS{afero.NewMemMapFs()}
	columnFS := afero.NewMemMapFs()
	makeBuckets(t, blobFS, ".pruning-1")
	makeBuckets(t, columnFS, ".pruning-2")
	blobs := NewBlobStore(setupTestDB(t), blobFS)
	columns := NewDataColumnStore(columnFS, &clparams.MainnetBeaconConfig, nil)
	pending := bucketsPending.WithLabelValues("column")
	pending.Set(0)
	synctest.Test(t, func(t *testing.T) {
		stop := StartBucketCleanup(t.Context(), blobs, columns, nil)
		defer stop()
		synctest.Wait()
		require.Equal(t, uint64(1), pending.GetValueUint64())
	})
}

type panicOnceUnlinkFS struct {
	*openHandleFs
	panicked bool
}

func (fs *panicOnceUnlinkFS) Remove(name string) error {
	if !fs.panicked && name == ".pruning-1/packs/bad" {
		fs.panicked = true
		panic("broken directory")
	}
	return fs.openHandleFs.Remove(name)
}

func TestBucketCleanupSurvivesAPanic(t *testing.T) {
	fs := &panicOnceUnlinkFS{openHandleFs: newOpenHandleFs(afero.NewMemMapFs())}
	makeBuckets(t, fs, ".pruning-1/packs", ".pruning-2")
	require.NoError(t, afero.WriteFile(fs, ".pruning-1/packs/bad", nil, 0o600))
	synctest.Test(t, func(t *testing.T) {
		stop := StartBucketCleanup(t.Context(), nil, NewDataColumnStore(fs, &clparams.MainnetBeaconConfig, nil), nil)
		defer stop()
		synctest.Wait()
		require.Empty(t, fs.openHandles(), "both parent and nested directory handles must close")
		require.Equal(t, []string{".pruning-1"}, rootEntryNames(t, fs))
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Empty(t, rootEntryNames(t, fs))
	})
}

func TestBucketCleanupRetryWithoutNewPrune(t *testing.T) {
	fs := newRemoveFailingFs(afero.NewBasePathFs(afero.NewOsFs(), t.TempDir()))
	fs.failOn[".pruning-1"] = os.ErrPermission
	makeBuckets(t, fs, ".pruning-1", ".pruning-2")
	synctest.Test(t, func(t *testing.T) {
		stop := StartBucketCleanup(t.Context(), nil, NewDataColumnStore(fs, &clparams.MainnetBeaconConfig, nil), nil)
		defer stop()
		synctest.Wait()
		require.Equal(t, []string{".pruning-1"}, rootEntryNames(t, fs))
		fs.stopFailing(".pruning-1")
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Empty(t, rootEntryNames(t, fs))
	})
}

func TestBucketCleanupKeepsBlobHistoryAndDropsExpiredRows(t *testing.T) {
	fs := slowUnlinkFS{afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())}
	blobs := NewBlobStore(setupTestDB(t), fs)
	for _, bucket := range []byte{1, 4, 5} {
		require.NoError(t, blobs.WriteBlobSidecars(t.Context(), common.Hash{bucket}, []*cltypes.BlobSidecar{testSidecar(uint64(bucket)*subdivisionSlot, 0, 1)}))
	}
	end, err := blobs.KeepHistory(t.Context(), 5*subdivisionSlot, subdivisionSlot)
	require.NoError(t, err)
	require.Equal(t, uint64(2*subdivisionSlot), end)
	synctest.Test(t, func(t *testing.T) {
		stop := StartBucketCleanup(t.Context(), blobs, nil, nil)
		defer stop()
		start := time.Now()
		require.NoError(t, blobs.PruneBelow(t.Context(), 5*subdivisionSlot))
		require.Zero(t, time.Since(start), "blob deletion stalled the prune")
		require.Equal(t, []string{retiredPrefix + "4", "1", "5"}, rootEntryNames(t, fs))
		for _, bucket := range []byte{1, 4, 5} {
			n, err := blobs.KzgCommitmentsCount(t.Context(), common.Hash{bucket})
			require.NoError(t, err)
			require.Equal(t, bucket != 4, n > 0)
		}
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		require.Equal(t, []string{"1", "5"}, rootEntryNames(t, fs))
	})
}

func TestBucketCleanupKeepsOneHandleAcrossBatches(t *testing.T) {
	fs := newCountingFs(afero.NewMemMapFs())
	makeBuckets(t, fs, ".pruning-1")
	for i := range 513 {
		require.NoError(t, afero.WriteFile(fs, ".pruning-1/"+strconv.Itoa(i), nil, 0o600))
	}
	fs.reset()
	require.NoError(t, newBucketStore(t, fs).deleteRetiredBucket(t.Context(), ".pruning-1"))
	require.Equal(t, []string{".pruning-1"}, fs.paths(opOpen))
	require.Empty(t, rootEntryNames(t, fs))
}

func TestBucketCleanupReportsReadFailure(t *testing.T) {
	fs := &readdirFailingFs{Fs: afero.NewMemMapFs(), dir: ".pruning-1"}
	makeBuckets(t, fs, fs.dir)
	require.NoError(t, afero.WriteFile(fs, fs.dir+"/file", nil, 0o600))
	store := newBucketStore(t, fs)
	require.ErrorIs(t, store.deleteRetiredBucket(t.Context(), fs.dir), syscall.EIO)
	require.Equal(t, []string{fs.dir}, rootEntryNames(t, fs))
	require.NoError(t, store.deleteRetiredBucket(t.Context(), fs.dir))
}

func TestBucketCleanupMissingPaths(t *testing.T) {
	fs := afero.NewMemMapFs()
	store := newBucketStore(t, afero.NewBasePathFs(fs, "absent"))
	before := bucketCleanupErrors.GetValue()
	require.Empty(t, store.retiredBuckets())
	require.Equal(t, before, bucketCleanupErrors.GetValue())
	require.NoError(t, store.retireBucket("1"))
}

func TestBucketCleanupFileGoneAfterListing(t *testing.T) {
	fs := &pendingLockFS{Fs: afero.NewMemMapFs(), dir: ".pruning-1"}
	makeBuckets(t, fs, fs.dir)
	file := fs.dir + "/file"
	require.NoError(t, afero.WriteFile(fs, file, nil, 0o600))
	fs.hook = sync.OnceFunc(func() { require.NoError(t, fs.Remove(file)) })
	require.NoError(t, newBucketStore(t, fs).deleteRetiredBucket(t.Context(), fs.dir))
}

func TestBucketCleanupCanceledDuringListing(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	fs := &pendingLockFS{Fs: afero.NewMemMapFs(), dir: ".pruning-1", hook: cancel}
	makeBuckets(t, fs, fs.dir)
	require.ErrorIs(t, newBucketStore(t, fs).deleteRetiredBucket(ctx, fs.dir), context.Canceled)
	require.Equal(t, []string{fs.dir}, rootEntryNames(t, fs))
}

func TestBucketCleanupCanceledBeforeOpen(t *testing.T) {
	fs := newCountingFs(afero.NewMemMapFs())
	makeBuckets(t, fs, ".pruning-1")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, newBucketStore(t, fs).deleteRetiredBucket(ctx, ".pruning-1"), context.Canceled)
	require.Zero(t, fs.count(opOpen))
}

func TestBucketCleanupContinuesPastPersistentErrors(t *testing.T) {
	fs := newRemoveFailingFs(afero.NewBasePathFs(afero.NewOsFs(), t.TempDir()))
	fs.failOn[".pruning-1/bad"] = os.ErrPermission
	makeBuckets(t, fs, ".pruning-1/unexpected/deep", ".pruning-2")
	for _, file := range []string{"bad", "unexpected/deep/file"} {
		require.NoError(t, afero.WriteFile(fs, ".pruning-1/"+file, nil, 0o600))
	}
	for i := range 600 {
		require.NoError(t, afero.WriteFile(fs, ".pruning-1/"+strconv.Itoa(i), nil, 0o600))
	}
	b := newBucketStore(t, fs)
	cleanRetiredBuckets(t.Context(), b)
	require.Equal(t, []string{".pruning-1"}, rootEntryNames(t, fs))
	require.Equal(t, []string{"bad"}, rootEntryNames(t, afero.NewBasePathFs(fs, ".pruning-1")))
}

func TestBucketCleanupPacesNestedDirectoriesOnce(t *testing.T) {
	fs := slowUnlinkFS{afero.NewMemMapFs()}
	makeBuckets(t, fs, ".pruning-1/packs")
	for i := range 256 {
		require.NoError(t, afero.WriteFile(fs, ".pruning-1/packs/"+strconv.Itoa(i), nil, 0o600))
		if i > 0 { // the directory completes the parent's batch
			require.NoError(t, afero.WriteFile(fs, ".pruning-1/"+strconv.Itoa(i), nil, 0o600))
		}
	}
	store := newBucketStore(t, fs)
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		require.NoError(t, store.deleteRetiredBucket(t.Context(), ".pruning-1"))
		const unlinks = 256 + 255 + 2
		elapsed := time.Since(start)
		require.LessOrEqual(t, elapsed, 4*unlinks*32*time.Second)
		require.Greater(t, elapsed, 3*unlinks*32*time.Second)
	})
}

func TestBucketCleanupDeletesDirectoryWithInvalidUTF8Name(t *testing.T) {
	// Some filesystems refuse such names, so this uses memory.
	fs := afero.NewMemMapFs()
	makeBuckets(t, fs, ".pruning-1/\xff/deep")
	require.NoError(t, afero.WriteFile(fs, ".pruning-1/\xff/deep/file", nil, 0o600))
	store := newBucketStore(t, fs)
	require.NoError(t, store.deleteRetiredBucket(t.Context(), ".pruning-1"))
	require.Empty(t, rootEntryNames(t, fs))
}

func TestCanceledPrunePreservesFloor(t *testing.T) {
	fs := afero.NewMemMapFs()
	makeBuckets(t, fs, "1")
	store := newBucketStore(t, fs)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := store.pruneBetween(ctx, 0, 2*subdivisionSlot)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, ErrPruneNotStarted)
	require.Zero(t, store.pruneFloor.Load())
	require.NoError(t, store.pruneBetween(t.Context(), 0, 2*subdivisionSlot))
	require.Empty(t, rootEntryNames(t, fs))
}

func TestBucketCleanupListingPanicReleasesPruneLock(t *testing.T) {
	fs := &pendingLockFS{Fs: afero.NewMemMapFs(), dir: ".", hook: func() { panic("listing failed") }}
	store := newBucketStore(t, fs)
	require.Panics(t, func() { _ = store.pruneBetween(t.Context(), 0, subdivisionSlot) })
	require.True(t, store.pruneMutex.TryLock(), "later writes and prunes must still be able to run")
	store.pruneMutex.Unlock()
}

func TestCanceledPruneDuringListingPreservesFloor(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	fs := &pendingLockFS{Fs: afero.NewMemMapFs(), dir: ".", hook: cancel}
	makeBuckets(t, fs, "1")
	store := newBucketStore(t, fs)
	store.onPrune = func(uint64) { t.Error("published a floor after cancellation") }
	err := store.pruneBetween(ctx, 0, 2*subdivisionSlot)
	require.ErrorIs(t, err, ErrPruneNotStarted)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, store.pruneFloor.Load())
	require.Equal(t, []string{"1"}, rootEntryNames(t, fs))
}

func TestShutdownStopsPruneBeforeTheNextBucket(t *testing.T) {
	fs := afero.NewMemMapFs()
	makeBuckets(t, fs, "1", "2")
	ctx, cancel := context.WithCancel(t.Context())
	store := newBucketStore(t, fs)
	store.onPrune = func(uint64) { cancel() }
	require.ErrorIs(t, store.pruneBetween(ctx, 0, 3*subdivisionSlot), context.Canceled)
	require.Equal(t, []string{"1", "2"}, rootEntryNames(t, fs))
}

func TestShutdownStopsListingRootsBeforeRowsAreDropped(t *testing.T) {
	fs := &openHookFs{Fs: afero.NewMemMapFs()}
	makeBuckets(t, fs, "1")
	ctx, cancel := context.WithCancel(t.Context())
	fs.setOnOpen(func(name string) {
		if name == "1" {
			cancel()
		}
	})
	store := newBucketStore(t, fs)
	store.dropRows = func([]common.Hash) error {
		t.Error("dropped the rows of a partly listed bucket")
		return nil
	}
	require.ErrorIs(t, store.pruneBetween(ctx, 0, 2*subdivisionSlot), context.Canceled)
	require.Equal(t, []string{"1"}, rootEntryNames(t, fs))
}

func TestShutdownStopsEarliestSlotScanWithoutWarning(t *testing.T) {
	fs := &openHookFs{Fs: afero.NewMemMapFs()}
	s := newBatchHarness(t, fs).storage.(*dataColumnStorageImpl)
	for i := range byte(3) {
		writeLoose(t, s, common.Hash{i + 1}, uint64(i+1)*subdivisionSlot)
	}
	ctx, cancel := context.WithCancel(t.Context())
	var opened []string
	fs.setOnOpen(func(name string) {
		if name == "1" {
			cancel()
		}
		opened = append(opened, name)
	})
	records := make(chan *log.Record, 64)
	previous := log.Root().GetHandler()
	defer log.Root().SetHandler(previous)
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlWarn, log.ChannelHandler(records)))

	_, _, err := s.EarliestStoredSlot(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, records)
	require.NotContains(t, opened, "1/"+common.Hash{1}.String()+"_0")
	require.NotContains(t, opened, "2")
	slot, found, err := s.EarliestStoredSlot(t.Context())
	require.NoError(t, err, "cancellation must not leak into a later scan")
	require.True(t, found)
	require.EqualValues(t, subdivisionSlot, slot)
	_, _, err = s.EarliestStoredSlot(ctx)
	require.ErrorIs(t, err, context.Canceled, "a cache hit must respect cancellation")
}

func TestBucketCleanupNetworks(t *testing.T) {
	check := func(t *testing.T, cfg clparams.BeaconChainConfig) {
		fs := slowUnlinkFS{afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())}
		s := NewDataColumnStore(fs, &cfg, beaconevents.NewEventEmitter())
		const start = 2 * subdivisionSlot
		last := int64(cfg.NumberOfColumns - 1)
		for i, slot := range []uint64{start - 1, start + 1} {
			root := common.Hash{byte(i)}
			require.NoError(t, s.WriteColumnSidecarsBatch(t.Context(), root, batchTestSidecars(slot, 0, last)))
			_, err := fs.Stat(testPackFile(slot, root))
			require.NoError(t, err)
		}
		synctest.Test(t, func(t *testing.T) {
			stop := StartBucketCleanup(t.Context(), nil, s, nil)
			defer stop()
			require.NoError(t, s.PruneBelow(t.Context(), start))
			require.Equal(t, []string{retiredPrefix + "1", "2"}, rootEntryNames(t, fs))
			requireEarliest(t, s, start+1)
			column, err := s.ReadColumnSidecarByColumnIndex(t.Context(), start+1, common.Hash{1}, last)
			require.NoError(t, err)
			require.NotNil(t, column)
			time.Sleep(5 * time.Minute)
			synctest.Wait()
			require.Equal(t, []string{"2"}, rootEntryNames(t, fs))
		})
	}
	for _, cfg := range clparams.BeaconConfigs {
		t.Run(cfg.ConfigName, func(t *testing.T) { check(t, cfg) })
	}
	fewColumns := clparams.MainnetBeaconConfig
	fewColumns.NumberOfColumns = 64
	t.Run("64 columns", func(t *testing.T) { check(t, fewColumns) })
}
