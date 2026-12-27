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
	"os"
	"path/filepath"
	"strconv"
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
	require.NoError(t, afero.WriteFile(fs, "1/column", nil, 0o600))

	columns := NewDataColumnStore(fs, &clparams.MainnetBeaconConfig, beaconevents.NewEventEmitter())
	synctest.Test(t, func(t *testing.T) {
		stop := StartBucketCleanup(t.Context(), nil, columns, nil)
		defer stop()
		synctest.Wait() // let the startup scan finish
		start := time.Now()
		require.NoError(t, columns.PruneBelow(2*subdivisionSlot))
		require.Zero(t, time.Since(start), "physical deletion stalled the stage")
		_, err := fs.Stat("1")
		require.ErrorIs(t, err, os.ErrNotExist)
		synctest.Wait()
		_, err = fs.Stat(retiredPrefix + "1/column")
		require.NoError(t, err, "unlink should still be in progress")
		// A live write sharing the same stripe must not wait for deletion.
		live := uint64((1 + rwLocksCount) * subdivisionSlot)
		require.NoError(t, columns.WriteColumnSidecars(t.Context(), common.Hash{1}, 0, createTestDataColumnSidecar(live, 0)))
		require.NoError(t, columns.WriteColumnSidecars(t.Context(), common.Hash{2}, 0, createTestDataColumnSidecar(subdivisionSlot, 0)))
		require.NoError(t, columns.PruneBelow(2*subdivisionSlot))
		require.Zero(t, time.Since(start))
		require.Equal(t, []string{retiredPrefix + "1", "2", strconv.FormatUint(live/subdivisionSlot, 10)}, rootEntryNames(t, fs))
	})
}

func TestBucketCleanupInterruptedThenRestarted(t *testing.T) {
	fs := afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())
	makeBuckets(t, fs, "1/packs", "chaindata", ".pruning-01", ".pruning-old")
	for i := range 600 {
		require.NoError(t, afero.WriteFile(fs, "1/"+strconv.Itoa(i), nil, 0o600))
	}
	require.NoError(t, afero.WriteFile(fs, "1/packs/column.pack", nil, 0o600))
	synctest.Test(t, func(t *testing.T) {
		columns := NewDataColumnStore(fs, &clparams.MainnetBeaconConfig, nil)
		stop := StartBucketCleanup(t.Context(), nil, columns, nil)
		require.NoError(t, columns.PruneBelow(2*subdivisionSlot))
		synctest.Wait()
		stop()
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
		require.Equal(t, []string{".pruning-01", ".pruning-old", "1", "chaindata"}, rootEntryNames(t, fs))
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
	makeBuckets(t, fs, "3")
	require.ErrorIs(t, store.retireBucket("3"), os.ErrExist)
	store.cleanRetiredBuckets(t.Context(), "column")
	require.Equal(t, []string{".pruning-3", "2", "3"}, rootEntryNames(t, fs))
	_, err := fs.Stat("2/live")
	require.NoError(t, err)
}

func TestBucketCleanupDefersRecreatedBucket(t *testing.T) {
	fs := afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())
	// A write after restart can recreate the bucket before the first prune.
	makeBuckets(t, fs, ".pruning-1", "1")
	require.NoError(t, afero.WriteFile(fs, ".pruning-1/old", nil, 0o600))
	require.NoError(t, afero.WriteFile(fs, "1/new", nil, 0o600))
	store := newBucketStore(t, fs)
	store.wakeCleanup = make(chan struct{}, 1)

	require.NoError(t, store.pruneBetween(0, 2*subdivisionSlot))
	store.cleanRetiredBuckets(t.Context(), "column")
	_, err := fs.Stat("1/new")
	require.NoError(t, err)
	require.NoError(t, store.pruneBetween(0, 2*subdivisionSlot))
	store.cleanRetiredBuckets(t.Context(), "column")
	require.Empty(t, rootEntryNames(t, fs))
}

func TestBucketCleanupRenameFailure(t *testing.T) {
	fs := newRenameFailingFs(afero.NewBasePathFs(afero.NewOsFs(), t.TempDir()), syscall.ENOSPC)
	makeBuckets(t, fs, "1", "2")
	columns := NewDataColumnStore(fs, &clparams.MainnetBeaconConfig, nil)
	stop := StartBucketCleanup(t.Context(), nil, columns, nil)
	defer stop()
	require.ErrorIs(t, columns.PruneBelow(2*subdivisionSlot), syscall.ENOSPC)
	require.Equal(t, []string{"1", "2"}, rootEntryNames(t, fs))
	fs.err = nil
	require.NoError(t, columns.PruneBelow(2*subdivisionSlot))
	_, err := fs.Stat("1")
	require.ErrorIs(t, err, os.ErrNotExist)
}

type failOnceUnlinkFS struct {
	afero.Fs
	failed bool
}

func (fs *failOnceUnlinkFS) Remove(name string) error {
	if !fs.failed {
		fs.failed = true
		return os.ErrPermission
	}
	return fs.Fs.Remove(name)
}

func TestBucketCleanupRetryWithoutNewPrune(t *testing.T) {
	fs := &failOnceUnlinkFS{Fs: afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())}
	makeBuckets(t, fs, ".pruning-1", ".pruning-2")
	synctest.Test(t, func(t *testing.T) {
		stop := StartBucketCleanup(t.Context(), nil, NewDataColumnStore(fs, &clparams.MainnetBeaconConfig, nil), nil)
		defer stop()
		synctest.Wait()
		require.Equal(t, []string{".pruning-1"}, rootEntryNames(t, fs))
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Empty(t, rootEntryNames(t, fs))
	})
}

func TestBucketCleanupKeepsBlobHistoryAndDropsExpiredRows(t *testing.T) {
	fs := afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())
	blobs := NewBlobStore(setupTestDB(t), fs)
	stop := StartBucketCleanup(t.Context(), blobs, nil, nil)
	defer stop()
	for _, bucket := range []byte{1, 4, 5} {
		require.NoError(t, blobs.WriteBlobSidecars(t.Context(), common.Hash{bucket}, []*cltypes.BlobSidecar{testSidecar(uint64(bucket)*subdivisionSlot, 0, 1)}))
	}
	end, err := blobs.KeepHistory(t.Context(), 5*subdivisionSlot, subdivisionSlot)
	require.NoError(t, err)
	require.Equal(t, uint64(2*subdivisionSlot), end)
	require.NoError(t, blobs.PruneBelow(5*subdivisionSlot))
	for _, bucket := range []byte{1, 4, 5} {
		n, err := blobs.KzgCommitmentsCount(t.Context(), common.Hash{bucket})
		require.NoError(t, err)
		require.Equal(t, bucket != 4, n > 0)
		_, err = fs.Stat(strconv.Itoa(int(bucket)))
		if bucket == 4 {
			require.ErrorIs(t, err, os.ErrNotExist)
		} else {
			require.NoError(t, err)
		}
	}
}

type stuckEntryFS struct{ afero.Fs }

func (fs stuckEntryFS) Remove(name string) error {
	if name == ".pruning-1/bad" {
		return os.ErrPermission
	}
	return fs.Fs.Remove(name)
}

func TestBucketCleanupContinuesPastPersistentErrors(t *testing.T) {
	fs := stuckEntryFS{afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())}
	makeBuckets(t, fs, ".pruning-1/unexpected/deep", ".pruning-2")
	for _, file := range []string{"bad", "unexpected/deep/file"} {
		require.NoError(t, afero.WriteFile(fs, ".pruning-1/"+file, nil, 0o600))
	}
	for i := range 600 {
		require.NoError(t, afero.WriteFile(fs, ".pruning-1/"+strconv.Itoa(i), nil, 0o600))
	}
	b := newBucketStore(t, fs)
	b.cleanRetiredBuckets(t.Context(), "column")
	require.Equal(t, []string{".pruning-1"}, rootEntryNames(t, fs))
	require.Equal(t, []string{"bad"}, rootEntryNames(t, afero.NewBasePathFs(fs, ".pruning-1")))
}

func TestBucketCleanupNetworks(t *testing.T) {
	check := func(t *testing.T, cfg clparams.BeaconChainConfig) {
		fs := afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())
		s := NewDataColumnStore(fs, &cfg, beaconevents.NewEventEmitter())
		const start = 2 * subdivisionSlot
		last := int64(cfg.NumberOfColumns - 1)
		for i, slot := range []uint64{start - 1, start + 1} {
			require.NoError(t, s.WriteColumnSidecars(t.Context(), common.Hash{byte(i)}, last, createTestDataColumnSidecar(slot, last)))
		}
		stop := StartBucketCleanup(t.Context(), nil, s, nil)
		defer stop()
		require.NoError(t, s.PruneBelow(start))
		requireEarliest(t, s, start+1)
		column, err := s.ReadColumnSidecarByColumnIndex(t.Context(), start+1, common.Hash{1}, last)
		require.NoError(t, err)
		require.NotNil(t, column)
	}
	for _, cfg := range clparams.BeaconConfigs {
		t.Run(cfg.ConfigName, func(t *testing.T) { check(t, cfg) })
	}
	fast := clparams.MainnetBeaconConfig
	fast.SecondsPerSlot, fast.NumberOfColumns = 2, 64
	t.Run("fast", func(t *testing.T) { check(t, fast) })
}
