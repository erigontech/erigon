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
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"regexp"
	"sync"
	"syscall"
	"time"

	"github.com/spf13/afero"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/diagnostics/metrics"
)

const retiredPrefix = ".pruning-"

var retiredName = regexp.MustCompile(`^\.pruning-(0|[1-9][0-9]*)(-[1-9][0-9]*)?$`)

var (
	bucketFilesDeleted  = metrics.GetOrCreateCounter("caplin_sidecar_files_deleted_total")
	bucketLastSuccess   = metrics.GetOrCreateGaugeVec("caplin_sidecar_last_bucket_deleted_timestamp_seconds", []string{"store"})
	bucketDetachTime    = metrics.GetOrCreateSummary("caplin_sidecar_bucket_detach_seconds")
	bucketDeleteTime    = metrics.GetOrCreateSummary("caplin_sidecar_bucket_delete_seconds")
	bucketsPending      = metrics.GetOrCreateGaugeVec("caplin_sidecar_buckets_pending_deletion", []string{"store"})
	bucketCleanupErrors = metrics.GetOrCreateCounter("caplin_sidecar_bucket_cleanup_errors_total")
)

// StartBucketCleanup enables asynchronous unlink for Caplin before pruning starts.
// One worker serves both stores. Standalone tools retain synchronous removal.
// The returned function cancels the worker and waits for it to exit.
func StartBucketCleanup(ctx context.Context, blobs BlobStorage, columns DataColumnStorage, onColumnPrune func(uint64)) func() {
	ctx, cancel := context.WithCancel(ctx)
	wake := make(chan struct{}, 1)
	var stores []*bucketStore
	if b, ok := blobs.(*BlobStore); ok {
		b.wakeCleanup = wake
		b.stopped = ctx.Err
		b.kind = "blob"
		stores = append(stores, &b.bucketStore)
	}
	if c, ok := columns.(*dataColumnStorageImpl); ok {
		c.wakeCleanup = wake
		c.onPrune = onColumnPrune
		c.stopped = ctx.Err
		c.kind = "column"
		stores = append(stores, &c.bucketStore)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		retry := time.NewTicker(time.Minute)
		defer retry.Stop()
		for ctx.Err() == nil {
			// A scan on startup also resumes a partial deletion after a restart.
			cleanRetiredBuckets(ctx, stores...)
			select {
			case <-ctx.Done():
				return
			case <-wake:
			case <-retry.C:
			}
		}
	})
	return func() {
		cancel()
		wg.Wait()
	}
}

// The rename under the bucket lock is the logical removal. The directory
// itself records pending work even if wakeCleanup already has a signal.
func (b *bucketStore) retireBucket(name string) error {
	defer bucketDetachTime.ObserveDuration(time.Now())
	retired, err := b.freeRetiredName(name)
	if err != nil {
		return err
	}
	if err := b.renameRetired(name, retired); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil // another prune already detached it
		}
		if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) || isWindowsDiskFull(err) {
			// A rename can need space on a full disk where a deletion does not.
			log.Warn("[blob_storage] Disk full, removing bucket in place", "store", b.kind, "bucket", name, "err", err)
			if err := b.fs.RemoveAll(name); err != nil {
				return err
			}
			bucketLastSuccess.WithLabelValues(b.kind).Set(float64(time.Now().Unix()))
			return nil
		}
		return err
	}
	select {
	case b.wakeCleanup <- struct{}{}:
	default:
	}
	return nil
}

func (b *bucketStore) renameRetired(name, retired string) error {
	b.pendingMu.Lock()
	defer b.pendingMu.Unlock()
	err := b.fs.Rename(name, retired)
	if err == nil {
		bucketsPending.WithLabelValues(b.kind).Inc()
	}
	return err
}

// freeRetiredName gives each generation of a bucket its own name, since a restart can leave an older
// one undeleted. It checks first because some filesystems can replace the destination of a rename.
func (b *bucketStore) freeRetiredName(name string) (string, error) {
	retired := retiredPrefix + name
	for generation := 1; ; generation++ {
		var err error
		if l, ok := b.fs.(afero.Lstater); ok {
			_, _, err = l.LstatIfPossible(retired)
		} else {
			_, err = b.fs.Stat(retired)
		}
		if errors.Is(err, os.ErrNotExist) {
			return retired, nil
		}
		if err != nil {
			return "", err
		}
		retired = fmt.Sprintf("%s%s-%d", retiredPrefix, name, generation)
	}
}

func cleanRetiredBuckets(ctx context.Context, stores ...*bucketStore) {
	// Restore both pending counts before a large backlog can delay the other store.
	pending := make([][]string, len(stores))
	for i, store := range stores {
		if ctx.Err() != nil {
			return
		}
		pending[i] = store.retiredBuckets()
	}
	for i, store := range stores {
		for _, bucket := range pending[i] {
			if ctx.Err() != nil {
				return
			}
			store.cleanRetiredBucket(ctx, bucket)
		}
	}
}

func (b *bucketStore) recoverCleanup(name string) {
	if r := recover(); r != nil {
		bucketCleanupErrors.Inc()
		log.Error("[blob_storage] Panic during retired bucket cleanup", "store", b.kind, "path", name, "err", r, "stack", dbg.Stack())
	}
}

func (b *bucketStore) retiredBuckets() []string {
	defer b.recoverCleanup(".")
	b.pendingMu.Lock()
	defer b.pendingMu.Unlock()
	entries, err := afero.ReadDir(b.fs, ".")
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			bucketCleanupErrors.Inc()
			log.Warn("[blob_storage] Cannot scan retired buckets", "store", b.kind, "err", err)
		}
		return nil
	}
	var names []string
	for _, entry := range entries {
		if entry.IsDir() && retiredName.MatchString(entry.Name()) {
			names = append(names, entry.Name())
		}
	}
	bucketsPending.WithLabelValues(b.kind).Set(float64(len(names)))
	return names
}

func (b *bucketStore) cleanRetiredBucket(ctx context.Context, bucket string) {
	defer b.recoverCleanup(bucket)
	start := time.Now()
	err := b.deleteRetiredBucket(ctx, bucket)
	if ctx.Err() != nil {
		return
	}
	bucketDeleteTime.ObserveDuration(start)
	if err != nil {
		bucketCleanupErrors.Inc()
		log.Warn("[blob_storage] Will retry retired bucket cleanup", "store", b.kind, "bucket", bucket, "err", err)
		return
	}
	bucketsPending.WithLabelValues(b.kind).Dec()
	bucketLastSuccess.WithLabelValues(b.kind).Set(float64(time.Now().Unix()))
}

func (b *bucketStore) deleteRetiredBucket(ctx context.Context, dir string) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		f, err := afero.NewIOFS(b.fs).Open(dir)
		if errors.Is(err, fs.ErrInvalid) { // IOFS refuses a name that is not valid UTF-8
			return b.fs.RemoveAll(dir)
		}
		if err != nil {
			return err
		}
		reopen, err := b.unlinkEntries(ctx, dir, f)
		if err != nil {
			return err
		}
		if !reopen {
			return b.fs.Remove(dir)
		}
	}
}

// Keep the directory open after a failed batch to get past persistent errors.
// Otherwise reopen after each full batch, since unlink can reorder entries.
func (b *bucketStore) unlinkEntries(ctx context.Context, dir string, f fs.File) (reopen bool, err error) {
	defer f.Close()
	const batch = 256
	var firstErr error
	for {
		start := time.Now()
		files, readErr := f.(fs.ReadDirFile).ReadDir(batch)
		for _, file := range files {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			child := path.Join(dir, file.Name())
			if file.IsDir() {
				childStart := time.Now()
				err = b.deleteRetiredBucket(ctx, child)
				start = start.Add(time.Since(childStart)) // it made its own pauses
			} else {
				err = b.fs.Remove(child)
				if err == nil {
					bucketFilesDeleted.Inc()
				}
			}
			if err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
				firstErr = err
			}
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return false, readErr
		}
		if readErr != nil || len(files) == 0 {
			return false, firstErr
		}
		// Aim for a quarter of wall time spent unlinking, including on slow disks.
		if len(files) == batch {
			if err := common.Sleep(ctx, max(time.Millisecond, 3*time.Since(start))); err != nil {
				return false, err
			}
			if firstErr == nil {
				return true, nil
			}
		}
	}
}
