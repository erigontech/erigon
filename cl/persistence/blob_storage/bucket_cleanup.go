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
	"io"
	"io/fs"
	"os"
	"path"
	"strconv"
	"sync"
	"time"

	"github.com/spf13/afero"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/diagnostics/metrics"
)

const retiredPrefix = ".pruning-"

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
	stores := make(map[string]*bucketStore)
	if b, ok := blobs.(*BlobStore); ok {
		b.wakeCleanup = wake
		b.stopped = ctx.Err
		stores["blob"] = &b.bucketStore
	}
	if c, ok := columns.(*dataColumnStorageImpl); ok {
		c.wakeCleanup = wake
		c.onPrune = onColumnPrune
		c.stopped = ctx.Err
		stores["column"] = &c.bucketStore
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		retry := time.NewTicker(time.Minute)
		defer retry.Stop()
		for ctx.Err() == nil {
			// A scan on startup also resumes a partial deletion after a restart.
			for kind, store := range stores {
				store.cleanRetiredBuckets(ctx, kind)
			}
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
	retired := retiredPrefix + name
	// A restart can leave an older generation draining. Check before renaming
	// since some filesystems can replace the destination directory.
	var info os.FileInfo
	var err error
	if l, ok := b.fs.(afero.Lstater); ok {
		info, _, err = l.LstatIfPossible(retired)
	} else {
		info, err = b.fs.Stat(retired)
	}
	if err == nil {
		if !info.IsDir() {
			return &os.PathError{Op: "retire", Path: retired, Err: os.ErrExist}
		}
		return nil // the next prune retries
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := b.fs.Rename(name, retired); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil // another prune already detached it
		}
		return err
	}
	select {
	case b.wakeCleanup <- struct{}{}:
	default:
	}
	return nil
}

func (b *bucketStore) cleanRetiredBuckets(ctx context.Context, kind string) {
	buckets, err := b.listBuckets(retiredPrefix)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			bucketCleanupErrors.Inc()
			log.Warn("[blob_storage] Cannot scan retired buckets", "store", kind, "err", err)
		}
		return
	}
	pending := bucketsPending.WithLabelValues(kind)
	pending.Set(float64(len(buckets)))
	for _, bucket := range buckets {
		start := time.Now()
		err = b.deleteRetiredBucket(ctx, retiredPrefix+strconv.FormatUint(bucket, 10))
		if ctx.Err() != nil {
			return
		}
		bucketDeleteTime.ObserveDuration(start)
		if err != nil {
			bucketCleanupErrors.Inc()
			log.Warn("[blob_storage] Will retry retired bucket cleanup", "store", kind, "bucket", bucket, "err", err)
			continue
		}
		pending.Dec()
		bucketLastSuccess.WithLabelValues(kind).Set(float64(time.Now().Unix()))
	}
}

// Keep the directory open after a failed batch to get past persistent errors.
// Otherwise reopen after each full batch, since unlink can reorder entries.
func (b *bucketStore) deleteRetiredBucket(ctx context.Context, dir string) error {
	const batch = 256
	var firstErr error
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		f, err := afero.NewIOFS(b.fs).Open(dir)
		if err != nil {
			return err
		}
		for {
			start := time.Now()
			files, readErr := f.(fs.ReadDirFile).ReadDir(batch)
			for _, file := range files {
				if err := ctx.Err(); err != nil {
					f.Close()
					return err
				}
				child := path.Join(dir, file.Name())
				if file.IsDir() {
					err = b.deleteRetiredBucket(ctx, child)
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
			if readErr != nil || len(files) == 0 {
				f.Close()
				if readErr != nil && !errors.Is(readErr, io.EOF) {
					return readErr
				}
				if firstErr != nil {
					return firstErr
				}
				return b.fs.Remove(dir)
			}
			// Aim for a quarter of wall time spent unlinking, including on slow disks.
			if len(files) == batch {
				if err := common.Sleep(ctx, max(time.Millisecond, 3*time.Since(start))); err != nil {
					f.Close()
					return err
				}
				if firstErr == nil {
					break
				}
			}
		}
		f.Close()
	}
}
