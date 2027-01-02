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
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/spf13/afero"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/ssz"
	"github.com/erigontech/erigon/db/kv"
)

const (
	subdivisionSlot = 10_000
	listBatch       = 64
	// earliestRescanCalls is how many EarliestStoredSlot calls share one scan that could not read every entry.
	earliestRescanCalls = 32
	rwLocksCount        = 64
	tmpSuffix           = ".tmp"
	// maxParallelSyncs bounds the temp files of one batch that encode and fsync at once.
	maxParallelSyncs = 16
)

// ErrPruneNotStarted reports that pruning failed before any bucket was attempted, so the
// store still holds everything the caller was about to stop advertising.
var ErrPruneNotStarted = errors.New("prune did not start")

// bucketStore holds sidecars under <slot/subdivisionSlot>/<blockRoot>_<index>, and columns also under
// <slot/subdivisionSlot>/packs/<blockRoot>.pack.
//
// The caller picks the slot granularity. Reads need none: a write lands by rename, so a
// reader sees the old file or the new one and never a partial. Writes do — see writeAdmitted.
type bucketStore struct {
	fs         afero.Fs
	pruneMutex sync.RWMutex
	// pruneFloor changes only under pruneMutex; it is atomic so readers that must not queue
	// behind a pending prune can still load it.
	pruneFloor  atomic.Uint64
	closed      bool
	maintenance sync.WaitGroup
	bucketLocks keyedLocks[uint64]
	// dropRows, when set, deletes the index rows of a bucket's roots before the bucket is removed.
	dropRows    func(roots []common.Hash) error
	wakeCleanup chan<- struct{}
	kind        string // metric and log label of the cleanup worker
	// pendingMu makes the pending gauge follow the retired directories: a rename and its count do not
	// fall between the listing and the reset of the gauge.
	pendingMu sync.Mutex
	onPrune   func(uint64)
}

func (b *bucketStore) init(fs afero.Fs) {
	b.fs = fs
}

func (b *bucketStore) Close() {
	b.pruneMutex.Lock()
	b.closed = true
	b.pruneMutex.Unlock()
	b.maintenance.Wait()
}

func (b *bucketStore) startMaintenance() error {
	b.pruneMutex.RLock()
	defer b.pruneMutex.RUnlock()
	if b.closed {
		return io.ErrClosedPipe
	}
	b.maintenance.Add(1)
	return nil
}

// Waiters keep their key alive. Never hold the registry mutex while waiting
// for a root or a bucket, since either can be busy with filesystem I/O.
type keyedLocks[K comparable] struct {
	mu     sync.Mutex
	active map[K]*lockEntry
}

type lockEntry struct {
	sync.RWMutex
	refs int
}

type keyLock[K comparable] struct {
	*lockEntry
	owner *keyedLocks[K]
	key   K
}

func (m *keyedLocks[K]) retain(key K) keyLock[K] {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active == nil {
		m.active = make(map[K]*lockEntry)
	}
	l := m.active[key]
	if l == nil {
		l = new(lockEntry)
		m.active[key] = l
	}
	l.refs++
	return keyLock[K]{l, m, key}
}

func (l keyLock[K]) release() {
	m := l.owner
	m.mu.Lock()
	defer m.mu.Unlock()
	l.refs--
	if l.refs == 0 {
		delete(m.active, l.key)
	}
}

func (m *keyedLocks[K]) lock(key K) keyLock[K] {
	l := m.retain(key)
	l.Lock()
	return l
}

func (l keyLock[K]) unlock() {
	l.Unlock()
	l.release()
}

func (m *keyedLocks[K]) rlock(key K) keyLock[K] {
	l := m.retain(key)
	l.RLock()
	return l
}

func (l keyLock[K]) runlock() {
	l.RUnlock()
	l.release()
}

func (b *bucketStore) path(slot uint64, root common.Hash, idx uint64) (dir, file string) {
	dir = strconv.FormatUint(slot/subdivisionSlot, 10)
	file = fmt.Sprintf("%s/%s_%d", dir, root.String(), idx)
	return dir, file
}

func (b *bucketStore) startWrite(slot uint64) bool {
	b.pruneMutex.RLock()
	if slot < b.pruneFloor.Load() {
		b.pruneMutex.RUnlock()
		return false
	}
	return true
}

func (b *bucketStore) finishWrite() {
	b.pruneMutex.RUnlock()
}

// writeAdmitted encodes v onto a temp file and renames it onto the target, so a failure
// never leaves a partial file where a reader would take it for a complete one.
// created reports whether the target was absent beforehand. The caller holds startWrite.
//
// The temp name is derived from the target alone, so two writes of the same
// (slot, root, idx) would share it and interleave into one file. Callers must
// hold the stripe lock that serializes writes of that file.
func (b *bucketStore) writeAdmitted(slot uint64, root common.Hash, idx uint64, v ssz.Marshaler) (bool, error) {
	defer b.bucketLocks.rlock(slot / subdivisionSlot).runlock()
	dir, file := b.path(slot, root, idx)
	created := false
	if _, err := b.fs.Stat(file); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
		created = true
	}
	if err := b.fs.MkdirAll(dir, 0o755); err != nil {
		return false, err
	}
	tmp := file + tmpSuffix
	if err := b.encodeTo(tmp, v); err != nil {
		b.removeTemp(tmp)
		return false, err
	}
	if err := b.fs.Rename(tmp, file); err != nil {
		b.removeTemp(tmp)
		if created || !isSharingViolation(err) {
			return false, err
		}
		// Windows replaces via MoveFileEx, which needs delete access to the destination,
		// so this fails while another goroutine holds the target open for reading. A
		// sidecar is determined by its (slot, root, idx), so a target still in place is
		// the one this write would have produced; a target that is gone stored nothing.
		if _, statErr := b.fs.Stat(file); statErr != nil {
			return false, err
		}
		return false, nil
	}
	return created, nil
}

// encodeAll encodes entries[positions[j]] onto temps[j].
func (b *bucketStore) encodeAll(temps []string, entries []batchEntry, positions []int) error {
	if len(temps) == 1 { // inline, so a panic reaches the caller's recover and its deferred unlocks
		return b.encodeTo(temps[0], entries[positions[0]].v)
	}
	var g errgroup.Group
	g.SetLimit(maxParallelSyncs)
	for j, i := range positions {
		g.Go(func() error { return b.encodeTo(temps[j], entries[i].v) })
	}
	return g.Wait()
}

// removeTemp best-effort deletes the temp file; the caller already holds the
// real error.
func (b *bucketStore) removeTemp(tmp string) {
	if err := b.fs.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Debug("failed to remove temp file after write failure", "path", tmp, "err", err)
	}
}

func (b *bucketStore) encodeTo(path string, v ssz.Marshaler) error {
	fh, err := b.fs.Create(path)
	if err != nil {
		return err
	}
	defer fh.Close()
	if err := ssz_snappy.EncodeAndWrite(fh, v); err != nil {
		return err
	}
	if err := fh.Sync(); err != nil {
		return err
	}
	return fh.Close()
}

// read decodes the stored sidecar into out. A missing file is reported as not found,
// leaving each caller to decide what absence means.
func (b *bucketStore) read(slot uint64, root common.Hash, idx uint64, out ssz.EncodableSSZ, version clparams.StateVersion) (bool, error) {
	_, file := b.path(slot, root, idx)
	fh, err := b.fs.Open(file)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	defer fh.Close()
	if err := ssz_snappy.DecodeAndReadNoForkDigest(fh, out, version); err != nil {
		// An undecodable sidecar is reported as absent; blob writes (writeAdmitted) then overwrite it.
		log.Warn("[blob_storage] discarding undecodable sidecar", "file", file, "err", err)
		return false, nil
	}
	return true, nil
}

func (b *bucketStore) exists(slot uint64, root common.Hash, idx uint64) (bool, error) {
	_, file := b.path(slot, root, idx)
	if _, err := b.fs.Stat(file); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (b *bucketStore) remove(slot uint64, root common.Hash, idx uint64) error {
	_, err := b.removeFile(slot, root, idx)
	return err
}

// removeFile reports whether it deleted the file; a file that is already gone is not an error.
func (b *bucketStore) removeFile(slot uint64, root common.Hash, idx uint64) (bool, error) {
	_, file := b.path(slot, root, idx)
	err := b.fs.Remove(file)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (b *bucketStore) stream(w io.Writer, slot uint64, root common.Hash, idx uint64) error {
	_, file := b.path(slot, root, idx)
	fh, err := b.fs.Open(file)
	if err != nil {
		return err
	}
	defer fh.Close()
	_, err = io.Copy(w, fh)
	return err
}

// earliestStoredSlot returns the slot that lowest reports for the lowest bucket where it finds a stored
// sidecar; found is false when nothing is stored. A bucket that
// cannot be read is skipped, since its sidecars cannot be served either, but when no readable
// bucket holds a sidecar the first read error is returned, so an unreadable store is not
// mistaken for an empty one.
func (b *bucketStore) earliestStoredSlot(ctx context.Context, lowest func(ctx context.Context, dir string) (slot uint64, found bool, err error)) (slot uint64, found bool, err error) {
	buckets, err := b.buckets()
	if err != nil {
		return 0, false, err
	}
	var firstErr error
	for _, bucket := range buckets {
		slot, stored, err := lowest(ctx, strconv.FormatUint(bucket, 10))
		if stopErr := ctx.Err(); stopErr != nil {
			return 0, false, stopErr
		}
		if err != nil {
			log.Warn("[blob_storage] skipping unreadable column bucket", "bucket", bucket, "err", err)
			if firstErr == nil {
				firstErr = fmt.Errorf("column bucket %d: %w", bucket, err)
			}
			continue
		}
		if stored {
			return slot, true, nil
		}
	}
	return 0, false, firstErr
}

func (b *bucketStore) buckets() ([]uint64, error) {
	entries, err := afero.ReadDir(b.fs, ".")
	if err != nil {
		return nil, err
	}
	buckets := make([]uint64, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		name := entry.Name()
		bucket, err := strconv.ParseUint(name, 10, 64)
		if err != nil || strconv.FormatUint(bucket, 10) != name {
			continue
		}
		buckets = append(buckets, bucket)
	}
	slices.Sort(buckets)
	return buckets, nil
}

func isStoredSidecar(f fs.DirEntry) bool {
	return !f.IsDir() && !strings.HasSuffix(f.Name(), tmpSuffix)
}

func (b *bucketStore) advancePruneFloor(ctx context.Context, slot uint64) ([]uint64, uint64, error) {
	b.pruneMutex.Lock()
	defer b.pruneMutex.Unlock()
	buckets, err := b.buckets()
	if err != nil {
		return nil, 0, err
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if slot > b.pruneFloor.Load() {
		b.pruneFloor.Store(slot)
	}
	cutoff := b.pruneFloor.Load() / subdivisionSlot
	// A retry can still remove whole buckets up to the old boundary after a
	// clock rollback. Inside the retained bucket only the current cutoff applies.
	if b.onPrune != nil {
		b.onPrune(max(slot, cutoff*subdivisionSlot))
	}
	return buckets, cutoff, nil
}

func (b *bucketStore) pruneBetween(ctx context.Context, keepBelow, slot uint64) error {
	if slot == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%w: %w", ErrPruneNotStarted, err)
	}
	if err := b.startMaintenance(); err != nil {
		return fmt.Errorf("%w: %w", ErrPruneNotStarted, err)
	}
	defer b.maintenance.Done()
	buckets, cutoff, err := b.advancePruneFloor(ctx, slot)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrPruneNotStarted, err)
	}

	if cutoff == 0 {
		return nil
	}
	var firstErr error
	for _, bucket := range buckets {
		if err := ctx.Err(); err != nil {
			return err
		}
		if bucket >= cutoff || bucket < keepBelow/subdivisionSlot {
			continue
		}
		if err := b.removeBucket(ctx, bucket, strconv.FormatUint(bucket, 10)); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (b *bucketStore) removeBucket(ctx context.Context, bucket uint64, name string) error {
	if b.dropRows != nil {
		roots, err := b.bucketRoots(ctx, name)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := b.dropRows(roots); err != nil {
			return err
		}
	}
	defer b.bucketLocks.lock(bucket).unlock()
	if b.wakeCleanup != nil {
		return b.retireBucket(name)
	}
	return b.fs.RemoveAll(name)
}

func (b *bucketStore) bucketRoots(ctx context.Context, dir string) ([]common.Hash, error) {
	f, err := b.fs.Open(dir)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	seen := map[common.Hash]struct{}{}
	var roots []common.Hash
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		names, err := f.Readdirnames(listBatch)
		for _, name := range names {
			hex, _, _ := strings.Cut(name, "_")
			root := common.HexToHash(hex)
			if _, ok := seen[root]; ok || root.String() != hex {
				continue
			}
			seen[root] = struct{}{}
			roots = append(roots, root)
		}
		if errors.Is(err, io.EOF) {
			return roots, nil
		}
		if err != nil {
			return nil, err
		}
	}
}

func deleteRootRows(db kv.RwDB, table string) func(roots []common.Hash) error {
	return func(roots []common.Hash) error {
		if len(roots) == 0 {
			return nil
		}
		return db.Update(context.Background(), func(tx kv.RwTx) error {
			for _, root := range roots {
				if err := tx.Delete(table, root[:]); err != nil {
					return err
				}
			}
			return nil
		})
	}
}

type slotLocks struct {
	locks []sync.RWMutex
}

func (s *slotLocks) initLocks() {
	s.locks = make([]sync.RWMutex, rwLocksCount)
}

func (s *slotLocks) forSlot(slot uint64) *sync.RWMutex {
	return &s.locks[slot%rwLocksCount]
}
