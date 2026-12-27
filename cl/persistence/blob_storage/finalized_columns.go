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
	"context"
	"errors"
	"io"
	"math"
	"os"
	"path"
	"runtime"
	"sync"
	"time"

	"github.com/spf13/afero"

	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/diagnostics/metrics"
)

var (
	compactedColumns = metrics.GetOrCreateCounter("caplin_columns_compacted_total")
	compactionErrors = metrics.GetOrCreateCounter("caplin_column_compaction_errors_total")
)

// StartColumnCompaction gradually packs gossip columns behind finality.
// Revisit only the most recently finalized epoch on startup. Older loose
// files remain readable and expire through normal pruning.
func StartColumnCompaction(ctx context.Context, db kv.RoDB, columns DataColumnStorage) func() {
	s, ok := columns.(*dataColumnStorageImpl)
	if !ok || s.beaconChainConfig.SlotsPerEpoch == 0 || s.beaconChainConfig.NumberOfColumns > math.MaxUint16 || s.beaconChainConfig.SecondsPerSlot == 0 {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() {
		// Two opportunities per slot leave room to catch up without
		// rewriting an epoch in a burst at the finality boundary.
		tick := time.NewTicker(time.Duration(s.beaconChainConfig.SecondsPerSlot) * time.Second / 2)
		defer tick.Stop()
		var next uint64
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				var err error
				next, err = s.compactNext(ctx, db, next)
				if err != nil && ctx.Err() == nil {
					compactionErrors.Inc()
					log.Warn("[blob_storage] Column compaction failed", "next", next, "err", err)
				}
			}
		}
	})
	return func() { cancel(); wg.Wait() }
}

func (s *dataColumnStorageImpl) compactNext(ctx context.Context, db kv.RoDB, next uint64) (uint64, error) {
	var root common.Hash
	cfg := s.beaconChainConfig
	err := db.View(ctx, func(tx kv.Tx) error {
		end, err := beacon_indicies.ReadHighestFinalized(tx)
		if err != nil {
			return err
		}
		if end < cfg.SlotsPerEpoch || next >= end || end/cfg.SlotsPerEpoch <= cfg.FuluForkEpoch {
			return nil
		}
		if next == 0 {
			next = end - cfg.SlotsPerEpoch
		}
		next = max(next, s.pruneFloor.Load(), cfg.FuluForkEpoch*cfg.SlotsPerEpoch)
		if next >= end {
			return nil
		}
		root, err = beacon_indicies.ReadCanonicalBlockRoot(tx, next)
		if err == nil && root == (common.Hash{}) {
			next++
		}
		return err
	})
	if err != nil || root == (common.Hash{}) {
		return next, err
	}
	// Release the read transaction before any filesystem I/O. A single
	// unreadable block must not stall compaction of subsequent blocks.
	return next + 1, s.compactColumns(ctx, next, root)
}

// compactColumns preserves existing frames byte for byte. Concurrent readers
// try loose files first, so publish and sync the pack before retiring any copy.
func (s *dataColumnStorageImpl) compactColumns(ctx context.Context, slot uint64, root common.Hash) error {
	lock := s.retainRoot(root)
	defer s.releaseRoot(root)
	lock.Lock()
	defer lock.Unlock()
	if !s.startWrite(slot) {
		return nil
	}
	bucket := s.forBucket(slot / subdivisionSlot)
	bucket.RLock()
	defer bucket.RUnlock()
	// The bucket lock now excludes removal. Keeping pruneMutex across
	// pack I/O would let a queued prune stall writes to other buckets.
	s.finishWrite()

	dir, file := s.packPath(slot, root)
	pk, err := s.openPackFile(file)
	if err != nil {
		return err
	}
	defer pk.Close()
	width := s.beaconChainConfig.NumberOfColumns
	loose := make([]uint32, width)
	count := 0
	for i := range width {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, name := s.path(slot, root, i)
		info, err := s.fs.Stat(name)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > int64(maxFrame) {
			continue
		}
		loose[i] = uint32(info.Size())
		count++
	}
	if count == 0 || (pk == nil && count < 2) {
		return nil
	}
	if err := s.fs.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp := file + tmpSuffix
	err = s.writePackTemp(tmp, func(out afero.File) ([]uint32, error) {
		lengths := make([]uint32, width)
		var data []byte
		buf := make([]byte, 32*1024)
		for i, n := range loose {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			frame, packed := pk.frame(uint64(i))
			if n != 0 {
				_, name := s.path(slot, root, uint64(i))
				if cap(data) < int(n) {
					data = make([]byte, n)
				}
				data = data[:n]
				f, err := s.fs.Open(name)
				if err != nil {
					return nil, err
				}
				_, err = io.ReadFull(f, data)
				f.Close()
				if err != nil {
					return nil, err
				}
				if stored, err := peekColumnSlot(bytes.NewReader(data)); err != nil || stored != slot {
					return nil, errColumnConflict
				}
				if packed {
					// A crash can leave duplicates. Never replace a different
					// existing frame or delete a loose override.
					if frame.n != n {
						return nil, errColumnConflict
					}
					if cap(buf) < int(n) {
						buf = make([]byte, n)
					}
					if _, err := pk.ReadAt(buf[:n], int64(frame.off)); err != nil {
						return nil, err
					}
					if !bytes.Equal(data, buf[:n]) {
						return nil, errColumnConflict
					}
				}
				if err := writeFixed(out, data); err != nil {
					return nil, err
				}
				lengths[i] = n
			} else if packed {
				r := io.NewSectionReader(pk, int64(frame.off), int64(frame.n))
				written, err := io.CopyBuffer(out, r, buf)
				if err != nil {
					return nil, err
				}
				if written != int64(frame.n) {
					return nil, io.ErrUnexpectedEOF
				}
				lengths[i] = frame.n
			}
		}
		return lengths, nil
	})
	if err != nil {
		return err
	}
	pk.Close()
	if err := s.fs.Rename(tmp, file); err != nil {
		s.removeTemp(tmp)
		return err
	}
	if runtime.GOOS != "windows" {
		// The packs directory may itself have just been created.
		for _, name := range []string{dir, path.Dir(dir)} {
			d, err := s.fs.Open(name)
			if err != nil {
				return err
			}
			err = d.Sync()
			d.Close()
			if err != nil {
				return err
			}
		}
	}
	for i, n := range loose {
		if n == 0 {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.remove(slot, root, uint64(i)); err != nil {
			return err
		}
		compactedColumns.Inc()
	}
	return nil
}

var errColumnConflict = errors.New("loose column conflicts with the expected slot or pack frame")
