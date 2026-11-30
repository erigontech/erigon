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

package antiquary

import (
	"context"
	"encoding/binary"
	"fmt"

	"github.com/spf13/afero"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
)

type BlobRetireResult struct {
	From    uint64
	To      uint64
	Gap     uint64
	Blocked bool
	Files   int
}

type BlobRetireHooks struct {
	CheckedTo          *uint64
	ReportGap          func(from, gap uint64)
	CompressionWorkers func(from, backlogTo uint64) (int, func())
	Seed               func([]string) error
	RemoveOverlaps     func([]string) error
	PruneError         func(error)
}

func RetireBlobSidecars(ctx context.Context, db kv.RwDB, storage blob_storage.BlobStorage, snapshots *freezeblocks.CaplinSnapshots, reader freezeblocks.BeaconSnapshotReader, cfg *clparams.BeaconChainConfig, dirs datadir.Dirs, salt uint32, logger log.Logger, hooks BlobRetireHooks) (BlobRetireResult, error) {
	if err := ctx.Err(); err != nil {
		return BlobRetireResult{}, err
	}
	from, to, backlogTo, ok := nextBlobSegment(snapshots, cfg)
	if !ok {
		return BlobRetireResult{}, nil
	}
	var err error
	checkedTo := hooks.CheckedTo
	if checkedTo == nil {
		checkedTo = new(uint64)
	}
	blobCount := freezeblocks.BlobCountFromBlocks(ctx, snapshots, reader)
	var complete bool
	var gap uint64
	err = db.View(ctx, func(tx kv.Tx) error {
		var err error
		complete, gap, err = blobSegmentComplete(ctx, tx, storage, from, to, checkedTo, blobCount, hooks.ReportGap)
		return err
	})
	if err != nil {
		return BlobRetireResult{}, err
	}
	if !complete {
		return BlobRetireResult{From: from, To: to, Gap: gap, Blocked: true}, nil
	}

	logger.Info("[Antiquary] Antiquating blobs", "from", from, "to", to, "backlogTo", backlogTo)
	workers := 1
	release := func() {}
	if hooks.CompressionWorkers != nil {
		workers, release = hooks.CompressionWorkers(from, backlogTo)
	}
	err = freezeblocks.DumpBlobsSidecar(ctx, storage, db, from, to, salt, dirs, workers, blobCount, log.LvlDebug, logger)
	release()
	if err != nil {
		return BlobRetireResult{}, err
	}
	to = (to / snaptype.CaplinMergeLimit) * snaptype.CaplinMergeLimit
	logger.Info("[Antiquary] Finished Antiquating blobs", "from", from, "to", to)
	if err := snapshots.OpenFolder(); err != nil {
		return BlobRetireResult{}, err
	}
	if err := snapshots.RemoveOverlaps(hooks.RemoveOverlaps); err != nil {
		logger.Warn("[Antiquary] Failed to remove block overlaps", "err", err)
	}
	paths := snapshots.SegFileNames(from, to)
	if hooks.Seed != nil {
		if err := hooks.Seed(paths); err != nil {
			logger.Warn("[Antiquary] Failed to add items to bittorent", "err", err)
		}
	}

	if offline, ok := storage.(*BlobRetirementStore); ok {
		err = offline.prunePublished(ctx, db, snapshots, [][2]uint64{{from, to}})
	} else {
		err = pruneNodeBlobSidecars(ctx, db, storage, from, to, hooks.PruneError)
	}
	if err != nil {
		return BlobRetireResult{}, err
	}
	return BlobRetireResult{From: from, To: to, Files: len(paths) * 2}, nil
}

type BlobRetirementStore struct {
	blob_storage.BlobStorage
	store        *blob_storage.BlobStore
	db           kv.RwDB
	fs           afero.Fs
	openWritable func(context.Context) (kv.RwDB, error)
}

func NewBlobRetirementStore(db kv.RwDB, fs afero.Fs, openWritable func(context.Context) (kv.RwDB, error)) *BlobRetirementStore {
	store := blob_storage.NewBlobStore(db, fs)
	return &BlobRetirementStore{BlobStorage: store, store: store, db: db, fs: fs, openWritable: openWritable}
}

func (s *BlobRetirementStore) Close() { s.db.Close() }

func PrunePublishedBlobSidecars(ctx context.Context, db kv.RwDB, storage *BlobRetirementStore, snapshots *freezeblocks.CaplinSnapshots) error {
	view := snapshots.View()
	ranges := make([][2]uint64, 0, len(view.BlobSidecars()))
	for _, segment := range view.BlobSidecars() {
		ranges = append(ranges, [2]uint64{segment.From(), segment.To()})
	}
	view.Close()
	return storage.prunePublished(ctx, db, snapshots, ranges)
}

type publishedBlobRow struct {
	root  common.Hash
	slot  uint64
	count uint32
}

func (s *BlobRetirementStore) prunePublished(ctx context.Context, index kv.RoDB, snapshots *freezeblocks.CaplinSnapshots, ranges [][2]uint64) error {
	for _, r := range ranges {
		for slot := r[0]; slot < r[1]; {
			var rows []publishedBlobRow
			var err error
			rows, slot, err = s.collectPublishedRows(ctx, index, snapshots, slot, r[1])
			if err != nil {
				return err
			}
			if err := s.removePublishedRows(ctx, rows); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *BlobRetirementStore) collectPublishedRows(ctx context.Context, index kv.RoDB, snapshots *freezeblocks.CaplinSnapshots, from, to uint64) ([]publishedBlobRow, uint64, error) {
	var rows []publishedBlobRow
	next := from
	err := index.View(ctx, func(indexTx kv.Tx) error {
		return s.db.View(ctx, func(blobTx kv.Tx) error {
			for ; next < to && len(rows) < snaptype.CaplinMergeLimit; next++ {
				if err := ctx.Err(); err != nil {
					return err
				}
				root, err := beacon_indicies.ReadCanonicalBlockRoot(indexTx, next)
				if err != nil {
					return err
				}
				if root == (common.Hash{}) {
					continue
				}
				value, err := blobTx.GetOne(kv.BlockRootToKzgCommitments, root[:])
				if err != nil {
					return err
				}
				if len(value) != 4 {
					continue
				}
				row := publishedBlobRow{root: root, slot: next, count: binary.LittleEndian.Uint32(value)}
				if err := s.checkPublishedRow(ctx, snapshots, row); err != nil {
					return err
				}
				rows = append(rows, row)
			}
			return nil
		})
	})
	return rows, next, err
}

func (s *BlobRetirementStore) checkPublishedRow(ctx context.Context, snapshots *freezeblocks.CaplinSnapshots, row publishedBlobRow) error {
	if row.count == 0 {
		return nil
	}
	sidecars, err := snapshots.ReadBlobSidecars(row.slot)
	if err != nil {
		return err
	}
	mismatch := fmt.Errorf("frozen blob segment holds %d of %d sidecars of block %x at slot %d", len(sidecars), row.count, row.root, row.slot)
	if len(sidecars) == int(row.count) {
		mismatch = nil
		for i, sidecar := range sidecars {
			root, err := sidecar.SignedBlockHeader.Header.HashSSZ()
			if err != nil {
				return err
			}
			if sidecar.Index != uint64(i) {
				mismatch = fmt.Errorf("frozen blob segment holds sidecar index %d at position %d of block %x at slot %d", sidecar.Index, i, row.root, row.slot)
				break
			}
			if root != row.root {
				mismatch = fmt.Errorf("frozen blob segment holds sidecars of block %x at slot %d, want %x", root, row.slot, row.root)
				break
			}
		}
	}
	if mismatch == nil {
		return nil
	}
	for idx := range row.count {
		present, err := s.BlobSidecarExists(ctx, row.slot, row.root, uint64(idx))
		if err != nil {
			return err
		}
		if present {
			return mismatch
		}
	}
	return nil
}

func (s *BlobRetirementStore) removePublishedRows(ctx context.Context, rows []publishedBlobRow) error {
	if len(rows) == 0 {
		return nil
	}
	if s.db.ReadOnly() {
		s.db.Close()
		db, err := s.openWritable(ctx)
		if err != nil {
			return err
		}
		s.db = db
		s.store = blob_storage.NewBlobStore(db, s.fs)
		s.BlobStorage = s.store
	}
	return s.db.Update(ctx, func(tx kv.RwTx) error {
		for _, row := range rows {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := s.store.RemoveBlobSidecarsTx(tx, row.slot, row.root); err != nil {
				return err
			}
		}
		return nil
	})
}

func pruneNodeBlobSidecars(ctx context.Context, db kv.RwDB, storage blob_storage.BlobStorage, from, to uint64, onError func(error)) error {
	return db.View(ctx, func(tx kv.Tx) error {
		for slot := from; slot < to; slot++ {
			blockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
			if err != nil {
				return err
			}
			if err := storage.RemoveBlobSidecars(ctx, slot, blockRoot); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if onError == nil {
					return err
				}
				onError(err)
			}
		}
		return nil
	})
}

func blobSegmentComplete(ctx context.Context, tx kv.Tx, storage blob_storage.BlobStorage, from, to uint64, checkedTo *uint64, blobCount freezeblocks.BlobCountBySlotFn, reportGap func(from, gap uint64)) (bool, uint64, error) {
	start := max(from, *checkedTo)
	for slot := start; slot < to; slot++ {
		want, skipped, err := blobCount(tx, slot)
		if err != nil {
			return false, 0, err
		}
		if skipped {
			continue
		}
		blockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
		if err != nil {
			return false, 0, err
		}
		stored, err := blob_storage.BlobsStored(ctx, storage, slot, blockRoot, int(want))
		if err != nil {
			return false, 0, err
		}
		if !stored {
			*checkedTo = slot
			if reportGap != nil {
				reportGap(from, slot)
			}
			return false, slot, nil
		}
	}
	if start > from {
		*checkedTo = from
		return blobSegmentComplete(ctx, tx, storage, from, to, checkedTo, blobCount, reportGap)
	}
	mxBlobRetirementGapSlot.SetUint64(0)
	return true, 0, nil
}
