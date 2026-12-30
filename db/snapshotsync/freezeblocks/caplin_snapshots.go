// Copyright 2024 The Erigon Authors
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

package freezeblocks

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/node/ethconfig"
)

var sidecarSSZSize = (&cltypes.BlobSidecar{}).EncodingSizeSSZ()

// value: chunked(ssz(SignedBeaconBlocks))
// slot       -> beacon_slot_segment_offset

type CaplinSnapshots struct {
	snapshotsync.BaseRoSnapshots

	// salt-blocks.txt is the EL blocks salt; caplin has no salt file of its own, so its
	// indexes stay on 0 as they always have been.
	Salt uint32

	tmpdir string
	logger log.Logger
	pruned bool
	// chain cfg
	beaconCfg *clparams.BeaconChainConfig
}

// NewCaplinSnapshots - opens all snapshots. But to simplify everything:
//   - it opens snapshots only on App start and immutable after
//   - all snapshots of given blocks range must exist - to make this blocks range available
//   - gaps are not allowed
//   - segment have [from:to) semantic
//
// alignMin is false: blobs only start at Deneb and trail blocks, and aligning would pin
// block availability to the blob tip.
func NewCaplinSnapshots(cfg ethconfig.BlocksFreezing, beaconCfg *clparams.BeaconChainConfig, dirs datadir.Dirs, logger log.Logger) *CaplinSnapshots {
	c := &CaplinSnapshots{
		BaseRoSnapshots: *snapshotsync.NewBaseRoSnapshots(cfg, dirs.Snap, snaptype.CaplinSnapshotTypes, snaptype.BeaconBlocks, false, logger),
		tmpdir:          dirs.Tmp,
		logger:          logger,
		beaconCfg:       beaconCfg,
	}
	// The same slot=>offset mapping indexes both caplin types.
	beaconIdx := snaptype.IndexBuilderFunc(func(ctx context.Context, info snaptype.FileInfo, salt uint32, _ *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) error {
		return snapshotsync.BeaconSimpleIdx(ctx, info, salt, tmpDir, p, lvl, logger)
	})
	c.SetIndexBuilder(snaptype.BeaconBlocks, beaconIdx)
	c.SetIndexBuilder(snaptype.BlobSidecars, beaconIdx)
	c.AnchorVisibleAtLowestDirty(snaptype.CaplinEnums.BeaconBlocks)
	return c
}

func (s *CaplinSnapshots) SetPruned() {
	s.pruned = true
	s.RequireIndexedCover()
}

func (s *CaplinSnapshots) Close() {
	if s == nil {
		return
	}
	s.BaseRoSnapshots.Close()
}

func (s *CaplinSnapshots) RemoveOverlaps(onDelete func(l []string) error) error {
	if s == nil {
		return nil
	}
	return s.BaseRoSnapshots.RemoveOverlaps(onDelete)
}

func (s *CaplinSnapshots) SegmentsMax() uint64 { return s.IndicesMax() }

func (s *CaplinSnapshots) LogStat(str string) {
	s.logger.Info(fmt.Sprintf("[snapshots:%s] Stat", str),
		"blocks", common.PrettyExact(s.SegmentsMax()+1), "indices", common.PrettyExact(s.IndicesMax()+1))
}

func (s *CaplinSnapshots) LS() {
	if s == nil {
		return
	}
	view := s.View()
	defer view.Close()

	var stats seg.Stats
	lsSeg := func(d *seg.Decompressor) {
		log.Info("[agg] ", "f", d.FileName(), "words", d.Count(), "dictOnDisk", common.ByteCount(d.SerializedTotalDictSize()), "dictMem", common.ByteCount(d.DictMemSize()))
		stats.Add(d)
	}
	for _, sn := range view.BeaconBlocks() {
		lsSeg(sn.Src().Decompressor)
	}
	for _, sn := range view.BlobSidecars() {
		lsSeg(sn.Src().Decompressor)
	}
	log.Info("[agg] total", "words", stats.Words, "dictOnDisk", common.ByteCount(stats.Dict), "dictMem", common.ByteCount(stats.DictMem))
}

func (s *CaplinSnapshots) SegFileNames(from, to uint64) []string {
	view := s.View()
	defer view.Close()

	var res []string
	for _, seg := range view.BeaconBlocks() {
		if seg.From() >= from && seg.To() <= to {
			res = append(res, seg.Src().FileName())
		}
	}
	for _, seg := range view.BlobSidecars() {
		if seg.From() >= from && seg.To() <= to {
			res = append(res, seg.Src().FileName())
		}
	}
	return res
}

func (s *CaplinSnapshots) OpenBeaconBlocks() error {
	return s.openFolder(false, func(f snaptype.FileInfo) bool {
		return f.Type != nil && f.Type.Enum() == snaptype.CaplinEnums.BeaconBlocks
	})
}

func (s *CaplinSnapshots) OpenFolderOptimistically() error {
	return s.openFolder(true, nil)
}

func (s *CaplinSnapshots) openFolder(optimistic bool, fileFilter func(snaptype.FileInfo) bool) error {
	files, err := snapshotsync.AllTypedSegments(s.Dir(), s.Types())
	if err != nil {
		return err
	}
	list := make([]string, 0, len(files))
	for i := range files {
		if fileFilter != nil && !fileFilter(files[i]) {
			continue
		}
		f := &files[i]
		_, fName := filepath.Split(f.Path)
		list = append(list, fName)
	}
	return s.OpenList(list, optimistic)
}

type CaplinView struct {
	base *snapshotsync.View
}

var (
	ErrBeaconBlocksRangeWait = errors.New("beacon block range has no canonical successor")
	ErrBeaconBlocksData      = errors.New("bad beacon block data")
)

func (s *CaplinSnapshots) View() *CaplinView {
	return &CaplinView{base: s.BaseRoSnapshots.View()}
}

func (v *CaplinView) Close() { v.base.Close() }

func (v *CaplinView) BeaconBlocks() []*snapshotsync.VisibleSegment {
	return v.base.Segments(snaptype.BeaconBlocks)
}

func (v *CaplinView) BlobSidecars() []*snapshotsync.VisibleSegment {
	return v.base.Segments(snaptype.BlobSidecars)
}

func (v *CaplinView) BeaconBlocksSegment(slot uint64) (*snapshotsync.VisibleSegment, bool) {
	return v.base.Segment(snaptype.BeaconBlocks, slot)
}

func validateBeaconBlocksRangeLinks(tx kv.Tx, fromSlot, toSlot uint64) error {
	cursor, err := tx.Cursor(kv.CanonicalBlockRoots)
	if err != nil {
		return err
	}
	defer cursor.Close()

	successorKey, successorValue, err := cursor.Seek(base_encoding.Encode64ToBytes4(toSlot))
	if err != nil {
		return err
	}
	if successorKey == nil {
		return ErrBeaconBlocksRangeWait
	}
	successorSlot := base_encoding.Decode64FromBytes4(successorKey)
	successorRoot := common.BytesToHash(successorValue)
	_, lastValue, err := cursor.Prev()
	if err != nil {
		return err
	}
	lastRoot := common.BytesToHash(lastValue)
	firstKey, firstValue, err := cursor.Seek(base_encoding.Encode64ToBytes4(fromSlot))
	if err != nil {
		return err
	}
	if base_encoding.Decode64FromBytes4(firstKey) >= toSlot {
		return fmt.Errorf("%w: skipped too many blocks in a row during snapshot generation, range %d-%d at slot %d", ErrBeaconBlocksData, fromSlot, toSlot, fromSlot+1000)
	}
	firstSlot := base_encoding.Decode64FromBytes4(firstKey)
	firstRoot := common.BytesToHash(firstValue)
	successorParent, err := beacon_indicies.ReadParentBlockRoot(tx, successorRoot)
	if err != nil {
		return err
	}
	if successorParent != lastRoot {
		return fmt.Errorf("%w: successor canonical block parent mismatch at slot %d", ErrBeaconBlocksData, successorSlot)
	}

	firstParent, err := beacon_indicies.ReadParentBlockRoot(tx, firstRoot)
	if err != nil {
		return err
	}
	if fromSlot == 0 {
		if firstSlot != 0 {
			return fmt.Errorf("%w: first canonical block at slot %d is not genesis", ErrBeaconBlocksData, firstSlot)
		}
		if firstParent != (common.Hash{}) {
			return fmt.Errorf("%w: genesis block at slot %d has parent %x", ErrBeaconBlocksData, firstSlot, firstParent)
		}
	} else {
		predecessorKey, predecessorValue, err := cursor.Prev()
		if err != nil {
			return err
		}
		if predecessorKey == nil {
			return fmt.Errorf("%w: no canonical predecessor for first block at slot %d", ErrBeaconBlocksData, firstSlot)
		}
		predecessorRoot := common.BytesToHash(predecessorValue)
		if firstParent != predecessorRoot {
			return fmt.Errorf("%w: first canonical block parent mismatch at slot %d", ErrBeaconBlocksData, firstSlot)
		}
	}
	return nil
}

func dumpBeaconBlocksRange(ctx context.Context, db kv.RoDB, fromSlot uint64, toSlot uint64, salt uint32, dirs datadir.Dirs, workers int, lvl log.Lvl, logger log.Logger, private bool, dropDownloads func(from, to uint64) error) (bool, error) {
	tmpDir, snapDir := dirs.Tmp, dirs.Snap

	segName := snaptype.BeaconBlocks.FileName(version.ZeroVersion, fromSlot, toSlot)
	f, _, _ := snaptype.ParseFileName(snapDir, segName)

	tx, err := db.BeginRo(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	output := f.Path
	var marker *snaptype.PrivateBeaconFiles
	if private {
		if err := validateBeaconBlocksRangeLinks(tx, fromSlot, toSlot); err != nil {
			return false, err
		}
		logger.Info("[Antiquary] Antiquating", "from", fromSlot, "to", toSlot)
		marker, err = snaptype.PreparePrivateSegment(snapDir, f)
		if err != nil {
			return false, err
		}
		logger.Log(lvl, "Dumping beacon blocks", "from", fromSlot, "to", toSlot)
		output += ".tmp"
	}

	compressCfg := seg.DefaultCfg
	compressCfg.Workers = workers
	sn, err := seg.NewCompressor(ctx, "Snapshot BeaconBlocks", output, tmpDir, compressCfg, lvl, logger)
	if err != nil {
		return false, err
	}
	defer sn.Close()

	dataError := func(format string, args ...any) error {
		if private {
			return fmt.Errorf("%w: %s", ErrBeaconBlocksData, fmt.Sprintf(format, args...))
		}
		return fmt.Errorf(format, args...)
	}
	skippedInARow := 0
	var prevBlockRoot common.Hash

	// Generate .seg file, which is just the list of beacon blocks.
	for i := fromSlot; i < toSlot; i++ {
		// read root.
		blockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, i)
		if err != nil {
			return false, err
		}
		parentRoot, err := beacon_indicies.ReadParentBlockRoot(tx, blockRoot)
		if err != nil {
			return false, err
		}
		if blockRoot != (common.Hash{}) && prevBlockRoot != (common.Hash{}) && parentRoot != prevBlockRoot {
			return false, dataError("parent block root mismatch at slot %d", i)
		}

		dump, err := tx.GetOne(kv.BeaconBlocks, dbutils.BlockBodyKey(i, blockRoot))
		if err != nil {
			return false, err
		}
		if i%20_000 == 0 {
			logger.Log(lvl, "Dumping beacon blocks", "progress", i)
		}
		if len(dump) == 0 && blockRoot != (common.Hash{}) {
			return false, dataError("canonical block %x at slot %d has no body", blockRoot, i)
		}
		if len(dump) == 0 {
			skippedInARow++
		} else {
			prevBlockRoot = blockRoot
			skippedInARow = 0
		}
		if skippedInARow > 1000 {
			return false, dataError("skipped too many blocks in a row during snapshot generation, range %d-%d at slot %d", fromSlot, toSlot, i)
		}
		if err := sn.AddWord(dump); err != nil {
			return false, err
		}
	}
	tx.Rollback()
	if sn.Count() != snaptype.CaplinMergeLimit {
		return false, fmt.Errorf("expected %d blocks, got %d", snaptype.CaplinMergeLimit, sn.Count())
	}
	if err := sn.Compress(); err != nil {
		return false, fmt.Errorf("compress: %w", err)
	}
	if private {
		if err := snapshotsync.CheckPrivateBeaconInstall(snapDir, marker); err != nil {
			return false, errors.Join(err, dir.RemoveFile(output))
		}
		if err := dropDownloads(fromSlot, toSlot); err != nil {
			return false, errors.Join(err, dir.RemoveFile(output))
		}
		if err := removeIndexAndTorrents(snapDir, fromSlot, toSlot, snaptype.BeaconBlocks); err != nil {
			return false, errors.Join(err, dir.RemoveFile(output))
		}
		if err := dir.FsyncDir(snapDir); err != nil {
			return false, errors.Join(err, dir.RemoveFile(output))
		}
		if err := marker.WritePending(snapDir); err != nil {
			return false, errors.Join(err, dir.RemoveFile(output))
		}
		if err := os.Rename(output, f.Path); err != nil {
			return false, errors.Join(fmt.Errorf("rename: %w", err), dir.RemoveFile(output), marker.FinishPending(snapDir, false))
		}
	}
	// Generate .idx file, which is the slot => offset mapping.
	p := &background.Progress{}

	if err := snapshotsync.BeaconSimpleIdx(ctx, f, salt, tmpDir, p, lvl, logger); err != nil {
		if !private {
			return true, err
		}
		removeErr := dir.RemoveFile(f.Path)
		if removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			return true, errors.Join(err, removeErr)
		}
		return false, errors.Join(err, removeErr, marker.FinishPending(snapDir, false))
	}
	return true, nil
}

func DumpBlobSidecarsRange(ctx context.Context, db kv.RoDB, storage blob_storage.BlobStorage, fromSlot uint64, toSlot uint64, salt uint32, dirs datadir.Dirs, workers int, blobCountFn BlobCountBySlotFn, lvl log.Lvl, logger log.Logger) error {
	if blobCountFn == nil {
		return errors.New("dump blob sidecars: a blob count from the blocks is required to tell a blobless slot from a missing count row")
	}
	tmpDir, snapDir := dirs.Tmp, dirs.Snap

	segName := snaptype.BlobSidecars.FileName(version.ZeroVersion, fromSlot, toSlot)
	f, _, _ := snaptype.ParseFileName(snapDir, segName)
	stagingPath := f.Path + ".tmp"

	compressCfg := seg.DefaultCfg
	compressCfg.Workers = workers
	sn, err := seg.NewCompressor(ctx, "Snapshot BlobSidecars", stagingPath, tmpDir, compressCfg, lvl, logger)
	if err != nil {
		return err
	}
	defer sn.Close()

	tx, err := db.BeginRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	reusableBuf := []byte{}

	// Generate .seg file, which is just the list of beacon blocks.
	for i := fromSlot; i < toSlot; i++ {
		// read root.
		blockRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, i)
		if err != nil {
			return err
		}

		commitmentsCount, err := storage.KzgCommitmentsCount(ctx, blockRoot)
		if err != nil {
			return err
		}
		blobCount, payloadSkipped, err := blobCountFn(tx, i)
		if err != nil {
			return err
		}
		if payloadSkipped {
			if err := sn.AddWord(nil); err != nil {
				return err
			}
			continue
		}
		if blobCount != uint64(commitmentsCount) {
			return fmt.Errorf("blob storage count mismatch at slot %d: %d != %d", i, blobCount, commitmentsCount)
		}
		if commitmentsCount == 0 {
			if err := sn.AddWord(nil); err != nil {
				return err
			}
			continue
		}
		sidecars, found, err := storage.ReadBlobSidecars(ctx, i, blockRoot)
		if err != nil {
			return err
		}
		if uint64(len(sidecars)) != blobCount {
			return fmt.Errorf("blob sidecars count mismatch at slot %d: %d != %d", i, len(sidecars), blobCount)
		}
		if !found {
			return fmt.Errorf("blob sidecars not found for block %d", i)
		}
		reusableBuf = reusableBuf[:0]
		// Make a concatenated SSZ of all sidecars.
		for _, sidecar := range sidecars {
			reusableBuf, err = sidecar.EncodeSSZ(reusableBuf)
			if err != nil {
				return err
			}
		}

		if i%20_000 == 0 {
			logger.Log(lvl, "Dumping beacon blobs", "progress", i)
		}
		if err := sn.AddWord(reusableBuf); err != nil {
			return err
		}

	}
	tx.Rollback()
	if err := sn.Compress(); err != nil {
		return fmt.Errorf("compress: %w", err)
	}
	if err := removeIndexAndTorrents(snapDir, fromSlot, toSlot, snaptype.BlobSidecars); err != nil {
		return err
	}
	if err := os.Rename(stagingPath, f.Path); err != nil {
		return err
	}
	// Generate .idx file, which is the slot => offset mapping.
	p := &background.Progress{}

	return snapshotsync.BeaconSimpleIdx(ctx, f, salt, tmpDir, p, lvl, logger)
}

func removeIndexAndTorrents(snapDir string, from, to uint64, typ snaptype.SnapType) error {
	idx := snaptype.IdxFileMask(from, to, typ.Indexes()[0].Name)
	masks := []string{idx, idx + ".torrent", typ.FileMask(from, to) + ".torrent"}
	entries, err := os.ReadDir(snapDir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if slices.ContainsFunc(masks, func(mask string) bool {
			matched, _ := filepath.Match(mask, e.Name())
			return matched
		}) {
			if typ.Enum() == snaptype.CaplinEnums.BeaconBlocks {
				v, err := version.ParseVersion(e.Name())
				if err != nil || v.Greater(typ.Versions().Current) {
					continue
				}
			}
			if err := dir.RemoveFile(filepath.Join(snapDir, e.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

func DumpBeaconBlocksWithBoundaryChecks(ctx context.Context, db kv.RoDB, fromSlot, toSlot uint64, salt uint32, dirs datadir.Dirs, workers int, lvl log.Lvl, logger log.Logger, dropDownloads func(from, to uint64) error) (installed bool, err error) {
	return dumpBeaconBlocksRange(ctx, db, fromSlot, toSlot, salt, dirs, workers, lvl, logger, true, dropDownloads)
}

func DumpBeaconBlocks(ctx context.Context, db kv.RoDB, fromSlot, toSlot uint64, salt uint32, dirs datadir.Dirs, workers int, lvl log.Lvl, logger log.Logger) error {
	for i := fromSlot; i+snaptype.CaplinMergeLimit <= toSlot; i += snaptype.CaplinMergeLimit {
		to := i + snaptype.CaplinMergeLimit
		logger.Log(lvl, "Dumping beacon blocks", "from", i, "to", to)
		if _, err := dumpBeaconBlocksRange(ctx, db, i, to, salt, dirs, workers, lvl, logger, false, nil); err != nil {
			return err
		}
	}
	return nil
}

type BlobCountBySlotFn func(tx kv.Tx, slot uint64) (count uint64, payloadSkipped bool, err error)

func BlobCountFromBlocks(ctx context.Context, sn *CaplinSnapshots, r BeaconSnapshotReader) BlobCountBySlotFn {
	return func(tx kv.Tx, slot uint64) (uint64, bool, error) {
		view := sn.View()
		_, ok := view.BeaconBlocksSegment(slot)
		view.Close()
		if !ok {
			return 0, false, fmt.Errorf("slot %d: no frozen beacon block segment to count its blobs against", slot)
		}
		block, root, err := readCanonicalBlock(ctx, tx, r, slot)
		if err != nil || block == nil {
			return 0, false, err
		}
		commitments := block.Block.Body.GetBlobKzgCommitments()
		if commitments == nil || commitments.Len() == 0 {
			return 0, false, nil
		}
		if block.Version() >= clparams.GloasVersion {
			skipped, err := PayloadSkipped(ctx, tx, sn, r, block, root)
			if err != nil || skipped {
				return 0, skipped, err
			}
		}
		return uint64(commitments.Len()), false, nil
	}
}

func PayloadSkipped(ctx context.Context, tx kv.Tx, sn *CaplinSnapshots, r BeaconSnapshotReader, block *cltypes.SignedBeaconBlock, root common.Hash) (bool, error) {
	finalized, err := beacon_indicies.ReadHighestFinalized(tx)
	if err != nil {
		return false, err
	}
	checkpoint := finalized / sn.beaconCfg.SlotsPerEpoch * sn.beaconCfg.SlotsPerEpoch
	for slot := block.Block.Slot + 1; slot <= max(sn.BlocksAvailable(), checkpoint); slot++ {
		child, _, err := readCanonicalBlock(ctx, tx, r, slot)
		if err != nil {
			return false, err
		}
		if child == nil {
			continue
		}
		if child.Version() < clparams.GloasVersion {
			return false, fmt.Errorf("block at slot %d: pre-Gloas block after a Gloas block", slot)
		}
		return child.Block.ParentRoot == root && child.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash != block.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash, nil
	}
	if finalized == 0 {
		return false, errors.New("the finalized slot is not known yet; run the node until fork choice stores one")
	}
	return false, nil
}

func readCanonicalBlock(ctx context.Context, tx kv.Tx, r BeaconSnapshotReader, slot uint64) (block *cltypes.SignedBeaconBlock, root common.Hash, err error) {
	if err := ctx.Err(); err != nil {
		return nil, common.Hash{}, err
	}
	block, err = r.ReadBeaconBlockBodyBySlot(ctx, tx, slot)
	if err != nil {
		return nil, common.Hash{}, err
	}
	canonicalRoot, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
	if err != nil {
		return nil, common.Hash{}, err
	}
	if block == nil {
		if canonicalRoot != (common.Hash{}) {
			return nil, common.Hash{}, fmt.Errorf("canonical block at slot %d is missing", slot)
		}
		return nil, common.Hash{}, nil
	}
	if block.Version() < clparams.GloasVersion {
		return block, common.Hash{}, nil
	}
	root, err = block.Block.HashSSZ()
	if err != nil {
		return nil, common.Hash{}, err
	}
	if block.Block.Slot != slot || root != canonicalRoot {
		return nil, common.Hash{}, fmt.Errorf("block at slot %d is not canonical", slot)
	}
	return block, root, nil
}

func DumpBlobsSidecar(ctx context.Context, blobStorage blob_storage.BlobStorage, db kv.RoDB, fromSlot, toSlot uint64, salt uint32, dirs datadir.Dirs, compressWorkers int, blobCountFn BlobCountBySlotFn, lvl log.Lvl, logger log.Logger) error {
	cfg := snapcfg.KnownCfgOrDevnet("")
	for i := fromSlot; i < toSlot; i = chooseSegmentEnd(i, toSlot, snaptype.CaplinEnums.BlobSidecars, cfg) {
		blocksPerFile := snapcfg.MergeLimitFromCfg(cfg, snaptype.CaplinEnums.BlobSidecars, i)

		if toSlot-i < blocksPerFile {
			break
		}
		to := chooseSegmentEnd(i, toSlot, snaptype.CaplinEnums.BlobSidecars, cfg)
		logger.Log(lvl, "Dumping blobs sidecars", "from", i, "to", to)
		if err := DumpBlobSidecarsRange(ctx, db, blobStorage, i, to, salt, dirs, compressWorkers, blobCountFn, lvl, logger); err != nil {
			return err
		}
	}
	return nil
}

// BuildMissingIndices indexes every caplin segment that is on disk but not indexed yet.
// It opens the folder first because the dirty set it walks only exists after an open, and
// the antiquary calls this before its own OpenFolder. That open is optimistic so that a
// corrupt .idx reaches the dirty set unindexed and gets rebuilt here, rather than failing
// the open and leaving the node with no way to repair it.
func (s *CaplinSnapshots) BuildMissingIndices(ctx context.Context, logger log.Logger) error {
	if s == nil {
		return nil
	}
	if err := s.OpenFolderOptimistically(); err != nil {
		return err
	}
	return s.IndexMissed(ctx, "caplin", s.tmpdir, nil, logger)
}

// ReadFrozenBeaconBlockBodyForIntegrity validates the stored body root before promoting blinded blocks.
func (s *CaplinSnapshots) ReadFrozenBeaconBlockBodyForIntegrity(slot uint64) (*cltypes.SignedBeaconBlock, error) {
	sn, ok, closeSegment := s.ViewSingleFile(snaptype.BeaconBlocks, slot)
	defer closeSegment()
	if !ok {
		return nil, nil
	}

	buf, err := sn.Get(slot)
	if err != nil {
		return nil, err
	}
	if len(buf) == 0 {
		return nil, nil
	}
	reader, err := getZstdReader(bytes.NewReader(buf))
	if err != nil {
		return nil, err
	}
	defer putZstdReader(reader)
	return snapshot_format.ReadBeaconBlockBodyFromSnapshotForIntegrity(reader, s.beaconCfg)
}

func (s *CaplinSnapshots) ReadHeader(slot uint64, tx kv.Tx) (*cltypes.SignedBeaconBlockHeader, uint64, common.Hash, error) {
	view := s.View()
	defer view.Close()
	sn, ok := view.BeaconBlocksSegment(slot)
	if !ok {
		return nil, 0, common.Hash{}, nil
	}
	return s.readHeader(sn, slot, tx)
}

func (s *CaplinSnapshots) readHeader(sn *snapshotsync.VisibleSegment, slot uint64, tx kv.Tx) (*cltypes.SignedBeaconBlockHeader, uint64, common.Hash, error) {
	defer func() {
		if rec := recover(); rec != nil {
			panic(fmt.Sprintf("ReadHeader(%d), %s, %s\n", slot, rec, dbg.Stack()))
		}
	}()

	buf, err := sn.Get(slot)
	if err != nil {
		return nil, 0, common.Hash{}, err
	}
	if len(buf) == 0 {
		return nil, 0, common.Hash{}, nil
	}
	// Decompress this thing
	reader, err := getZstdReader(bytes.NewReader(buf))
	if err != nil {
		return nil, 0, common.Hash{}, err
	}
	defer putZstdReader(reader)

	// Use pooled readers to avoid allocations.
	header, elBlockNumber, elBlockHash, err := snapshot_format.ReadBlockHeaderFromSnapshotWithExecutionData(reader, s.beaconCfg)
	if err != nil {
		return nil, 0, common.Hash{}, err
	}

	// [New in Gloas:EIP7732] The beacon block snapshot for GLOAS contains no ExecutionPayload,
	// so ReadBlockHeaderFromSnapshotWithExecutionData returns 0/zero for the execution indices.
	// For FULL blocks the indices were written to KV by WriteExecutionPayloadEnvelopeIndicies
	// when the envelope arrived; fall back to reading them here if a transaction is provided.
	if tx != nil && header != nil && elBlockNumber == 0 && elBlockHash == (common.Hash{}) {
		epoch := slot / s.beaconCfg.SlotsPerEpoch
		if s.beaconCfg.GetCurrentStateVersion(epoch) >= clparams.GloasVersion {
			blockRoot, err := header.Header.HashSSZ()
			if err != nil {
				return nil, 0, common.Hash{}, err
			}
			n, err := beacon_indicies.ReadExecutionBlockNumber(tx, blockRoot)
			if err != nil {
				return nil, 0, common.Hash{}, err
			}
			if n != nil {
				elBlockNumber = *n
			}
			elBlockHash, err = beacon_indicies.ReadExecutionBlockHash(tx, blockRoot)
			if err != nil {
				return nil, 0, common.Hash{}, err
			}
		}
	}

	return header, elBlockNumber, elBlockHash, nil
}

func (s *CaplinSnapshots) ReadBlobSidecars(slot uint64) ([]*cltypes.BlobSidecar, error) {
	sn, ok, closeSegment := s.ViewSingleFile(snaptype.BlobSidecars, slot)
	defer closeSegment()
	if !ok {
		return nil, nil
	}

	buf, err := sn.Get(slot)
	if err != nil {
		return nil, err
	}
	if len(buf) == 0 {
		return nil, nil
	}
	if len(buf)%sidecarSSZSize != 0 {
		return nil, errors.New("invalid sidecar list length")
	}
	sidecars := make([]*cltypes.BlobSidecar, len(buf)/sidecarSSZSize)
	for i := 0; i < len(buf); i += sidecarSSZSize {
		sidecars[i/sidecarSSZSize] = &cltypes.BlobSidecar{}
		if err := sidecars[i/sidecarSSZSize].DecodeSSZ(buf[i:i+sidecarSSZSize], int(clparams.DenebVersion)); err != nil {
			return nil, err
		}
	}
	return sidecars, nil
}

type BlobSegmentReader interface {
	ReadBlobSidecars(slot uint64) ([]*cltypes.BlobSidecar, error)
}

func ReadFrozenBlobSidecars(segments BlobSegmentReader, slot uint64, blockRoot common.Hash) (sidecars []*cltypes.BlobSidecar, decoded bool, err error) {
	if segments == nil {
		return nil, false, nil
	}
	sidecars, err = segments.ReadBlobSidecars(slot)
	if err != nil || len(sidecars) == 0 {
		return nil, false, err
	}
	root, err := sidecars[0].SignedBlockHeader.Header.HashSSZ()
	if err != nil || root != blockRoot {
		return nil, true, err
	}
	return sidecars, true, nil
}

// Do not swap in a To-1 accessor.
func (s *CaplinSnapshots) FrozenBlobs() uint64 {
	if s.beaconCfg.DenebForkEpoch == math.MaxUint64 {
		return 0
	}
	return s.VisibleSegmentsMaxTo(snaptype.BlobSidecars.Enum())
}

// RetireBlobsBelow retires blob sidecar segments holding no slot at or above floor and hands
// their files to onDelete so the seeder drops them. The newest segment always stays, so
// FrozenBlobs and the backfill boundary it sets do not move. It waits while superseded segments
// are still on disk: retiring the visible copy of a range would surface the hidden one and cut
// visibility at the next gap.
func (s *CaplinSnapshots) RetireBlobsBelow(floor uint64, onDelete func([]string) error) (bool, error) {
	if floor == 0 {
		return false, nil
	}
	var dirty int
	s.WalkDirtySegments(snaptype.BlobSidecars.Enum(), func(*snapshotsync.DirtySegment) bool {
		dirty++
		return true
	})
	view := s.View()
	visible := len(view.BlobSidecars())
	view.Close()
	if dirty != visible {
		s.logger.Debug("Skipping blob retirement while dirty and visible segment counts differ", "dirty", dirty, "visible", visible)
		return false, nil
	}
	return s.RetireFilesBelow(snaptype.BlobSidecars, min(floor+1, s.FrozenBlobs()), onDelete)
}
