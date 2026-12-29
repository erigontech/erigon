// Copyright 2022 The Erigon Authors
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

package state

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/c2h5oh/datasize"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/mmap"
	"github.com/erigontech/erigon/common/murmur3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/datastruct/existence"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/mvcc"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/recsplit/multiencseq"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/diagnostics/metrics"
)

type InvertedIndex struct {
	statecfg.InvIdxCfg
	dirs    datadir.Dirs
	salt    *atomic.Pointer[uint32]
	noFsync bool // fsync is enabled by default, but tests can manually disable

	lastInDB          atomic.Pointer[lastTxNumInView] // lastTxNumInDB of the latest read-only view
	readFrontier      atomic.Uint64                   // step-floored txNum the retention policy reads from; files below it are remnants
	stepSize          uint64                          // amount of transactions inside single aggregation step
	stepsInFrozenFile uint64                          // starting from this number of steps, the file is considered frozen

	// dirtyFiles - list of ALL files - including: un-indexed-yet, garbage, merged-into-bigger-one, ...
	// thread-safe, but maybe need 1 RWLock for all trees in Aggregator
	//
	// The visible view (derivative of dirtyFiles, without garbage: no `canDelete=true`,
	// no overlaps, no un-indexed files) is computed by Aggregator into an immutable
	// iiVisible snapshot and published atomically via Aggregator.visible. BeginFilesRo
	// opens readers against that snapshot in zero-copy way.
	dirtyFiles *DirtyFiles

	logger log.Logger

	checker *DependencyIntegrityChecker

	_testBuildAccessorHook func(rs *recsplit.RecSplit)
}

type iiVisible struct {
	files  visibleFiles
	name   string
	caches *sync.Pool
}

func NewInvertedIndex(cfg statecfg.InvIdxCfg, stepSize, stepsInFrozenFile uint64, dirs datadir.Dirs, logger log.Logger) (*InvertedIndex, error) {
	if dirs.SnapDomain == "" {
		panic("assert: empty `dirs`")
	}
	if cfg.FilenameBase == "" {
		panic("assert: empty `filenameBase`")
	}
	// if cfg.compressorCfg.MaxDictPatterns == 0 && cfg.compressorCfg.MaxPatternLen == 0 {
	cfg.CompressorCfg = seg.DefaultCfg
	if cfg.Accessors == 0 {
		cfg.Accessors = statecfg.AccessorHashMap
	}

	ii := InvertedIndex{
		InvIdxCfg:  cfg,
		dirs:       dirs,
		salt:       &atomic.Pointer[uint32]{},
		dirtyFiles: newDirtyFiles(),
		logger:     logger,

		stepSize:          stepSize,
		stepsInFrozenFile: stepsInFrozenFile,
	}
	if ii.stepSize == 0 {
		panic("assert: empty `stepSize`")
	}

	if ii.FileVersion.DataEF.IsZero() {
		panic(fmt.Errorf("assert: forgot to set version of %s", ii.Name))
	}
	if ii.FileVersion.AccessorEFI.IsZero() {
		panic(fmt.Errorf("assert: forgot to set version of %s", ii.Name))
	}

	return &ii, nil
}

func (ii *InvertedIndex) setStepSize(stepSize, stepsInFrozenFile uint64) {
	ii.stepSize = stepSize
	ii.stepsInFrozenFile = stepsInFrozenFile
}

func (ii *InvertedIndex) efAccessorNewFilePath(fromStep, toStep kv.Step) string {
	if fromStep == toStep {
		panic(fmt.Sprintf("assert: fromStep(%d) == toStep(%d)", fromStep, toStep))
	}
	return filepath.Join(ii.dirs.SnapAccessors, fmt.Sprintf("%s-%s.%d-%d.efi", ii.FileVersion.AccessorEFI.String(), ii.FilenameBase, fromStep, toStep))
}

func (ii *InvertedIndex) efNewFilePath(fromStep, toStep kv.Step) string {
	if fromStep == toStep {
		panic(fmt.Sprintf("assert: fromStep(%d) == toStep(%d)", fromStep, toStep))
	}
	return filepath.Join(ii.dirs.SnapIdx, fmt.Sprintf("%s-%s.%d-%d.ef", ii.FileVersion.DataEF.String(), ii.FilenameBase, fromStep, toStep))
}

// efNewFilePathV4 / efAccessorNewFilePathV4 mirror kvNewFilePathV4 on Domain —
// v4.0-{filenameBase}.{fromTxN}-{toTxN}.ef / .efi. Paired with
// History.vNewFilePathV4 for the mode-C boundary emission.
func (ii *InvertedIndex) efNewFilePathV4(fromTxN, toTxN uint64) string {
	return filepath.Join(ii.dirs.SnapIdx, fmt.Sprintf("%s-%s.%d-%d.ef", version.V4_0.String(), ii.FilenameBase, fromTxN, toTxN))
}

func (ii *InvertedIndex) efAccessorNewFilePathV4(fromTxN, toTxN uint64) string {
	return filepath.Join(ii.dirs.SnapAccessors, fmt.Sprintf("%s-%s.%d-%d.efi", version.V4_0.String(), ii.FilenameBase, fromTxN, toTxN))
}

// v4FilesForStep + retireSubsumedV4ItemsInRange thin wrappers over the
// shared DirtyFiles helpers. See db/state/dirty_files.go.
func (ii *InvertedIndex) v4FilesForStep(step kv.Step) []string {
	return ii.dirtyFiles.V4FilesForStep(ii.stepSize, step)
}

func (ii *InvertedIndex) retireSubsumedV4ItemsInRange(rangeStart, rangeEnd uint64) []*FilesItem {
	return RetireSubsumedV4ItemsInRange(ii.dirtyFiles, ii.stepSize, ii.FilenameBase, ii.logger, rangeStart, rangeEnd)
}

func (ii *InvertedIndex) efAccessorFilePathMask(fromStep, toStep kv.Step) string {
	if fromStep == toStep {
		panic(fmt.Sprintf("assert: fromStep(%d) == toStep(%d)", fromStep, toStep))
	}
	return filepath.Join(ii.dirs.SnapAccessors, fmt.Sprintf("*-%s.%d-%d.efi", ii.FilenameBase, fromStep, toStep))
}

//nolint:unused // superseded by the per-item variant this branch uses; kept to match upstream
func (ii *InvertedIndex) efFileNameMask(fromStep, toStep kv.Step) string {
	return fmt.Sprintf("*-%s.%d-%d.ef", ii.FilenameBase, fromStep, toStep)
}

//nolint:unused // superseded by the per-item variant this branch uses; kept to match upstream
func (ii *InvertedIndex) efAccessorFileNameMask(fromStep, toStep kv.Step) string {
	return fmt.Sprintf("*-%s.%d-%d.efi", ii.FilenameBase, fromStep, toStep)
}

// efFileNameMaskForItem / efAccessorFileNameMaskForItem — thin wrappers
// over the shared FileNameMaskForItem helper. openDirtyFiles calls
// these so a mode-C paired v4 .ef/.efi item lands its decompressor via
// the correct raw-txN mask.
func (ii *InvertedIndex) efFileNameMaskForItem(item *FilesItem) string {
	return FileNameMaskForItem(item, ii.stepSize, ii.FilenameBase, "ef")
}

func (ii *InvertedIndex) efAccessorFileNameMaskForItem(item *FilesItem) string {
	return FileNameMaskForItem(item, ii.stepSize, ii.FilenameBase, "efi")
}

// efAccessorPathForItem returns the .efi destination path for a specific
// FilesItem — v4 form for raw-txN items, legacy step form otherwise.
// buildEfAccessor / History.buildFiles call this so a v4-tail item's
// accessor lands at a name openDirtyFiles' efAccessorFileNameMaskForItem
// can find on restart.
func (ii *InvertedIndex) efAccessorPathForItem(item *FilesItem) string {
	if item.IsRawTxN(ii.stepSize) {
		return ii.efAccessorNewFilePathV4(item.startTxNum, item.endTxNum)
	}
	fromStep, toStep := item.StepRange(ii.stepSize)
	return ii.efAccessorNewFilePath(fromStep, toStep)
}

var invIdxExistenceForceInMem = dbg.EnvBool("INV_IDX_EXISTENCE_MEM", false)

func (ii *InvertedIndex) openHashMapAccessor(fPath string) (*recsplit.Index, error) {
	accessor, err := recsplit.OpenIndex(fPath)
	if err != nil {
		return nil, err
	}
	if invIdxExistenceForceInMem {
		accessor.ForceExistenceFilterInRAM()
	}
	return accessor, nil
}

func filesFromDir(dir string) ([]string, error) {
	allFiles, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("filesFromDir: %w, %s", err, dir)
	}
	filtered := make([]string, 0, len(allFiles))
	for _, f := range allFiles {
		if f.IsDir() || (!f.Type().IsRegular() && f.Type()&os.ModeSymlink == 0) {
			continue
		}
		if strings.HasPrefix(f.Name(), ".") { // hidden files
			continue
		}
		if snaptype.IsTorrentPartial(filepath.Ext(f.Name())) {
			continue
		}
		filtered = append(filtered, f.Name())
	}
	return filtered, nil
}

func (ii *InvertedIndex) openList(ctx context.Context, fNames, accessorFiles []string) (retiredFiles, error) {
	retired := ii.retireFilesNotInList(fNames)
	ii.scanDirtyFiles(fNames)
	if err := ii.openDirtyFiles(ctx, fNames, accessorFiles); err != nil {
		return retired, fmt.Errorf("InvertedIndex(%s).openDirtyFiles: %w", ii.FilenameBase, err)
	}
	return retired, nil
}

func (ii *InvertedIndex) openFolder(ctx context.Context, r *ScanDirsResult) (retiredFiles, error) {
	if !ii.Enabled {
		return nil, nil
	}
	return ii.openList(ctx, r.iiFiles, r.accessorFiles)
}

func (ii *InvertedIndex) scanDirtyFiles(fileNames []string) {
	if ii.FilenameBase == "" {
		panic("assert: empty `filenameBase`")
	}
	if ii.stepSize == 0 {
		panic("assert: empty `stepSize`")
	}
	for _, dirtyFile := range filterDirtyFiles(fileNames, ii.stepSize, ii.FilenameBase, "ef", ii.logger) {
		if _, has := ii.dirtyFiles.Get(dirtyFile); !has {
			ii.dirtyFiles.Set(dirtyFile)
		}
	}
}

func (ii *InvertedIndex) SetChecker(checker *DependencyIntegrityChecker) {
	ii.checker = checker
}

// calcVisibleFiles is pure — it does not mutate ii. Used by the Aggregator to
// assemble a cross-entity snapshot published atomically as aggregatorVisible.
func (ii *InvertedIndex) calcVisibleFiles(toTxNum uint64) *iiVisible {
	return newIIVisible(ii.FilenameBase, calcVisibleFiles(ii.dirtyFiles, ii.Accessors, ii.dependentsPresent(), false, toTxNum))
}

// stepFloor rounds a txNum down to a file step, which is the boundary retirement selects
// by and therefore the only boundary a frontier may name.
func (ii *InvertedIndex) stepFloor(txNum uint64) uint64 {
	return txNum / ii.stepSize * ii.stepSize
}

// setReadFrontier caches where this entity reads from. Which frontier that is belongs to
// Aggregator.SetReadFrontier, which holds the record it is read from — monotonicity is a
// property of that record and is not restated here. Reports whether it moved.
func (ii *InvertedIndex) setReadFrontier(txNum uint64) bool {
	aligned := ii.stepFloor(txNum)
	return ii.readFrontier.Swap(aligned) != aligned
}

// admittedAbove is the part of a list the node reads from. A file entirely below the read
// frontier is a remnant the retire pass has yet to collect, so a gap between two of them
// is not a gap in anything this list answers.
func admittedAbove(files visibleFiles, frontier uint64) visibleFiles {
	for i, f := range files {
		if f.endTxNum > frontier {
			return files[i:]
		}
	}
	return nil
}

// dependentsPresent is Domain.dependentsPresent for an index.
func (ii *InvertedIndex) dependentsPresent() func(startTxNum, endTxNum uint64) bool {
	c := ii.checker
	if c == nil {
		return nil
	}
	ue := FromII(ii.Name)
	return func(startTxNum, endTxNum uint64) bool {
		return c.CheckDependentPresent(ue, All, startTxNum, endTxNum)
	}
}

func (ii *InvertedIndex) MissedMapAccessors() (l []*FilesItem) {
	return ii.missedMapAccessors(ii.dirtyFiles.Items(), readDirNames(ii.dirs.SnapAccessors))
}

func (ii *InvertedIndex) missedMapAccessors(source []*FilesItem, dl dirListing) (l []*FilesItem) {
	if !ii.Accessors.Has(statecfg.AccessorHashMap) {
		return nil
	}
	return fileItemsWithMissedAccessors(source, func(item *FilesItem) []string {
		// Same rationale as History.missedMapAccessors: v4-tail items
		// live at raw-txN accessor names; a step-form mask would match
		// a foreign step-form .efi and falsely mark the accessor present.
		fPath, _, _, err := version.MatchVersionedFile(ii.efAccessorFileNameMaskForItem(item), dl.names, dl.dir)
		if err != nil {
			panic(err)
		}
		return []string{fPath}
	})
}

func (ii *InvertedIndex) buildEfAccessor(ctx context.Context, item *FilesItem, ps *background.ProgressSet, publish accessorPublisher) (err error) {
	if item.decompressor == nil {
		fromStep, toStep := item.StepRange(ii.stepSize)
		return fmt.Errorf("buildEfAccessor: passed item with nil decompressor %s %d-%d", ii.FilenameBase, fromStep, toStep)
	}
	// v4-aware: v4-tail items rebuild their .efi at raw-txN paths.
	idxPath := ii.efAccessorPathForItem(item)
	if err := ii.buildMapAccessorAt(ctx, stagedPath(idxPath), item.decompressor, ps); err != nil {
		discardStagedAccessors(idxPath)
		return err
	}
	return publish(ii.dirtyFiles, item, idxPath)
}

func (ii *InvertedIndex) dataReader(f *seg.Decompressor) *seg.Reader {
	if !strings.Contains(f.FileName(), ".ef") {
		panic("assert: miss-use " + f.FileName())
	}
	return seg.NewReader(f.MakeGetter(), ii.Compression)
}

func (ii *InvertedIndex) dataWriter(f *seg.Compressor, forceNoCompress bool) *seg.Writer {
	if !strings.Contains(f.FileName(), ".ef") {
		panic("assert: miss-use " + f.FileName())
	}
	if forceNoCompress {
		return seg.NewWriter(f, seg.CompressNone)
	}
	return seg.NewWriter(f, ii.Compression)
}

func (iit *InvertedIndexRoTx) dataReader(f *seg.Decompressor) *seg.Reader {
	return iit.ii.dataReader(f)
}

func (iit *InvertedIndexRoTx) dataWriter(f *seg.Compressor, forceNoCompress bool) *seg.Writer {
	return iit.ii.dataWriter(f, forceNoCompress)
}

// BuildMissedAccessors - produce .efi/.vi/.kvi from .ef/.v/.kv
func (ii *InvertedIndex) BuildMissedAccessors(ctx context.Context, g *errgroup.Group, ps *background.ProgressSet, iiFiles *MissedAccessorIIFiles, publish accessorPublisher) {
	for _, item := range iiFiles.missedMapAccessors() {
		g.Go(func() error {
			return ii.buildEfAccessor(ctx, item, ps, publish)
		})
	}
}

func (ii *InvertedIndex) closeWhatNotInList(fNames []string) {
	closeWhatNotInList(ii.dirtyFiles, fNames)
}

func (ii *InvertedIndex) retireFilesNotInList(fNames []string) retiredFiles {
	return retireFilesNotInList(mvcc.RetireReasonWasDeletedFromDisk, ii.dirtyFiles, fNames, ii.FilenameBase, ii.logger)
}

func (ii *InvertedIndex) Tables() []string { return []string{ii.KeysTable, ii.ValuesTable} }

func (ii *InvertedIndex) Close() {
	if ii == nil {
		return
	}
	ii.closeWhatNotInList([]string{})
}

// DisableFsync - just for tests
func (ii *InvertedIndex) DisableFsync() { ii.noFsync = true }

func (iit *InvertedIndexRoTx) Files() (res VisibleFiles) {
	for _, item := range iit.files {
		if item.src.decompressor != nil {
			res = append(res, item)
		}
	}
	return res
}

func (iit *InvertedIndexRoTx) NewWriter(db kv.RoDB) *InvertedIndexBufferedWriter {
	return iit.newWriter(db, iit.ii.dirs.Tmp, !iit.ii.Enabled)
}

type InvertedIndexBufferedWriter struct {
	index, indexKeys  *etl.Collector
	prefetcher        *invertedIndexPrefetcher
	prefetchBatchSize uint64

	discard      bool
	filenameBase string
	tmpdir       string
	logger       log.Logger

	indexTable, indexKeysTable string

	stepSize   uint64
	txNumBytes [8]byte
	name       kv.InvertedIdx

	group    *iiGroup
	groupRAM datasize.ByteSize
}

// loadFunc - is analog of etl.Identity, but it signaling to etl - use .Put instead of .AppendDup - to allow duplicates
// maybe in future we will improve etl, to sort dupSort values in the way that allow use .AppendDup
func loadFunc(k, v []byte, table etl.CurrentTableReader, next etl.LoadNextFunc) error {
	return next(k, k, v)
}

// Add - !NotThreadSafe. Must use WalRLock/BatchHistoryWriteEnd
func (w *InvertedIndexBufferedWriter) Add(key []byte, txNum uint64) error {
	if w.discard {
		return nil
	}
	if w.index != nil {
		binary.BigEndian.PutUint64(w.txNumBytes[:], txNum)
		if err := w.keysCollector().Collect(w.txNumBytes[:], key); err != nil {
			return err
		}
		return w.index.Collect(key, w.txNumBytes[:])
	}
	if len(key) > etl.MaxKeyLen { // the etl path rejects it at Add too
		return fmt.Errorf("%s: key of %d bytes exceeds %d", w.filenameBase+".ii.vals", len(key), etl.MaxKeyLen)
	}
	if w.group == nil {
		w.group = &iiGroup{ids: map[string]int32{}}
	}
	if w.group.add(key, txNum) <= w.groupRAM.Bytes() {
		return nil
	}
	return w.spillGroup()
}

func (w *InvertedIndexBufferedWriter) Flush(ctx context.Context, tx kv.RwTx) error {
	if w.discard {
		return nil
	}
	if w.group != nil {
		if err := w.flushGroup(ctx, tx); err != nil {
			return err
		}
	}
	if w.index != nil {
		if err := w.flushIndex(ctx, tx); err != nil {
			return err
		}
	}
	if w.indexKeys != nil {
		if err := w.indexKeys.Load(tx, w.indexKeysTable, loadFunc, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
			return err
		}
	}
	w.close()
	return nil
}

func (w *InvertedIndexBufferedWriter) flushIndex(ctx context.Context, tx kv.RwTx) error {
	c, err := tx.RwCursorDupSort(w.indexTable)
	if err != nil {
		return err
	}
	defer c.Close()
	chunks := &iiChunkWriter{c: c}
	if err := w.loadIndex(ctx, chunks); err != nil {
		return err
	}
	return chunks.flush()
}

func (w *InvertedIndexBufferedWriter) loadIndex(ctx context.Context, chunks *iiChunkWriter) error {
	add := func(k, v []byte, _ etl.CurrentTableReader, _ etl.LoadNextFunc) error { return chunks.add(k, v) }
	if w.prefetcher == nil {
		return w.index.Load(nil, "", add, etl.TransformArgs{Quit: ctx.Done()})
	}
	if err := w.prefetcher.open(ctx); err != nil {
		w.logger.Warn("inverted index flush prefetch failed", "table", w.indexTable, "err", err)
		return w.index.Load(nil, "", add, etl.TransformArgs{Quit: ctx.Done()})
	}
	defer w.prefetcher.close()
	pairs := make([][2][]byte, 0, w.prefetchBatchSize)
	flush := func() error {
		if err := w.prefetcher.prefetch(ctx, pairs); err != nil {
			w.logger.Warn("inverted index flush prefetch failed", "table", w.indexTable, "err", err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		for _, pair := range pairs {
			if err := chunks.add(pair[0], pair[1]); err != nil {
				return err
			}
		}
		pairs = pairs[:0]
		return nil
	}
	if err := w.index.Load(nil, "", func(k, v []byte, _ etl.CurrentTableReader, _ etl.LoadNextFunc) error {
		pairs = append(pairs, [2][]byte{k, v})
		if uint64(len(pairs)) >= w.prefetchBatchSize {
			return flush()
		}
		return nil
	}, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
		return err
	}
	return flush()
}

func (w *InvertedIndexBufferedWriter) keysCollector() *etl.Collector {
	if w.indexKeys == nil {
		w.indexKeys = newWriterCollector(w.filenameBase+".ii.keys", w.tmpdir, w.logger)
	}
	return w.indexKeys
}

// newWriterCollector is called on the first write: most mem batches never write.
func newWriterCollector(logPrefix, tmpdir string, logger log.Logger) *etl.Collector {
	// etl collector doesn't fsync: means if have enough ram, all files produced by all collectors will be in ram
	return etl.NewCollectorWithAllocator(logPrefix, tmpdir, etl.SmallSortableBuffers, logger).
		LogLvl(log.LvlTrace).SortAndFlushInBackground(true)
}

func (w *InvertedIndexBufferedWriter) close() {
	if w == nil {
		return
	}
	if w.index != nil {
		w.index.Close()
	}
	if w.indexKeys != nil {
		w.indexKeys.Close()
	}
	w.index, w.indexKeys, w.group = nil, nil, nil
}

func (w *InvertedIndexBufferedWriter) detach() *InvertedIndexBufferedWriter {
	detached := *w
	w.index, w.indexKeys, w.group = nil, nil, nil
	return &detached
}

func (iit *InvertedIndexRoTx) newWriter(db kv.RoDB, tmpdir string, discard bool) *InvertedIndexBufferedWriter {
	if iit.ii.stepSize != iit.stepSize {
		panic(fmt.Sprintf("assert: %d %d", iit.ii.stepSize, iit.stepSize))
	}
	var prefetcher *invertedIndexPrefetcher
	if !discard && db != nil && dbg.EnvBool("INV_IDX_PREFETCH", true) {
		workers := dbg.EnvUint("INV_IDX_PREFETCH_WORKERS", uint64(runtime.GOMAXPROCS(0)))
		prefetcher = newInvertedIndexPrefetcher(db, iit.ii.ValuesTable, workers)
	}
	w := &InvertedIndexBufferedWriter{
		prefetcher:        prefetcher,
		prefetchBatchSize: dbg.EnvUint("INV_IDX_PREFETCH_BATCH_SIZE", 65536),
		name:              iit.name,
		discard:           discard,
		filenameBase:      iit.ii.FilenameBase,
		tmpdir:            tmpdir,
		logger:            iit.ii.logger,
		stepSize:          iit.stepSize,
		indexKeysTable:    iit.ii.KeysTable,
		indexTable:        iit.ii.ValuesTable,
		groupRAM:          iiGroupRAM,
	}
	return w
}

// initFilesRo fills a zero iit field by field: assigning a whole literal would zero it again and
// copy it with bulk write barriers, on every read tx.
func (ii *InvertedIndex) initFilesRo(iit *InvertedIndexRoTx, iv *iiVisible) {
	iit.ii = ii
	iit.visible = iv
	iit.files = iv.files
	iit.stepSize = ii.stepSize
	iit.stepsInFrozenFile = ii.stepsInFrozenFile
	iit.name = ii.Name
	iit.salt = ii.salt.Load()
}

func (iit *InvertedIndexRoTx) Close() {
	if iit.files == nil { // invariant: it's safe to call Close multiple times
		return
	}
	iit.files = nil

	iit.visible.returnSeekInFilesCache(iit.seekInFilesCache)
}

type MergeRange struct {
	name      string // entity name
	needMerge bool
	from      uint64
	to        uint64
}

func NewMergeRange(name string, needMerge bool, from uint64, to uint64) *MergeRange {
	return &MergeRange{name: name, needMerge: needMerge, from: from, to: to}
}

func (mr *MergeRange) FromTo() (uint64, uint64) {
	return mr.from, mr.to
}

func (mr *MergeRange) String(prefix string, stepSize uint64) string {
	if prefix != "" {
		prefix += "="
	}
	return fmt.Sprintf("%s%s%d-%d", prefix, mr.name, mr.from/stepSize, mr.to/stepSize)
}

func (mr *MergeRange) Equal(other *MergeRange) bool {
	return mr.from == other.from && mr.to == other.to
}

type InvertedIndexRoTx struct {
	ii        *InvertedIndex
	name      kv.InvertedIdx
	files     visibleFiles
	visible   *iiVisible
	getters   []*seg.Reader
	warmSkips uint8

	seekInFilesCache *IISeekInFilesCache

	salt              *uint32
	stepSize          uint64
	stepsInFrozenFile uint64
}

// hashKey - change of salt will require re-gen of indices
func (iit *InvertedIndexRoTx) hashKey(k []byte) (uint64, uint64) {
	return murmur3.Sum128WithSeed(k, *iit.salt)
}

func (iit *InvertedIndexRoTx) statelessGetter(i int) *seg.Reader {
	if iit.getters == nil {
		iit.getters = make([]*seg.Reader, len(iit.files))
	}
	r := iit.getters[i]
	if r == nil {
		g := iit.files[i].src.decompressor.MakeGetter()
		r = seg.NewReader(g, iit.ii.Compression)
		iit.getters[i] = r
	}
	return r
}

// iiSeekResult locates a key's next txNum at or above the requested one, plus
// where that value sits: the key's ordinal in the .ef file and the rank of the
// txNum in that key's list. The .vi accessor is addressed by the pair,
// and only the .vi built from fileIdx's .ef can resolve it.
type iiSeekResult struct {
	txNum      uint64
	keyOrdinal uint64
	rank       uint64
	fileIdx    int
}

func (iit *InvertedIndexRoTx) prefetchHistoryFilters(first int, hash uint64, start time.Time) int {
	if !start.IsZero() {
		if elapsed := time.Since(start); elapsed < iiPrefetchAfter {
			if elapsed < time.Microsecond {
				iit.warmSkips = 7
			}
			return len(iit.files)
		}
	}
	end := min(first+8, len(iit.files))
	for i := first; i < end; i++ {
		for _, page := range iit.files[i].src.index.FingerprintPages(hash) {
			if page == nil {
				continue
			}
			if err := mmap.MadviseWillNeed(page); err != nil {
				return len(iit.files)
			}
		}
	}
	return end
}

func (iit *InvertedIndexRoTx) lookupInFiles(first, end int, hi, lo uint64) (int, uint64, uint64) {
	files := iit.files[:end]
	for i := first; i < len(files); i++ {
		offset, keyOrdinal, ok := files[i].reader.TwoLayerLookupByHashWithOrdinal(hi, lo)
		if ok {
			return i, offset, keyOrdinal
		}
	}
	return end, 0, 0
}

func (iit *InvertedIndexRoTx) seekInFiles(key []byte, txNum uint64) (found bool, res iiSeekResult, err error) {
	if len(iit.files) == 0 {
		return false, res, nil
	}

	if txNum < iit.files[0].startTxNum {
		return false, res, fmt.Errorf("seekInFiles(invIndex=%s,txNum=%d) but data before txNum=%d not available", iit.name.String(), txNum, iit.files[0].startTxNum)
	}
	if iit.files[len(iit.files)-1].endTxNum <= txNum {
		return false, res, nil
	}

	hi, lo := iit.hashKey(key)
	if iit.seekInFilesCache == nil {
		iit.seekInFilesCache = iit.visible.newSeekInFilesCache()
	}

	if iit.seekInFilesCache != nil {
		iit.seekInFilesCache.total++
		fromCache, ok := iit.seekInFilesCache.get(key, hi)
		// A miss is stored as found=0, and a hit is only stored when found>txNum,
		// so found=0 is unambiguous. It has to be tested first: txNum=0 also
		// satisfies txNum<=found and would turn the miss into a hit.
		if ok && fromCache.requested <= txNum {
			if fromCache.found == 0 {
				iit.seekInFilesCache.hit++
				return false, res, nil
			}
			if txNum <= fromCache.found {
				iit.seekInFilesCache.hit++
				return true, iiSeekResult{txNum: fromCache.found, keyOrdinal: fromCache.keyOrdinal, rank: fromCache.rank, fileIdx: fromCache.fileIdx}, nil
			}
		}
	}

	first := 0
	for iit.files[first].endTxNum <= txNum {
		first++
	}
	next := len(iit.files)
	var start time.Time
	if first+1 < next {
		if iit.warmSkips > 0 {
			iit.warmSkips--
		} else {
			next = first + 1
			start = time.Now()
		}
	}
	for first < len(iit.files) {
		if first == next {
			next = iit.prefetchHistoryFilters(first, hi, start)
			start = time.Time{}
		}
		i, offset, keyOrdinal := iit.lookupInFiles(first, next, hi, lo)
		if i == next {
			first = next
			continue
		}
		first = i + 1

		g := iit.statelessGetter(i)
		g.Reset(offset)
		if g.MatchCmp(key) != 0 { // MPH false-positives protection
			continue
		}
		encodedSeq, _ := g.Next(nil)

		var seq multiencseq.SequenceReader
		seq.Reset(iit.files[i].startTxNum, encodedSeq)
		equalOrHigherTxNum, rank, found := seq.Seek(txNum)
		if !found {
			continue
		}

		if equalOrHigherTxNum < iit.files[i].startTxNum || equalOrHigherTxNum >= iit.files[i].endTxNum {
			return false, iiSeekResult{txNum: equalOrHigherTxNum}, fmt.Errorf("inverted_index(%s) at (%x, %d) returned value %d, but it out-of-bounds %d-%d. it may signal that .ef file is broke - can detect by `erigon snapshots integrity --check=InvertedIndex`, or re-download files", g.FileName(), key, txNum, iit.files[i].startTxNum, iit.files[i].endTxNum, equalOrHigherTxNum)
		}
		if iit.seekInFilesCache != nil && equalOrHigherTxNum-txNum > 0 { // > 0 to improve cache hit-rate
			iit.seekInFilesCache.add(key, hi, iiSeekInFilesCacheItem{requested: txNum, found: equalOrHigherTxNum, keyOrdinal: keyOrdinal, rank: rank, fileIdx: i})
		}
		return true, iiSeekResult{txNum: equalOrHigherTxNum, keyOrdinal: keyOrdinal, rank: rank, fileIdx: i}, nil
	}

	if iit.seekInFilesCache != nil {
		iit.seekInFilesCache.add(key, hi, iiSeekInFilesCacheItem{requested: txNum, found: 0})
	}
	return false, res, nil
}

// IdxRange - return range of txNums for given `key`
// is to be used in public API, therefore it relies on read-only transaction
// so that iteration can be done even when the inverted index is being updated.
// [startTxNum; endNumTx)

// todo IdxRange operates over ii.valuesTable . Passing `nil` as a key will not return all keys
func (iit *InvertedIndexRoTx) IdxRange(key []byte, startTxNum, endTxNum int, asc order.By, limit int, roTx kv.Tx) (stream.U64, error) {
	frozenIt, err := iit.iterateRangeOnFiles(key, startTxNum, endTxNum, asc, limit)
	if err != nil {
		return nil, err
	}
	recentIt, err := iit.recentIterateRange(key, startTxNum, endTxNum, asc, limit, roTx)
	if err != nil {
		return nil, err
	}
	return stream.Union(frozenIt, recentIt, asc, limit), nil
}

func (iit *InvertedIndexRoTx) recentIterateRange(key []byte, startTxNum, endTxNum int, asc order.By, limit int, roTx kv.Tx) (stream.U64, error) {
	// optimization: return empty pre-allocated iterator if range is frozen
	if asc {
		isFrozenRange := len(iit.files) > 0 && endTxNum >= 0 && iit.files.EndTxNum() >= uint64(endTxNum)
		if isFrozenRange {
			return stream.EmptyU64, nil
		}
	} else {
		isFrozenRange := len(iit.files) > 0 && startTxNum >= 0 && iit.files.EndTxNum() > uint64(startTxNum)
		if isFrozenRange {
			return stream.EmptyU64, nil
		}
	}

	// Adjust DB query bounds to exclude the range already covered by files.
	// Range semantics: asc=[from,to), desc=(to,from].
	// Files cover up to filesEndTxNum; below the first file this assumes the files were retired and the DB was pruned.
	// Asc:  DB should cover [filesEndTxNum, endTxNum) — adjust inclusive lower bound.
	// Desc: DB should cover (filesEndTxNum-1, startTxNum] — adjust exclusive lower bound.
	//       filesEndTxNum-1 because `to` is exclusive, so value > (filesEndTxNum-1) ≡ value >= filesEndTxNum.
	dbStartTxNum := startTxNum
	dbEndTxNum := endTxNum
	if len(iit.files) > 0 {
		filesEndTxNum := int(iit.files.EndTxNum())
		if asc {
			dbStartTxNum = max(dbStartTxNum, filesEndTxNum)
		} else {
			dbEndTxNum = max(dbEndTxNum, filesEndTxNum-1)
		}
	}
	return newIIChunkStream(roTx, iit.ii.ValuesTable, key, dbStartTxNum, dbEndTxNum, asc, limit)
}

// IdxRange is to be used in public API, therefore it relies on read-only transaction
// so that iteration can be done even when the inverted index is being updated.
// [startTxNum; endNumTx)
func (iit *InvertedIndexRoTx) iterateRangeOnFiles(key []byte, startTxNum, endTxNum int, asc order.By, limit int) (*InvertedIdxStreamFiles, error) {
	if asc && (startTxNum >= 0 && endTxNum >= 0) && startTxNum > endTxNum {
		return nil, fmt.Errorf("startTxNum=%d expected to be lower than endTxNum=%d", startTxNum, endTxNum)
	}
	if !asc && (startTxNum >= 0 && endTxNum >= 0) && startTxNum < endTxNum {
		return nil, fmt.Errorf("startTxNum=%d expected to be bigger than endTxNum=%d", startTxNum, endTxNum)
	}

	it := &InvertedIdxStreamFiles{
		key:         key,
		startTxNum:  startTxNum,
		endTxNum:    endTxNum,
		indexTable:  iit.ii.ValuesTable,
		orderAscend: asc,
		limit:       limit,
		accessors:   iit.ii.Accessors,
		ii:          iit,
	}
	if asc {
		for _, f := range slices.Backward(iit.files) {
			// [from,to) && from < to
			if endTxNum >= 0 && int(f.startTxNum) >= endTxNum {
				continue
			}
			if startTxNum >= 0 && f.endTxNum <= uint64(startTxNum) {
				break
			}
			if f.src.index.KeyCount() == 0 {
				continue
			}
			it.stack = append(it.stack, f)
			it.stack[len(it.stack)-1].getter = it.stack[len(it.stack)-1].src.decompressor.MakeGetter()
			it.hasNext = true
		}
	} else {
		for i := 0; i < len(iit.files); i++ {
			// [from,to) && from > to
			if endTxNum >= 0 && int(iit.files[i].endTxNum) <= endTxNum {
				continue
			}
			if startTxNum >= 0 && iit.files[i].startTxNum > uint64(startTxNum) {
				break
			}
			if iit.files[i].src.index == nil { // assert
				err := fmt.Errorf("why file has not index: %s", iit.files[i].src.decompressor.FileName())
				panic(err)
			}
			if iit.files[i].src.index.KeyCount() == 0 {
				continue
			}
			it.stack = append(it.stack, iit.files[i])
			it.stack[len(it.stack)-1].getter = it.stack[len(it.stack)-1].src.decompressor.MakeGetter()
			it.hasNext = true
		}
	}
	it.advance()
	return it, nil
}

func (iit *InvertedIndexRoTx) CanHashPrune(tx kv.Tx) bool {
	min, _ := iit.ii.minTxNumInDB(tx)
	if min == 0 || min < iit.files.EndTxNum() {
		return true
	}
	return false
}

func (iit *InvertedIndexRoTx) checkFilesDBGap(tx kv.Tx) error {
	prg, err := GetPruneValProgress(tx, []byte(iit.ii.ValuesTable))
	if err != nil {
		return err
	}
	// On-disk coverage, not the visible set — see DomainRoTx.checkFilesDBGap.
	if filesEnd := iit.ii.dirtyFilesEndTxNumMinimax(); prg.TxTo > filesEnd {
		return fmt.Errorf("%w for index %s: files end at txNum %d but the DB was pruned up to %d — [%d, %d) is in neither. Maybe you removed snapshot files (e.g. `snapshots rm-state --latest`) but forgot to run `integration stage_exec --reset`?",
			ErrFilesDBGap, iit.ii.FilenameBase, filesEnd, prg.TxTo, filesEnd, prg.TxTo)
	}
	return nil
}

func (iit *InvertedIndexRoTx) CanPrune(tx kv.Tx, untilTx uint64) bool {
	stat, err := GetPruneValProgress(tx, []byte(iit.ii.ValuesTable))
	if err != nil {
		iit.ii.logger.Warn("CanPrune GetPruneValProgress error", "err", err)
		min, _ := iit.ii.minTxNumInDB(tx)
		return min < iit.files.EndTxNum()
	}
	min, _ := iit.ii.minTxNumInDB(tx)

	pruneInProgress := (stat.KeyProgress != prune.Done || stat.ValueProgress != prune.Done) && untilTx == stat.TxTo

	//println("in ii", iit.ii.FilenameBase, stat.KeyProgress.String(), stat.ValueProgress.String(), stat.TxTo, untilTx, min)
	return min == 0 || min < iit.files.EndTxNum() || pruneInProgress || untilTx > stat.TxTo
}

type InvertedIndexPruneStat struct {
	MinTxNum         uint64
	MaxTxNum         uint64
	PruneCountTx     uint64
	PruneCountValues uint64
	DupsDeleted      uint64
	Progress         prune.Progress
}

func (is *InvertedIndexPruneStat) PrunedNothing() bool {
	return is.PruneCountTx == 0 && is.PruneCountValues == 0 && is.Progress == prune.Done
}

func (is *InvertedIndexPruneStat) String() string {
	if is.PrunedNothing() {
		return ""
	}
	vstr := ""
	if is.PruneCountValues > 0 {
		vstr = fmt.Sprintf("values: %s, dups: %s,", common.PrettyCounter(is.PruneCountValues),
			common.PrettyCounter(is.DupsDeleted))
	}
	return fmt.Sprintf("%s keys: %d from %s-%s",
		vstr, is.PruneCountTx, common.PrettyCounter(is.MinTxNum), common.PrettyCounter(is.MaxTxNum))
}

func (is *InvertedIndexPruneStat) Accumulate(other *InvertedIndexPruneStat) {
	if other == nil {
		return
	}
	is.MinTxNum = min(is.MinTxNum, other.MinTxNum)
	is.MaxTxNum = max(is.MaxTxNum, other.MaxTxNum)
	is.PruneCountTx += other.PruneCountTx
	is.PruneCountValues += other.PruneCountValues
	is.DupsDeleted += other.DupsDeleted
}

func (iit *InvertedIndexRoTx) unwind(ctx context.Context, rwTx kv.RwTx, txFrom, txTo, limit uint64, logEvery *time.Ticker, _ bool) error {
	_, err := iit.hashSeekingPrune(ctx, rwTx, txFrom, txTo, limit, logEvery, nil, nil, prune.DefaultStorageMode)
	if err != nil {
		return err
	}
	return nil
}

// [txFrom; txTo)
// forced - prune even if CanPrune returns false, so its true only when we do Unwind.
func (iit *InvertedIndexRoTx) TableScanningPrune(ctx context.Context, tx kv.RwTx, txFrom, txTo, limit uint64, logEvery *time.Ticker, forced bool, valDelCursor kv.PseudoDupSortRwCursor, valTable *string, pruneSizeMetric metrics.Counter, mode prune.StorageMode) (stat *InvertedIndexPruneStat, err error) {
	if !forced {
		txTo = min(txTo, iit.files.EndTxNum())
		if !iit.CanPrune(tx, txTo) && valTable == nil /* it's not a history prune */ {
			return &InvertedIndexPruneStat{MinTxNum: math.MaxUint64, Progress: prune.Done}, nil
		}
	}
	if txTo == MaxUint64 {
		return iit.hashSeekingPrune(ctx, tx, txFrom, txTo, limit, logEvery, valDelCursor, pruneSizeMetric, mode)
	}
	return iit.tableScanningPrune(ctx, tx, txFrom, txTo, logEvery, valDelCursor, valTable, pruneSizeMetric, mode)
}

func (iit *InvertedIndexRoTx) HashSeekingPrune(ctx context.Context, tx kv.RwTx, txFrom, txTo, limit uint64, logEvery *time.Ticker, forced bool, valDelCursor kv.PseudoDupSortRwCursor, pruneSizeMetric metrics.Counter, mode prune.StorageMode) (stat *InvertedIndexPruneStat, err error) {
	if !forced {
		txTo = min(txTo, iit.files.EndTxNum())
		if !iit.CanHashPrune(tx) {
			return &InvertedIndexPruneStat{MinTxNum: math.MaxUint64}, nil
		}
	}
	return iit.hashSeekingPrune(ctx, tx, txFrom, txTo, limit, logEvery, valDelCursor, pruneSizeMetric, mode)
}

func (iit *InvertedIndexRoTx) hashSeekingPrune(ctx context.Context, rwTx kv.RwTx, txFrom, txTo, limit uint64, logEvery *time.Ticker, valDelCursor kv.PseudoDupSortRwCursor, pruneSizeMetric metrics.Counter, mode prune.StorageMode) (stat *InvertedIndexPruneStat, err error) {
	mxPruneInProgress.Inc()
	defer mxPruneInProgress.Dec()
	defer func(t time.Time) { mxPruneTookIndex.ObserveDuration(t) }(time.Now())
	keysCursor, err := rwTx.RwCursorDupSort(iit.ii.KeysTable)
	if err != nil {
		return stat, fmt.Errorf("create %s keys cursor: %w", iit.ii.FilenameBase, err)
	}
	defer keysCursor.Close()
	if valDelCursor == nil {
		var chunksCursor kv.RwCursorDupSort
		if chunksCursor, err = rwTx.RwCursorDupSort(iit.ii.ValuesTable); err != nil {
			return nil, err
		}
		defer chunksCursor.Close()
		valDelCursor = iiChunkPruneCursor{RwCursorDupSort: chunksCursor, d: newIIChunkDeleter(chunksCursor)}
	} else {
		defer valDelCursor.Close()
	}

	if pruneSizeMetric == nil {
		pruneSizeMetric = mxPruneSizeIndex
	}
	pruneStat, err := prune.HashSeekingPrune(ctx, iit.name.String(), iit.ii.FilenameBase, iit.ii.dirs.Tmp, txFrom, txTo, limit, iit.stepSize,
		logEvery, iit.ii.logger, keysCursor, valDelCursor, asserts, mode)
	if err != nil {
		return nil, err
	}
	if pruneStat == nil {
		return &InvertedIndexPruneStat{MinTxNum: math.MaxUint64}, errors.New("prune stat is nil")
	}
	pruneSizeMetric.AddUint64(pruneStat.PruneCountValues)
	return &InvertedIndexPruneStat{
		MinTxNum:         pruneStat.MinTxNum,
		MaxTxNum:         pruneStat.MaxTxNum,
		PruneCountTx:     pruneStat.PruneCountTx,
		PruneCountValues: pruneStat.PruneCountValues,
		DupsDeleted:      pruneStat.DupsDeleted,
	}, nil
}

func (iit *InvertedIndexRoTx) tableScanningPrune(ctx context.Context, rwTx kv.RwTx, txFrom, txTo uint64, logEvery *time.Ticker, valDelCursor kv.PseudoDupSortRwCursor, valTable *string, pruneSizeMetric metrics.Counter, mode prune.StorageMode) (stat *InvertedIndexPruneStat, err error) {
	mxPruneInProgress.Inc()
	defer mxPruneInProgress.Dec()
	defer func(t time.Time) { mxPruneTookIndex.ObserveDuration(t) }(time.Now())
	var chunksCursor kv.RwCursorDupSort // values of a standalone index: pruned here, not by the prune package
	if valDelCursor == nil {
		if chunksCursor, err = rwTx.RwCursorDupSort(iit.ii.ValuesTable); err != nil {
			return nil, err
		}
		defer chunksCursor.Close()
	} else {
		defer valDelCursor.Close()
	}

	if pruneSizeMetric == nil {
		pruneSizeMetric = mxPruneSizeIndex
	}

	var vtbl, name string
	if valTable != nil {
		vtbl = *valTable
		name = "history: " + iit.name.String()
	} else {
		vtbl = iit.ii.ValuesTable
		name = "ii: " + iit.name.String()
	}

	prs, err := GetPruneValProgress(rwTx, []byte(vtbl))
	if err != nil {
		return nil, err
	}
	if prs != nil && prs.TxTo >= txTo && prs.ValueProgress == prune.Done && prs.KeyProgress == prune.Done {
		stat = &InvertedIndexPruneStat{MinTxNum: math.MaxUint64}
		stat.Progress = prune.Done
		return stat, nil
	}
	// Rolling scan: preserve B-tree key cursor across txTo advances.
	// Keys cursor seeks by txNum directly (no scan penalty on reset),
	// but values cursor has no txNum ordering — preserve its position.
	if prs.ValueProgress == prune.Done {
		prs.ValueProgress = prune.First
		prs.LastPrunedValue = nil
		prs.KeyProgress = prune.First
	}
	prs.TxFrom = txFrom
	prs.TxTo = txTo

	pruneKeys := func() (uint64, bool, error) { return iit.pruneKeys(ctx, rwTx, txFrom, txTo) }
	pruneStat, err := prune.TableScanningPrune(ctx, name, iit.ii.FilenameBase, txFrom, txTo,
		logEvery, iit.ii.logger, pruneKeys, valDelCursor, prs, mode)
	if err == nil && chunksCursor != nil && pruneStat.KeyProgress == prune.Done {
		err = iit.pruneChunks(ctx, chunksCursor, txFrom, txTo, logEvery, pruneStat)
	}
	if err != nil {
		iit.ii.logger.Error("prune table", "name", iit.ii.FilenameBase, "err", err)
		return nil, err
	}
	defer func() {
		pruneStat.TxFrom, pruneStat.TxTo = txFrom, txTo
		err = SavePruneValProgress(rwTx, vtbl, pruneStat)
		if err != nil {
			iit.ii.logger.Error("prune val progress", "name", iit.name, "err", err)
		}
	}()
	if pruneStat == nil {
		return &InvertedIndexPruneStat{MinTxNum: math.MaxUint64}, errors.New("prune stat is nil")
	}
	pruneSizeMetric.AddUint64(pruneStat.PruneCountValues)
	mxDupsPruneSizeIndex.AddUint64(pruneStat.DupsDeleted)
	return &InvertedIndexPruneStat{
		MinTxNum:         pruneStat.MinTxNum,
		MaxTxNum:         pruneStat.MaxTxNum,
		PruneCountTx:     pruneStat.PruneCountTx,
		PruneCountValues: pruneStat.PruneCountValues,
		DupsDeleted:      pruneStat.DupsDeleted,
		Progress:         min(pruneStat.ValueProgress, pruneStat.KeyProgress),
	}, nil
}

// pruneKeysChunk is the number of txNums deleted between two ctx checks.
const pruneKeysChunk = 4096

// pruneKeys deletes the keys table rows of txNums [txFrom, txTo). done is false when ctx stopped it.
func (iit *InvertedIndexRoTx) pruneKeys(ctx context.Context, rwTx kv.RwTx, txFrom, txTo uint64) (rows uint64, done bool, err error) {
	keysCursor, err := rwTx.CursorDupSort(iit.ii.KeysTable)
	if err != nil {
		return 0, false, err
	}
	defer keysCursor.Close()

	var from, to [8]byte
	for {
		binary.BigEndian.PutUint64(from[:], txFrom)
		k, _, err := keysCursor.Seek(from[:])
		if err != nil {
			return rows, false, err
		}
		if k == nil || binary.BigEndian.Uint64(k) >= txTo {
			return rows, true, nil
		}
		if ctx.Err() != nil {
			return rows, false, nil
		}
		txFrom = binary.BigEndian.Uint64(k)
		txFrom += min(txTo-txFrom, pruneKeysChunk)
		binary.BigEndian.PutUint64(to[:], txFrom)
		n, err := rwTx.DeleteRange(iit.ii.KeysTable, from[:], to[:], 0)
		if err != nil {
			return rows, false, err
		}
		rows += n
	}
}

// collate [stepFrom, stepTo)
func (ii *InvertedIndex) collate(ctx context.Context, step kv.Step, roTx kv.Tx) (InvertedIndexCollation, error) {
	stepTo := step + 1
	txFrom, txTo := uint64(step)*ii.stepSize, uint64(stepTo)*ii.stepSize
	start := time.Now()
	defer mxCollateTookIndex.ObserveDuration(start)

	keysCursor, err := roTx.CursorDupSort(ii.KeysTable)
	if err != nil {
		return InvertedIndexCollation{}, fmt.Errorf("create %s keys cursor: %w", ii.FilenameBase, err)
	}
	defer keysCursor.Close()

	collector := etl.NewCollectorWithAllocator(ii.FilenameBase+".collate.ii", ii.dirs.Tmp, etl.SmallSortableBuffers, ii.logger).LogLvl(log.LvlTrace)
	defer collector.Close()

	var txKey [8]byte
	binary.BigEndian.PutUint64(txKey[:], txFrom)

	for k, v, err := keysCursor.Seek(txKey[:]); k != nil; k, v, err = keysCursor.Next() {
		if err != nil {
			return InvertedIndexCollation{}, fmt.Errorf("iterate over %s keys cursor: %w", ii.FilenameBase, err)
		}
		txNum := binary.BigEndian.Uint64(k)
		if txNum >= txTo { // [txFrom; txTo)
			break
		}
		if err := collector.Collect(v, k); err != nil {
			return InvertedIndexCollation{}, fmt.Errorf("collect %s history key [%x]=>txn %d [%x]: %w", ii.FilenameBase, k, txNum, k, err)
		}
		select {
		case <-ctx.Done():
			return InvertedIndexCollation{}, ctx.Err()
		default:
		}
	}

	var (
		coll = InvertedIndexCollation{
			iiPath: ii.efNewFilePath(step, stepTo),
		}
		closeComp bool
	)
	defer func() {
		if closeComp {
			coll.Close()
		}
	}()

	comp, err := seg.NewCompressor(ctx, "collate idx "+ii.FilenameBase, coll.iiPath, ii.dirs.Tmp, ii.CompressorCfg, log.LvlTrace, ii.logger)
	if err != nil {
		return InvertedIndexCollation{}, fmt.Errorf("create %s compressor: %w", ii.FilenameBase, err)
	}
	coll.writer = seg.NewWriter(comp, ii.Compression)

	// Standalone InvertedIndex never emits v4 tails under the current
	// design — iiPath here is always step-aligned. If a future feature
	// adds v4 emission for standalone II, baseTxNum MUST be derived from
	// iiPath's parsed fromTxN (like History.collate), not step*stepSize,
	// or Seek returns values shifted by (step_start - tail_start) and
	// InvertedIndexRoTx.seekInFiles's out-of-bounds guard trips.
	baseTxNum := uint64(step) * ii.stepSize
	var (
		prevEf      []byte
		prevKey     []byte
		initialized bool
		// offsets: stores (txNum-baseTxNum) values; ETL delivers txNums sorted per key
		// so no dedup/sort needed. Safe: collate covers exactly one step so values < stepSize < math.MaxUint32.
		// Worst case: one key touched every txNum in the step → stepSize uint32 entries.
		offsets = make([]uint32, 0, 64)
		ef      multiencseq.SequenceBuilder
	)

	loadBitmapsFunc := func(k, v []byte, table etl.CurrentTableReader, next etl.LoadNextFunc) error {
		txNum := binary.BigEndian.Uint64(v)
		if !initialized {
			prevKey = append(prevKey[:0], k...)
			initialized = true
		}

		if bytes.Equal(prevKey, k) {
			offsets = append(offsets, uint32(txNum-baseTxNum))
			return nil
		}
		absMin, absMax := baseTxNum+uint64(offsets[0]), baseTxNum+uint64(offsets[len(offsets)-1])
		if absMin < txFrom || absMax >= txTo {
			return fmt.Errorf("[inverted_index] collate %s: txNums out of range [%d, %d) for step %d: min=%d, max=%d, key=%x",
				ii.FilenameBase, txFrom, txTo, step, absMin, absMax, prevKey)
		}
		ef.Reset(baseTxNum, uint64(len(offsets)), absMax)
		for _, off := range offsets {
			ef.AddOffset(baseTxNum + uint64(off))
		}
		offsets = offsets[:0]
		ef.Build()

		prevEf = ef.AppendBytes(prevEf[:0])

		if _, err = coll.writer.Write(prevKey); err != nil {
			return fmt.Errorf("add %s efi index key [%x]: %w", ii.FilenameBase, prevKey, err)
		}
		if _, err = coll.writer.Write(prevEf); err != nil {
			return fmt.Errorf("add %s efi index val: %w", ii.FilenameBase, err)
		}

		if k == nil { // sentinel flush: no next group to start
			return nil
		}

		prevKey = append(prevKey[:0], k...)
		txNum = binary.BigEndian.Uint64(v)
		offsets = append(offsets[:0], uint32(txNum-baseTxNum))

		return nil
	}

	err = collector.Load(nil, "", loadBitmapsFunc, etl.TransformArgs{Quit: ctx.Done()})
	if err != nil {
		return InvertedIndexCollation{}, err
	}
	if len(offsets) > 0 {
		if err := loadBitmapsFunc(nil, make([]byte, 8), nil, nil); err != nil {
			return InvertedIndexCollation{}, err
		}
	}

	closeComp = false
	return coll, nil
}

type InvertedFiles struct {
	decomp    *seg.Decompressor
	index     *recsplit.Index
	existence *existence.Filter
}

// FilePaths returns the on-disk paths of every underlying file in
// this InvertedFiles, made relative to basePath (paths returned as-is
// when a Rel conversion fails). Skips nil components.
func (sf InvertedFiles) FilePaths(basePath string) []string {
	var out []string
	if sf.decomp != nil {
		out = append(out, relPath(sf.decomp.FilePath(), basePath))
	}
	if sf.index != nil {
		out = append(out, relPath(sf.index.FilePath(), basePath))
	}
	if sf.existence != nil {
		out = append(out, relPath(sf.existence.FilePath, basePath))
	}
	return out
}

func (sf InvertedFiles) CleanupOnError() {
	if sf.decomp != nil {
		sf.decomp.Close()
	}
	if sf.index != nil {
		sf.index.Close()
	}
}

type InvertedIndexCollation struct {
	iiPath string
	writer *seg.Writer
}

func (ic InvertedIndexCollation) Close() {
	if ic.writer != nil {
		ic.writer.Close()
	}
}

// buildFiles - `step=N` means build file `[N:N+1)` which is equal to [N:N+1)
func (ii *InvertedIndex) buildFiles(ctx context.Context, step kv.Step, coll InvertedIndexCollation, ps *background.ProgressSet) (InvertedFiles, error) {
	var (
		decomp          *seg.Decompressor
		mapAccessor     *recsplit.Index
		existenceFilter *existence.Filter
		err             error
	)
	mxRunningFilesBuilding.Inc()
	defer mxRunningFilesBuilding.Dec()
	closeComp := true
	defer func() {
		if closeComp {
			coll.Close()
			if decomp != nil {
				decomp.Close()
			}
			if mapAccessor != nil {
				mapAccessor.Close()
			}
			if existenceFilter != nil {
				existenceFilter.Close()
			}
		}
	}()

	if dbg.AssertEnabled {
		if coll.iiPath == "" && reflect.ValueOf(coll.writer).IsNil() {
			panic("assert: collation is not initialized " + ii.FilenameBase)
		}
	}

	{
		if err = coll.writer.Compress(); err != nil {
			return InvertedFiles{}, fmt.Errorf("compress %s: %w", ii.FilenameBase, err)
		}
		coll.Close()
	}

	if decomp, err = seg.NewDecompressor(coll.iiPath); err != nil {
		return InvertedFiles{}, fmt.Errorf("open %s decompressor: %w", ii.FilenameBase, err)
	}

	if err := ii.buildMapAccessor(ctx, step, step+1, decomp, ps); err != nil {
		return InvertedFiles{}, fmt.Errorf("build %s efi: %w", ii.FilenameBase, err)
	}
	if ii.Accessors.Has(statecfg.AccessorHashMap) {
		if mapAccessor, err = ii.openHashMapAccessor(ii.efAccessorNewFilePath(step, step+1)); err != nil {
			return InvertedFiles{}, err
		}
	}

	closeComp = false
	return InvertedFiles{decomp: decomp, index: mapAccessor, existence: existenceFilter}, nil
}

func (ii *InvertedIndex) buildMapAccessor(ctx context.Context, fromStep, toStep kv.Step, data *seg.Decompressor, ps *background.ProgressSet) error {
	return ii.buildMapAccessorAt(ctx, ii.efAccessorNewFilePath(fromStep, toStep), data, ps)
}

// buildMapAccessorAt is buildMapAccessor with an explicit destination path —
// lets callers with non-step-aligned targets (mode-C v4 .efi at
// {fromTxN}-{toTxN}) reuse the same recsplit tuning.
func (ii *InvertedIndex) buildMapAccessorAt(ctx context.Context, idxPath string, data *seg.Decompressor, ps *background.ProgressSet) error {
	versionOfRs := version.DataStructureVersion(0)
	if !ii.FileVersion.AccessorEFI.Current.Eq(version.V1_0) { // v1.0 files predate FuseFilter; dataStructureVersion>=1 is incompatible with them
		versionOfRs = recsplit.ExistenceFilterVersion
	}
	cfg := recsplit.RecSplitArgs{
		BucketSize: recsplit.DefaultBucketSize,
		LeafSize:   recsplit.DefaultLeafSize,
		TmpDir:     ii.dirs.Tmp,
		IndexFile:  idxPath,
		Salt:       ii.salt.Load(),
		NoFsync:    ii.noFsync,
		Workers:    ii.BuildAccessorsWorkers,

		Version:            versionOfRs,
		Enums:              true,
		LessFalsePositives: true,
	}

	// Design decision: `why Enum=true and LessFalsePositives=true`?
	//
	// Test on: rpcdaemon (erigon shut-down), `--http.compression=false`, after `sync && sudo sysctl vm.drop_caches=3`, query:
	//```sh
	//curl -X POST -H "Content-Type: application/json" --data '{"jsonrpc":"2.0","method": "eth_getLogs","params": [{"fromBlock": "0x115B624", "toBlock": "0x115B664"}], "id":1}' -s -o /dev/null  localhost:8545
	//```
	//
	// On compared it with `Enum=false and LessFalsePositives=false` on ethmainnet (on small machine with cloud drives and `sync && sudo sysctl vm.drop_caches=3`):
	//  - `du -hsc *.efi` changed from `24Gb` to `17Gb` (better)
	//  - `vmtouch of .ef` changed from `152M/426G` to `787M/426G` (worse)
	//  - `vmtouch of .efi` changed from `1G/23G` to `633M/16G` (better)
	//  - speed on hot data - not changed. speed on cold data changed from `7min` to `10min`  (worse)
	//  - but most important i see `.ef` files became "randomly warm":
	// From:
	//```sh
	//vmtouch -v /mnt/erigon/snapshots/idx/v1.0-storage.1680-1682.ef
	//[ ooooooooo ooooooo oooooooooooooooooo oooooooo  oo o o  ooo ] 93/81397
	//```
	// To:
	//```sh
	//vmtouch -v /mnt/erigon/snapshots/idx/v1.0-storage.1680-1682.ef
	//[oooooooooooooooooooooooooooooooooooooooooooooooooooooooooooo] 16279/81397
	//```
	// It happens because: EVM does read much non-existing keys, like "create storage key if it doesn't exists". And
	// each such non-existing key read `MPH` transforms to random
	// key read. `LessFalsePositives=true` feature filtering-out such cases (with `1/256=0.3%` false-positives).

	if err := buildHashMapAccessor(ctx, data, ii.Compression, idxPath, false, cfg, ps, ii.logger, ii._testBuildAccessorHook); err != nil {
		return err
	}
	return nil
}

func (ii *InvertedIndex) integrateDirtyFiles(sf InvertedFiles, txNumFrom, txNumTo uint64) retiredFiles {
	if txNumFrom == txNumTo {
		panic(fmt.Sprintf("assert: txNumFrom(%d) == txNumTo(%d)", txNumFrom, txNumTo))
	}
	if sf.decomp == nil {
		return nil // build was skipped — don't overwrite existing dirty files
	}
	itemFrom, itemTo := txNumFrom, txNumTo
	if v4From, v4To, err := parseV4EFBaseName(filepath.Base(sf.decomp.FilePath())); err == nil {
		itemFrom, itemTo = v4From, v4To
	}
	fi := newFilesItem(itemFrom, itemTo)
	fi.decompressor = sf.decomp
	fi.index = sf.index
	fi.existence = sf.existence
	return ii.dirtyFiles.replace(fi)
}

func (iit *InvertedIndexRoTx) stepsRangeInDB(tx kv.Tx) (from, to float64) {
	fst, _ := kv.FirstKey(tx, iit.ii.KeysTable)
	if len(fst) > 0 {
		from = float64(binary.BigEndian.Uint64(fst)) / float64(iit.stepSize)
	}
	lst, _ := kv.LastKey(tx, iit.ii.KeysTable)
	if len(lst) > 0 {
		to = float64(binary.BigEndian.Uint64(lst)) / float64(iit.stepSize)
	}
	if to == 0 {
		to = from
	}

	return from, to
}

// HasTxNumsInDB reports whether the DB holds index records for any txNum in
// [fromTxNum, toTxNum). It seeks the txNum-ordered keys table, so the cost does
// not grow with the number of keys the index holds.
func (iit *InvertedIndexRoTx) HasTxNumsInDB(fromTxNum, toTxNum uint64, tx kv.Tx) (bool, error) {
	c, err := tx.CursorDupSort(iit.ii.KeysTable)
	if err != nil {
		return false, err
	}
	defer c.Close()
	var from [8]byte
	binary.BigEndian.PutUint64(from[:], fromTxNum)
	k, _, err := c.Seek(from[:])
	if err != nil || k == nil {
		return false, err
	}
	return binary.BigEndian.Uint64(k) < toTxNum, nil
}

func (ii *InvertedIndex) minTxNumInDB(tx kv.Tx) (uint64, error) {
	fst, err := kv.FirstKey(tx, ii.KeysTable)
	if err != nil {
		return 0, err
	}
	if len(fst) > 0 {
		return binary.BigEndian.Uint64(fst), nil
	}
	return 0, nil
}

func (ii *InvertedIndex) lastTxNumInDB(tx kv.Tx) (uint64, bool) {
	// Read-only MDBX txs of one snapshot share its ID, so they share this answer.
	if ro, ok := tx.(*mdbx.MdbxTx); ok && ro.IsRo() {
		id := ro.ViewID()
		if last := ii.lastInDB.Load(); last != nil && last.viewID == id {
			return last.txNum, last.ok
		}
		txNum, found := ii.readLastTxNumInDB(tx)
		ii.lastInDB.Store(&lastTxNumInView{viewID: id, txNum: txNum, ok: found})
		return txNum, found
	}
	return ii.readLastTxNumInDB(tx)
}

type lastTxNumInView struct {
	viewID, txNum uint64
	ok            bool
}

func (ii *InvertedIndex) readLastTxNumInDB(tx kv.Tx) (uint64, bool) {
	lst, _ := kv.LastKey(tx, ii.KeysTable)
	if len(lst) == 0 {
		return 0, false
	}
	return binary.BigEndian.Uint64(lst), true
}

func (ii *InvertedIndex) maxTxNumInDB(tx kv.Tx) uint64 {
	txNum, _ := ii.lastTxNumInDB(tx)
	return txNum
}

func (iit *InvertedIndexRoTx) Progress(tx kv.Tx) uint64 {
	return max(iit.files.EndTxNum(), iit.ii.maxTxNumInDB(tx))
}

// visibleEnd is the exclusive txNum bound of what this view can see: the max
// of its two components, because GetLatest reads their union. Both sides are
// required — on a snapshot-synced or fully-pruned datadir the DB side is empty
// and the files carry the whole bound.
func (iit *InvertedIndexRoTx) visibleEnd(tx kv.Tx) uint64 {
	dbEnd, ok := iit.ii.lastTxNumInDB(tx)
	if ok && dbEnd < math.MaxUint64 {
		dbEnd++
	}
	return max(iit.files.EndTxNum(), dbEnd)
}
