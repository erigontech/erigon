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
	"container/heap"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/datastruct/existence"
	"github.com/erigontech/erigon/db/datastruct/posidx"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
	mdbx2 "github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/mvcc"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/recsplit/multiencseq"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/node/ethconfig"
)

type History struct {
	statecfg.HistCfg // keep higher than embedded InvertedIndexis to correctly shadow it's exposed variables
	*InvertedIndex   // KeysTable contains mapping txNum -> key1+key2, while index table `key -> {txnums}` is omitted.

	// Schema:
	//  .v - list of values
	//  .vi - (key ordinal in .ef, txNum rank in its list) -> offset in .v

	// dirtyFiles - list of ALL files - including: un-indexed-yet, garbage, merged-into-bigger-one, ...
	// thread-safe, but maybe need 1 RWLock for all trees in Aggregator
	//
	// The visible view (derivative of dirtyFiles, without garbage: no `canDelete=true`,
	// no overlaps, no un-indexed files) is computed by Aggregator into an immutable
	// snapshot and published atomically via Aggregator.visible. BeginFilesRo opens
	// readers against that snapshot in zero-copy way.
	dirtyFiles *DirtyFiles

	// _testBuildVIHook - test-only: called before the build loop in buildVI
	_testBuildVIHook func()
}

func NewHistory(cfg statecfg.HistCfg, stepSize, stepsInFrozenFile uint64, dirs datadir.Dirs, logger log.Logger) (*History, error) {
	// if cfg.compressorCfg.MaxDictPatterns == 0 && cfg.compressorCfg.MaxPatternLen == 0 {
	if cfg.Accessors == 0 {
		cfg.Accessors = statecfg.AccessorHashMap
	}

	h := History{
		HistCfg:    cfg,
		dirtyFiles: newDirtyFiles(),
	}

	var err error
	h.InvertedIndex, err = NewInvertedIndex(cfg.IiCfg, stepSize, stepsInFrozenFile, dirs, logger)
	if err != nil {
		return nil, fmt.Errorf("NewHistory: %s, %w", cfg.IiCfg.FilenameBase, err)
	}

	if h.FileVersion.DataV.IsZero() {
		panic(fmt.Errorf("assert: forgot to set version of %s", h.Name))
	}
	if h.FileVersion.AccessorVI.IsZero() {
		panic(fmt.Errorf("assert: forgot to set version of %s", h.Name))
	}
	h.InvertedIndex.Name = h.HistoryIdx

	return &h, nil
}

func (h *History) vFileName(fromStep, toStep kv.Step) string {
	return fmt.Sprintf("%s-%s.%d-%d.v", h.FileVersion.DataV.String(), h.FilenameBase, fromStep, toStep)
}

func (h *History) vNewFilePath(fromStep, toStep kv.Step) string {
	return filepath.Join(h.dirs.SnapHistory, h.vFileName(fromStep, toStep))
}

func (h *History) vAccessorNewFilePath(fromStep, toStep kv.Step) string {
	return filepath.Join(h.dirs.SnapAccessors, fmt.Sprintf("%s-%s.%d-%d.vi", h.FileVersion.AccessorVI.String(), h.FilenameBase, fromStep, toStep))
}

// vNewFilePathV4 / vAccessorNewFilePathV4 mirror kvNewFilePathV4 on Domain —
// v4.0-{filenameBase}.{fromTxN}-{toTxN}.v / .vi. Used by Provider.Unwind
// mode-C to write the paired v4 .v alongside its boundary .kv so history
// entries in the (baselineTxN, targetTxN] range match the v4 .kv range
// exactly and no straddler tail leaks state.
func (h *History) vNewFilePathV4(fromTxN, toTxN uint64) string {
	return filepath.Join(h.dirs.SnapHistory, fmt.Sprintf("%s-%s.%d-%d.v", version.V4_0.String(), h.FilenameBase, fromTxN, toTxN))
}

func (h *History) vAccessorNewFilePathV4(fromTxN, toTxN uint64) string {
	return filepath.Join(h.dirs.SnapAccessors, fmt.Sprintf("%s-%s.%d-%d.vi", version.V4_0.String(), h.FilenameBase, fromTxN, toTxN))
}

// v4FilesForStep + retireSubsumedV4ItemsInRange thin wrappers over the
// shared DirtyFiles helpers so callers can address the History entity
// without repeating the (dirtyFiles, stepSize, filenameBase, logger)
// tuple. See db/state/dirty_files.go for the actual predicate.
func (h *History) v4FilesForStep(step kv.Step) []string {
	return h.dirtyFiles.V4FilesForStep(h.stepSize, step)
}

func (h *History) retireSubsumedV4ItemsInRange(rangeStart, rangeEnd uint64) []*FilesItem {
	return RetireSubsumedV4ItemsInRange(h.dirtyFiles, h.stepSize, h.FilenameBase, h.logger, rangeStart, rangeEnd)
}

// historyRetireDestPaths returns the (.v, .ef) paths retire's collate
// should write for this step, plus isV4Tail indicating whether the
// paths are v4 #2 form (raw-txN, non-aligned start) or standard
// step-aligned. Under the universal two-v4-then-merge lifecycle,
// retire produces the tail file [frontier, stepEnd) when v4 files
// already cover [step*ss, frontier); background merge composes the
// step's tiles into a standard step-aligned file later.
// historyRetireDestPaths returns the .v and .ef paths retire's collate
// should write, plus the raw fromTxN that goes into the file name AND
// the multiencseq encoding base. isV4Tail reports whether v4 #2 tail
// naming was chosen. Callers must use the returned fromTxN as the
// seq/builder base so the reader (which parses fromTxN back from the
// file name via parseV4VBaseName/parseV4EFBaseName) sees the same base
// at Reset time — mismatch produces Seek values shifted by
// (step_start - tail_start).
func (h *History) historyRetireDestPaths(step kv.Step) (vPath, efPath string, fromTxN uint64, isV4Tail bool) {
	if endTxN, ok := h.dirtyFiles.V4FrontierEndTxNForStep(h.stepSize, step); ok {
		stepEnd := (uint64(step) + 1) * h.stepSize
		return h.vNewFilePathV4(endTxN, stepEnd), h.efNewFilePathV4(endTxN, stepEnd), endTxN, true
	}
	return h.vNewFilePath(step, step+1), h.efNewFilePath(step, step+1), uint64(step) * h.stepSize, false
}

func (h *History) vFileNameMask(fromStep, toStep kv.Step) string {
	return fmt.Sprintf("*-%s.%d-%d.v", h.FilenameBase, fromStep, toStep)
}

//nolint:unused // superseded by the per-item variant this branch uses; kept to match upstream
func (h *History) vAccessorFileNameMask(fromStep, toStep kv.Step) string {
	return fmt.Sprintf("*-%s.%d-%d.vi", h.FilenameBase, fromStep, toStep)
}

// vFileNameMaskForItem / vAccessorFileNameMaskForItem — thin wrappers
// over the shared FileNameMaskForItem helper. openDirtyFiles calls
// these so a mode-C paired v4 .v/.vi item lands its decompressor via
// the correct raw-txN mask (a step-form mask would miss the on-disk
// v4 file).
func (h *History) vFileNameMaskForItem(item *FilesItem) string {
	return FileNameMaskForItem(item, h.stepSize, h.FilenameBase, "v")
}

func (h *History) vAccessorFileNameMaskForItem(item *FilesItem) string {
	return FileNameMaskForItem(item, h.stepSize, h.FilenameBase, "vi")
}

// vAccessorPathForItem returns the .vi destination path for a specific
// FilesItem — v4 form for raw-txN items, legacy step form otherwise.
// Sibling of Domain.kviAccessorPathForItem on the write side. buildFiles
// / buildVi call this so a v4-tail history's accessor lands at a name
// openDirtyFiles' vAccessorFileNameMaskForItem can find on restart.
func (h *History) vAccessorPathForItem(item *FilesItem) string {
	if item.IsRawTxN(h.stepSize) {
		return h.vAccessorNewFilePathV4(item.startTxNum, item.endTxNum)
	}
	fromStep, toStep := item.StepRange(h.stepSize)
	return h.vAccessorNewFilePath(fromStep, toStep)
}

// openList - main method to open list of files.
// It's ok if some files was open earlier.
// If some file already open: noop.
// An already-open file not in the provided list is retired (detached) and returned for deferred reclaim.
func (h *History) openList(ctx context.Context, idxFiles, histNames, accessorFiles []string) (retiredFiles, error) {
	retired, err := h.InvertedIndex.openList(ctx, idxFiles, accessorFiles)
	if err != nil {
		return retired, err
	}

	retired = append(retired, h.retireFilesNotInList(histNames)...)
	h.scanDirtyFiles(histNames)
	if err := h.openDirtyFiles(ctx, histNames, accessorFiles); err != nil {
		return retired, fmt.Errorf("History(%s).openList: %w", h.FilenameBase, err)
	}
	return retired, nil
}

func (h *History) openFolder(ctx context.Context, scanDirsRes *ScanDirsResult) (retiredFiles, error) {
	return h.openList(ctx, scanDirsRes.iiFiles, scanDirsRes.historyFiles, scanDirsRes.accessorFiles)
}

func (h *History) scanDirtyFiles(fileNames []string) {
	if h.FilenameBase == "" {
		panic("assert: empty `filenameBase`")
	}
	if h.stepSize == 0 {
		panic("assert: empty `stepSize`")
	}
	for _, dirtyFile := range filterDirtyFiles(fileNames, h.stepSize, h.FilenameBase, "v", h.logger) {
		if _, has := h.dirtyFiles.Get(dirtyFile); !has {
			h.dirtyFiles.Set(dirtyFile)
		}
	}
}

func (h *History) closeWhatNotInList(fNames []string) {
	closeWhatNotInList(h.dirtyFiles, fNames)
}

func (h *History) retireFilesNotInList(fNames []string) retiredFiles {
	return retireFilesNotInList(mvcc.RetireReasonWasDeletedFromDisk, h.dirtyFiles, fNames, h.FilenameBase, h.logger)
}

func (h *History) Tables() []string { return append(h.InvertedIndex.Tables(), h.ValuesTable) }

func (h *History) Close() {
	if h == nil {
		return
	}
	h.InvertedIndex.Close()
	h.closeWhatNotInList([]string{})
}

func (ht *HistoryRoTx) Files() (res VisibleFiles) {
	for _, item := range ht.files {
		if item.src.decompressor != nil {
			res = append(res, item)
		}
	}
	return append(res, ht.iit.Files()...)
}

func (h *History) MissedMapAccessors() (l []*FilesItem) {
	return h.missedMapAccessors(h.dirtyFiles.Items(), readDirNames(h.dirs.SnapAccessors))
}

func (h *History) missedMapAccessors(source []*FilesItem, dl dirListing) (l []*FilesItem) {
	if !h.Accessors.Has(statecfg.AccessorHashMap) {
		return nil
	}
	return fileItemsWithMissedAccessors(source, func(item *FilesItem) []string {
		// v4-tail items live at raw-txN accessor names; a step-form
		// mask matches a foreign step-form .vi and falsely reports the
		// accessor present. Use the *ForItem mask so a v4 tail's
		// missing .vi gets flagged and BuildMissedAccessors rebuilds it
		// at the correct v4 path.
		fPath, _, _, err := version.MatchVersionedFile(h.vAccessorFileNameMaskForItem(item), dl.names, dl.dir)
		if err != nil {
			panic(err)
		}
		return []string{fPath}
	})
}

func (h *History) buildVi(ctx context.Context, item *FilesItem, ps *background.ProgressSet, publish accessorPublisher) (err error) {
	if item.decompressor == nil {
		fromStep, toStep := item.StepRange(h.stepSize)
		return fmt.Errorf("buildVI: passed item with nil decompressor %s %d-%d", h.FilenameBase, fromStep, toStep)
	}

	search := &FilesItem{startTxNum: item.startTxNum, endTxNum: item.endTxNum}
	iiItem, ok := h.InvertedIndex.dirtyFiles.Get(search)
	if !ok {
		return nil
	}

	if iiItem.decompressor == nil {
		fromStep, toStep := item.StepRange(h.stepSize)
		return fmt.Errorf("buildVI: got iiItem with nil decompressor %s %d-%d", h.FilenameBase, fromStep, toStep)
	}
	// v4-aware: v4-tail items rebuild their .vi at raw-txN paths.
	idxPath := h.vAccessorPathForItem(item)

	err = h.buildVI(ctx, stagedPath(idxPath), item.decompressor, iiItem.decompressor, iiItem.startTxNum, ps)
	if err != nil {
		discardStagedAccessors(idxPath)
		return fmt.Errorf("buildVI: %w", err)
	}
	return publish(h.dirtyFiles, item, idxPath)
}

// valuesPerPage is how many .v values share one offset; an unpaged .v gives each its own.
func (h *History) valuesPerPage(hist *seg.Decompressor) uint64 {
	n := hist.CompressedPageValuesCount()
	if hist.CompressionFormatVersion() == seg.FileCompressionFormatV0 {
		n = h.HistoryValuesOnCompressedPage
	}
	return uint64(max(n, 1))
}

func (h *History) buildVI(ctx context.Context, historyIdxPath string, hist, efHist *seg.Decompressor, efBaseTxNum uint64, ps *background.ProgressSet) error {
	var iiReader, histReader *seg.Reader
	{
		histView, err := hist.OpenSequentialView()
		if err != nil {
			return err
		}
		defer histView.Close()
		efHistView, err := efHist.OpenSequentialView()
		if err != nil {
			return err
		}
		defer efHistView.Close()

		iiReader = seg.NewReader(efHistView.MakeGetter(), h.InvertedIndex.Compression)
		histReader = seg.NewReader(histView.MakeGetter(), h.Compression)
	}

	pageSize := h.valuesPerPage(hist)

	var valBuf []byte
	var keyCount, valueCount uint64
	for i := 0; iiReader.HasNext(); i++ {
		iiReader.Skip() // the count needs the txNum lists, not the keys
		valBuf, _ = iiReader.Next(valBuf[:0])
		keyCount++
		valueCount += multiencseq.Count(valBuf)
		if i%1024 == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
		}
	}

	_, fName := filepath.Split(historyIdxPath)
	p := ps.AddNew(fName, keyCount)
	defer ps.Delete(p)

	w, err := posidx.NewWriter(historyIdxPath, h.dirs.Tmp, pageSize, keyCount, valueCount, uint64(hist.Size()))
	if err != nil {
		return err
	}
	defer w.Close()
	if h.noFsync {
		w.NoFsync()
	}

	histReader.Reset(0)
	iiReader.Reset(0)
	if h._testBuildVIHook != nil {
		h._testBuildVIHook()
	}

	var seq multiencseq.SequenceReader
	var it multiencseq.SequenceIterator
	var valOffset, value uint64
	for keys := uint64(0); iiReader.HasNext(); keys++ {
		iiReader.Skip() // the value index is addressed by position, not by key
		valBuf, _ = iiReader.Next(valBuf[:0])

		w.AddRun(multiencseq.Count(valBuf))

		seq.Reset(efBaseTxNum, valBuf)
		it.Reset(&seq, 0)
		for it.HasNext() {
			if _, err := it.Next(); err != nil {
				return err
			}
			if value%pageSize == 0 {
				w.AddPage(valOffset)
			}
			value++
			if value%pageSize == 0 {
				valOffset, _ = histReader.Skip()
			}
		}

		if keys%1024 == 0 {
			p.Processed.Store(keys)
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
		}
	}
	return w.Build()
}

func (h *History) BuildMissedAccessors(ctx context.Context, g *errgroup.Group, ps *background.ProgressSet, historyFiles *MissedAccessorHistoryFiles, publish accessorPublisher) {
	h.InvertedIndex.BuildMissedAccessors(ctx, g, ps, historyFiles.ii, publish)
	for _, item := range historyFiles.missedMapAccessors() {
		g.Go(func() error {
			return h.buildVi(ctx, item, ps, publish)
		})
	}
}

func (h *History) Scan(ctx context.Context, toTxNum uint64) error {
	scanResult, err := scanDirs(h.dirs)
	if err != nil {
		return err
	}

	retired, err := h.openFolder(ctx, scanResult)
	// Standalone reload: no visible generation to attach to and no concurrent readers, so close
	// the detached files in place — even on error, else already-retired files are leaked.
	for _, item := range retired {
		item.closeFiles()
	}
	if err != nil {
		return err
	}

	//h.reCalcVisibleFiles(toTxNum) // TODO: what need here?

	salt, err := GetStateIndicesSalt(h.dirs, false, h.logger)
	if err != nil {
		return err
	}

	h.salt.Store(salt)
	return nil
}

// mdbx keeps a dupsort value as a key of the nested tree, so it is capped by keysize_max(pageSize),
// which is pageSize/2 - 26. Here that budget is shared with the 8-byte txNum prefix.
const maxHistoryValLen = int(ethconfig.DefaultChainDBPageSize)/2 - 26 - 8

func (w *historyBufferedWriter) AddPrevValue(k []byte, txNum uint64, original []byte) (err error) {
	if w.discard {
		return nil
	}

	if original == nil {
		original = []byte{}
	}
	binary.BigEndian.PutUint64(w.ii.txNumBytes[:], txNum)

	//defer func() {
	//	fmt.Printf("addPrevValue [%p;tx=%d] '%x' -> '%x'\n", w, w.ii.txNum, key1, original)
	//}()

	if w.largeValues {
		lk := len(k)

		w.historyKey = append(append(w.historyKey[:0], k...), w.ii.txNumBytes[:]...)
		historyKey := w.historyKey[:lk+8]

		if err := w.valsCollector().Collect(historyKey, original); err != nil {
			return err
		}

		if !w.ii.discard {
			if err := w.ii.keysCollector().Collect(w.ii.txNumBytes[:], historyKey[:lk]); err != nil {
				return err
			}
		}
		return nil
	}

	lk := len(k)
	w.historyKey = append(append(append(w.historyKey[:0], k...), w.ii.txNumBytes[:]...), original...)
	historyKey := w.historyKey[:lk+8+len(original)]
	historyKey1 := historyKey[:lk]
	historyVal := historyKey[lk:]
	invIdxVal := historyKey[:lk]

	if len(original) > maxHistoryValLen {
		log.Error("History value is too large while largeValues=false", "h", w.historyValsTable, "histo", string(w.historyKey[:lk]), "len", len(original), "max", maxHistoryValLen)
		panic("History value is too large while largeValues=false")
	}

	if err := w.valsCollector().Collect(historyKey1, historyVal); err != nil {
		return err
	}
	if !w.ii.discard {
		if err := w.ii.keysCollector().Collect(w.ii.txNumBytes[:], invIdxVal); err != nil {
			return err
		}
	}
	return nil
}

func (ht *HistoryRoTx) NewWriter(db kv.RoDB) *historyBufferedWriter {
	return ht.newWriter(db, ht.h.dirs.Tmp, !ht.h.Enabled)
}

type historyBufferedWriter struct {
	historyVals      *etl.Collector
	historyKey       []byte
	discard          bool
	historyValsTable string

	// not large:
	//   keys: txNum -> key1+key2
	//   vals: key1+key2 -> txNum + value (DupSort)
	// large:
	//   keys: txNum -> key1+key2
	//   vals: key1+key2+txNum -> value (not DupSort)
	largeValues bool

	ii *InvertedIndexBufferedWriter
}

func (w *historyBufferedWriter) close() {
	if w == nil {
		return
	}
	w.ii.close()
	if w.historyVals != nil {
		w.historyVals.Close()
	}
}

func (w *historyBufferedWriter) detach() *historyBufferedWriter {
	detached := *w
	detached.ii = w.ii.detach()
	w.historyVals = nil
	return &detached
}

func (ht *HistoryRoTx) newWriter(db kv.RoDB, tmpdir string, discard bool) *historyBufferedWriter {
	w := &historyBufferedWriter{
		discard: discard,

		largeValues:      ht.h.HistoryLargeValues,
		historyValsTable: ht.h.ValuesTable,

		ii: ht.iit.newWriter(db, tmpdir, discard),
	}
	return w
}

func (w *historyBufferedWriter) Flush(ctx context.Context, tx kv.RwTx) error {
	return w.flush(ctx, tx, nil)
}

func (w *historyBufferedWriter) flush(ctx context.Context, tx kv.RwTx, keep *keepRetainedHistory) error {
	if w.discard {
		return nil
	}
	if err := w.ii.Flush(ctx, tx); err != nil {
		return err
	}
	if w.historyVals != nil {
		load := loadFunc
		if w.largeValues && keep != nil {
			load = keep.load
		}
		if err := w.historyVals.Load(tx, w.historyValsTable, load, etl.TransformArgs{Quit: ctx.Done()}); err != nil {
			return err
		}
	}
	w.close()
	return nil
}

type keepRetainedHistory struct {
	belowTxNum uint64
	written    map[string]struct{}
}

func newKeepRetainedHistory(belowTxNum uint64) *keepRetainedHistory {
	if belowTxNum == 0 {
		return nil
	}
	return &keepRetainedHistory{belowTxNum: belowTxNum, written: map[string]struct{}{}}
}

func (r *keepRetainedHistory) load(k, v []byte, table etl.CurrentTableReader, next etl.LoadNextFunc) error {
	if binary.BigEndian.Uint64(k[len(k)-8:]) < r.belowTxNum {
		if _, ok := r.written[string(k)]; !ok {
			if existing, err := table.Get(k); err != nil || existing != nil {
				return err
			}
			r.written[string(k)] = struct{}{}
		}
	}
	return next(k, k, v)
}

func (w *historyBufferedWriter) valsCollector() *etl.Collector {
	if w.historyVals == nil {
		w.historyVals = newWriterCollector(w.ii.filenameBase+".flush.hist", w.ii.tmpdir, w.ii.logger)
	}
	return w.historyVals
}

type HistoryCollation struct {
	historyComp   *seg.PagedWriter
	efHistoryComp *seg.Writer
	historyPath   string
	efHistoryPath string
	isV4Tail      bool
	efBaseTxNum   uint64
}

func (c HistoryCollation) Close() {
	if c.historyComp != nil {
		c.historyComp.Close()
	}
	if c.efHistoryComp != nil {
		c.efHistoryComp.Close()
	}
}

// [txFrom; txTo)
func (h *History) collate(ctx context.Context, step kv.Step, txFrom, txTo uint64, roTx kv.Tx) (HistoryCollation, error) {
	if h.SnapshotsDisabled {
		return HistoryCollation{}, nil
	}

	var (
		_histComp *seg.Compressor
		_efComp   *seg.Compressor
		txKey     [8]byte
		err       error

		historyPath, efHistoryPath, retireFromTxN, isV4Tail = h.historyRetireDestPaths(step)
		startAt                                             = time.Now()
		closeComp                                           = true
	)
	defer func() {
		mxCollateTookHistory.ObserveDuration(startAt)
		if closeComp {
			if _histComp != nil {
				_histComp.Close()
			}
			if _efComp != nil {
				_efComp.Close()
			}
		}
	}()

	// `Collate+Build` must be fast -> no Compression. Slowness here means growth of `chaindata`
	_histComp, err = seg.NewCompressor(ctx, "collate hist "+h.FilenameBase, historyPath, h.dirs.Tmp, h.CompressorCfg.WithValuesOnCompressedPage(0), log.LvlTrace, h.logger)
	if err != nil {
		return HistoryCollation{}, fmt.Errorf("create %s history compressor: %w", h.FilenameBase, err)
	}
	if h.noFsync {
		_histComp.DisableFsync()
	}
	historyWriter := h.dataWriter(ctx, _histComp)

	_efComp, err = seg.NewCompressor(ctx, "collate idx "+h.FilenameBase, efHistoryPath, h.dirs.Tmp, h.CompressorCfg, log.LvlTrace, h.logger)
	if err != nil {
		return HistoryCollation{}, fmt.Errorf("create %s ef history compressor: %w", h.FilenameBase, err)
	}
	if h.noFsync {
		_efComp.DisableFsync()
	}
	invIndexWriter := h.InvertedIndex.dataWriter(_efComp, true) // `Collate+Build` must be fast -> no Compression. Slowness here means growth of `chaindata`

	keysCursor, err := roTx.CursorDupSort(h.KeysTable)
	if err != nil {
		return HistoryCollation{}, fmt.Errorf("create %s history cursor: %w", h.FilenameBase, err)
	}
	defer keysCursor.Close()

	// baseTxNum is both the multiencseq encoding base and the start of the
	// walk: this collation covers exactly [baseTxNum, txTo).
	//
	// It must equal the base the reader derives from the file NAME via
	// parseV4VBaseName/parseV4EFBaseName, so it comes from
	// historyRetireDestPaths — step_start for a standard aligned retire,
	// v4 #1's endTxN for a v4 tail. A tail's base sits mid-step, above the
	// caller's txFrom; [txFrom, baseTxNum) is already in the v4 #1 file, and
	// encoding it here underflows txNum-baseTxNum.
	baseTxNum := retireFromTxN
	if baseTxNum < txFrom || baseTxNum >= txTo {
		return HistoryCollation{}, fmt.Errorf("%s retire base %d outside collated range [%d, %d)", h.FilenameBase, baseTxNum, txFrom, txTo)
	}

	binary.BigEndian.PutUint64(txKey[:], baseTxNum)
	collector := etl.NewCollectorWithAllocator(h.FilenameBase+".collate.hist", h.dirs.Tmp, etl.SmallSortableBuffers, h.logger).LogLvl(log.LvlTrace)
	defer collector.Close()
	collector.SortAndFlushInBackground(false)

	for txnmb, k, err := keysCursor.Seek(txKey[:]); txnmb != nil; txnmb, k, err = keysCursor.Next() {
		if err != nil {
			return HistoryCollation{}, fmt.Errorf("iterate over %s history cursor: %w", h.FilenameBase, err)
		}
		txNum := binary.BigEndian.Uint64(txnmb)
		if txNum >= txTo { // [txFrom; txTo)
			break
		}
		if err := collector.Collect(k, txnmb); err != nil {
			return HistoryCollation{}, fmt.Errorf("collect %s history key [%x]=>txn %d [%x]: %w", h.FilenameBase, k, txNum, txnmb, err)
		}

		select {
		case <-ctx.Done():
			return HistoryCollation{}, ctx.Err()
		default:
		}
	}

	var c kv.Cursor
	var cd kv.CursorDupSort
	if h.HistoryLargeValues {
		c, err = roTx.Cursor(h.ValuesTable)
		if err != nil {
			return HistoryCollation{}, err
		}
		defer c.Close()
	} else {
		cd, err = roTx.CursorDupSort(h.ValuesTable)
		if err != nil {
			return HistoryCollation{}, err
		}
		defer cd.Close()
	}

	var (
		keyBuf = make([]byte, 0, 256)
		numBuf = make([]byte, 8)
		// offsets: stores (txNum-baseTxNum) values; ETL delivers txNums sorted per key
		// so no dedup/sort needed. Safe: collate covers exactly one step so values < stepSize < math.MaxUint32.
		// Worst case: one key touched every txNum in the step → stepSize uint32 entries.
		offsets    = make([]uint32, 0, 64)
		prevEf     []byte
		prevKey    []byte
		seqBuilder multiencseq.SequenceBuilder

		initialized bool
	)

	cnt := 0
	var histKeyBuf []byte
	//log.Warn("[dbg] collate", "name", h.filenameBase, "sampling", h.historyValuesOnCompressedPage)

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
		seqBuilder.Reset(baseTxNum, uint64(len(offsets)), baseTxNum+uint64(offsets[len(offsets)-1]))

		for _, off := range offsets {
			cnt++
			vTxNum := baseTxNum + uint64(off)
			seqBuilder.AddOffset(vTxNum)

			binary.BigEndian.PutUint64(numBuf, vTxNum)
			if !h.HistoryLargeValues {
				val, err := cd.SeekBothRange(prevKey, numBuf)
				if err != nil {
					return fmt.Errorf("seekBothRange %s history val [%x]: %w", h.FilenameBase, prevKey, err)
				}
				if val != nil && binary.BigEndian.Uint64(val) == vTxNum {
					val = val[8:]
				} else {
					val = nil
				}

				histKeyBuf = historyKey(vTxNum, prevKey, histKeyBuf)
				if err := historyWriter.Add(histKeyBuf, val); err != nil {
					return fmt.Errorf("add %s history val [%x]: %w", h.FilenameBase, prevKey, err)
				}
				continue
			}
			keyBuf = append(append(keyBuf[:0], prevKey...), numBuf...)
			key, val, err := c.SeekExact(keyBuf)
			if err != nil {
				return fmt.Errorf("seekExact %s history val [%x]: %w", h.FilenameBase, key, err)
			}
			if len(val) == 0 {
				val = nil
			}

			histKeyBuf = historyKey(vTxNum, prevKey, histKeyBuf)
			if err := historyWriter.Add(histKeyBuf, val); err != nil {
				return fmt.Errorf("add %s history val [%x]: %w", h.FilenameBase, key, err)
			}
		}
		offsets = offsets[:0]
		seqBuilder.Build()

		prevEf = seqBuilder.AppendBytes(prevEf[:0])

		if _, err = invIndexWriter.Write(prevKey); err != nil {
			return fmt.Errorf("add %s ef history key [%x]: %w", h.FilenameBase, prevKey, err)
		}
		if _, err = invIndexWriter.Write(prevEf); err != nil {
			return fmt.Errorf("add %s ef history val: %w", h.FilenameBase, err)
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
		return HistoryCollation{}, err
	}
	if len(offsets) > 0 {
		if err := loadBitmapsFunc(nil, make([]byte, 8), nil, nil); err != nil {
			return HistoryCollation{}, err
		}
	}
	if err = historyWriter.Flush(); err != nil {
		return HistoryCollation{}, fmt.Errorf("add %s history val: %w", h.FilenameBase, err)
	}
	closeComp = false
	mxCollationSizeHist.SetUint64(uint64(historyWriter.Count()))

	return HistoryCollation{
		efHistoryComp: invIndexWriter,
		efHistoryPath: efHistoryPath,
		efBaseTxNum:   baseTxNum,
		historyPath:   historyPath,
		historyComp:   historyWriter,
		isV4Tail:      isV4Tail,
	}, nil
}

func (h *History) collateETL(ctx context.Context, step kv.Step, vals *etl.Collector) (coll HistoryCollation, err error) {
	if h.SnapshotsDisabled {
		return HistoryCollation{}, nil
	}
	if h.HistoryLargeValues {
		return HistoryCollation{}, fmt.Errorf("%s: collate history from ETL supports only DupSort history", h.FilenameBase)
	}
	defer func() {
		if err != nil {
			coll.Close()
		}
	}()
	coll.historyPath, coll.efHistoryPath = h.vNewFilePath(step, step+1), h.efNewFilePath(step, step+1)
	coll.efBaseTxNum = uint64(step) * h.stepSize
	histComp, err := seg.NewCompressor(ctx, "collate hist "+h.FilenameBase, coll.historyPath, h.dirs.Tmp, h.CompressorCfg.WithValuesOnCompressedPage(0), log.LvlTrace, h.logger)
	if err != nil {
		return coll, fmt.Errorf("create %s history compressor: %w", h.FilenameBase, err)
	}
	coll.historyComp = h.dataWriter(ctx, histComp)
	efComp, err := seg.NewCompressor(ctx, "collate idx "+h.FilenameBase, coll.efHistoryPath, h.dirs.Tmp, h.CompressorCfg, log.LvlTrace, h.logger)
	if err != nil {
		return coll, fmt.Errorf("create %s ef history compressor: %w", h.FilenameBase, err)
	}
	coll.efHistoryComp = h.InvertedIndex.dataWriter(efComp, true)

	var (
		key, histKey, ef []byte
		txNums           []uint64
		seq              multiencseq.SequenceBuilder
	)
	finishKey := func() error {
		if len(txNums) == 0 {
			return nil
		}
		seq.Reset(coll.efBaseTxNum, uint64(len(txNums)), txNums[len(txNums)-1])
		for _, txNum := range txNums {
			seq.AddOffset(txNum)
		}
		seq.Build()
		ef = seq.AppendBytes(ef[:0])
		if _, err := coll.efHistoryComp.Write(key); err != nil {
			return err
		}
		_, err := coll.efHistoryComp.Write(ef)
		return err
	}
	err = vals.Load(nil, "", func(k, v []byte, _ etl.CurrentTableReader, _ etl.LoadNextFunc) error {
		txNum := binary.BigEndian.Uint64(v)
		if !bytes.Equal(k, key) || len(txNums) == 0 {
			if err := finishKey(); err != nil {
				return err
			}
			key, txNums = append(key[:0], k...), txNums[:0]
		} else if last := txNums[len(txNums)-1]; txNum <= last {
			return fmt.Errorf("%s history of %x: txNum %d after %d", h.FilenameBase, k, txNum, last)
		}
		txNums = append(txNums, txNum)
		histKey = historyKey(txNum, key, histKey)
		return coll.historyComp.Add(histKey, v[8:])
	}, etl.TransformArgs{Quit: ctx.Done()})
	if err != nil {
		return coll, err
	}
	if err := finishKey(); err != nil {
		return coll, err
	}
	if err := coll.historyComp.Flush(); err != nil {
		return coll, err
	}
	return coll, nil
}

type HistoryFiles struct {
	historyDecomp   *seg.Decompressor
	historyIdx      *posidx.Index
	efHistoryDecomp *seg.Decompressor
	efHistoryIdx    *recsplit.Index
	efExistence     *existence.Filter
}

// FilePaths returns the on-disk paths of every underlying file in this
// HistoryFiles, made relative to basePath. Skips nil components.
func (sf HistoryFiles) FilePaths(basePath string) []string {
	var out []string
	if sf.historyDecomp != nil {
		out = append(out, relPath(sf.historyDecomp.FilePath(), basePath))
	}
	if sf.historyIdx != nil {
		out = append(out, relPath(sf.historyIdx.FilePath(), basePath))
	}
	if sf.efHistoryDecomp != nil {
		out = append(out, relPath(sf.efHistoryDecomp.FilePath(), basePath))
	}
	if sf.efHistoryIdx != nil {
		out = append(out, relPath(sf.efHistoryIdx.FilePath(), basePath))
	}
	if sf.efExistence != nil {
		out = append(out, relPath(sf.efExistence.FilePath, basePath))
	}
	return out
}

func (sf HistoryFiles) CleanupOnError() {
	if sf.historyDecomp != nil {
		sf.historyDecomp.Close()
	}
	if sf.historyIdx != nil {
		sf.historyIdx.Close()
	}
	if sf.efHistoryDecomp != nil {
		sf.efHistoryDecomp.Close()
	}
	if sf.efHistoryIdx != nil {
		sf.efHistoryIdx.Close()
	}
	if sf.efExistence != nil {
		sf.efExistence.Close()
	}
}

func (h *History) calcVisibleFiles(toTxNum uint64) (visibleFiles, *iiVisible) {
	hv := calcVisibleFiles(h.dirtyFiles, h.Accessors, nil, false, toTxNum)
	hiv := h.InvertedIndex.calcVisibleFiles(toTxNum)
	return hv, hiv
}

// buildFiles performs potentially resource intensive operations of creating
// static files and their indices
func (h *History) buildFiles(ctx context.Context, step kv.Step, collation HistoryCollation, ps *background.ProgressSet) (HistoryFiles, error) {
	if h.SnapshotsDisabled {
		return HistoryFiles{}, nil
	}
	var (
		historyDecomp, efHistoryDecomp *seg.Decompressor
		efHistoryIdx                   *recsplit.Index
		historyIdx                     *posidx.Index

		efExistence *existence.Filter
		closeComp   = true
		err         error
	)

	defer func() {
		if closeComp {
			collation.Close()

			if historyDecomp != nil {
				historyDecomp.Close()
			}
			if historyIdx != nil {
				historyIdx.Close()
			}
			if efHistoryDecomp != nil {
				efHistoryDecomp.Close()
			}
			if efHistoryIdx != nil {
				efHistoryIdx.Close()
			}
			if efExistence != nil {
				efExistence.Close()
			}
		}
	}()

	if h.noFsync {
		collation.historyComp.DisableFsync()
		collation.efHistoryComp.DisableFsync()
	}

	{
		if err = collation.efHistoryComp.Compress(); err != nil {
			return HistoryFiles{}, fmt.Errorf("compress %s .ef history: %w", h.FilenameBase, err)
		}
	}
	{
		if err = collation.historyComp.Compress(); err != nil {
			return HistoryFiles{}, fmt.Errorf("compress %s .v history: %w", h.FilenameBase, err)
		}
	}
	collation.Close()

	efHistoryDecomp, err = seg.NewDecompressor(collation.efHistoryPath)
	if err != nil {
		return HistoryFiles{}, fmt.Errorf("open %s .ef history decompressor: %w", h.FilenameBase, err)
	}
	{
		// v4-tail: accessors land at raw-txN paths matching the data file's
		// name so openDirtyFiles + missedMapAccessors' *ForItem masks
		// resolve them on restart. Step-form accessor next to a v4-form
		// data file would be invisible after restart and block the
		// merger from ever composing the v4 pair.
		efiPath := h.InvertedIndex.efAccessorNewFilePath(step, step+1)
		if collation.isV4Tail {
			efiPath = h.InvertedIndex.efAccessorNewFilePathV4(collation.efBaseTxNum, (uint64(step)+1)*h.stepSize)
		}
		if err := h.InvertedIndex.buildMapAccessorAt(ctx, efiPath, efHistoryDecomp, ps); err != nil {
			return HistoryFiles{}, fmt.Errorf("build %s .ef history idx: %w", h.FilenameBase, err)
		}
		if efHistoryIdx, err = h.InvertedIndex.openHashMapAccessor(efiPath); err != nil {
			return HistoryFiles{}, err
		}
	}

	historyDecomp, err = seg.NewDecompressor(collation.historyPath)
	if err != nil {
		return HistoryFiles{}, fmt.Errorf("open %s v history decompressor: %w", h.FilenameBase, err)
	}

	historyIdxPath := h.vAccessorNewFilePath(step, step+1)
	if collation.isV4Tail {
		historyIdxPath = h.vAccessorNewFilePathV4(collation.efBaseTxNum, (uint64(step)+1)*h.stepSize)
	}
	err = h.buildVI(ctx, historyIdxPath, historyDecomp, efHistoryDecomp, collation.efBaseTxNum, ps)
	if err != nil {
		return HistoryFiles{}, fmt.Errorf("build %s .vi: %w", h.FilenameBase, err)
	}

	if historyIdx, err = posidx.Open(historyIdxPath); err != nil {
		return HistoryFiles{}, fmt.Errorf("open idx: %w", err)
	}
	closeComp = false
	return HistoryFiles{
		historyDecomp:   historyDecomp,
		historyIdx:      historyIdx,
		efHistoryDecomp: efHistoryDecomp,
		efHistoryIdx:    efHistoryIdx,
		efExistence:     efExistence,
	}, nil
}

func (h *History) integrateDirtyFiles(sf HistoryFiles, txNumFrom, txNumTo uint64) retiredFiles {
	if h.SnapshotsDisabled {
		return nil
	}
	if txNumFrom == txNumTo {
		panic(fmt.Sprintf("assert: txNumFrom(%d) == txNumTo(%d)", txNumFrom, txNumTo))
	}
	if sf.historyDecomp == nil {
		return nil // build was skipped — don't overwrite existing dirty files
	}

	retired := h.InvertedIndex.integrateDirtyFiles(InvertedFiles{
		decomp:    sf.efHistoryDecomp,
		index:     sf.efHistoryIdx,
		existence: sf.efExistence,
	}, txNumFrom, txNumTo)

	itemFrom, itemTo := txNumFrom, txNumTo
	if v4From, v4To, err := parseV4VBaseName(filepath.Base(sf.historyDecomp.FilePath())); err == nil {
		itemFrom, itemTo = v4From, v4To
	}

	fi := newFilesItem(itemFrom, itemTo)
	fi.decompressor = sf.historyDecomp
	fi.vAccessor = sf.historyIdx
	return append(retired, h.dirtyFiles.replace(fi)...)
}

func (h *History) dataReader(f *seg.Decompressor) *seg.Reader {
	if !strings.Contains(f.FileName(), ".v") {
		panic("assert: miss-use " + f.FileName())
	}
	return seg.NewReader(f.MakeGetter(), h.Compression)
}

func (h *History) dataWriter(ctx context.Context, f *seg.Compressor) *seg.PagedWriter {
	if !strings.Contains(f.FileName(), ".v") {
		panic("assert: miss-use " + f.FileName())
	}
	return seg.NewPagedWriter(ctx, seg.NewWriter(f, h.Compression), f.GetValuesOnCompressedPage() > 0, h.CompressorCfg.Workers)
}
func (ht *HistoryRoTx) dataReader(f *seg.Decompressor) *seg.Reader { return ht.h.dataReader(f) }
func (ht *HistoryRoTx) dataWriter(ctx context.Context, f *seg.Compressor) *seg.PagedWriter {
	return ht.h.dataWriter(ctx, f)
}

func (h *History) isEmpty(tx kv.Tx) (bool, error) {
	k, err := kv.FirstKey(tx, h.ValuesTable)
	if err != nil {
		return false, err
	}
	k2, err := kv.FirstKey(tx, h.KeysTable)
	if err != nil {
		return false, err
	}
	return k == nil && k2 == nil, nil
}

type HistoryRecord struct {
	TxNum uint64
	Value []byte
}

type HistoryRoTx struct {
	h   *History
	iit *InvertedIndexRoTx

	files        visibleFiles // have no garbage (canDelete=true, overlaps, etc...)
	getters      []*seg.Reader
	pagedGetters []*seg.PagedReader
	stepSize     uint64

	valsC    kv.Cursor
	valsCDup kv.CursorDupSort

	_bufTs []byte
}

func (h *History) beginForTests() *HistoryRoTx {
	hv, hvi := h.calcVisibleFiles(h.dirtyFilesEndTxNumMinimax())
	return h.beginFilesRo(hv, hvi)
}

// BeginFilesRoForDebug is the exported entry point for standalone debug tools
// (cmd/integration) that open a bare History without an Aggregator. Production
// code must go through Aggregator.BeginFilesRo so reads are opened from the
// Aggregator-managed snapshot rather than directly from a standalone History.
func (h *History) BeginFilesRoForDebug() *HistoryRoTx {
	return h.beginForTests()
}

func (h *History) beginFilesRo(files visibleFiles, iv *iiVisible) *HistoryRoTx {
	ht := &HistoryRoTx{}
	h.initFilesRo(ht, &InvertedIndexRoTx{}, files, iv)
	return ht
}

func (h *History) initFilesRo(ht *HistoryRoTx, iit *InvertedIndexRoTx, files visibleFiles, iv *iiVisible) {
	h.InvertedIndex.initFilesRo(iit, iv)
	ht.h = h
	ht.iit = iit
	ht.files = files
	ht.stepSize = h.stepSize
}

func (ht *HistoryRoTx) statelessGetter(i int) *seg.Reader {
	if ht.getters == nil {
		ht.getters = make([]*seg.Reader, len(ht.files))
	}
	if ht.getters[i] == nil {
		ht.getters[i] = ht.dataReader(ht.files[i].src.decompressor)
	}
	return ht.getters[i]
}

// pagedGetter reads one file through its own reader, so a seek keeps the page it decoded: the next seek into the
// same page skips both the read and the decompression.
func (ht *HistoryRoTx) pagedGetter(i, pageSize int) *seg.PagedReader {
	if ht.pagedGetters == nil {
		ht.pagedGetters = make([]*seg.PagedReader, len(ht.files))
	}
	if ht.pagedGetters[i] == nil {
		ht.pagedGetters[i] = seg.NewPagedReader(ht.dataReader(ht.files[i].src.decompressor), pageSize, true)
	}
	return ht.pagedGetters[i]
}

// contiguousEnd is the end of the files before the first gap: history past a gap is not readable.
func contiguousEnd(files visibleFiles) uint64 {
	end, _ := coverageEnd(files)
	return end
}

// coverageEndFrom is coverageEnd for a list read from a frontier. Retirement leaves a file
// that straddles the frontier, so a list may begin at or below it; one that begins above it
// has a gap coverageEnd on its own cannot see, but only where a file entirely below the
// frontier shows the list once reached down there. With no such remnant the range between
// was never held rather than lost: a bounded node bootstraps with its newest file and fills
// forward, so its window reaches below its files until execution has caught up. A zero
// frontier is no policy rather than a frontier at zero: there the list is read as before,
// because nothing says how far retirement got.
func coverageEndFrom(files visibleFiles, frontier uint64) (end uint64, holed bool) {
	read := admittedAbove(files, frontier)
	if len(read) == 0 {
		return frontier, false
	}
	if frontier > 0 && read[0].startTxNum > frontier && len(read) < len(files) {
		return frontier, true
	}
	return coverageEnd(read)
}

// coverageEnd reports where a list's coverage ends, and whether it ends at a hole: a later file
// exists that the coverage does not reach. A list that simply runs out of files is behind, which
// for a list whose files Retire removes, or whose next file spans the cap, is its normal state.
func coverageEnd(files visibleFiles) (end uint64, holed bool) {
	for i, f := range files {
		if i > 0 && f.startTxNum != end {
			return end, true
		}
		end = f.endTxNum
	}
	return end, false
}

func (ht *HistoryRoTx) checkFilesDBGap(tx kv.Tx) error {
	if ht.h.HistoryDisabled || ht.h.SnapshotsDisabled {
		return nil
	}
	prg, err := GetPruneValProgress(tx, []byte(ht.h.ValuesTable))
	if err != nil {
		return err
	}
	frontier := ht.h.readFrontier.Load()
	historyEnd, _ := coverageEndFrom(ht.files, frontier)
	idxEnd, _ := coverageEndFrom(ht.iit.files, frontier)
	if end := min(historyEnd, idxEnd); prg.TxTo > end {
		return fmt.Errorf("gap between snapshot files and DB for history %s: readable files end at txNum %d but the DB was pruned up to %d; if only accessor files are missing, run `erigon snapshots index --datadir <datadir>` to rebuild them, otherwise run `erigon snapshots reset --datadir <datadir>` to reset and rebuild the datadir", ht.h.FilenameBase, end, prg.TxTo)
	}
	return nil
}

func (ht *HistoryRoTx) canPruneUntil(tx kv.Tx, untilTx uint64) (can bool, txTo uint64) {
	minIdxTx, _ := ht.iit.ii.minTxNumInDB(tx)
	maxIdxTx := ht.iit.ii.maxTxNumInDB(tx)

	var pruneInProgress bool
	stat, err := GetPruneValProgress(tx, []byte(ht.h.ValuesTable))
	if err != nil {
		ht.h.logger.Warn("CanPrune GetPruneValProgress error", "err", err)
	} else {
		pruneInProgress = (stat.KeyProgress != prune.Done || stat.ValueProgress != prune.Done) && untilTx == stat.TxTo
	}

	if ht.h.SnapshotsDisabled {
		if ht.h.KeepRecentTxnInDB >= maxIdxTx {
			return false, 0
		}
		txTo = min(maxIdxTx-ht.h.KeepRecentTxnInDB, untilTx) // bound pruning
	} else {
		canPruneIdx := ht.iit.CanPrune(tx, untilTx)
		if !canPruneIdx {
			return false, 0
		}
		txTo = min(ht.files.EndTxNum(), ht.iit.files.EndTxNum(), untilTx)
	}
	minTxDB, _ := ht.h.minTxNumInDB(tx)
	delta := 0.0
	if txTo > minTxDB {
		delta = float64(txTo-minTxDB) / float64(ht.stepSize) // TODO: why this is happening?
	}

	switch ht.h.FilenameBase {
	case "accounts":
		mxPrunableHAcc.Set(delta)
	case "storage":
		mxPrunableHSto.Set(delta)
	case "code":
		mxPrunableHCode.Set(delta)
	case "commitment":
		mxPrunableHComm.Set(delta)
	}

	return minIdxTx < txTo || pruneInProgress, txTo
}

// Prune [txFrom; txTo)
// `force` flag to prune even if canPruneUntil returns false (when Unwind is needed, canPruneUntil always returns false)
// `useProgress` flag to restore and update prune progress.
//   - E.g. Unwind can't use progress, because it's not linear
//     and will wrongly update progress of steps cleaning and could end up with inconsistent history.
func (ht *HistoryRoTx) Prune(ctx context.Context, tx kv.RwTx, txFrom, txTo, limit uint64, forced bool, logEvery *time.Ticker) (*InvertedIndexPruneStat, error) {
	if !forced {
		if ht.files.EndTxNum() > 0 {
			txTo = min(txTo, ht.files.EndTxNum())
		}
		var can bool
		can, txTo = ht.canPruneUntil(tx, txTo)
		if !can {
			return nil, nil
		}
	}
	return ht.prune(ctx, tx, txFrom, txTo, limit, forced, logEvery)
}

func (ht *HistoryRoTx) prune(ctx context.Context, rwTx kv.RwTx, txFrom, txTo, limit uint64, forced bool, logEvery *time.Ticker) (*InvertedIndexPruneStat, error) {
	//fmt.Printf(" pruneH[%s] %t, %d-%d\n", ht.h.filenameBase, ht.CanPruneUntil(rwTx), txFrom, txTo)
	defer func(t time.Time) { mxPruneTookHistory.ObserveDuration(t) }(time.Now())

	var (
		//	seek     = make([]byte, 8, 256)
		valsCDup kv.RwCursorDupSort
		valsC    kv.RwCursor
		valsCP   kv.PseudoDupSortRwCursor
		err      error
		mode     prune.StorageMode
	)

	if !ht.h.HistoryLargeValues {
		valsCDup, err = rwTx.RwCursorDupSort(ht.h.ValuesTable)
		if err != nil {
			return nil, err
		}
		defer valsCDup.Close()
		valsCP = valsCDup
		mode = prune.PrefixValStorageMode
	} else {
		valsC, err = rwTx.RwCursor(ht.h.ValuesTable)
		if err != nil {
			return nil, err
		}
		defer valsC.Close()
		mode = prune.KeyStorageMode

		switch c := valsC.(type) {
		case *mdbx2.MdbxCursor:
			valsCP = &mdbx2.MdbxCursorPseudoDupSort{MdbxCursor: c}
		case *mdbx2.MdbxDupSortCursor:
			valsCP = valsC.(*mdbx2.MdbxDupSortCursor)
		default:
			valsCP = &kv.RwCursorPseudoDupSort{RwCursor: c}
		}
	}

	if !forced && ht.h.SnapshotsDisabled {
		forced = true // or index.CanPrune will return false cuz no snapshots made
	}

	return ht.iit.TableScanningPrune(ctx, rwTx, txFrom, txTo, limit, logEvery, forced, valsCP, &ht.h.ValuesTable, mxPruneSizeHistory, mode)
}

func (ht *HistoryRoTx) Close() {
	if ht.files == nil { // invariant: it's safe to call Close multiple times
		return
	}
	ht.files = nil
	ht.iit.Close()
}

// pairedFile returns the history file built from the given .ef file. A v2 .vi
// is addressed by position in that .ef, so no other file can resolve it.
func (ht *HistoryRoTx) pairedFile(efItem visibleFile) (it visibleFile, ok bool) {
	for i := range ht.files {
		if ht.files[i].startTxNum == efItem.startTxNum && ht.files[i].endTxNum == efItem.endTxNum {
			return ht.files[i], true
		}
	}
	return it, false
}

// vOffset returns the offset in .v of the page holding a value. A v2 .vi is
// addressed by position in the paired .ef; a v1 .vi is a perfect hash over
// txNum+key, still read because read-only consumers cannot rebuild accessors.
func (i *FilesItem) vOffset(keyOrdinal, rank, txNum uint64, key []byte) (uint64, bool) {
	if i.index == nil {
		return i.vAccessor.Get(keyOrdinal, rank)
	}
	if i.index.Empty() { // recsplit Lookup panics without keys
		return 0, false
	}
	var txNumKey [8]byte
	binary.BigEndian.PutUint64(txNumKey[:], txNum)
	return i.index.Reader().Lookup2(txNumKey[:], key)
}

func (ht *HistoryRoTx) getFile(txNum uint64) (it visibleFile, ok bool) {
	for i := 0; i < len(ht.files); i++ {
		if ht.files[i].startTxNum <= txNum && ht.files[i].endTxNum > txNum {
			return ht.files[i], true
		}
	}
	return it, false
}

func (ht *HistoryRoTx) historySeekInFiles(key []byte, txNum uint64) ([]byte, bool, error) {
	// Files list of II and History is different
	// it means II can't return index of file, but can return TxNum which History will use to find own file
	ok, seek, err := ht.iit.seekInFiles(key, txNum)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	return ht.historyValueAt(key, seek, txNum)
}

func (ht *HistoryRoTx) historyValueAt(key []byte, seek iiSeekResult, txNum uint64) ([]byte, bool, error) {
	histTxNum := seek.txNum
	historyItem, ok := ht.pairedFile(ht.iit.files[seek.fileIdx])
	if !ok {
		log.Warn("historySeekInFiles: file not found", "key", key, "txNum", txNum, "histTxNum", histTxNum, "ssize", ht.h.stepSize)
		return nil, false, fmt.Errorf("hist file not found: key=%x, %s.%d-%d", key, ht.h.FilenameBase, histTxNum/ht.h.stepSize, histTxNum/ht.h.stepSize)
	}
	historyKey := ht.encodeTs(histTxNum, key)
	offset, ok := historyItem.src.vOffset(seek.keyOrdinal, seek.rank, histTxNum, key)
	if !ok {
		return nil, false, fmt.Errorf(".vi of %s holds no value for key %x at txNum %d, which %s indexes",
			historyItem.src.decompressor.FileName(), key, histTxNum, ht.iit.files[seek.fileIdx].src.decompressor.FileName())
	}
	compressedPageValuesCount := historyItem.src.decompressor.CompressedPageValuesCount()
	if historyItem.src.decompressor.CompressionFormatVersion() == seg.FileCompressionFormatV0 {
		compressedPageValuesCount = ht.h.HistoryValuesOnCompressedPage
	}
	g := ht.pagedGetter(historyItem.i, compressedPageValuesCount)
	g.Reset(offset)
	v, err := g.GetFromPage(historyKey)
	if err != nil {
		return nil, false, err
	}
	if v == nil {
		return nil, false, fmt.Errorf("page of %s holds no value for key %x at txNum %d", g.FileName(), key, histTxNum)
	}
	if traceGetAsOf == ht.h.FilenameBase {
		fmt.Printf("DomainGetAsOf(%s, %x, %d) -> %s, histTxNum=%d, isNil(v)=%t\n", ht.h.FilenameBase, key, txNum, g.FileName(), histTxNum, v == nil)
	}
	return v, true, nil
}

// HistoryKey encodes a history-entry key as 8-byte big-endian txN prefix
// followed by the raw key. Used as the sort key inside a .v paged
// history file — one entry per (txNum, key) state change, ordered by
// (key, txN) to match the .ef iteration order.
func HistoryKey(txNum uint64, key []byte, buf []byte) []byte {
	return historyKey(txNum, key, buf)
}

func historyKey(txNum uint64, key []byte, buf []byte) []byte {
	if buf == nil || cap(buf) < 8+len(key) {
		buf = make([]byte, 8+len(key))
	}
	buf = buf[:8+len(key)]
	binary.BigEndian.PutUint64(buf, txNum)
	copy(buf[8:], key)
	return buf
}

func (ht *HistoryRoTx) encodeTs(txNum uint64, key []byte) []byte {
	ht._bufTs = historyKey(txNum, key, ht._bufTs)
	return ht._bufTs
}

// HistorySeek searches history for a value of specified key before txNum
// second return value is true if the value is found in the history (even if it is nil)
func (ht *HistoryRoTx) HistorySeek(key []byte, txNum uint64, roTx kv.Tx) ([]byte, bool, error) {
	if !ht.h.Enabled {
		return nil, false, nil
	}

	v, ok, err := ht.historySeekInFiles(key, txNum)
	if err != nil {
		return nil, false, err
	}
	if ok {
		return v, true, nil
	}

	return ht.historySeekInDB(key, txNum, roTx)
}

func (ht *HistoryRoTx) valsCursor(tx kv.Tx) (c kv.Cursor, err error) {
	if ht.valsC != nil {
		return ht.valsC, nil
	}
	ht.valsC, err = tx.Cursor(ht.h.ValuesTable) //nolint:gocritic
	if err != nil {
		return nil, err
	}
	return ht.valsC, nil
}

func (ht *HistoryRoTx) valsCursorDup(tx kv.Tx) (c kv.CursorDupSort, err error) {
	if ht.valsCDup != nil {
		return ht.valsCDup, nil
	}
	ht.valsCDup, err = tx.CursorDupSort(ht.h.ValuesTable) //nolint:gocritic
	if err != nil {
		return nil, err
	}
	return ht.valsCDup, nil
}

func (ht *HistoryRoTx) historySeekInDB(key []byte, txNum uint64, tx kv.Tx) ([]byte, bool, error) {
	if ht.h.HistoryLargeValues {
		c, err := ht.valsCursor(tx)
		if err != nil {
			return nil, false, err
		}
		seek := make([]byte, len(key)+8)
		copy(seek, key)
		binary.BigEndian.PutUint64(seek[len(key):], txNum)

		kAndTxNum, val, err := c.Seek(seek)
		if err != nil {
			return nil, false, err
		}
		if kAndTxNum == nil || !bytes.Equal(kAndTxNum[:len(kAndTxNum)-8], key) {
			return nil, false, nil
		}
		// val == []byte{}, means key was created in this txNum and doesn't exist before.
		return val, true, nil
	}
	c, err := ht.valsCursorDup(tx)
	if err != nil {
		return nil, false, err
	}
	val, err := c.SeekBothRange(key, ht.encodeTs(txNum, nil))
	if err != nil {
		return nil, false, err
	}
	if val == nil {
		return nil, false, nil
	}
	// `val == []byte{}` means key was created in this txNum and doesn't exist before.
	v := val[8:]
	return v, true, nil
}

func (ht *HistoryRoTx) RangeAsOf(ctx context.Context, startTxNum uint64, from, to []byte, asc order.By, limit int, roTx kv.Tx) (stream.KV, error) {
	if !asc {
		panic("implement me")
	}
	hi := &HistoryRangeAsOfFiles{
		from: from, toPrefix: to, limit: kv.Unlim, orderAscend: asc,

		hc:         ht,
		startTxNum: startTxNum,
		ctx:        ctx, logger: ht.h.logger,
	}
	if err := hi.init(ht.iit.files); err != nil {
		hi.Close() // it's responsibility of constructor (our) to close resource on error
		return nil, err
	}

	dbStartTxNum := max(startTxNum, ht.iit.files.EndTxNum())
	dbit := &HistoryRangeAsOfDB{
		largeValues: ht.h.HistoryLargeValues,
		roTx:        roTx,
		valsTable:   ht.h.ValuesTable,
		from:        from, toPrefix: to, limit: kv.Unlim, orderAscend: asc,

		startTxNum: dbStartTxNum,

		ctx: ctx, logger: ht.h.logger,
	}
	binary.BigEndian.PutUint64(dbit.startTxKey[:], dbStartTxNum)
	if err := dbit.advance(); err != nil {
		dbit.Close() // it's responsibility of constructor (our) to close resource on error
		return nil, err
	}

	return stream.UnionKV(hi, dbit, limit), nil
}

func (ht *HistoryRoTx) iterateChangedFrozen(fromTxNum, toTxNum int, asc order.By, limit int) (stream.KV, error) {
	if asc == order.Desc {
		panic("not supported yet")
	}
	if len(ht.iit.files) == 0 {
		return stream.EmptyKV, nil
	}

	if fromTxNum >= 0 && ht.iit.files.EndTxNum() <= uint64(fromTxNum) {
		return stream.EmptyKV, nil
	}

	s := &HistoryChangesIterFiles{
		hc:         ht,
		startTxNum: uint64(max(0, fromTxNum)),
		endTxNum:   toTxNum,
		limit:      limit,
	}
	if fromTxNum >= 0 {
		binary.BigEndian.PutUint64(s.startTxKey[:], uint64(fromTxNum))
	}
	for _, item := range ht.iit.files {
		if fromTxNum >= 0 && item.endTxNum <= uint64(fromTxNum) {
			continue
		}
		if toTxNum >= 0 && item.startTxNum >= uint64(toTxNum) {
			break
		}
		g := ht.iit.dataReader(item.src.decompressor)
		g.Reset(0)
		if g.HasNext() {
			key, _ := g.Next(nil)
			var val []byte
			if g.HasNext() {
				val, _ = g.Next(nil)
			}
			histFileIdx := -1
			if f, ok := ht.pairedFile(item); ok {
				histFileIdx = f.i
			}
			heap.Push(&s.h, &ReconItem{g: g, key: key, val: val, startTxNum: item.startTxNum, endTxNum: item.endTxNum, txNum: item.endTxNum, histFileIdx: histFileIdx})
		}
	}
	if err := s.advance(); err != nil {
		s.Close() // it's responsibility of constructor (our) to close resource on error
		return nil, err
	}
	return s, nil
}

func (ht *HistoryRoTx) iterateChangedRecent(fromTxNum, toTxNum int, asc order.By, limit int, roTx kv.Tx) (stream.KV, error) {
	if asc == order.Desc {
		panic("not supported yet")
	}
	rangeIsInFiles := toTxNum >= 0 && len(ht.iit.files) > 0 && ht.iit.files.EndTxNum() >= uint64(toTxNum)
	if rangeIsInFiles {
		return stream.EmptyKV, nil
	}
	dbFrom := fromTxNum
	if len(ht.iit.files) > 0 {
		dbFrom = max(fromTxNum, int(ht.iit.files.EndTxNum()))
	}
	s := &HistoryChangesIterDB{
		endTxNum:    toTxNum,
		roTx:        roTx,
		largeValues: ht.h.HistoryLargeValues,
		valsTable:   ht.h.ValuesTable,
		limit:       limit,
	}
	if dbFrom >= 0 {
		binary.BigEndian.PutUint64(s.startTxKey[:], uint64(dbFrom))
	}
	if err := s.advance(); err != nil {
		s.Close() // it's responsibility of constructor (our) to close resource on error
		return nil, err
	}
	return s, nil
}

// HistoryRange producing state-patch for Unwind - return state-patch for Unwind: "what keys changed between `[from, to)` and what was their value BEFORE txNum"
func (ht *HistoryRoTx) HistoryRange(fromTxNum, toTxNum int, asc order.By, limit int, roTx kv.Tx) (stream.KV, error) {
	if asc == order.Desc {
		panic("not supported yet")
	}
	itOnFiles, err := ht.iterateChangedFrozen(fromTxNum, toTxNum, asc, limit)
	if err != nil {
		return nil, err
	}
	itOnDB, err := ht.iterateChangedRecent(fromTxNum, toTxNum, asc, limit, roTx)
	if err != nil {
		return nil, err
	}
	return stream.UnionKV(itOnFiles, itOnDB, limit), nil
}

// HistoryKeyTxNumRange returns (key, txNum) pairs for every txNum at which a key changed in [fromTxNum, toTxNum).
// Output is sorted by key ASC. Duplicates across files are not deduplicated.
func (ht *HistoryRoTx) HistoryKeyTxNumRange(fromTxNum, toTxNum int, asc order.By, limit int, roTx kv.Tx) (stream.KU64, error) {
	if asc == order.Desc {
		panic("not supported yet")
	}
	itOnFiles, err := ht.iterateKeyTxNumFrozen(fromTxNum, toTxNum, asc, limit)
	if err != nil {
		return nil, err
	}
	dbFrom := fromTxNum
	if len(ht.iit.files) > 0 {
		dbFrom = max(fromTxNum, int(ht.iit.files.EndTxNum()))
	}
	itOnDB, err := ht.iterateKeyTxNumRecent(dbFrom, toTxNum, asc, limit, roTx)
	if err != nil {
		return nil, err
	}
	return stream.MultisetKU64(itOnFiles, itOnDB, limit), nil
}

// HistoryDump walks every value in the visible files and hands each to dumpTo.
// val is only valid until dumpTo returns: it points into a page buffer the next
// value decodes over.
func (ht *HistoryRoTx) HistoryDump(fromTxNum, toTxNum int, keyToDump *[]byte, dumpTo func(key []byte, txNum uint64, val []byte) error) error {
	if len(ht.iit.files) == 0 {
		return nil
	}

	if fromTxNum >= 0 && ht.iit.files.EndTxNum() <= uint64(fromTxNum) {
		return nil
	}

	var histKeyBuf, pageBuf []byte

	for _, item := range ht.iit.files {
		if fromTxNum >= 0 && item.endTxNum <= uint64(fromTxNum) {
			continue
		}
		if toTxNum >= 0 && item.startTxNum >= uint64(toTxNum) {
			break
		}

		viFile, ok := ht.pairedFile(item)
		if !ok {
			return fmt.Errorf("HistoryDump: no .v file paired with %s", item.src.decompressor.FileName())
		}

		efGetter := ht.iit.dataReader(item.src.decompressor)
		efGetter.Reset(0)

		for keyOrdinal := uint64(0); efGetter.HasNext(); keyOrdinal++ {
			key, _ := efGetter.Next(nil)
			val, _ := efGetter.Next(nil) // encoded EF sequence

			if keyToDump != nil && !bytes.Equal(key, *keyToDump) {
				continue
			}

			seq := multiencseq.ReadMultiEncSeq(item.startTxNum, val)
			ss := seq.Iterator(0)

			for rank := uint64(0); ss.HasNext(); rank++ {
				txNum, _ := ss.Next()

				vOffset, ok := viFile.src.vOffset(keyOrdinal, rank, txNum, key)
				if !ok {
					return fmt.Errorf("HistoryDump: failed to resolve offset in %s for key [%x]", viFile.Fullpath(), key)
				}

				compressedPageValuesCount := viFile.src.decompressor.CompressedPageValuesCount()

				if viFile.src.decompressor.CompressionFormatVersion() == seg.FileCompressionFormatV0 {
					compressedPageValuesCount = ht.h.HistoryValuesOnCompressedPage
				}

				vReader := ht.statelessGetter(viFile.i)
				vReader.Reset(vOffset)

				val, _ := vReader.Next(nil)

				if compressedPageValuesCount > 1 {
					histKeyBuf = historyKey(txNum, key, histKeyBuf)
					val, pageBuf = seg.GetFromPage(histKeyBuf, val, pageBuf, true)
				}

				if err := dumpTo(key, txNum, val); err != nil {
					return err
				}
			}
		}
	}

	return nil
}

func (ht *HistoryRoTx) idxRangeOnDB(key []byte, startTxNum, endTxNum int, asc order.By, limit int, roTx kv.Tx) (stream.U64, error) {
	if ht.h.HistoryLargeValues {
		from := make([]byte, len(key)+8)
		copy(from, key)
		var fromTxNum uint64
		if startTxNum >= 0 {
			fromTxNum = uint64(startTxNum)
		} else if !asc {
			fromTxNum = math.MaxUint64
		}
		binary.BigEndian.PutUint64(from[len(key):], fromTxNum)
		to := bytes.Clone(from)
		switch {
		case endTxNum >= 0:
			binary.BigEndian.PutUint64(to[len(key):], uint64(endTxNum))
		case asc == order.Asc:
			binary.BigEndian.PutUint64(to[len(key):], math.MaxUint64)
		default:
			to = to[:len(key)]
		}
		it, err := roTx.Range(ht.h.ValuesTable, from, to, asc, limit)
		if err != nil {
			return nil, err
		}
		return stream.TransformKV2U64(it, func(k, v []byte) (uint64, error) {
			if len(k) < 8 {
				return 0, fmt.Errorf("unexpected large key length %d", len(k))
			}
			return binary.BigEndian.Uint64(k[len(k)-8:]), nil
		}), nil
	}

	var from, to []byte
	if startTxNum >= 0 {
		from = make([]byte, 8)
		binary.BigEndian.PutUint64(from, uint64(startTxNum))
	}
	if endTxNum >= 0 {
		to = make([]byte, 8)
		binary.BigEndian.PutUint64(to, uint64(endTxNum))
	}
	it, err := roTx.RangeDupSort(ht.h.ValuesTable, key, from, to, asc, limit)
	if err != nil {
		return nil, err
	}
	res := stream.TransformKV2U64(it, func(k, v []byte) (uint64, error) {
		if len(v) < 8 {
			return 0, fmt.Errorf("unexpected small value length %d", len(v))
		}
		return binary.BigEndian.Uint64(v), nil
	})
	if !asc && endTxNum >= 0 {
		// dup values are txNum followed by the previous value, so a non-empty previous value at endTxNum sorts above the
		// 8-byte bound and leaks through the exclusive desc end; there is at most one such entry, and it is the last one
		return stream.FilterU64(res, func(n uint64) bool { return n != uint64(endTxNum) }), nil
	}
	return res, nil
}

func (ht *HistoryRoTx) IdxRange(key []byte, startTxNum, endTxNum int, asc order.By, limit int, roTx kv.Tx) (stream.U64, error) {
	frozenIt, err := ht.iit.iterateRangeOnFiles(key, startTxNum, endTxNum, asc, limit)
	if err != nil {
		return nil, err
	}
	recentIt, err := ht.idxRangeOnDB(key, startTxNum, endTxNum, asc, limit, roTx)
	if err != nil {
		return nil, err
	}
	return stream.Union(frozenIt, recentIt, asc, limit), nil
}

func (ht *HistoryRoTx) DebugHistoryTraceKey(ctx context.Context, key []byte, fromTxNum, toTxNum uint64, roTx kv.Tx) (stream.U64V, error) {
	files := HistoryTraceKeyFiles{
		hc:        ht,
		fromTxNum: fromTxNum,
		toTxNum:   toTxNum,
		key:       key,
		logger:    ht.h.logger,
		ctx:       ctx,
	}
	if err := files.init(); err != nil {
		files.Close()
		return nil, err
	}
	db := HistoryTraceKeyDB{
		largeValues: ht.h.HistoryLargeValues,
		roTx:        roTx,
		valsTable:   ht.h.ValuesTable,
		fromTxNum:   fromTxNum,
		toTxNum:     toTxNum,
		key:         key,

		logger: ht.h.logger,
		ctx:    ctx,
	}
	if err := db.init(); err != nil {
		db.Close()
		return nil, err
	}
	return stream.Union2(&files, &db, order.Asc, kv.Unlim), nil
}
