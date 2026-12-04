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
	"fmt"
	"math"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datastruct/btindex"
	"github.com/erigontech/erigon/db/datastruct/posidx"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/mvcc"
	"github.com/erigontech/erigon/db/recsplit/multiencseq"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/commitment"
)

func (d *Domain) dirtyFilesEndTxNumMinimax() uint64 {
	if d == nil {
		return 0
	}
	// Mode-C v4 bridge: the emit writes a domain .kv at a raw-txN endTxN
	// (mid-step, past the step-aligned history max) without producing a
	// matching history .v/.ef at the same coordinate. The classic
	// min(domain, history) clamp would then clip the v4 back to history's
	// older max and Aggregator.calcVisibleFiles(toTxNum) would drop it
	// (item.endTxN > toTxNum → skip), leaving state reads in the walk
	// window to fall through to pre-window files and mis-price SSTOREs
	// (the 2026-08-06 postfix soak run 3+4 iter 3 mode_b failures).
	//
	// When the domain has a v4 mid-step item past history's max, keep the
	// domain's endTxN. GetAsOf's history-side reads remain served by the
	// older history files for keys touched before the walk window; keys
	// touched IN the window survive in MDBX post-wipe (WipeWritableShadowPast
	// only removes txN > lastTxN), so GetLatest returns them from MDBX;
	// keys not in either fall through to the v4 file, which is now visible.
	// Same-shape reasoning as commit 906f8f3de1's filesCoverBackwardTo
	// bridge for the merge-walk side.
	histMax := d.History.dirtyFilesEndTxNumMinimax()
	if histMax > 0 && d.hasV4ItemPast(histMax) {
		return d.dirtyFiles.EndTxNumMax()
	}
	return d.dirtyFiles.endTxNumMinimax(histMax)
}

// hasV4ItemPast returns true if any dirtyFiles item is v4-shape (raw-txN
// non-step-aligned endTxN) with endTxN > threshold. Used by
// dirtyFilesEndTxNumMinimax to detect the mode-C v4 emit case that
// intentionally advances the domain past history's coverage.
func (d *Domain) hasV4ItemPast(threshold uint64) bool {
	found := false
	d.dirtyFiles.Scan(func(item *FilesItem) bool {
		if item.endTxNum > threshold && item.IsRawTxN(d.stepSize) {
			found = true
			return false
		}
		return true
	})
	return found
}

func (ii *InvertedIndex) dirtyFilesEndTxNumMinimax() uint64 {
	return ii.dirtyFiles.EndTxNumMax()
}

func (h *History) dirtyFilesEndTxNumMinimax() uint64 {
	if h.SnapshotsDisabled {
		return math.MaxUint64
	}
	return h.dirtyFiles.endTxNumMinimax(h.InvertedIndex.dirtyFilesEndTxNumMinimax())
}

type DomainRanges struct {
	name    kv.Domain
	values  MergeRange
	history HistoryRanges
	aggStep uint64
}

func NewDomainRanges(name kv.Domain, values MergeRange, history HistoryRanges, aggStep uint64) DomainRanges {
	return DomainRanges{name: name, values: values, history: history, aggStep: aggStep}
}

func (r DomainRanges) String() string {
	var b strings.Builder
	if r.values.needMerge {
		b.WriteString(r.values.String("val", r.aggStep))
	}
	if r.history.any() {
		if b.Len() > 0 {
			b.WriteString(", ")
		}
		b.WriteString(r.history.String(r.aggStep))
	}
	return b.String()
}

func (r DomainRanges) any() bool { return r.values.needMerge || r.history.any() }

func (ht *HistoryRoTx) FirstStepNotInFiles() kv.Step {
	return kv.Step(ht.files.EndTxNum() / ht.stepSize)
}

func (iit *InvertedIndexRoTx) FirstStepNotInFiles() kv.Step {
	return kv.Step(iit.files.EndTxNum() / iit.stepSize)
}

// calculateMergeStartTxNum returns the txNum where the maximally possible
// merge ending at endTxNum would start. The rightmost set bit of
// endTxNum/stepSize gives the largest power-of-two step range aligned to
// that step; maxSpan caps it.
func calculateMergeStartTxNum(endTxNum, stepSize, maxSpan uint64) uint64 {
	endStep := kv.Step(endTxNum / stepSize)
	spanStep := endStep & -endStep // Extract rightmost bit in the binary representation of endStep, this corresponds to size of maximally possible merge ending at endStep
	span := min(spanStep.ToTxNum(stepSize), maxSpan)
	return endTxNum - span
}

// findMergeRangeInFiles scans files (sorted by endTxNum ascending) and returns
// the maximally aligned merge range whose endTxNum <= maxEndTxNum. Smaller files
// inside an already-selected span are skipped — the outer merge will absorb them.
//
// maxEndTxNum is the synchronization frontier set by AggregatorRoTx.findMergeRange:
// min visible EndTxNum across kv.StateDomains, optionally tightened to keep
// Accounts/Storage/Commitment domain frontiers aligned. Files past it aren't yet
// merge candidates — going further would let one entity drift ahead of the others.
//
// When the natural start (endTxNum minus the largest power-of-two step span)
// falls strictly inside an existing visible file, the window is clipped so its
// from aligns with that file's endTxNum boundary. Without this clip, on
// non-power-of-2 step layouts (e.g. after a step-size rebase) the algorithm
// would propose windows straddling an existing file, producing misnamed merged
// files and/or overlapping coverage. See #20878.
//
// When superSetCheck is true (history & inverted index), a file matching the
// candidate's from and reaching at least its to replaces the candidate's bounds
// but resets needMerge to false, letting later smaller-but-still-mergeable files
// take over.
func findMergeRangeInFiles(files visibleFiles, stepSize, maxEndTxNum, maxSpan uint64, superSetCheck bool) MergeRange {
	// Positive v4 detection first. A step whose v4 files tile it end to
	// end is a mergeable single-step range whose union is the standard
	// step-aligned output. Fire it before the wider-merge algorithm so
	// the aggregator consolidates it; subsequent scheduling cycles pick
	// up the freshly-consolidated file for any wider merge.
	if tiled, ok := v4TiledStepMergeRange(files, stepSize, maxEndTxNum); ok {
		return tiled
	}

	var r MergeRange
	for i, item := range files {
		if item.endTxNum > maxEndTxNum {
			continue
		}
		start := clipMergeStartToFileBoundary(files, calculateMergeStartTxNum(item.endTxNum, stepSize, maxSpan))
		if superSetCheck && r.from == item.startTxNum && item.endTxNum >= r.to {
			r.needMerge = false
			r.from = start
			r.to = item.endTxNum
			continue
		}
		if start >= item.startTxNum {
			continue
		}
		if !filesCoverBackwardTo(files, i, start, stepSize) {
			continue
		}
		if rangeContainsV4Item(files, start, item.endTxNum, stepSize) {
			// v4 boundary file (mid-step endTxN) inside the proposed
			// range. Merger would write a wider file whose advertised
			// range spans the full step but whose content is a
			// mix of v4's pre-target snapshot + earlier files —
			// misrepresenting the file's true horizon. Skip until
			// retire consumes v4 into a step-aligned .kv (see
			// Aggregator.subsumedV4ItemsForStepLocked); merge is free
			// to fire on the resulting step-aligned files afterwards.
			continue
		}
		if r.needMerge && start > r.from {
			continue
		}
		r.needMerge = true
		r.from = start
		r.to = item.endTxNum
	}
	return r
}

// v4TiledStepMergeRange scans files for the first step whose v4 files
// tile it end to end, and returns that step's aligned range so the merge
// scheduler consolidates them into a standard step-aligned file.
// Bounded by maxEndTxNum — a step whose end exceeds the frontier isn't
// yet a candidate.
//
// A step usually holds two tiles, but a mode-B unwind landing inside one
// adds another, so the walk follows the chain rather than expecting a
// pair. Returns (MergeRange{}, false) when the tiles leave a hole —
// typically because retire hasn't written the closing tail yet.
func v4TiledStepMergeRange(files visibleFiles, stepSize, maxEndTxNum uint64) (MergeRange, bool) {
	for i, f := range files {
		// Opening tile: aligned start, mid-step end.
		if f.startTxNum%stepSize != 0 || f.endTxNum%stepSize == 0 {
			continue
		}
		stepStart := f.startTxNum
		stepEnd := stepStart + stepSize
		if stepEnd > maxEndTxNum {
			continue
		}
		// Files are sorted by endTxNum ascending, so each successive
		// tile sorts after the one it extends.
		covered := f.endTxNum
		for j := i + 1; j < len(files) && covered < stepEnd; j++ {
			g := files[j]
			if g.startTxNum == covered && g.endTxNum <= stepEnd {
				covered = g.endTxNum
			}
		}
		if covered == stepEnd {
			return MergeRange{needMerge: true, from: stepStart, to: stepEnd}, true
		}
	}
	return MergeRange{}, false
}

// rangeContainsV4Item reports whether any file in `files` with an
// endTxNum inside [start, end] is a v4 boundary regen (endTxN not
// step-aligned). Used by findMergeRangeInFiles's merge guard: v4
// items must be consumed by retire (via Domain.stepSourcesForCollate
// + subsumedV4ItemsForStepLocked) before merge is safe to widen.
func rangeContainsV4Item(files visibleFiles, start, end, stepSize uint64) bool {
	for _, f := range files {
		if f.endTxNum <= start || f.endTxNum > end {
			continue
		}
		if f.endTxNum%stepSize != 0 {
			return true
		}
	}
	return false
}

// filesCoverBackwardTo reports whether files[i] plus contiguous earlier
// files reach down to start. `files` is sorted by endTxNum ascending; a
// contiguous run is a suffix f[k], f[k+1], … f[i] where every adjacent
// pair f[j].endTxNum == f[j+1].startTxNum.
//
// Without this check findMergeRangeInFiles would propose a merge whose
// declared range exceeds the union of its input files, and mergeFiles
// would produce an output whose name claims a wider step range than
// its actual data covers. That silent-coverage-mismatch is what the
// buildFiles gap-detection guard (aggregator.go:2350) is trying to
// prevent on the retire side; without this check the same corruption
// slips through on the merge side when retire correctly refused to
// build the earlier steps but left a lone late-step file behind.
// Concrete repro: --prune.mode=minimal leaves only `.287-288.v` after
// retire; calculateMergeStartTxNum would propose {256, 288} → merge
// writes `.256-288.v` containing only the .287-288 content, and every
// subsequent reader (mode-B compute in particular) sees a file whose
// step range lies about its data coverage.
//
// Mode-C v4 bridge: a file whose endTxN is not step-aligned (i.e. mode-C
// boundary regen at a mid-step target) overlaps its per-step successor
// (successor.startTxN falls inside the v4 range). Strict adjacency
// would break the walk at v4 and no merge including v4 would ever be
// proposed → v4 accumulates on disk forever. When the current pair is
// f[j].endTxN not step-aligned AND f[j] straddles coverStart
// (start ≤ coverStart ≤ end), treat it as adjacent and continue the
// walk from f[j].startTxN. Constrained to non-step-aligned endTxN so
// a real gap between legacy step-aligned files is still surfaced (the
// data-corruption case the guard above catches).
func filesCoverBackwardTo(files visibleFiles, i int, start, stepSize uint64) bool {
	coverStart := files[i].startTxNum
	for j := i - 1; j >= 0; j-- {
		f := files[j]
		switch {
		case f.endTxNum == coverStart:
			// strict adjacency (legacy step-aligned chain)
		case f.endTxNum%stepSize != 0 && f.startTxNum <= coverStart && f.endTxNum >= coverStart:
			// mode-C v4 bridge over a real overlap
		default:
			return coverStart <= start
		}
		coverStart = f.startTxNum
		if coverStart <= start {
			return true
		}
	}
	return coverStart <= start
}

// clipMergeStartToFileBoundary bumps start up to the endTxNum of any visible
// file that straddles it (startTxNum < start < endTxNum). visibleFiles are
// non-overlapping, so at most one straddling file can exist; the loop returns
// as soon as it is found. Files are sorted by endTxNum ascending, so the first
// file with endTxNum > start is the only straddler candidate.
func clipMergeStartToFileBoundary(files visibleFiles, start uint64) uint64 {
	if len(files) > 0 && start < files[0].startTxNum { // files below were retired
		return files[0].startTxNum
	}
	for _, f := range files {
		if f.endTxNum <= start {
			continue
		}
		if f.startTxNum < start {
			return f.endTxNum
		}
		return start
	}
	return start
}

// findMergeRange
// make merge determenistic across nodes: even if Node has much small files - do earliest-first merges
// As any other methods of DomainRoTx - it can't see any files overlaps or garbage
//
// domainMaxSpan caps the domain values merge range; historyMaxSpan is forwarded to the history
// (and underlying inverted index) merge. They are passed separately so that the
// --erigondb.domain.steps-in-frozen-file CLI flag can relax the domain cap without affecting
// history/II, which keep using the erigondb.toml stepsInFrozenFile value.
func (dt *DomainRoTx) findMergeRange(maxEndTxNum, domainMaxSpan, maxSpan uint64) DomainRanges {
	r := DomainRanges{
		name:    dt.name,
		aggStep: dt.stepSize,
	}
	r.values = findMergeRangeInFiles(dt.files, dt.stepSize, maxEndTxNum, domainMaxSpan, false)

	// merge History only if nothing to merge in Domain. to minimize amount of Domain files:
	//  - to prioritize blocks execution perf (which needs only LatestState - Domains)
	if !r.any() {
		r.history = dt.ht.findMergeRange(maxEndTxNum, maxSpan)
	}

	return r
}

func (ht *HistoryRoTx) findMergeRange(maxEndTxNum, maxSpan uint64) HistoryRanges {
	var r HistoryRanges
	if dbg.NoMergeHistory() {
		return r
	}
	if dbg.NoDeepMergeHistory() {
		maxSpan = min(maxSpan, 2*ht.stepSize)
	}

	mr := ht.iit.findMergeRange(maxEndTxNum, maxSpan)
	r.index = *mr
	r.history = findMergeRangeInFiles(ht.files, ht.stepSize, maxEndTxNum, maxSpan, true)

	if r.history.needMerge && r.index.needMerge {
		// history is behind idx: then merge only history
		historyIsAhead := r.history.to > r.index.to
		if historyIsAhead {
			r.history = MergeRange{}
			return r
		}

		historyIsBehind := r.history.to < r.index.to
		if historyIsBehind {
			r.index = MergeRange{}
			return r
		}
	}
	return r
}

// 0-1,1-2,2-3,3-4: allow merge 0-4
// 0-2,2-3,3-4: allow merge 0-4
// 0-2,2-4: allow merge 0-4
//
// 0-1,1-2,2-3: allow merge 0-2
//
// 0-2,2-3: nothing to merge
func (iit *InvertedIndexRoTx) findMergeRange(maxEndTxNum, maxSpan uint64) *MergeRange {
	if dbg.NoDeepMergeHistory() {
		maxSpan = min(maxSpan, 2*iit.stepSize)
	}
	mr := findMergeRangeInFiles(iit.files, iit.stepSize, maxEndTxNum, maxSpan, true)
	mr.name = iit.name.String()
	if mr.needMerge && mr.from == mr.to {
		panic(fmt.Sprintf("assert: startTxNum(%d) == endTxNum(%d)", mr.from, mr.to))
	}
	return &mr
}

type HistoryRanges struct {
	history MergeRange
	index   MergeRange
}

func NewHistoryRanges(history MergeRange, index MergeRange) HistoryRanges {
	return HistoryRanges{history: history, index: index}
}

func (r HistoryRanges) String(aggStep uint64) string {
	var str strings.Builder
	if r.history.needMerge {
		str.WriteString(r.history.String("hist", aggStep))
	}
	if r.index.needMerge {
		if str.Len() > 0 {
			str.WriteString(", ")
		}
		str.WriteString(r.index.String("idx", aggStep))
	}
	return str.String()
}

func (r HistoryRanges) any() bool {
	return r.history.needMerge || r.index.needMerge
}

// staticFilesInRange returns list of static files with txNum in specified range [startTxNum; endTxNum)
// files are in the descending order of endTxNum
func (dt *DomainRoTx) staticFilesInRange(r DomainRanges) (valuesFiles, indexFiles, historyFiles []*FilesItem) {
	if r.history.any() {
		var err error
		indexFiles, historyFiles, err = dt.ht.staticFilesInRange(r.history)
		if err != nil {
			panic(err)
		}
	}
	if r.values.needMerge {
		for _, item := range dt.files {
			if item.startTxNum < r.values.from {
				continue
			}
			if item.endTxNum > r.values.to {
				break
			}
			valuesFiles = append(valuesFiles, item.src)
		}
		for _, f := range valuesFiles {
			if f == nil {
				panic("must not happen")
			}
		}
	}
	return
}

func (iit *InvertedIndexRoTx) staticFilesInRange(startTxNum, endTxNum uint64) []*FilesItem {
	files := make([]*FilesItem, 0, len(iit.files))

	for _, item := range iit.files {
		if item.startTxNum < startTxNum {
			continue
		}
		if item.endTxNum > endTxNum {
			break
		}
		files = append(files, item.src)
	}
	for _, f := range files {
		if f == nil {
			panic("must not happen")
		}
	}

	return files
}

func (ht *HistoryRoTx) staticFilesInRange(r HistoryRanges) (indexFiles, historyFiles []*FilesItem, err error) {
	if !r.history.needMerge && r.index.needMerge {
		indexFiles = ht.iit.staticFilesInRange(r.index.from, r.index.to)
		return indexFiles, historyFiles, nil
	}

	if r.history.needMerge {
		prevEnd := r.history.from
		for _, item := range ht.files {
			if item.startTxNum < r.history.from {
				continue
			}
			if item.endTxNum > r.history.to {
				break
			}
			if item.startTxNum != prevEnd {
				return nil, nil, fmt.Errorf("History.staticFilesInRange: gap in source files for merge range [%d,%d): file ending at %d is followed by %s starting at %d", r.history.from, r.history.to, prevEnd, ht.h.FilenameBase, item.startTxNum)
			}
			prevEnd = item.endTxNum

			historyFiles = append(historyFiles, item.src)

			found := false
			for _, iiItem := range ht.iit.files {
				if iiItem.startTxNum == item.startTxNum && iiItem.endTxNum == item.endTxNum {
					indexFiles = append(indexFiles, iiItem.src)
					found = true
					break
				}
			}
			if found {
				continue
			}

			walkErr := fmt.Errorf("History.staticFilesInRange: required file not found: %s-%s.%d-%d.efi", ht.h.InvertedIndex.FileVersion.AccessorEFI.String(), ht.h.FilenameBase, item.startTxNum/ht.stepSize, item.endTxNum/ht.stepSize)
			return nil, nil, walkErr
		}

		if prevEnd != r.history.to {
			return nil, nil, fmt.Errorf("History.staticFilesInRange: %s source files end at %d before merge range [%d,%d)", ht.h.FilenameBase, prevEnd, r.history.from, r.history.to)
		}

		for _, f := range historyFiles {
			if f == nil {
				panic("must not happen")
			}
		}
		if r.index.needMerge && len(indexFiles) != len(historyFiles) {
			var sIdx, sHist []string
			for _, f := range indexFiles {
				if f.index != nil {
					_, fName := filepath.Split(f.index.FilePath())
					sIdx = append(sIdx, fmt.Sprintf("%+v", fName))
				}
			}
			for _, f := range historyFiles {
				if f.decompressor != nil {
					_, fName := filepath.Split(f.decompressor.FilePath())
					sHist = append(sHist, fmt.Sprintf("%+v", fName))
				}
			}
			log.Warn("[snapshots] something wrong with files for merge", "idx", strings.Join(sIdx, ","), "hist", strings.Join(sHist, ","))
		}
	}
	return
}

type valueTransformer func(val []byte, startTxNum, endTxNum uint64) ([]byte, error)

const DomainMinStepsToCompress = 16

func (dt *DomainRoTx) mergeFiles(ctx context.Context, domainFiles, indexFiles, historyFiles []*FilesItem, r DomainRanges, vt valueTransformer, seqReadahead bool, ps *background.ProgressSet) (_, _, _ *FilesItem, err error) {
	if !r.any() {
		return nil, nil, nil, nil
	}
	defer func() {
		// Merge is background operation. It must not crush application.
		// Convert panic to error.
		if rec := recover(); rec != nil {
			err = fmt.Errorf("[snapshots] background mergeFiles: domain=%s, %s, %s, %s", dt.name, r.String(), rec, dbg.Stack())
		}
	}()

	closeFiles := true
	var valuesIn, indexIn, historyIn *FilesItem
	defer func() {
		if closeFiles {
			historyIn.closeFilesAndRemove()
			indexIn.closeFilesAndRemove()
		}
	}()
	if indexIn, historyIn, err = dt.ht.mergeFiles(ctx, indexFiles, historyFiles, r.history, ps); err != nil {
		return nil, nil, nil, err
	}

	if !r.values.needMerge {
		closeFiles = false
		return valuesIn, indexIn, historyIn, nil
	}

	fromStep, toStep := kv.Step(r.values.from/r.aggStep), kv.Step(r.values.to/r.aggStep)
	kvFilePath := dt.d.kvNewFilePath(fromStep, toStep)
	var kvWriter *seg.Writer
	defer func() {
		if closeFiles {
			if kvWriter != nil {
				kvWriter.Close()
			}
			// Completed commitment files may still reference this output.
			valuesIn.closeFiles()
		}
	}()

	kvFile, err := seg.NewCompressor(ctx, "merge domain "+dt.d.FilenameBase, kvFilePath, dt.d.dirs.Tmp, dt.d.CompressCfg, log.LvlTrace, dt.d.logger)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("merge %s compressor: %w", dt.d.FilenameBase, err)
	}

	forceNoCompress := toStep-fromStep < DomainMinStepsToCompress
	kvWriter = dt.dataWriter(kvFile, forceNoCompress)
	if dt.d.noFsync {
		kvWriter.DisableFsync()
	}

	cnt := 0
	for _, item := range domainFiles {
		cnt += item.decompressor.Count()
	}

	p := ps.AddNew("merge "+path.Base(kvFilePath), uint64(cnt))
	defer ps.Delete(p)

	var cp CursorHeap
	heap.Init(&cp)
	// the getters go into cp and outlive the loop, so the views close with the merge
	var views seg.SequentialViews
	defer func() { views.Close() }()
	for _, item := range domainFiles {
		var g *seg.Reader
		if seqReadahead {
			view, err := item.decompressor.OpenSequentialView()
			if err != nil {
				return nil, nil, nil, err
			}
			views = append(views, view)
			g = seg.NewReader(view.MakeGetter(), dt.d.Compression)
		} else {
			g = seg.NewReader(item.decompressor.MakeGetter(), dt.d.Compression)
		}
		g.Reset(0)
		if g.HasNext() {
			key, _ := g.Next(nil)
			val, _ := g.Next(nil)
			heap.Push(&cp, &CursorItem{
				t:          FILE_CURSOR,
				kvReader:   g,
				key:        key,
				val:        val,
				startTxNum: item.startTxNum,
				endTxNum:   item.endTxNum,
				reverse:    true,
			})
		}
	}
	// In the loop below, the pair `keyBuf=>valBuf` is always 1 item behind `lastKey=>lastVal`.
	// `lastKey` and `lastVal` are taken from the top of the multi-way merge (assisted by the CursorHeap cp), but not processed right away
	// instead, the pair from the previous iteration is processed first - `keyBuf=>valBuf`. After that, `keyBuf` and `valBuf` are assigned
	// to `lastKey` and `lastVal` correspondingly, and the next step of multi-way merge happens. Therefore, after the multi-way merge loop
	// (when CursorHeap cp is empty), there is a need to process the last pair `keyBuf=>valBuf`, because it was one step behind
	var keyBuf, valBuf []byte
	var lastKey, lastVal []byte
	var keyFileStartTxNum, keyFileEndTxNum uint64
	i := uint64(0)
	for cp.Len() > 0 {
		lastKey = append(lastKey[:0], cp[0].key...)
		lastVal = append(lastVal[:0], cp[0].val...)
		lastFileStartTxNum, lastFileEndTxNum := cp[0].startTxNum, cp[0].endTxNum
		// Advance all the items that have this key (including the top)
		for cp.Len() > 0 && bytes.Equal(cp[0].key, lastKey) {
			i++
			ci1 := heap.Pop(&cp).(*CursorItem)
			if ci1.kvReader.HasNext() {
				ci1.key, _ = ci1.kvReader.Next(ci1.key[:0])
				ci1.val, _ = ci1.kvReader.Next(ci1.val[:0])
				heap.Push(&cp, ci1)
			}
		}

		// For the rest of types, empty value means deletion
		deleted := r.values.from == 0 && len(lastVal) == 0
		if deleted {
			continue
		}
		if keyBuf != nil {
			if vt != nil {
				if !commitment.IsCommitmentStateKey(keyBuf) { // no replacement for state key
					valBufRet, err := vt(valBuf, keyFileStartTxNum, keyFileEndTxNum)
					if err != nil {
						return nil, nil, nil, fmt.Errorf("merge: valTransform failed: %w", err)
					}
					valBuf = append(valBuf[:0], valBufRet...)
				}
			}
			if _, err = kvWriter.Write(keyBuf); err != nil {
				return nil, nil, nil, err
			}
			if _, err = kvWriter.Write(valBuf); err != nil {
				return nil, nil, nil, err
			}
		}
		keyBuf = append(keyBuf[:0], lastKey...)
		valBuf = append(valBuf[:0], lastVal...)
		keyFileStartTxNum, keyFileEndTxNum = lastFileStartTxNum, lastFileEndTxNum
		p.Processed.Store(i)
	}
	if keyBuf != nil {
		if vt != nil {
			if !commitment.IsCommitmentStateKey(keyBuf) { // no replacement for state key
				valBufRet, err := vt(valBuf, keyFileStartTxNum, keyFileEndTxNum)
				if err != nil {
					return nil, nil, nil, fmt.Errorf("merge: valTransform failed: %w", err)
				}
				valBuf = append(valBuf[:0], valBufRet...)
			}
		}
		if _, err = kvWriter.Write(keyBuf); err != nil {
			return nil, nil, nil, err
		}
		if _, err = kvWriter.Write(valBuf); err != nil {
			return nil, nil, nil, err
		}
	}

	if err := kvWriter.Compress(); err != nil {
		return nil, nil, nil, err
	}
	kvWriter.Close()
	kvWriter = nil
	ps.Delete(p)

	valuesIn = newFilesItem(r.values.from, r.values.to)
	valuesIn.version, _ = version.ParseVersion(filepath.Base(kvFilePath))
	if valuesIn.decompressor, err = seg.NewDecompressor(kvFilePath); err != nil {
		return nil, nil, nil, fmt.Errorf("merge %s decompressor [%d-%d]: %w", dt.d.FilenameBase, r.values.from, r.values.to, err)
	}

	accessorPaths := dt.d.accessorPathsForStep(fromStep, toStep)
	staged, err := dt.d.buildAccessorSet(ctx, accessorPaths, valuesIn.decompressor, ps)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("merge %s accessors [%d-%d]: %w", dt.d.FilenameBase, r.values.from, r.values.to, err)
	}
	if err = staged.Publish(); err != nil {
		return nil, nil, nil, fmt.Errorf("merge %s publish accessors [%d-%d]: %w", dt.d.FilenameBase, r.values.from, r.values.to, err)
	}

	if dt.d.Accessors.Has(statecfg.AccessorBTree) {
		btPath := dt.d.kvBtAccessorNewFilePath(fromStep, toStep)
		kveiPath := dt.d.kvExistenceIdxNewFilePath(fromStep, toStep)
		budget := dt.d.btBudget
		var inputs []*btindex.BtIndex
		if budget != nil {
			// The merged index replaces the inputs; their bytes leave the budget when they close.
			for _, item := range domainFiles {
				inputs = append(inputs, item.bindex)
			}
			budget.setRetiring(inputs, true)
			defer func() {
				if err != nil {
					budget.setRetiring(inputs, false)
				}
			}()
		}
		valuesIn.bindex, err = dt.d.buildBtIndex(btPath, kveiPath, dt.dataReader(valuesIn.decompressor), *dt.salt, ps)
		if err == nil && budget != nil {
			// Closing a merged index that was never integrated (another domain's merge failed) gives its inputs
			// back; after integration the inputs close first and this does nothing.
			valuesIn.bindex.OnClose(func() { budget.setRetiring(inputs, false) })
		}
		if err != nil {
			return nil, nil, nil, fmt.Errorf("merge %s btindex [%d-%d]: %w", dt.d.FilenameBase, r.values.from, r.values.to, err)
		}
	}
	if dt.d.Accessors.Has(statecfg.AccessorHashMap) {
		if valuesIn.index, err = dt.d.openHashMapAccessor(accessorPaths.kvi); err != nil {
			return nil, nil, nil, fmt.Errorf("merge %s buildHashMapAccessor [%d-%d]: %w", dt.d.FilenameBase, r.values.from, r.values.to, err)
		}
	}

	if dt.d.Accessors.Has(statecfg.AccessorExistence) {
		bloomIndexPath := accessorPaths.kvei
		exists, err := dir.FileExist(bloomIndexPath)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("merge %s FileExist err [%d-%d]: %w", dt.d.FilenameBase, r.values.from, r.values.to, err)
		}
		if exists {
			valuesIn.existence, err = dt.d.openExistenceFilter(bloomIndexPath)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("merge %s existence [%d-%d]: %w", dt.d.FilenameBase, r.values.from, r.values.to, err)
			}
		}
	}

	closeFiles = false
	return valuesIn, indexIn, historyIn, nil
}

func (iit *InvertedIndexRoTx) mergeFiles(ctx context.Context, files []*FilesItem, startTxNum, endTxNum uint64, ps *background.ProgressSet) (*FilesItem, error) {
	if startTxNum == endTxNum {
		panic(fmt.Sprintf("assert: startTxNum(%d) == endTxNum(%d)", startTxNum, endTxNum))
	}

	var outItem *FilesItem
	var comp *seg.Compressor
	var decomp *seg.Decompressor
	var err error
	closeItem := true
	defer func() {
		if closeItem {
			if comp != nil {
				comp.Close()
			}
			if decomp != nil {
				decomp.Close()
			}
			if outItem != nil {
				outItem.closeFilesAndRemove()
			}
		}
	}()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	fromStep, toStep := kv.Step(startTxNum/iit.stepSize), kv.Step(endTxNum/iit.stepSize)

	datPath := iit.ii.efNewFilePath(fromStep, toStep)
	if comp, err = seg.NewCompressor(ctx, iit.ii.FilenameBase+".ii.merge", datPath, iit.ii.dirs.Tmp, iit.ii.CompressorCfg, log.LvlTrace, iit.ii.logger); err != nil {
		return nil, fmt.Errorf("merge %s inverted index compressor: %w", iit.ii.FilenameBase, err)
	}
	if iit.ii.noFsync {
		comp.DisableFsync()
	}

	write := iit.dataWriter(comp, false)

	cnt := 0
	for _, item := range files {
		cnt += item.decompressor.Count()
	}
	p := ps.AddNew(path.Base(datPath), uint64(cnt))
	defer ps.Delete(p)

	var cp CursorHeap
	heap.Init(&cp)

	var views seg.SequentialViews
	defer func() { views.Close() }()
	for _, item := range files {
		view, err := item.decompressor.OpenSequentialView()
		if err != nil {
			return nil, err
		}
		views = append(views, view)
		g := seg.NewReader(view.MakeGetter(), iit.ii.Compression)
		g.Reset(0)
		if g.HasNext() {
			key, _ := g.Next(nil)
			val, _ := g.Next(nil)
			//fmt.Printf("heap push %s [%d] %x\n", item.decompressor.FilePath(), item.endTxNum, key)
			heap.Push(&cp, &CursorItem{
				t:          FILE_CURSOR,
				kvReader:   g,
				key:        key,
				val:        val,
				startTxNum: item.startTxNum,
				endTxNum:   item.endTxNum,
				reverse:    true,
			})
		}
	}

	var lastKey, lastVal []byte
	var seqReader multiencseq.SequenceReader
	var builder multiencseq.SequenceBuilder
	// sameKeyItems collects all heap items sharing the current key; reused across iterations.
	var sameKeyItems []*CursorItem
	// mergeBaseNums and mergeSeqs hold the per-item inputs for MergeSorted in ascending txNum order.
	var mergeBaseNums []uint64
	var mergeSeqs [][]byte
	i := uint64(0)
	for cp.Len() > 0 {
		lastKey = append(lastKey[:0], cp[0].key...)

		// Collect all items sharing this key. The heap orders same-key items by
		// descending endTxNum (reverse=true), so sameKeyItems[0] has the highest range.
		sameKeyItems = sameKeyItems[:0]
		for cp.Len() > 0 && bytes.Equal(cp[0].key, lastKey) {
			sameKeyItems = append(sameKeyItems, heap.Pop(&cp).(*CursorItem))
		}

		// Reverse to ascending txNum order (heap gives descending), then build MergeSorted inputs.
		slices.Reverse(sameKeyItems)
		mergeBaseNums = mergeBaseNums[:0]
		mergeSeqs = mergeSeqs[:0]
		for _, ci := range sameKeyItems {
			mergeBaseNums = append(mergeBaseNums, ci.startTxNum)
			mergeSeqs = append(mergeSeqs, ci.val)
		}

		// Merge all sequences for this key in a single pass (O(N·C), one EF allocation).
		if err := builder.MergeSorted(&seqReader, startTxNum, mergeBaseNums, mergeSeqs); err != nil {
			return nil, err
		}
		for i := range mergeSeqs { // allow for GC
			mergeSeqs[i] = nil
		}
		lastVal = builder.AppendBytes(lastVal[:0])

		if _, err = write.Write(lastKey); err != nil {
			return nil, err
		}
		if _, err = write.Write(lastVal); err != nil {
			return nil, err
		}
		lastVal = lastVal[:0]

		// Advance each item's reader and return non-exhausted ones to the heap.
		for _, ci := range sameKeyItems {
			if ci.kvReader.HasNext() {
				ci.key, _ = ci.kvReader.Next(ci.key[:0])
				ci.val, _ = ci.kvReader.Next(ci.val[:0])
				i += 2
				heap.Push(&cp, ci)
			}
		}
		if i%1024 == 0 {
			p.Processed.Store(i)
		}
	}
	if err := write.Compress(); err != nil {
		return nil, err
	}
	comp.Close()
	comp = nil

	outItem = newFilesItem(startTxNum, endTxNum)
	if outItem.decompressor, err = seg.NewDecompressor(datPath); err != nil {
		return nil, fmt.Errorf("merge %s decompressor [%d-%d]: %w", iit.ii.FilenameBase, startTxNum, endTxNum, err)
	}
	ps.Delete(p)

	if err := iit.ii.buildMapAccessor(ctx, fromStep, toStep, outItem.decompressor, ps); err != nil {
		return nil, fmt.Errorf("merge %s buildHashMapAccessor [%d-%d]: %w", iit.ii.FilenameBase, startTxNum, endTxNum, err)
	}
	if outItem.index, err = iit.ii.openHashMapAccessor(iit.ii.efAccessorNewFilePath(fromStep, toStep)); err != nil {
		return nil, err
	}

	closeItem = false
	return outItem, nil
}

func (ht *HistoryRoTx) mergeFiles(ctx context.Context, indexFiles, historyFiles []*FilesItem, r HistoryRanges, ps *background.ProgressSet) (*FilesItem, *FilesItem, error) {
	if !r.any() {
		return nil, nil, nil
	}
	var indexIn, historyIn *FilesItem
	var comp *seg.Compressor
	var datPath, idxPath string
	if r.history.needMerge {
		fromStep, toStep := kv.Step(r.history.from/ht.stepSize), kv.Step(r.history.to/ht.stepSize)
		datPath = ht.h.vNewFilePath(fromStep, toStep)
		idxPath = ht.h.vAccessorNewFilePath(fromStep, toStep)
		historyIn = newFilesItem(r.history.from, r.history.to)
	}
	var err error
	closeFiles := true
	defer func() {
		if !closeFiles || !r.history.needMerge {
			return
		}
		if comp != nil {
			comp.Close()
		}
		historyIn.closeFiles()
		indexIn.closeFiles()
		paths := []string{idxPath, datPath}
		if r.index.needMerge {
			fromStep, toStep := kv.Step(r.index.from/ht.stepSize), kv.Step(r.index.to/ht.stepSize)
			paths = append(paths, ht.h.InvertedIndex.efAccessorNewFilePath(fromStep, toStep), ht.h.InvertedIndex.efNewFilePath(fromStep, toStep))
		}
		for _, path := range paths {
			for _, file := range []string{path, path + ".torrent"} {
				if err := dir.RemoveFile(file); err != nil {
					ht.h.logger.Trace("remove after failed merge", "err", err, "file", file)
				}
			}
		}
	}()

	if r.index.needMerge {
		if indexIn, err = ht.iit.mergeFiles(ctx, indexFiles, r.index.from, r.index.to, ps); err != nil {
			return nil, nil, err
		}
	}
	if r.history.needMerge {
		if comp, err = seg.NewCompressor(ctx, "merge hist "+ht.h.FilenameBase, datPath, ht.h.dirs.Tmp, ht.h.CompressorCfg, log.LvlTrace, ht.h.logger); err != nil {
			return nil, nil, fmt.Errorf("merge %s history compressor: %w", ht.h.FilenameBase, err)
		}
		if ht.h.noFsync {
			comp.DisableFsync()
		}

		pagedWr := ht.dataWriter(ctx, comp)

		cnt := 0
		for _, item := range indexFiles {
			cnt += item.decompressor.Count()
		}
		p := ps.AddNew(path.Base(datPath), uint64(cnt/2))
		defer ps.Delete(p)

		var cp CursorHeap
		heap.Init(&cp)
		var views seg.SequentialViews
		defer func() { views.Close() }()
		for _, item := range indexFiles {
			idxView, err := item.decompressor.OpenSequentialView()
			if err != nil {
				return nil, nil, err
			}
			views = append(views, idxView)
			g := seg.NewReader(idxView.MakeGetter(), ht.h.InvertedIndex.Compression)
			g.Reset(0)
			if g.HasNext() {
				var g2 *seg.PagedReader
				for _, hi := range historyFiles { // full-scan, because it's ok to have different amount files. by unclean-shutdown.
					if hi.startTxNum == item.startTxNum && hi.endTxNum == item.endTxNum {
						compressedPageValuesCount := hi.decompressor.CompressedPageValuesCount()

						if hi.decompressor.CompressionFormatVersion() == seg.FileCompressionFormatV0 {
							compressedPageValuesCount = ht.h.HistoryValuesOnCompressedPage
						}

						histView, err := hi.decompressor.OpenSequentialView()
						if err != nil {
							return nil, nil, err
						}
						views = append(views, histView)
						g2 = seg.NewPagedReader(seg.NewReader(histView.MakeGetter(), ht.h.Compression), compressedPageValuesCount, true)
						break
					}
				}
				if g2 == nil {
					panic(fmt.Sprintf("for file: %s, not found corresponding file to merge", g.FileName()))
				}
				key, _ := g.Next(nil)
				val, _ := g.Next(nil)
				heap.Push(&cp, &CursorItem{
					t:          FILE_CURSOR,
					kvReader:   g,
					hist:       g2,
					key:        key,
					val:        val,
					startTxNum: item.startTxNum,
					endTxNum:   item.endTxNum,
					reverse:    false,
				})
			}
		}
		// In the loop below, the pair `keyBuf=>valBuf` is always 1 item behind `lastKey=>lastVal`.
		// `lastKey` and `lastVal` are taken from the top of the multi-way merge (assisted by the CursorHeap cp), but not processed right away
		// instead, the pair from the previous iteration is processed first - `keyBuf=>valBuf`. After that, `keyBuf` and `valBuf` are assigned
		// to `lastKey` and `lastVal` correspondingly, and the next step of multi-way merge happens. Therefore, after the multi-way merge loop
		// (when CursorHeap cp is empty), there is a need to process the last pair `keyBuf=>valBuf`, because it was one step behind
		var lastKey, valBuf, histKeyBuf []byte
		var seq multiencseq.SequenceReader
		var ss multiencseq.SequenceIterator
		for cp.Len() > 0 {
			lastKey = append(lastKey[:0], cp[0].key...)
			// Advance all the items that have this key (including the top)
			for cp.Len() > 0 && bytes.Equal(cp[0].key, lastKey) {
				ci1 := heap.Pop(&cp).(*CursorItem)

				seq.Reset(ci1.startTxNum, ci1.val)
				ss.Reset(&seq, 0)

				for ss.HasNext() {
					txNum, err := ss.Next()
					if err != nil {
						panic(fmt.Sprintf("failed to extract txNum from ef. File: %s Key: %x", ci1.kvReader.FileName(), ci1.key))
					}

					if !ci1.hist.HasNext() {
						panic(fmt.Errorf("assert: no value??? %s, txNum=%d, lastKey=%x, ci1.key=%x", ci1.hist.FileName(), txNum, lastKey, ci1.key))
					}

					var v []byte
					_, v, valBuf, _ = ci1.hist.Next2(valBuf[:0]) // key from .v file can be empty if file is not compressed -> need to be built from txNum + key

					histKeyBuf = historyKey(txNum, ci1.key, histKeyBuf)

					if err := pagedWr.Add(histKeyBuf, v); err != nil {
						return nil, nil, err
					}
				}

				// fmt.Printf("fput '%x'->%x\n", lastKey, ci1.val)
				p.Processed.Add(1)
				if ci1.kvReader.HasNext() {
					ci1.key, _ = ci1.kvReader.Next(ci1.key[:0])
					ci1.val, _ = ci1.kvReader.Next(ci1.val[:0])
					heap.Push(&cp, ci1)
				}
			}
		}
		if err := pagedWr.Compress(); err != nil {
			return nil, nil, err
		}
		comp.Close()
		comp = nil
		if historyIn.decompressor, err = seg.NewDecompressor(datPath); err != nil {
			return nil, nil, err
		}
		ps.Delete(p)

		if err := ht.h.buildVI(ctx, idxPath, historyIn.decompressor, indexIn.decompressor, indexIn.startTxNum, ps); err != nil {
			return nil, nil, err
		}

		if historyIn.vAccessor, err = posidx.Open(idxPath); err != nil {
			return nil, nil, fmt.Errorf("open %s idx: %w", ht.h.FilenameBase, err)
		}
	}

	closeFiles = false
	return indexIn, historyIn, nil
}

func (d *Domain) integrateMergedDirtyFiles(valuesIn, indexIn, historyIn *FilesItem) retiredFiles {
	retired := d.History.integrateMergedDirtyFiles(indexIn, historyIn)
	return append(retired, d.dirtyFiles.replace(valuesIn)...)
}

func (ii *InvertedIndex) integrateMergedDirtyFiles(in *FilesItem) retiredFiles {
	return ii.dirtyFiles.replace(in)
}

func (h *History) integrateMergedDirtyFiles(indexIn, historyIn *FilesItem) retiredFiles {
	retired := h.InvertedIndex.integrateMergedDirtyFiles(indexIn)
	return append(retired, h.dirtyFiles.replace(historyIn)...)
}

func (dt *DomainRoTx) cleanAfterMerge(mergedValues, mergedIndex, mergedHistory *FilesItem) (deleted []string, retired []*FilesItem) {
	hNames, hRetired := dt.ht.cleanAfterMerge(mergedIndex, mergedHistory)
	deleted = append(deleted, hNames...)
	retired = append(retired, hRetired...)
	outs := dt.garbage(mergedValues)
	for _, out := range outs { // collect file names before files descriptors closed
		deleted = append(deleted, out.SetMemberPaths(dt.d.dirs.Snap)...)
	}
	retired = append(retired, retire(mvcc.RetireReasonMerged, dt.d.dirtyFiles, outs, dt.d.FilenameBase, dt.d.logger)...)
	return deleted, retired
}

// cleanAfterMerge - sometime inverted_index may be already merged, but history not yet. and power-off happening.
// in this case we need keep small files, but when history already merged to `frozen` state - then we can cleanup
// all earlier small files, by mark tem as `canDelete=true`
func (ht *HistoryRoTx) cleanAfterMerge(mergedIndex, mergedHistory *FilesItem) (deleted []string, retired []*FilesItem) {
	iNames, iRetired := ht.iit.cleanAfterMerge(mergedIndex)
	deleted = append(deleted, iNames...)
	retired = append(retired, iRetired...)
	if mergedHistory != nil && mergedHistory.endTxNum == 0 {
		return deleted, retired
	}
	outs := ht.garbage(mergedHistory)
	for _, out := range outs { // collect file names before files descriptors closed
		deleted = append(deleted, out.SetMemberPaths(ht.h.dirs.Snap)...)
	}
	retired = append(retired, retire(mvcc.RetireReasonMerged, ht.h.dirtyFiles, outs, ht.h.FilenameBase, ht.h.logger)...)
	return deleted, retired
}

// cleanAfterMerge - mark all small files before `f` as `canDelete=true`
func (iit *InvertedIndexRoTx) cleanAfterMerge(merged *FilesItem) (deleted []string, retired []*FilesItem) {
	if merged != nil && merged.endTxNum == 0 {
		return deleted, retired
	}
	outs := iit.garbage(merged)
	for _, out := range outs { // collect file names before files descriptors closed
		deleted = append(deleted, out.SetMemberPaths(iit.ii.dirs.Snap)...)
	}
	retired = append(retired, retire(mvcc.RetireReasonMerged, iit.ii.dirtyFiles, outs, iit.ii.FilenameBase, iit.ii.logger)...)
	return deleted, retired
}

// garbage - returns list of garbage files after merge step is done. at startup pass here last frozen file
func (dt *DomainRoTx) garbage(merged *FilesItem) (outs []*FilesItem) {
	var checker func(startTxNum, endTxNum uint64) bool
	dchecker := dt.d.checker
	dname := dt.name
	if dchecker != nil {
		ue := FromDomain(dname)
		checker = func(startTxNum, endTxNum uint64) bool {
			return dchecker.CheckDependentPresent(ue, Any, startTxNum, endTxNum)
		}
	}
	return garbage(dt.d.dirtyFiles, dt.files, merged, checker)
}

// garbage - returns list of garbage files after merge step is done. at startup pass here last frozen file
func (ht *HistoryRoTx) garbage(merged *FilesItem) (outs []*FilesItem) {
	return garbage(ht.h.dirtyFiles, ht.files, merged, nil)
}

func (iit *InvertedIndexRoTx) garbage(merged *FilesItem) (outs []*FilesItem) {
	var checker func(startTxNum, endTxNum uint64) bool
	dchecker := iit.ii.checker

	if dchecker != nil {
		ue := FromII(iit.ii.Name)
		checker = func(startTxNum, endTxNum uint64) bool {
			return dchecker.CheckDependentPresent(ue, Any, startTxNum, endTxNum)
		}
	}
	return garbage(iit.ii.dirtyFiles, iit.files, merged, checker)
}

func garbage(dirtyFiles *DirtyFiles, visibleFiles []visibleFile, merged *FilesItem, checker func(startTxNum, endTxNum uint64) bool) (outs []*FilesItem) {
	// `kill -9` may leave some garbage
	// AggRoTx doesn't have such files, only Agg.files does
	iter := dirtyFiles.Iter()
	defer iter.Release()
	for ok := iter.First(); ok; ok = iter.Next() {
		item := iter.Item()
		if merged == nil {
			if hasCoverVisibleFile(visibleFiles, item) {
				outs = append(outs, item)
			}
			continue
		}
		// this case happens when in previous process run, the merged file was created,
		// but the processed ended before subsumed files could be deleted.
		// delete garbage file only if it's before merged range and it has bigger file (which indexed and visible for user now - using `DomainRoTx`)
		if item.isBefore(merged) && hasCoverVisibleFile(visibleFiles, item) {
			outs = append(outs, item)
			continue
		}

		if item.isProperSubsetOf(merged) {
			if checker == nil || !checker(item.startTxNum, item.endTxNum) {
				// no dependent file is present for item, can delete safely...
				outs = append(outs, item)
			}
		}
	}
	return outs
}

func hasCoverVisibleFile(visibleFiles []visibleFile, item *FilesItem) bool {
	for _, f := range visibleFiles {
		if item.isProperSubsetOf(f.src) {
			return true
		}
	}
	return false
}

type Ranges struct {
	domain        [kv.DomainLen]DomainRanges
	invertedIndex [kv.StandaloneIdxLen]*MergeRange
}

func NewRanges(domain [kv.DomainLen]DomainRanges, invertedIndex [kv.StandaloneIdxLen]*MergeRange) Ranges {
	return Ranges{domain: domain, invertedIndex: invertedIndex}
}

func (r Ranges) String() string {
	ss := []string{}
	for i := range r.domain {
		d := &r.domain[i]
		if d.any() {
			ss = append(ss, fmt.Sprintf("%s(%s)", d.name, d.String()))
		}
	}

	aggStep := r.domain[kv.AccountsDomain].aggStep
	for _, mr := range r.invertedIndex {
		if mr != nil && mr.needMerge {
			ss = append(ss, fmt.Sprintf("%s(%d-%d)", mr.name, mr.from/aggStep, mr.to/aggStep))
		}
	}
	return strings.Join(ss, ", ")
}

func (r Ranges) any() bool {
	for i := range r.domain {
		d := &r.domain[i]
		if d.any() {
			return true
		}
	}
	for _, ii := range r.invertedIndex {
		if ii != nil && ii.needMerge {
			return true
		}
	}
	return false
}

func (r Ranges) anyDomainValues() bool {
	for i := range r.domain {
		d := &r.domain[i]
		if d.values.needMerge {
			return true
		}
	}
	return false
}
