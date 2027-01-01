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

package state

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	btree2 "github.com/tidwall/btree"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datastruct/btindex"
	"github.com/erigontech/erigon/db/datastruct/existence"
	"github.com/erigontech/erigon/db/datastruct/posidx"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/mvcc"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync/fileset"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	snapshotinv "github.com/erigontech/erigon/node/components/storage/snapshot"
)

// filesItem is "dirty" file - means file which can be:
//   - uncomplete
//   - not_indexed
//   - overlaped_by_bigger_file
//   - marked_as_ready_for_delete
//   - can also be "good" file
//
// such files must be hiddend from user (reader), but may be useful for background merging process, etc...
// list of filesItem must be represented as Tree - because they may overlap

// visibleFile - class is used for good/visible files

type DirtyFiles struct {
	btree2.BTreeG[*FilesItem]
}

// setStagingExt marks a member of a set that is written but not yet
// published. The directory sweeps match on a known extension, so a staged
// member is invisible to them until it is renamed into place.
const setStagingExt = ".building"

func stagedPath(final string) string { return final + setStagingExt }

func discardStagedAccessors(finals ...string) {
	for _, f := range finals {
		_ = dir.RemoveFile(stagedPath(f))
	}
}

// accessorPublisher moves an item's finished accessors into place, or discards
// them if the primary they index was retired while they were being written.
type accessorPublisher func(dirtyFiles *DirtyFiles, item *FilesItem, finals ...string) error

func newDirtyFiles() *DirtyFiles {
	return &DirtyFiles{*btree2.NewBTreeGOptions(filesItemLess, btree2.Options{Degree: 128, NoLocks: false})}
}

func (df *DirtyFiles) copy() *DirtyFiles {
	return &DirtyFiles{*df.BTreeG.Copy()}
}

// Replaced files must be retired with the outgoing visible generation, without
// deleting the paths now owned by their replacements.
func (df *DirtyFiles) replace(item *FilesItem) retiredFiles {
	if item == nil {
		return nil
	}
	df.reportStaggered(item)
	previous, replaced := df.Set(item)
	if !replaced || previous == item {
		return nil
	}
	return retiredFiles{previous}
}

func (df *DirtyFiles) CloseItems(items []*FilesItem) {
	for _, item := range items {
		df.Delete(item)
		item.closeFiles()
	}
}

func (df *DirtyFiles) CloseIf(predicate func(*FilesItem) bool) {
	toClose := make([]*FilesItem, 0, df.Len())
	df.Scan(func(item *FilesItem) bool { // can't call .Delete() inside .Scan()
		if predicate(item) {
			toClose = append(toClose, item)
		}
		return true
	})
	for _, item := range toClose {
		df.Delete(item)
		item.closeFiles()
	}
}

func (df *DirtyFiles) MadvNormal() {
	df.Scan(func(f *FilesItem) bool { f.MadvNormal(); return true })
}

func (df *DirtyFiles) DisableReadAhead() {
	df.Scan(func(f *FilesItem) bool { f.DisableReadAhead(); return true })
}

func (df *DirtyFiles) EnableReadAhead() {
	df.Scan(func(f *FilesItem) bool { f.EnableReadAhead(); return true })
}

// reportStaggered names a span published across one already held, which no
// reader rule removes: the set is refused later for a gap naming neither file,
// so this is the last point either can be named.
func (df *DirtyFiles) reportStaggered(item *FilesItem) {
	incoming := item.span()
	var partner *FilesItem
	df.Scan(func(held *FilesItem) bool {
		if held == item || !fileset.Staggered(incoming, held.span()) {
			return true
		}
		partner = held
		return false
	})
	if partner == nil {
		return
	}
	detail := fmt.Sprintf("%s published across %s", itemName(item), itemName(partner))
	if dbg.AssertEnabled {
		panic("assert: " + detail)
	}
	log.Warn("[agg] a staggered pair no cull rule removes", "detail", detail)
}

func (df *DirtyFiles) EndTxNumMax() uint64 {
	if max, ok := df.Max(); ok {
		return max.endTxNum
	}
	return 0
}

// endTxNumMinimax: callers use 0 as "not set yet".
func (df *DirtyFiles) endTxNumMinimax(current uint64) uint64 {
	if max, ok := df.Max(); ok {
		if current == 0 {
			return max.endTxNum
		}
		return min(current, max.endTxNum)
	}
	return current
}

type FilesItem struct {
	decompressor         *seg.Decompressor
	index                *recsplit.Index
	vAccessor            *posidx.Index // v2 .vi; a v1 .vi opens into `index`
	bindex               *btindex.BtIndex
	existence            *existence.Filter
	startTxNum, endTxNum uint64 //[startTxNum, endTxNum)

	// version is the file's parsed on-disk version, used as a per-file regime marker.
	version version.Version

	canDelete atomic.Bool

	// unusableSince is when this file was first seen unusable inside covered
	// range, as UnixNano; zero once it is readable again. A file whose
	// accessor is still being built is unreadable in the same way, and
	// visibility is recomputed on every arrival, so counting recomputes
	// cannot tell a download burst from a file that is stuck.
	unusableSince atomic.Int64
}

func newFilesItem(startTxNum, endTxNum uint64) *FilesItem {
	return &FilesItem{startTxNum: startTxNum, endTxNum: endTxNum}
}

// retiredFiles holds mappings detached from dirtyFiles and awaiting reclamation.
type retiredFiles []*FilesItem

func (i *FilesItem) Segment() *seg.Decompressor { return i.decompressor }

func (i *FilesItem) AccessorIndex() *recsplit.Index { return i.index }

func (i *FilesItem) BtIndex() *btindex.BtIndex { return i.bindex }

func (i *FilesItem) ExistenceFilter() *existence.Filter { return i.existence }
func (i *FilesItem) MadvNormal() {
	i.decompressor.MadvNormal()
	i.index.MadvNormal()
	i.vAccessor.MadvNormal()
	//i.bindex.MadvNormal()
	//i.existence.MadvNormal()
}

func (i *FilesItem) EnableReadAhead() {
	i.decompressor.MadvSequential()
	i.index.MadvSequential()
	i.vAccessor.MadvSequential()
}

func (i *FilesItem) DisableReadAhead() {
	i.decompressor.DisableReadAhead()
	i.index.DisableReadAhead()
	i.vAccessor.DisableReadAhead()
	//i.bindex.DisableReadAhead()
	//i.existence.DisableReadAhead()
}

func (i *FilesItem) Range() (startTxNum, endTxNum uint64) {
	return i.startTxNum, i.endTxNum
}

// warn: check the StepRange method docs for the details on how the step range is calculated.
func (i *FilesItem) StartStep(stepSize uint64) kv.Step {
	return kv.Step(i.startTxNum / stepSize)
}

// warn: check the StepRange method docs for the details on how the step range is calculated.
func (i *FilesItem) EndStep(stepSize uint64) kv.Step {
	return kv.Step(i.endTxNum / stepSize)
}

// Returns the [startTxNum, endTxNum) range converted to steps of a given size; FilesItem doesn't know about
// step sizes (for now), hence the caller needs to provide it.
//
// IMPORTANT: the covered range in terms of steps is NOT intuitive as one should expect, due to historical reasons
// and how this struct is built by callers, because the startTxNum/endTxNum are aligned to the beginning of the step.
//
// That means, the startStep is counted even if the startTxNum is not aligned to the step boundary, but that is not true
// for the endTxNum. If the endTxNum is inside a certain step txNum range, the corresponding step is not considered in the returned range.
func (i *FilesItem) StepRange(stepSize uint64) (startStep, endStep kv.Step) {
	return i.StartStep(stepSize), i.EndStep(stepSize)
}

// Calculate how many steps are covered by [startTxNum, endTxNum) range. The number of steps follows the criteria
// of the StepRange method, see its docs for the details.
func (i *FilesItem) StepCount(stepSize uint64) uint64 {
	fromStep, toStep := i.StepRange(stepSize)
	return uint64(toStep - fromStep)
}

// IsRawTxN reports whether this FilesItem sits on a raw-txN boundary
// (either edge non-aligned to stepSize) — the signature of the two-v4
// file classes produced under the mode-C/D lifecycle. v4 #1 has an
// aligned startTxN and mid-step endTxN (unwind emission at lastTxN+1);
// v4 #2 has a mid-step startTxN and aligned endTxN (retire tail after
// forward exec catches up). Both must classify as v4 so the merge
// scheduler, retire, and read-side masks treat them uniformly. Applies
// across Domain, History, and InvertedIndex — the property is purely
// a function of the endpoints vs the caller's stepSize.
func (i *FilesItem) IsRawTxN(stepSize uint64) bool {
	return i.startTxNum%stepSize != 0 || i.endTxNum%stepSize != 0
}

// V4FrontierEndTxNForStep returns the txNum at which this step's v4
// files stop covering it, or (0, false) when the step holds none.
// Retire's dest-path helpers anchor the next tail there.
//
// The frontier is where coverage stops, not where a file begins: a
// regeneration may emit one v4 #1 spanning several steps, so only its
// end is required to fall inside the step. It must be the highest such
// end, because prune drops MDBX history as soon as a file covers it: a
// tail reaching below the frontier would declare a range it can no
// longer fill, and would supersede the file that holds it.
func (df *DirtyFiles) V4FrontierEndTxNForStep(stepSize uint64, step kv.Step) (uint64, bool) {
	stepStart := uint64(step) * stepSize
	stepEnd := stepStart + stepSize
	var endTxN uint64
	var found bool
	df.Scan(func(item *FilesItem) bool {
		if item.endTxNum > stepStart && item.endTxNum < stepEnd && item.endTxNum > endTxN {
			endTxN = item.endTxNum
			found = true
		}
		return true
	})
	return endTxN, found
}

// V4PairForStep returns (v4 #1, v4 #2) when both exist in dirtyFiles
// and together tile the step's txN range [step*stepSize,
// (step+1)*stepSize) with no gap and no overlap. The merge scheduler
// uses this to propose the aligned-range merge that consolidates the
// two v4 files into the standard step-aligned output. Returns ok=false
// (nil, nil, false) whenever the tiling is incomplete — including the
// common "only v4 #1 exists so far, retire hasn't emitted the tail
// yet" case.
//
// v4 #1: startTxNum == step*stepSize AND endTxNum % stepSize != 0
// v4 #2: endTxNum == (step+1)*stepSize AND startTxNum % stepSize != 0
// Tiling: v4 #1.endTxNum == v4 #2.startTxNum
func (df *DirtyFiles) V4PairForStep(stepSize uint64, step kv.Step) (v41, v42 *FilesItem, ok bool) {
	stepStart := uint64(step) * stepSize
	stepEnd := stepStart + stepSize
	df.Scan(func(item *FilesItem) bool {
		switch {
		case item.startTxNum == stepStart && item.endTxNum%stepSize != 0:
			v41 = item
		case item.endTxNum == stepEnd && item.startTxNum%stepSize != 0:
			v42 = item
		}
		return true
	})
	if v41 == nil || v42 == nil {
		return nil, nil, false
	}
	if v41.endTxNum != v42.startTxNum {
		return nil, nil, false
	}
	return v41, v42, true
}

// V4FilesForStep returns the on-disk paths of every dirtyFiles v4 item
// whose range starts at step*stepSize — i.e. mode-C boundary files
// anchored at THIS step's start. Retire's collate composition (Domain's
// stepSourcesForCollate and History.mergeV4IntoStepFile) merges their
// content into the step-aligned output. Skips items whose decompressor
// isn't open yet (openDirtyFiles has to have opened them first).
func (df *DirtyFiles) V4FilesForStep(stepSize uint64, step kv.Step) []string {
	var paths []string
	targetStart := uint64(step) * stepSize
	df.Scan(func(item *FilesItem) bool {
		if !item.IsRawTxN(stepSize) {
			return true
		}
		if item.startTxNum != targetStart {
			return true
		}
		if item.decompressor == nil {
			return true
		}
		paths = append(paths, item.decompressor.FilePath())
		return true
	})
	return paths
}

// RetireSubsumedV4ItemsInRange marks every dirtyFiles v4 item whose
// range is wholly contained within [rangeStart, rangeEnd) for retirement
// (removes from dirtyFiles, sets canDelete=true) and returns the removed
// items so the caller can attach them to the outgoing visible generation.
// Physical reclaim happens once the last reader of that generation
// releases — v4 decompressors held by live RO views aren't surprised
// mid-read. Caller holds the enclosing entity's dirtyFilesLock.
func RetireSubsumedV4ItemsInRange(df *DirtyFiles, stepSize uint64, filenameBase string, logger log.Logger, rangeStart, rangeEnd uint64) []*FilesItem {
	if rangeEnd <= rangeStart {
		return nil
	}
	var items []*FilesItem
	df.Scan(func(item *FilesItem) bool {
		if !item.IsRawTxN(stepSize) {
			return true
		}
		if item.startTxNum < rangeStart || item.startTxNum >= rangeEnd {
			return true
		}
		if item.endTxNum > rangeEnd {
			return true
		}
		items = append(items, item)
		return true
	})
	if len(items) == 0 {
		return nil
	}
	retire(mvcc.RetireReasonMerged, df, items, filenameBase, logger)
	return items
}

// FileNameMaskForItem picks the file-name mask MatchVersionedFile
// applies against on-disk names for THIS item's actual coordinates.
// Dispatches between the legacy step-indexed form
// ("*-<base>.<fromStep>-<toStep>.<ext>") and the v4 raw-txN form
// ("*-<base>.<fromTxN>-<toTxN>.<ext>") using IsRawTxN. openDirtyFiles
// calls this so v4 items (mode-C boundary files) land their
// decompressor via the correct name — a step-form mask would miss the
// on-disk v4 file (cycle-5 bug: the v4 was in dirtyFiles but its
// decompressor stayed nil because scanDirtyFiles added it under raw-txN
// coords while openDirtyFiles looked for it under step-form coords).
func FileNameMaskForItem(item *FilesItem, stepSize uint64, filenameBase, ext string) string {
	if item.IsRawTxN(stepSize) {
		return fmt.Sprintf("*-%s.%d-%d.%s", filenameBase, item.startTxNum, item.endTxNum, ext)
	}
	fromStep, toStep := item.StepRange(stepSize)
	return fmt.Sprintf("*-%s.%d-%d.%s", filenameBase, fromStep, toStep, ext)
}

// isProperSubsetOf - when `j` covers `i` but not equal `i`
func (i *FilesItem) isProperSubsetOf(j *FilesItem) bool {
	return (j.startTxNum <= i.startTxNum && i.endTxNum <= j.endTxNum) && (j.startTxNum != i.startTxNum || i.endTxNum != j.endTxNum)
}
func (i *FilesItem) isBefore(j *FilesItem) bool { return i.endTxNum <= j.startTxNum }

func filesItemLess(i, j *FilesItem) bool {
	if i.endTxNum == j.endTxNum {
		return i.startTxNum > j.startTxNum
	}
	return i.endTxNum < j.endTxNum
}

func (i *FilesItem) closeFiles() {
	if i == nil {
		return
	}
	i.decompressor.Close()
	i.decompressor = nil
	i.index.Close()
	i.index = nil
	i.vAccessor.Close()
	i.vAccessor = nil
	i.bindex.Close()
	i.bindex = nil
	i.existence.Close()
	i.existence = nil
}

// isStaleOnDisk reports whether the decompressor holds an mmap on a
// file that has been replaced at the same path since it was opened.
// Retire cutovers, downloader .part → final renames, and in-place
// overwrites all produce this state; without detection, openDirtyFiles
// skips reopening (item.decompressor != nil branch) and the old mmap
// continues to serve pages from the unlinked inode, surfacing as torn
// reads and decompressor SIGSEGV. Missing files are handled by the
// existing invalidFileItems path — returning true here would double-
// invalidate them, so a stat error returns false.
func (i *FilesItem) isStaleOnDisk() bool {
	if i == nil || i.decompressor == nil {
		return false
	}
	st, err := os.Stat(i.decompressor.FilePath())
	if err != nil {
		return false
	}
	return st.Size() != i.decompressor.Size() || !st.ModTime().Equal(i.decompressor.ModTime())
}

func (i *FilesItem) FilePaths(basePath string) (relativePaths []string) {
	if i.decompressor != nil {
		relativePaths = append(relativePaths, i.decompressor.FilePath())
	}
	if i.index != nil {
		relativePaths = append(relativePaths, i.index.FilePath())
	}
	if i.vAccessor != nil {
		relativePaths = append(relativePaths, i.vAccessor.FilePath())
	}
	if i.bindex != nil {
		relativePaths = append(relativePaths, i.bindex.FilePath())
	}
	if i.existence != nil {
		relativePaths = append(relativePaths, i.existence.FilePath)
	}
	var err error
	for i := 0; i < len(relativePaths); i++ {
		relativePaths[i], err = filepath.Rel(basePath, relativePaths[i])
		if err != nil {
			log.Warn("FilesItem.FilePaths: can't make basePath path", "err", err, "basePath", basePath, "path", relativePaths[i])
		}
		relativePaths[i] = filepath.ToSlash(relativePaths[i])
	}
	return relativePaths
}

// closeFilesAndQuarantine is like closeFilesAndRemove but moves files
// into quarantineDir instead of deleting when quarantineDir != "". A
// name collision in quarantine falls back to delete-in-place so an
// existing quarantined copy is never clobbered.
func (i *FilesItem) closeFilesAndQuarantine(quarantineDir string) {
	if i == nil {
		return
	}
	if quarantineDir == "" {
		i.closeFilesAndRemove()
		return
	}
	moveOrRemove := func(path string) {
		target := filepath.Join(quarantineDir, filepath.Base(path))
		if _, err := os.Stat(target); err == nil {
			// Collision — keep the existing quarantined copy.
			_ = dir.RemoveFile(path)
			return
		}
		if err := os.Rename(path, target); err != nil {
			log.Trace("quarantine failed, falling back to remove", "err", err, "path", path)
			_ = dir.RemoveFile(path)
		}
	}
	for _, path := range i.accessorsLeftOnDisk() {
		moveOrRemove(path)
		moveOrRemove(path + ".torrent")
	}
	if i.index != nil {
		i.index.Close()
		moveOrRemove(i.index.FilePath())
		moveOrRemove(i.index.FilePath() + ".torrent")
		i.index = nil
	}
	if i.bindex != nil {
		i.bindex.Close()
		moveOrRemove(i.bindex.FilePath())
		moveOrRemove(i.bindex.FilePath() + ".torrent")
		i.bindex = nil
	}
	if i.existence != nil {
		i.existence.Close()
		moveOrRemove(i.existence.FilePath)
		moveOrRemove(i.existence.FilePath + ".torrent")
		i.existence = nil
	}
	if i.decompressor != nil {
		i.decompressor.Close()
		moveOrRemove(i.decompressor.FilePath())
		moveOrRemove(i.decompressor.FilePath() + ".torrent")
		i.decompressor = nil
	}
}

// snapLayoutDirs are the subdirectories a set member can live in. A member
// found directly under the snapshot root has none of them in its path.
var snapLayoutDirs = []string{"domain", "history", "idx", "accessor"}

// snapDirOf recovers the snapshot root from the path of one member.
func snapDirOf(memberPath string) string {
	d := filepath.Dir(memberPath)
	if slices.Contains(snapLayoutDirs, filepath.Base(d)) {
		return filepath.Dir(d)
	}
	return d
}

// accessorsLeftOnDisk names the accessors of this item's primary that are on
// disk, whether or not the item ever opened them. A member downloaded after
// its item was opened, or built by something else, is on disk and absent from
// the handle list, and enumerating only the handles is what lets it outlive
// the bytes it describes. Matching is on coordinate because a member's version
// prefix is independent of its primary's.
func (i *FilesItem) accessorsLeftOnDisk() []string {
	if i == nil || i.decompressor == nil {
		return nil
	}
	primaryPath := i.decompressor.FilePath()
	snapDir := snapDirOf(primaryPath)
	rels := snapshotinv.AccessorsOnDisk(snapDir, filepath.Base(primaryPath))
	paths := make([]string, 0, len(rels))
	for _, rel := range rels {
		paths = append(paths, filepath.Join(snapDir, filepath.FromSlash(rel)))
	}
	return paths
}

// SetMemberPaths names every file whose life ends with this item's: the
// members it holds open and the ones that only ever reached disk. Unlinking a
// member is not enough on its own — the downloader seeds by name and keeps
// advertising whatever it was not told to drop.
func (i *FilesItem) SetMemberPaths(basePath string) []string {
	paths := i.FilePaths(basePath)
	for _, abs := range i.accessorsLeftOnDisk() {
		rel, err := filepath.Rel(basePath, abs)
		if err != nil {
			log.Warn("FilesItem.SetMemberPaths: can't make basePath path", "err", err, "basePath", basePath, "path", abs)
			continue
		}
		rel = filepath.ToSlash(rel)
		if !slices.Contains(paths, rel) {
			paths = append(paths, rel)
		}
	}
	return paths
}

func (i *FilesItem) closeFilesAndRemove() {
	if i == nil {
		return
	}
	leftOnDisk := i.accessorsLeftOnDisk()
	// Delete accessors before the data file. If the process is killed between
	// deleting the data file and accessors, the accessor files become
	// permanently orphaned.
	for _, path := range leftOnDisk {
		if err := dir.RemoveFile(path); err != nil {
			log.Trace("remove set member left on disk", "err", err, "file", path)
		}
		if err := dir.RemoveFile(path + ".torrent"); err != nil {
			log.Trace("remove set member left on disk", "err", err, "file", path+".torrent")
		}
	}
	if i.index != nil {
		i.index.Close()
		if err := dir.RemoveFile(i.index.FilePath()); err != nil {
			log.Trace("remove after close", "err", err, "file", i.index.FileName())
		}
		if err := dir.RemoveFile(i.index.FilePath() + ".torrent"); err != nil {
			log.Trace("remove after close", "err", err, "file", i.index.FileName())
		}
		i.index = nil
	}
	if i.vAccessor != nil {
		path := i.vAccessor.FilePath()
		i.vAccessor.Close()
		if err := dir.RemoveFile(path); err != nil {
			log.Trace("remove after close", "err", err, "file", path)
		}
		if err := dir.RemoveFile(path + ".torrent"); err != nil {
			log.Trace("remove after close", "err", err, "file", path)
		}
		i.vAccessor = nil
	}
	if i.bindex != nil {
		i.bindex.Close()
		if err := dir.RemoveFile(i.bindex.FilePath()); err != nil {
			log.Trace("remove after close", "err", err, "file", i.bindex.FileName())
		}
		if err := dir.RemoveFile(i.bindex.FilePath() + ".torrent"); err != nil {
			log.Trace("remove after close", "err", err, "file", i.bindex.FileName())
		}
		i.bindex = nil
	}
	if i.existence != nil {
		i.existence.Close()
		if err := dir.RemoveFile(i.existence.FilePath); err != nil {
			log.Trace("remove after close", "err", err, "file", i.existence.FileName)
		}
		if err := dir.RemoveFile(i.existence.FilePath + ".torrent"); err != nil {
			log.Trace("remove after close", "err", err, "file", i.existence.FilePath)
		}
		i.existence = nil
	}
	if i.decompressor != nil {
		i.decompressor.Close()
		if err := dir.RemoveFile(i.decompressor.FilePath()); err != nil {
			log.Trace("remove after close", "err", err, "file", i.decompressor.FileName())
		}
		if err := dir.RemoveFile(i.decompressor.FilePath() + ".torrent"); err != nil {
			log.Trace("remove after close", "err", err, "file", i.decompressor.FileName()+".torrent")
		}
		i.decompressor = nil
	}
}

var filterDirtyFilesReCache sync.Map // pattern string → *regexp.Regexp

func dirtyFilePattern(filenameBase, ext string) *regexp.Regexp {
	pattern := `^v(\d+(?:\.\d+)?)-` + filenameBase + `\.(\d+)-(\d+)\.` + ext + `$`
	reVal, ok := filterDirtyFilesReCache.Load(pattern)
	if !ok {
		re := regexp.MustCompile(pattern)
		reVal, _ = filterDirtyFilesReCache.LoadOrStore(pattern, re)
	}
	return reVal.(*regexp.Regexp)
}

func checkFileVersions(names []string, base, ext string, supported version.Versions) error {
	pattern := dirtyFilePattern(base, ext)
	for _, name := range names {
		if !pattern.MatchString(name) {
			continue
		}
		v, err := version.ParseVersion(name)
		if err != nil {
			return fmt.Errorf("snapshot %s: %w: %w", name, version.ErrVersionIsNotSupported, err)
		}
		if err := supported.CheckSupported(v, name); err != nil {
			if v.Major <= 3 {
				if mismatch := checkCommitmentFileTrie(name, v.Major); mismatch != nil {
					return fmt.Errorf("%w: %w", version.ErrVersionIsNotSupported, mismatch)
				}
			}
			return err
		}
	}
	return nil
}

func filterDirtyFiles(fileNames []string, stepSize uint64, filenameBase, ext string, logger log.Logger) (res []*FilesItem) {
	re := dirtyFilePattern(filenameBase, ext)

	for _, name := range fileNames {
		subs := re.FindStringSubmatch(name)
		if len(subs) != 4 {
			if len(subs) != 0 {
				logger.Warn("File ignored by domain scan, more than 4 submatches", "name", name, "submatches", len(subs))
			}
			continue
		}
		fileVer, err := version.ParseVersion("v" + subs[1])
		if err != nil {
			logger.Warn("File ignored by domain scan, parsing version", "error", err, "name", name)
			continue
		}
		var fromRaw, toRaw uint64
		if fromRaw, err = strconv.ParseUint(subs[2], 10, 64); err != nil {
			logger.Warn("File ignored by domain scan, parsing startTxNum", "error", err, "name", name)
			continue
		}
		if toRaw, err = strconv.ParseUint(subs[3], 10, 64); err != nil {
			logger.Warn("File ignored by domain scan, parsing endTxNum", "error", err, "name", name)
			continue
		}
		if fromRaw > toRaw {
			logger.Warn("File ignored by domain scan, startTxNum > endTxNum", "name", name)
			continue
		}

		// Semantic: [startTxNum, endTxNum). Dispatch on the file's
		// version against TxNumNamingPivot — matches E3SnapSchema.Parse's
		// convention so the scan and the schema agree.
		//   - legacy (< TxNumNamingPivot): fromRaw/toRaw are step indices.
		//     Example (stepSize=4): v2.0-<base>.0-2.kv covers [0, 8).
		//   - v4.0+: fromRaw/toRaw are raw exclusive txnums. Example:
		//     v4.0-<base>.0-1000.kv covers txnums [0, 1000). This
		//     branch is what lets mode-C's transient boundary file
		//     (whose endTxNum is at lastTxNum+1, typically mid-step)
		//     be read from disk with its real range instead of being
		//     silently re-multiplied to a step boundary.
		var startTxNum, endTxNum uint64
		if fileVer.GreaterOrEqual(version.TxNumNamingPivot) {
			startTxNum, endTxNum = fromRaw, toRaw
		} else {
			startTxNum, endTxNum = fromRaw*stepSize, toRaw*stepSize
		}

		newFile := newFilesItem(startTxNum, endTxNum)
		res = append(res, newFile)
	}
	return res
}

// retire detaches matching entries from dirtyFiles. The caller must attach the
// returned files to the outgoing visible generation.
func retire(reason mvcc.RetireReason, dirtyFiles *DirtyFiles, outs []*FilesItem, filenameBase string, logger log.Logger) (detached []*FilesItem) {
	// canDelete decides whether reclaim also deletes the file from disk, or only closes it.
	var canDelete bool
	switch reason {
	case mvcc.RetireReasonMerged, mvcc.RetireReasonAged:
		canDelete = true // our merge/prune output is still on disk and must be removed
	case mvcc.RetireReasonWasDeletedFromDisk:
		canDelete = false // an external actor already deleted it: close only, never re-delete
	default:
		panic(fmt.Sprintf("retire: unknown reason %d", reason))
	}
	for _, out := range outs {
		if out == nil {
			panic("must not happen: " + filenameBase)
		}
		if cur, ok := dirtyFiles.Get(out); !ok || cur != out { // retired from another (older) view, maybe replaced
			continue
		}
		dirtyFiles.Delete(out)
		out.canDelete.Store(canDelete)
		detached = append(detached, out)
		if filenameBase == traceFileLife && out.decompressor != nil {
			logger.Warn("[agg.dbg] retire", "f", out.decompressor.FileName(), "reason", reason)
		}
	}
	return detached
}

// openDirtyDataFile opens the matching data file and records its version.
// A false result means the item is unusable and its accessors must not be opened.
func openDirtyDataFile(item *FilesItem, mask string, dirEntries []string, dirPath string, ver version.Versions, tag string, logger log.Logger) bool {
	fPath, fileVer, found, err := version.MatchVersionedFile(mask, dirEntries, dirPath)
	if err != nil {
		logger.Debug("[agg] "+tag+": MatchVersionedFile error", "f", mask, "err", err)
		return false
	}
	if !found {
		logger.Debug("[agg] "+tag+": file does not exist", "f", mask)
		return false
	}

	fName := filepath.Base(fPath)
	ver.MustSupport(fileVer, fName)
	item.version = fileVer

	if item.decompressor, err = seg.NewDecompressor(fPath); err != nil {
		if errors.Is(err, &seg.ErrCompressedFileCorrupted{}) {
			logger.Debug("[agg] "+tag, "err", err, "f", fName)
		}
		return false
	}
	return true
}

// openDirtyAccessor opens a matching, supported accessor.
// Missing accessors do not invalidate the item, and matching or opening failures
// are tolerated because accessors can be rebuilt from the data file.
func openDirtyAccessor(mask string, dirEntries []string, dirPath string, ver version.Versions, open func(fPath string, fileVer version.Version) error, tag string, logger log.Logger) {
	fPath, fileVer, found, err := version.MatchVersionedFile(mask, dirEntries, dirPath)
	if err != nil {
		logger.Debug("[agg] "+tag, "err", err, "f", mask)
		return
	}
	if !found {
		return
	}

	fName := filepath.Base(fPath)
	ver.MustSupport(fileVer, fName)

	if err := open(fPath, fileVer); err != nil {
		logger.Debug("[agg] "+tag, "err", err, "f", fName)
	}
}

// dropAccessorNotMatching unlinks an accessor whose key count disagrees with
// the data it is named for. A file name states the range it covers, not which
// generation produced it, so a .kv rewritten locally over a downloaded one
// inherits the accessor built for the bytes that are gone. Lookups then resolve
// keys the data no longer holds and read past its end. Removing it is what
// makes it count as missed, which is the only thing that rebuilds it.
func (d *Domain) dropAccessorNotMatching(item *FilesItem, fPath string) error {
	dataKeys := uint64(d.dataReader(item.decompressor).Count()) / 2
	accessorKeys := item.index.KeyCount()
	if dataKeys == accessorKeys {
		return nil
	}
	item.index.Close()
	item.index = nil
	d.logger.Warn("[agg] accessor does not match its data; dropping it to be rebuilt",
		"accessor", filepath.Base(fPath), "data", item.decompressor.FileName(),
		"dataKeys", dataKeys, "accessorKeys", accessorKeys)
	return dir.RemoveFile(fPath)
}

func (d *Domain) openDirtyFiles(ctx context.Context, dirEntries []string) error {
	const tag = "Domain.openDirtyFiles"
	var invalidFileItems []*FilesItem
	iter := d.dirtyFiles.Iter()
	for ok := iter.First(); ok; ok = iter.Next() {
		select {
		case <-ctx.Done():
			iter.Release()
			return ctx.Err()
		default:
		}
		item := iter.Item()
		if item.isStaleOnDisk() {
			d.logger.Debug("[agg] Domain.openDirtyFiles: file replaced on disk since open, reopening", "f", item.decompressor.FileName())
			item.closeFiles()
		}
		if item.decompressor == nil {
			if !openDirtyDataFile(item, d.kvFileNameMaskForItem(item), dirEntries, d.dirs.SnapDomain, d.FileVersion.DataKV, tag, d.logger) {
				invalidFileItems = append(invalidFileItems, item)
				continue
			}
		}

		if item.index == nil && d.Accessors.Has(statecfg.AccessorHashMap) {
			openDirtyAccessor(d.kviAccessorFileNameMaskForItem(item), dirEntries, d.dirs.SnapDomain, d.FileVersion.AccessorKVI, func(fPath string, _ version.Version) (err error) {
				item.index, err = d.openHashMapAccessor(fPath)
				if err != nil {
					return err
				}
				return d.dropAccessorNotMatching(item, fPath)
			}, tag, d.logger)
		}
		if item.bindex == nil && d.Accessors.Has(statecfg.AccessorBTree) {
			openDirtyAccessor(d.kvBtAccessorFileNameMaskForItem(item), dirEntries, d.dirs.SnapDomain, d.FileVersion.AccessorBT, func(fPath string, _ version.Version) (err error) {
				item.bindex, err = d.openBtIndex(fPath, d.dataReader(item.decompressor))
				return err
			}, tag, d.logger)
		}
		if item.existence == nil && d.Accessors.Has(statecfg.AccessorExistence) {
			openDirtyAccessor(d.kvExistenceIdxFileNameMaskForItem(item), dirEntries, d.dirs.SnapDomain, d.FileVersion.AccessorKVEI, func(fPath string, _ version.Version) (err error) {
				fromStep, _ := item.StepRange(d.stepSize)
				item.existence, err = d.openExistenceFilter(fPath, fromStep)
				return err
			}, tag, d.logger)
		}
	}
	iter.Release()

	d.dirtyFiles.CloseItems(invalidFileItems) // just close, not remove from disk

	return nil
}

func (h *History) openDirtyFiles(ctx context.Context, dataEntries, accessorEntries []string) error {
	const tag = "History.openDirtyFiles"
	var invalidFileItems []*FilesItem
	iter := h.dirtyFiles.Iter()
	for ok := iter.First(); ok; ok = iter.Next() {
		select {
		case <-ctx.Done():
			iter.Release()
			return ctx.Err()
		default:
		}
		item := iter.Item()
		if item.isStaleOnDisk() {
			h.logger.Debug("[agg] History.openDirtyFiles: file replaced on disk since open, reopening", "f", item.decompressor.FileName())
			item.closeFiles()
		}
		if item.decompressor == nil {
			if !openDirtyDataFile(item, h.vFileNameMaskForItem(item), dataEntries, h.dirs.SnapHistory, h.FileVersion.DataV, tag, h.logger) {
				invalidFileItems = append(invalidFileItems, item)
				continue
			}
		}

		if item.index == nil && item.vAccessor == nil {
			openDirtyAccessor(h.vAccessorFileNameMaskForItem(item), accessorEntries, h.dirs.SnapAccessors, h.FileVersion.AccessorVI, func(fPath string, fileVer version.Version) (err error) {
				if fileVer.Less(version.V2_0) {
					item.index, err = recsplit.OpenIndex(fPath)
					return err
				}
				item.vAccessor, err = posidx.Open(fPath)
				return err
			}, tag, h.logger)
		}
	}
	iter.Release()

	h.dirtyFiles.CloseItems(invalidFileItems)

	return nil
}

func (ii *InvertedIndex) openDirtyFiles(ctx context.Context, dataEntries, accessorEntries []string) error {
	const tag = "InvertedIndex.openDirtyFiles"
	var invalidFileItems []*FilesItem
	iter := ii.dirtyFiles.Iter()
	for ok := iter.First(); ok; ok = iter.Next() {
		select {
		case <-ctx.Done():
			iter.Release()
			return ctx.Err()
		default:
		}
		item := iter.Item()
		if item.isStaleOnDisk() {
			ii.logger.Debug("[agg] InvertedIndex.openDirtyFiles: file replaced on disk since open, reopening", "f", item.decompressor.FileName())
			item.closeFiles()
		}
		if item.decompressor == nil {
			if !openDirtyDataFile(item, ii.efFileNameMaskForItem(item), dataEntries, ii.dirs.SnapIdx, ii.FileVersion.DataEF, tag, ii.logger) {
				invalidFileItems = append(invalidFileItems, item)
				continue
			}
		}

		if item.index == nil {
			openDirtyAccessor(ii.efAccessorFileNameMaskForItem(item), accessorEntries, ii.dirs.SnapAccessors, ii.FileVersion.AccessorEFI, func(fPath string, _ version.Version) (err error) {
				item.index, err = ii.openHashMapAccessor(fPath)
				return err
			}, tag, ii.logger)
		}
	}
	iter.Release()

	ii.dirtyFiles.CloseItems(invalidFileItems)

	return nil
}

// visibleFile is like filesItem but only for good/visible files (indexed, not overlaped, not marked for deletion, etc...)
// it's ok to store visibleFile in array
type visibleFile struct {
	reader     *recsplit.IndexReader
	startTxNum uint64
	endTxNum   uint64

	i   int
	src *FilesItem
}

func (i *FilesItem) span() fileset.Range {
	return fileset.Range{From: i.startTxNum, To: i.endTxNum}
}

func (i visibleFile) span() fileset.Range {
	return fileset.Range{From: i.startTxNum, To: i.endTxNum}
}

func (i visibleFile) Fullpath() string {
	return i.src.decompressor.FilePath()
}

func VisibleKviPair(file kv.VisibleFile) (*seg.Decompressor, *recsplit.Index) {
	f, ok := file.(visibleFile)
	if !ok || f.src == nil {
		return nil, nil
	}
	return f.src.decompressor, f.src.index
}

func (i visibleFile) Version() version.Version {
	return i.src.version
}

func (i visibleFile) StartRootNum() uint64 {
	return i.startTxNum
}

func (i visibleFile) EndRootNum() uint64 {
	return i.endTxNum
}

func calcVisibleFiles(files *DirtyFiles, l statecfg.Accessors, checker func(startTxNum, endTxNum uint64) bool, trace bool, toTxNum uint64) (roItems visibleFiles) {
	newVisibleFiles := make(visibleFiles, 0, files.Len())
	// trace = true
	if trace {
		log.Warn("[dbg] calcVisibleFiles", "amount", files.Len(), "toTxNum", toTxNum)
	}

	// First pass: collect every candidate that passes the layered
	// state-specific checks (tip, accessors, canDelete, custom checker).
	// Topology rules (tip + maximality) then run via fileset.CullPlan
	// so block-snapshot and state-domain layers use the same predicate.
	type candidate struct {
		item    *FilesItem
		tagged  fileset.Tagged
		visible visibleFile
	}
	var cands []candidate
	iter := files.Iter()
	defer iter.Release()
	for ok := iter.First(); ok; ok = iter.Next() {
		item := iter.Item()
		if item.endTxNum > toTxNum {
			if trace {
				log.Warn("[dbg] calcVisibleFiles: ends after limit", "f", item.decompressor.FileName(), "limitTxNum", toTxNum)
			}
			continue
		}
		if !checkForVisibility(item, l, trace) {
			continue
		}
		if checker != nil && !checker(item.startTxNum, item.endTxNum) {
			continue
		}
		var reader *recsplit.IndexReader
		if item.index != nil {
			reader = item.index.Reader()
		}
		cands = append(cands, candidate{
			item: item,
			tagged: fileset.Tagged{
				Range: fileset.Range{From: item.startTxNum, To: item.endTxNum},
			},
			visible: visibleFile{
				reader:     reader,
				startTxNum: item.startTxNum,
				endTxNum:   item.endTxNum,
				src:        item,
			},
		})
	}

	tagged := make([]fileset.Tagged, len(cands))
	for i, c := range cands {
		tagged[i] = c.tagged
	}
	staleIdx := fileset.CullPlan(tagged, toTxNum)
	stale := make(map[int]struct{}, len(staleIdx))
	for _, idx := range staleIdx {
		stale[idx] = struct{}{}
	}
	for i, c := range cands {
		if _, gone := stale[i]; gone {
			if trace {
				log.Warn("[dbg] calcVisibleFiles: marked as garbage (rules)", "item", c.item.decompressor.FileName())
			}
			continue
		}
		c.visible.i = len(newVisibleFiles)
		newVisibleFiles = append(newVisibleFiles, c.visible)
	}
	if newVisibleFiles == nil {
		newVisibleFiles = visibleFiles{}
	}

	if report := gapReport(files, l, checker, toTxNum, newVisibleFiles); report != "" {
		log.Warn("[agg] visible files stop below the files on disk", "detail", report)
	}
	if report := unusableReport(files, l, checker, newVisibleFiles); report != "" {
		log.Warn("[agg] a file inside the covered range cannot be read and nothing supersedes it", "detail", report)
	}

	return newVisibleFiles
}

func checkForVisibility(item *FilesItem, l statecfg.Accessors, trace bool) (canBeVisible bool) {
	refusal := visibilityRefusal(item, l, nil)
	if refusal == "" {
		return true
	}
	if trace {
		log.Warn("[dbg] checkForVisibility: "+refusal, "f", itemName(item))
	}
	return false
}

// coveredByVisibleFiles reports whether item's [startTxNum, endTxNum) range is fully
// covered by other files that are themselves visible (i.e. have their accessors).
func coveredByVisibleFiles(item *FilesItem, all []*FilesItem, l statecfg.Accessors) bool {
	subs := make([]*FilesItem, 0, len(all))
	for _, f := range all {
		if f == nil || f == item {
			continue
		}
		if f.isProperSubsetOf(item) && checkForVisibility(f, l, false) {
			subs = append(subs, f)
		}
	}
	slices.SortFunc(subs, func(a, b *FilesItem) int {
		return cmp.Compare(a.startTxNum, b.startTxNum)
	})
	cur := item.startTxNum
	for _, s := range subs {
		if s.startTxNum > cur {
			break
		}
		if s.endTxNum > cur {
			cur = s.endTxNum
		}
	}
	return cur >= item.endTxNum
}

func dropCoveredAccessors(missed, all []*FilesItem, l statecfg.Accessors) []*FilesItem {
	if len(missed) == 0 {
		return missed
	}
	out := make([]*FilesItem, 0, len(missed))
	for _, m := range missed {
		if !coveredByVisibleFiles(m, all, l) {
			out = append(out, m)
		}
	}
	return out
}

// visibleFiles have no garbage (overlaps, unindexed, etc...)
type visibleFiles []visibleFile

func (files visibleFiles) MadvNormal() {
	for _, f := range files {
		f.src.MadvNormal()
	}
}

func (files visibleFiles) EnableReadAhead() {
	for _, f := range files {
		f.src.EnableReadAhead()
	}
}

func (files visibleFiles) DisableReadAhead() {
	for _, f := range files {
		f.src.DisableReadAhead()
	}
}

// EndTxNum return txNum which not included in file - it will be first txNum in future file
func (files visibleFiles) EndTxNum() uint64 {
	if len(files) == 0 {
		return 0
	}
	return files[len(files)-1].endTxNum
}

func (files visibleFiles) StartTxNum() uint64 {
	if len(files) == 0 {
		return 0
	}
	return files[0].startTxNum
}

func (files visibleFiles) LatestMergedRange(stepSize uint64) MergeRange {
	if len(files) == 0 {
		return MergeRange{}
	}
	for _, file := range slices.Backward(files) {
		shardSize := (file.endTxNum - file.startTxNum) / stepSize
		if shardSize > 2 {
			return MergeRange{from: file.startTxNum, to: file.endTxNum}
		}
	}
	return MergeRange{}
}

func (files visibleFiles) String(stepSize uint64) string {
	res := make([]string, 0, len(files))
	for _, file := range files {
		res = append(res, fmt.Sprintf("%d-%d", file.startTxNum/stepSize, file.endTxNum/stepSize))
	}
	return strings.Join(res, ",")
}

func (files visibleFiles) Len() int {
	return len(files)
}

// dirListing holds a directory path and its pre-read entry names.
type dirListing struct {
	dir   string
	names []string
}

// readDirNames reads a directory once and returns a dirListing for reuse.
func readDirNames(dir string) dirListing {
	entries, err := os.ReadDir(dir)
	if err != nil {
		panic(err)
	}
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name()
	}
	return dirListing{dir: dir, names: names}
}

// fileItemsWithMissedAccessors returns list of files with missed accessors
// here "accessors" are generated dynamically by `accessorsFor`. The
// callback receives the FilesItem directly so it can dispatch its
// name lookup on the item's actual coordinates — step-aligned items
// use the legacy step mask, v4 mid-step items use raw-txnum masks.
func fileItemsWithMissedAccessors(dirtyFiles []*FilesItem, accessorsFor func(item *FilesItem) []string) (l []*FilesItem) {
	for _, item := range dirtyFiles {
		for _, fName := range accessorsFor(item) {
			exists, err := dir.FileExist(fName)
			if err != nil {
				panic(err)
			}
			if !exists {
				l = append(l, item)
				break
			}
		}
	}
	return
}

// filesNotInList collects (without removing or closing) every dirtyFiles item whose
// decompressor file is not in fNames. A nil decompressor has no backing file, so it
// always qualifies.
func filesNotInList(dirtyFiles *DirtyFiles, fNames []string) []*FilesItem {
	protectFiles := make(map[string]struct{}, len(fNames))
	for _, f := range fNames {
		protectFiles[f] = struct{}{}
	}
	var outs []*FilesItem
	dirtyFiles.Scan(func(item *FilesItem) bool {
		if item.decompressor == nil {
			outs = append(outs, item)
			return true
		}
		if _, protected := protectFiles[item.decompressor.FileName()]; !protected {
			outs = append(outs, item)
		}
		return true
	})
	return outs
}

// closeWhatNotInList closes and removes from dirtyFiles all items whose decompressor file name
// is not in the provided fNames list.
func closeWhatNotInList(dirtyFiles *DirtyFiles, fNames []string) {
	dirtyFiles.CloseItems(filesNotInList(dirtyFiles, fNames))
}

func retireFilesNotInList(reason mvcc.RetireReason, dirtyFiles *DirtyFiles, fNames []string, filenameBase string, logger log.Logger) retiredFiles {
	return retire(reason, dirtyFiles, filesNotInList(dirtyFiles, fNames), filenameBase, logger)
}

// StagedAccessors is a set's accessors, written beside a primary that
// something else renames into place later. Until the primary lands they have
// no set to join, so they wait: whoever publishes the primary calls Publish,
// whoever abandons it calls Discard, and nothing at a live name is ever
// missing its primary.
type StagedAccessors interface {
	Names() []string
	Publish() error
	Discard()
}

// NewStagedAccessors names accessors staged at the given final paths.
func NewStagedAccessors(finals ...string) StagedAccessors { return stagedAccessors(finals) }

type stagedAccessors []string

func (s stagedAccessors) Names() []string { return s }

func (s stagedAccessors) Publish() error {
	for _, f := range s {
		if err := os.Rename(stagedPath(f), f); err != nil {
			return err
		}
	}
	return nil
}

func (s stagedAccessors) Discard() { discardStagedAccessors(s...) }

// gapReport says why a visible list stops where it does: the boundary coverage
// reaches, how far the files on disk reach, and for every file above that boundary
// the reason it is not in the list. A hole truncates the list as often as it splits
// it, so the files either side of the boundary are present and whole either way,
// and naming them sends the reader to files that are not the problem.
//
// A list whose files above the boundary are only above the cap is behind, not
// holed: the cap is already the consequence of whichever list cut it, so reporting
// one here would name a list with nothing wrong with it.
func gapReport(files *DirtyFiles, l statecfg.Accessors, checker func(startTxNum, endTxNum uint64) bool, toTxNum uint64, visible visibleFiles) string {
	from := contiguousEnd(visible)
	filesEnd := files.EndTxNumMax()
	refused := make([]string, 0, files.Len())
	files.Scan(func(item *FilesItem) bool {
		if item.endTxNum <= from || item.endTxNum > toTxNum {
			return true
		}
		refusal := visibilityRefusal(item, l, checker)
		if refusal == "" {
			refusal = gapRefusalFallback(item, files)
		}
		refused = append(refused, fmt.Sprintf("%s: %s", itemName(item), refusal))
		return true
	})
	if filesEnd <= from || len(refused) == 0 {
		return ""
	}
	return fmt.Sprintf("coverage stops at %d while files reach %d; %s",
		from, filesEnd, strings.Join(refused, "; "))
}

// unusableGrace is how long a file must stay unusable before it is named.
// Long enough that a file arriving with its accessor still being built is
// never reported, short enough that the soak's disk-clean assertion, which
// re-measures six times twenty seconds apart, still sees a stuck one.
const unusableGrace = 30 * time.Second

// unusableReport names files inside the range the node already covers that it
// cannot read and nothing wider supersedes. A file above the coverage end is
// not reached yet and one a wider file contains is hidden on purpose; a file
// that is neither is one the node holds and cannot use, and no waiting fixes
// it — the merge planner reads dirtyFiles and will rebuild the range it
// occupies, while the idle reconcile retires only what a visible file covers,
// so neither touches it. gapReport is silent here because coverage does not
// stop.
//
// Reported only once a file has been unusable for unusableGrace: an accessor
// still being built is unreadable in exactly the same way, and that is a
// moment rather than a condition.
func unusableReport(files *DirtyFiles, l statecfg.Accessors, checker func(startTxNum, endTxNum uint64) bool, visible visibleFiles) string {
	end := contiguousEnd(visible)
	shown := make(map[*FilesItem]struct{}, len(visible))
	for _, f := range visible {
		shown[f.src] = struct{}{}
	}
	unusable := make([]string, 0, files.Len())
	now := time.Now().UnixNano()
	files.Scan(func(item *FilesItem) bool {
		if item.endTxNum > end {
			item.unusableSince.Store(0)
			return true
		}
		if _, ok := shown[item]; ok {
			item.unusableSince.Store(0)
			return true
		}
		if gapRefusalFallback(item, files) == subsumedRefusal {
			item.unusableSince.Store(0)
			return true
		}
		if item.unusableSince.CompareAndSwap(0, now) {
			return true
		}
		if now-item.unusableSince.Load() < int64(unusableGrace) {
			return true
		}
		refusal := visibilityRefusal(item, l, checker)
		if refusal == "" {
			refusal = "no reason given"
		}
		unusable = append(unusable, fmt.Sprintf("%s: %s", itemName(item), refusal))
		return true
	})
	if len(unusable) == 0 {
		return ""
	}
	return strings.Join(unusable, "; ")
}

// gapRefusalFallback says why a file nothing refuses is still not visible. A
// cull removed it only if a wider file holds its range; otherwise it sits above
// a hole, which names where to look rather than asserting a file that need not
// exist.
func gapRefusalFallback(item *FilesItem, files *DirtyFiles) string {
	span := item.span()
	subsumed := false
	files.Scan(func(other *FilesItem) bool {
		if other == item || !other.span().Contains(span) || other.span() == span {
			return true
		}
		subsumed = true
		return false
	})
	if subsumed {
		return subsumedRefusal
	}
	return "stranded above the gap"
}

// subsumedRefusal is why a file a wider one contains is not visible. Named
// because unusableReport tells it apart from every other refusal: this one is
// the system working.
const subsumedRefusal = "subsumed by a wider file"

// itemName is the file's name, or its range when the data file is not open to
// supply one.
func itemName(item *FilesItem) string {
	if item.decompressor == nil {
		return fmt.Sprintf("[%d-%d]", item.startTxNum, item.endTxNum)
	}
	return item.decompressor.FileName()
}

// visibilityRefusal says why a file on disk cannot be read, or "" when nothing
// refuses it. The cap is not asked about here: a file above it is not refused, it
// is simply not reached yet.
//
// visibilityRefusal names why this file cannot be shown, or "" when every
// constituent its type declares has arrived: the exit test for the state
// retrieval puts a range in.
func visibilityRefusal(item *FilesItem, l statecfg.Accessors, checker func(startTxNum, endTxNum uint64) bool) string {
	switch {
	case item.canDelete.Load():
		return "scheduled for deletion"
	case !fileset.Complete(taggedFor(item, l)):
		return constituentRefusals[firstMissing(missingConstituents(item, l))]
	case checker != nil && !checker(item.startTxNum, item.endTxNum):
		return "a dependent entity's file is gone"
	default:
		return ""
	}
}

// taggedFor is the file in the completeness model's terms, which is what lets
// one predicate decide visibility here and in the proof.
func taggedFor(item *FilesItem, l statecfg.Accessors) fileset.Tagged {
	return fileset.Tagged{
		Range:   fileset.Range{From: item.startTxNum, To: item.endTxNum},
		Missing: missingConstituents(item, l),
	}
}

// missingConstituents maps the schema's accessors and the file's open handles
// onto the constituents the model names, so the two vocabularies meet in one
// place.
func missingConstituents(item *FilesItem, l statecfg.Accessors) fileset.Constituents {
	declared, held := fileset.ConstituentData, fileset.Constituents(0)
	if item.decompressor != nil {
		held |= fileset.ConstituentData
	}
	for _, c := range []struct {
		accessor statecfg.Accessors
		bit      fileset.Constituents
		open     bool
	}{
		{statecfg.AccessorBTree, fileset.ConstituentBTree, item.bindex != nil},
		{statecfg.AccessorHashMap, fileset.ConstituentHashMap, item.index != nil || item.vAccessor != nil},
		{statecfg.AccessorExistence, fileset.ConstituentExistence, item.existence != nil},
	} {
		if !l.Has(c.accessor) {
			continue
		}
		declared |= c.bit
		if c.open {
			held |= c.bit
		}
	}
	return fileset.MissingOf(declared, held)
}

// constituentRefusals names each constituent as a reader meets its absence.
var constituentRefusals = map[fileset.Constituents]string{
	fileset.ConstituentData:      "data file not opened",
	fileset.ConstituentBTree:     "btindex not opened",
	fileset.ConstituentHashMap:   "recsplit index not opened",
	fileset.ConstituentExistence: "existence filter not opened",
}

// firstMissing is the lowest constituent absent, which keeps one refusal per
// file and reports the data file ahead of the accessors built over it.
func firstMissing(missing fileset.Constituents) fileset.Constituents {
	return missing & -missing
}
