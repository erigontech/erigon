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

package snapshotsync

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tidwall/btree"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/concurrent"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/mvcc"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync/fileset"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain"
	snapshotinv "github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/components/storage/views"
	"github.com/erigontech/erigon/node/ethconfig"
)

type SortedRange interface {
	GetRange() (from, to uint64)
	GetGrouping() string
}

// NoOverlaps - keep largest ranges and avoid overlap
func NoOverlaps[T SortedRange](in []T) (res []T) {
	if len(in) == 1 {
		return in
	}

	for i := 0; i < len(in); i++ {
		r := in[i]
		iFrom, iTo := r.GetRange()
		if iFrom == iTo {
			continue
		}
		for j := i + 1; j < len(in); j++ {
			r2 := in[j]
			jFrom, jTo := r2.GetRange()
			if jFrom == jTo {
				continue
			}
			if jFrom > iFrom {
				break
			}
			r = r2
			i++
		}
		res = append(res, r)
	}
	return res
}

func NoGaps[T SortedRange](in []T) (out []T, missingRanges []Range) {
	if len(in) == 0 {
		return nil, nil
	}
	if len(in) == 1 {
		return in, nil
	}

	prevTo, _ := in[0].GetRange()
	for _, f := range in {
		from, to := f.GetRange()
		if to <= prevTo {
			continue
		}
		if from != prevTo { // no gaps
			missingRanges = append(missingRanges, Range{prevTo, from})
			continue
		}
		prevTo = to
		out = append(out, f)
	}
	return out, missingRanges
}

// findOverlaps groups items by GetGrouping() and within each group
// returns the maximal items (res) and the items that are proper
// subsets of another (overlapped). Delegates the maximality predicate
// to fileset.StaleNonMaximal — see db/snapshotsync/fileset/rules.go
// for the shared contract. Zero-length ranges (From == To) are
// treated as always-overlapped (degenerate marker, not a real range).
func findOverlaps[T SortedRange](in []T) (res []T, overlapped []T) {
	if len(in) == 0 {
		return nil, nil
	}
	// Walk in input order, slicing into contiguous groups (same
	// GetGrouping() value).
	start := 0
	for end := 1; end <= len(in); end++ {
		if end < len(in) && in[end].GetGrouping() == in[start].GetGrouping() {
			continue
		}
		group := in[start:end]
		groupRes, groupOver := findOverlapsInGroup(group)
		res = append(res, groupRes...)
		overlapped = append(overlapped, groupOver...)
		start = end
	}
	return res, overlapped
}

func findOverlapsInGroup[T SortedRange](group []T) (res []T, overlapped []T) {
	tagged := make([]fileset.Tagged, len(group))
	zeroLen := make(map[int]struct{})
	for i, item := range group {
		from, to := item.GetRange()
		if from == to {
			zeroLen[i] = struct{}{}
		}
		tagged[i] = fileset.Tagged{Range: fileset.Range{From: from, To: to}}
	}
	staleIdx := fileset.StaleNonMaximal(tagged)
	stale := make(map[int]struct{}, len(staleIdx))
	for _, idx := range staleIdx {
		stale[idx] = struct{}{}
	}
	for i, item := range group {
		if _, isZero := zeroLen[i]; isZero {
			overlapped = append(overlapped, item)
			continue
		}
		if _, isStale := stale[i]; isStale {
			overlapped = append(overlapped, item)
			continue
		}
		res = append(res, item)
	}
	return res, overlapped
}

func CanRetire(from, to uint64, snapType snaptype.Enum, snCfg *snapcfg.Cfg, retireStep uint64) (blockFrom, blockTo uint64, can bool) {
	if to <= from {
		return
	}
	if retireStep == 0 {
		retireStep = 1_000
	}
	blockFrom = (from / retireStep) * retireStep
	roundedToRetireStep := (to / retireStep) * retireStep
	maxJump := retireStep
	mergeLimit := snapcfg.MergeLimitFromCfg(snCfg, snapType, blockFrom)
	switch {
	case blockFrom%mergeLimit == 0:
		maxJump = mergeLimit
	case blockFrom%100_000 == 0:
		maxJump = 100_000
	case blockFrom%10_000 == 0:
		maxJump = 10_000
	}
	jump := min(maxJump, roundedToRetireStep-blockFrom)
	switch { // only next segment sizes are allowed
	case jump >= mergeLimit:
		blockTo = blockFrom + mergeLimit
	case jump >= 100_000:
		blockTo = blockFrom + 100_000
	case jump >= 10_000:
		blockTo = blockFrom + 10_000
	case jump >= retireStep:
		blockTo = blockFrom + retireStep
	default:
		blockTo = blockFrom
	}
	return blockFrom, blockTo, blockTo-blockFrom >= retireStep
}

type Range struct {
	from, to uint64
}

func NewRange(from, to uint64) Range {
	return Range{from, to}
}

func (r Range) From() uint64 { return r.from }
func (r Range) To() uint64   { return r.to }

type Ranges []Range

func (r Ranges) String() string {
	return fmt.Sprintf("%d", r)
}

type DirtySegment struct {
	Range
	*seg.Decompressor
	indexes []*recsplit.Index
	segType snaptype.Type
	version snaptype.Version

	frozen bool

	canDelete atomic.Bool
}

func NewDirtySegment(segType snaptype.Type, version snaptype.Version, from uint64, to uint64, frozen bool) *DirtySegment {
	return &DirtySegment{
		segType: segType,
		version: version,
		Range:   Range{from, to},
		frozen:  frozen,
	}
}

type VisibleSegment struct {
	Range
	segType snaptype.Type
	src     *DirtySegment
}

func (s *VisibleSegment) Src() *DirtySegment {
	return s.src
}

func (s *VisibleSegment) IsIndexed() bool {
	return s.src.IsIndexed()
}

func (s *VisibleSegment) Get(globalId uint64) ([]byte, error) {
	idxSlot := s.src.Index()

	if idxSlot == nil {
		return nil, nil
	}
	blockOffset, err := SlotOffset(idxSlot, globalId)
	if err != nil {
		return nil, err
	}

	gg := s.src.MakeGetter()
	gg.Reset(blockOffset)
	if !gg.HasNext() {
		return nil, nil
	}
	buf, _ := gg.Next(nil)
	if len(buf) == 0 {
		return nil, nil
	}

	return buf, nil
}

func SlotOffset(idx *recsplit.Index, slot uint64) (uint64, error) {
	if slot < idx.BaseDataID() {
		return 0, fmt.Errorf("slot %d is before the base data id %d", slot, idx.BaseDataID())
	}
	if end := idx.BaseDataID() + idx.KeyCount(); slot >= end {
		return 0, fmt.Errorf("slot %d is at or after the index end %d", slot, end)
	}
	return idx.OrdinalLookup(slot - idx.BaseDataID()), nil
}

func DirtySegmentLess(i, j *DirtySegment) bool {
	if i.from != j.from {
		return i.from < j.from
	}
	if i.to != j.to {
		return i.to < j.to
	}
	return i.version.Less(j.version)
}

func (s *DirtySegment) Type() snaptype.Type {
	return s.segType
}

func (s *DirtySegment) Version() snaptype.Version {
	return s.version
}

func (s *DirtySegment) Index(index ...snaptype.Index) *recsplit.Index {
	if len(index) == 0 {
		index = []snaptype.Index{{}}
	}

	if len(s.indexes) <= index[0].Offset {
		return nil
	}

	return s.indexes[index[0].Offset]
}

func (s *DirtySegment) IsIndexed() bool {
	if len(s.indexes) < len(s.Type().Indexes()) {
		return false
	}

	for _, i := range s.indexes {
		if i == nil {
			return false
		}
	}

	return true
}

func (s *DirtySegment) FileName() string {
	if s.Decompressor != nil {
		return s.Decompressor.FileName()
	}
	return s.Type().FileName(s.version, s.from, s.to)
}

func (s *DirtySegment) FilePaths(basePath string) (relativePaths []string) {
	if s.Decompressor != nil {
		relativePaths = append(relativePaths, s.Decompressor.FilePath())
	}
	for _, index := range s.indexes {
		if index == nil {
			continue
		}
		relativePaths = append(relativePaths, index.FilePath())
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

func (s *DirtySegment) FileInfo(dir string) snaptype.FileInfo {
	// s.FileName() is v4-aware (auto-selects raw-block form when
	// endpoints aren't 1000-aligned) — synthesize the FileInfo from
	// that. FileInfoByMask used the legacy %06d-%06d mask that
	// truncated raw-block coords and returned an empty FileInfo for
	// v4 segs, breaking buildMissedIndices' recovery path after a
	// crash between .seg Compress and .idx build.
	info, _, ok := snaptype.ParseFileName(dir, s.FileName())
	if !ok {
		return snaptype.FileInfo{}
	}
	return info
}

func (s *DirtySegment) GetRange() (from, to uint64) { return s.from, s.to }
func (s *DirtySegment) GetType() snaptype.Type      { return s.segType }
func (s *DirtySegment) isSubSetOf(j *DirtySegment) bool {
	return (j.from <= s.from && s.to <= j.to) && (j.from != s.from || s.to != j.to)
}

func (s *DirtySegment) Open(dir string) error {
	if s.Decompressor != nil {
		return nil
	}
	f, err := s.openFile(dir)
	if err != nil {
		return err
	}
	return s.decompress(f)
}

func (s *DirtySegment) openFile(dir string) (*os.File, error) {
	f, err := openSegmentFile(filepath.Join(dir, s.FileName()))
	if err != nil {
		return nil, fmt.Errorf("%w, fileName: %s", err, s.FileName())
	}
	return f, nil
}

func (s *DirtySegment) decompress(f *os.File) (err error) {
	s.Decompressor, err = seg.NewDecompressorFromFile(f)
	if err != nil {
		return fmt.Errorf("%w, fileName: %s", err, s.FileName())
	}
	return nil
}

func (s *DirtySegment) closeSeg() {
	if s.Decompressor != nil {
		s.Close()
		s.Decompressor = nil
	}
}

func (s *DirtySegment) closeIdx() {
	for _, index := range s.indexes {
		if index == nil {
			continue
		}
		index.Close()
	}

	s.indexes = nil
}

func (s *DirtySegment) close() {
	if s != nil {
		s.closeIdx()
		s.closeSeg()
	}
}

// indexesLeftOnDisk names the indexes of this segment that are on disk,
// whether or not the segment ever opened them. An index that reached disk
// without being opened is absent from the handle list, and enumerating only
// the handles is what lets it outlive the bytes it points into. Matching is on
// coordinate because an index carries its own version prefix, and a segment
// may declare indexes named after the index rather than itself.
func (s *DirtySegment) indexesLeftOnDisk() []string {
	if s == nil || s.Decompressor == nil {
		return nil
	}
	primaryPath := s.FilePath()
	snapDir := filepath.Dir(primaryPath)
	rels := snapshotinv.AccessorsOnDisk(snapDir, filepath.Base(primaryPath))
	paths := make([]string, 0, len(rels))
	for _, rel := range rels {
		paths = append(paths, filepath.Join(snapDir, filepath.FromSlash(rel)))
	}
	return paths
}

// SetMemberPaths names every file whose life ends with this segment's: the
// indexes it holds open and the ones that only ever reached disk. Unlinking an
// index is not enough on its own — the seeder advertises by name and keeps
// serving whatever it was not told to drop.
func (s *DirtySegment) SetMemberPaths(basePath string) []string {
	paths := s.FilePaths(basePath)
	for _, abs := range s.indexesLeftOnDisk() {
		rel, err := filepath.Rel(basePath, abs)
		if err != nil {
			log.Warn("DirtySegment.SetMemberPaths: can't make basePath path", "err", err, "basePath", basePath, "path", abs)
			continue
		}
		rel = filepath.ToSlash(rel)
		if !slices.Contains(paths, rel) {
			paths = append(paths, rel)
		}
	}
	return paths
}

func (s *DirtySegment) closeAndRemoveFiles(heldIdxFiles map[string]bool) {
	if s != nil {
		toRemove := make([]string, 0, 1+len(s.indexes))
		if s.Decompressor != nil {
			toRemove = append(toRemove, s.FilePath())
		}
		for _, index := range s.indexes {
			if index == nil {
				continue
			}
			if heldIdxFiles[index.FilePath()] {
				continue
			}
			toRemove = append(toRemove, index.FilePath())
		}
		for _, path := range s.indexesLeftOnDisk() {
			if heldIdxFiles[path] || slices.Contains(toRemove, path) {
				continue
			}
			toRemove = append(toRemove, path)
		}
		s.closeIdx()
		s.closeSeg()
		removeOldFiles(toRemove)
	}
}

// indexFileOnDisk reports the path of the first of these index files that
// exists, whatever version it carries. It asks the filesystem, not a cached
// listing: the question is what is really there.
func indexFileOnDisk(dir string, names []string) (string, bool) {
	for _, fileName := range names {
		mask, err := version.ReplaceVersionWithMask(fileName)
		if err != nil {
			continue
		}
		fPath, _, ok, err := version.FindFilesWithVersionsByPattern(filepath.Join(dir, mask))
		if err == nil && ok {
			return fPath, true
		}
	}
	return "", false
}

func (s *DirtySegment) OpenIdxIfNeed(dir string, optimistic bool, dirEntries []string) (err error) {
	if len(s.Type().IdxFileNames(s.from, s.to)) == 0 {
		return nil
	}

	// An unindexed segment is never visible (recalcVisibleFiles requires IsIndexed),
	// so it is never pinned by a reader — building its index races nobody.
	err = s.openIdx(dir, dirEntries)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			if optimistic {
				log.Warn("[snapshots] open index", "err", err)
			} else {
				return err
			}
		}
	}

	return nil
}

func (s *DirtySegment) openIdx(dir string, dirEntries []string) (err error) {
	if s.Decompressor == nil {
		return nil
	}

	for len(s.indexes) < len(s.Type().Indexes()) {
		s.indexes = append(s.indexes, nil)
	}

	for i, fileName := range s.Type().IdxFileNames(s.from, s.to) {
		if s.indexes[i] != nil {
			continue
		}
		fPathMask, err := version.ReplaceVersionWithMask(fileName)
		if err != nil {
			return fmt.Errorf("[open index] can't replace with mask in file %s: %w", fileName, err)
		}

		var fPath string
		var ok bool
		if dirEntries != nil {
			fPath, _, ok, err = version.MatchVersionedFile(fPathMask, dirEntries, dir)
		} else {
			fPath, _, ok, err = version.FindFilesWithVersionsByPattern(filepath.Join(dir, fPathMask))
		}
		if err != nil {
			return fmt.Errorf("%w, fileName: %s", err, fileName)
		}
		if !ok {
			_, fName := filepath.Split(fPath)
			return fmt.Errorf("[open index] find files by pattern err %w fname %s", os.ErrNotExist, fName)
		}
		index, err := recsplit.OpenIndex(fPath)
		if err != nil {
			return fmt.Errorf("%w, fileName: %s", err, fileName)
		}

		s.indexes[i] = index
	}

	return nil
}

type DirtyFiles = []*btree.BTreeG[*DirtySegment]

type VisibleSegments []*VisibleSegment

func (s VisibleSegments) BeginRo() *RoTx {
	return &RoTx{Segments: s}
}

type RoTx struct {
	Segments VisibleSegments
	// release drops the pin for a standalone RoTx (ViewType/ViewSingleFile); nil when the
	// caller pins the generation itself (caplin's views).
	release func()
}

func (s *RoTx) Close() {
	if s == nil {
		return
	}
	s.Segments = nil
	if s.release != nil {
		release := s.release
		s.release = nil // idempotent: a second Close is a no-op
		release()
	}
}

type retireOperators struct {
	rangeExtractor snaptype.RangeExtractor
	indexBuilder   snaptype.IndexBuilder
}

type BaseRoSnapshots struct {
	downloadReady atomic.Bool
	segmentsReady atomic.Bool

	// downloadable answers whether a name is the downloader's. A view with
	// no downloader behind it owns every name itself.
	downloadable atomic.Pointer[func(name string) bool]

	// indexWait bounds how long a build defers to a download. Waiting
	// on one that never produces a file is a stall, not patience.
	indexWaitMu    sync.Mutex
	indexWaitSince map[string]time.Time
	indexWaitNow   atomic.Pointer[func() time.Time]

	types []snaptype.Type // immutable
	enums []snaptype.Enum // immutable

	// baseSegType is the type Ranges reports against — each collection picks the one whose
	// ranges stand for its coverage. Immutable.
	baseSegType snaptype.Type

	dirtyLock sync.RWMutex // guards `dirty` and the generation chain (oldestVisible/next/retired)
	dirty     DirtyFiles   // ordered map `type.Enum()` -> DirtySegments
	visible   atomic.Pointer[snapshotVisible]

	// oldestVisible is the chain head: reclamation walks oldest->newest from here,
	// deleting a generation's retired files once its refcnt hits 0. Mutated under dirtyLock.
	oldestVisible *snapshotVisible

	dir        string
	idxMax     atomic.Uint64 // all types of .idx files are available - up to this number
	cfg        ethconfig.BlocksFreezing
	snCfg      *snapcfg.Cfg
	logger     log.Logger
	removeFile func(string) error

	ready         ready
	producerMarks atomic.Pointer[ProducerMarks]
	operators     map[snaptype.Enum]*retireOperators
	alignMin      bool // do we want to align all visible segments to the minimum available
	// keepUnindexedlyCovered opts RemoveOverlaps into refusing to unlink a subset whose
	// only covering superset has no index, which buildVisibleSegments cannot read.
	keepUnindexedlyCovered bool
	anchoredAtLowestDirty  []snaptype.Enum

	// awaiter — optional dependency for wait-on-miss read behaviour.
	// Set via SetAwaiter by production wiring; nil for tools and
	// tests. Read methods that miss in the visible set consult the
	// awaiter (when non-nil) before returning the existing not-found
	// error class, giving declared-but-not-local files a chance to
	// land within the read's ctx deadline.
	//
	// See node/components/storage/views.Awaiter and
	// docs/plans/20260501-readhandle-integration.md for the wrapper's
	// contract. Wait-on-miss integration in specific read methods is
	// staged separately; this commit lands the dependency only.
	awaiterMu sync.RWMutex
	awaiter   views.Awaiter

	// (type, from, to) of files a producer is currently building — a merge
	// output, a dump, or a missed-index rebuild. The data file can be on disk
	// before its index exists; openers skip these and other builders can't
	// claim the same file, so nobody creates a duplicate segment or races the
	// owner's index build.
	rangesInProgress sync.Map // rangeKey -> struct{}
}

type rangeKey struct {
	enum     snaptype.Enum
	from, to uint64
}

// ErrRangeBuildInProgress means another builder holds the (type, range) claim;
// the caller should retry later rather than treat it as a failure.
var ErrRangeBuildInProgress = errors.New("range build is already in progress")

// TryAcquireRange atomically claims (enum, from, to) for building. Returns false
// if another builder already holds it, in which case the caller must skip it.
func (s *BaseRoSnapshots) TryAcquireRange(enum snaptype.Enum, from, to uint64) bool {
	s.dirtyLock.RLock()
	defer s.dirtyLock.RUnlock()
	return s.tryAcquireRange(enum, from, to)
}

func (s *BaseRoSnapshots) tryAcquireRange(enum snaptype.Enum, from, to uint64) bool {
	_, loaded := s.rangesInProgress.LoadOrStore(rangeKey{enum, from, to}, struct{}{})
	return !loaded
}

func (s *BaseRoSnapshots) ReleaseRange(enum snaptype.Enum, from, to uint64) {
	s.rangesInProgress.Delete(rangeKey{enum, from, to})
}

func (s *BaseRoSnapshots) isInProgress(enum snaptype.Enum, from, to uint64) bool {
	_, ok := s.rangesInProgress.Load(rangeKey{enum, from, to})
	return ok
}

// SetAwaiter wires the wait-on-miss dependency. Production wiring
// passes the inventory's Awaiter (typically *snapshot.Inventory).
// Calling with nil clears the dependency; subsequent reads behave as
// they do today (hard-fail on miss).
//
// Safe to call concurrently with reads; the awaiter is read under a
// per-call lock, so SetAwaiter's effect is visible to all subsequent
// reads.
func (s *BaseRoSnapshots) SetAwaiter(a views.Awaiter) {
	s.awaiterMu.Lock()
	s.awaiter = a
	s.awaiterMu.Unlock()
}

// Awaiter returns the currently-configured Awaiter, or nil if not set.
// Read methods use this to consult the wait-on-miss path.
func (s *BaseRoSnapshots) Awaiter() views.Awaiter {
	s.awaiterMu.RLock()
	defer s.awaiterMu.RUnlock()
	return s.awaiter
}

type snapshotVisible struct {
	segments    []VisibleSegments // ordered map `type.Enum()` -> VisibleSegments
	segmentsMax uint64            // max visible (indexed, non-subsumed, gap-free) segment height across all types
	generation  uint64            // identity of this published immutable view

	refcnt  concurrent.ShardedCounter // live readers pinning this generation
	retired retiredSegments           // segments this generation is the last to reference; unlinked on head-drain
	next    *snapshotVisible          // oldest->newest chain link (set under dirtyLock)
}

// NewBaseRoSnapshots - opens all snapshots. But to simplify everything:
//   - it opens snapshots only on App start and immutable after
//   - all snapshots of given blocks range must exist - to make this blocks range available
//   - gaps are not allowed
//   - segment have [from:to) semantic
func NewBaseRoSnapshots(cfg ethconfig.BlocksFreezing, snapDir string, types []snaptype.Type, baseSegType snaptype.Type, alignMin bool, logger log.Logger) *BaseRoSnapshots {
	return newRoSnapshots(cfg, snapDir, types, baseSegType, alignMin, logger)
}

func newRoSnapshots(cfg ethconfig.BlocksFreezing, snapDir string, types []snaptype.Type, baseSegType snaptype.Type, alignMin bool, logger log.Logger) *BaseRoSnapshots {
	if cfg.ChainName == "" {
		log.Debug("[dbg] newRoSnapshots created with empty ChainName", "stack", dbg.Stack())
	}
	enums := make([]snaptype.Enum, len(types))
	for i, t := range types {
		enums[i] = t.Enum()
	}
	if baseSegType == nil {
		panic("baseSegType is nil")
	}
	if !slices.Contains(enums, baseSegType.Enum()) {
		panic(fmt.Sprintf("baseSegType %s is not in types", baseSegType.Name()))
	}
	snCfg := snapcfg.KnownCfgOrDevnet(cfg.ChainName)
	s := &BaseRoSnapshots{
		dir: snapDir, cfg: cfg, snCfg: snCfg, logger: logger,
		types: types, enums: enums, baseSegType: baseSegType,
		removeFile: dir.RemoveFile,
		dirty:      make(DirtyFiles, snaptype.MaxEnum),
		alignMin:   alignMin,
		operators:  map[snaptype.Enum]*retireOperators{},
	}
	for _, snapType := range types {
		s.dirty[snapType.Enum()] = btree.NewBTreeGOptions[*DirtySegment](DirtySegmentLess, btree.Options{Degree: 128, NoLocks: false})
	}
	empty := &snapshotVisible{segments: make([]VisibleSegments, snaptype.MaxEnum), generation: 1}
	s.visible.Store(empty)
	s.oldestVisible = empty

	s.dirtyLock.Lock()
	s.recalcVisibleFiles(s.alignMin, nil)
	s.dirtyLock.Unlock()
	return s
}

func (s *BaseRoSnapshots) Cfg() ethconfig.BlocksFreezing { return s.cfg }
func (s *BaseRoSnapshots) Dir() string                   { return s.dir }
func (s *BaseRoSnapshots) DownloadReady() bool           { return s.downloadReady.Load() }
func (s *BaseRoSnapshots) SegmentsReady() bool           { return s.segmentsReady.Load() }
func (s *BaseRoSnapshots) IndicesMax() uint64            { return s.idxMax.Load() }
func (s *BaseRoSnapshots) SegmentsMax() uint64           { return s.visible.Load().segmentsMax }

func (s *BaseRoSnapshots) BlocksAvailable() uint64 {
	if s == nil {
		return 0
	}

	return s.idxMax.Load()
}

func (s *BaseRoSnapshots) DownloadComplete() {
	wasReady := s.downloadReady.Swap(true)
	if !wasReady {
		if s.SegmentsReady() {
			s.ready.Set()
		}
	}
}

func (s *BaseRoSnapshots) IndexBuilder(t snaptype.Type) snaptype.IndexBuilder {
	if operators, ok := s.operators[t.Enum()]; ok {
		return operators.indexBuilder
	}

	return nil
}

func (s *BaseRoSnapshots) RangeExtractor(t snaptype.Type) snaptype.RangeExtractor {
	if operators, ok := s.operators[t.Enum()]; ok {
		return operators.rangeExtractor
	}

	return nil
}

func (s *BaseRoSnapshots) SetRangeExtractor(t snaptype.Type, rangeExtractor snaptype.RangeExtractor) {
	if operators, ok := s.operators[t.Enum()]; ok {
		operators.rangeExtractor = rangeExtractor
	} else {
		s.operators[t.Enum()] = &retireOperators{
			rangeExtractor: rangeExtractor,
		}
	}
}

func (s *BaseRoSnapshots) SetIndexBuilder(t snaptype.Type, indexBuilder snaptype.IndexBuilder) {
	if operators, ok := s.operators[t.Enum()]; ok {
		operators.indexBuilder = indexBuilder
	} else {
		s.operators[t.Enum()] = &retireOperators{
			indexBuilder: indexBuilder,
		}
	}
}

func (s *BaseRoSnapshots) LogStat(label string) {
	alloc, sys := dbg.MemUsage()
	s.logger.Info(fmt.Sprintf("[snapshots:%s] Stat", label),
		"blocks", common.PrettyExact(s.SegmentsMax()+1), "indices", common.PrettyExact(s.IndicesMax()+1),
		"alloc", common.ByteCount(alloc), "sys", common.ByteCount(sys))
}

func (s *BaseRoSnapshots) Types() []snaptype.Type { return s.types }
func (s *BaseRoSnapshots) HasType(in snaptype.Type) bool {
	return slices.Contains(s.enums, in.Enum())
}

// ready is an alias for the shared common.Ready type.
type ready = common.Ready

func (s *BaseRoSnapshots) Ready(ctx context.Context) <-chan error {
	errc := make(chan error)

	go func() {
		select {
		case <-ctx.Done():
			errc <- ctx.Err()
		case <-s.ready.On():
			errc <- nil
		}

		close(errc)
	}()

	return errc
}

// DisableReadAhead - usage: `defer d.EnableReadAhead().DisableReadAhead()`. Please don't use this funcs without `defer` to avoid leak.
func (s *BaseRoSnapshots) DisableReadAhead() *BaseRoSnapshots {
	v := s.View()
	defer v.Close()

	for _, t := range s.enums {
		for _, sn := range v.segments[t] {
			sn.src.DisableReadAhead()
		}
	}
	return s
}

func (s *BaseRoSnapshots) EnableReadAhead() *BaseRoSnapshots {
	v := s.View()
	defer v.Close()

	for _, t := range s.enums {
		for _, sn := range v.segments[t] {
			sn.src.MadvSequential()
		}
	}

	return s
}

func (s *BaseRoSnapshots) MadvNormal() *BaseRoSnapshots {
	v := s.View()
	defer v.Close()

	for _, t := range s.enums {
		for _, sn := range v.segments[t] {
			sn.src.MadvNormal()
		}
	}

	return s
}

// buildVisibleSegments picks the largest indexed segments that are not hidden.
func buildVisibleSegments(dirtySegments *btree.BTreeG[*DirtySegment], hidden map[*DirtySegment]bool) VisibleSegments {
	newVisibleSegments := make(VisibleSegments, 0, dirtySegments.Len())
	dirtySegments.Walk(func(segments []*DirtySegment) bool {
		for _, sn := range segments {
			if !sn.IsIndexed() || hidden[sn] {
				continue
			}

			if len(newVisibleSegments) > 0 {
				last := newVisibleSegments[len(newVisibleSegments)-1].src
				// Same [from,to) range but different version: keep the newer one.
				// Both pass the isSubSetOf check (equal ranges are not subsets), so without
				// this guard both would be appended, causing the gap detector to truncate
				// everything after the duplicate start.
				if last.from == sn.from && last.to == sn.to {
					if last.version.Less(sn.version) {
						newVisibleSegments[len(newVisibleSegments)-1].src = sn
					}
					continue
				}
				// if this indexed segment is fully covered by the last visible
				// segment, skip it. The backward-removal loop below handles the general case,
				// but this avoids unnecessary list mutations for the common subsegment order.
				if sn.isSubSetOf(last) {
					continue
				}
			}

			// protect from overlaps
			for len(newVisibleSegments) > 0 && newVisibleSegments[len(newVisibleSegments)-1].src.isSubSetOf(sn) {
				newVisibleSegments[len(newVisibleSegments)-1].src = nil
				newVisibleSegments = newVisibleSegments[:len(newVisibleSegments)-1]
			}
			newVisibleSegments = append(newVisibleSegments, &VisibleSegment{
				Range:   sn.Range,
				segType: sn.segType,
				src:     sn,
			})
		}
		return true
	})

	return newVisibleSegments
}

func dirtyReachesWithoutHole(dirtySegments *btree.BTreeG[*DirtySegment], slot uint64) bool {
	var end uint64
	started, reached := false, false
	dirtySegments.Walk(func(segments []*DirtySegment) bool {
		for _, sn := range segments {
			if started && sn.from > end {
				return false
			}
			started, end = true, max(end, sn.to)
			if end >= slot {
				reached = true
				return false
			}
		}
		return true
	})
	return reached
}

// completeFrom is the lowest block every type with segments covers. Only
// bodies and transactions are prunable, so a pruned node back-fills headers
// below that point and holds them alone; those cannot seed the walk.
func completeFrom(untruncated []VisibleSegments, enums []snaptype.Enum) uint64 {
	var floor uint64
	for _, t := range enums {
		if segs := untruncated[t]; len(segs) > 0 {
			floor = max(floor, segs[0].from)
		}
	}
	return floor
}

// truncateAtGap returns the contiguous run of segments that covers floor. The
// run is found from the floor outwards rather than from the lowest file up: a
// node back-fills below its floor out of order, and seeding on an early
// arrival would publish that island and hide everything above the hole.
func truncateAtGap(segments VisibleSegments, floor uint64) VisibleSegments {
	if len(segments) == 0 {
		return segments
	}
	seed := 0
	for i, seg := range segments {
		if seg.to > floor {
			seed = i
			break
		}
	}
	lo := seed
	for lo > 0 && segments[lo-1].to == segments[lo].from {
		lo--
	}
	hi := seed + 1
	for hi < len(segments) && segments[hi].from == segments[hi-1].to {
		hi++
	}
	return segments[lo:hi]
}

// indexedDirtyFilePaths returns the files of the indexed dirty segment named like path, relative to snapDir, or nil.
func (s *BaseRoSnapshots) indexedDirtyFilePaths(t snaptype.Enum, path, snapDir string) []string {
	name := filepath.Base(path)
	s.dirtyLock.RLock()
	defer s.dirtyLock.RUnlock()
	sn, ok := findOpenSegment(s.dirty[t], func(sn *DirtySegment) bool { return sn.IsIndexed() && sn.FileName() == name })
	if !ok {
		return nil
	}
	return sn.FilePaths(snapDir)
}

// mergedFilesNotInEveryType returns the indexed segments that other types lack and that have smaller segments of
// their own type inside them, so the type shows those smaller segments instead and a merge range does not cut
// through a visible file. A segment whose hiding would lose a block at some aligned height stays visible. Only a
// collection whose types share one height (block files) has one layout; Caplin merges its types apart.
func (s *BaseRoSnapshots) mergedFilesNotInEveryType() map[*DirtySegment]bool {
	if !s.alignMin {
		return nil
	}
	indexed := make(map[snaptype.Enum][]*DirtySegment, len(s.enums))
	ranges := make(map[snaptype.Enum][]Range, len(s.enums))
	types := map[Range]int{}
	for _, t := range s.enums {
		s.dirty[t].Walk(func(segments []*DirtySegment) bool {
			for _, sn := range segments {
				if !sn.IsIndexed() {
					continue
				}
				indexed[t] = append(indexed[t], sn)
				if rs := ranges[t]; len(rs) == 0 || rs[len(rs)-1] != sn.Range { // equal ranges are adjacent
					ranges[t] = append(rs, sn.Range)
					types[sn.Range]++
				}
			}
			return true
		})
	}
	hidden := map[*DirtySegment]bool{}
	for t, segments := range indexed {
		rs := ranges[t]
		slices.SortFunc(rs, func(a, b Range) int { return cmp.Or(cmp.Compare(a.from, b.from), cmp.Compare(b.to, a.to)) })
		var candidates []*DirtySegment
		for _, sn := range segments {
			if types[sn.Range] < len(s.enums) && hasSmallerInside(rs, sn.Range) {
				candidates = append(candidates, sn)
			}
		}
		if len(candidates) == 0 {
			continue
		}
		// The largest first: a nested candidate that would shorten the span is left visible on its own.
		slices.SortFunc(candidates, func(a, b *DirtySegment) int { return cmp.Compare(b.to-b.from, a.to-a.from) })
		before := truncateAtGap(buildVisibleSegments(s.dirty[t], nil), 0)
		for _, sn := range candidates {
			hidden[sn] = true
			after := truncateAtGap(buildVisibleSegments(s.dirty[t], hidden), 0)
			if !keepsEveryEnd(before, after) {
				delete(hidden, sn)
			}
		}
	}
	return hidden
}

// keepsEveryEnd reports whether after starts where before starts and ends a segment wherever before does, so
// cutting both at any aligned height leaves after with at least as many blocks.
func keepsEveryEnd(before, after VisibleSegments) bool {
	if len(after) == 0 || after[0].from != before[0].from {
		return false
	}
	i := 0
	for _, b := range before {
		for i < len(after) && after[i].to < b.to {
			i++
		}
		if i == len(after) || after[i].to != b.to {
			return false
		}
	}
	return true
}

// hasSmallerInside reports whether sorted, ordered by start with the longest range first, holds a range inside r
// other than r.
func hasSmallerInside(sorted []Range, r Range) bool {
	first, _ := slices.BinarySearchFunc(sorted, r.from, func(a Range, from uint64) int { return cmp.Compare(a.from, from) })
	for _, small := range sorted[first:] {
		if small.from >= r.to {
			return false
		}
		if small != r && small.to <= r.to {
			return true
		}
	}
	return false
}

// hiddenFiles reports the files recalcVisibleFiles hides in favour of their smaller files.
func (s *BaseRoSnapshots) hiddenFiles() func(snaptype.FileInfo) bool {
	type key struct {
		t snaptype.Enum
		r Range
	}
	s.dirtyLock.RLock()
	hidden := s.mergedFilesNotInEveryType()
	s.dirtyLock.RUnlock()
	keys := make(map[key]bool, len(hidden))
	for sn := range hidden {
		keys[key{sn.segType.Enum(), sn.Range}] = true
	}
	return func(f snaptype.FileInfo) bool { return keys[key{f.Type.Enum(), NewRange(f.From, f.To)}] }
}

// recalcVisibleFiles publishes a fresh visible bundle from dirty and retires `retired`
// (segments removed from dirty during the outgoing bundle's tenure): they are unlinked
// only once every reader pinning that generation has drained. Must be called with
// dirtyLock held, so the caller's dirty mutation and this publish are one atomic step.
func (s *BaseRoSnapshots) recalcVisibleFiles(alignMin bool, retired retiredSegments) {
	defer func() {
		s.idxMax.Store(s.idxAvailability())
	}()

	if dbg.TraceDeletion && len(retired) > 0 {
		names := make([]string, len(retired))
		for i, sn := range retired {
			names[i] = sn.FileName()
		}
		log.Debug("[removing] retiring block segments (deferred unlink)", "files", names, "stack", dbg.Stack())
	}

	visible := make([]VisibleSegments, snaptype.MaxEnum) // create new pointer - only new readers will see it. old-alive readers will continue use previous pointer
	maxVisibleBlocks := make([]uint64, 0, len(s.types))

	hidden := s.mergedFilesNotInEveryType()
	untruncated := make([]VisibleSegments, snaptype.MaxEnum)
	for _, t := range s.enums {
		untruncated[t] = buildVisibleSegments(s.dirty[t], hidden)
	}
	floor := completeFrom(untruncated, s.enums)
	for _, t := range s.enums {
		newVisibleSegments := truncateAtGap(untruncated[t], floor)
		if len(newVisibleSegments) > 0 && slices.Contains(s.anchoredAtLowestDirty, t) && !dirtyReachesWithoutHole(s.dirty[t], newVisibleSegments[0].from) {
			newVisibleSegments = nil
		}
		visible[t] = newVisibleSegments
		var to uint64
		if len(newVisibleSegments) > 0 {
			to = newVisibleSegments[len(newVisibleSegments)-1].to - 1
		}
		// Only types with visible segments participate in alignMin.
		// A type with zero visible segments is a legitimate state under
		// --prune.mode=minimal (transactions may be absent while
		// headers + bodies are present; see
		// node/components/storage/provider_unwind_snapshot_rebuild.go
		// "Transactions is optional" note). Including its to=0 would
		// collapse every other type's visibility to zero via the
		// slices.Min below, which downstream surfaces as HeaderByNumber
		// returning nil for any block (unwind soak G3).
		if alignMin && to > 0 {
			maxVisibleBlocks = append(maxVisibleBlocks, to)
		}
	}

	if alignMin && len(maxVisibleBlocks) > 0 {
		// Align the types that DO have visible segments to their common
		// minimum. Types with zero visible segments stay empty (they
		// were never added to maxVisibleBlocks).
		minMaxVisibleBlock := slices.Min(maxVisibleBlocks)
		for _, t := range s.enums {
			visibleSegmentsOfType := visible[t]
			for i, seg := range visibleSegmentsOfType {
				if seg.to > minMaxVisibleBlock+1 {
					visible[t] = visibleSegmentsOfType[:i]
					break
				}
			}
		}
	}

	var segmentsMax uint64
	for _, t := range s.enums {
		segs := visible[t]
		if len(segs) > 0 {
			if to := segs[len(segs)-1].to; to > 0 && to-1 > segmentsMax {
				segmentsMax = to - 1
			}
		}
	}

	old := s.visible.Load()
	next := &snapshotVisible{segments: visible, segmentsMax: segmentsMax, generation: old.generation + 1}
	old.retired = retired
	old.next = next
	s.visible.Store(next)

	// `recalcVisibleFiles` is rare background operation under `dirtyFilesLock`
	// it's good idea to delete files here, then hot reader-Close path will more likely be lock-free
	s.reclaimRetiredLocked()
}

// acquireVisible pins the current generation. Load and increment are not atomic together,
// so after incrementing we re-check the generation is still current; if superseded mid-pin
// we drop the stale pin and retry (hazard-pointer style).
func (s *BaseRoSnapshots) acquireVisible() *snapshotVisible {
	for {
		v := s.visible.Load()
		v.refcnt.Add(1)
		if s.visible.Load() == v {
			return v
		}
		s.releaseVisible(v)
	}
}

// releaseVisible drops a pin taken by acquireVisible. A release that leaves a superseded
// generation unpinned triggers reclamation of drained generations' retired files; while v is
// current, the publisher reclaims after it swaps in the next one.
func (s *BaseRoSnapshots) releaseVisible(v *snapshotVisible) {
	v.refcnt.Add(-1)
	if s.visible.Load() != v && v.refcnt.Load() == 0 {
		s.reclaimRetired()
	}
}

// pendingUnlinkNames is every retired segment a reader's pin still holds on disk. Reopening
// one costs an fd and a mapping per rescan for as long as the pin lasts. Needs dirtyLock.
func (s *BaseRoSnapshots) pendingUnlinkNames() map[string]struct{} {
	var names map[string]struct{}
	s.forEachRetired(func(sn *DirtySegment) {
		if !sn.canDelete.Load() {
			return // already gone from disk; nothing to reopen
		}
		if names == nil {
			names = make(map[string]struct{})
		}
		names[sn.FileName()] = struct{}{}
	})
	return names
}

func (s *BaseRoSnapshots) forEachRetired(fn func(*DirtySegment)) {
	cur := s.visible.Load()
	for h := s.oldestVisible; h != nil; h = h.next {
		for _, sn := range h.retired {
			fn(sn)
		}
		if h == cur {
			break
		}
	}
}

func (s *BaseRoSnapshots) retainedIndexPaths() map[string]bool {
	held := make(map[string]bool)
	last := make(map[string]*DirtySegment)
	s.forEachRetired(func(sn *DirtySegment) {
		last[sn.FileName()] = sn
		if sn.canDelete.Load() {
			for _, index := range sn.indexes {
				if index != nil {
					held[index.FilePath()] = false
				}
			}
		}
	})
	for _, sn := range last {
		if sn.canDelete.Load() || sn.Decompressor == nil {
			continue
		}
		for _, index := range sn.indexes {
			if index == nil {
				continue
			}
			if kept, pending := held[index.FilePath()]; !pending || kept {
				continue
			}
			if _, reopened := s.dirty[sn.Type().Enum()].Get(sn); reopened {
				break
			}
			exists, err := dir.FileExist(sn.FilePath())
			held[index.FilePath()] = exists || err != nil
		}
	}
	return held
}

// reclaimRetiredLocked walks the oldest->newest chain from the head, reclaiming the
// retired files of every fully-drained generation older than the current one. Must be
// called with dirtyLock held; the files are deleted before the lock is released.
func (s *BaseRoSnapshots) reclaimRetiredLocked() {
	cur := s.visible.Load()
	var held map[string]bool
	var toDelete retiredSegments
	for h := s.oldestVisible; h != cur && h.refcnt.Load() == 0; h = h.next {
		if len(h.retired) != 0 && held == nil {
			held = s.retainedIndexPaths()
		}
		for _, sn := range h.retired {
			if sn.canDelete.Load() {
				toDelete = append(toDelete, sn)
			} else {
				sn.close()
			}
		}
		h.retired = nil
		s.oldestVisible = h.next
	}
	s.reclaimSegments(toDelete, held)
}

func (s *BaseRoSnapshots) reclaimRetired() {
	s.dirtyLock.Lock()
	s.reclaimRetiredLocked()
	s.dirtyLock.Unlock()
}

// retiredSegments were removed from the dirty set and handed to the outgoing visible
// generation; they are closed (and deleted from disk when canDelete) once the last
// reader of that generation drains. See mvcc.RetireReason.
type retiredSegments []*DirtySegment

// retire sets the reclaim disposition on segs per reason (mirrors db/state.retire):
// merge/prune output is deleted from disk, a file an external actor already removed is
// close-only.
func retire(reason mvcc.RetireReason, segs retiredSegments) {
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
	for _, sn := range segs {
		sn.canDelete.Store(canDelete)
	}
}

// reclaimSegments removes deletable segments after drained close-only handles have closed.
func (s *BaseRoSnapshots) reclaimSegments(segs retiredSegments, held map[string]bool) {
	for _, sn := range segs {
		s.dirty[sn.Type().Enum()].Ascend(&DirtySegment{Range: sn.Range}, func(survivor *DirtySegment) bool {
			if survivor.Range != sn.Range {
				return false
			}
			for _, index := range survivor.indexes {
				if index != nil {
					held[index.FilePath()] = true
				}
			}
			return true
		})
		sn.closeAndRemoveFiles(held)
	}
}

// minimax of existing indices
func (s *BaseRoSnapshots) idxAvailability() uint64 {
	// Use-Cases:
	//   1. developers can add new types in future. and users will not have files of this type
	//   3. user can manually remove 1 .idx file: `rm snapshots/v1.0-type1-0000-1000.idx`
	//   4. user can manually remove all .idx files of given type: `rm snapshots/*type1*.idx`
	//   5. file-types may have different height: 10 headers, 10 bodies, 9 transactions (for example if `kill -9` came during files building/merge). still need index all 3 types.

	return s.idxAvailabilityOf(s.visible.Load())
}

func (s *BaseRoSnapshots) idxAvailabilityOf(visible *snapshotVisible) uint64 {
	if len(s.enums) == 0 {
		return 0
	}

	var maxIdx uint64
	segments := visible.segments[s.enums[0]]
	if len(segments) > 0 {
		maxIdx = segments[len(segments)-1].to - 1
	}

	return maxIdx
}

// WalkDirtySegments calls f for every dirty segment of segtype, lowest range first,
// stopping when f returns false. dirtyLock is held for the walk, so f must not open,
// close or republish files.
func (s *BaseRoSnapshots) WalkDirtySegments(segtype snaptype.Enum, f func(*DirtySegment) bool) {
	s.dirtyLock.RLock()
	defer s.dirtyLock.RUnlock()

	dirty := s.dirty[segtype]
	if dirty == nil {
		return
	}

	dirty.Walk(func(segments []*DirtySegment) bool {
		for _, seg := range segments {
			if !f(seg) {
				return false
			}
		}
		return true
	})
}

// KeepUnindexedlyCovered makes RemoveOverlaps hold a subset back while its only
// cover has no index. Without it the merge unlinks what it covers before the
// cover can be read, and the range is served by nothing in between.
func (s *BaseRoSnapshots) KeepUnindexedlyCovered() {
	s.keepUnindexedlyCovered = true
}

func (s *BaseRoSnapshots) AnchorVisibleAtLowestDirty(segtype snaptype.Enum) {
	s.anchoredAtLowestDirty = append(s.anchoredAtLowestDirty, segtype)
}

// VisibleSegmentsMaxTo is the exclusive upper bound of the last visible segment of segtype.
// A generation's segment ranges never change after publish, so this needs no reader pin —
// which matters for callers on a per-request path, where releasing a pin can take dirtyLock.
func (s *BaseRoSnapshots) VisibleSegmentsMaxTo(segtype snaptype.Enum) uint64 {
	visibleFiles := s.visible.Load().segments[segtype]
	if len(visibleFiles) == 0 {
		return 0
	}
	return visibleFiles[len(visibleFiles)-1].to
}

func (s *BaseRoSnapshots) Ls() {
	view := s.View()
	defer view.Close()

	var stats seg.Stats
	for _, t := range s.enums {
		for _, sn := range view.segments[t] {
			if sn.src == nil || sn.src.Decompressor == nil {
				continue
			}
			d := sn.src.Decompressor
			log.Info("[snapshots] ", "f", d.FileName(), "words", d.Count(), "dictOnDisk", common.ByteCount(d.SerializedTotalDictSize()), "dictMem", common.ByteCount(d.DictMemSize()))
			stats.Add(d)
		}
	}
	log.Info("[snapshots] total", "words", stats.Words, "dictOnDisk", common.ByteCount(stats.Dict), "dictMem", common.ByteCount(stats.DictMem))
}

func (s *BaseRoSnapshots) Files() (list []string) {
	view := s.View()
	defer view.Close()
	for _, t := range s.enums {
		for _, seg := range view.segments[t] {
			list = append(list, seg.src.FileName())
		}
	}

	return
}

// AllTypedSegments returns the raw, unfiltered list of segment files on disk
// that match the given types. No overlap or gap removal is applied.
func AllTypedSegments(dir string, types []snaptype.Type) (res []snaptype.FileInfo, err error) {
	list, err := snaptype.Segments(dir)
	if err != nil {
		return nil, err
	}

	for _, segType := range types {
		for i := range list {
			f := &list[i]
			if f.Type.Enum() != segType.Enum() {
				continue
			}
			res = append(res, *f)
		}
	}
	return res, nil
}

func (s *BaseRoSnapshots) openSegments(fileNames []string, open bool, optimistic bool) error {
	wg := &errgroup.Group{}
	wg.SetLimit(estimate.HalfCPUs())
	//fmt.Println("RS", s)
	//defer fmt.Println("Done RS", s)

	// Read full directory listing once for efficient index file lookups
	var dirEntries []string
	if open {
		entries, err := os.ReadDir(s.dir)
		if err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("read dir %s: %w", s.dir, err)
		}
		dirEntries = make([]string, 0, len(entries))
		for _, e := range entries {
			if !e.IsDir() {
				dirEntries = append(dirEntries, e.Name())
			}
		}
	}

	seen := make(map[string]struct{}, len(fileNames))
	indexJobs := make(map[*DirtySegment]struct{}, len(fileNames))
	pendingUnlink := s.pendingUnlinkNames()
	files := make([]snaptype.FileInfo, 0, len(fileNames))
	for _, fName := range fileNames {
		if _, ok := seen[fName]; ok {
			continue
		}
		seen[fName] = struct{}{}
		if _, dead := pendingUnlink[fName]; dead {
			continue
		}
		f, isState, ok := snaptype.ParseFileName(s.dir, fName)
		if !ok || isState || f.Type == nil || snaptype.IsTorrentPartial(f.Ext) {
			continue
		}
		if !s.HasType(f.Type) {
			continue
		}
		if s.isInProgress(f.Type.Enum(), f.From, f.To) {
			continue
		}
		files = append(files, f)
		if !snaptype.IsCaplinType(f.Type.Enum()) || f.Type.Versions().Supports(f.Version) {
			continue
		}
		var candidates []string
		if f.Ext == ".seg" {
			candidates = append(candidates, filepath.Base(fName))
		}
		if !f.Version.IsZero() && f.To >= f.From {
			candidates = append(candidates, f.Type.FileName(f.Version, f.From, f.To))
		}
		for _, segmentName := range candidates {
			if exists, err := dir.FileExist(filepath.Join(s.dir, segmentName)); err == nil && exists {
				f.Type.Versions().MustSupport(f.Version, segmentName)
			}
		}
	}

	var openErr error

	for i := range files {
		f := &files[i]
		segtype := s.dirty[f.Type.Enum()]
		if segtype == nil {
			log.Debug("[snapshot] rebuildSegments: unknown type", "t", f.Type.Enum().String())
			continue
		}

		segmentVersion := f.Version
		if f.Ext == ".idx" && segmentVersion.IsZero() {
			segmentVersion = f.Type.Versions().Current
		}
		sn := &DirtySegment{segType: f.Type, version: segmentVersion, Range: Range{f.From, f.To}, frozen: s.snCfg.IsFrozen(*f)}
		existing, exists := segtype.Get(sn)
		if exists {
			sn = existing
		}

		if open {
			var err error
			if sn.Decompressor == nil {
				file, openErr := sn.openFile(s.dir)
				err = openErr
				if err == nil && snaptype.IsCaplinType(f.Type.Enum()) && !sn.Version().IsZero() && !f.Type.Versions().Supports(sn.Version()) {
					file.Close()
					_ = wg.Wait()
					f.Type.Versions().MustSupport(sn.Version(), sn.FileName())
				}
				if err == nil {
					err = sn.decompress(file)
				}
			}
			if err != nil {
				stop, failErr := ClassifyOpenErr(err, optimistic)
				if failErr != nil {
					openErr = failErr
					break
				}
				if stop {
					break
				}
				continue
			}
		}

		if !exists {
			// it's possible to iterate over .seg file even if you don't have index
			// then make segment available even if index open may fail
			segtype.Set(sn)
		}

		if open {
			if _, scheduled := indexJobs[sn]; scheduled {
				continue
			}
			indexJobs[sn] = struct{}{}
			wg.Go(func() error {
				return sn.OpenIdxIfNeed(s.dir, optimistic, dirEntries)
			})
		}

	}

	if err := wg.Wait(); openErr == nil {
		openErr = err
	}
	return openErr
}

func (s *BaseRoSnapshots) Ranges(align bool) []Range {
	view := s.View()
	defer view.Close()
	return view.Ranges(align)
}

func (s *BaseRoSnapshots) OptimisticalyOpenFolder() { _ = s.OpenFolder() }
func (s *BaseRoSnapshots) OpenFolder() error {
	var retired retiredSegments
	err := func() error {
		s.dirtyLock.Lock()
		defer s.dirtyLock.Unlock()
		// Publish under the same lock (and even on error), else the detached segments leak:
		// removed from dirty, never closed, never reclaimed.
		defer func() { s.recalcVisibleFiles(s.alignMin, retired) }()

		files, err := AllTypedSegments(s.dir, s.Types())
		if err != nil {
			return err
		}

		list := make([]string, 0, len(files))
		for i := range files {
			f := &files[i]
			_, fName := filepath.Split(f.Path)
			list = append(list, fName)
		}
		// Segments whose file vanished from disk leave the visible set; retire them so
		// their fds close only after readers of the current generation drain.
		retired = s.retireSegmentsNotInList(mvcc.RetireReasonWasDeletedFromDisk, list)
		return s.openSegments(list, true, false)
	}()
	if err != nil {
		return fmt.Errorf("OpenFolder: %w", err)
	}

	wasReady := s.segmentsReady.Swap(true)
	if !wasReady {
		if s.downloadReady.Load() {
			s.ready.Set()
		}
	}
	return nil
}

// OpenList retires segments whose filenames are absent from fileNames, then opens
// segments selected by the list. A recognized index name selects the segment of
// the same type, range and version. A v0.0 index selects the current version.
// Strict mode stops at the first missing segment without an error and fails on
// any other open error; optimistic mode skips each segment it cannot open. Both
// modes skip ranges held by builders and panic if the version check finds an
// unsupported Caplin segment on disk.
func (s *BaseRoSnapshots) OpenList(fileNames []string, optimistic bool) error {
	var retired retiredSegments
	err := func() error {
		s.dirtyLock.Lock()
		defer s.dirtyLock.Unlock()
		defer func() { s.recalcVisibleFiles(s.alignMin, retired) }()

		retired = s.retireSegmentsNotInList(mvcc.RetireReasonWasDeletedFromDisk, fileNames)
		return s.openSegments(fileNames, true, optimistic)
	}()
	if err != nil {
		return fmt.Errorf("OpenList: %w", err)
	}

	wasReady := s.segmentsReady.Swap(true)
	if !wasReady {
		if s.downloadReady.Load() {
			s.ready.Set()
		}
	}
	return nil
}

func (s *BaseRoSnapshots) OpenSegments(types []snaptype.Type, alignMin bool) error {
	s.dirtyLock.Lock()
	defer s.dirtyLock.Unlock()
	defer s.recalcVisibleFiles(alignMin, nil)

	files, err := AllTypedSegments(s.dir, types)
	if err != nil {
		return err
	}
	list := make([]string, 0, len(files))
	for i := range files {
		f := &files[i]
		_, fName := filepath.Split(f.Path)
		list = append(list, fName)
	}

	// Do not call detachNotInList(list) here. list only contains segments of the
	// requested types; calling it would drop all other types (e.g. Transactions) from dirty.
	// Stale entries for the requested types are cleaned by the next OpenFolder call.
	if err := s.openSegments(list, true, false); err != nil {
		return err
	}
	return nil
}

func (s *BaseRoSnapshots) Close() {
	if s == nil {
		return
	}
	s.dirtyLock.Lock()
	defer s.dirtyLock.Unlock()

	// Hand the segments to the outgoing generation instead of closing them here: generations
	// share them, so a reader pinned to any older one would lose its Decompressor mid-read.
	// The last reader to drain closes them; the files themselves stay on disk.
	detached := s.retireSegmentsNotInList(mvcc.RetireReasonWasDeletedFromDisk, nil)
	s.recalcVisibleFiles(s.alignMin, detached)
}

// retireSegmentsNotInList detaches segments whose file is not in `protect` and marks their
// reclaim disposition per reason (mirrors db/state.retireFilesNotInList), returning them for
// the outgoing visible generation. Must be called with dirtyLock held.
func (s *BaseRoSnapshots) retireSegmentsNotInList(reason mvcc.RetireReason, protect []string) retiredSegments {
	detached := s.detachNotInList(protect)
	retire(reason, detached)
	return detached
}

// detachNotInList removes from dirty every segment whose file name is not in `protect`
// and returns them without closing; the caller owns closing or retiring them. Must be
// called with dirtyLock held.
func (s *BaseRoSnapshots) detachNotInList(protect []string) retiredSegments {
	protectFiles := make(map[string]struct{}, len(protect))
	for _, f := range protect {
		protectFiles[f] = struct{}{}
	}
	total := 0
	for _, t := range s.enums {
		total += s.dirty[t].Len()
	}
	detached := make([]*DirtySegment, 0, total)
	for _, t := range s.enums {
		toDelete := make([]*DirtySegment, 0, s.dirty[t].Len())
		s.dirty[t].Walk(func(segs []*DirtySegment) bool {
			for _, seg := range segs {
				if _, ok := protectFiles[seg.FileName()]; ok {
					continue
				}
				toDelete = append(toDelete, seg)
			}
			return true
		})
		for _, seg := range toDelete {
			s.dirty[t].Delete(seg)
		}
		detached = append(detached, toDelete...)
	}
	return detached
}

// FindOpenSegment returns tree's already-open segment named fName, if any.
func FindOpenSegment(tree *btree.BTreeG[*DirtySegment], fName string) (*DirtySegment, bool) {
	return findOpenSegment(tree, func(sn *DirtySegment) bool { return sn.FileName() == fName })
}

func findOpenSegment(tree *btree.BTreeG[*DirtySegment], match func(*DirtySegment) bool) (sn *DirtySegment, ok bool) {
	tree.Walk(func(segs []*DirtySegment) bool {
		for _, sn2 := range segs {
			if sn2.Decompressor == nil { // it's ok if some segment was not able to open
				continue
			}
			if match(sn2) {
				sn, ok = sn2, true
				return false
			}
		}
		return true
	})
	return sn, ok
}

// ClassifyOpenErr says how a snapshot-listing loop proceeds after a segment
// open error: stop the whole listing (stop), fail hard (failErr), or, when
// neither, skip just this file.
func ClassifyOpenErr(err error, optimistic bool) (stop bool, failErr error) {
	if errors.Is(err, os.ErrNotExist) {
		return !optimistic, nil
	}
	if optimistic {
		return false, nil
	}
	return false, err
}

// supersededEqualRangeVersions splits out older duplicates of an identical [from,to).
// buildVisibleSegments serves the newest of such a pair, so findOverlaps must not delete it:
// FilterExt sorts equal ranges by ascending version, which would otherwise mark the newer
// file as the overlapped one and leave the reader pointing at a file that is about to go.
func supersededEqualRangeVersions(list []snaptype.FileInfo) (kept, superseded []snaptype.FileInfo) {
	type rangeKey struct {
		grouping string
		from, to uint64
	}
	newest := make(map[rangeKey]int, len(list))
	drop := make(map[string]struct{})
	for i := range list {
		k := rangeKey{list[i].GetGrouping(), list[i].From, list[i].To}
		j, seen := newest[k]
		if !seen {
			newest[k] = i
			continue
		}
		if list[j].Version.Less(list[i].Version) {
			drop[list[j].Path] = struct{}{}
			newest[k] = i
		} else {
			drop[list[i].Path] = struct{}{}
		}
	}
	if len(drop) == 0 {
		return list, nil
	}
	kept = make([]snaptype.FileInfo, 0, len(list)-len(drop))
	superseded = make([]snaptype.FileInfo, 0, len(drop))
	for i := range list {
		if _, ok := drop[list[i].Path]; ok {
			superseded = append(superseded, list[i])
			continue
		}
		kept = append(kept, list[i])
	}
	return kept, superseded
}

// keepUnindexedlyCovered moves back any removal whose covering superset has no index on
// disk. buildVisibleSegments requires IsIndexed, so unlinking an indexed subset for an
// unindexed superset leaves the range unreadable until someone rebuilds indexes.
func keepUnindexedlyCovered(dirPath string, keep, remove []snaptype.FileInfo) ([]snaptype.FileInfo, []snaptype.FileInfo) {
	if len(remove) == 0 {
		return keep, remove
	}
	indexed := make([]snaptype.FileInfo, 0, len(keep))
	for i := range keep {
		if isIndexedOnDisk(dirPath, keep[i]) {
			indexed = append(indexed, keep[i])
		}
	}
	stillRemove := make([]snaptype.FileInfo, 0, len(remove))
	for i := range remove {
		if remove[i].From == remove[i].To || hasIndexedKeeper(indexed, &remove[i]) {
			stillRemove = append(stillRemove, remove[i])
			continue
		}
		keep = append(keep, remove[i])
	}
	return keep, stillRemove
}

func hasIndexedKeeper(indexed []snaptype.FileInfo, rm *snaptype.FileInfo) bool {
	for i := range indexed {
		k := &indexed[i]
		if k.GetGrouping() != rm.GetGrouping() || k.Path == rm.Path {
			continue
		}
		if k.From <= rm.From && k.To >= rm.To {
			return true
		}
	}
	return false
}

func isIndexedOnDisk(dirPath string, f snaptype.FileInfo) bool {
	if f.Type == nil {
		return false
	}
	for _, name := range f.Type.IdxFileNames(f.From, f.To) {
		ok, err := dir.FileExist(filepath.Join(dirPath, name))
		if err != nil || !ok {
			return false
		}
	}
	return true
}

func (s *BaseRoSnapshots) RemoveOverlaps(onDelete func(l []string) error) error {
	notOwned := func(f snaptype.FileInfo) bool { return !s.HasType(f.Type) }
	list, err := snaptype.Segments(s.dir)
	if err != nil {
		return err
	}
	list = slices.DeleteFunc(list, notOwned)
	list, superseded := supersededEqualRangeVersions(list)
	// A hidden file covers nothing yet: its smaller files stay until every type has its range.
	hidden := s.hiddenFiles()
	keepHidden := slices.DeleteFunc(slices.Clone(list), func(f snaptype.FileInfo) bool { return !hidden(f) })
	keepSegments, segmentsToRemove := findOverlaps(slices.DeleteFunc(list, hidden))
	keepSegments = append(keepSegments, keepHidden...)
	segmentsToRemove = append(segmentsToRemove, superseded...)
	if s.keepUnindexedlyCovered {
		keepSegments, segmentsToRemove = keepUnindexedlyCovered(s.dir, keepSegments, segmentsToRemove)
	}

	keepNames := make([]string, 0, len(keepSegments))
	for i := range keepSegments {
		keepNames = append(keepNames, keepSegments[i].Name())
	}

	idxList, err := snaptype.IdxFiles(s.dir)
	if err != nil {
		return err
	}
	idxList = slices.DeleteFunc(idxList, notOwned)
	idxList, supersededIdx := supersededEqualRangeVersions(idxList)
	_, coveredIdx := findOverlaps(slices.DeleteFunc(idxList, hidden))
	accessorsToRemove := slices.Concat(coveredIdx, supersededIdx)

	// Notify the seeder before deletion. Includes idx overlaps whose .seg is already gone
	// (kill between deletes): those have no DirtySegment, so reclamation can't reach them.
	if onDelete != nil {
		toRemove := make([]string, 0, len(segmentsToRemove)+len(accessorsToRemove))
		for i := range segmentsToRemove {
			toRemove = append(toRemove, segmentsToRemove[i].Path)
		}
		for i := range accessorsToRemove {
			toRemove = append(toRemove, accessorsToRemove[i].Path)
		}
		relativePaths, err := toRelativePaths(s.dir, toRemove)
		if err != nil {
			return err
		}
		if len(relativePaths) > 0 {
			if err := onDelete(relativePaths); err != nil {
				return fmt.Errorf("onDelete: %w", err)
			}
		}
	}

	// Retire the subsumed segments. The pin defers reclaim until v.Close or the last
	// reader drains. Reclaim unlinks files under dirtyLock.
	v := s.View()
	defer v.Close()
	func() {
		s.dirtyLock.Lock()
		defer s.dirtyLock.Unlock()
		retired := s.retireSegmentsNotInList(mvcc.RetireReasonMerged, keepNames)
		s.recalcVisibleFiles(s.alignMin, retired)
	}()

	// The merge is already committed by this point, so a leftover that cannot be unlinked must not
	// be reported as a failed merge.
	if err := s.RemoveOwnTmpFiles(); err != nil {
		s.logger.Warn("[snapshots] could not sweep leftover .tmp files", "err", err)
	}

	entries, err := dir.ReadDir(s.dir)
	if err != nil {
		s.logger.Warn("[snapshots] could not read directory for covered indexes", "err", err)
	}
	orphaned := slices.DeleteFunc(coveredIdx, func(idx snaptype.FileInfo) bool {
		if err != nil || idx.To < idx.From {
			return true
		}
		mask := snaptype.SegmentFileMask(idx.From, idx.To, idx.Type.Enum()) + "*"
		return slices.ContainsFunc(entries, func(e os.DirEntry) bool {
			matched, _ := filepath.Match(mask, e.Name())
			return matched && filepath.Ext(e.Name()) != ".torrent"
		})
	})
	s.removeOrphanedIdx(append(supersededIdx, orphaned...))
	return nil
}

// RemoveOwnTmpFiles unlinks leftover .tmp files of this collection's own types, leaving those of
// any other collection compressing into the same directory. Safe only while this collection has no
// compression in flight, since its own in-progress .tmp is indistinguishable from a leftover.
func (s *BaseRoSnapshots) RemoveOwnTmpFiles() error {
	tmpFiles, err := snaptype.TmpFiles(s.dir)
	if err != nil {
		return err
	}
	var errs []error
	for _, f := range tmpFiles {
		if !s.ownsTmpFile(f) {
			continue
		}
		if err := s.removeFile(f); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ownsTmpFile reports whether a .tmp in the snapshot dir could have been produced by this
// collection. A name that does not parse is attributed to nobody and is left alone.
//
// Match on the resolved Type, not TypeString: TypeString is the raw name segment from the
// filename, which for an index .tmp is the index's own name (e.g. "transactions-to-block"),
// not its owning type's name (e.g. "transactions") — those two only coincide for segment files.
func (s *BaseRoSnapshots) ownsTmpFile(path string) bool {
	fileInfo, _, ok := snaptype.ParseFileName(s.dir, filepath.Base(path))
	if !ok || fileInfo.Type == nil {
		return false
	}
	return s.HasType(fileInfo.Type)
}

// removeOrphanedIdx unlinks the superseded index files neither a dirty segment nor a pinned
// retired one has open. The read lock spans the unlink, or openSegments could reopen one.
func (s *BaseRoSnapshots) removeOrphanedIdx(superseded []snaptype.FileInfo) {
	if len(superseded) == 0 {
		return
	}
	s.dirtyLock.RLock()
	defer s.dirtyLock.RUnlock()

	held := make(map[string]struct{})
	hold := func(seg *DirtySegment) {
		for _, index := range seg.indexes {
			if index != nil {
				held[index.FilePath()] = struct{}{}
			}
		}
	}
	for _, t := range s.enums {
		s.dirty[t].Walk(func(segs []*DirtySegment) bool {
			for _, seg := range segs {
				hold(seg)
			}
			return true
		})
	}
	s.forEachRetired(hold)

	orphans := make([]string, 0, len(superseded))
	for i := range superseded {
		if _, ok := held[superseded[i].Path]; ok {
			continue
		}
		orphans = append(orphans, superseded[i].Path)
	}
	removeOldFiles(orphans) // pairs each file with its .torrent, as reclamation does
}

func toRelativePaths(basePath string, absolutePaths []string) (relativePaths []string, err error) {
	relativePaths = make([]string, len(absolutePaths))
	for i, f := range absolutePaths {
		relativePaths[i], err = filepath.Rel(basePath, f)
		if err != nil {
			return nil, fmt.Errorf("rel: %w", err)
		}
		relativePaths[i] = filepath.ToSlash(relativePaths[i])
	}
	return relativePaths, nil
}

type snapshotNotifier interface {
	OnNewSnapshot()
}

// ErrSegmentsNotReady reports that the segments this scan would index have not
// all arrived yet. During bootstrap that is the normal state for a while, so a
// caller that retries makes progress where one that treats it as final does not.
var ErrSegmentsNotReady = errors.New("not all snapshot segments are available")

// ProducerMarks records which files a local producer is part-way through
// writing, so nothing mints a torrent over bytes that are still moving.
type ProducerMarks interface {
	MarkProducing(name string)
	ClearProducing(name string)
}

// SetProducerMarks wires the producer-state dependency. Production passes the
// inventory; tools and tests leave it nil and nothing is marked.
func (s *BaseRoSnapshots) SetProducerMarks(m ProducerMarks) {
	s.producerMarks.Store(&m)
}

func (s *BaseRoSnapshots) markProducing(names []string) {
	m := s.producerMarks.Load()
	if m == nil {
		return
	}
	for _, n := range names {
		(*m).MarkProducing(n)
	}
}

func (s *BaseRoSnapshots) clearProducing(names []string) {
	m := s.producerMarks.Load()
	if m == nil {
		return
	}
	for _, n := range names {
		(*m).ClearProducing(n)
	}
}

func (s *BaseRoSnapshots) BuildMissedIndices(ctx context.Context, logPrefix string, notifier snapshotNotifier, dirs datadir.Dirs, cc *chain.Config, logger log.Logger) error {
	if !s.Cfg().ProduceE2 && s.IndicesMax() == 0 {
		if s.SegmentsMax() == 0 {
			return nil
		}
		return errors.New("please remove --snap.stop, erigon can't work without creating basic indices")
	}
	if !s.Cfg().ProduceE2 {
		return nil
	}
	if !s.SegmentsReady() {
		return fmt.Errorf("%w: segments max=%d, indices max=%d, download ready=%t",
			ErrSegmentsNotReady, s.SegmentsMax(), s.IndicesMax(), s.DownloadReady())
	}

	// wait for Downloader service to download all expected snapshots
	if _, err := snaptype.GetIndexSalt(dirs.Snap, logger); err != nil {
		return fmt.Errorf("can't build missed indices: %w", err)
	}
	if err := s.IndexMissed(ctx, logPrefix, dirs.Tmp, cc, logger); err != nil {
		return err
	}
	if notifier != nil {
		notifier.OnNewSnapshot()
	}
	return nil
}

// delete removes the named segment from dirty and returns it (nil if not found) so
// the caller can retire it. Physical unlink happens later, at the reader watermark. Must
// be called with dirtyLock held.
func (s *BaseRoSnapshots) delete(fileName string) *DirtySegment {
	var delSeg *DirtySegment
	var dirtySegments *btree.BTreeG[*DirtySegment]

	_, fName := filepath.Split(fileName)
	for _, t := range s.enums {
		found := false
		s.dirty[t].Walk(func(segs []*DirtySegment) bool {
			for _, sn := range segs {
				if sn.Decompressor == nil {
					continue
				}
				if sn.FileName() != fName {
					continue
				}
				delSeg = sn
				dirtySegments = s.dirty[t]
				found = true
				return false
			}
			return true
		})
		if found {
			break
		}
	}
	if delSeg == nil || dirtySegments == nil {
		// Not tracked in the dirty set. Fall through to a direct disk
		// unlink so a caller like pruneBlockSnapshots (stage_snapshots.go)
		// gets the same net effect as for tracked segments — otherwise
		// prune leaves the .seg on disk after Downloader.Delete has
		// removed its .torrent, and every subsequent retire round
		// re-fires the same no-op Delete cycle. Deletion stays idempotent
		// via removeOldFiles' os.ErrNotExist handling.
		toRemove := []string{filepath.Join(s.dir, fName)}
		if fi, _, ok := snaptype.ParseFileName(s.dir, fName); ok && fi.Type != nil {
			for _, idxName := range fi.Type.IdxFileNames(fi.From, fi.To) {
				toRemove = append(toRemove, filepath.Join(s.dir, idxName))
			}
		}
		removeOldFiles(toRemove)
		return nil
	}
	dirtySegments.Delete(delSeg)
	return delSeg
}

// retireFiles drops the named segments from the live set. Physical unlink is deferred
// to the reader watermark via the generation chain, so files pinned by open views survive.
func (s *BaseRoSnapshots) retireFiles(reason mvcc.RetireReason, fileNames ...string) error {
	if s == nil {
		return nil
	}

	s.dirtyLock.Lock()
	defer s.dirtyLock.Unlock()

	var retired retiredSegments
	for _, fileName := range fileNames {
		if sn := s.delete(fileName); sn != nil {
			retired = append(retired, sn)
		}
	}
	retire(reason, retired)
	s.recalcVisibleFiles(s.alignMin, retired)
	return nil
}

// RetireFilesBelow retires VISIBLE segments of type typ ending below blockTo, handing their
// files (.seg + indexes) to onDelete for the seeder. Reads visible only — invisible garbage
// is the merge clean-up's job. The View pins the generation for both the read and the
// deferred unlink.
func (s *BaseRoSnapshots) RetireFilesBelow(typ snaptype.Type, blockTo uint64, onDelete func(l []string) error) (bool, error) {
	if s == nil {
		return false, nil
	}

	v := s.View()
	defer v.Close()
	segs := v.Segments(typ)

	wouldRetireEveryFile := len(segs) > 0 && blockTo > segs[len(segs)-1].To()
	if wouldRetireEveryFile {
		return false, nil
	}

	var names, paths []string
	for _, sn := range segs {
		if sn.To() >= blockTo {
			continue
		}
		names = append(names, sn.src.FileName())
		paths = append(paths, sn.src.SetMemberPaths(s.dir)...)
	}
	if len(names) == 0 {
		return false, nil
	}

	if onDelete != nil {
		if err := onDelete(paths); err != nil {
			return false, fmt.Errorf("onDelete: %w", err)
		}
	}

	if err := s.retireFiles(mvcc.RetireReasonAged, names...); err != nil {
		return false, err
	}
	s.logger.Info("[snapshots] retired old block files", "type", typ.Name(), "removed", len(names), "blockTo", blockTo)
	return true, nil
}

// RetireFilesAbove keeps all files when blockNum is zero. Otherwise it retires
// visible segments and merged segments hidden for alignment if their exclusive
// end exceeds blockNum. If supplied, onDelete receives their segment and index
// paths before retirement. Pinned readers delay file removal.
func (s *BaseRoSnapshots) RetireFilesAbove(blockNum uint64, onDelete func(l []string) error) error {
	if s == nil {
		return nil
	}

	v := s.View()
	defer v.Close()
	var names, paths []string
	retire := func(sn *DirtySegment) {
		if !BlockFileRetainedUnderCap(sn.To(), blockNum) {
			names = append(names, sn.FileName())
			paths = append(paths, sn.SetMemberPaths(s.dir)...)
		}
	}
	for _, t := range s.types {
		for _, sn := range v.Segments(t) {
			retire(sn.src)
		}
	}
	s.dirtyLock.RLock()
	for sn := range s.mergedFilesNotInEveryType() { // not visible, but shown again once the files under it are gone
		retire(sn)
	}
	s.dirtyLock.RUnlock()
	if len(names) == 0 {
		return nil
	}

	if onDelete != nil {
		if err := onDelete(paths); err != nil {
			return fmt.Errorf("onDelete: %w", err)
		}
	}
	return s.retireFiles(mvcc.RetireReasonAged, names...)
}

func snapshotDirEntries(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read dir %s: %w", dir, err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			names = append(names, e.Name())
		}
	}
	return names, nil
}

// SetDownloadable installs the predicate that answers whether a name is the
// downloader's.
//
// A producer decides what is missing by looking at the disk, which cannot see
// that the name it is about to write is one the swarm has already agreed.
// Without this, a build races that download and the node ends up holding a
// file under a name whose agreed bytes are something else — whichever of the
// two lands second wins.
func (s *BaseRoSnapshots) SetDownloadable(fn func(name string) bool) {
	if fn == nil {
		s.downloadable.Store(nil)
		return
	}
	s.downloadable.Store(&fn)
}

// IndexWaitBound is how long a download owns a name before the wait is
// reported. It never ends the wait: a locally built index is not the file the
// downloader is fetching, so building one would leave the node holding bytes
// it cannot advertise.
const IndexWaitBound = 10 * time.Minute

// SetIndexWaitClock overrides the clock the wait bound is measured against.
func (s *BaseRoSnapshots) SetIndexWaitClock(fn func() time.Time) {
	if fn == nil {
		s.indexWaitNow.Store(nil)
		return
	}
	s.indexWaitNow.Store(&fn)
}

func (s *BaseRoSnapshots) indexWaitClock() time.Time {
	if fn := s.indexWaitNow.Load(); fn != nil {
		return (*fn)()
	}
	return time.Now()
}

// overdue reports whether this name has been waited on for longer than the
// bound, rearming so a wait that goes on is reported once per bound rather
// than once per sweep. A download that resolves stops being asked about, so
// the entry simply goes stale.
func (s *BaseRoSnapshots) overdue(name string) bool {
	now := s.indexWaitClock()
	s.indexWaitMu.Lock()
	defer s.indexWaitMu.Unlock()
	if s.indexWaitSince == nil {
		s.indexWaitSince = map[string]time.Time{}
	}
	first, seen := s.indexWaitSince[name]
	if !seen {
		s.indexWaitSince[name] = now
		return false
	}
	if now.Sub(first) <= IndexWaitBound {
		return false
	}
	s.indexWaitSince[name] = now
	return true
}

// IsDownloadable reports whether the downloader owns this name. A producer
// asks before writing it: the copy that lands second sits beside the other's
// accessor, and an accessor's offsets mean nothing against bytes it was not
// built from.
//
// Publication, not a live transfer, is the question. A name is the
// downloader's from the moment it is published, so the answer does not change
// while a fetch starts, stalls or is retried.
func (s *BaseRoSnapshots) IsDownloadable(name string) bool {
	_, ok := s.anyDownloadable([]string{name})
	return ok
}

// anyDownloadable reports the first of these names the downloader owns.
func (s *BaseRoSnapshots) anyDownloadable(names []string) (string, bool) {
	fn := s.downloadable.Load()
	if fn == nil {
		return "", false
	}
	for _, name := range names {
		if (*fn)(name) {
			return name, true
		}
	}
	return "", false
}

type indexJob struct {
	t            snaptype.Enum
	from, to     uint64
	seg          *DirtySegment
	info         snaptype.FileInfo
	idxNames     []string
	indexBuilder snaptype.IndexBuilder
}

func (s *BaseRoSnapshots) claimIndexJobs() []indexJob {
	s.dirtyLock.Lock()
	defer s.dirtyLock.Unlock()

	var jobs []indexJob
	for _, t := range s.enums {
		s.dirty[t].Reverse(func(segment *DirtySegment) bool {
			if segment.IsIndexed() {
				return true
			}
			if t >= snaptype.MinCaplinStateEnum && t < snaptype.MaxCaplinEnum && hasWrongWordCount(segment) {
				return true
			}
			// Skip if a merge/dump/another recovery is already building this
			// (type, range); otherwise claim it so we don't double-build.
			from, to := segment.From(), segment.To()
			if !s.tryAcquireRange(t, from, to) {
				return true
			}
			info, _, ok := snaptype.ParseFileName(s.dir, segment.FileName())
			if !ok {
				s.ReleaseRange(t, from, to)
				return true
			}
			segment.closeIdx()
			jobs = append(jobs, indexJob{
				t: t, from: from, to: to, seg: segment, info: info,
				idxNames: t.Type().IdxFileNames(from, to), indexBuilder: s.IndexBuilder(t.Type()),
			})
			return true
		})
	}
	return jobs
}

// indexJobsToBuild drops the claimed jobs that must not be built and releases
// their ranges: an index that reached the directory after the folder was opened,
// a segment too closed for that check to look, and an index already in flight.
// The survivors are marked as being produced.
func (s *BaseRoSnapshots) indexJobsToBuild(jobs []indexJob, logPrefix string, logger log.Logger) ([]indexJob, error) {
	dirEntries, err := snapshotDirEntries(s.dir)
	if err != nil {
		return nil, err
	}
	build := make([]indexJob, 0, len(jobs))
	for i := range jobs {
		job := &jobs[i]
		// IsIndexed answers from memory, so an index that reached the directory
		// after the folder was opened still reads as missing. Rebuilding it would
		// replace bytes a hash may already describe.
		_ = job.seg.OpenIdxIfNeed(s.dir, true, dirEntries)
		if job.seg.IsIndexed() {
			s.ReleaseRange(job.t, job.from, job.to)
			continue
		}
		// Opening an index needs its segment open, so a closed segment means the
		// check above reported nothing without having been able to look. Logged
		// because a segment that never opens would otherwise defer in silence.
		if job.seg.Decompressor == nil {
			logger.Debug(fmt.Sprintf("[%s] segment not open, deferring its index decision", logPrefix),
				"seg", job.info.Name())
			s.ReleaseRange(job.t, job.from, job.to)
			continue
		}
		// Missing on disk is not the same as needed: an index whose name the
		// downloader owns is awaited, not absent.
		if coming, ok := s.anyDownloadable(job.idxNames); ok {
			if s.overdue(coming) {
				logger.Warn(fmt.Sprintf("[%s] index has been coming for longer than %s, still waiting", logPrefix, IndexWaitBound),
					"seg", job.info.Name(), "index", coming)
			} else {
				logger.Debug(fmt.Sprintf("[%s] index is already coming, not building it", logPrefix),
					"seg", job.info.Name(), "index", coming)
			}
			s.ReleaseRange(job.t, job.from, job.to)
			continue
		}
		onDisk, _ := indexFileOnDisk(s.dir, job.idxNames)
		logger.Info(fmt.Sprintf("[%s] building index locally", logPrefix),
			"seg", job.info.Name(), "indexes", strings.Join(job.idxNames, ","), "onDisk", onDisk)
		s.markProducing(job.idxNames)
		build = append(build, *job)
	}
	return build, nil
}

func (s *BaseRoSnapshots) IndexMissed(ctx context.Context, logPrefix, tmpDir string, chainConfig *chain.Config, logger log.Logger) error {
	//log.Log(lvl, "[snapshots] Build indices", "from", min)

	ps := background.NewProgressSet()
	startIndexingTime := time.Now()

	logEvery := time.NewTicker(20 * time.Second)
	defer logEvery.Stop()

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(estimate.IndexSnapshot.Workers())
	finish := make(chan struct{})

	go func() {
		for {
			select {
			case <-logEvery.C:
				alloc, sys := dbg.MemUsage()
				logger.Info(fmt.Sprintf("[%s] Indexing", logPrefix), "progress", ps.String(), "total-indexing-time", time.Since(startIndexingTime).Round(time.Second).String(), "alloc", common.ByteCount(alloc), "sys", common.ByteCount(sys))
			case <-finish:
				return
			case <-ctx.Done():
				return
			}
		}
	}()

	var fmu sync.Mutex
	failedIndexes := make(map[string]error, 0)
	jobs, err := s.indexJobsToBuild(s.claimIndexJobs(), logPrefix, logger)
	if err != nil {
		return err
	}
	newIdxBuilt := len(jobs) > 0

	for i := range jobs {
		job := jobs[i]
		g.Go(func() error {
			defer s.ReleaseRange(job.t, job.from, job.to)
			defer s.clearProducing(job.idxNames)
			p := &background.Progress{}
			ps.Add(p)
			defer ps.Delete(p)
			logger.Info("[accessor-origin] building an accessor", "site", "index-missed", "file", job.info.Name())
			if err := job.t.BuildIndexes(gCtx, job.info, job.indexBuilder, chainConfig, tmpDir, p, log.LvlInfo, logger); err != nil {
				// unsuccessful indexing should allow other indexing to finish
				fmu.Lock()
				failedIndexes[job.info.Name()] = err
				fmu.Unlock()
			}
			return nil
		})
	}

	var ie error

	go func() {
		defer close(finish)
		// g's task always returns nil; failures route through failedIndexes below.
		_ = g.Wait()

		fmu.Lock()
		for fname, err := range failedIndexes {
			logger.Error(fmt.Sprintf("[%s] Indexing failed", logPrefix), "file", fname, "error", err)
			ie = fmt.Errorf("%s: %w", fname, err) // report the last one anyway
		}
		fmu.Unlock()
	}()

	// Block main thread
	select {
	case <-finish:
	case <-ctx.Done():
		return fmt.Errorf("can't build missed indices: %w", ctx.Err())
	}
	if ie != nil {
		return fmt.Errorf("can't build missed indices: %w", ie)
	}
	if newIdxBuilt {
		if ents, derr := os.ReadDir(s.dir); derr == nil {
			var names []string
			for _, e := range ents {
				names = append(names, e.Name())
			}
			fmt.Printf("DBG post-build dir=%s files=%v\n", s.dir, names)
		}
		if err := s.OpenFolder(); err != nil {
			return err
		}
		s.LogStat("missed-idx:open")
	}
	return nil
}

// View pins one whole generation of files for its entire life: a tx passes through
// many methods and can't predict which types get read, so every type stays readable
// until Close drops the single pin.
type View struct {
	s *BaseRoSnapshots
	*snapshotVisible
}

func (s *BaseRoSnapshots) View() *View {
	return &View{s: s, snapshotVisible: s.acquireVisible()}
}

// Join pins the generation this view already holds, so a second reader answers
// from it rather than from whatever is current. The caller's own pin keeps the
// generation alive, so this needs no retry against s.visible.
func (v *View) Join() *View {
	if v == nil || v.s == nil {
		return nil
	}
	v.snapshotVisible.refcnt.Add(1)
	return &View{s: v.s, snapshotVisible: v.snapshotVisible}
}

func (v *View) Close() {
	if v == nil || v.s == nil {
		return
	}
	v.s.releaseVisible(v.snapshotVisible)
	v.s = nil
}

var noop = func() {}

func (s *BaseRoSnapshots) ViewType(t snaptype.Type) *RoTx {
	v := s.acquireVisible()
	rotx := v.segments[t.Enum()].BeginRo()
	rotx.release = func() { s.releaseVisible(v) }
	return rotx
}

func (s *BaseRoSnapshots) ViewSingleFile(t snaptype.Type, blockNum uint64) (segment *VisibleSegment, ok bool, close func()) {
	segmentRotx := s.ViewType(t)

	for _, seg := range segmentRotx.Segments {
		if !(blockNum >= seg.from && blockNum < seg.to) {
			continue
		}
		return seg, true, segmentRotx.Close
	}
	segmentRotx.Close()
	return nil, false, noop
}

func (v *View) Segments(t snaptype.Type) VisibleSegments {
	return v.segments[t.Enum()]
}

// BlocksAvailable is BaseRoSnapshots.BlocksAvailable for the generation this view pins,
// which can be behind the live one.
func (v *View) BlocksAvailable() uint64 {
	if v == nil || v.s == nil {
		return 0
	}

	return v.s.idxAvailabilityOf(v.snapshotVisible)
}

// Generation identifies the immutable view pinned by v within its snapshot manager.
func (v *View) Generation() uint64 {
	if v == nil || v.snapshotVisible == nil {
		return 0
	}
	return v.generation
}

func (v *View) Segment(t snaptype.Type, blockNum uint64) (*VisibleSegment, bool) {
	for _, seg := range v.segments[t.Enum()] {
		if !(blockNum >= seg.from && blockNum < seg.to) {
			continue
		}
		return seg, true
	}
	return nil, false
}

func (v *View) Ranges(align bool) (ranges []Range) {
	if !align {
		for _, sn := range v.Segments(v.s.baseSegType) {
			ranges = append(ranges, sn.Range)
		}

		return ranges
	}

	var alignedRangeTo *uint64

	for _, t := range v.s.types {
		maxRangeTo := uint64(0)

		for _, sn := range v.Segments(t) {
			if sn.Range.to > maxRangeTo {
				maxRangeTo = sn.Range.to
			}
		}

		if alignedRangeTo == nil {
			alignedRangeTo = &maxRangeTo
			continue
		}

		if maxRangeTo < *alignedRangeTo {
			alignedRangeTo = &maxRangeTo
		}
	}

	for _, sn := range v.Segments(v.s.baseSegType) {
		if alignedRangeTo != nil && sn.Range.to > *alignedRangeTo {
			continue
		}

		ranges = append(ranges, sn.Range)
	}

	return ranges
}

// removeOldFiles deletes each file in toDel and returns the subset whose
// primary file was actually removed. Callers that fire deletion
// notifications (NotifyOnFilesDelete → Inventory.RemoveFile) MUST use
// the returned list so Inventory only loses entries whose files truly
// went away on disk. Previously the function discarded errors, letting
// notifications fire for files that survived (mmap locks, transient
// I/O, races) — Inventory then drifted from disk and mode-B's
// straddle rebuild couldn't find files the system claimed gone.
//
// The .torrent sidecar is best-effort regardless: a leftover sidecar
// without its primary is benign (publisher won't seed it).
func removeOldFiles(toDel []string) (deleted []string) {
	return removeOldFilesWith(toDel, dir.RemoveFile)
}

// removeOldFilesWith is the testable inner of removeOldFiles. The remove
// function is parameterised so tests can inject silent-failure scenarios
// (e.g. "file deletion returns nil error but the file stays on disk"
// from mmap locks, permission races, etc.) without needing platform-
// specific filesystem permission tricks.
//
// "Removed" means the primary file is gone after the call: either
// dir.RemoveFile succeeded, or it returned ErrNotExist (someone else
// already removed it). Both produce a disk-Inventory delta that the
// caller should propagate. A genuine failure (file still present and
// remove returned an error) excludes the entry — the Inventory keeps
// pointing at the surviving file.
func removeOldFilesWith(toDel []string, remove func(path string) error) (deleted []string) {
	deleted = make([]string, 0, len(toDel))
	for _, f := range toDel {
		if err := remove(f); err == nil || errors.Is(err, os.ErrNotExist) {
			deleted = append(deleted, f)
		}
		_ = remove(f + ".torrent")
	}
	return deleted
}

// MoveSupersededToMerged is moveToMerged for callers outside the package:
// the merge and overlap-removal paths move a file's bytes before telling
// the seeder, so the seeder can re-point the torrent instead of dropping it.
func MoveSupersededToMerged(root string, toDel []string) (moved []string) {
	return moveToMerged(root, toDel)
}

// moveToMerged moves superseded files under root's merged directory,
// preserving each path relative to root because that relative path is the
// torrent's info.Name. Returns the sources that were moved.
//
// An entry may be absolute or given relative to root in slash form, because the
// two onDelete callers differ: a merge passes merger.FilePaths, RemoveOverlaps
// passes toRelativePaths.
func moveToMerged(root string, toDel []string) (moved []string) {
	moved = make([]string, 0, len(toDel))
	for _, f := range toDel {
		if !filepath.IsAbs(f) {
			f = filepath.Join(root, filepath.FromSlash(f))
		}
		rel, err := filepath.Rel(root, f)
		if err != nil || !filepath.IsLocal(rel) {
			if err := dir.RemoveFile(f); err == nil || errors.Is(err, os.ErrNotExist) {
				moved = append(moved, f)
			}
			_ = dir.RemoveFile(f + ".torrent")
			continue
		}
		held := filepath.Join(root, snaptype.MergedDirName, rel)
		if err := os.MkdirAll(filepath.Dir(held), 0o755); err != nil {
			continue
		}
		if err := os.Rename(f, held); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				continue
			}
		}
		moved = append(moved, f)
		if err := os.Rename(f+".torrent", held+".torrent"); err != nil && !errors.Is(err, os.ErrNotExist) {
			// Held bytes are fetched by info-hash, so bytes no sidecar names are
			// reachable by nobody. Drop the pair rather than strand the data.
			_ = dir.RemoveFile(held)
			_ = dir.RemoveFile(f + ".torrent")
		}
	}
	return moved
}
