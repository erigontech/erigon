package snapshotsync

import (
	"cmp"
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"time"

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/mvcc"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/execution/chain"
)

type Merger struct {
	lvl             log.Lvl
	compressWorkers int
	tmpDir          string
	chainConfig     *chain.Config
	chainDB         kv.RoDB
	logger          log.Logger
	noFsync         bool // fsync is enabled by default, but tests can manually disable
	snCfg           *snapcfg.Cfg
}

func NewMerger(tmpDir string, compressWorkers int, lvl log.Lvl, chainDB kv.RoDB, chainConfig *chain.Config, logger log.Logger) *Merger {
	snCfg := snapcfg.KnownCfgOrDevnet(chainConfig.ChainName)
	return &Merger{tmpDir: tmpDir, compressWorkers: compressWorkers, lvl: lvl, chainDB: chainDB, chainConfig: chainConfig, logger: logger, snCfg: snCfg}
}
func (m *Merger) DisableFsync() { m.noFsync = true }

func (m *Merger) FindMergeRanges(currentRanges []Range, maxBlockNum uint64) (toMerge []Range) {
	cfg := m.snCfg

	epoch := snaptype2.RegimeFor(m.chainConfig)
	minSeg := snaptype.MinSegmentSize(epoch)

	// Ranges within MergeMinAgeSteps of the frontier are held back so peers
	// can finish downloading them before they are consolidated away,
	// mirroring the state-side clamp in Aggregator.mergeLoop; block files
	// age in min-segment units where state ages in steps. Off by default
	// because maxBlockNum is advisory for callers that pass a value
	// unrelated to the frontier.
	holdNearFrontier := dbg.MergeMinAgeSteps > 0
	var mergeCeiling uint64
	if holdNearFrontier {
		clamp := uint64(dbg.MergeMinAgeSteps) * minSeg
		if maxBlockNum > clamp {
			mergeCeiling = maxBlockNum - clamp
		}
	}

	// v4-pair positive detection: a v4 pair is two adjacent ranges
	// whose union tiles a min-segment-size chunk with a non-aligned
	// internal boundary — the two-v4-then-merge lifecycle output on
	// the block side. Both sub-files must exist (v4 #1 from unwind,
	// v4 #2 from retire's tail); together they consolidate into the
	// standard aligned .seg via the same merger pipeline that
	// handles wider consolidation.
	for i := 0; i+1 < len(currentRanges); i++ {
		a := currentRanges[i]
		b := currentRanges[i+1]
		if a.To() != b.From() {
			continue
		}
		if a.From()%minSeg != 0 || b.To()%minSeg != 0 {
			continue
		}
		if a.To()%minSeg == 0 {
			// Internal boundary is aligned — not a v4 pair. Legacy
			// wider-merge algorithm below handles this case.
			continue
		}
		if b.To()-a.From() != minSeg {
			continue
		}
		if holdNearFrontier && b.To() > mergeCeiling {
			continue
		}
		toMerge = append(toMerge, NewRange(a.From(), b.To()))
	}

	for i := len(currentRanges) - 1; i > 0; i-- {
		r := currentRanges[i]
		if holdNearFrontier && r.To() > mergeCeiling {
			continue
		}
		mergeLimit := cfg.MergeLimit(snaptype.Unknown, epoch, r.From())
		if r.To()-r.From() >= mergeLimit {
			continue
		}
		for _, span := range snapcfg.MergeStepsFromCfg(cfg, snaptype.Unknown, epoch, r.From()) {
			if r.To()%span != 0 {
				continue
			}
			if r.To()-r.From() == span {
				break
			}
			aggFrom := r.To() - span
			if !rangesTile(currentRanges, aggFrom, r.To()) {
				continue
			}
			toMerge = append(toMerge, NewRange(aggFrom, r.To()))
			for i >= 0 && currentRanges[i].From() > aggFrom {
				i--
			}
			break
		}
	}
	slices.SortFunc(toMerge, func(i, j Range) int { return cmp.Compare(i.From(), j.From()) })
	return toMerge
}

// rangesTile reports whether ranges cover [from, to) contiguously using
// only whole ranges. A range starting below from cannot contribute:
// filesByRangeOfType drops it, so the merge output would be named for
// blocks it does not contain. That is what a wide v4 #1 straddling the
// merge start produces after a deep unwind.
func rangesTile(ranges []Range, from, to uint64) bool {
	cursor := from
	for _, r := range ranges {
		if r.From() != cursor {
			continue
		}
		if r.To() > to {
			return false
		}
		cursor = r.To()
		if cursor == to {
			return true
		}
	}
	return false
}

func (m *Merger) filesByRange(v *View, from, to uint64) (map[snaptype.Enum][]*DirtySegment, error) {
	toMerge := map[snaptype.Enum][]*DirtySegment{}
	for _, t := range v.s.types {
		toMerge[t.Enum()] = m.filesByRangeOfType(v, from, to, t)
	}

	return toMerge, nil
}

func (m *Merger) filesByRangeOfType(view *View, from, to uint64, snapshotType snaptype.Type) (out []*DirtySegment) {
	for _, sn := range view.Segments(snapshotType) {
		if sn.from < from {
			continue
		}
		if sn.To() > to {
			break
		}

		out = append(out, sn.src)
	}
	return
}

// removeMergeOutput deletes a merge target with its indexes and torrent files.
func removeMergeOutput(sn snaptype.FileInfo) {
	_ = dir.RemoveFile(sn.Path)
	_ = dir.RemoveFile(sn.Path + ".torrent")
	for _, idx := range sn.Type.IdxFileNames(sn.Epoch, sn.From, sn.To) {
		_ = dir.RemoveFile(filepath.Join(sn.Dir(), idx))
		_ = dir.RemoveFile(filepath.Join(sn.Dir(), idx+".torrent"))
	}
}

func (m *Merger) mergeSubSegment(
	ctx context.Context,
	v *View,
	sn snaptype.FileInfo,
	toMerge []*DirtySegment,
	snapDir string,
	doIndex bool,
	indexBuilder snaptype.IndexBuilder,
) (newDirtySegment *DirtySegment, err error) {
	defer func() {
		if err == nil {
			if rec := recover(); rec != nil {
				err = fmt.Errorf("panic: %v", rec)
			}
		}
		if err != nil {
			removeMergeOutput(sn)
		}
	}()
	if len(toMerge) == 0 {
		return
	}
	if newDirtySegment, err = m.merge(ctx, v, toMerge, sn, snapDir, nil); err != nil {
		err = fmt.Errorf("mergeByAppendSegments: %w", err)
		return
	}

	// new way to build index
	if doIndex {
		p := &background.Progress{}
		if err = buildIdx(ctx, sn, indexBuilder, m.chainConfig, m.tmpDir, p, m.lvl, m.logger); err != nil {
			return
		}
		err = newDirtySegment.openIdx(snapDir, nil)
		if err != nil {
			return
		}
	}

	return
}

func buildIdx(ctx context.Context, sn snaptype.FileInfo, indexBuilder snaptype.IndexBuilder, chainConfig *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) error {
	//log.Info("[snapshots] build idx", "file", sn.Name())
	if err := sn.Type.BuildIndexes(ctx, sn, indexBuilder, chainConfig, tmpDir, p, lvl, logger); err != nil {
		return fmt.Errorf("buildIdx: %s: %w", sn.Type, err)
	}
	//log.Info("[snapshots] finish build idx", "file", fName)
	return nil
}

// Merge does merge segments in given ranges
func (m *Merger) Merge(
	ctx context.Context,
	snapshots *BaseRoSnapshots,
	snapTypes []snaptype.Type,
	mergeRanges []Range,
	snapDir string,
	doIndex bool,
	onMerge func(mergedFileNames []string) error,
	onDelete func(context.Context, []string) error,
) (err error) {
	v := snapshots.View()
	defer v.Close()

	if len(mergeRanges) == 0 {
		return nil
	}

	// Claim every (type, range) we're about to produce before writing any file,
	// so openers skip the not-yet-indexed output and no other builder races us.
	// A range we can't fully claim is being built elsewhere — skip it this pass.
	claimed := make([]Range, 0, len(mergeRanges))
	defer func() {
		for _, r := range claimed {
			for _, t := range snapTypes {
				snapshots.ReleaseRange(t.Enum(), r.From(), r.To())
			}
		}
	}()
	for _, r := range mergeRanges {
		ok := true
		for i, t := range snapTypes {
			if !snapshots.TryAcquireRange(t.Enum(), r.From(), r.To()) {
				for _, t2 := range snapTypes[:i] {
					snapshots.ReleaseRange(t2.Enum(), r.From(), r.To())
				}
				ok = false
				break
			}
		}
		if ok {
			claimed = append(claimed, r)
		}
	}
	if len(claimed) == 0 {
		return nil
	}
	mergeRanges = claimed

	logEvery := time.NewTicker(30 * time.Second)
	defer logEvery.Stop()

	in := make(map[snaptype.Enum][]*DirtySegment)
	out := make(map[snaptype.Enum][]*DirtySegment)
	mergedFileNames := make([]string, 0, 16)

	for _, r := range mergeRanges {
		mergedFileNames = mergedFileNames[:0]
		toMerge, err := m.filesByRange(v, r.From(), r.To())
		if err != nil {
			return err
		}
		for snapType, t := range toMerge {
			if out[snapType] == nil {
				out[snapType] = make([]*DirtySegment, 0, len(t))
			}
			out[snapType] = append(out[snapType], t...)
		}

		produced := make([]*DirtySegment, 0, len(snapTypes))
		epoch := snaptype2.RegimeFor(m.chainConfig)
		for _, t := range snapTypes {
			newDirtySegment, err := m.mergeSubSegment(
				ctx,
				v,
				t.FileInfo(snapDir, epoch, r.From(), r.To()),
				toMerge[t.Enum()],
				snapDir,
				doIndex,
				snapshots.IndexBuilder(t),
			)
			if err != nil {
				// A range is all or nothing across its types.
				// mergeSubSegment cleans up only the type that failed, so
				// without this the members already written stay on disk,
				// where the folder scan indexes and advertises them as a
				// range that is missing a type.
				for _, done := range produced {
					done.closeAndRemoveFiles()
				}
				return err
			}
			produced = append(produced, newDirtySegment)
			if in[t.Enum()] == nil {
				in[t.Enum()] = make([]*DirtySegment, 0, len(toMerge[t.Enum()]))
			}
			in[t.Enum()] = append(in[t.Enum()], newDirtySegment)
			mergedFileNames = append(mergedFileNames, newDirtySegment.FilePath())
		}

		snapshots.LogStat("merge")

		if onMerge != nil {
			if err := onMerge(mergedFileNames); err != nil {
				return err
			}
		}

		//TODO: or move it inside `integrateMergedDirtyFiles`, or move `integrateMergedDirtyFiles` here. Merge can be long - means call `integrateMergedDirtyFiles` earlier can make sense.
		toMergeFileNames := make([]string, 0, 16)
		for _, segments := range toMerge {
			for _, segment := range segments {
				toMergeFileNames = append(toMergeFileNames, segment.SetMemberPaths(snapDir)...)
			}
		}
		if onDelete != nil {
			if err := onDelete(ctx, toMergeFileNames); err != nil {
				return fmt.Errorf("merger.Merge: onDelete: %w", err)
			}
		}
	}
	m.integrateMergedDirtyFiles(snapshots, in, out)
	m.logger.Log(m.lvl, "[snapshots] Merge done", "from", mergeRanges[0].from, "to", mergeRanges[0].to)
	return nil
}

func (m *Merger) integrateMergedDirtyFiles(snapshots *BaseRoSnapshots, in, out map[snaptype.Enum][]*DirtySegment) {
	var retired retiredSegments

	snapshots.dirtyLock.Lock()
	defer snapshots.dirtyLock.Unlock()
	// Publish under the same lock so the dirty mutation and the bundle publish are one
	// atomic step (no window for a concurrent open to re-adopt a just-retired file).
	defer func() {
		retire(mvcc.RetireReasonMerged, retired) // merge output is on disk and must be deleted on reclaim
		snapshots.recalcVisibleFiles(snapshots.alignMin, retired)
	}()

	// add new segments
	for enum, newSegs := range in {
		dirtySegments := snapshots.dirty[enum]
		for _, newSeg := range newSegs {
			dirtySegments.Set(newSeg)
			if newSeg.frozen {
				dirtySegments.Walk(func(items []*DirtySegment) bool {
					for _, item := range items {
						if item.frozen || item.from < newSeg.from || item.to > newSeg.to {
							continue
						}
						if out[enum] == nil {
							out[enum] = make([]*DirtySegment, 0, 1)
						}
						out[enum] = append(out[enum], item)
					}
					return true
				})
			}
		}
	}

	// delete old sub segments. out may list the same segment more than once (a merge
	// output subsumes the same subs the frozen-walk re-collects); dedup so each is
	// retired — and later unlinked — exactly once.
	seen := make(map[*DirtySegment]struct{})
	for enum, delSegs := range out {
		dirtySegments := snapshots.dirty[enum]
		inDirtySegments := in[enum]

		for _, delSeg := range delSegs {
			skip := false
			for _, inDSeg := range inDirtySegments {
				if inDSeg.from == delSeg.from && inDSeg.to == delSeg.to {
					skip = true
					break
				}
			}
			if skip {
				continue
			}
			if _, ok := seen[delSeg]; ok {
				continue
			}
			seen[delSeg] = struct{}{}

			dirtySegments.Delete(delSeg)
			retired = append(retired, delSeg)
		}
	}
}

func (m *Merger) merge(ctx context.Context, v *View, toMerge []*DirtySegment, targetFile snaptype.FileInfo, snapDir string, logEvery *time.Ticker) (*DirtySegment, error) {
	var word = make([]byte, 0, 4096)
	var expectedTotal int
	cList := make([]*seg.Decompressor, len(toMerge))
	defer func() {
		for _, d := range cList {
			if d != nil {
				d.Close()
			}
		}
	}()
	for i, cFile := range toMerge {
		d, err := seg.NewDecompressor(cFile.FilePath())
		if err != nil {
			return nil, err
		}
		cList[i] = d
		expectedTotal += d.Count()
	}

	compresCfg := seg.DefaultCfg
	compresCfg.Workers = m.compressWorkers
	f, err := seg.NewCompressor(ctx, "Snapshots merge", targetFile.Path, m.tmpDir, compresCfg, log.LvlTrace, m.logger)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if m.noFsync {
		f.DisableFsync()
	}
	m.logger.Debug("[snapshots] merge", "file", targetFile.Name())

	for _, d := range cList {
		if err := func() error {
			view, err := d.OpenSequentialView()
			if err != nil {
				return err
			}
			defer view.Close()
			g := view.MakeGetter()
			for g.HasNext() {
				word, _ = g.Next(word[:0])
				if err := f.AddWord(word); err != nil {
					return err
				}
			}
			return nil
		}(); err != nil {
			return nil, err
		}
	}
	if f.Count() != expectedTotal {
		return nil, fmt.Errorf("unexpected amount after segments merge. got: %d, expected: %d", f.Count(), expectedTotal)
	}
	if err := f.Compress(); err != nil {
		return nil, err
	}
	sn := &DirtySegment{
		segType: targetFile.Type,
		version: targetFile.Version,
		epoch:   targetFile.Epoch,
		Range:   Range{targetFile.From, targetFile.To},
		frozen:  m.snCfg.IsFrozen(targetFile),
	}

	err = sn.Open(snapDir)
	if err != nil {
		return nil, err
	}
	return sn, nil
}
