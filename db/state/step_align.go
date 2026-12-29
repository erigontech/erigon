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

package state

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/c2h5oh/datasize"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/statecfg"
)

func (a *Aggregator) StepAlignedEnd(stepSize uint64) (end, stoppedEnd uint64, err error) {
	if a.CommitmentDomainStopped(kv.CommitmentDomain) {
		return 0, 0, fmt.Errorf("%s domain is stopped, its files cannot be merged apart from accounts and storage", kv.CommitmentDomain)
	}
	for _, d := range []kv.Domain{kv.CommitmentDomain, kv.CommitmentBinDomain} {
		if a.isDomainFrozen(d) {
			return 0, 0, fmt.Errorf("%s domain is frozen, its files cannot be merged", d)
		}
	}
	dirty := a.DebugBeginDirtyFilesRo()
	defer dirty.Close()
	at := a.BeginFilesRo()
	defer at.Close()
	check := func(name string, files []*FilesItem, visible visibleFiles, accessors statecfg.Accessors) error {
		srcs := make([]*FilesItem, 0, len(visible))
		for _, f := range visible {
			srcs = append(srcs, f.src)
		}
		for _, item := range files {
			if item.canDelete.Load() || checkForVisibility(item, accessors, false) {
				continue
			}
			if !slices.ContainsFunc(srcs, item.isProperSubsetOf) && !coveredByVisibleFiles(item, srcs, accessors) {
				return fmt.Errorf("%s snapshot [%d,%d) is not indexed; build or repair its accessors before rebasing", name, item.startTxNum, item.endTxNum)
			}
		}
		return nil
	}
	for i, d := range dirty.domain {
		if d == nil {
			continue
		}
		dt := at.d[i]
		if err := check(d.d.FilenameBase, d.files, dt.files, d.d.Accessors); err != nil {
			return 0, 0, err
		}
		if err := check(d.d.FilenameBase+" history", d.history.files, dt.ht.files, d.history.h.Accessors); err != nil {
			return 0, 0, err
		}
		if err := check(d.d.FilenameBase+" history index", d.history.ii.files, dt.ht.iit.files, d.history.ii.ii.Accessors); err != nil {
			return 0, 0, err
		}
	}
	for i, ii := range dirty.ii {
		if ii != nil {
			if err := check(ii.ii.FilenameBase, ii.files, at.iis[i].files, ii.ii.Accessors); err != nil {
				return 0, 0, err
			}
		}
	}
	// a gap cuts every visible list, and a rebase deletes the files past the cut
	visibleEnd := uint64(math.MaxUint64)
	lowest := func(files []*FilesItem, visible visibleFiles) {
		if len(files) > 0 {
			visibleEnd = min(visibleEnd, visible.EndTxNum())
		}
	}
	for i, d := range dirty.domain {
		if d == nil || a.CommitmentDomainStopped(kv.Domain(i)) {
			continue
		}
		lowest(d.files, at.d[i].files)
		lowest(d.history.files, at.d[i].ht.files)
		lowest(d.history.ii.files, at.d[i].ht.iit.files)
	}
	for i, ii := range dirty.ii {
		if ii != nil {
			lowest(ii.files, at.iis[i].files)
		}
	}
	a.dirtyFilesLock.Lock()
	filesEnd := a.dirtyFilesEndTxNumMinimax()
	a.dirtyFilesLock.Unlock()
	if visibleEnd < filesEnd {
		return 0, 0, fmt.Errorf("files are not readable past txNum %d, a gap before their end %d: a rebase would delete them; repair the files first", visibleEnd, filesEnd)
	}
	return at.stepAlignedEnd(stepSize)
}

func (a *Aggregator) StepAlignedNames() (names []string) {
	for _, d := range a.d {
		if d != nil && d.Enabled {
			names = append(names, d.FilenameBase)
		}
	}
	for _, ii := range a.iis {
		if ii != nil && ii.Enabled {
			names = append(names, ii.FilenameBase)
		}
	}
	return names
}

func (a *Aggregator) AlignFilesToStepSize(ctx context.Context, stepSize uint64) (end, stoppedEnd uint64, err error) {
	end, stoppedEnd, err = a.StepAlignedEnd(stepSize)
	if err != nil {
		return 0, 0, err
	}
	a.PresetOfflineMerge()
	if a.CommitmentDomainStopped(kv.CommitmentBinDomain) {
		a.stoppedCommitment[kv.CommitmentBinDomain].Store(false)
		defer a.StopCommitmentDomain(kv.CommitmentBinDomain)
	}
	for {
		merged, err := a.mergeStepAligned(ctx, stepSize, end, stoppedEnd)
		if err != nil {
			return 0, 0, err
		}
		if !merged {
			return end, stoppedEnd, nil
		}
	}
}

func (a *Aggregator) mergeStepAligned(ctx context.Context, stepSize, end, stoppedEnd uint64) (bool, error) {
	at := a.BeginFilesRo()
	merges, err := at.stepAlignedMerges(stepSize, end, stoppedEnd)
	at.Close()
	if err != nil {
		return false, err
	}
	if len(merges) == 0 {
		a.cleanAfterMerge(nil)
		return false, nil
	}
	slices.SortStableFunc(merges, func(x, y stepAlignedMerge) int { return cmp.Compare(y.size, x.size) })
	var input int64
	for _, m := range merges {
		input += m.size
	}
	compressWorkers := max(1, a.d[kv.AccountsDomain].CompressCfg.Workers)
	limit := max(1, estimate.CompressSnapshot.WorkersByRAMOnly()/(compressWorkers*max(1, a.workers.getMerge())))
	a.logger.Info("[snapshots] step alignment", "merges", len(merges), "input", datasize.ByteSize(input).HR(), "concurrent", limit, "compress_workers", compressWorkers)
	var g errgroup.Group
	g.SetLimit(limit)
	for _, m := range merges {
		g.Go(func() error {
			in, mergeErr := a.mergeStepAlignedRange(ctx, m)
			if mergeErr != nil {
				return mergeErr
			}
			a.integrateMergedDirtyFiles(in)
			return nil
		})
	}
	err = g.Wait()
	return err == nil, err
}

func (a *Aggregator) mergeStepAlignedRange(ctx context.Context, m stepAlignedMerge) (*MergeResult, error) {
	start := time.Now()
	at := a.BeginFilesRo()
	defer at.Close()
	outs, err := at.filesInRange(m.r)
	if err != nil {
		return nil, err
	}
	in, err := at.mergeFiles(ctx, outs, m.r)
	if err != nil {
		return in, err
	}
	a.logger.Info("[snapshots] step alignment merged", "files", m.r.String(), "size", datasize.ByteSize(m.size).HR(), "took", time.Since(start))
	return in, nil
}

func (at *AggregatorRoTx) stepAlignedFileLists(ofStopped bool) []visibleFiles {
	var lists []visibleFiles
	for id, d := range at.d {
		if d == nil || !d.d.Enabled || at.CommitmentDomainStopped(kv.Domain(id)) != ofStopped {
			continue
		}
		lists = append(lists, d.files, d.ht.files, d.ht.iit.files)
	}
	if ofStopped {
		return lists
	}
	for _, ii := range at.iis {
		if ii == nil || !ii.ii.Enabled {
			continue
		}
		lists = append(lists, ii.files)
	}
	return lists
}

func (at *AggregatorRoTx) stepAlignedEnd(stepSize uint64) (end, stoppedEnd uint64, err error) {
	if end, err = stepAlignedListsEnd(at.stepAlignedFileLists(false), stepSize, math.MaxUint64); err != nil {
		return 0, 0, err
	}
	if com := at.d[kv.CommitmentDomain]; com != nil && com.d.Enabled && (at.a.trieVariant != TrieVariantBin || slices.ContainsFunc(com.files, func(file visibleFile) bool {
		return file.endTxNum <= end && CommitmentBranchReferenced(file.Version(), at.StepSize(), file.startTxNum, file.endTxNum)
	})) {
		for _, d := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain} {
			if dt := at.d[d]; dt != nil && dt.d.Enabled && !slices.Equal(fileRangesUpTo(dt.files, end), fileRangesUpTo(com.files, end)) {
				return 0, 0, fmt.Errorf("%s and commitment files differ below txNum %d", d, end)
			}
		}
	}
	stoppedLists := at.stepAlignedFileLists(true)
	if !slices.ContainsFunc(stoppedLists, func(files visibleFiles) bool { return len(files) > 0 }) {
		return end, end, nil
	}
	if stoppedEnd, err = stepAlignedListsEnd(stoppedLists, stepSize, end); err != nil {
		return 0, 0, err
	}
	return end, stoppedEnd, nil
}

func stepAlignedListsEnd(lists []visibleFiles, stepSize, limit uint64) (uint64, error) {
	end := limit
	for _, files := range lists {
		if len(files) == 0 {
			continue
		}
		if start := files.StartTxNum(); start%stepSize != 0 {
			return 0, fmt.Errorf("%s starts at txNum %d, not a multiple of %d", files[0].Fullpath(), start, stepSize)
		}
		end = min(end, files.EndTxNum())
	}
	var candidates []uint64
	for _, files := range lists {
		for _, f := range files {
			if f.endTxNum <= end && f.endTxNum%stepSize == 0 {
				candidates = append(candidates, f.endTxNum)
			}
		}
	}
	slices.Sort(candidates)
	end = 0
	for _, c := range slices.Backward(candidates) {
		if !slices.ContainsFunc(lists, func(files visibleFiles) bool {
			return slices.ContainsFunc(files, func(f visibleFile) bool { return f.startTxNum < c && c < f.endTxNum })
		}) {
			end = c
			break
		}
	}
	for _, files := range lists {
		for i := 1; i < len(files) && files[i].startTxNum <= end; i++ {
			if prev := files[i-1].endTxNum; files[i].startTxNum != prev {
				return 0, fmt.Errorf("%s: no visible file for txNum %d-%d", files[i].Fullpath(), prev, files[i].startTxNum)
			}
		}
	}
	return end, nil
}

func fileRangesUpTo(files visibleFiles, end uint64) (ranges [][2]uint64) {
	for _, f := range files {
		if f.endTxNum <= end {
			ranges = append(ranges, [2]uint64{f.startTxNum, f.endTxNum})
		}
	}
	return ranges
}

func stepAlignedMergeRanges(files visibleFiles, stepSize, end uint64) (ranges []MergeRange) {
	var from uint64
	n := 0
	for _, f := range files {
		if f.endTxNum > end {
			break
		}
		if n == 0 {
			from = f.startTxNum
		}
		n++
		if f.endTxNum%stepSize == 0 {
			if n > 1 {
				ranges = append(ranges, MergeRange{needMerge: true, from: from, to: f.endTxNum})
			}
			n = 0
		}
	}
	return ranges
}

func filesSizeIn(files visibleFiles, mr MergeRange) (size int64) {
	for _, f := range files {
		if mr.from <= f.startTxNum && f.endTxNum <= mr.to {
			size += f.src.decompressor.Size()
		}
	}
	return size
}

type stepAlignedMerge struct {
	size int64
	r    *Ranges
}

func (at *AggregatorRoTx) stepAlignedMerges(stepSize, end, stoppedEnd uint64) ([]stepAlignedMerge, error) {
	var merges []stepAlignedMerge
	add := func(size int64, set func(r *Ranges)) {
		r := &Ranges{}
		for id, d := range at.d {
			if d != nil {
				r.domain[id] = DomainRanges{name: d.name, aggStep: d.stepSize}
			}
		}
		set(r)
		merges = append(merges, stepAlignedMerge{size: size, r: r})
	}
	coupled := make(map[[2]uint64]int)
	for id, d := range at.d {
		if d == nil || !d.d.Enabled {
			continue
		}
		domainEnd := end
		if kv.Domain(id) == kv.CommitmentBinDomain {
			domainEnd = stoppedEnd
		}
		for _, mr := range stepAlignedMergeRanges(d.files, stepSize, domainEnd) {
			size, set := filesSizeIn(d.files, mr), func(r *Ranges) { r.domain[id].values = mr }
			if !slices.Contains([]kv.Domain{kv.AccountsDomain, kv.StorageDomain, kv.CommitmentDomain}, kv.Domain(id)) {
				add(size, set)
				continue
			}
			key := [2]uint64{mr.from, mr.to}
			if i, ok := coupled[key]; ok {
				set(merges[i].r)
				merges[i].size += size
				continue
			}
			coupled[key] = len(merges)
			add(size, set)
		}
		history := stepAlignedMergeRanges(d.ht.files, stepSize, domainEnd)
		for _, index := range stepAlignedMergeRanges(d.ht.iit.files, stepSize, domainEnd) {
			hr := HistoryRanges{index: index}
			if i := slices.IndexFunc(history, func(h MergeRange) bool { return h.Equal(&index) }); i >= 0 {
				hr.history = index
				history = slices.Delete(history, i, i+1)
			}
			add(filesSizeIn(d.ht.files, index)+filesSizeIn(d.ht.iit.files, index), func(r *Ranges) { r.domain[id].history = hr })
		}
		if len(history) > 0 {
			return nil, fmt.Errorf("%s history merge %d-%d has no index merge over the same range", d.name, history[0].from, history[0].to)
		}
	}
	for id, ii := range at.iis {
		if ii == nil || !ii.ii.Enabled {
			continue
		}
		for _, mr := range stepAlignedMergeRanges(ii.files, stepSize, end) {
			mr.name = ii.name.String()
			add(filesSizeIn(ii.files, mr), func(r *Ranges) { r.invertedIndex[id] = &mr })
		}
	}
	return merges, nil
}
