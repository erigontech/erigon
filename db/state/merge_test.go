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
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/config3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/datastruct/existence"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/recsplit/eliasfano32"
	"github.com/erigontech/erigon/db/recsplit/multiencseq"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
)

func TestDomainRoTx_findMergeRange(t *testing.T) {
	t.Parallel()

	newDomainRoTx := func(aggStep uint64, files []visibleFile) *DomainRoTx {
		return &DomainRoTx{
			name:     kv.AccountsDomain,
			files:    files,
			stepSize: aggStep,
			ht:       &HistoryRoTx{iit: &InvertedIndexRoTx{}},
		}
	}

	createFile := func(startTxNum, endTxNum uint64) visibleFile {
		return visibleFile{
			startTxNum: startTxNum,
			endTxNum:   endTxNum,
			src:        &FilesItem{startTxNum: startTxNum, endTxNum: endTxNum},
		}
	}

	t.Run("empty_and_single_file", func(t *testing.T) {
		dt := newDomainRoTx(1, []visibleFile{})
		result := dt.findMergeRange(100, 32, 32)
		assert.False(t, result.values.needMerge)
		assert.Equal(t, uint64(1), result.aggStep)

		dt = newDomainRoTx(1, []visibleFile{createFile(0, 2)})
		result = dt.findMergeRange(4, 32, 32)
		assert.False(t, result.values.needMerge)
	})

	t.Run("earlier_first", func(t *testing.T) {
		files := []visibleFile{
			createFile(0, 2),
			createFile(2, 4),
			createFile(4, 5),
			createFile(5, 6),
		}
		dt := newDomainRoTx(1, files)
		result := dt.findMergeRange(16, 32, 32)
		assert.True(t, result.values.needMerge)
		assert.Equal(t, uint64(0), result.values.from)
		assert.Equal(t, uint64(4), result.values.to)
	})

	t.Run("small_first", func(t *testing.T) {
		files := []visibleFile{
			createFile(0, 1),
			createFile(1, 2),
			createFile(2, 3),
			createFile(3, 4),
		}
		dt := newDomainRoTx(1, files)
		result := dt.findMergeRange(4, 32, 32)
		assert.True(t, result.values.needMerge)
		assert.Equal(t, uint64(0), result.values.from)
		assert.Equal(t, uint64(4), result.values.to)
	})

	t.Run("aggregation_steps", func(t *testing.T) {
		for _, aggStep := range []uint64{1, 2, 4, 8} {
			endTx := aggStep * 4
			files := []visibleFile{
				createFile(0, aggStep),
				createFile(aggStep, aggStep*2),
			}
			dt := newDomainRoTx(aggStep, files)
			result := dt.findMergeRange(endTx, 32, 32)
			assert.Equal(t, aggStep, result.aggStep)
			assert.True(t, result.values.needMerge)
		}
	})
}

// TestHistoryStaticFilesInRange_DetectsGapInSourceFiles pins that a gap in
// source files must reject the merge, not silently produce a shorter,
// mislabeled result.
func TestHistoryStaticFilesInRange_DetectsGapInSourceFiles(t *testing.T) {
	t.Parallel()

	d := emptyTestDomain(t, 1)
	h := d.History
	h.InvertedIndex.Accessors = 0
	h.Accessors = 0

	// gap: nothing covers [1,2) even though the claimed merge range is [0,3)
	h.scanDirtyFiles([]string{
		"v1.0-accounts.0-1.v",
		"v1.0-accounts.2-3.v",
	})
	h.dirtyFiles.Scan(func(item *FilesItem) bool {
		item.decompressor = &seg.Decompressor{}
		return true
	})
	h.InvertedIndex.scanDirtyFiles([]string{
		"v1.0-accounts.0-1.ef",
		"v1.0-accounts.2-3.ef",
	})
	h.InvertedIndex.dirtyFiles.Scan(func(item *FilesItem) bool {
		item.decompressor = &seg.Decompressor{}
		return true
	})

	hc := h.beginForTests()
	defer hc.Close()

	r := NewHistoryRanges(*NewMergeRange("accounts", true, 0, 3), MergeRange{})
	_, _, err := hc.staticFilesInRange(r)
	require.Error(t, err, "staticFilesInRange must reject a merge range with a gap in source files")

	_, _, err = hc.staticFilesInRange(NewHistoryRanges(*NewMergeRange("accounts", true, 1, 3), MergeRange{}))
	require.Error(t, err, "staticFilesInRange must reject a merge range whose source files start late")

	hc.files = hc.files[:1]
	_, _, err = hc.staticFilesInRange(r)
	require.ErrorContains(t, err, "accounts", "staticFilesInRange must reject a merge range beyond its source files")

	hc.files = nil
	_, _, err = hc.staticFilesInRange(r)
	require.ErrorContains(t, err, "accounts", "staticFilesInRange must reject a merge range with no source files")
}

func emptyTestInvertedIndex(t testing.TB, aggStep uint64) *InvertedIndex {
	t.Helper()
	salt := uint32(1)
	cfg := statecfg.Schema.AccountsDomain.Hist.IiCfg

	dirs := datadir.New(t.TempDir())
	ii, err := NewInvertedIndex(cfg, aggStep, config3.DefaultStepsInFrozenFile, dirs, log.New())
	if err != nil {
		panic(err)
	}
	t.Cleanup(ii.Close)
	ii.Accessors = 0
	ii.salt.Store(&salt)
	return ii
}

func TestFindMergeRangeCornerCases(t *testing.T) {
	t.Parallel()

	newTestDomain := func(withDependency bool) (*InvertedIndex, *History) {
		d := emptyTestDomain(t, 1)
		d.History.InvertedIndex.Accessors = 0
		d.History.Accessors = 0

		if withDependency {
			checker := NewDependencyIntegrityChecker(log.New())
			universalEntity := FromII(d.InvertedIndex.InvIdxCfg.Name)
			checker.AddDependency(universalEntity, &DependentInfo{
				entity: universalEntity,
				filesGetter: func() *DirtyFiles {
					return d.History.dirtyFiles
				},
				accessors: &d.History.Accessors,
			})
			d.History.InvertedIndex.SetChecker(checker)
		}

		return d.History.InvertedIndex, d.History
	}
	t.Run("ii: > 2 unmerged files", func(t *testing.T) {
		ii, _ := newTestDomain(false)
		ii.scanDirtyFiles([]string{
			"v1.0-accounts.0-2.ef",
			"v1.0-accounts.2-3.ef",
			"v1.0-accounts.3-4.ef",
		})
		ii.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		ic := ii.beginForTests()
		defer ic.Close()

		mr := ic.findMergeRange(4, 32)
		assert.True(t, mr.needMerge)
		assert.Equal(t, 0, int(mr.from))
		assert.Equal(t, 4, int(mr.to))
		assert.Equal(t, ii.Name.String(), mr.name)

		idxF := ic.staticFilesInRange(mr.from, mr.to)
		assert.Len(t, idxF, 3)
	})
	t.Run("hist: > 2 unmerged files", func(t *testing.T) {
		ii, h := newTestDomain(true)
		ii.scanDirtyFiles([]string{
			"v1.0-accounts.0-1.ef",
			"v1.0-accounts.1-2.ef",
			"v1.0-accounts.2-3.ef",
			"v1.0-accounts.3-4.ef",
		})
		ii.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		h.scanDirtyFiles([]string{
			"v1.0-accounts.0-1.v",
			"v1.0-accounts.1-2.v",
			"v1.0-accounts.2-3.v",
			"v1.0-accounts.3-4.v",
		})
		h.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		hc := h.beginForTests()
		defer hc.Close()
		r := hc.findMergeRange(4, 32)
		assert.True(t, r.history.needMerge)
		assert.Equal(t, 4, int(r.history.to))
		assert.Equal(t, 4, int(r.index.to))
	})
	t.Run("not equal amount of files", func(t *testing.T) {
		ii, h := newTestDomain(true)
		ii.scanDirtyFiles([]string{
			"v1.0-accounts.0-1.ef",
			"v1.0-accounts.1-2.ef",
			"v1.0-accounts.2-3.ef",
			"v1.0-accounts.3-4.ef",
		})
		ii.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		h.scanDirtyFiles([]string{
			"v1.0-accounts.0-1.v",
			"v1.0-accounts.1-2.v",
		})
		h.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		hc := h.beginForTests()
		defer hc.Close()

		r := hc.findMergeRange(4, 32)
		assert.True(t, r.index.needMerge)
		assert.True(t, r.history.needMerge)
		assert.Equal(t, 0, int(r.history.from))
		assert.Equal(t, 2, int(r.history.to))
		assert.Equal(t, 2, int(r.index.to))
	})
	t.Run("idx merged, history not yet", func(t *testing.T) {
		ii, h := newTestDomain(true)
		ii.scanDirtyFiles([]string{
			"v1.0-accounts.0-2.ef",
			"v1.0-accounts.2-3.ef",
			"v1.0-accounts.3-4.ef",
		})
		ii.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		h.scanDirtyFiles([]string{
			"v1.0-accounts.0-1.v",
			"v1.0-accounts.1-2.v",
		})
		h.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		hc := h.beginForTests()
		defer hc.Close()

		r := hc.findMergeRange(4, 32)
		assert.True(t, r.history.needMerge)
		assert.False(t, r.index.needMerge)
		assert.Equal(t, 0, int(r.history.from))
		assert.Equal(t, 2, int(r.history.to))
	})
	t.Run("idx merged, history not yet, 2", func(t *testing.T) {
		ii, h := newTestDomain(true)
		ii.scanDirtyFiles([]string{
			"v1.0-accounts.0-1.ef",
			"v1.0-accounts.1-2.ef",
			"v1.0-accounts.2-3.ef",
			"v1.0-accounts.3-4.ef",
			"v1.0-accounts.0-4.ef",
		})
		ii.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		h.scanDirtyFiles([]string{
			"v1.0-accounts.0-1.v",
			"v1.0-accounts.1-2.v",
			"v1.0-accounts.2-3.v",
			"v1.0-accounts.3-4.v",
		})
		h.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		hc := h.beginForTests()
		defer hc.Close()

		r := hc.findMergeRange(4, 32)
		assert.True(t, r.index.needMerge)
		assert.True(t, r.history.needMerge)
		assert.Equal(t, 4, int(r.history.to))
		idxFiles, histFiles, err := hc.staticFilesInRange(r)
		require.NoError(t, err)
		require.Len(t, idxFiles, 4)
		require.Len(t, histFiles, 4)
	})
	t.Run("idx merged and small files lost", func(t *testing.T) {
		ii, h := newTestDomain(true)
		ii.scanDirtyFiles([]string{
			"v1.0-accounts.0-4.ef",
		})
		ii.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		h.scanDirtyFiles([]string{
			"v1.0-accounts.0-1.v",
			"v1.0-accounts.1-2.v",
			"v1.0-accounts.2-3.v",
			"v1.0-accounts.3-4.v",
		})
		h.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		hc := h.beginForTests()
		defer hc.Close()

		r := hc.findMergeRange(4, 32)
		assert.False(t, r.index.needMerge)
		assert.True(t, r.history.needMerge)
		assert.Equal(t, 4, int(r.history.to))
		_, _, err := hc.staticFilesInRange(r)
		require.Error(t, err)
	})

	t.Run("history merged, but index not and history garbage left", func(t *testing.T) {
		ii, h := newTestDomain(true)
		ii.scanDirtyFiles([]string{
			"v1.0-accounts.0-1.ef",
			"v1.0-accounts.1-2.ef",
		})
		ii.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		// `kill -9` may leave small garbage files, but if big one already exists we assume it's good(fsynced) and no reason to merge again
		h.scanDirtyFiles([]string{
			"v1.0-accounts.0-1.v",
			"v1.0-accounts.1-2.v",
			"v1.0-accounts.0-2.v",
		})
		h.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		hc := h.beginForTests()
		defer hc.Close()

		r := hc.findMergeRange(4, 32)
		assert.True(t, r.index.needMerge)
		assert.False(t, r.history.needMerge)
		assert.Equal(t, uint64(2), r.index.to)
		idxFiles, histFiles, err := hc.staticFilesInRange(r)
		require.NoError(t, err)
		require.Len(t, idxFiles, 2)
		require.Empty(t, histFiles)
	})
	t.Run("history merge progress ahead of idx", func(t *testing.T) {
		ii, h := newTestDomain(true)
		ii.scanDirtyFiles([]string{
			"v1.0-accounts.0-1.ef",
			"v1.0-accounts.1-2.ef",
			"v1.0-accounts.0-2.ef",
			"v1.0-accounts.2-3.ef",
			"v1.0-accounts.3-4.ef",
		})
		ii.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		h.scanDirtyFiles([]string{
			"v1.0-accounts.0-1.v",
			"v1.0-accounts.1-2.v",
			"v1.0-accounts.0-2.v",
			"v1.0-accounts.2-3.v",
			"v1.0-accounts.3-4.v",
		})
		h.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		hc := h.beginForTests()
		defer hc.Close()

		r := hc.findMergeRange(4, 32)
		assert.True(t, r.index.needMerge)
		assert.True(t, r.history.needMerge)
		assert.Equal(t, 4, int(r.index.to))
		idxFiles, histFiles, err := hc.staticFilesInRange(r)
		require.NoError(t, err)
		require.Len(t, idxFiles, 3)
		require.Len(t, histFiles, 3)
	})
	t.Run("idx merge progress ahead of history", func(t *testing.T) {
		ii, h := newTestDomain(true)
		ii.scanDirtyFiles([]string{
			"v1.0-accounts.0-1.ef",
			"v1.0-accounts.1-2.ef",
			"v1.0-accounts.0-2.ef",
			"v1.0-accounts.2-3.ef",
		})
		ii.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		h.scanDirtyFiles([]string{
			"v1.0-accounts.0-1.v",
			"v1.0-accounts.1-2.v",
			"v1.0-accounts.2-3.v",
		})
		h.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		hc := h.beginForTests()
		defer hc.Close()

		r := hc.findMergeRange(4, 32)
		assert.True(t, r.index.needMerge)
		assert.True(t, r.history.needMerge)
		assert.Equal(t, 2, int(r.history.to))
		idxFiles, histFiles, err := hc.staticFilesInRange(r)
		require.NoError(t, err)
		require.Len(t, idxFiles, 2)
		require.Len(t, histFiles, 2)
	})
	t.Run("idx merged, but garbage left", func(t *testing.T) {
		ii, h := newTestDomain(true)
		ii.scanDirtyFiles([]string{
			"v1.0-accounts.0-1.ef",
			"v1.0-accounts.1-2.ef",
			"v1.0-accounts.0-2.ef",
		})
		ii.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		h.scanDirtyFiles([]string{
			"v1.0-accounts.0-1.v",
			"v1.0-accounts.1-2.v",
			"v1.0-accounts.0-2.v",
			"v1.0-accounts.2-3.v",
		})
		h.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})

		hc := h.beginForTests()
		defer hc.Close()
		r := hc.findMergeRange(4, 32)
		assert.False(t, r.index.needMerge)
		assert.False(t, r.history.needMerge)
	})
	t.Run("idx merged, but garbage left2", func(t *testing.T) {
		ii, _ := newTestDomain(false)
		ii.scanDirtyFiles([]string{
			"v1.0-accounts.0-1.ef",
			"v1.0-accounts.1-2.ef",
			"v1.0-accounts.0-2.ef",
			"v1.0-accounts.2-3.ef",
			"v1.0-accounts.3-4.ef",
		})
		ii.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})
		ic := ii.beginForTests()
		defer ic.Close()
		mr := ic.findMergeRange(4, 32)
		assert.True(t, mr.needMerge)
		require.Zero(t, int(mr.from))
		require.Equal(t, 4, int(mr.to))
		require.Equal(t, ii.Name.String(), mr.name)
		idxFiles := ic.staticFilesInRange(mr.from, mr.to)
		require.Len(t, idxFiles, 3)
	})
}

// TestFindMergeRange_Optimal documents the desired merge range selection.
// When multiple single-step files accumulate before the merge loop runs,
// the algorithm should pick the largest power-of-2-aligned range so that
// all files merge in a single pass (the CursorHeap already supports N-way merge).
func TestFindMergeRange_Optimal(t *testing.T) {
	t.Parallel()

	newDomainRoTx := func(stepSize uint64, files []visibleFile) *DomainRoTx {
		return &DomainRoTx{
			name:     kv.AccountsDomain,
			files:    files,
			stepSize: stepSize,
			ht:       &HistoryRoTx{iit: &InvertedIndexRoTx{}},
		}
	}
	newIIRoTx := func(stepSize uint64, files []visibleFile) *InvertedIndexRoTx {
		return &InvertedIndexRoTx{
			name:     kv.AccountsHistoryIdx,
			files:    files,
			stepSize: stepSize,
		}
	}
	f := func(from, to uint64) visibleFile {
		return visibleFile{
			startTxNum: from,
			endTxNum:   to,
			src:        &FilesItem{startTxNum: from, endTxNum: to},
		}
	}

	// -- Cases where the current algorithm is already optimal --

	t.Run("domain/natural_decreasing_already_optimal", func(t *testing.T) {
		// Files in the "natural shape" from prior merges: sizes match binary representation.
		// 32 = 100000₂ → single merge 0-32 in one pass.
		files := []visibleFile{
			f(0, 16), f(16, 24), f(24, 28), f(28, 30), f(30, 31), f(31, 32),
		}
		r := newDomainRoTx(1, files).findMergeRange(32, 32, 32)
		assert.True(t, r.values.needMerge)
		assert.Equal(t, 0, int(r.values.from))
		assert.Equal(t, 32, int(r.values.to))
	})
	t.Run("ii/natural_decreasing_already_optimal", func(t *testing.T) {
		files := []visibleFile{
			f(0, 16), f(16, 24), f(24, 28), f(28, 30), f(30, 31), f(31, 32),
		}
		mr := newIIRoTx(1, files).findMergeRange(32, 32)
		assert.True(t, mr.needMerge)
		assert.Equal(t, 0, int(mr.from))
		assert.Equal(t, 32, int(mr.to))
	})
	t.Run("domain/after_partial_merge", func(t *testing.T) {
		// After a prior merge produced 0-32, the remaining files allow 0-64.
		files := []visibleFile{f(0, 32), f(32, 48), f(48, 64)}
		r := newDomainRoTx(16, files).findMergeRange(64, 64, 64)
		assert.True(t, r.values.needMerge)
		assert.Equal(t, 0, int(r.values.from))
		assert.Equal(t, 64, int(r.values.to))
	})

	// -- Cases with equal-sized files --

	t.Run("domain/four_equal_steps", func(t *testing.T) {
		// 4 single-step files → merges 0-64 directly (4-way, single pass).
		files := []visibleFile{f(0, 16), f(16, 32), f(32, 48), f(48, 64)}
		r := newDomainRoTx(16, files).findMergeRange(64, 64, 64)
		assert.True(t, r.values.needMerge)
		assert.Equal(t, 0, int(r.values.from))
		assert.Equal(t, 64, int(r.values.to))
	})
	t.Run("ii/four_equal_steps", func(t *testing.T) {
		files := []visibleFile{f(0, 16), f(16, 32), f(32, 48), f(48, 64)}
		mr := newIIRoTx(16, files).findMergeRange(64, 64)
		assert.True(t, mr.needMerge)
		assert.Equal(t, 0, int(mr.from))
		assert.Equal(t, 64, int(mr.to))
	})
	t.Run("domain/eight_equal_steps", func(t *testing.T) {
		// 8 single-step files → merges 0-8 directly (8-way, single pass).
		files := []visibleFile{
			f(0, 1), f(1, 2), f(2, 3), f(3, 4),
			f(4, 5), f(5, 6), f(6, 7), f(7, 8),
		}
		r := newDomainRoTx(1, files).findMergeRange(8, 8, 8)
		assert.True(t, r.values.needMerge)
		assert.Equal(t, 0, int(r.values.from))
		assert.Equal(t, 8, int(r.values.to))
	})
	t.Run("ii/eight_equal_steps", func(t *testing.T) {
		files := []visibleFile{
			f(0, 1), f(1, 2), f(2, 3), f(3, 4),
			f(4, 5), f(5, 6), f(6, 7), f(7, 8),
		}
		mr := newIIRoTx(1, files).findMergeRange(8, 8)
		assert.True(t, mr.needMerge)
		assert.Equal(t, 0, int(mr.from))
		assert.Equal(t, 8, int(mr.to))
	})
	t.Run("domain/six_equal_steps", func(t *testing.T) {
		// 6 files: largest aligned merge is 0-4 (endStep=4, span=4).
		files := []visibleFile{
			f(0, 1), f(1, 2), f(2, 3), f(3, 4), f(4, 5), f(5, 6),
		}
		r := newDomainRoTx(1, files).findMergeRange(6, 8, 8)
		assert.True(t, r.values.needMerge)
		assert.Equal(t, 0, int(r.values.from))
		assert.Equal(t, 4, int(r.values.to))
	})
	t.Run("domain/five_equal_steps", func(t *testing.T) {
		// 5 files: largest aligned merge is 0-4.
		files := []visibleFile{
			f(0, 1), f(1, 2), f(2, 3), f(3, 4), f(4, 5),
		}
		r := newDomainRoTx(1, files).findMergeRange(5, 8, 8)
		assert.True(t, r.values.needMerge)
		assert.Equal(t, 0, int(r.values.from))
		assert.Equal(t, 4, int(r.values.to))
	})
	t.Run("ii/five_equal_steps", func(t *testing.T) {
		files := []visibleFile{
			f(0, 1), f(1, 2), f(2, 3), f(3, 4), f(4, 5),
		}
		mr := newIIRoTx(1, files).findMergeRange(5, 8)
		assert.True(t, mr.needMerge)
		assert.Equal(t, 0, int(mr.from))
		assert.Equal(t, 4, int(mr.to))
	})
	t.Run("ii/six_equal_steps", func(t *testing.T) {
		files := []visibleFile{
			f(0, 1), f(1, 2), f(2, 3), f(3, 4), f(4, 5), f(5, 6),
		}
		mr := newIIRoTx(1, files).findMergeRange(6, 8)
		assert.True(t, mr.needMerge)
		assert.Equal(t, 0, int(mr.from))
		assert.Equal(t, 4, int(mr.to))
	})

	// -- History cases --

	newHistRoTx := func(stepSize uint64, iiFiles, histFiles []visibleFile) *HistoryRoTx {
		return &HistoryRoTx{
			iit: &InvertedIndexRoTx{
				files:    iiFiles,
				stepSize: stepSize,
			},
			files:    histFiles,
			stepSize: stepSize,
		}
	}

	t.Run("history/four_equal_steps", func(t *testing.T) {
		files := []visibleFile{f(0, 1), f(1, 2), f(2, 3), f(3, 4)}
		r := newHistRoTx(1, files, files).findMergeRange(4, 32)
		assert.True(t, r.index.needMerge)
		assert.Equal(t, 0, int(r.index.from))
		assert.Equal(t, 4, int(r.index.to))
		assert.True(t, r.history.needMerge)
		assert.Equal(t, 0, int(r.history.from))
		assert.Equal(t, 4, int(r.history.to))
	})
	t.Run("history/natural_decreasing_already_optimal", func(t *testing.T) {
		files := []visibleFile{
			f(0, 16), f(16, 24), f(24, 28), f(28, 30), f(30, 31), f(31, 32),
		}
		r := newHistRoTx(1, files, files).findMergeRange(32, 32)
		assert.True(t, r.index.needMerge)
		assert.Equal(t, 0, int(r.index.from))
		assert.Equal(t, 32, int(r.index.to))
		assert.True(t, r.history.needMerge)
		assert.Equal(t, 0, int(r.history.from))
		assert.Equal(t, 32, int(r.history.to))
	})
	t.Run("history/eight_equal_steps", func(t *testing.T) {
		files := []visibleFile{
			f(0, 1), f(1, 2), f(2, 3), f(3, 4),
			f(4, 5), f(5, 6), f(6, 7), f(7, 8),
		}
		r := newHistRoTx(1, files, files).findMergeRange(8, 8)
		assert.True(t, r.index.needMerge)
		assert.Equal(t, 0, int(r.index.from))
		assert.Equal(t, 8, int(r.index.to))
		assert.True(t, r.history.needMerge)
		assert.Equal(t, 0, int(r.history.from))
		assert.Equal(t, 8, int(r.history.to))
	})
	t.Run("history/not_equal_ii_and_hist", func(t *testing.T) {
		// II has 4 files → finds 0-4. Hist has 2 files → finds 0-2.
		// Coordination: historyIsBehind (2 < 4) → index cleared, only hist merges.
		iiFiles := []visibleFile{f(0, 1), f(1, 2), f(2, 3), f(3, 4)}
		histFiles := []visibleFile{f(0, 1), f(1, 2)}
		r := newHistRoTx(1, iiFiles, histFiles).findMergeRange(4, 32)
		assert.False(t, r.index.needMerge)
		assert.True(t, r.history.needMerge)
		assert.Equal(t, 0, int(r.history.from))
		assert.Equal(t, 2, int(r.history.to))
	})
}

func TestCalculateMergeStartTxNum(t *testing.T) {
	t.Parallel()

	const stepSize = uint64(1)
	const maxSpan = uint64(8)

	// HOW TO READ IT:
	//
	// at endTxNum (which is equals to endStep due to stepSize == 1), merge all contiguous steps in the range [startTxNum, endTxNum)
	// no matter how many files are in that range (startTxNum == first txNum of step startStep, which is equals to
	// startStep due to stepSize == 1)
	tests := []struct {
		endTxNum   uint64
		startTxNum uint64
	}{
		{0, 0},   // (no files yet)
		{1, 0},   // [0, 1)
		{2, 0},   // [0, 1), [1, 2) -> [0, 2)
		{3, 2},   // [0, 2), [2, 3)
		{4, 0},   // [0, 2), [2, 3), [3, 4) -> [0, 4)
		{5, 4},   // [0, 4), [4, 5)
		{6, 4},   // [0, 4), [4, 5), [5, 6) -> [0, 4), [4, 6)
		{7, 6},   // [0, 4), [4, 6), [6, 7)
		{8, 0},   // [0, 4), [4, 6), [6, 7), [7, 8) -> [0, 8)
		{9, 8},   // [0, 8), [8, 9)
		{10, 8},  // [0, 8), [8, 9), [9, 10) -> [0, 8), [8, 10)
		{11, 10}, // [0, 8), [8, 10), [10, 11)
		{12, 8},  // [0, 8), [8, 10), [10, 11), [11, 12) -> [0, 8), [8, 12)
		{13, 12}, // [0, 8), [8, 12), [12, 13)
		{14, 12}, // [0, 8), [8, 12), [12, 13), [13, 14) -> [0, 8), [8, 12), [12, 14)
		{15, 14}, // [0, 8), [8, 12), [12, 14), [14, 15)
		{16, 8},  // [0, 8), [8, 12), [12, 14), [14, 15), [15, 16) -> [0, 8), [8, 16) (capped by maxSpan; natural span 16 > 8)
		{17, 16}, // [0, 8), [8, 16), [16, 17)
		{18, 16}, // [0, 8), [8, 16), [16, 17), [17, 18) -> [0, 8), [8, 16), [16, 18)
		{19, 18}, // [0, 8), [8, 16), [16, 18), [18, 19)
		{20, 16}, // [0, 8), [8, 16), [16, 18), [18, 19), [19, 20) -> [0, 8), [8, 16), [16, 20)
		{21, 20}, // [0, 8), [8, 16), [16, 20), [20, 21)
		{22, 20}, // [0, 8), [8, 16), [16, 20), [20, 21), [21, 22) -> [0, 8), [8, 16), [16, 20), [20, 22)
		{23, 22}, // [0, 8), [8, 16), [16, 20), [20, 22), [22, 23)
		{24, 16}, // [0, 8), [8, 16), [16, 20), [20, 22), [22, 23), [23, 24) -> [0, 8), [8, 16), [16, 24)
		{25, 24}, // [0, 8), [8, 16), [16, 24), [24, 25)
		{26, 24}, // [0, 8), [8, 16), [16, 24), [24, 25), [25, 26) -> [0, 8), [8, 16), [16, 24), [24, 26)
		{27, 26}, // [0, 8), [8, 16), [16, 24), [24, 26), [26, 27)
		{28, 24}, // [0, 8), [8, 16), [16, 24), [24, 26), [26, 27), [27, 28) -> [0, 8), [8, 16), [16, 24), [24, 28)
		{29, 28}, // [0, 8), [8, 16), [16, 24), [24, 28), [28, 29)
		{30, 28}, // [0, 8), [8, 16), [16, 24), [24, 28), [28, 29), [29, 30) -> [0, 8), [8, 16), [16, 24), [24, 28), [28, 30)
		{31, 30}, // [0, 8), [8, 16), [16, 24), [24, 28), [28, 30), [30, 31)
		{32, 24}, // [0, 8), [8, 16), [16, 24), [24, 28), [28, 30), [30, 31), [31, 32) -> [0, 8), [8, 16), [16, 24), [24, 32) (capped by maxSpan; natural span 32 > 8)
		{33, 32}, // [0, 8), [8, 16), [16, 24), [24, 32), [32, 33)
		{34, 32}, // [0, 8), [8, 16), [16, 24), [24, 32), [32, 33), [33, 34) -> [0, 8), [8, 16), [16, 24), [24, 32), [32, 34)
		{35, 34}, // [0, 8), [8, 16), [16, 24), [24, 32), [32, 34), [34, 35)
	}

	for _, tc := range tests {
		t.Run(fmt.Sprintf("endTxNum=%d", tc.endTxNum), func(t *testing.T) {
			got := calculateMergeStartTxNum(tc.endTxNum, stepSize, maxSpan)
			assert.Equal(t, tc.startTxNum, got)
		})
	}
}

func TestFindMergeRangeInFiles(t *testing.T) {
	t.Parallel()

	// fabricate synthetic visibleFile's without I/O internals only for testing of ranges
	f := func(from, to uint64) visibleFile {
		return visibleFile{
			startTxNum: from,
			endTxNum:   to,
			src:        &FilesItem{startTxNum: from, endTxNum: to},
		}
	}

	const stepSize = uint64(1)
	const bigSpan = uint64(4096) // large enough not to clamp anything in these scenarios

	t.Run("empty", func(t *testing.T) {
		// (none) -> (no merge)
		mr := findMergeRangeInFiles(nil, stepSize, 1024, bigSpan, false)
		assert.False(t, mr.needMerge)
	})

	t.Run("single_aligned_file_skips", func(t *testing.T) {
		// [0, 1024) ->
		// [0, 1024)   (no merge — already at max-aligned span)
		mr := findMergeRangeInFiles(visibleFiles{f(0, 1024)}, stepSize, 1024, bigSpan, false)
		assert.False(t, mr.needMerge)
	})

	t.Run("two_singletons_merge_to_2", func(t *testing.T) {
		// [0, 1), [1, 2) ->
		// [0, 2)
		mr := findMergeRangeInFiles(visibleFiles{f(0, 1), f(1, 2)}, stepSize, 2, bigSpan, false)
		assert.True(t, mr.needMerge)
		assert.Equal(t, uint64(0), mr.from)
		assert.Equal(t, uint64(2), mr.to)
	})

	t.Run("maxEndTxNum_excludes_later_files", func(t *testing.T) {
		// [0, 1), [1, 2), [2, 3) -> with maxEndTxNum=2
		// [0, 2), [2, 3)   ([2, 3) is past the frontier and ignored)
		files := visibleFiles{f(0, 1), f(1, 2), f(2, 3)}
		mr := findMergeRangeInFiles(files, stepSize, 2, bigSpan, false)
		assert.True(t, mr.needMerge)
		assert.Equal(t, uint64(0), mr.from)
		assert.Equal(t, uint64(2), mr.to)
	})

	t.Run("outer_merge_absorbs_inner", func(t *testing.T) {
		// [0, 1), [1, 2), [2, 3), [3, 4) ->
		// [0, 4)   ([1, 2) initially proposes {0,2}; [3, 4) widens it to {0,4} which absorbs everything)
		files := visibleFiles{f(0, 1), f(1, 2), f(2, 3), f(3, 4)}
		mr := findMergeRangeInFiles(files, stepSize, 4, bigSpan, false)
		assert.True(t, mr.needMerge)
		assert.Equal(t, uint64(0), mr.from)
		assert.Equal(t, uint64(4), mr.to)
	})

	t.Run("maxSpan_caps_window", func(t *testing.T) {
		// [0, 4), [4, 8) -> with maxSpan=2
		// [0, 4), [4, 8)   (no merge: each file is wider than maxSpan, no aligned window
		//                  ending at endTxNum reaches past startTxNum)
		files := visibleFiles{f(0, 4), f(4, 8)}
		const maxSpan = uint64(2)
		mr := findMergeRangeInFiles(files, stepSize, 8, maxSpan, false)
		assert.False(t, mr.needMerge)
	})

	t.Run("window_start_clamped_to_first_file", func(t *testing.T) {
		// [1036, 1038), [1038, 1039), [1039, 1040) ->
		// [1036, 1040)   (older files were retired; 1040's window would start at 1024)
		files := visibleFiles{f(1036, 1038), f(1038, 1039), f(1039, 1040)}
		mr := findMergeRangeInFiles(files, stepSize, 1040, bigSpan, true)
		assert.True(t, mr.needMerge)
		assert.Equal(t, uint64(1036), mr.from)
		assert.Equal(t, uint64(1040), mr.to)
	})

	// --- Hand-traced scenarios ---

	t.Run("non_canonical_all_self_aligned_no_merge", func(t *testing.T) {
		// [0, 1024), [1024, 1536), [1536, 1600), [1600, 1610), [1610, 1620) ->
		// [0, 1024), [1024, 1536), [1536, 1600), [1600, 1610), [1610, 1620)   (no merge)
		// Every file's startTxNum already covers the largest aligned span ending at its
		// endTxNum, e.g. 1610 -> rightmost bit 2 -> start 1608 >= 1600.
		files := visibleFiles{
			f(0, 1024),
			f(1024, 1536),
			f(1536, 1600),
			f(1600, 1610),
			f(1610, 1620),
		}
		mr := findMergeRangeInFiles(files, stepSize, 1620, bigSpan, false)
		assert.False(t, mr.needMerge)
	})

	t.Run("trailing_pair_creates_2step_merge", func(t *testing.T) {
		// [0, 1024), [1024, 1536), [1536, 1600), [1600, 1610), [1610, 1620), [1620, 1621), [1621, 1622) ->
		// [0, 1024), [1024, 1536), [1536, 1600), [1600, 1610), [1610, 1620), [1620, 1622)
		// ([1621, 1622): 1622 -> rightmost bit 2 -> start 1620 < 1621, so window {1620,1622} is picked.)
		files := visibleFiles{
			f(0, 1024),
			f(1024, 1536),
			f(1536, 1600),
			f(1600, 1610),
			f(1610, 1620),
			f(1620, 1621),
			f(1621, 1622),
		}
		mr := findMergeRangeInFiles(files, stepSize, 1622, bigSpan, false)
		assert.True(t, mr.needMerge)
		assert.Equal(t, uint64(1620), mr.from)
		assert.Equal(t, uint64(1622), mr.to)
	})

	t.Run("partial_overlap_must_not_be_selected", func(t *testing.T) {
		// [0, 1024), [1024, 1536), [1536, 1600), [1600, 1618), [1618, 1620), [1620, 1621), [1621, 1622) ->
		// [0, 1024), [1024, 1536), [1536, 1600), [1600, 1618), [1618, 1620), [1620, 1622)
		// The {1616, 1620} window proposed by [1618, 1620) would straddle the pre-existing
		// [1600, 1618) (its startTxNum 1600 < window's from 1616). clipMergeStartToFileBoundary
		// bumps the start up to 1618; the resulting [1618, 1620) is then rejected as
		// already-aligned, and the next iteration picks the safe trailing pair {1620, 1622}.
		// See #20878.
		files := visibleFiles{
			f(0, 1024),
			f(1024, 1536),
			f(1536, 1600),
			f(1600, 1618),
			f(1618, 1620),
			f(1620, 1621),
			f(1621, 1622),
		}
		mr := findMergeRangeInFiles(files, stepSize, 1622, bigSpan, false)
		assert.True(t, mr.needMerge)
		assert.Equal(t, uint64(1620), mr.from,
			"window must not straddle [1600, 1618); the safe candidate is the trailing pair")
		assert.Equal(t, uint64(1622), mr.to)
	})

	t.Run("step_rebase_swallow", func(t *testing.T) {
		// File boundaries here are not power-of-2 aligned: they're the original canonical
		// boundaries (1024, 1536, ..., 2046, 2047) multiplied by 1000, as would result from
		// a step-size rebase that changes one step into 1000 tx-nums. None of the resulting
		// endTxNums (1024000, 1536000, ..., 2047000) sit on a power-of-2 boundary, so the
		// merge algorithm's "largest aligned span ending at endTxNum" can fall strictly
		// inside an existing file.
		//
		// Past 2047000, single-step files [N-1, N) accumulate. They merge cleanly among
		// themselves whenever their endTxNum has a rightmost-set-bit span that fits inside
		// the post-2047000 region — that gives the binary tree of files below.
		//
		// The interesting moment is N=2048000. Its natural span is 16384 (2048000 = 125 *
		// 2^14, rightmost bit 2^14), giving natural start 2031616. That start lands inside
		// [2016000, 2032000): selecting {2031616, 2048000} as a merge window would either
		// drop coverage of [2016000, 2031616) or produce a file that overlaps [2016000,
		// 2032000). The clip bumps start up to 2032000 — the next safe boundary — producing
		// {2032000, 2048000}. That window cleanly absorbs the four trailing rebased files
		// at and above 2032000, the eight post-2047000 files, and the three latest
		// singletons (15 files into 1) without touching the still non-canonical
		// [2016000, 2032000) on its left.
		const maxSpan = uint64(1 << 20) // 1048576, large enough for the natural 16384 span
		files := visibleFiles{
			// Rebased canonical-step boundaries (×1000).
			f(0, 1024000),
			f(1024000, 1536000),
			f(1536000, 1792000),
			f(1792000, 1920000),
			f(1920000, 1984000),
			f(1984000, 2016000),
			f(2016000, 2032000),
			f(2032000, 2040000),
			f(2040000, 2044000),
			f(2044000, 2046000),
			f(2046000, 2047000),
			// Binary expansion of the post-2047000 region by N=2047996.
			f(2047000, 2047488),
			f(2047488, 2047744),
			f(2047744, 2047872),
			f(2047872, 2047936),
			f(2047936, 2047968),
			f(2047968, 2047984),
			f(2047984, 2047992),
			f(2047992, 2047996),
			// Latest singletons added at N=2047997, 2047998, 2047999, 2048000.
			f(2047996, 2047998),
			f(2047998, 2047999),
			f(2047999, 2048000),
		}
		mr := findMergeRangeInFiles(files, stepSize, 2048000, maxSpan, false)
		assert.True(t, mr.needMerge)
		assert.Equal(t, uint64(2032000), mr.from,
			"natural start 2031616 must be clipped up to 2032000 to avoid straddling [2016000, 2032000)")
		assert.Equal(t, uint64(2048000), mr.to)
	})

	// --- superSetCheck (history / inverted-index branch) ---

	t.Run("superSetCheck_resets_when_existing_file_covers_candidate", func(t *testing.T) {
		// [0, 1), [1, 2), [0, 4), [4, 5) -> with superSetCheck=true
		// [0, 1), [1, 2), [0, 4), [4, 5)   (no merge)
		// [1, 2) initially proposes {0, 2}; [0, 4) has same startTxNum 0 and endTxNum 4 >= 2,
		// so superSetCheck widens the candidate and clears needMerge. [4, 5) is self-aligned.
		files := visibleFiles{f(0, 1), f(1, 2), f(0, 4), f(4, 5)}
		mr := findMergeRangeInFiles(files, stepSize, 5, bigSpan, true)
		assert.False(t, mr.needMerge)
	})

	t.Run("superSetCheck_smaller_later_file_revives_merge", func(t *testing.T) {
		// [0, 1), [1, 2), [0, 4), [4, 5), [5, 6) -> with superSetCheck=true
		// [0, 1), [1, 2), [0, 4), [4, 6)
		// [0, 4) clears the {0, 2} candidate via superSetCheck; then [5, 6) has start 4 < 5
		// and re-arms needMerge with {4, 6}.
		files := visibleFiles{f(0, 1), f(1, 2), f(0, 4), f(4, 5), f(5, 6)}
		mr := findMergeRangeInFiles(files, stepSize, 6, bigSpan, true)
		assert.True(t, mr.needMerge)
		assert.Equal(t, uint64(4), mr.from)
		assert.Equal(t, uint64(6), mr.to)
	})

	// --- Coverage-mismatch guard: never propose a merge whose declared range
	// extends past the union of input files. Under --prune.mode=minimal,
	// retire's gap-detection guard (aggregator.go:2350) refuses to build empty
	// single-step files for the "pruned history" range, and can leave a lone
	// late-step file whose max-aligned window sits strictly left of it with
	// nothing in between. Without the coverage guard, merge would produce a
	// wider output whose name lies about its actual data coverage.

	t.Run("lone_late_file_at_non_max_aligned_position_no_merge", func(t *testing.T) {
		// [287, 288) with maxSpan=32 → no merge. calculateMergeStartTxNum would
		// propose start=256, but no file covers [256, 287); a merge would produce
		// a `.256-288` output containing only the [287, 288) portion, whose
		// declared step range lies about actual coverage.
		files := visibleFiles{f(287, 288)}
		mr := findMergeRangeInFiles(files, stepSize, 288, 32, false)
		assert.False(t, mr.needMerge,
			"lone non-aligned file must not trigger a wider merge with no coverage below it")
	})

	t.Run("lone_late_file_at_non_max_aligned_position_no_merge_superSet", func(t *testing.T) {
		files := visibleFiles{f(287, 288)}
		mr := findMergeRangeInFiles(files, stepSize, 288, 32, true)
		assert.False(t, mr.needMerge)
	})

	t.Run("gap_between_earlier_and_late_file_no_wider_merge", func(t *testing.T) {
		// [0, 256), [287, 288) with maxSpan=32 → no merge. f(0,256) doesn't extend
		// coverage past 256; [256, 287) remains uncovered.
		files := visibleFiles{f(0, 256), f(287, 288)}
		mr := findMergeRangeInFiles(files, stepSize, 288, 32, false)
		assert.False(t, mr.needMerge,
			"the gap between .0-256 and .287-288 must not be filled by a fabricated merge")
	})

	t.Run("contiguous_files_still_merge_after_guard", func(t *testing.T) {
		// The new guard must NOT block legitimate merges: contiguous files that
		// actually cover the proposed range should still merge as before. This is
		// the state after the mode-B history-download step populates the
		// intermediate preverified files.
		files := visibleFiles{
			f(256, 272),
			f(272, 280),
			f(280, 284),
			f(284, 286),
			f(286, 287),
			f(287, 288),
		}
		mr := findMergeRangeInFiles(files, stepSize, 288, 32, false)
		assert.True(t, mr.needMerge)
		assert.Equal(t, uint64(256), mr.from)
		assert.Equal(t, uint64(288), mr.to)
	})

	// --- Mode-C v4 bridge: a file with non-step-aligned endTxN
	// (emitted by mode-C boundary regen at a mid-step target) overlaps
	// with the per-step successor that lands during forward-exec.
	// Under the merge-on-retire model, a v4 file inside a proposed
	// merge range MUST block that merge. Retire's collate merges v4
	// content into a step-aligned .kv (Domain.stepSourcesForCollate)
	// and IntegrateDirtyFiles retires the v4 item
	// (subsumedV4ItemsForStepLocked); merge is free to fire on the
	// resulting step-aligned files afterwards. Bridging over v4 at
	// merge time would produce a wider file whose advertised range
	// spans the full step but whose content is a mix of v4's
	// pre-target snapshot + earlier files — misrepresenting the
	// merged file's true horizon.
	t.Run("v4_in_range_blocks_merge_until_retire_consumes_it", func(t *testing.T) {
		// stepSize=4. v4 at (8, 14): step-aligned start (step 2), mid-step end.
		// Walk from f(24,32) with span=32 tries to cover 0..32.
		// Any proposed merge whose range spans v4 MUST be skipped by the
		// guard — merger would otherwise write a wider file whose
		// advertised range spans the full step but whose content is a
		// mix of v4's pre-target snapshot + earlier files.
		filesWithV4 := visibleFiles{
			f(0, 8),   // legacy
			f(8, 14),  // v4: mid-step end (14 % 4 == 2)
			f(12, 16), // per-step overlapping v4
			f(16, 20),
			f(20, 24),
			f(24, 32),
		}
		mr := findMergeRangeInFiles(filesWithV4, uint64(4), 32, uint64(32), false)
		if mr.needMerge {
			// A merge proposal that doesn't cross v4 (post-v4 range only)
			// is still allowed — merger operating strictly right of v4
			// doesn't misrepresent coverage.
			assert.GreaterOrEqual(t, mr.from, uint64(14),
				"any proposed merge with v4 present must start after v4's endTxNum (%d) — got mr=(%d, %d)",
				uint64(14), mr.from, mr.to)
		}

		// After retire consumes v4 (simulated by removing v4 from files
		// AND replacing the overlapping f(12,16) with a fresh
		// step-aligned f(8,16) that contains the merged content),
		// merge fires normally on the resulting step-aligned partition,
		// spanning the full 0..32.
		filesPostRetire := visibleFiles{
			f(0, 8),
			f(8, 16),
			f(16, 20),
			f(20, 24),
			f(24, 32),
		}
		mr = findMergeRangeInFiles(filesPostRetire, uint64(4), 32, uint64(32), false)
		assert.True(t, mr.needMerge, "post-retire step-aligned partition must merge normally")
		assert.Equal(t, uint64(0), mr.from)
		assert.Equal(t, uint64(32), mr.to)
	})

	t.Run("v4_bridge_leaves_real_gaps_intact", func(t *testing.T) {
		// Guard: the relaxation only activates on mid-step endTxN AND
		// only when the bridge file actually overlaps coverStart. A
		// real gap between step-aligned files (both ends % stepSize == 0,
		// end < coverStart) must still break the walk so corrupted
		// coverage doesn't get silently merged over.
		//
		// Layout: f(0,4) then GAP then f(8,12), f(12,16). No v4-shaped
		// file. Walk from f(12,16) reaches coverStart=8 via f(8,12),
		// then f(0,4).end=4 ≠ 8 AND f(0,4) is step-aligned → break.
		// No bridge. calculateMergeStartTxNum(16, 4, 16) proposes
		// start=0, walk fails to reach it → no merge.
		files := visibleFiles{
			f(0, 4),
			f(8, 12),
			f(12, 16),
		}
		mr := findMergeRangeInFiles(files, uint64(4), 16, uint64(16), false)
		assert.False(t, mr.needMerge,
			"real gap in step-aligned partition must not be bridged")
	})
}

func Test_mergeEliasFano(t *testing.T) {
	firstList := []int{1, 298164, 298163, 13, 298160, 298159}
	slices.Sort(firstList)
	uniq := make(map[int]struct{})

	first := eliasfano32.NewEliasFano(uint64(len(firstList)), uint64(firstList[len(firstList)-1]))
	for _, v := range firstList {
		uniq[v] = struct{}{}
		first.AddOffset(uint64(v))
	}
	first.Build()
	firstBytes := first.AppendBytes(nil)

	fit := first.Iterator()
	for fit.HasNext() {
		v, _ := fit.Next()
		require.Contains(t, firstList, int(v))
	}

	secondList := []int{
		644951, 644995, 682653,
		644988, 644987, 644946, 644994,
		644942, 644945, 644941, 644940,
		644939, 644938, 644792, 644787,
	}
	slices.Sort(secondList)
	second := eliasfano32.NewEliasFano(uint64(len(secondList)), uint64(secondList[len(secondList)-1]))

	for _, v := range secondList {
		second.AddOffset(uint64(v))
		uniq[v] = struct{}{}
	}
	second.Build()
	secondBytes := second.AppendBytes(nil)

	sit := second.Iterator()
	for sit.HasNext() {
		v, _ := sit.Next()
		require.Contains(t, secondList, int(v))
	}

	var seq1, seq2 multiencseq.SequenceReader
	seq1.Reset(0, firstBytes)
	seq2.Reset(0, secondBytes)
	var mergedSeq multiencseq.SequenceBuilder
	err := mergedSeq.Merge(&seq1, &seq2, 0)
	require.NoError(t, err)
	menc := mergedSeq.AppendBytes(nil)

	var merged multiencseq.SequenceReader
	merged.Reset(0, menc)
	require.EqualValues(t, len(uniq), merged.Count())
	mergedLists := make([]int, 0, len(firstList)+len(secondList))
	mergedLists = append(mergedLists, firstList...)
	mergedLists = append(mergedLists, secondList...)
	slices.Sort(mergedLists)
	require.EqualValues(t, mergedLists[len(mergedLists)-1], merged.Max())

	mit := merged.Iterator(0)
	for mit.HasNext() {
		v, err := mit.Next()
		require.NoError(t, err)
		require.Contains(t, mergedLists, int(v))
	}
}

func TestCommitmentValTransformDomainPanicsWithNeedMergeFalse(t *testing.T) {
	t.Parallel()
	// Regression: aggregator.mergeFiles called commitmentValTransformDomain with a zero
	// MergeRange{needMerge:false} whenever the commitment domain had any() work (e.g. history-only
	// merge). That caused rawLookupFileByRange(0,0) to return
	// "file v2.0-storage.0-0.kv was not found".
	// Fix: (1) guard the call with values.needMerge in aggregator.go;
	//      (2) this panic assert catches future callers that violate the contract.
	d := emptyTestDomain(t, 1)
	dc := d.beginForTests()
	defer dc.Close()

	require.Panics(t, func() {
		_, _ = dc.commitmentValTransformDomain(MergeRange{needMerge: false}, dc, dc, nil, nil, false)
	})
}

func TestMergeFiles(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()

	db, d := testDbAndDomain(t)
	defer db.Close()
	defer d.Close()

	dc := d.beginForTests()
	defer dc.Close()

	txs := d.stepSize * 8
	data := generateTestData(t, 20, 52, txs, txs, 100)

	rwTx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer rwTx.Rollback()

	w := dc.NewWriter(db)

	prev := []byte{}
	for key, upd := range data {
		for _, v := range upd {
			err := w.PutWithPrev([]byte(key), v.value, v.txNum, prev)

			prev = v.value
			require.NoError(t, err)
		}
	}

	require.NoError(t, w.Flush(t.Context(), rwTx))
	w.Close()
	err = rwTx.Commit()
	require.NoError(t, err)

	err = db.UpdateNosync(t.Context(), func(tx kv.RwTx) error {
		collateAndMerge(t, tx, d, txs)
		return nil
	})
	require.NoError(t, err)

	rwTx, err = db.BeginRw(t.Context())
	require.NoError(t, err)
	defer rwTx.Rollback()

	dc = d.beginForTests()
	dc.Close()
}

func TestHistoryIndexMergeRetiresCoveredIndexInputs(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(10)
	for _, tc := range []struct {
		name   string
		joined bool
	}{
		{"merged history and index", true},
		{"merged index only", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			db, agg := testDbAndAggregatorv3(t, stepSize)
			for step := range kv.Step(2) {
				require.NoError(t, agg.buildFiles(ctx, db, step, collateAll, nil))
			}
			progressed, err := agg.mergeLoopStep(ctx, 2*stepSize)
			require.NoError(t, err)
			require.True(t, progressed, "expected a values merge first")
			source := agg.BeginFilesRo()
			defer source.Close()
			ranges := source.findMergeRange(2*stepSize, stepSize, agg.StepsInFrozenFile())
			require.True(t, ranges.domain[kv.AccountsDomain].history.index.needMerge, "expected an index merge")
			if tc.joined {
				require.True(t, ranges.domain[kv.AccountsDomain].history.history.needMerge, "expected a history merge")
			} else {
				ranges.domain[kv.AccountsDomain].history.history = MergeRange{}
			}
			inputs, err := source.filesInRange(ranges)
			require.NoError(t, err)
			indexInputs := inputs.DomainInvertedIndexFiles(kv.AccountsDomain)
			require.Len(t, indexInputs, 2, "one-step index inputs")
			var inputPaths []string
			for _, in := range indexInputs {
				inputPaths = append(inputPaths, in.FilePaths(agg.dirs.Snap)...)
			}
			merged, err := source.mergeFiles(ctx, inputs, ranges)
			require.NoError(t, err)
			source.Close()

			agg.IntegrateMergedDirtyFiles(merged)
			require.NoError(t, agg.RemoveOverlapsAfterMerge())

			accounts := agg.d[kv.AccountsDomain]
			if tc.joined {
				require.Equal(t, 1, accounts.InvertedIndex.dirtyFiles.Len(), "the merged index replaced the one-step inputs")
				for _, path := range inputPaths {
					require.NoFileExistsf(t, filepath.Join(agg.dirs.Snap, path), "covered index input")
				}
				return
			}
			require.Equal(t, 3, accounts.InvertedIndex.dirtyFiles.Len(), "an unmerged history still needs the one-step index inputs")
			for _, path := range inputPaths {
				require.FileExistsf(t, filepath.Join(agg.dirs.Snap, path), "index input of an unmerged history")
			}
		})
	}
}

func TestAlignFilesToStepSizeRetiresHistoryIndexOnError(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(10)
	ctx := t.Context()
	db, agg := testDbAndAggregatorv3(t, stepSize)
	for step := range kv.Step(2) {
		require.NoError(t, agg.buildFiles(ctx, db, step, collateAll, nil))
	}
	accounts := agg.d[kv.AccountsDomain].History
	storage := agg.d[kv.StorageDomain].History
	for _, h := range []*History{accounts, storage} {
		require.NoError(t, os.MkdirAll(filepath.Join(h.vNewFilePath(0, 2), "block"), 0o755))
	}
	_, err := agg.AlignFilesToStepSize(ctx, 2*stepSize)
	require.Error(t, err)

	require.NoError(t, dir.RemoveAll(accounts.vNewFilePath(0, 2)))
	reader := agg.BeginFilesRo()
	defer reader.Close()
	_, err = agg.AlignFilesToStepSize(ctx, 2*stepSize)
	require.ErrorContains(t, err, storage.vNewFilePath(0, 2))
	require.FileExists(t, accounts.vNewFilePath(0, 2))
	require.FileExists(t, accounts.InvertedIndex.efNewFilePath(0, 2))
	for step := range kv.Step(2) {
		require.FileExists(t, accounts.vNewFilePath(step, step+1))
		require.FileExists(t, accounts.InvertedIndex.efNewFilePath(step, step+1))
	}
	reader.Close()
	for step := range kv.Step(2) {
		require.NoFileExists(t, accounts.vNewFilePath(step, step+1))
		require.NoFileExists(t, accounts.InvertedIndex.efNewFilePath(step, step+1))
		require.FileExists(t, storage.vNewFilePath(step, step+1))
		require.FileExists(t, storage.InvertedIndex.efNewFilePath(step, step+1))
	}
}

func TestHistoryOnlyMergePairsWithIndex(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(10)
	const domain = kv.AccountsDomain
	ctx := t.Context()
	db, agg := testDbAndAggregatorv3(t, stepSize)
	key := make([]byte, 20)
	before, after := []byte("before"), []byte("after")
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		source := agg.BeginFilesRo()
		defer source.Close()
		writer := source.d[domain].NewWriter(db)
		defer writer.Close()
		require.NoError(t, writer.PutWithPrev(key, before, 1, nil))
		require.NoError(t, writer.PutWithPrev(key, after, stepSize+1, before))
		return writer.Flush(ctx, tx)
	}))
	for step := range kv.Step(2) {
		require.NoError(t, agg.buildFiles(ctx, db, step, collateAll, nil))
	}
	progressed, err := agg.mergeLoopStep(ctx, 2*stepSize)
	require.NoError(t, err)
	require.True(t, progressed, "expected a values merge first")

	source := agg.BeginFilesRo()
	defer source.Close()
	ranges := &Ranges{}
	rangeToMerge := source.d[domain].findMergeRange(2*stepSize, stepSize, agg.StepsInFrozenFile())
	require.True(t, rangeToMerge.history.history.needMerge)
	rangeToMerge.history.index = MergeRange{}
	ranges.domain[domain] = rangeToMerge
	inputs, err := source.filesInRange(ranges)
	require.NoError(t, err)
	merged, err := source.mergeFiles(ctx, inputs, ranges)
	require.NoError(t, err)
	require.NotNil(t, merged.dHist[domain])
	index := merged.dIdx[domain]
	require.NotNil(t, index)
	source.Close()
	agg.IntegrateMergedDirtyFiles(merged)

	read := agg.BeginFilesRo()
	defer read.Close()
	require.Same(t, index, read.d[domain].ht.iit.files[0].src)
	value, ok, err := read.d[domain].ht.historySeekInFiles(key, stepSize)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, before, value)
}

func TestMergeReplacementClosesAfterReaders(t *testing.T) {
	t.Parallel()
	const domain = kv.CodeDomain
	for _, tc := range []struct {
		name            string
		afterValueMerge bool
		files           func(*AggregatorRoTx) visibleFiles
	}{
		{"values", false, func(at *AggregatorRoTx) visibleFiles { return at.d[domain].files }},
		{"history", true, func(at *AggregatorRoTx) visibleFiles { return at.d[domain].ht.files }},
		{"history_index", true, func(at *AggregatorRoTx) visibleFiles { return at.d[domain].ht.iit.files }},
		{"logaddrs", true, func(at *AggregatorRoTx) visibleFiles { return at.searchII(kv.LogAddrIdx).files }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const stepSize = uint64(10)
			ctx := t.Context()
			db, agg := testDbAndAggregatorv3(t, stepSize)
			for step := range kv.Step(2) {
				require.NoError(t, agg.buildFiles(ctx, db, step, collateAll, nil))
			}
			// Each domain merges its values before its own history and history index.
			// Standalone indexes wait for a pass with no domain value merges.
			if tc.afterValueMerge {
				progressed, err := agg.mergeLoopStep(ctx, 2*stepSize)
				require.NoError(t, err)
				require.True(t, progressed, "expected a merge of the value files")
			}
			source := agg.BeginFilesRo()
			defer source.Close()
			require.Len(t, tc.files(source), 2)
			ranges := source.findMergeRange(2*stepSize, stepSize, agg.StepsInFrozenFile())
			inputs, err := source.filesInRange(ranges)
			require.NoError(t, err)
			merged, err := source.mergeFiles(ctx, inputs, ranges)
			require.NoError(t, err)
			t.Cleanup(merged.Close)
			source.Close()

			fileIn := func(view *AggregatorRoTx) *FilesItem {
				t.Helper()
				files := tc.files(view)
				require.Len(t, files, 1)
				return files[0].src
			}
			// OpenFolder publishes the mappings it opens from disk. Pin that view
			// before the merge publishes its own mappings of the same files.
			require.NoError(t, agg.OpenFolder(db))
			oldView := agg.BeginFilesRo()
			defer oldView.Close()
			original := fileIn(oldView)
			t.Cleanup(original.closeFiles)
			originalMapping := original.decompressor
			paths := original.FilePaths(agg.dirs.Snap)
			require.Greater(t, len(paths), 1, "expected a data file and its accessors")

			agg.IntegrateMergedDirtyFiles(merged)
			newView := agg.BeginFilesRo()
			defer newView.Close()
			replacement := fileIn(newView)
			replacementMapping := replacement.decompressor
			require.NotSame(t, originalMapping, replacementMapping)
			require.Equal(t, paths, replacement.FilePaths(agg.dirs.Snap))
			require.True(t, originalMapping.IsOpen(), "the old reader still holds this mapping")

			oldView.Close()
			require.False(t, originalMapping.IsOpen(), "the last reader must release the old mapping")
			require.Empty(t, original.FilePaths(agg.dirs.Snap), "the old accessor handles must close too")
			require.True(t, replacementMapping.IsOpen())
			for _, path := range paths {
				require.FileExists(t, filepath.Join(agg.dirs.Snap, path))
			}
			newView.Close()
			agg.Close()
			require.False(t, replacementMapping.IsOpen())
		})
	}
}

func TestDomainMergeCancellationClosesOutput(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(32)
	_, d := testDbAndDomainOfStep(t, statecfg.Schema.CommitmentDomain, stepSize)
	d.Accessors = statecfg.AccessorBTree | statecfg.AccessorHashMap | statecfg.AccessorExistence
	dt := d.beginForTests()
	defer dt.Close()
	r := NewDomainRanges(kv.CommitmentDomain, *NewMergeRange("commitment", true, 0, 4*stepSize), HistoryRanges{}, stepSize)
	outputs := []string{
		d.kvNewFilePath(0, 4), d.kviAccessorNewFilePath(0, 4),
		d.kvBtAccessorNewFilePath(0, 4), d.kvExistenceIdxNewFilePath(0, 4),
	}
	merge := func() {
		t.Helper()
		values, index, history, err := dt.mergeFiles(t.Context(), nil, nil, nil, r, nil, true, background.NewProgressSet())
		values.closeFiles()
		index.closeFiles()
		history.closeFiles()
		require.NoError(t, err)
		for _, path := range outputs {
			require.FileExists(t, path)
		}
	}
	merge()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	outputPath := d.kvNewFilePath(0, 4)
	var mergedData *seg.Decompressor
	d._testBuildAccessorHook = func(_ *recsplit.RecSplit, data *seg.Decompressor) {
		require.FileExists(t, outputPath)
		require.True(t, data.IsOpen())
		mergedData = data
		cancel()
	}
	values, index, history, err := dt.mergeFiles(ctx, nil, nil, nil, r, nil, true, background.NewProgressSet())
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, values)
	require.Nil(t, index)
	require.Nil(t, history)
	require.NotNil(t, mergedData)
	require.False(t, mergedData.IsOpen())
	for _, path := range outputs {
		require.FileExists(t, path)
	}
	d._testBuildAccessorHook = nil
	merge()
}

func (a *Aggregator) MergeWithTempDirForTest(ctx context.Context, toTxNum uint64, domain kv.Domain, tmpDir string) (bool, error) {
	mergeWorkers := a.workers.getMerge()
	a.workers.setMerge(1)
	defer a.workers.setMerge(mergeWorkers)
	d := a.d[domain]
	prevTmpDir := d.dirs.Tmp
	d.dirs.Tmp = tmpDir
	defer func() { d.dirs.Tmp = prevTmpDir }()
	return a.mergeLoopStep(ctx, toTxNum)
}

func TestHistoryMergeCancellationRemovesOutputs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		phase          string
		existingOutput bool
	}{
		{phase: "history"},
		{phase: "history", existingOutput: true},
		{phase: "index", existingOutput: true},
		{phase: "before_merge", existingOutput: true},
	} {
		t.Run(fmt.Sprintf("%s/existing_output=%t", tc.phase, tc.existingOutput), func(t *testing.T) {
			db, h := filledHistoryValues(t, false, map[string][]upd{
				"key": {{txNum: 1}, {txNum: 17, value: []byte("value")}},
			})
			ps := background.NewProgressSet()
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				for step := range kv.Step(2) {
					if err := h.collateBuildIntegrate(t.Context(), step, tx, ps); err != nil {
						return err
					}
				}
				return nil
			}))
			ht := h.beginForTests()
			defer ht.Close()
			r := NewHistoryRanges(
				*NewMergeRange("accounts", true, 0, 2*h.stepSize),
				*NewMergeRange("accounts", true, 0, 2*h.stepSize),
			)
			indexFiles, historyFiles, err := ht.staticFilesInRange(r)
			require.NoError(t, err)
			require.Len(t, indexFiles, 2)
			require.Len(t, historyFiles, 2)
			outputs := []string{
				h.vNewFilePath(0, 2), h.vAccessorNewFilePath(0, 2),
				h.InvertedIndex.efNewFilePath(0, 2), h.InvertedIndex.efAccessorNewFilePath(0, 2),
			}
			merge := func() {
				t.Helper()
				index, history, err := ht.mergeFiles(t.Context(), indexFiles, historyFiles, r, ps)
				index.closeFiles()
				history.closeFiles()
				require.NoError(t, err)
				for _, path := range outputs {
					require.FileExists(t, path)
				}
			}
			if tc.existingOutput {
				merge()
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			cancelBuild := func(*recsplit.RecSplit) {
				require.FileExists(t, h.InvertedIndex.efNewFilePath(0, 2))
				require.FileExists(t, h.vNewFilePath(0, 2))
				cancel()
			}
			switch tc.phase {
			case "before_merge":
				cancel()
			case "index":
				h.InvertedIndex._testBuildAccessorHook = cancelBuild
			case "history":
				h._testBuildVIHook = func() { cancelBuild(nil) }
			}
			index, history, err := ht.mergeFiles(ctx, indexFiles, historyFiles, r, ps)
			require.ErrorIs(t, err, context.Canceled)
			require.Nil(t, index)
			require.Nil(t, history)
			for _, path := range outputs {
				require.NoFileExists(t, path)
			}

			h._testBuildVIHook = nil
			h.InvertedIndex._testBuildAccessorHook = nil
			merge()
		})
	}
}

func TestMergeFilesWithDependency(t *testing.T) {
	t.Parallel()

	newTestDomain := func(dom kv.Domain) *Domain {
		cfg := statecfg.Schema.GetDomainCfg(dom)

		salt := uint32(1)
		dirs := datadir.New(t.TempDir())
		cfg.Hist.IiCfg.Name = kv.InvertedIdx(0)
		cfg.Hist.IiCfg.FileVersion = statecfg.IIVersionTypes{DataEF: version.V1_0_standart, AccessorEFI: version.V1_0_standart}

		d, err := NewDomain(cfg, 1, config3.DefaultStepsInFrozenFile, dirs, log.New())
		if err != nil {
			panic(err)
		}
		d.salt.Store(&salt)

		d.History.InvertedIndex.Accessors = 0
		d.History.Accessors = 0
		d.Accessors = 0
		t.Cleanup(d.Close)
		return d
	}

	setup := func() (account, storage, commitment *Domain) {
		account, storage, commitment = newTestDomain(0), newTestDomain(1), newTestDomain(3)
		checker := NewDependencyIntegrityChecker(log.New())
		info := &DependentInfo{
			entity: FromDomain(commitment.Name),
			filesGetter: func() *DirtyFiles {
				return commitment.dirtyFiles
			},
			accessors: &commitment.Accessors,
		}
		checker.AddDependency(FromDomain(account.Name), info)
		checker.AddDependency(FromDomain(storage.Name), info)
		account.SetChecker(checker)
		storage.SetChecker(checker)
		return
	}

	setupFiles := func(d *Domain, mergedMissing bool) {
		kvf := fmt.Sprintf("v1.0-%s", d.Name.String()) + ".%d-%d.kv"
		files := []string{fmt.Sprintf(kvf, 0, 1), fmt.Sprintf(kvf, 1, 2)}
		if !mergedMissing {
			files = append(files, fmt.Sprintf(kvf, 0, 2))
		}
		d.scanDirtyFiles(files)
		d.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor = &seg.Decompressor{}
			return true
		})
	}

	t.Run("all merged files present", func(t *testing.T) {
		account, storage, commitment := setup()
		setupFiles(account, false)
		setupFiles(storage, false)
		setupFiles(commitment, false)

		checkFn := func(files visibleFiles) {
			assert.Equal(t, 1, len(files))
			assert.Equal(t, 0, int(files[0].startTxNum))
			assert.Equal(t, 2, int(files[0].endTxNum))
		}

		ac, sc, cc := account.beginForTests(), storage.beginForTests(), commitment.beginForTests()
		defer ac.Close()
		defer sc.Close()
		defer cc.Close()

		checkFn(ac.files)
		checkFn(sc.files)
		checkFn(cc.files)
	})

	t.Run("commitment merged missing", func(t *testing.T) {
		account, storage, commitment := setup()
		setupFiles(account, false)
		setupFiles(storage, false)
		setupFiles(commitment, true)

		checkFn := func(files visibleFiles) {
			assert.Equal(t, 2, len(files))
			assert.Equal(t, 0, int(files[0].startTxNum))
			assert.Equal(t, 1, int(files[0].endTxNum))
			assert.Equal(t, 1, int(files[1].startTxNum))
			assert.Equal(t, 2, int(files[1].endTxNum))
		}

		ac, sc, cc := account.beginForTests(), storage.beginForTests(), commitment.beginForTests()
		defer ac.Close()
		defer sc.Close()
		defer cc.Close()

		checkFn(ac.files)
		checkFn(sc.files)
		checkFn(cc.files)
	})

	t.Run("check garbage in all merged", func(t *testing.T) {
		account, storage, commitment := setup()
		setupFiles(account, false)
		setupFiles(storage, false)
		setupFiles(commitment, false)

		checkFn := func(dtx *DomainRoTx, garbageCount int) {
			var mergedF *FilesItem
			items := dtx.d.dirtyFiles.Items()

			if len(items) == 3 {
				mergedF = items[2]
			}
			assert.Len(t, dtx.garbage(mergedF), garbageCount)
		}

		ac, sc, cc := account.beginForTests(), storage.beginForTests(), commitment.beginForTests()
		defer ac.Close()
		defer sc.Close()
		defer cc.Close()

		checkFn(ac, 0) // should give 0 because corresponding commitment garbage is not deleted
		checkFn(sc, 0)
		checkFn(cc, 2)

		// delete the smaller files
		commitment.dirtyFiles.Delete(&FilesItem{startTxNum: 0, endTxNum: 1})
		commitment.dirtyFiles.Delete(&FilesItem{startTxNum: 1, endTxNum: 2})

		// refresh visible files
		ac.Close()
		sc.Close()
		cc.Close()

		ac, sc, cc = account.beginForTests(), storage.beginForTests(), commitment.beginForTests()
		defer ac.Close()
		defer sc.Close()
		defer cc.Close()

		checkFn(ac, 2)
		checkFn(sc, 2)
		checkFn(cc, 0)
	})

	t.Run("check garbage in all merged (external gc)", func(t *testing.T) {
		account, storage, commitment := setup()
		setupFiles(account, false)
		setupFiles(storage, false)
		setupFiles(commitment, false)

		checkFn := func(dtx *DomainRoTx, garbageCount int) {
			assert.Len(t, dtx.garbage(nil), garbageCount)
		}

		ac, sc, cc := account.beginForTests(), storage.beginForTests(), commitment.beginForTests()
		defer ac.Close()
		defer sc.Close()
		defer cc.Close()

		checkFn(ac, 2)
		checkFn(sc, 2)
		checkFn(cc, 2)

		// delete the smaller files
		commitment.dirtyFiles.Delete(&FilesItem{startTxNum: 0, endTxNum: 1})
		commitment.dirtyFiles.Delete(&FilesItem{startTxNum: 1, endTxNum: 2})

		// refresh visible files
		ac.Close()
		sc.Close()
		cc.Close()

		ac, sc, cc = account.beginForTests(), storage.beginForTests(), commitment.beginForTests()
		defer ac.Close()
		defer sc.Close()
		defer cc.Close()

		checkFn(ac, 2)
		checkFn(sc, 2)
		checkFn(cc, 0)
	})

	t.Run("check garbage commitment not merged", func(t *testing.T) {
		account, storage, commitment := setup()
		setupFiles(account, false)
		setupFiles(storage, false)
		setupFiles(commitment, true)

		checkFn := func(dtx *DomainRoTx) {
			var mergedF *FilesItem
			items := dtx.d.dirtyFiles.Items()

			if len(items) == 3 {
				mergedF = items[2]
			}
			assert.Len(t, dtx.garbage(mergedF), 0)
		}

		ac, sc, cc := account.beginForTests(), storage.beginForTests(), commitment.beginForTests()
		defer ac.Close()
		defer sc.Close()
		defer cc.Close()

		checkFn(ac)
		checkFn(sc)
		checkFn(cc)
	})

	t.Run("check garbage commitment not merged (external gc i.e. mergedFile=nil)", func(t *testing.T) {
		account, storage, commitment := setup()
		setupFiles(account, false)
		setupFiles(storage, false)
		setupFiles(commitment, true)

		checkFn := func(dtx *DomainRoTx) {
			assert.Len(t, dtx.garbage(nil), 0)
		}

		ac, sc, cc := account.beginForTests(), storage.beginForTests(), commitment.beginForTests()
		defer ac.Close()
		defer sc.Close()
		defer cc.Close()

		checkFn(ac)
		checkFn(sc)
		checkFn(cc)
	})
}

func TestHistoryAndIIAlignment(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	db := mdbxtest.InMem(t, mdbx.New(dbcfg.ChainDB, logger), dirs.Chaindata).MustOpen()
	t.Cleanup(db.Close)

	agg := NewTest(dirs).Logger(logger).StepSize(1).MustOpen(t.Context())
	t.Cleanup(agg.Close)
	setup := func() (account *Domain) {
		require.NoError(t, agg.RegisterDomain(statecfg.Schema.GetDomainCfg(kv.AccountsDomain), nil, dirs, logger))
		domain := agg.d[kv.AccountsDomain]
		domain.History.InvertedIndex.Accessors = 0
		domain.History.Accessors = 0
		domain.Accessors = 0
		return domain
	}

	account := setup()
	require.NotNil(t, account.InvertedIndex.checker)

	h := account.History
	ii := h.InvertedIndex

	h.scanDirtyFiles([]string{
		"v1.0-accounts.0-1.v",
		"v1.0-accounts.1-2.v",
		"v1.0-accounts.2-3.v",
		"v1.0-accounts.3-4.v",
	})

	h.dirtyFiles.Scan(func(item *FilesItem) bool {
		item.decompressor = &seg.Decompressor{}
		return true
	})
	t.Cleanup(func() {
		h.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor.Close()
			return true
		})
	})

	ii.scanDirtyFiles([]string{
		"v1.0-accounts.0-1.ef",
		"v1.0-accounts.1-2.ef",
		"v1.0-accounts.2-3.ef",
		"v1.0-accounts.3-4.ef",
		"v1.0-accounts.0-4.ef",
	})
	ii.dirtyFiles.Scan(func(item *FilesItem) bool {
		item.decompressor = &seg.Decompressor{}
		return true
	})
	t.Cleanup(func() {
		ii.dirtyFiles.Scan(func(item *FilesItem) bool {
			item.decompressor.Close()
			return true
		})
	})

	roTx := h.beginForTests()
	defer roTx.Close()

	for i, f := range roTx.files {
		require.Equal(t, uint64(i), f.startTxNum)
		require.Equal(t, uint64(i+1), f.endTxNum)
	}

	for i, f := range roTx.iit.files {
		require.Equal(t, uint64(i), f.startTxNum)
		require.Equal(t, uint64(i+1), f.endTxNum)
	}

	require.Len(t, roTx.garbage(&FilesItem{startTxNum: 0, endTxNum: 4}), 4)

	// no garbage with iit, since history is not merged
	require.Len(t, roTx.iit.garbage(&FilesItem{startTxNum: 0, endTxNum: 4}), 0)
}

// TestInvIndexMergeFiles_SharedKey verifies that mergeFiles correctly merges N .ef
// files where a single key appears in every file, producing a merged sequence that
// contains all expected txNums.
func TestInvIndexMergeFiles_SharedKey(t *testing.T) {
	t.Parallel()

	// aggStep > SIMPLE_SEQUENCE_MAX_THRESHOLD (16) forces EliasFano encoding per file,
	// exercising the expensive merge path.
	const aggStep = 32
	const numFiles = 4
	// module=1 means key-1 appears at every txNum, so it is present in all files.
	const module = 1

	txs := uint64(numFiles) * aggStep
	ctx := context.Background()

	db, ii, _ := filledInvIndexOfSize(t, txs, aggStep, module)

	tx := mdbxtest.BeginRw(t, db)

	ps := background.NewProgressSet()
	for step := range kv.Step(numFiles) {
		require.NoError(t, ii.collateBuildIntegrate(ctx, step, tx, ps))
	}

	ic := ii.beginForTests()
	defer ic.Close()

	maxEndTxNum := ii.dirtyFilesEndTxNumMinimax()
	maxSpan := ii.stepSize * config3.DefaultStepsInFrozenFile
	mr := ic.findMergeRange(maxEndTxNum, maxSpan)
	require.True(t, mr.needMerge)
	require.EqualValues(t, 0, mr.from)
	require.EqualValues(t, txs, mr.to)

	inputFiles := ic.staticFilesInRange(mr.from, mr.to)
	require.Len(t, inputFiles, numFiles)

	out, err := ic.mergeFiles(ctx, inputFiles, mr.from, mr.to, ps)
	require.NoError(t, err)
	t.Cleanup(out.closeFilesAndRemove)

	// filledInvIndexOfSize adds key k when txNum%k==0; for k=1 that is every txNum 1..txs.
	g := ic.dataReader(out.decompressor)
	g.Reset(0)
	require.True(t, g.HasNext(), "merged file must not be empty")

	key, _ := g.Next(nil)
	val, _ := g.Next(nil)
	require.False(t, g.HasNext(), "expected exactly one key in merged file")

	var expectedKey [8]byte
	binary.BigEndian.PutUint64(expectedKey[:], 1)
	require.Equal(t, expectedKey[:], key)

	var seq multiencseq.SequenceReader
	seq.Reset(mr.from, val)
	it := seq.Iterator(0)

	got := make([]uint64, 0, txs-1)
	for it.HasNext() {
		v, err := it.Next()
		require.NoError(t, err)
		got = append(got, v)
	}

	// filledInvIndexOfSize fills txNums 1..txs, but step (numFiles-1) covers
	// [txs-aggStep, txs), so txNum==txs is not yet collated into a file.
	want := make([]uint64, 0, txs-1)
	for txNum := uint64(1); txNum < txs; txNum++ {
		want = append(want, txNum)
	}
	require.Equal(t, want, got)
}

// makeVisibleFile is a compact constructor for tests below.
func makeVisibleFile(startTxNum, endTxNum uint64) visibleFile {
	return visibleFile{
		startTxNum: startTxNum,
		endTxNum:   endTxNum,
		src:        &FilesItem{startTxNum: startTxNum, endTxNum: endTxNum},
	}
}

// TestFindMergeRangeInFiles_V4PairFiresAsAlignedRange pins the positive
// v4-pair detection: when both v4 #1 [step*ss, cut) and v4 #2 [cut,
// (step+1)*ss) exist, findMergeRangeInFiles returns the aligned single-
// step range so the merge scheduler consolidates them into a standard
// step-aligned output. Without this the wider algorithm skips the range
// entirely (rangeContainsV4Item is true) and the v4 pair accumulates on
// disk forever.
func TestFindMergeRangeInFiles_V4PairFiresAsAlignedRange(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(1000)

	// v4 pair tiling step 3.
	files := visibleFiles{
		makeVisibleFile(3000, 3512), // v4 #1
		makeVisibleFile(3512, 4000), // v4 #2
	}

	got := findMergeRangeInFiles(files, stepSize, 4000, 32*stepSize, false)
	require.True(t, got.needMerge, "v4 pair tiling step 3 must fire a merge")
	require.Equal(t, uint64(3000), got.from, "aligned merge starts at step*stepSize")
	require.Equal(t, uint64(4000), got.to, "aligned merge ends at (step+1)*stepSize")
}

// TestFindMergeRangeInFiles_LoneV4OneStillSkipped pins the negative
// half: a v4 #1 without its v4 #2 tail must not fire — the merge would
// miss the [T+1, stepEnd) tail that retire hasn't produced yet.
func TestFindMergeRangeInFiles_LoneV4OneStillSkipped(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(1000)

	// Only v4 #1 for step 3, no v4 #2.
	files := visibleFiles{
		makeVisibleFile(3000, 3512),
	}

	got := findMergeRangeInFiles(files, stepSize, 4000, 32*stepSize, false)
	require.False(t, got.needMerge, "lone v4 #1 (no v4 #2 tail yet) must not fire a merge")
}

// TestFindMergeRangeInFiles_V4PairRespectsMaxEndTxNum pins the
// synchronization frontier: the v4-pair merge must not fire if the
// pair's aligned stepEnd exceeds maxEndTxNum.
func TestFindMergeRangeInFiles_V4PairRespectsMaxEndTxNum(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(1000)

	files := visibleFiles{
		makeVisibleFile(3000, 3512),
		makeVisibleFile(3512, 4000),
	}

	got := findMergeRangeInFiles(files, stepSize, 3999, 32*stepSize, false)
	require.False(t, got.needMerge, "pair with stepEnd=4000 must not fire when maxEndTxNum=3999")
}

// TestFindMergeRangeInFiles_V4PairPrecedesWiderAligned pins the
// scheduling preference: when a v4 pair AND a wider-aligned candidate
// both exist, fire the v4 pair first so its consolidation lands before
// the widen. The wider merge will pick up the freshly-consolidated
// step-aligned file on the next scheduling cycle.
func TestFindMergeRangeInFiles_V4PairPrecedesWiderAligned(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(1000)

	// Steps 0, 1, 2 are standard aligned; step 3 has a v4 pair.
	// Without v4-pair priority, findMergeRangeInFiles would propose a
	// wider merge over [0, 4000) that either skips (v4 in range) or
	// silently corrupts. With v4-pair priority, we return the aligned
	// single-step consolidation for step 3 first.
	files := visibleFiles{
		makeVisibleFile(0, 1000),
		makeVisibleFile(1000, 2000),
		makeVisibleFile(2000, 3000),
		makeVisibleFile(3000, 3512),
		makeVisibleFile(3512, 4000),
	}

	got := findMergeRangeInFiles(files, stepSize, 4000, 32*stepSize, false)
	require.True(t, got.needMerge, "must fire the v4-pair merge")
	require.Equal(t, uint64(3000), got.from, "v4-pair merge starts at step 3's start")
	require.Equal(t, uint64(4000), got.to, "v4-pair merge ends at step 3's end")
}

// TestFindMergeRangeInFiles_V4ChainOfThreeTilesFires pins the merge
// for a step a mode-B unwind has split a third time: v4 #1, the unwind's
// own tail, and the tail retire writes once forward exec reaches the
// step end. Three tiles still tile the step, so the step must still
// consolidate — a pair-only rule leaves it in v4 form forever, and every
// read of it keeps paying the v4 lookup.
func TestFindMergeRangeInFiles_V4ChainOfThreeTilesFires(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(1000)

	files := visibleFiles{
		makeVisibleFile(3000, 3512), // v4 #1
		makeVisibleFile(3512, 3620), // unwind tail
		makeVisibleFile(3620, 4000), // retire tail
	}

	got := findMergeRangeInFiles(files, stepSize, 4000, 32*stepSize, false)
	require.True(t, got.needMerge, "three v4 tiles tiling step 3 must fire a merge")
	require.Equal(t, uint64(3000), got.from, "aligned merge starts at step*stepSize")
	require.Equal(t, uint64(4000), got.to, "aligned merge ends at (step+1)*stepSize")
}

// TestFindMergeRangeInFiles_V4ChainWithGapStaysSkipped pins the negative
// half: tiles that leave a hole in the step must not fire, or the merged
// file would advertise a range wider than its content.
func TestFindMergeRangeInFiles_V4ChainWithGapStaysSkipped(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(1000)

	files := visibleFiles{
		makeVisibleFile(3000, 3512),
		makeVisibleFile(3620, 4000), // [3512, 3620) uncovered
	}

	got := findMergeRangeInFiles(files, stepSize, 4000, 32*stepSize, false)
	require.False(t, got.needMerge, "a hole between v4 tiles must not fire a merge")
}

func TestMergeResultFilePathsIncludesHistory(t *testing.T) {
	t.Parallel()
	item := func(path string) *FilesItem {
		return &FilesItem{existence: &existence.Filter{FilePath: path}}
	}
	var mf MergeResult
	mf.dHist[kv.AccountsDomain] = item("/snap/history/v1.0-accounts.0-2.v")
	mf.dIdx[kv.AccountsDomain] = item("/snap/idx/v1.0-accounts.0-2.ef")
	require.Equal(t, []string{"history/v1.0-accounts.0-2.v", "idx/v1.0-accounts.0-2.ef"}, mf.FilePaths("/snap"))
}

// The merge loop's idle pass is what reconciles a cover the node did not merge
// itself — one that arrived from a peer. Nothing else reaches it: a merge
// reconciles only the files it consumed, and OpenFolder deliberately leaves a
// covered file dirty, which the interrupted-merge refusal and the retire
// boundary both read. So the loop has to end on that pass even when it found
// work to do first, or a downloaded cover never retires what it contains and
// the planner rebuilds inside a range the node already holds.
func TestMergeLoop_RetiresWhatAnArrivedCoverCovers(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	stepSize, stepsInFrozenFile := uint64(10), uint64(2)
	db, agg := testDbAndAggregatorSmallFrozen(t, stepSize, stepsInFrozenFile)
	generate := func(ranges []testFileRange) {
		generateAccountsFile(t, agg.Dirs(), ranges)
		generateCodeFile(t, agg.Dirs(), ranges)
		generateStorageFile(t, agg.Dirs(), ranges)
		generateCommitmentFile(t, agg.Dirs(), ranges)
	}
	generate([]testFileRange{{0, 2}, {2, 4}, {4, 5}})
	require.NoError(t, agg.OpenFolder(db))

	generate([]testFileRange{{0, 4}})
	require.NoError(t, agg.OpenFolder(db))

	require.NoError(t, agg.MergeLoop(t.Context()))

	var steps [][2]uint64
	agg.d[kv.AccountsDomain].dirtyFiles.Scan(func(item *FilesItem) bool {
		steps = append(steps, [2]uint64{item.startTxNum / stepSize, item.endTxNum / stepSize})
		return true
	})
	require.NotContains(t, steps, [2]uint64{0, 2},
		"the arrived cover contains this file and the loop left it dirty: "+
			"the planner will rebuild inside a range the node already holds")
	require.NotContains(t, steps, [2]uint64{2, 4},
		"the arrived cover contains this file and the loop left it dirty")
}
