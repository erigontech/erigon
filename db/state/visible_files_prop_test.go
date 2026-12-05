package state

import (
	"testing"
	"testing/quick"

	"github.com/erigontech/erigon/db/seg"
)

// Random dirty files -> calcVisibleFiles -> check what readers may see:
//  1. every visible file is a dirty file that is open, not marked for deletion and ends at or before toTxNum;
//  2. visible files are sorted and do not overlap;
//  3. no visible file lies inside a bigger file that could be visible (merged files replace their parts);
//  4. every txNum held by a file that could be visible is held by a visible file (nothing readable is lost);
//  5. dirty files are not changed.
func TestCalcVisibleFiles_Properties(t *testing.T) {
	t.Parallel()
	const stepSize = 16
	// each uint16 is one dirty file: bits 0-1 merge level (1, 2, 4 or 8 steps), bits 2-6 position,
	// bit 7 marked for deletion, bit 8 not opened
	prop := func(layout []uint16, toStep uint8) bool {
		dirty := newDirtyFiles()
		for _, x := range layout {
			size := uint64(1) << (x & 3) * stepSize
			start := uint64(x>>2&31) * size
			it := newFilesItem(start, start+size)
			if x>>8&1 == 0 {
				it.decompressor = &seg.Decompressor{}
			}
			it.canDelete.Store(x>>7&1 == 1)
			dirty.Set(it)
		}
		toTxNum := uint64(toStep) * stepSize
		before := dirty.Items()

		visible := calcVisibleFiles(dirty, 0, nil, false, toTxNum)

		canBeVisible := func(f *FilesItem) bool {
			return f.decompressor != nil && !f.canDelete.Load() && f.endTxNum <= toTxNum
		}
		var eligible []*FilesItem
		for _, f := range before {
			if canBeVisible(f) {
				eligible = append(eligible, f)
			}
		}
		for i, v := range visible {
			if v.src == nil || !canBeVisible(v.src) || v.startTxNum != v.src.startTxNum || v.endTxNum != v.src.endTxNum || v.i != i { // 1
				t.Logf("visible %d-%d: not an eligible dirty file", v.startTxNum, v.endTxNum)
				return false
			}
			if _, ok := dirty.Get(v.src); !ok { // 1
				t.Logf("visible %d-%d: not in dirty files", v.startTxNum, v.endTxNum)
				return false
			}
			if i > 0 && visible[i-1].endTxNum > v.startTxNum { // 2
				t.Logf("visible %d-%d overlaps %d-%d", visible[i-1].startTxNum, visible[i-1].endTxNum, v.startTxNum, v.endTxNum)
				return false
			}
			for _, f := range eligible { // 3
				if v.src.isProperSubsetOf(f) {
					t.Logf("visible %d-%d is inside eligible %d-%d", v.startTxNum, v.endTxNum, f.startTxNum, f.endTxNum)
					return false
				}
			}
		}
		for _, f := range eligible { // 4
			for txNum := f.startTxNum; txNum < f.endTxNum; txNum += stepSize {
				found := false
				for _, v := range visible {
					if v.startTxNum <= txNum && txNum < v.endTxNum {
						found = true
						break
					}
				}
				if !found {
					t.Logf("txNum %d of eligible %d-%d is in no visible file", txNum, f.startTxNum, f.endTxNum)
					return false
				}
			}
		}
		after := dirty.Items() // 5
		if len(after) != len(before) {
			t.Logf("dirty files: %d before, %d after", len(before), len(after))
			return false
		}
		for i := range after {
			if after[i] != before[i] {
				t.Logf("dirty file %d changed", i)
				return false
			}
		}
		return true
	}
	if err := quick.Check(prop, &quick.Config{MaxCount: 5000}); err != nil {
		t.Fatal(err)
	}
}
