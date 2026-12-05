package state

import (
	"fmt"
	"testing"
	"testing/quick"

	"github.com/erigontech/erigon/db/seg"
)

// checkVisibleFiles builds dirty files from layout, runs calcVisibleFiles and checks what readers may see:
//  1. every visible file is a dirty file that is open, not marked for deletion and ends at or before toTxNum;
//  2. visible files are sorted and do not overlap;
//  3. no visible file lies inside a bigger file that could be visible (merged files replace their parts);
//  4. every txNum held by a file that could be visible is held by a visible file (nothing readable is lost);
//  5. dirty files are not changed.
//
// Each uint16 of layout is one dirty file: bits 0-1 merge level (1, 2, 4 or 8 steps), bits 2-6 position,
// bit 7 marked for deletion, bit 8 not opened.
func checkVisibleFiles(layout []uint16, toStep uint8) error {
	const stepSize = 16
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
			return fmt.Errorf("visible %d-%d: not an eligible dirty file", v.startTxNum, v.endTxNum)
		}
		if got, ok := dirty.Get(v.src); !ok || got != v.src { // 1
			return fmt.Errorf("visible %d-%d: not in dirty files", v.startTxNum, v.endTxNum)
		}
		if i > 0 && visible[i-1].endTxNum > v.startTxNum { // 2
			return fmt.Errorf("visible %d-%d overlaps %d-%d", visible[i-1].startTxNum, visible[i-1].endTxNum, v.startTxNum, v.endTxNum)
		}
		for _, f := range eligible { // 3
			if v.src.isProperSubsetOf(f) {
				return fmt.Errorf("visible %d-%d is inside eligible %d-%d", v.startTxNum, v.endTxNum, f.startTxNum, f.endTxNum)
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
				return fmt.Errorf("txNum %d of eligible %d-%d is in no visible file", txNum, f.startTxNum, f.endTxNum)
			}
		}
	}
	after := dirty.Items() // 5
	if len(after) != len(before) {
		return fmt.Errorf("dirty files: %d before, %d after", len(before), len(after))
	}
	for i := range after {
		if after[i] != before[i] {
			return fmt.Errorf("dirty file %d changed", i)
		}
	}
	return nil
}

func TestCalcVisibleFiles_Properties(t *testing.T) {
	t.Parallel()
	prop := func(layout []uint16, toStep uint8) bool {
		if err := checkVisibleFiles(layout, toStep); err != nil {
			t.Log(err)
			return false
		}
		return true
	}
	if err := quick.Check(prop, &quick.Config{MaxCount: 5000}); err != nil {
		t.Fatal(err)
	}
}

// FuzzCalcVisibleFiles: the same check, the layout read as little-endian uint16 pairs.
func FuzzCalcVisibleFiles(f *testing.F) {
	f.Add([]byte{}, uint8(0))
	f.Add([]byte{0x00, 0x00, 0x04, 0x00, 0x01, 0x00}, uint8(255)) // steps 0-1, 1-2, merged 0-2
	f.Fuzz(func(t *testing.T, data []byte, toStep uint8) {
		layout := make([]uint16, len(data)/2)
		for i := range layout {
			layout[i] = uint16(data[2*i]) | uint16(data[2*i+1])<<8
		}
		if err := checkVisibleFiles(layout, toStep); err != nil {
			t.Fatal(err)
		}
	})
}
