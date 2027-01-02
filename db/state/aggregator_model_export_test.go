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
	"context"
	"fmt"
	"slices"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/statecfg"
)

// PruneForTest runs one prune pass with limit, as one small batch of PruneSmallBatches does. The table-scanning prune
// of an inverted index ignores limit.
func PruneForTest(ctx context.Context, tx kv.RwTx, limit uint64) (prunedNothing bool, err error) {
	stat, err := AggTx(tx).prune(ctx, tx, limit, false, nil)
	return stat == nil || stat.PrunedNothing(), err
}

// WaitBackgroundForTest waits for the background build and merge without WaitForBuildAndMerge's 50 ms polling.
func (a *Aggregator) WaitBackgroundForTest() { a.background.Wait() }

// visibleLists calls fn for every visible list of a generation with the dirty files and filters it was built from.
func (a *Aggregator) visibleLists(v *aggregatorVisible, fn func(name string, files visibleFiles, dirty *DirtyFiles, l statecfg.Accessors, checker func(startTxNum, endTxNum uint64) bool) error) error {
	for id, d := range a.d {
		if d == nil {
			continue
		}
		h, hii := d.History, d.History.InvertedIndex
		if err := fn(d.FilenameBase+".kv", v.d[id].files, d.dirtyFiles, d.Accessors, d.dependentsPresent()); err != nil {
			return err
		}
		if err := fn(d.FilenameBase+".v", v.dh[id], h.dirtyFiles, h.Accessors, nil); err != nil {
			return err
		}
		if err := fn(d.FilenameBase+".ef", v.dhii[id].files, hii.dirtyFiles, hii.Accessors, hii.dependentsPresent()); err != nil {
			return err
		}
	}
	for id, ii := range a.standaloneIIs() {
		if ii == nil {
			continue
		}
		if err := fn(ii.FilenameBase+".ef", v.iis[id].files, ii.dirtyFiles, ii.Accessors, ii.dependentsPresent()); err != nil {
			return err
		}
	}
	return nil
}

// CheckVisibleFilesForTest checks the published visible files (CalcVisible in spec/visiblefiles):
// each list holds only dirty files that pass its filters, none of them inside another such file,
// strictly sorted and not overlapping.
func CheckVisibleFilesForTest(a *Aggregator) error {
	a.dirtyFilesLock.Lock() // writers change dirty files and publish under it
	defer a.dirtyFilesLock.Unlock()
	v := a.visible.Load()
	return a.visibleLists(v, func(name string, files visibleFiles, dirty *DirtyFiles, l statecfg.Accessors, checker func(startTxNum, endTxNum uint64) bool) error {
		var passed []*FilesItem
		dirty.Scan(func(f *FilesItem) bool {
			if f.endTxNum <= v.visibleEnd && checkForVisibility(f, l, false) && (checker == nil || checker(f.startTxNum, f.endTxNum)) {
				passed = append(passed, f)
			}
			return true
		})
		for i, f := range files {
			if !slices.Contains(passed, f.src) {
				return fmt.Errorf("%s: visible %d-%d is not a dirty file that passes the filters", name, f.startTxNum, f.endTxNum)
			}
			for _, p := range passed {
				if f.src.isProperSubsetOf(p) {
					return fmt.Errorf("%s: visible %d-%d is inside %d-%d", name, f.startTxNum, f.endTxNum, p.startTxNum, p.endTxNum)
				}
			}
			if i == 0 {
				continue
			}
			if prev := files[i-1]; !(prev.startTxNum < f.startTxNum && prev.endTxNum <= f.startTxNum && prev.endTxNum < f.endTxNum) {
				return fmt.Errorf("%s: visible %d-%d then %d-%d", name, prev.startTxNum, prev.endTxNum, f.startTxNum, f.endTxNum)
			}
		}
		return nil
	})
}

// CheckReaderFilesOpenForTest checks that no visible file of tx's generation is closed.
func CheckReaderFilesOpenForTest(tx kv.Tx) error {
	at := AggTx(tx)
	return at.a.visibleLists(at.visible, func(name string, files visibleFiles, _ *DirtyFiles, _ statecfg.Accessors, _ func(uint64, uint64) bool) error {
		for _, f := range files {
			if f.src.decompressor == nil {
				return fmt.Errorf("%s: %d-%d closed under a live reader", name, f.startTxNum, f.endTxNum)
			}
		}
		return nil
	})
}
