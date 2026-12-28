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
package partialcolumns

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"weak"

	goethkzg "github.com/crate-crypto/go-eth-kzg"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	peerdasutils "github.com/erigontech/erigon/cl/das/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/length"
)

var testRoot = common.Hash{1}

type cellKey struct {
	column uint64
	blob   int
}

// harness runs an assembler with a fake verifier, which rejects each cell that testCell did not make. Use it in a
// synctest bubble.
type harness struct {
	*assembler
	t *testing.T

	mu          sync.Mutex
	hold        chan struct{} // when set, each verifier call first receives from it
	batches     [][]das.PartialCell
	completed   [][]uint64
	rejected    []string
	progressed  []string
	completeErr error
}

func newHarness(t *testing.T) *harness {
	h := &harness{t: t}
	h.assembler = newAssembler(t.Context(), h.onComplete, func(source string, b *blockInfo, column uint64) {
		h.addBlock(testBlock(b.root, 10, 1, column)) // blocks if the lock is held
		h.mu.Lock()
		defer h.mu.Unlock()
		h.rejected = append(h.rejected, fmt.Sprintf("%s/%d", source, column))
		require.Equal(t, testRoot, b.root)
	}, func(b *blockInfo, column uint64, added int, sources []string) {
		h.snapshot(b.root, column) // blocks if the lock is held
		h.mu.Lock()
		defer h.mu.Unlock()
		h.progressed = append(h.progressed, fmt.Sprintf("%d: %d %v", column, added, sources))
	})
	h.verify = func(cells []das.PartialCell, _ *solid.ListSSZ[*cltypes.KZGCommitment]) error {
		h.mu.Lock()
		h.batches = append(h.batches, cells)
		hold := h.hold
		h.mu.Unlock()
		if hold != nil {
			<-hold
		}
		for _, c := range cells {
			if want := testCell(c.Column, c.Blob); *c.Cell != *want.Cell || *c.Proof != *want.Proof {
				return errors.New("invalid cell")
			}
		}
		return nil
	}
	return h
}

func (h *harness) onComplete(_ context.Context, columns []*cltypes.DataColumnSidecar) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	var indices []uint64
	for _, c := range columns {
		indices = append(indices, c.Index)
	}
	h.completed = append(h.completed, indices)
	return h.completeErr
}

func (h *harness) completedCalls() [][]uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.completed)
}

func (h *harness) rejectedSources() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.rejected)
}

func (h *harness) setCompleteErr(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.completeErr = err
}

func (h *harness) start(blobs int, columns ...uint64) {
	h.addBlock(testBlock(testRoot, 10, blobs, columns...))
}

func (h *harness) send(source string, cells ...das.PartialCell) {
	h.t.Helper()
	require.NoError(h.t, h.addCells(source, testRoot, cells))
}

// batchSizes also checks that no batch holds two copies of a cell.
func (h *harness) batchSizes() []int {
	h.t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	var sizes []int
	for _, batch := range h.batches {
		seen := make(map[cellKey]bool)
		for _, c := range batch {
			key := cellKey{column: c.Column, blob: c.Blob}
			require.False(h.t, seen[key], "two copies of a cell in one batch")
			seen[key] = true
		}
		sizes = append(sizes, len(batch))
	}
	return sizes
}

func (h *harness) requireIdle() {
	h.t.Helper()
	h.assembler.mu.Lock()
	defer h.assembler.mu.Unlock()
	require.False(h.t, h.completing)
	for _, b := range h.blocks {
		require.Zero(h.t, b.queuedCopies)
		require.Empty(h.t, b.completed)
		require.False(h.t, b.verifying)
		for _, s := range b.sources {
			require.Zero(h.t, s.copies)
		}
		for _, c := range b.columns {
			for _, queued := range c.queued {
				require.Empty(h.t, queued)
			}
		}
	}
}

// testBlock returns a block with empty commitments. Only the real verifier uses their values.
func testBlock(root common.Hash, slot uint64, blobs int, columns ...uint64) blockInfo {
	commitments := solid.NewStaticListSSZ[*cltypes.KZGCommitment](blobs, length.Bytes48)
	for range blobs {
		commitments.Append(&cltypes.KZGCommitment{})
	}
	return blockInfo{root: root, slot: slot, version: clparams.GloasVersion, commitments: commitments, needed: columns}
}

func testCell(column uint64, blob int) das.PartialCell {
	c := das.PartialCell{Column: column, Blob: blob, Cell: &cltypes.Cell{}, Proof: &cltypes.KZGProof{}}
	binary.BigEndian.PutUint64(c.Cell[:], column<<32|uint64(blob))
	return c
}

func badCell(column uint64, blob int) das.PartialCell {
	c := testCell(column, blob)
	c.Cell[100] = 1
	return c
}

func testCells(column uint64, blobs int) []das.PartialCell {
	cells := make([]das.PartialCell, blobs)
	for blob := range cells {
		cells[blob] = testCell(column, blob)
	}
	return cells
}

func testSidecar(column uint64, cells, proofs int) *cltypes.DataColumnSidecar {
	sidecar := cltypes.NewDataColumnSidecarWithVersion(clparams.GloasVersion)
	sidecar.Index = column
	for blob := range cells {
		sidecar.Column.Append(testCell(column, blob).Cell)
	}
	for blob := range proofs {
		sidecar.KzgProofs.Append(testCell(column, blob).Proof)
	}
	return sidecar
}

func TestAssemblerBatchesWhileVerifying(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.hold = make(chan struct{})
		h.start(2, 3, 5)

		h.send("a", testCell(3, 0))
		synctest.Wait()
		require.Equal(t, []int{1}, h.batchSizes(), "the first cell does not wait for others")

		h.send("a", testCell(3, 1))
		h.send("b", testCells(5, 2)...)
		h.send("c", testCells(5, 2)...)
		h.send("c", testCells(7, 2)...)
		close(h.hold)
		synctest.Wait()

		require.Equal(t, []int{1, 3}, h.batchSizes(), "copies and columns that are not needed are not verified")
		require.Len(t, h.completedCalls(), 1)
		require.ElementsMatch(t, []uint64{3, 5}, h.completedCalls()[0])
		require.Empty(t, h.rejectedSources())
		h.requireIdle()
	})
}

func TestAssemblerBuildsSidecar(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		var got *cltypes.DataColumnSidecar
		h.complete = func(_ context.Context, columns []*cltypes.DataColumnSidecar) error {
			got = columns[0]
			return nil
		}
		h.start(3, 4)
		h.send("a", testCell(4, 2), testCell(4, 0))
		synctest.Wait()
		h.start(3, 4)
		h.send("b", testCell(4, 1))
		synctest.Wait()

		require.Equal(t, clparams.GloasVersion, got.Version())
		require.Equal(t, uint64(4), got.Index)
		require.Equal(t, uint64(10), got.Slot)
		require.Equal(t, testRoot, got.BeaconBlockRoot)
		require.Equal(t, 3, got.Column.Len())
		require.Equal(t, 3, got.KzgProofs.Len())
		for blob := range 3 {
			require.Equal(t, testCell(4, blob).Cell, got.Column.Get(blob))
		}
	})
}

func TestAssemblerRejectsOnlyInvalidSource(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.hold = make(chan struct{})
		h.start(3, 1)
		h.send("first", testCell(1, 2))
		synctest.Wait()

		// The valid cell of the bad source is lost with the invalid one, so the copy of the good source must survive.
		h.send("bad", testCell(1, 0), badCell(1, 1))
		h.send("good", testCell(1, 0), testCell(1, 1))
		h.send("other", testCell(1, 0))
		close(h.hold)
		synctest.Wait()

		require.Equal(t, []string{"bad/1"}, h.rejectedSources())
		require.Equal(t, [][]uint64{{1}}, h.completedCalls())
		require.ErrorIs(t, h.addCells("bad", testRoot, testCells(1, 1)), errSourceRejected)
		h.requireIdle()
	})
}

func TestAssemblerRejectsOneSourceOfMixedBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.hold = make(chan struct{})
		h.start(2, 1, 2, 3)
		h.send("first", testCell(1, 0))
		synctest.Wait()

		h.send("good", testCells(2, 2)...)
		h.send("bad", badCell(3, 0))
		h.send("good", testCell(1, 1))
		h.send("bad", testCell(3, 1))
		close(h.hold)
		synctest.Wait()

		require.Equal(t, []int{1, 5, 3, 2}, h.batchSizes(), "each source is verified once after the mixed batch fails")
		require.Equal(t, []string{"bad/3"}, h.rejectedSources())
		require.Len(t, h.completedCalls(), 1)
		require.ElementsMatch(t, []uint64{1, 2}, h.completedCalls()[0])
		h.requireIdle()
	})
}

func TestAssemblerComparesVerifiedCells(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.start(2, 1)
		h.send("a", testCell(1, 0))
		synctest.Wait()

		h.send("copy", testCell(1, 0))
		badProof := testCell(1, 0)
		badProof.Proof[0] = 1
		require.ErrorIs(t, h.addCells("bad cell", testRoot, []das.PartialCell{testCell(1, 1), badCell(1, 0)}), errInvalidCell)
		require.ErrorIs(t, h.addCells("bad proof", testRoot, []das.PartialCell{badProof}), errInvalidCell)
		require.ErrorIs(t, h.addCells("bad cell", testRoot, testCells(1, 1)), errSourceRejected)
		synctest.Wait()

		require.Equal(t, []int{1}, h.batchSizes(), "no KZG call for a cell that is already verified")
		require.Equal(t, []string{"bad cell/1", "bad proof/1"}, h.rejectedSources())
		require.Empty(t, h.completedCalls())
		h.requireIdle()
	})
}

func TestAssemblerRejectsSourceOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.start(3, 1)
		h.send("a", testCell(1, 0))
		synctest.Wait()

		h.hold = make(chan struct{})
		h.send("bad", badCell(1, 1))
		synctest.Wait()
		require.ErrorIs(t, h.addCells("bad", testRoot, []das.PartialCell{badCell(1, 0)}), errInvalidCell)
		close(h.hold)
		synctest.Wait()

		require.Equal(t, []string{"bad/1"}, h.rejectedSources())
		h.requireIdle()
	})
}

func TestAssemblerComparesQueuedCellsWithVerifiedOnes(t *testing.T) {
	for name, verifyFirst := range map[string]func(h *harness){
		"verified cell": func(h *harness) { h.hold <- struct{}{} },
		"added column":  func(h *harness) { require.NoError(h.t, h.addColumn(testRoot, testSidecar(1, 2, 2))) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				h.hold = make(chan struct{})
				h.start(2, 1, 2)
				budget := h.blocks[testRoot].budget
				h.send("a", testCell(1, 0))
				synctest.Wait()

				h.send("copy", testCell(1, 0))
				h.send("bad", testCell(2, 1), badCell(1, 0))
				verifyFirst(h)
				synctest.Wait()

				require.Equal(t, []string{"bad/1"}, h.rejectedSources())
				require.Empty(t, h.queuedCells(), "the other cell of the bad source is dropped too")
				require.Equal(t, budget-(1+verifyCallCost)-1, h.blocks[testRoot].budget, "a rejected source costs budget")
				close(h.hold)
				synctest.Wait()
				require.Equal(t, []int{1}, h.batchSizes())
				h.requireIdle()
			})
		})
	}
}

func TestAssemblerStopsWhenBudgetIsUsedUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.start(1, 1, 2)
		var err error
		sources := 0
		for ; err == nil; sources++ {
			require.Less(t, sources, verifyBudgetBase, "the budget has no effect")
			err = h.addCells(fmt.Sprint(sources), testRoot, []das.PartialCell{badCell(1, 0)})
			time.Sleep(batchInterval)
			synctest.Wait()
		}
		require.ErrorIs(t, err, errBudgetUsed)
		require.Equal(t, sources-1, len(h.rejectedSources()))
		require.Equal(t, (verifyBudgetBase+2*verifyBudgetPerCell)/(verifyCallCost+2), len(h.rejectedSources()))
		h.requireIdle()

		h.addBlock(testBlock(common.Hash{2}, 11, 1, 1))
		require.NoError(t, h.addCells("0", common.Hash{2}, testCells(1, 1)))
		synctest.Wait()
		require.Equal(t, [][]uint64{{1}}, h.completedCalls(), "another block has its own budget and sources")
	})
}

func TestAssemblerBudgetLastsTwoSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		const blobs, columns = 4, 128
		needed := make([]uint64, columns)
		for i := range needed {
			needed[i] = uint64(i)
		}
		h.start(blobs, needed...)
		for _, column := range needed {
			for blob := range blobs {
				h.send(fmt.Sprint(column), testCell(column, blob))
				time.Sleep(24 * time.Second / (blobs * columns))
			}
		}
		wait(batchInterval)
		require.Len(t, slices.Concat(h.completedCalls()...), columns)
		h.requireIdle()
	})
}

func TestAssemblerReportsColumnOfInvalidCell(t *testing.T) {
	cases := map[uint64][]das.PartialCell{5: append(testCells(1, 3), badCell(5, 0))}
	uneven := testCells(10, 100)
	for column := range uint64(20) {
		uneven = append(uneven, testCell(11+column, 0))
	}
	uneven[100] = badCell(11, 0)
	cases[11] = uneven
	for bad := range uint64(5) {
		for column := range uint64(5) {
			cells := testCells(column, 3)
			if column == bad {
				cells[1] = badCell(bad, 1)
			}
			cases[bad] = append(cases[bad], cells...)
		}
	}
	for bad, cells := range cases {
		for _, mixed := range []bool{false, true} {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				h.start(100, columnRange(31)...)
				h.hold = make(chan struct{})
				if mixed {
					h.send("good", testCell(6, 0))
					synctest.Wait()
					h.send("good", testCell(6, 1))
				}
				h.send("bad", cells...)
				close(h.hold)
				synctest.Wait()
				require.Equal(t, []string{fmt.Sprintf("bad/%d", bad)}, h.rejectedSources())
				h.requireIdle()
			})
		}
	}
}

func TestAssemblerStoresCellsBeforeSearch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.start(1, 1, 2, 3, 4)
		verify, searched := h.verify, false
		h.verify = func(cells []das.PartialCell, commitments *solid.ListSSZ[*cltypes.KZGCommitment]) error {
			if len(cells) == 1 && cells[0].Column == 3 {
				searched = true
				h.mu.Lock()
				assert.Contains(t, h.progressed, "2: 1 [good]", "valid cells do not wait for the search")
				h.mu.Unlock()
			}
			return verify(cells, commitments)
		}
		h.hold = make(chan struct{})
		h.send("first", testCell(1, 0))
		synctest.Wait()
		h.send("good", testCell(2, 0))
		h.send("bad", testCell(3, 0), badCell(4, 0))
		close(h.hold)
		synctest.Wait()
		require.True(t, searched)
		require.Equal(t, []string{"bad/4"}, h.rejectedSources())
	})
}

func TestAssemblerReportsFirstColumnWithoutSearchBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.start(1, 1, 2)
		h.blocks[testRoot].searchBudget = verifyCallCost
		h.send("bad", testCell(1, 0), badCell(2, 0))
		synctest.Wait()
		require.Equal(t, []string{"bad/1"}, h.rejectedSources())
		require.Equal(t, []int{2}, h.batchSizes())
	})
}

func TestAssemblerRejectsConflictWithoutBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.start(2, 1)
		h.send("a", testCell(1, 0))
		synctest.Wait()
		h.setBudget(0)
		require.ErrorIs(t, h.addCells("b", testRoot, []das.PartialCell{testCell(1, 1)}), errBudgetUsed)
		require.ErrorIs(t, h.addCells("bad", testRoot, []das.PartialCell{badCell(1, 0)}), errInvalidCell)
		require.Equal(t, []string{"bad/1"}, h.rejectedSources())
	})
}

func (h *harness) setBudget(cells int) {
	h.assembler.mu.Lock()
	defer h.assembler.mu.Unlock()
	h.blocks[testRoot].budget = cells
}

func TestAssemblerNeverExceedsBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.hold = make(chan struct{})
		h.start(2, 1, 2, 3, 4)
		h.send("first", testCell(1, 0))
		synctest.Wait()
		h.send("bad", badCell(2, 0))
		h.send("a", testCells(3, 2)...)
		h.send("b", testCell(4, 0))
		h.setBudget(4 + verifyCallCost + 2*(1+verifyCallCost))
		close(h.hold)
		synctest.Wait()

		require.Equal(t, []int{1, 4, 1, 1}, h.batchSizes(), "the budget is one cell short for source a, but not for b")
		require.Equal(t, 1, h.blocks[testRoot].columns[4].missing)
		require.ErrorIs(t, h.addCells("c", testRoot, testCells(2, 1)), errBudgetUsed)
		h.requireIdle()
	})
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.start(5, 1)
		h.setBudget(3 + verifyCallCost)
		h.send("a", testCells(1, 5)...)
		synctest.Wait()

		require.Equal(t, []int{3}, h.batchSizes())
		h.requireIdle()
	})
}

func columnRange(n int) []uint64 {
	columns := make([]uint64, n)
	for i := range columns {
		columns[i] = uint64(i)
	}
	return columns
}

func TestAssemblerCompletesWithCellsOneByOne(t *testing.T) {
	for _, tc := range []struct {
		blobs int
		every time.Duration
	}{
		{blobs: 21, every: 4 * time.Millisecond},
		{blobs: 2, every: batchInterval + time.Millisecond},
	} {
		synctest.Test(t, func(t *testing.T) {
			h := newHarness(t)
			columns := columnRange(128)
			h.start(tc.blobs, columns...)
			for _, column := range columns {
				for blob := range tc.blobs {
					h.send("a", testCell(column, blob))
					time.Sleep(tc.every)
				}
			}
			time.Sleep(time.Second)
			synctest.Wait()
			require.Len(t, slices.Concat(h.completedCalls()...), len(columns))
			h.requireIdle()
		})
	}
}

func TestAssemblerLimitsCopies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.hold = make(chan struct{})
		const blobs = 64
		h.start(blobs, 1, 2)
		h.send("first", testCell(1, 0))
		synctest.Wait()

		limit := h.blocks[testRoot].budget
		for i := range keptCopies + limit/blobs {
			h.send(fmt.Sprint(i), testCells(1, blobs)...)
			h.send(fmt.Sprint(i), testCells(1, blobs)...)
		}
		require.Equal(t, limit/blobs*blobs, h.blocks[testRoot].queuedCopies, "a source queues each cell once")
		h.send("fair share", testCells(1, blobs)...)
		require.Equal(t, limit, h.blocks[testRoot].queuedCopies)
		require.Equal(t, blobs, h.blocks[testRoot].sources["fair share"].copies)
		require.ErrorIs(t, h.addCells("last", testRoot, testCells(1, blobs)), errQueueFull)
		require.Equal(t, limit, h.blocks[testRoot].queuedCopies)
		require.Equal(t, blobs/2, h.blocks[testRoot].sources["last"].copies)
		other := common.Hash{2}
		h.addBlock(testBlock(other, 11, blobs, 1))
		for i := range keptCopies + 1 {
			require.NoError(t, h.addCells(fmt.Sprint(i), other, testCells(1, blobs)), "each block has its own limit")
		}
		h.send("last", testCells(2, blobs)...)
		close(h.hold)
		synctest.Wait()

		h.requireIdle()
		require.ElementsMatch(t, []int{1, 2*blobs - 1, blobs}, h.batchSizes())
		require.ElementsMatch(t, []uint64{1, 2, 1}, slices.Concat(h.completedCalls()...))
		h.send("copy", testCells(1, blobs)...)
		h.requireIdle()
	})
}

// sendColumns sends each column as one message, with the cells that cell returns.
func (h *harness) sendColumns(source string, columns []uint64, blobs int, cell func(column uint64, blob int) das.PartialCell) (err error) {
	for _, column := range columns {
		cells := make([]das.PartialCell, blobs)
		for blob := range cells {
			cells[blob] = cell(column, blob)
		}
		err = errors.Join(err, h.addCells(source, testRoot, cells))
	}
	return err
}

func TestAssemblerCompletesBesideBadSources(t *testing.T) {
	const blobs = 21
	for _, tc := range []struct {
		badBefore, badAfter, goodColumns int
	}{
		{badBefore: 5, goodColumns: 128},
		{badBefore: 15, goodColumns: 32},
		{badAfter: 22, goodColumns: 128},
		{badBefore: 1, badAfter: 22, goodColumns: 128},
	} {
		synctest.Test(t, func(t *testing.T) {
			h := newHarness(t)
			h.hold = make(chan struct{})
			columns := columnRange(128)
			h.start(blobs, columns...)
			h.send("0", badCell(0, 0))
			synctest.Wait()
			limit := h.blocks[testRoot].budget
			for source := range tc.badBefore {
				_ = h.sendColumns(fmt.Sprint(source), columns, blobs, badCell)
			}
			require.NoError(t, h.sendColumns("good", columns[:tc.goodColumns], blobs, testCell))
			for source := range tc.badAfter {
				_ = h.sendColumns(fmt.Sprint(tc.badBefore+source), columns, blobs, badCell)
			}
			require.LessOrEqual(t, h.blocks[testRoot].queuedCopies, limit)
			close(h.hold)
			time.Sleep(time.Second)
			synctest.Wait()

			require.Len(t, h.rejectedSources(), tc.badBefore+tc.badAfter)
			require.ElementsMatch(t, columns[:tc.goodColumns], slices.Concat(h.completedCalls()...))
			h.requireIdle()
		})
	}
}

func TestAssemblerDropsCellsOfRejectedSource(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const blobs, badSources = 21, 6
		h := newHarness(t)
		h.verifySlots = make(chan struct{}, 1)
		columns := columnRange(128)
		h.start(blobs, columns...)
		h.send("first", testCell(0, 0))
		synctest.Wait()

		h.verifySlots <- struct{}{}
		for source := range badSources {
			_ = h.sendColumns(fmt.Sprint(source), columns[1:], blobs, badCell)
		}
		for source := range badSources {
			require.ErrorIs(t, h.addCells(fmt.Sprint(source), testRoot, []das.PartialCell{badCell(0, 0)}), errInvalidCell)
			for _, sources := range h.queuedCells() {
				require.NotContains(t, sources, fmt.Sprint(source))
			}
		}
		require.Empty(t, h.queuedCells())
		require.Zero(t, h.blocks[testRoot].queuedCopies)
		require.NoError(t, h.sendColumns("good", columns, blobs, testCell))
		<-h.verifySlots
		synctest.Wait()
		require.ElementsMatch(t, columns, slices.Concat(h.completedCalls()...))
		h.requireIdle()
	})
}

// queuedCells returns the sources of the queued copies of each cell.
func (h *harness) queuedCells() map[cellKey][]string {
	h.assembler.mu.Lock()
	defer h.assembler.mu.Unlock()
	cells := make(map[cellKey][]string)
	for column, c := range h.blocks[testRoot].columns {
		for blob, queued := range c.queued {
			for _, q := range queued {
				key := cellKey{column: column, blob: blob}
				cells[key] = append(cells[key], q.source.id)
			}
		}
	}
	return cells
}

func TestAssemblerDropsCellsAfterFailedCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.hold = make(chan struct{})
		h.start(1, 1, 2, 3)
		h.send("a", testCell(1, 0))
		synctest.Wait()
		h.send("a", testCell(2, 0))
		h.send("conflicting", testCell(2, 0), badCell(1, 0))
		h.hold <- struct{}{}
		synctest.Wait()
		require.Empty(t, h.queuedCells(), "the copy that came before the conflicting cell is dropped")

		h.send("invalid", badCell(3, 0))
		h.hold <- struct{}{}
		synctest.Wait()
		h.send("invalid", badCell(3, 0))
		h.blocks[testRoot].batches = batchIntervalAfter
		h.hold <- struct{}{}
		synctest.Wait()
		require.Equal(t, []string{"conflicting/1", "invalid/3"}, h.rejectedSources())
		require.Empty(t, h.queuedCells(), "it does not wait for the next batch")
		time.Sleep(batchInterval)
	})
}

func TestAssemblerMakesRoom(t *testing.T) {
	const blobs = 21
	start := map[string]int{"large/1": 21, "large/2": 21, "small/1": 10}
	for _, tc := range []struct {
		name   string
		budget int
		cells  []das.PartialCell
		want   map[string]int // copies that are not among the oldest
		err    error
	}{
		{name: "for each new copy", budget: 52, cells: testCells(1, 5), want: map[string]int{"large/1": 21, "large/2": 16, "small/1": 10, "new/1": 5}},
		{name: "for the first copy that is not kept", budget: 52, cells: testCells(4, 5), want: map[string]int{"large/1": 21, "large/2": 16, "small/1": 10, "new/4": 5}},
		{name: "only for the copies of the message", budget: 52, cells: slices.Concat(testCells(1, 5), testCells(5, blobs), testCells(9, 5)), want: map[string]int{"large/1": 21, "large/2": 16, "small/1": 10, "new/1": 5}},
		{name: "only what is missing", budget: 54, cells: testCells(1, 5), want: map[string]int{"large/1": 21, "large/2": 18, "small/1": 10, "new/1": 5}},
		{name: "at most half", budget: 52, cells: slices.Concat(testCells(1, blobs), testCells(2, blobs), testCells(3, blobs), testCells(5, blobs)), want: map[string]int{"large/1": 21, "small/1": 10, "new/1": 21}, err: errQueueFull},
		{name: "more copies than the budget has cells left", budget: 30, cells: testCells(1, 5), want: map[string]int{"large/1": 21, "large/2": 16, "small/1": 10, "new/1": 5}},
		{name: "not if there is enough", budget: 60, cells: slices.Concat(testCells(1, 1), testCells(1, 1)), want: map[string]int{"large/1": 21, "large/2": 21, "small/1": 10, "new/1": 1}},
		{name: "not for cells that are not needed", budget: 52, cells: testCells(9, blobs), want: start},
		{name: "not for the oldest copies", budget: 52, cells: slices.Concat(testCells(3, blobs), testCells(5, blobs)), want: start},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				h.hold = make(chan struct{})
				h.start(blobs, 1, 2, 3, 4, 5)
				h.send("oldest", testCell(3, 0))
				synctest.Wait()
				require.NoError(t, h.sendColumns("oldest", []uint64{1, 2, 3, 4}, blobs, testCell))
				require.NoError(t, h.sendColumns("second", []uint64{1, 2}, blobs, testCell))
				require.NoError(t, h.sendColumns("large", []uint64{1, 2, 4}, blobs, testCell))
				h.send("small", testCells(1, 10)...)
				h.setBudget(tc.budget)
				require.ErrorIs(t, h.addCells("new", testRoot, tc.cells), tc.err)

				queued := h.queuedCells()
				for blob := range blobs {
					for column, second := range map[uint64]string{1: "second", 2: "second", 4: "large"} {
						require.Equal(t, []string{"oldest", second}, queued[cellKey{column: column, blob: blob}][:keptCopies], "the oldest copies stay")
					}
				}
				for _, cell := range tc.cells {
					if cell.Column == 3 || cell.Column == 5 {
						require.Contains(t, queued[cellKey{column: cell.Column, blob: cell.Blob}], "new", "the oldest copies have room")
					}
				}
				copies := map[string]int{}
				for cell, sources := range queued {
					for _, source := range sources[min(keptCopies, len(sources)):] {
						copies[fmt.Sprintf("%s/%d", source, cell.column)]++
					}
				}
				require.Equal(t, tc.want, copies)
				close(h.hold)
			})
		})
	}
}

func TestAssemblerLimitsRejectedSources(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.start(2, 1)
		h.send("first", testCell(1, 0))
		synctest.Wait()
		const badSources = verifyBudgetBase + 2*verifyBudgetPerCell
		for source := range badSources {
			require.ErrorIs(t, h.addCells(fmt.Sprint(source), testRoot, []das.PartialCell{badCell(1, 0)}), errInvalidCell)
		}
		require.ErrorIs(t, h.addCells(fmt.Sprint(badSources-1), testRoot, []das.PartialCell{badCell(1, 0)}), errInvalidCell)
		require.Len(t, h.rejectedSources(), badSources+1, "sources are reported without budget as well, even twice")
		require.Less(t, len(h.blocks[testRoot].sources), badSources, "but not stored")
		require.ErrorIs(t, h.addCells("good", testRoot, testCells(1, 2)), errBudgetUsed)

		require.ErrorIs(t, h.addCells("first", testRoot, []das.PartialCell{badCell(1, 0)}), errInvalidCell)
		require.ErrorIs(t, h.addCells("first", testRoot, []das.PartialCell{badCell(1, 0)}), errSourceRejected)
		h.requireIdle()
	})
}

func TestAssemblerTakesCellsOfSeveralColumns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.start(2, 1, 2)
		h.send("a", slices.Concat(testCells(9, 2), testCells(1, 2), testCells(2, 2))...)
		synctest.Wait()
		require.Equal(t, []int{4}, h.batchSizes(), "column 9 is not needed")
		require.ElementsMatch(t, []uint64{1, 2}, slices.Concat(h.completedCalls()...))
		h.requireIdle()

		cells := []das.PartialCell{testCell(9, 0), testCell(1, 0), badCell(2, 1)}
		require.ErrorIs(t, h.addCells("b", testRoot, cells), errInvalidCell)
	})
}

func TestAssemblerRefusesUnknownBlob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.start(2, 1)
		require.ErrorIs(t, h.addCells("a", testRoot, testCells(1, 3)), errUnknownBlob)
		require.ErrorIs(t, h.addCells("a", testRoot, []das.PartialCell{{Column: 1, Blob: -1}}), errUnknownBlob)
		require.Empty(t, h.rejectedSources())
		h.requireIdle()
	})
}

func TestAssemblerLimitsParallelCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.verifySlots = make(chan struct{}, 2)
		h.hold = make(chan struct{})
		for i := range byte(3) {
			root := common.Hash{i + 1}
			h.addBlock(testBlock(root, 10, 1, 1))
			require.NoError(t, h.addCells("a", root, testCells(1, 1)))
		}
		synctest.Wait()
		require.Len(t, h.batchSizes(), 2)
		close(h.hold)
		synctest.Wait()
		require.Len(t, h.batchSizes(), 3)
	})
}

func TestAssemblerSharesSlotDuringSourceChecks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.verifySlots = make(chan struct{}, 1)
		h.hold = make(chan struct{})
		h.start(1, 1, 2, 3)
		h.send("first", testCell(1, 0))
		synctest.Wait()
		h.send("bad", badCell(2, 0))
		h.send("good", testCell(3, 0))
		finishCall := func() {
			h.hold <- struct{}{}
			synctest.Wait()
		}
		sendOther := func(column uint64) {
			root := common.Hash{byte(column)}
			h.addBlock(testBlock(root, 11, 1, column))
			require.NoError(t, h.addCells("a", root, testCells(column, 1)))
			synctest.Wait()
		}
		finishCall()
		sendOther(8)
		require.Len(t, h.batchSizes(), 2, "the other block waits for the call")
		finishCall()
		finishCall()
		sendOther(9)
		require.Len(t, h.batchSizes(), 4, "the other block waits for the call")
		close(h.hold)
		synctest.Wait()

		var columns [][]uint64
		for _, batch := range h.batches {
			var indices []uint64
			for _, c := range batch {
				indices = append(indices, c.Column)
			}
			columns = append(columns, indices)
		}
		require.Equal(t, [][]uint64{{1}, {2, 3}, {8}, {2}, {9}, {3}}, columns, "but not for the check of each source")
		require.Equal(t, []string{"bad/2"}, h.rejectedSources())
		h.requireIdle()
	})
}

func TestAssemblerDoesNotWaitForSlotWithoutBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.verifySlots = make(chan struct{}, 1)
		h.hold = make(chan struct{})
		h.start(1, 1, 2, 3)
		h.send("first", testCell(1, 0))
		synctest.Wait()
		h.send("good", testCell(2, 0))
		h.send("bad", badCell(3, 0))
		h.setBudget(2 + verifyCallCost + 1 + verifyCallCost)
		h.hold <- struct{}{}
		synctest.Wait()
		h.hold <- struct{}{}
		synctest.Wait()
		other := common.Hash{2}
		h.addBlock(testBlock(other, 11, 1, 1))
		require.NoError(t, h.addCells("a", other, testCells(1, 1)))
		synctest.Wait()
		h.hold <- struct{}{}
		synctest.Wait()

		require.Equal(t, []int{1, 2, 1, 1}, h.batchSizes(), "the other block uses the slot")
		require.Equal(t, [][]uint64{{1}, {2}}, h.completedCalls())
		require.Empty(t, h.rejectedSources(), "the source without budget was not checked")
		require.Empty(t, h.queuedCells())
		require.False(t, h.blocks[testRoot].verifying, "nothing waits for the slot")
		close(h.hold)
	})
}

func TestAssemblerSplitsLargeBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.hold = make(chan struct{})
		const blobs = 50
		columns := columnRange(20)
		h.start(blobs, columns...)
		h.send("first", testCell(0, 0))
		synctest.Wait()
		for _, column := range columns {
			h.send("a", testCells(column, blobs)...)
		}
		close(h.hold)
		synctest.Wait()

		require.Equal(t, []int{1, maxBatchCells, len(columns)*blobs - 1 - maxBatchCells}, h.batchSizes())
		require.Len(t, slices.Concat(h.completedCalls()...), len(columns))
	})
}

func TestAssemblerEvictsOldestBlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.hold = make(chan struct{})
		h.start(1, 1, 2)
		h.send("a", testCell(1, 0))
		synctest.Wait()
		h.send("a", testCell(2, 0))

		add := func(root byte, slot uint64) {
			h.addBlock(testBlock(common.Hash{root}, slot, 1, 1))
		}
		for i := range byte(maxBlocks) {
			add(i+2, uint64(i)+11)
		}
		add(100, 5)
		require.Len(t, h.blocks, maxBlocks)
		require.ErrorIs(t, h.addCells("a", testRoot, testCells(1, 1)), errUnknownBlock)
		require.ErrorIs(t, h.addCells("a", common.Hash{100}, testCells(1, 1)), errUnknownBlock, "older than every block")
		h.requireIdle()

		close(h.hold)
		synctest.Wait()
		require.Equal(t, []int{1}, h.batchSizes(), "the queued cells of the dropped block are not verified")
		require.Empty(t, h.completedCalls())
	})
}

func TestAssemblerReleasesDroppedBlocks(t *testing.T) {
	for name, wait := range map[string]func(h *harness){
		"waiting for a slot":      func(h *harness) { h.verifySlots <- struct{}{} },
		"waiting between batches": func(h *harness) { h.blocks[testRoot].batches = batchIntervalAfter },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				h.verifySlots = make(chan struct{}, 1)
				h.start(1, 1)
				wait(h)
				h.send("a", testCell(1, 0))
				synctest.Wait()
				dropped := weak.Make(h.blocks[testRoot])
				for i := range byte(maxBlocks) {
					h.addBlock(testBlock(common.Hash{i + 2}, 11, 1, 1))
				}
				synctest.Wait()
				runtime.GC()
				require.Nil(t, dropped.Value())
				require.Empty(t, h.batchSizes())
			})
		})
	}
}

func TestAssemblerAddColumn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.hold = make(chan struct{})
		h.start(2, 1, 2)
		h.send("a", testCells(1, 2)...)
		synctest.Wait()

		full := testSidecar(1, 2, 2)
		h.send("copy", testCells(1, 2)...)
		h.send("bad", badCell(1, 1))
		require.NoError(t, h.addColumn(testRoot, full))
		require.ErrorIs(t, h.addColumn(common.Hash{9}, full), errUnknownBlock)
		close(h.hold)
		synctest.Wait()

		require.Equal(t, []int{2}, h.batchSizes())
		require.Empty(t, h.completedCalls(), "the column was stored in another way")
		require.Zero(t, h.blocks[testRoot].columns[1].missing)
		require.Equal(t, []string{"bad/1"}, h.rejectedSources())
		h.requireIdle()
	})
}

func TestAssemblerReportsProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.start(3, 1, 2)
		h.send("a", testCell(1, 0), testCell(2, 0))
		synctest.Wait()
		require.Equal(t, []string{"1: 1 [a]", "2: 1 [a]"}, h.progressed)

		h.hold = make(chan struct{})
		h.progressed = nil
		h.send("a", testCell(1, 1))
		synctest.Wait()
		h.send("b", testCell(1, 1), testCell(1, 2))
		h.send("bad", badCell(2, 1))
		close(h.hold)
		synctest.Wait()
		require.Equal(t, []string{"1: 1 []", "1: 1 [b]"}, h.progressed, "a source is only reported once for a column")

		h.progressed = nil
		require.NoError(t, h.addColumn(testRoot, testSidecar(2, 3, 3)))
		require.NoError(t, h.addColumn(testRoot, testSidecar(2, 3, 3)))
		require.NoError(t, h.addColumn(testRoot, testSidecar(3, 3, 3)))
		require.Equal(t, []string{"2: 0 []"}, h.progressed, "only the first call added cells")
	})
}

func TestAssemblerSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.start(2, 1)
		for _, unknown := range []struct {
			root   common.Hash
			column uint64
		}{{testRoot, 2}, {common.Hash{9}, 1}} {
			_, ok := h.snapshot(unknown.root, unknown.column)
			require.False(t, ok)
		}
		h.send("a", testCell(1, 1))
		synctest.Wait()
		before, ok := h.snapshot(testRoot, 1)
		require.True(t, ok)
		h.send("a", testCell(1, 0))
		synctest.Wait()

		cell := testCell(1, 1)
		require.Equal(t, &columnSnapshot{
			slot: 10, version: clparams.GloasVersion,
			cells: []*cltypes.Cell{nil, cell.Cell}, proofs: []*cltypes.KZGProof{nil, cell.Proof}, missing: 1,
		}, before, "a snapshot does not change later")
		after, _ := h.snapshot(testRoot, 1)
		require.Zero(t, after.missing)
	})
}

func TestAssemblerIgnoresShortColumn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.start(2, 1)
		for _, short := range [][2]int{{1, 2}, {2, 1}} {
			require.NoError(t, h.addColumn(testRoot, testSidecar(1, short[0], short[1])))
		}
		h.send("a", testCells(1, 2)...)
		synctest.Wait()
		require.Equal(t, [][]uint64{{1}}, h.completedCalls())
	})
}

func TestAssemblerDropsBlockDuringSourceChecks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.hold = make(chan struct{})
		h.start(1, 1, 2, 3)
		h.send("first", testCell(1, 0))
		synctest.Wait()
		h.send("bad", badCell(2, 0))
		h.send("good", testCell(3, 0))
		h.hold <- struct{}{}
		synctest.Wait()
		for i := range byte(maxBlocks) {
			h.addBlock(testBlock(common.Hash{i + 2}, uint64(i)+11, 1, 1))
		}
		close(h.hold)
		synctest.Wait()
		require.Equal(t, []int{1, 2}, h.batchSizes())
	})
}

func TestAssemblerRetriesHandOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.start(1, 1, 2, 3)
		h.setCompleteErr(errors.New("disk full"))
		h.send("a", testCell(1, 0))
		synctest.Wait()
		h.setCompleteErr(nil)
		h.send("a", testCell(2, 0))
		synctest.Wait()
		require.Equal(t, []int{1, 1}, h.batchSizes(), "a retry does not delay the verification")
		require.Equal(t, [][]uint64{{1}}, h.completedCalls())
		time.Sleep(completeRetryDelay)
		synctest.Wait()
		require.Equal(t, [][]uint64{{1}, {1}, {2}}, h.completedCalls())

		h.setCompleteErr(errors.New("disk full"))
		h.send("a", testCell(3, 0))
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Len(t, h.completedCalls(), 3+maxCompleteAttempts)
		h.requireIdle()
	})
}

func TestAssemblerSlowStorageKeepsOneDroppedBlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		storage := make(chan struct{})
		var stored []uint64
		h.complete = func(_ context.Context, columns []*cltypes.DataColumnSidecar) error {
			<-storage
			for _, c := range columns {
				stored = append(stored, c.Slot)
			}
			return nil
		}
		h.addBlock(testBlock(common.Hash{1}, 0, 1, 1, 2))
		dropped := h.blocks[common.Hash{1}]
		require.NoError(t, h.addCells("a", dropped.root, testCells(1, 1)))
		synctest.Wait()
		dropped.batches = batchIntervalAfter
		require.NoError(t, h.addCells("a", dropped.root, testCells(2, 1)))
		for i := uint64(1); i < 3*maxBlocks; i++ {
			root := common.Hash{byte(i) + 1}
			h.addBlock(testBlock(root, i, 1, 1))
			require.NoError(t, h.addCells("a", root, testCells(1, 1)))
			synctest.Wait()
		}
		require.Empty(t, dropped.columns[2].queued[0], "storage still holds the block, but not its queued cells")
		close(storage)
		synctest.Wait()
		require.ElementsMatch(t, []uint64{0, 8, 9, 10, 11}, stored)
		h.requireIdle()
	})
}

func TestAssemblerStopsOnShutdown(t *testing.T) {
	for name, start := range map[string]func(h *harness){
		"waiting for a slot": func(h *harness) {
			for range cap(h.verifySlots) {
				h.verifySlots <- struct{}{}
			}
		},
		"waiting for the next batch": func(h *harness) { h.blocks[testRoot].batches = batchIntervalAfter },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				ctx, cancel := context.WithCancel(t.Context())
				h.ctx = ctx
				h.start(1, 1)
				start(h)
				h.send("a", testCell(1, 0))
				synctest.Wait()
				cancel()
				time.Sleep(time.Minute)
				require.Empty(t, h.batchSizes())
				require.ErrorIs(t, h.addCells("b", testRoot, testCells(1, 1)), context.Canceled)
			})
		})
	}
	t.Run("waiting for a retry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newHarness(t)
			ctx, cancel := context.WithCancel(t.Context())
			h.ctx = ctx
			h.setCompleteErr(errors.New("disk full"))
			h.start(1, 1)
			h.send("a", testCell(1, 0))
			synctest.Wait()
			cancel()
			time.Sleep(time.Minute)
			require.Len(t, h.completedCalls(), 1)
		})
	})
	t.Run("during a batch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newHarness(t)
			ctx, cancel := context.WithCancel(t.Context())
			h.ctx = ctx
			h.hold = make(chan struct{})
			h.start(1, 1, 2)
			h.send("a", testCell(1, 0))
			synctest.Wait()
			h.send("a", testCell(2, 0))
			cancel()
			close(h.hold)
			synctest.Wait()
			require.Equal(t, []int{1}, h.batchSizes())
		})
	})
	t.Run("before a batch is taken", func(t *testing.T) {
		h := newHarness(t)
		ctx, cancel := context.WithCancel(t.Context())
		h.ctx = ctx
		h.start(1, 1)
		h.blocks[testRoot].verifying = true // the test takes the batch itself
		h.send("a", testCell(1, 0))
		cancel()
		require.Empty(t, h.nextBatch(h.blocks[testRoot]))
		h.requireIdle()
	})
	t.Run("checking the sources of a failed batch", func(t *testing.T) {
		for range 20 { // a free slot and the cancelled context are ready at the same time
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				ctx, cancel := context.WithCancel(t.Context())
				h.ctx = ctx
				h.hold = make(chan struct{})
				h.start(1, 1, 2, 3)
				h.send("first", testCell(1, 0))
				synctest.Wait()
				h.send("bad", badCell(2, 0))
				h.send("good", testCell(3, 0))
				h.hold <- struct{}{}
				synctest.Wait()
				cancel()
				close(h.hold)
				synctest.Wait()
				require.Equal(t, []int{1, 2}, h.batchSizes())
				require.Empty(t, h.verifySlots)
			})
		}
	})
}

func TestMaxVerifyCalls(t *testing.T) {
	for cores, want := range map[int]int{1: 1, 4: 1, 5: 2, 8: 2, 64: 2} {
		require.Equal(t, want, maxVerifyCalls(cores), "cores=%d", cores)
	}
}

func TestAssemblerConcurrentSources(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.start(6, 1, 2, 3, 4)
		var wg sync.WaitGroup
		for source := range 8 {
			wg.Go(func() {
				name := fmt.Sprint(source)
				for i := range 4 {
					column := uint64((source+i)%4 + 1)
					cells := testCells(column, 6)
					if source == 0 {
						cells[5] = badCell(column, 5)
					}
					if err := h.addCells(name, testRoot, cells); source != 0 {
						require.NoError(t, err)
					}
				}
			})
		}
		wg.Wait()
		synctest.Wait()

		require.ElementsMatch(t, []uint64{1, 2, 3, 4}, slices.Concat(h.completedCalls()...))
		require.Len(t, h.rejectedSources(), 1)
		h.requireIdle()
	})
}

func realCells(tb testing.TB, blobs, columns int) ([]das.PartialCell, *solid.ListSSZ[*cltypes.KZGCommitment]) {
	tb.Helper()
	var cells []das.PartialCell
	commitments := solid.NewStaticListSSZ[*cltypes.KZGCommitment](blobs, length.Bytes48)
	for blobIndex := range blobs {
		var blob goethkzg.Blob
		for i := range goethkzg.ScalarsPerBlob {
			binary.BigEndian.PutUint64(blob[i*32+24:], uint64((i+1)*(blobIndex+1)))
		}
		commitment, err := kzg.Ctx().BlobToKZGCommitment(&blob, 0)
		require.NoError(tb, err)
		commitments.Append((*cltypes.KZGCommitment)(&commitment))
		blobCells, proofs, err := peerdasutils.ComputeCellsAndKZGProofs(blob[:])
		require.NoError(tb, err)
		for column := range columns {
			cells = append(cells, das.PartialCell{
				Column: uint64(column),
				Blob:   blobIndex,
				Cell:   &blobCells[column],
				Proof:  &proofs[column],
			})
		}
	}
	return cells, commitments
}

func TestAssemblerWithRealProofs(t *testing.T) {
	const blobs, columns = 3, 4
	completed := make(chan *cltypes.DataColumnSidecar, columns)
	rejected := make(chan string, 1)
	a := newAssembler(t.Context(), func(_ context.Context, sidecars []*cltypes.DataColumnSidecar) error {
		for _, sidecar := range sidecars {
			completed <- sidecar
		}
		return nil
	}, func(source string, _ *blockInfo, _ uint64) { rejected <- source }, ignoreProgress)
	cells, commitments := realCells(t, blobs, columns)
	a.addBlock(blockInfo{root: testRoot, slot: 10, version: clparams.GloasVersion, commitments: commitments, needed: columnRange(columns)})
	a.addBlock(testBlock(common.Hash{2}, 10, blobs, columnRange(columns)...))
	require.NoError(t, a.addCells("another block", common.Hash{2}, cells))
	require.Equal(t, "another block", receive(t, rejected), "the cells do not match the commitments of this block")

	bad := cells[0]
	bad.Cell = cells[1].Cell
	require.NoError(t, a.addCells("bad", testRoot, []das.PartialCell{bad}))
	require.Equal(t, "bad", receive(t, rejected))
	for i, cell := range cells {
		require.NoError(t, a.addCells(fmt.Sprint(i%2), testRoot, []das.PartialCell{cell}))
	}
	var indices []uint64
	for range columns {
		sidecar := receive(t, completed)
		indices = append(indices, sidecar.Index)
		require.True(t, das.VerifyDataColumnSidecarKZGProofsWithCommitments(sidecar, commitments))
	}
	require.ElementsMatch(t, []uint64{0, 1, 2, 3}, indices)
}

func ignoreProgress(*blockInfo, uint64, int, []string) {}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(30 * time.Second):
		require.FailNow(t, "nothing received")
		panic("unreachable")
	}
}
