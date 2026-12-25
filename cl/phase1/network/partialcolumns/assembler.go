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

// Package partialcolumns builds full data columns from the cells of partial gossip messages.
package partialcolumns

import (
	"context"
	"errors"
	"maps"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/das"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
)

const (
	// maxBlocks is how many blocks can have columns under assembly.
	maxBlocks = 4
	// maxBatchCells caps one KZG call: 32 columns of 21 blobs.
	maxBatchCells = 672
	// verifyCallCost is the weight of the fixed cost of one KZG call, in cells.
	verifyCallCost = 12
	// verifyBudgetBase and verifyBudgetPerCell give the KZG work allowed for one block, in cells. Verifying every cell
	// once in full batches costs about 1 per cell. The rest is for small batches and invalid cells. With the interval
	// below, valid cells that arrive one by one do not use it up within a slot.
	verifyBudgetBase    = 3000
	verifyBudgetPerCell = 4
	// After batchIntervalAfter batches, the batches of a block start at least batchInterval apart.
	batchIntervalAfter = 50
	batchInterval      = 50 * time.Millisecond
	// maxCompleteAttempts and completeRetryDelay apply to handing over complete columns.
	maxCompleteAttempts = 3
	completeRetryDelay  = 200 * time.Millisecond
)

var (
	errUnknownBlock   = errors.New("block has no columns under assembly")
	errUnknownBlob    = errors.New("block has no blob with the index of the cell")
	errInvalidCell    = errors.New("cell differs from the verified one")
	errSourceRejected = errors.New("source sent invalid cells for this block")
	errBudgetUsed     = errors.New("verification budget of the block is used up")
	errQueueFull      = errors.New("too many copies of cells wait for verification")
)

// blockInfo describes a block whose columns are assembled. The block is from Gloas or later: a Fulu column also needs
// its block header.
type blockInfo struct {
	root        common.Hash
	slot        uint64
	version     clparams.StateVersion
	commitments *solid.ListSSZ[*cltypes.KZGCommitment] // one for each blob
	columns     []uint64
}

// assembler collects the cells of the columns that the node needs, verifies them and hands over each complete column.
// Cells of one block are verified together, across columns and sources, because each KZG call has a high fixed cost.
type assembler struct {
	ctx context.Context
	// complete takes complete columns of one block. It must skip columns that are already stored: after an error it is
	// called again with the same columns.
	complete func(ctx context.Context, columns []*cltypes.DataColumnSidecar) error
	// reject reports a source that sent an invalid cell of the block, once for each block. If the source sent cells of
	// several columns, the invalid one can be in another column than the given one. addCells can call it before it
	// returns.
	reject func(source string, root common.Hash, column uint64)

	verify      func(cells []das.PartialCell, kzgCommitments *solid.ListSSZ[*cltypes.KZGCommitment]) error
	verifySlots chan struct{}

	mu         sync.Mutex
	blocks     map[common.Hash]*block
	completing bool // a goroutine runs handOverCompleted
}

type block struct {
	blockInfo
	ctx  context.Context // done when the block is dropped
	drop context.CancelFunc
	// These fields are guarded by assembler.mu.
	columns      map[uint64]*column
	queue        []*message
	queuedCopies int // queued cells without the first copy of each
	sources      map[string]*source
	completed    []*cltypes.DataColumnSidecar // not handed over yet
	verifying    bool                         // a goroutine runs verifyQueue
	budget       int

	batches int // only used by verifyQueue
}

type column struct {
	cells   []*cltypes.Cell // nil if not verified yet
	proofs  []*cltypes.KZGProof
	copies  []int // queued copies of each cell
	missing int
}

type source struct {
	rejected bool
	queued   map[cellKey]struct{}
}

type cellKey struct {
	column uint64
	blob   int
}

// message holds cells that one source sent.
type message struct {
	source string
	cells  []das.PartialCell
}

type rejection struct {
	source string
	column uint64
}

func newAssembler(ctx context.Context, complete func(context.Context, []*cltypes.DataColumnSidecar) error, reject func(string, common.Hash, uint64)) *assembler {
	return &assembler{
		ctx:         ctx,
		complete:    complete,
		reject:      reject,
		verify:      das.VerifyPartialCells,
		verifySlots: make(chan struct{}, maxVerifyCalls(runtime.GOMAXPROCS(0))),
		blocks:      make(map[common.Hash]*block),
	}
}

// maxVerifyCalls limits the parallel KZG calls. Each call uses several cores itself.
func maxVerifyCalls(cores int) int {
	if cores <= 4 {
		return 1
	}
	return 2
}

// addBlock starts the assembly of the block's columns. If there are too many blocks, it drops the oldest one, which can
// be the new block itself.
func (a *assembler) addBlock(info blockInfo) {
	blobs := info.commitments.Len()
	if blobs == 0 || len(info.columns) == 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, ok := a.blocks[info.root]; ok {
		return
	}
	if len(a.blocks) >= maxBlocks {
		var oldest *block
		for _, b := range a.blocks {
			if oldest == nil || b.slot < oldest.slot {
				oldest = b
			}
		}
		if info.slot < oldest.slot {
			return
		}
		oldest.drop()
		oldest.clearQueue()
		delete(a.blocks, oldest.root)
	}
	ctx, drop := context.WithCancel(a.ctx)
	b := &block{
		blockInfo: info,
		ctx:       ctx,
		drop:      drop,
		columns:   make(map[uint64]*column, len(info.columns)),
		sources:   make(map[string]*source),
		budget:    verifyBudgetBase + verifyBudgetPerCell*len(info.columns)*blobs,
	}
	for _, index := range info.columns {
		b.columns[index] = &column{
			cells:   make([]*cltypes.Cell, blobs),
			proofs:  make([]*cltypes.KZGProof, blobs),
			copies:  make([]int, blobs),
			missing: blobs,
		}
	}
	a.blocks[info.root] = b
}

// addCells queues cells for verification and takes ownership of the slice. The cells must have passed every other gossip
// rule. Cells of columns that are not needed are ignored. The caller has to get cells that are still missing later from
// another source: after an error, some or all of them were dropped, and queued cells can turn out to be invalid or make
// room for those of other sources.
func (a *assembler) addCells(from string, root common.Hash, cells []das.PartialCell) error {
	if len(cells) == 0 {
		return nil
	}
	index := cells[0].Column
	err := a.queueCells(from, root, cells)
	if errors.Is(err, errInvalidCell) {
		a.reject(from, root, index)
	}
	return err
}

func (a *assembler) queueCells(from string, root common.Hash, cells []das.PartialCell) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.ctx.Err(); err != nil {
		return err
	}
	b, ok := a.blocks[root]
	if !ok {
		return errUnknownBlock
	}
	if slices.ContainsFunc(cells, func(cell das.PartialCell) bool { return cell.Blob < 0 || cell.Blob >= b.commitments.Len() }) {
		return errUnknownBlob
	}
	s := b.sources[from]
	if s == nil {
		s = &source{queued: make(map[cellKey]struct{})}
	}
	if s.rejected {
		return errSourceRejected
	}
	if b.batchLimit() <= 0 {
		return errBudgetUsed
	}
	if slices.ContainsFunc(cells, b.conflicts) {
		b.budget-- // so that new sources cannot send conflicting cells without an end
		s.rejected = true
		b.sources[from] = s
		b.dropRejected()
		return errInvalidCell
	}

	copies := 0
	cells = slices.DeleteFunc(cells, func(cell das.PartialCell) bool {
		c := b.columns[cell.Column]
		key := cellKey{column: cell.Column, blob: cell.Blob}
		if _, ok := s.queued[key]; ok || c == nil || c.cells[cell.Blob] != nil {
			return true
		}
		s.queued[key] = struct{}{}
		if c.copies[cell.Blob] > 0 {
			copies++
		}
		return false
	})
	// A copy from another source is queued as well: the first copy can be lost with an invalid cell of its source, and
	// a peer does not send a cell again. To bound the memory, a copy is only taken while there are fewer copies than
	// the budget has cells left. The first copy of a cell always has room.
	b.makeRoom(s, copies)
	full := false
	cells = slices.DeleteFunc(cells, func(cell das.PartialCell) bool {
		c := b.columns[cell.Column]
		if c.copies[cell.Blob] > 0 {
			if b.queuedCopies >= b.budget {
				delete(s.queued, cellKey{column: cell.Column, blob: cell.Blob})
				full = true
				return true
			}
			b.queuedCopies++
		}
		c.copies[cell.Blob]++
		return false
	})
	if len(cells) > 0 {
		b.sources[from] = s
		b.queue = append(b.queue, &message{source: from, cells: cells})
		if !b.verifying {
			b.verifying = true
			go a.verifyQueue(b)
		}
	}
	if full {
		return errQueueFull
	}
	return nil
}

// makeRoom tries to make room for n more copies of s. It drops copies of the sources with the most queued cells first,
// but leaves each source at least as many cells as s has.
func (b *block) makeRoom(s *source, n int) {
	need := b.queuedCopies + n - b.budget
	if n == 0 || need <= 0 {
		return
	}
	largestFirst := slices.SortedFunc(maps.Keys(b.sources), func(x, y string) int {
		return len(b.sources[y].queued) - len(b.sources[x].queued)
	})
	for _, from := range largestFirst {
		drop := min(need, len(b.sources[from].queued)-len(s.queued))
		if drop <= 0 {
			return
		}
		if b.hasCopies(b.sources[from]) { // otherwise the scan of the queue is for nothing
			need -= b.dropCopies(from, drop)
		}
	}
}

func (b *block) hasCopies(s *source) bool {
	for key := range s.queued {
		if b.columns[key.column].copies[key.blob] > 1 {
			return true
		}
	}
	return false
}

// dropCopies drops up to n cells of the source of which another copy is queued. It returns how many it dropped.
func (b *block) dropCopies(from string, n int) (dropped int) {
	b.filterQueue(func(source string, cell das.PartialCell) (keep bool) {
		if source != from || dropped == n || b.columns[cell.Column].copies[cell.Blob] == 1 {
			return true
		}
		dropped++
		return false
	})
	return dropped
}

func (b *block) dropRejected() {
	b.filterQueue(func(from string, _ das.PartialCell) (keep bool) { return !b.sources[from].rejected })
}

// conflicts reports whether the cell differs from the verified one. A cell and its proof have only one valid value.
func (b *block) conflicts(cell das.PartialCell) bool {
	c := b.columns[cell.Column]
	if c == nil || c.cells[cell.Blob] == nil {
		return false
	}
	return *cell.Cell != *c.cells[cell.Blob] || *cell.Proof != *c.proofs[cell.Blob]
}

// batchLimit returns how many cells the next KZG call can have.
func (b *block) batchLimit() int {
	return min(maxBatchCells, b.budget-verifyCallCost)
}

// addColumn takes a full column that was validated and stored in another way.
func (a *assembler) addColumn(root common.Hash, sidecar *cltypes.DataColumnSidecar) {
	a.mu.Lock()
	defer a.mu.Unlock()
	b, ok := a.blocks[root]
	if !ok {
		return
	}
	c, ok := b.columns[sidecar.Index]
	if !ok || sidecar.Column.Len() != len(c.cells) || sidecar.KzgProofs.Len() != len(c.cells) {
		return
	}
	for blob := range c.cells {
		c.cells[blob], c.proofs[blob] = sidecar.Column.Get(blob), sidecar.KzgProofs.Get(blob)
	}
	c.missing = 0
}

// verifyQueue verifies the block's queued cells until none are left. Cells that arrive while it waits join the next
// batch.
func (a *assembler) verifyQueue(b *block) {
	for {
		if b.batches >= batchIntervalAfter && common.Sleep(b.ctx, batchInterval) != nil {
			return
		}
		select {
		case a.verifySlots <- struct{}{}:
		case <-b.ctx.Done():
			return
		}
		batch, rejected := a.nextBatch(b)
		valid, invalid := a.verifyBatch(b, batch)
		<-a.verifySlots

		rejected = append(rejected, a.apply(b, valid, invalid)...)
		for _, r := range rejected {
			a.reject(r.source, b.root, r.column)
		}
		if len(batch) == 0 {
			return
		}
	}
}

// nextBatch takes the next cells to verify off the queue, as one message for each source and with one copy of each
// cell. Other copies stay queued until the result is known. An empty batch means that the queue is empty. It also
// rejects the sources whose cells differ from verified ones. Cells that such a source sent earlier can stay in the
// batch.
func (a *assembler) nextBatch(b *block) (batch []*message, rejected []rejection) {
	a.mu.Lock()
	defer a.mu.Unlock()
	limit := b.batchLimit()
	if limit <= 0 {
		b.clearQueue()
	}

	bySource := make(map[string]*message)
	batched := make(map[cellKey]struct{})
	b.filterQueue(func(from string, cell das.PartialCell) (keep bool) {
		s := b.sources[from]
		if !s.rejected && b.conflicts(cell) {
			b.budget--
			s.rejected = true
			rejected = append(rejected, rejection{source: from, column: cell.Column})
		}
		if s.rejected || b.columns[cell.Column].cells[cell.Blob] != nil {
			return false
		}
		key := cellKey{column: cell.Column, blob: cell.Blob}
		if _, ok := batched[key]; ok || len(batched) == limit {
			return true
		}
		m := bySource[from]
		if m == nil {
			m = &message{source: from}
			bySource[from] = m
			batch = append(batch, m)
		}
		batched[key] = struct{}{}
		m.cells = append(m.cells, cell)
		return false
	})
	if len(rejected) > 0 {
		b.dropRejected()
	}
	if len(batch) == 0 {
		b.verifying = false
		return nil, rejected
	}
	b.batches++
	b.budget -= len(batched) + verifyCallCost
	return batch, rejected
}

// filterQueue removes the queued cells for which keep returns false.
func (b *block) filterQueue(keep func(from string, cell das.PartialCell) bool) {
	b.queue = slices.DeleteFunc(b.queue, func(m *message) bool {
		m.cells = slices.DeleteFunc(m.cells, func(cell das.PartialCell) bool {
			if keep(m.source, cell) {
				return false
			}
			delete(b.sources[m.source].queued, cellKey{column: cell.Column, blob: cell.Blob})
			copies := b.columns[cell.Column].copies
			copies[cell.Blob]--
			if copies[cell.Blob] > 0 {
				b.queuedCopies--
			}
			return true
		})
		return len(m.cells) == 0
	})
}

func (b *block) clearQueue() {
	b.filterQueue(func(string, das.PartialCell) bool { return false })
}

// verifyBatch splits the batch into the messages of valid and invalid sources. If the batch fails, it verifies each
// source alone, as far as the block's budget allows.
func (a *assembler) verifyBatch(b *block, batch []*message) (valid, invalid []*message) {
	if len(batch) == 0 {
		return nil, nil
	}
	var cells []das.PartialCell
	for _, m := range batch {
		cells = append(cells, m.cells...)
	}
	if a.verify(cells, b.commitments) == nil {
		return batch, nil
	}
	if len(batch) == 1 {
		return nil, batch
	}
	for _, m := range batch {
		if !a.spend(b, len(m.cells)+verifyCallCost) {
			continue
		}
		if a.verify(m.cells, b.commitments) == nil {
			valid = append(valid, m)
		} else {
			invalid = append(invalid, m)
		}
	}
	return valid, invalid
}

// spend takes the cost off the block's budget. It returns false if the budget is too small or the result is no longer
// needed.
func (a *assembler) spend(b *block, cost int) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if b.ctx.Err() != nil || b.budget < cost {
		return false
	}
	b.budget -= cost
	return true
}

// apply stores the verified cells and starts to hand over the columns they complete. It returns the sources that were
// not rejected before.
func (a *assembler) apply(b *block, valid, invalid []*message) (rejected []rejection) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, m := range invalid {
		if s := b.sources[m.source]; !s.rejected {
			s.rejected = true
			rejected = append(rejected, rejection{source: m.source, column: m.cells[0].Column})
		}
	}
	if len(rejected) > 0 {
		b.dropRejected()
	}
	for _, m := range valid {
		for _, cell := range m.cells {
			c := b.columns[cell.Column]
			if c.cells[cell.Blob] != nil {
				continue // addColumn was called during the verification
			}
			c.cells[cell.Blob], c.proofs[cell.Blob] = cell.Cell, cell.Proof
			if c.missing--; c.missing == 0 {
				b.completed = append(b.completed, b.sidecar(cell.Column))
			}
		}
	}
	if len(b.completed) > 0 && !a.completing {
		a.completing = true
		go a.handOverCompleted()
	}
	return rejected
}

func (b *block) sidecar(index uint64) *cltypes.DataColumnSidecar {
	sidecar := cltypes.NewDataColumnSidecarWithVersion(b.version)
	sidecar.Index = index
	sidecar.Slot = b.slot
	sidecar.BeaconBlockRoot = b.root
	for blob, cell := range b.columns[index].cells {
		sidecar.Column.Append(cell)
		sidecar.KzgProofs.Append(b.columns[index].proofs[blob])
	}
	return sidecar
}

// handOverCompleted hands over complete columns until none are left. It does not delay the verification, and slow
// storage holds one block at most in addition to the ones under assembly.
func (a *assembler) handOverCompleted() {
	for {
		b, columns := a.nextCompleted()
		if b == nil {
			return
		}
		for attempt := 1; ; attempt++ {
			err := a.complete(a.ctx, columns)
			if err == nil {
				break
			}
			if attempt == maxCompleteAttempts {
				log.Warn("[partialcolumns] failed to hand over complete columns", "slot", b.slot, "blockRoot", b.root, "columns", len(columns), "err", err)
				break
			}
			if common.Sleep(a.ctx, completeRetryDelay) != nil {
				return
			}
		}
	}
}

func (a *assembler) nextCompleted() (*block, []*cltypes.DataColumnSidecar) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, b := range a.blocks {
		if columns := b.completed; len(columns) > 0 {
			b.completed = nil
			return b, columns
		}
	}
	a.completing = false
	return nil, nil
}
