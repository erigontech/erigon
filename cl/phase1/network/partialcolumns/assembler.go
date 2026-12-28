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
	// below, valid cells that arrive one by one do not use it up within the two slots in which peers exchange them.
	verifyBudgetBase    = 4800
	verifyBudgetPerCell = 4
	// verifySearchBudget is the extra KZG work allowed for one block to find the columns of invalid cells. It is small, because
	// without it a source is only reported for another column that it sent.
	verifySearchBudget = 2 * maxBatchCells
	// The keptCopies oldest queued copies of a cell are never dropped to make room for others. With two, one source that
	// sends invalid cells before all others cannot take the place of the valid ones.
	keptCopies = 2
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
	needed      []uint64                               // without duplicates; the assembler keeps the slice
}

// assembler collects the cells of the columns that the node needs, verifies them and hands over each complete column.
// Cells of one block are verified together, across columns and sources, because each KZG call has a high fixed cost.
type assembler struct {
	ctx context.Context
	// complete takes complete columns of one block. It must skip columns that are already stored: after an error it is
	// called again with the same columns.
	complete func(ctx context.Context, columns []*cltypes.DataColumnSidecar) error
	// reject reports a source that sent an invalid cell of the block, once for each block. After the budget of the block
	// is used up, it can report a source again. After the search budget is used up, the invalid cell can be in another
	// column than the given one. addCells and addColumn can call it before they return.
	reject func(source string, b *blockInfo, column uint64)
	// progress reports new verified cells of a column. sources are the peers that sent some of them, without those that
	// were already reported for this column. added counts the cells of all sources; it is 0 after addColumn.
	progress func(b *blockInfo, column uint64, added int, sources []string)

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
	sources      map[string]*source
	queuedCopies int                          // sum of source.copies
	completed    []*cltypes.DataColumnSidecar // not handed over yet
	verifying    bool                         // a goroutine runs verifyQueue
	budget       int
	searchBudget int

	batches int // only used by verifyQueue
}

type column struct {
	cells   []*cltypes.Cell // nil if not verified yet
	proofs  []*cltypes.KZGProof
	queued  [][]queuedCell // for each cell that is not verified, the copies that wait for it, the oldest first
	missing int
	useful  []*source // the sources whose copy of some cell was verified first
}

// columnSnapshot is the state of a column at one time.
type columnSnapshot struct {
	slot    uint64
	version clparams.StateVersion
	cells   []*cltypes.Cell // nil if not verified yet
	proofs  []*cltypes.KZGProof
	missing int
}

type queuedCell struct {
	das.PartialCell
	source *source
}

type source struct {
	id       string
	rejected bool
	copies   int // queued cells that are not among the keptCopies oldest
}

// message holds cells that one source sent.
type message struct {
	source *source
	cells  []das.PartialCell
}

type rejection struct {
	source *source
	column uint64
}

type columnProgress struct {
	column  uint64
	added   int
	sources []string
}

func newAssembler(
	ctx context.Context,
	complete func(context.Context, []*cltypes.DataColumnSidecar) error,
	reject func(string, *blockInfo, uint64),
	progress func(*blockInfo, uint64, int, []string),
) *assembler {
	return &assembler{
		ctx:         ctx,
		complete:    complete,
		reject:      reject,
		progress:    progress,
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
// be the new block itself. It returns the root of another block that it dropped, and false if the new block is not under
// assembly afterwards.
func (a *assembler) addBlock(info blockInfo) (dropped common.Hash, ok bool) {
	blobs := info.commitments.Len()
	if blobs == 0 || len(info.needed) == 0 {
		return common.Hash{}, false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, ok := a.blocks[info.root]; ok {
		return common.Hash{}, true
	}
	if len(a.blocks) >= maxBlocks {
		var oldest *block
		for _, b := range a.blocks {
			if oldest == nil || b.slot < oldest.slot {
				oldest = b
			}
		}
		if info.slot < oldest.slot {
			return common.Hash{}, false
		}
		oldest.drop()
		oldest.clearQueue()
		delete(a.blocks, oldest.root)
		dropped = oldest.root
	}
	ctx, drop := context.WithCancel(a.ctx)
	b := &block{
		blockInfo:    info,
		ctx:          ctx,
		drop:         drop,
		columns:      make(map[uint64]*column, len(info.needed)),
		sources:      make(map[string]*source),
		budget:       verifyBudgetBase + verifyBudgetPerCell*len(info.needed)*blobs,
		searchBudget: verifySearchBudget,
	}
	for _, index := range info.needed {
		b.columns[index] = &column{
			cells:   make([]*cltypes.Cell, blobs),
			proofs:  make([]*cltypes.KZGProof, blobs),
			queued:  make([][]queuedCell, blobs),
			missing: blobs,
		}
	}
	a.blocks[info.root] = b
	return dropped, true
}

// snapshot returns false if the column is not under assembly.
func (a *assembler) snapshot(root common.Hash, index uint64) (*columnSnapshot, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	b, ok := a.blocks[root]
	if !ok {
		return nil, false
	}
	c, ok := b.columns[index]
	if !ok {
		return nil, false
	}
	return &columnSnapshot{
		slot:    b.slot,
		version: b.version,
		cells:   slices.Clone(c.cells),
		proofs:  slices.Clone(c.proofs),
		missing: c.missing,
	}, true
}

func (a *assembler) isComplete(root common.Hash, index uint64) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	b, ok := a.blocks[root]
	if !ok {
		return false
	}
	c, ok := b.columns[index]
	return ok && c.missing == 0
}

// addCells queues cells for verification. They must be different cells that have passed every other gossip rule. Cells of
// columns that are not needed are ignored. The caller has to get cells that are still missing later from another source:
// after an error, some or all of them were dropped, and queued cells can turn out to be invalid or make room for those of
// other sources.
func (a *assembler) addCells(from string, root common.Hash, cells []das.PartialCell) error {
	if len(cells) == 0 {
		return nil
	}
	index := cells[0].Column
	b, err := a.queueCells(from, root, cells)
	if errors.Is(err, errInvalidCell) {
		a.reject(from, &b.blockInfo, index)
	}
	return err
}

// queueCells also returns the block if a cell is invalid.
func (a *assembler) queueCells(from string, root common.Hash, cells []das.PartialCell) (*block, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.ctx.Err(); err != nil {
		return nil, err
	}
	b, ok := a.blocks[root]
	if !ok {
		return nil, errUnknownBlock
	}
	if slices.ContainsFunc(cells, func(cell das.PartialCell) bool { return cell.Blob < 0 || cell.Blob >= b.commitments.Len() }) {
		return b, errUnknownBlob
	}
	s := b.sources[from]
	if s == nil {
		s = &source{id: from}
	}
	if s.rejected {
		return b, errSourceRejected
	}
	if slices.ContainsFunc(cells, b.conflicts) {
		known := b.sources[from] != nil
		if known || b.batchLimit() > 0 { // the budget limits how many rejected sources are stored
			b.sources[from] = s
			b.reject(s, cells[0].Column)
		}
		if known {
			b.dropRejected()
		}
		return b, errInvalidCell
	}
	if b.batchLimit() <= 0 {
		return b, errBudgetUsed
	}

	copies := 0
	for _, cell := range cells {
		if b.wants(s, cell) && len(b.columns[cell.Column].queued[cell.Blob]) >= keptCopies {
			copies++
		}
	}
	// A copy from another source is queued as well: the oldest one can be lost with an invalid cell of its source, and
	// a peer does not send a cell again soon. To bound the memory, a copy after the oldest keptCopies of its cell is only
	// added if the block has fewer such copies than its budget has cells left now, or in place of another one.
	room := max(0, b.budget-b.queuedCopies)
	if copies > room {
		room += b.makeRoom(s, copies-room)
	}
	full := false
	for _, cell := range cells {
		if !b.wants(s, cell) {
			continue
		}
		c := b.columns[cell.Column]
		if len(c.queued[cell.Blob]) >= keptCopies {
			if room == 0 {
				full = true
				continue
			}
			room--
			s.copies++
			b.queuedCopies++
		}
		c.queued[cell.Blob] = append(c.queued[cell.Blob], queuedCell{PartialCell: cell, source: s})
		b.sources[from] = s
		if !b.verifying {
			b.verifying = true
			go a.verifyQueue(b)
		}
	}
	if full {
		return b, errQueueFull
	}
	return b, nil
}

func (b *block) wants(s *source, cell das.PartialCell) bool {
	c := b.columns[cell.Column]
	return c != nil && c.cells[cell.Blob] == nil &&
		!slices.ContainsFunc(c.queued[cell.Blob], func(q queuedCell) bool { return q.source == s })
}

// makeRoom drops up to n copies of the source with the most copies, so that s can have them. It takes at most half of
// the difference between the two. It starts with the last column, which is verified last.
func (b *block) makeRoom(s *source, n int) (dropped int) {
	largest := s
	for _, other := range b.sources {
		if other.copies > largest.copies {
			largest = other
		}
	}
	n = min(n, (largest.copies-s.copies)/2)
	for _, index := range slices.Backward(b.needed) {
		c := b.columns[index]
		for blob, queued := range c.queued {
			if dropped == n {
				return dropped
			}
			if slices.IndexFunc(queued, func(q queuedCell) bool { return q.source == largest }) >= keptCopies {
				b.filterCopies(c, blob, func(q queuedCell) bool { return q.source != largest })
				dropped++
			}
		}
	}
	return dropped
}

// reject takes no more cells from the source. This costs budget to limit how many rejected sources are stored.
func (b *block) reject(s *source, column uint64) rejection {
	s.rejected = true
	b.budget--
	return rejection{source: s, column: column}
}

func (b *block) dropRejected() {
	for _, c := range b.columns {
		for blob, queued := range c.queued {
			if slices.ContainsFunc(queued, func(q queuedCell) bool { return q.source.rejected }) {
				b.filterCopies(c, blob, func(q queuedCell) bool { return !q.source.rejected })
			}
		}
	}
}

func (b *block) clearQueue() {
	for _, c := range b.columns {
		for blob := range c.queued {
			b.filterCopies(c, blob, func(queuedCell) bool { return false })
		}
	}
}

func (b *block) filterCopies(c *column, blob int, keep func(queuedCell) bool) {
	b.countCopies(c.queued[blob], -1)
	c.queued[blob] = slices.DeleteFunc(c.queued[blob], func(q queuedCell) bool { return !keep(q) })
	if len(c.queued[blob]) == 0 {
		c.queued[blob] = nil // frees the array
	}
	b.countCopies(c.queued[blob], 1)
}

func (b *block) countCopies(queued []queuedCell, sign int) {
	for _, q := range queued[min(keptCopies, len(queued)):] {
		q.source.copies += sign
		b.queuedCopies += sign
	}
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

// addColumn takes a full column that was validated and stored in another way. It returns errUnknownBlock if the block has
// no columns under assembly, and ignores a column that is not needed.
func (a *assembler) addColumn(root common.Hash, sidecar *cltypes.DataColumnSidecar) error {
	b, rejected, changed := a.setColumn(root, sidecar)
	if b == nil {
		return errUnknownBlock
	}
	for _, r := range rejected {
		a.reject(r.source.id, &b.blockInfo, r.column)
	}
	if changed {
		a.progress(&b.blockInfo, sidecar.Index, 0, nil)
	}
	return nil
}

// setColumn returns nil if the block is unknown.
func (a *assembler) setColumn(root common.Hash, sidecar *cltypes.DataColumnSidecar) (b *block, rejected []rejection, changed bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	b, ok := a.blocks[root]
	if !ok {
		return nil, nil, false
	}
	c, ok := b.columns[sidecar.Index]
	if !ok || c.missing == 0 || sidecar.Column.Len() != len(c.cells) || sidecar.KzgProofs.Len() != len(c.cells) {
		return b, nil, false
	}
	for blob := range c.cells {
		rejected = append(rejected, b.setVerified(das.PartialCell{Column: sidecar.Index, Blob: blob, Cell: sidecar.Column.Get(blob), Proof: sidecar.KzgProofs.Get(blob)})...)
	}
	c.missing = 0
	if len(rejected) > 0 {
		b.dropRejected()
	}
	return b, rejected, true
}

// setVerified stores a verified cell and drops its queued copies. It rejects the sources whose copy differs.
func (b *block) setVerified(cell das.PartialCell) (rejected []rejection) {
	c := b.columns[cell.Column]
	c.cells[cell.Blob], c.proofs[cell.Blob] = cell.Cell, cell.Proof
	b.filterCopies(c, cell.Blob, func(q queuedCell) bool {
		if !q.source.rejected && b.conflicts(q.PartialCell) {
			rejected = append(rejected, b.reject(q.source, cell.Column))
		}
		return false
	})
	return rejected
}

// verifyQueue verifies the block's queued cells until none are left. Cells that arrive while it waits join the next
// batch.
func (a *assembler) verifyQueue(b *block) {
	for !a.finished(b) {
		if b.batches >= batchIntervalAfter && common.Sleep(b.ctx, batchInterval) != nil {
			return
		}
		if !a.takeSlot(b) {
			return
		}
		batch := a.nextBatch(b)
		if len(batch) == 0 {
			<-a.verifySlots
			return
		}
		valid, invalid := a.verifyBatch(b, batch)
		rejected, progress := a.apply(b, valid, invalid)
		for _, r := range rejected {
			a.reject(r.source.id, &b.blockInfo, r.column)
		}
		for _, p := range progress {
			a.progress(&b.blockInfo, p.column, p.added, p.sources)
		}
	}
}

// finished reports whether the block can have no more KZG calls. If so, it drops the queued cells.
func (a *assembler) finished(b *block) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return b.finished()
}

func (b *block) finished() bool {
	if b.ctx.Err() == nil && b.batchLimit() > 0 {
		return false
	}
	b.clearQueue()
	b.verifying = false
	return true
}

// takeSlot waits until a KZG call can start. It returns false if the block is dropped.
func (a *assembler) takeSlot(b *block) bool {
	select {
	case a.verifySlots <- struct{}{}:
	case <-b.ctx.Done():
		return false
	}
	if b.ctx.Err() != nil {
		<-a.verifySlots
		return false
	}
	return true
}

// nextBatch takes the oldest copy of the next cells off the queue, as one message for each source. Other copies stay
// queued until the result is known. An empty batch means that the queue is empty.
func (a *assembler) nextBatch(b *block) (batch []*message) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if b.finished() {
		return nil
	}

	size, limit := 0, b.batchLimit()
	bySource := make(map[*source]*message)
fill:
	for _, index := range b.needed {
		c := b.columns[index]
		for blob, queued := range c.queued {
			if len(queued) == 0 {
				continue
			}
			oldest := queued[0]
			b.filterCopies(c, blob, func(q queuedCell) bool { return q.source != oldest.source })
			m := bySource[oldest.source]
			if m == nil {
				m = &message{source: oldest.source}
				bySource[oldest.source] = m
				batch = append(batch, m)
			}
			m.cells = append(m.cells, oldest.PartialCell)
			if size++; size == limit {
				break fill
			}
		}
	}
	if size == 0 {
		b.verifying = false
		return nil
	}
	b.batches++
	b.budget -= size + verifyCallCost
	return batch
}

// verifyBatch splits the batch into the messages of valid and invalid sources. If the batch fails, it verifies each
// source alone, as far as the block's budget allows. It gives back the slot after each KZG call, so that other blocks do
// not wait for all of them.
func (a *assembler) verifyBatch(b *block, batch []*message) (valid, invalid []*message) {
	var cells []das.PartialCell
	for _, m := range batch {
		cells = append(cells, m.cells...)
	}
	err := a.verify(cells, b.commitments)
	<-a.verifySlots
	if err == nil {
		return batch, nil
	}
	if len(batch) == 1 {
		return nil, []*message{a.invalidColumn(b, batch[0])}
	}
	for _, m := range batch {
		if !a.spend(&b.budget, len(m.cells)+verifyCallCost) {
			continue
		}
		if !a.takeSlot(b) {
			break
		}
		err := a.verify(m.cells, b.commitments)
		<-a.verifySlots
		if err == nil {
			valid = append(valid, m)
		} else {
			invalid = append(invalid, a.invalidColumn(b, m))
		}
	}
	return valid, invalid
}

// invalidColumn returns the part of an invalid message with one column that has an invalid cell. If the search budget is
// too small, the part can have more columns. The cells of a message are ordered by column.
func (a *assembler) invalidColumn(b *block, m *message) *message {
	cells := m.cells
	for cells[0].Column != cells[len(cells)-1].Column {
		column := cells[len(cells)/2].Column
		if column == cells[0].Column {
			column = cells[len(cells)-1].Column
		}
		half := slices.IndexFunc(cells, func(cell das.PartialCell) bool { return cell.Column == column })
		if !a.spend(&b.searchBudget, half+verifyCallCost) || !a.takeSlot(b) {
			break
		}
		err := a.verify(cells[:half], b.commitments)
		<-a.verifySlots
		if err != nil {
			cells = cells[:half]
		} else {
			cells = cells[half:]
		}
	}
	return &message{source: m.source, cells: cells}
}

// spend takes the cost off a budget of a block. It returns false if the budget is too small.
func (a *assembler) spend(budget *int, cost int) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if *budget < cost {
		return false
	}
	*budget -= cost
	return true
}

// apply stores the verified cells and starts to hand over the columns they complete. It returns the sources that were
// not rejected before, and the columns with new cells.
func (a *assembler) apply(b *block, valid, invalid []*message) (rejected []rejection, progress []columnProgress) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, m := range invalid {
		if !m.source.rejected {
			rejected = append(rejected, b.reject(m.source, m.cells[0].Column))
		}
	}
	for _, m := range valid {
		for _, cell := range m.cells {
			c := b.columns[cell.Column]
			if c.cells[cell.Blob] != nil {
				continue // addColumn was called during the verification
			}
			rejected = append(rejected, b.setVerified(cell)...)
			i := slices.IndexFunc(progress, func(p columnProgress) bool { return p.column == cell.Column })
			if i < 0 {
				i = len(progress)
				progress = append(progress, columnProgress{column: cell.Column})
			}
			progress[i].added++
			if !slices.Contains(c.useful, m.source) {
				c.useful = append(c.useful, m.source)
				progress[i].sources = append(progress[i].sources, m.source.id)
			}
			if c.missing--; c.missing == 0 {
				b.completed = append(b.completed, b.sidecar(cell.Column))
			}
		}
	}
	if len(rejected) > 0 {
		b.dropRejected()
	}
	if len(b.completed) > 0 && !a.completing {
		a.completing = true
		go a.handOverCompleted()
	}
	return rejected, progress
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
