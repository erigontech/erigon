package stagedsync

import (
	"sync"

	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
)

// blockIO holds a block's pooled IO components after the blockExecutor that
// produced them is dropped (at exec-done, before commitment runs). Read-sets are
// consumed only by apply; write-sets and the versionMap by both apply and
// commitment — and commitment can run ahead of apply or behind it, so the write
// side is freed only once both have finished with the block.
type blockIO struct {
	slots     []taskSlot
	vm        *state.VersionMap
	applied   bool
	committed bool
}

// ioCoordinator owns the per-block IO-component lifecycle shared by the parallel
// executor and the commitment calculator. A block's components are borrowed from
// their pools, escape into the result stream, and return when the block passes
// their last consumer: read-sets at applied(N) (OCC/BAL joined), write-sets and
// the versionMap once the block is both applied AND committed (commitment is a
// second consumer that may compute ahead of apply).
//
// The blockExecutor that produced a block is dropped at exec-done, so the
// coordinator — not the executor — is the durable owner from hand-off onward.
type ioCoordinator struct {
	mu sync.Mutex
	// noCommit: there is no commitment stream (exec-only / DISCARD_COMMITMENT), so
	// committed(N) is never sent. A handed-off block is committed at once, and applied()
	// alone releases it — otherwise its write sets pin until forgetAll at batch end.
	noCommit bool
	blocks   map[uint64]*blockIO
}

func newIOCoordinator() *ioCoordinator {
	return &ioCoordinator{blocks: make(map[uint64]*blockIO)}
}

// markNoCommit records that no commitment stream will ever send committed(N), and
// commits every block already handed off (freeing those already applied).
func (c *ioCoordinator) markNoCommit() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.noCommit = true
	for blockNum, b := range c.blocks {
		if !b.committed {
			b.committed = true
			c.freeIfDoneLocked(blockNum, b)
		}
	}
}

// handOff records a block's IO components when its exec completes and its
// blockExecutor is about to be dropped, keyed by blockNum.
func (c *ioCoordinator) handOff(blockNum uint64, slots []taskSlot, vm *state.VersionMap) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.blocks[blockNum] = &blockIO{slots: slots, vm: vm, committed: c.noCommit}
}

// applied recycles a block's read-sets (apply is their only consumer, and the BAL
// goroutine has joined), and frees the write side if commitment already finished.
// The block's published log copies are recycled too, unless a receipt cache
// retained them.
func (c *ioCoordinator) applied(blockNum uint64, logsRetained bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.blocks[blockNum]
	if b == nil || b.applied {
		return
	}
	b.applied = true
	c.recycleReadsLocked(b)
	if !logsRetained {
		c.recycleLogsLocked(b)
	}
	c.freeIfDoneLocked(blockNum, b)
}

// committed marks every still-pending block at or below upto as committed — the
// committer has published its verdict and no longer reads their writes/versionMap
// — and frees the write side of those also already applied. Commitment can run
// ahead of apply, so upto may exceed the apply frontier.
func (c *ioCoordinator) committed(upto uint64) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for blockNum, b := range c.blocks {
		if blockNum <= upto && !b.committed {
			b.committed = true
			c.freeIfDoneLocked(blockNum, b)
		}
	}
}

// forgetAll recycles every still-pending block. Called at teardown AFTER the
// committer goroutine has stopped (calculator.Stop joined it) and the apply loop
// has exited, so both consumers are gone and any remaining block — including one
// that never got a committed(N) signal on the operational-abort path — is safe to
// reclaim in full.
func (c *ioCoordinator) forgetAll() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, b := range c.blocks {
		c.recycleReadsLocked(b)
		c.recycleWritesLocked(b)
		b.vm = nil
	}
	c.blocks = make(map[uint64]*blockIO)
}

// freeIfDoneLocked reclaims the write side and forgets the block once both apply
// and commitment are done with it.
func (c *ioCoordinator) freeIfDoneLocked(blockNum uint64, b *blockIO) {
	if b.applied && b.committed {
		c.recycleWritesLocked(b)
		b.vm = nil
		delete(c.blocks, blockNum)
	}
}

func (c *ioCoordinator) recycleReadsLocked(b *blockIO) {
	for i := range b.slots {
		state.RecycleReadSet(b.slots[i].reads)
		b.slots[i].reads = nil
	}
}

func (c *ioCoordinator) recycleLogsLocked(b *blockIO) {
	for i := range b.slots {
		if r := b.slots[i].finalized; r != nil && r.TxResult != nil {
			types.RecycleLogs(r.LogsBuf)
			r.LogsBuf = nil
		}
	}
}

func (c *ioCoordinator) recycleWritesLocked(b *blockIO) {
	for i := range b.slots {
		state.RecycleWriteSet(b.slots[i].writes)
		b.slots[i].writes = nil
	}
}
