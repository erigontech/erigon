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

package execmodule

import (
	"context"
	"sync"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/shards"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// preExecFrontier owns the PRODUCER's pre-executed block chain — the blocks the DAG-L2 producer has
// executed ahead of consensus, each held as a live SharedDomains so its successor can read its state
// before it canonicalises.
//
// It is deliberately SEPARATE from ForkValidator. ForkValidator.sharedDom is VALIDATION space: a
// candidate fork built by newPayload that the FCU either merges or discards, cleared by ClearWithUnwind
// and rebuilt on reorg. Pre-exec state has a different lifecycle entirely — it advances with the DAG,
// is retired against committedHeight, and must survive every FCU. Holding both in one slot is what made
// the producer inherit the validator's teardown rules ([[preexec_validation_space_separation]]).
//
// The rule this type exists to enforce, in one line: the ONLY action that moves a SharedDomains from
// pre-exec space into validation space is newPayload, which PROMOTES a generation out of here. Nothing
// in the producer path reads or writes the validation slot.
//
// It owns BOTH halves of the in-progress block — the SharedDomains chain AND the accumulated body's tx
// hashes. They were previously split across ForkValidator (SD) and ExecModule.flash (body), and a clear
// touched one and not the other; the resulting disagreement silently wedged block production.
type preExecFrontier struct {
	mu sync.Mutex
	// gens is the chain of pre-executed, not-yet-canonical generations, ordered oldest→newest. The LAST
	// entry is the ACTIVE in-progress block (the one accumulating txs); the earlier entries are its
	// ancestors, kept alive as read-through parents because the just-committed DB can still be incomplete
	// for a successor's commitment read. Empty in steady state only before the first block opens.
	gens []*preExecGen
	// orphans are sealed blocks whose height the frontier re-opened: out of the chain, but the consensus layer may
	// still choose one, so they stay findable by hash until the canonical head passes them.
	orphans []*preExecGen
	// txHashes are the tx hashes already executed into the ACTIVE generation, for prefix detection on the
	// next accumulation round.
	txHashes []common.Hash
	// committedHeight is the last block whose state is flushed+committed to the durable DB. A generation
	// is retired only once committed — until then its commitment branches live only in its SD, so closing
	// it early makes a successor's commitment read them empty ("empty branch data read during unfold").
	committedHeight uint64
	// draining holds generations that have been dropped from gens but still have readers pinning them.
	// They are out of the chain — never a parent, never matched — and close on the last release.
	draining []*preExecGen
}

// preExecGen is one pre-executed block held live: its SharedDomains and the block it belongs to.
type preExecGen struct {
	sd       *execctx.SharedDomains
	headHash common.Hash
	parent   common.Hash
	number   uint64
	// sealed marks that the block's block-end has run and SealActive has re-keyed the generation to its
	// sealed hash. ONLY a sealed generation may cross into validation space: an in-progress one has no
	// output side yet, so promoting it would canonicalise a block whose state root was never computed.
	sealed bool
	// txs is the sealed body, which the pending view serves with the generation's receipts.
	txs [][]byte
	// notifications are the state changes accumulated while executing this block. The FCU publishes them
	// when the block canonicalises, so they belong to the generation rather than to the validator — pre-exec
	// never writes validation state, and a promoted generation must still be able to announce itself.
	notifications *shards.Notifications
	// pins counts readers currently holding this generation's SharedDomains — RPC answering a query at
	// the pre-confirmed frontier. A pinned generation is never closed out from under them: the close is
	// deferred to the last release. Without this a retirement mid-read frees the SD the reader is using.
	pins int
	// dropped marks a generation already removed from the chain, whose close is waiting on its last pin.
	dropped bool
}

func newPreExecFrontier() *preExecFrontier { return &preExecFrontier{} }

// closeGen releases a generation's SharedDomains, or — if a reader is pinning it — moves it out of the
// chain and defers the close to that reader's release. Caller holds f.mu. Every close of a generation
// goes through here; closing an SD directly is what makes a concurrent reader use freed memory.
func (f *preExecFrontier) closeGen(g *preExecGen) {
	if g == nil || g.sd == nil {
		return
	}
	if g.pins > 0 {
		g.dropped = true
		f.draining = append(f.draining, g)
		return
	}
	g.sd.Close()
	g.sd = nil
}

// PinActive takes a read lease on the ACTIVE (in-progress) generation — the pre-confirmed frontier —
// and returns its state alongside the block it belongs to. The generation cannot be closed until the
// returned release is called, so a query may read it concurrently with the producer accumulating into
// it and with retirement running behind it. Returns ok=false when no generation is live.
//
// The SharedDomains handed back is the LIVE one the producer is writing to, deliberately: that is what
// "pre-confirmed" means here — the state as executed, ahead of the canonical head. A reader must treat
// it as read-only and must not hold the lease longer than one query.
func (f *preExecFrontier) PinActive() (sd *execctx.SharedDomains, hash common.Hash, number uint64, release func(), ok bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := len(f.gens)
	if n == 0 || f.gens[n-1].sd == nil {
		return nil, common.Hash{}, 0, nil, false
	}
	g := f.gens[n-1]
	g.pins++
	var once sync.Once
	return g.sd, g.headHash, g.number, func() { once.Do(func() { f.unpin(g) }) }, true
}

// unpin drops one read lease, closing the generation if it was dropped from the chain while pinned.
func (f *preExecFrontier) unpin(g *preExecGen) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if g.pins > 0 {
		g.pins--
	}
	if g.pins > 0 || !g.dropped || g.sd == nil {
		return
	}
	g.sd.Close()
	g.sd = nil
	kept := f.draining[:0]
	for _, d := range f.draining {
		if d != g {
			kept = append(kept, d)
		}
	}
	f.draining = kept
}

// PinAll leases every live generation, for a reader that may reach any of them: an abandoned round whose execution
// is still shutting down reads through the chain it ran on. A generation dropped or retired meanwhile closes on the
// release instead.
func (f *preExecFrontier) PinAll() func() {
	f.mu.Lock()
	gens := make([]*preExecGen, 0, len(f.gens)+len(f.orphans))
	for _, g := range append(append([]*preExecGen(nil), f.gens...), f.orphans...) {
		if g.sd != nil {
			g.pins++
			gens = append(gens, g)
		}
	}
	f.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			for _, g := range gens {
				f.unpin(g)
			}
		})
	}
}

// Open records sd as the ACTIVE generation for the given block, pushing it onto the chain. The previous
// active generation stays live beneath it as the read-through parent. Re-opening the SAME block number
// REPLACES the active generation (a re-open after an abandon), closing the SD it displaces.
func (f *preExecFrontier) Open(sd *execctx.SharedDomains, headHash common.Hash, number uint64, parent common.Hash) {
	if sd == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if n := len(f.gens); n > 0 && f.gens[n-1].number == number {
		if old := f.gens[n-1]; old.sd != nil && old.sd != sd {
			f.closeGen(old)
		}
		f.gens[n-1] = &preExecGen{sd: sd, headHash: headHash, number: number, parent: parent}
		f.txHashes = nil
		return
	}
	f.gens = append(f.gens, &preExecGen{sd: sd, headHash: headHash, number: number, parent: parent})
	f.txHashes = nil
}

// SetActiveHead updates the ACTIVE generation's block hash. The in-progress header re-hashes every
// accumulation round as its body grows, so the hash recorded at open goes stale immediately; ancestor
// lookups (Live, Promote) match on it, so it must track each round.
func (f *preExecFrontier) SetActiveHead(headHash common.Hash, number uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n := len(f.gens); n > 0 && f.gens[n-1].number == number {
		f.gens[n-1].headHash = headHash
	}
}

// Active returns the in-progress generation — the block the producer is accumulating into.
func (f *preExecFrontier) Active() (common.Hash, uint64, *execctx.SharedDomains) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n := len(f.gens); n > 0 {
		g := f.gens[n-1]
		return g.headHash, g.number, g.sd
	}
	return common.Hash{}, 0, nil
}

// ParentFor returns the live SharedDomains of parent for a block opening at number, or nil when parent is not live and
// the caller reads it from the canonical context: an older generation would replay parent into the new block's state.
func (f *preExecFrontier) ParentFor(number uint64, parent common.Hash) *execctx.SharedDomains {
	f.mu.Lock()
	defer f.mu.Unlock()
	if number > 0 {
		for _, g := range f.orphans {
			if g.sd != nil && g.number == number-1 && g.headHash == parent {
				return g.sd
			}
		}
	}
	for _, g := range f.gens {
		if g.sd != nil && number > 0 && g.number == number-1 && g.headHash == parent {
			return g.sd
		}
	}
	return nil
}

// AncestorAt returns the block at height at that (hash, number) was built on through live generations alone.
func (f *preExecFrontier) AncestorAt(hash common.Hash, number, at uint64) (common.Hash, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for ; number > at; number-- {
		g := f.findLocked(hash, number)
		if g == nil {
			return common.Hash{}, false
		}
		hash = g.parent
	}
	return hash, number == at
}

// Abandon closes and drops the ACTIVE generation, leaving its ancestors intact. Used to DISCARD a
// provisionally pre-executed in-progress block so the next open re-executes it from a fresh SD: the
// atomic open stamps placeholder attrs before the block's real CL attributes are known, and correcting
// them needs a fresh SD (a carry-forward round would reuse the maintained SD and skip the block-start
// system tx, leaving the old ParentBeaconBlockRoot/PrevRandao baked into state). Safe off the FCU path:
// the abandoned block was never canonicalised.
func (f *preExecFrontier) Abandon() {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := len(f.gens)
	if n == 0 {
		return
	}
	if g := f.gens[n-1]; g.sd != nil {
		f.closeGen(g)
	}
	f.gens = f.gens[:n-1]
	f.txHashes = nil
}

// AbandonInProgress drops the newest generation only while its block is still being built.
func (f *preExecFrontier) AbandonInProgress() {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := len(f.gens)
	if n == 0 || f.gens[n-1].sealed {
		return
	}
	if g := f.gens[n-1]; g.sd != nil {
		f.closeGen(g)
	}
	f.gens = f.gens[:n-1]
	f.txHashes = nil
}

// DropFrom takes every generation at or above number out of the chain: a sealed one moves to the orphans, since
// the chain may still choose it, and the rest are closed. Returns how many were closed.
func (f *preExecFrontier) DropFrom(number uint64) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	kept := f.gens[:0]
	dropped := 0
	for _, g := range f.gens {
		switch {
		case g.number < number:
			kept = append(kept, g)
		case g.sealed && g.sd != nil:
			f.orphans = append(f.orphans, g)
		default:
			f.closeGen(g)
			dropped++
		}
	}
	f.gens = kept
	if dropped > 0 {
		f.txHashes = nil
	}
	return dropped
}

// Live reports whether (hash, number) is a block held live here. Such a block is a valid BASE for its
// successor — its full post-execution state is in the SharedDomains the successor chains to — so
// newPayload must not re-assemble and re-execute it as an unvalidated side fork (which would replay its
// txs against its own already-applied state → "nonce too low").
func (f *preExecFrontier) Live(hash common.Hash, number uint64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.findLocked(hash, number) != nil
}

// Find returns the live generation's SharedDomains for (hash, number), or nil. This is the read side of
// the ONE bridge into validation space: newPayload calls it to promote an already-pre-executed block
// instead of re-executing it.
func (f *preExecFrontier) Find(hash common.Hash, number uint64) *execctx.SharedDomains {
	f.mu.Lock()
	defer f.mu.Unlock()
	if g := f.findLocked(hash, number); g != nil {
		return g.sd
	}
	return nil
}

func (f *preExecFrontier) findLocked(hash common.Hash, number uint64) *preExecGen {
	for _, list := range [][]*preExecGen{f.gens, f.orphans} {
		for _, g := range list {
			if g.sd != nil && g.headHash == hash && g.number == number {
				return g
			}
		}
	}
	return nil
}

// Gen returns the SEALED generation for (hash, number) — its SharedDomains and the notifications to publish
// when it canonicalises — or (nil, nil) when there is no such sealed block here.
//
// This is the read side of the ONE bridge into validation space, so it deliberately refuses an in-progress
// generation even when the hash matches: mid-accumulation the block carries a placeholder header whose
// output side (state root, receipts, gas) has not been computed, and adopting it would let the FCU
// canonicalise a block that was never sealed. The producer's own close runs against the in-progress hash,
// and must fall through to real execution rather than be short-circuited here.
func (f *preExecFrontier) Gen(hash common.Hash, number uint64) (*execctx.SharedDomains, *shards.Notifications) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if g := f.findLocked(hash, number); g != nil && g.sealed {
		return g.sd, g.notifications
	}
	return nil, nil
}

// KeepsOnOrphan reports whether sd is a sealed generation, which DropFrom keeps for the chain to choose.
func (f *preExecFrontier) KeepsOnOrphan(sd *execctx.SharedDomains) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, list := range [][]*preExecGen{f.gens, f.orphans} {
		for _, g := range list {
			if g.sd == sd {
				return g.sealed
			}
		}
	}
	return false
}

// Owns reports whether sd is one of the live generations. The FCU merge asks this to decide whether it
// may CLOSE the SharedDomains it merged: a generation is still the read-through parent of the block
// above it, so closing it there would break the chain — the frontier releases it later, in order, once
// its state is durable. This replaces the former frontierMode flag, which had to be set globally to say
// the same thing far less precisely.
func (f *preExecFrontier) Owns(sd *execctx.SharedDomains) bool {
	if sd == nil {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, list := range [][]*preExecGen{f.gens, f.orphans} {
		for _, g := range list {
			if g.sd == sd {
				return true
			}
		}
	}
	return false
}

// SetActiveNotifications records the notifications object for the ACTIVE generation.
func (f *preExecFrontier) SetActiveNotifications(n *shards.Notifications) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.gens) > 0 {
		f.gens[len(f.gens)-1].notifications = n
	}
}

// NotifyCommitted records the last block whose state is flushed+committed to the durable DB.
func (f *preExecFrontier) NotifyCommitted(height uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if height > f.committedHeight {
		f.committedHeight = height
	}
	f.retireOrphansBelowLocked(height)
}

func (f *preExecFrontier) retireOrphansBelowLocked(upTo uint64) {
	kept := f.orphans[:0]
	for _, g := range f.orphans {
		if g.number < upTo {
			f.closeGen(g)
			continue
		}
		kept = append(kept, g)
	}
	f.orphans = kept
}

// CommittedHeight is the last block whose state is durable.
func (f *preExecFrontier) CommittedHeight() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.committedHeight
}

// RetireBelow flushes and releases generations STRICTLY BELOW upTo, oldest-first, so the live-SD count
// stays flat. The just-canonicalised block itself is KEPT: its successor reads its commitment through it
// (the DB copy can still be incomplete), and it retires one step later when the successor canonicalises.
// Best-effort on flush error — a generation that fails to flush is still released rather than leaked,
// since its state is either already durable or will be re-derived on the next open.
func (f *preExecFrontier) RetireBelow(ctx context.Context, tx kv.TemporalTx, upTo uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	kept := f.gens[:0]
	for _, g := range f.gens {
		if g.number < upTo {
			if g.sd != nil {
				_ = g.sd.FlushPendingUpdates(tx)
				f.closeGen(g)
			}
			continue
		}
		kept = append(kept, g)
	}
	f.gens = kept
	f.retireOrphansBelowLocked(upTo)
}

// Depth is the number of live generations — 1 when the producer is caught up with consensus, higher
// when it runs ahead. Diagnostic only.
func (f *preExecFrontier) Depth() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.gens)
}

// SealActive re-keys the ACTIVE generation from its deferred-output in-progress hash to the SEALED header
// hash. Pre-exec built the block with a placeholder (zero-output) header so exec could locate it; the seal
// has now materialised the real-root header, and the generation must answer to it — that hash is what the
// consensus layer sends back in newPayload, and what the promote bridge matches on.
//
// The overlay carries two rows keyed to the placeholder that would otherwise ride the merge into durable
// state: HeadHeaderKey (which stage_finish copies into the head block hash, so a stale value yields a
// head/blockHash mismatch) and canonical[number] (which copyFrontierChainTables propagates FORWARD into
// every successor's overlay, so a later read resolves a header-less canonical hash and rebuilds a
// SharedDomains). Rewrite both to the sealed hash here.
func (f *preExecFrontier) SealActive(oldHash, newHash common.Hash, number uint64, txs [][]byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := len(f.gens)
	if n == 0 {
		return nil
	}
	g := f.gens[n-1]
	if g.number != number || (g.headHash != oldHash && g.headHash != newHash) {
		return nil
	}
	g.headHash = newHash
	g.sealed = true
	g.txs = txs
	if g.sd == nil {
		return nil
	}
	if err := keepBlockChangeset(g.sd, number, newHash, nil); err != nil {
		return err
	}
	ov := g.sd.BlockOverlay()
	if ov == nil {
		return nil
	}
	return pointCanonicalAt(ov, newHash, number)
}

// pointCanonicalAt makes hash the head and the canonical block at number, and rebuilds that height's txNum span from the
// body hash names: a round that was dropped after its insert left the span of a longer body behind.
func pointCanonicalAt(tx kv.RwTx, hash common.Hash, number uint64) error {
	if err := rawdb.WriteHeadHeaderHash(tx, hash); err != nil {
		return err
	}
	if err := rawdb.WriteCanonicalHash(tx, hash, number); err != nil {
		return err
	}
	if err := rawdbv3.TxNums.Truncate(tx, number); err != nil {
		return err
	}
	return rawdb.AppendCanonicalTxNums(tx, number)
}

// RecordTxHashes records the tx hashes executed into the ACTIVE generation so the next round can detect
// the already-executed prefix.
func (f *preExecFrontier) RecordTxHashes(txs []types.Transaction) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.txHashes = make([]common.Hash, len(txs))
	for i, tx := range txs {
		f.txHashes[i] = tx.Hash()
	}
}

// CheckUpdate reports whether txs is a prefix-extension of the ACTIVE generation's accumulated body, so
// the round can carry the maintained SD forward and execute only the new suffix. An EMPTY in-progress
// block IS reusable: the atomic open creates the successor's SD as an empty block at the close, and the
// first content round carries forward into it with PrefixLen=0. A non-matching prefix (reordered txs)
// returns IsUpdate=false — the caller restarts the block on a fresh SD.
func (f *preExecFrontier) CheckUpdate(blockNumber uint64, txs []types.Transaction) FlashblockUpdate {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := len(f.gens)
	if n == 0 {
		return FlashblockUpdate{}
	}
	active := f.gens[n-1]
	if active.number != blockNumber || active.sd == nil {
		return FlashblockUpdate{}
	}
	if len(txs) < len(f.txHashes) {
		return FlashblockUpdate{}
	}
	for i, h := range f.txHashes {
		if txs[i].Hash() != h {
			return FlashblockUpdate{}
		}
	}
	return FlashblockUpdate{IsUpdate: true, PrefixLen: len(f.txHashes), SD: active.sd}
}

// SealedAbove returns the sealed generations above `above`, oldest first, with their bodies and receipts.
func (f *preExecFrontier) SealedAbove(above uint64) []rpchelper.PreconfirmedBlock {
	type sealedGen struct {
		number   uint64
		hash     common.Hash
		raw      [][]byte
		receipts types.Receipts
	}
	f.mu.Lock()
	var gens []sealedGen
	for _, g := range f.gens {
		if g.sealed && g.number > above && g.sd != nil {
			gens = append(gens, sealedGen{g.number, g.headHash, g.txs, append(types.Receipts(nil), g.sd.FlashblockReceipts()...)})
		}
	}
	f.mu.Unlock()

	out := make([]rpchelper.PreconfirmedBlock, 0, len(gens))
	for _, g := range gens {
		txs, err := types.DecodeTransactions(g.raw)
		if err != nil || len(g.receipts) != len(txs) {
			continue
		}
		out = append(out, rpchelper.PreconfirmedBlock{Number: g.number, Hash: g.hash, Txs: txs, Receipts: g.receipts})
	}
	return out
}

// keepBlockChangeset files a pre-executed block's changeset under hash, with each key's change from the block's
// earliest run, so an unwind of the block finds it under the hash the block now carries.
func keepBlockChangeset(sd *execctx.SharedDomains, number uint64, hash common.Hash, earlier *changeset.StateChangeSet) error {
	later, err := sd.TakePastChangeset(number)
	if err != nil {
		return err
	}
	switch {
	case later == nil:
		later = earlier
	case earlier != nil:
		later.Precede(earlier)
	}
	if later != nil {
		sd.SavePastChangesetAccumulator(hash, number, later)
	}
	return nil
}
