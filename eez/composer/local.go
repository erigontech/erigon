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

package composer

import (
	"maps"
	"slices"
	"sync"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/execution/types"
)

// Local is the composer's side of compose.v1's outcome and dispose frames:
// it keeps the held transactions of the rich Sync blocks it answered, by
// height and hash, and applies to its pool what the settlement decides of
// them.
type Local struct {
	pool   *HeldPool
	logger log.Logger

	mu sync.Mutex
	// answered are the rich Sync blocks answered by height, with the
	// transactions the settlement has yet to dispose of.
	answered map[uint64]*answer
	// staged maps the postBatch of a staged block to its height.
	staged map[common.Hash]uint64
}

// answer is a rich Sync block answered: its hash, its held transactions in
// batch order, and the answer that carried it.
type answer struct {
	block common.Hash
	txs   []*Held
	rich  *composepb.RichSyncBlock
}

// NewLocal returns the outcome and dispose side of a composer of pool.
func NewLocal(pool *HeldPool, logger log.Logger) *Local {
	return &Local{pool: pool, logger: logger, answered: map[uint64]*answer{}, staged: map[common.Hash]uint64{}}
}

// answer records block, a rich Sync block answered holding txs, in place of
// one answered at its height before, whose transactions return to the pool
// uncharged: its block was not committed, or no ticket would ask again.
func (l *Local) answer(block *types.Block, txs []*Held, rich *composepb.RichSyncBlock) {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := block.NumberU64()
	if old := l.answered[n]; old != nil {
		l.giveBack(old.txs)
	}
	l.drop(n)
	l.answered[n] = &answer{block: block.Hash(), txs: slices.Clone(txs), rich: rich}
}

// giveBack returns the transactions of txs still reserved to the pool,
// uncharged, and forgets the others, whose batch L1 settled: their nonces are
// spent. It returns how many of each.
func (l *Local) giveBack(txs []*Held) (requeued, spent int) {
	var back, gone []*Held
	for _, tx := range txs {
		if l.pool.Reserved(tx) {
			back = append(back, tx)
		} else {
			gone = append(gone, tx)
		}
	}
	if len(back) > 0 {
		l.pool.PushFront(back)
	}
	if len(gone) > 0 {
		l.pool.Forget(gone)
	}
	return len(back), len(gone)
}

// drop forgets the block answered at height n.
func (l *Local) drop(n uint64) {
	delete(l.answered, n)
	maps.DeleteFunc(l.staged, func(_ common.Hash, h uint64) bool { return h == n })
}

// Outcome applies o to the transactions of the block it names: Staged keeps
// them in flight for the batch's dispositions; any other outcome returns
// them to the pool, charged or with a culprit's nonce chain evicted as o
// says.
func (l *Local) Outcome(o *composepb.Outcome) {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := o.GetBlock().GetNumber()
	a := l.answered[n]
	if a == nil || a.block != common.BytesToHash(o.GetBlock().GetHash()) {
		l.logger.Error("[eez] outcome for a rich Sync block this composer does not hold, not applied", "event", "eez.composer.outcome.refused",
			"ticket", o.GetTicketId(), "number", n, "hash", common.BytesToHash(o.GetBlock().GetHash()))
		return
	}
	l.logger.Info("[eez] sequencer's outcome for the rich Sync block applied", "event", "eez.composer.outcome.applied",
		"ticket", o.GetTicketId(), "number", n, "hash", a.block, "outcome", outcomeName(o))
	txs := a.txs
	switch k := o.GetKind().(type) {
	case *composepb.Outcome_Staged:
		// The Sync block holding them commits next: replaced, it hands them
		// back to the rollup's pool.
		l.staged[common.BytesToHash(k.Staged)] = n
		l.pool.Composed(a.txs, n)
		return
	case *composepb.Outcome_NotPosted:
	case *composepb.Outcome_BlockRefused:
		txs = charge(l.pool, l.logger, txs)
	case *composepb.Outcome_ProverFailed:
		if k.ProverFailed.GetChargeAttempt() {
			txs = charge(l.pool, l.logger, txs)
		}
	case *composepb.Outcome_Rejected:
		culprit := common.BytesToHash(k.Rejected.GetCulprit())
		if i := slices.IndexFunc(txs, func(tx *Held) bool { return tx.Hash == culprit }); i >= 0 {
			txs = eject(l.pool, l.logger, txs, txs[i])
		} else {
			txs = charge(l.pool, l.logger, txs)
		}
	default:
		return
	}
	l.drop(n)
	if len(txs) > 0 {
		l.pool.PushFront(txs)
	}
}

// release gives back the transactions of the block answered with rich while
// it awaits its outcome, and forgets the block. A later answer of the same
// block, as after a sequencer restart, is another answer and stays.
func (l *Local) release(rich *composepb.RichSyncBlock) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for n, a := range l.answered {
		if a.rich == rich && rich != nil && !l.isStaged(n) {
			l.giveBack(a.txs)
			l.drop(n)
			return
		}
	}
}

// releaseUnstaged gives back the transactions of every block answered and
// awaiting its outcome, and forgets those blocks.
func (l *Local) releaseUnstaged() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, n := range slices.Sorted(maps.Keys(l.answered)) {
		if !l.isStaged(n) {
			l.giveBack(l.answered[n].txs)
			l.drop(n)
		}
	}
}

// isStaged reports whether the block answered at height n is staged.
func (l *Local) isStaged(n uint64) bool {
	for _, h := range l.staged {
		if h == n {
			return true
		}
	}
	return false
}

// pending reports whether a block answered awaits its outcome.
func (l *Local) pending() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.answered) > len(l.staged)
}

// requeue returns the held transactions every block answered, staged or
// not, still reserves to the pool uncharged, oldest first, forgets those of
// batches L1 settled, and forgets the blocks.
func (l *Local) requeue() (blocks, txs, spent int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var all []*Held
	for _, n := range slices.Sorted(maps.Keys(l.answered)) {
		all = append(all, l.answered[n].txs...)
	}
	blocks = len(l.answered)
	clear(l.answered)
	clear(l.staged)
	txs, spent = l.giveBack(all)
	return blocks, txs, spent
}

// outcomeName names o's kind in logs.
func outcomeName(o *composepb.Outcome) string {
	switch o.GetKind().(type) {
	case *composepb.Outcome_Staged:
		return "staged"
	case *composepb.Outcome_NotPosted:
		return "not_posted"
	case *composepb.Outcome_ProverFailed:
		return "prover_failed"
	case *composepb.Outcome_Rejected:
		return "rejected"
	case *composepb.Outcome_BlockRefused:
		return "block_refused"
	}
	return "unknown"
}

// Dispose applies the settlement's dispositions of the transactions of
// staged batches, each named by its postBatch.
func (l *Local) Dispose(d *composepb.Dispose) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, b := range d.GetDispositions() {
		l.dispose(b)
	}
}

func (l *Local) dispose(b *composepb.BatchDisposition) {
	id := common.BytesToHash(b.GetBatchId())
	n, ok := l.staged[id]
	a := l.answered[n]
	if !ok || a == nil {
		l.logger.Warn("[eez] disposition of a batch not staged here", "event", "eez.composer.dispose.unknown", "batch", id, "txs", len(b.GetTxs()))
		return
	}
	var released, rest, charged, excluded, forgotten []*Held
	disposed := map[*Held]bool{}
	for _, t := range b.GetTxs() {
		hash := common.BytesToHash(t.GetHash())
		i := slices.IndexFunc(a.txs, func(tx *Held) bool { return tx.Hash == hash })
		if i < 0 {
			continue
		}
		tx := a.txs[i]
		switch t.GetDisposition() {
		case composepb.TxDisposition_TX_DISPOSITION_RELEASE:
			released = append(released, tx)
			disposed[tx] = !b.GetKeepReleased()
		case composepb.TxDisposition_TX_DISPOSITION_CHARGE:
			charged = append(charged, tx)
			rest, disposed[tx] = append(rest, tx), true
		case composepb.TxDisposition_TX_DISPOSITION_EXCLUDE:
			excluded = append(excluded, tx)
			rest, disposed[tx] = append(rest, tx), true
		case composepb.TxDisposition_TX_DISPOSITION_REQUEUE:
			rest, disposed[tx] = append(rest, tx), true
		case composepb.TxDisposition_TX_DISPOSITION_FORGET:
			forgotten, disposed[tx] = append(forgotten, tx), true
		}
	}
	if len(released) > 0 {
		l.pool.Release(released)
	}
	if len(charged) > 0 {
		rest = charge(l.pool, l.logger, rest, charged...)
	}
	if len(excluded) > 0 {
		rest = exclude(l.pool, l.logger, rest, excluded)
	}
	if len(rest) > 0 {
		l.pool.PushFront(rest)
	}
	if len(forgotten) > 0 {
		l.pool.Forget(forgotten)
	}
	if a.txs = slices.DeleteFunc(a.txs, func(tx *Held) bool { return disposed[tx] }); len(a.txs) == 0 {
		l.drop(n)
	}
}

// maxAttempts is how many failed bundles a held transaction is carried in,
// maxExclusions how many that missed their target.
const (
	maxAttempts   = 3
	maxExclusions = 24
)

// eject evicts culprit, the transaction a batch was refused for, and the
// rest of its nonce chain, among txs, the batch's recovered transactions,
// and in pool. The others of txs are returned uncharged: the
// refusal is not theirs.
func eject(pool *HeldPool, logger log.Logger, txs []*Held, culprit *Held) []*Held {
	in := func(tx *Held) bool { return tx.chainKey() == culprit.chainKey() && tx.Nonce >= culprit.Nonce }
	rest := slices.DeleteFunc(slices.Clone(txs), in)
	logger.Error("[eez] held transaction evicted: its batch was refused for it", "event", "eez.composer.prover.poison_ejected",
		"hash", culprit.Hash, "sender", culprit.Sender, "direction", culprit.Direction, "nonce", culprit.Nonce, "retrying", len(rest))
	for _, tx := range txs {
		if tx != culprit && in(tx) {
			logger.Error("[eez] held transaction evicted behind a refused one", "event", "eez.composer.prover.poison_in_flight_evicted",
				"hash", tx.Hash, "sender", tx.Sender, "direction", tx.Direction, "nonce", tx.Nonce, "gapAt", culprit.Nonce)
		}
	}
	for _, tx := range pool.Evict(culprit.Sender, culprit.Direction, culprit.Nonce) {
		logger.Error("[eez] queued transaction evicted behind a refused one", "event", "eez.composer.prover.poison_queued_evicted",
			"hash", tx.Hash, "sender", tx.Sender, "direction", tx.Direction, "nonce", tx.Nonce, "gapAt", culprit.Nonce)
	}
	return rest
}

// charge counts a failed attempt against each of charged, by default all of
// txs, and returns those of txs left: one at maxAttempts is evicted from
// pool with the rest of its nonce chain.
func charge(pool *HeldPool, logger log.Logger, txs []*Held, charged ...*Held) []*Held {
	if len(charged) == 0 {
		charged = txs
	}
	var over []*Held
	for _, tx := range charged {
		if tx.Attempts++; tx.Attempts >= maxAttempts {
			over = append(over, tx)
		}
	}
	return evictChains(pool, logger, txs, over, "[eez] held transaction evicted after failed bundles", "eez.composer.recovery.poison_evicted")
}

// exclude counts an exclusion against each of excluded, among txs, and
// returns those of txs left: one at maxExclusions is evicted from pool with
// the rest of its nonce chain.
func exclude(pool *HeldPool, logger log.Logger, txs, excluded []*Held) []*Held {
	var over []*Held
	for _, tx := range excluded {
		if tx.Exclusions++; tx.Exclusions >= maxExclusions {
			over = append(over, tx)
		}
	}
	return evictChains(pool, logger, txs, over, "[eez] held transaction evicted after bundles that missed their target", "eez.composer.recovery.exclusions_exhausted")
}

// evictChains evicts each of roots with the rest of its nonce chain, among
// txs and in pool, logging msg and event, and returns those of txs left.
func evictChains(pool *HeldPool, logger log.Logger, txs, roots []*Held, msg, event string) []*Held {
	keep := txs[:0]
	for _, tx := range txs {
		if !slices.ContainsFunc(roots, func(r *Held) bool { return r.chainKey() == tx.chainKey() && tx.Nonce >= r.Nonce }) {
			keep = append(keep, tx)
		}
	}
	for _, r := range roots {
		evicted := pool.Evict(r.Sender, r.Direction, r.Nonce)
		logger.Error(msg, "event", event, "sender", r.Sender, "direction", r.Direction, "nonce", r.Nonce)
		if len(evicted) > 0 {
			logger.Error("[eez] held transactions evicted behind it", "event", "eez.composer.recovery.nonce_chain_evicted",
				"sender", r.Sender, "direction", r.Direction, "nonce", r.Nonce, "queued", len(evicted))
		}
	}
	return keep
}
