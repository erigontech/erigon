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
	"slices"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/seqsig"
)

// maxAttempts is how many failures a held transaction is charged before it
// is evicted, maxExclusions how many bundles that missed their target.
const (
	maxAttempts   = 3
	maxExclusions = 24
)

// charge counts a failure about block, which does not stay on the chain as
// built, against each held transaction of hashes: an exclusion, or else an
// attempt. One built into another block since is not charged; one at its
// bound is evicted with the later nonces of its chain. It returns how many
// stay held, charged, and how many were evicted.
func charge(pool *HeldPool, logger log.Logger, hashes []common.Hash, block seqsig.BlockID, exclusion bool) (charged, evicted int) {
	gone := map[common.Hash]bool{}
	unknown := 0
	for _, hash := range hashes {
		tx, other := pool.Charge(hash, block, exclusion)
		switch {
		case tx == nil:
			// One gone was evicted behind another of hashes.
			if !gone[hash] {
				unknown++
			}
			continue
		case other != nil:
			logger.Info("[eez] held transaction not charged: it is built into another block since", "event", "eez.composer.recovery.charge_skipped",
				"hash", hash, "charged", block.Number, "chargedHash", block.Hash, "block", other.Number, "blockHash", other.Hash)
			continue
		case tx.Attempts < maxAttempts && tx.Exclusions < maxExclusions:
			charged++
			continue
		}
		gap := pool.Evict(hash, &block)
		reason := "attempts"
		if exclusion {
			reason = "exclusions"
		}
		evictedFor(reason, "behind_evicted", hash, gap)
		for _, e := range gap {
			event, msg := "eez.composer.recovery.poison_evicted", "[eez] held transaction evicted after failed attempts"
			switch {
			case e.Hash != hash:
				event, msg = "eez.composer.recovery.nonce_chain_evicted", "[eez] held transaction evicted behind an evicted nonce"
			case exclusion:
				event, msg = "eez.composer.recovery.exclusion_evicted", "[eez] held transaction evicted after bundles that missed their target"
			}
			logger.Error(msg, "event", event, "hash", e.Hash, "sender", e.Sender, "direction", e.Direction, "nonce", e.Nonce,
				"gapAt", tx.Nonce, "attempts", e.Attempts, "exclusions", e.Exclusions)
			gone[e.Hash] = true
			evicted++
		}
	}
	if unknown > 0 {
		logger.Warn("[eez] charged transactions are not held here", "event", "eez.composer.recovery.unknown_txs",
			"block", block.Number, "blockHash", block.Hash, "unknown", unknown)
	}
	return charged, evicted
}

// blockID reads the block r names.
func blockID(r *composepb.BlockRef) seqsig.BlockID {
	return seqsig.BlockID{Number: r.GetNumber(), Hash: common.BytesToHash(r.GetHash())}
}

// Outcome charges the held transactions built into the rich Sync block o
// names for what became of it. A rejection naming one of them evicts it with
// the later nonces of its chain and charges the others nothing.
func (c *Composer) Outcome(o *composepb.Outcome) {
	block := blockID(o.GetBlock())
	txs := c.x.Pool.BuiltInto(block)
	var outcome string
	var all bool
	var evicted []*Held
	switch k := o.GetKind().(type) {
	case *composepb.Outcome_BlockRefused:
		outcome, all = "block_refused", true
	case *composepb.Outcome_ProverFailed:
		outcome, all = "prover_failed", k.ProverFailed.GetChargeAttempt()
	case *composepb.Outcome_Rejected:
		outcome, all = "rejected", true
		culprit := common.BytesToHash(k.Rejected.GetCulprit())
		if i := slices.IndexFunc(txs, func(tx *Held) bool { return tx.Hash == culprit }); i >= 0 {
			all = false
			evicted = c.x.Pool.Evict(culprit, &block)
			evictedFor("refused", "behind_refused", culprit, evicted)
			for _, e := range evicted {
				c.logger.Error("[eez] held transaction evicted: the provers refused its block for it, or it follows that nonce", "event", "eez.composer.prover.poison_evicted",
					"hash", e.Hash, "sender", e.Sender, "direction", e.Direction, "nonce", e.Nonce, "gapAt", txs[i].Nonce)
			}
		}
	default:
		return
	}
	charged, gone := 0, len(evicted)
	if all {
		charged, gone = charge(c.x.Pool, c.logger, hashesOf(txs), block, false)
	}
	c.logger.Info("[eez] sequencer's outcome for the rich Sync block applied", "event", "eez.composer.outcome.applied",
		"ticket", o.GetTicketId(), "number", block.Number, "hash", block.Hash, "outcome", outcome, "held", len(txs), "charged", charged, "evicted", gone)
}

// Dispose charges the held transactions of batches that failed on L1 or were
// not included as d says, each about its batch's Sync block.
func (c *Composer) Dispose(d *composepb.Dispose) {
	for _, b := range d.GetDispositions() {
		var attempts, exclusions []common.Hash
		for _, tx := range b.GetTxs() {
			switch hash := common.BytesToHash(tx.GetHash()); tx.GetDisposition() {
			case composepb.TxDisposition_TX_DISPOSITION_CHARGE:
				attempts = append(attempts, hash)
			case composepb.TxDisposition_TX_DISPOSITION_EXCLUDE:
				exclusions = append(exclusions, hash)
			}
		}
		if len(attempts)+len(exclusions) == 0 {
			continue
		}
		block := blockID(b.GetBlock())
		charged, evicted := charge(c.x.Pool, c.logger, attempts, block, false)
		excluded, gone := charge(c.x.Pool, c.logger, exclusions, block, true)
		c.logger.Info("[eez] held transactions charged for their batch", "event", "eez.composer.recovery.charged",
			"batch", common.BytesToHash(b.GetBatchId()), "number", block.Number, "hash", block.Hash, "charged", charged, "excluded", excluded, "evicted", evicted+gone)
	}
}

// hashesOf returns the hashes of txs.
func hashesOf(txs []*Held) []common.Hash {
	out := make([]common.Hash, len(txs))
	for i, tx := range txs {
		out[i] = tx.Hash
	}
	return out
}
