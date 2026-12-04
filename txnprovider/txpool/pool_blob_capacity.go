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

package txpool

import (
	"bytes"
	"math"
	"slices"

	"github.com/google/btree"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

func newBlobFeeIndex(compareFee func(a, b *metaTxn) int) *btree.BTreeG[*metaTxn] {
	return btree.NewG(32, func(a, b *metaTxn) bool {
		if cmp := compareFee(a, b); cmp != 0 {
			return cmp < 0
		}
		x, y := a.TxnSlot, b.TxnSlot
		if x.Nonce != y.Nonce {
			return x.Nonce > y.Nonce
		}
		return bytes.Compare(x.IDHash[:], y.IDHash[:]) < 0
	})
}

// Plan the whole eviction before changing the pool. The two indexes give the
// lowest fee caps along a sender's nonce chain for each fee market.
func (p *TxPool) blobRoom(txn *TxnSlot, previous *metaTxn, local bool, batch *blobAdmissions) ([]*metaTxn, txpoolcfg.DiscardReason) {
	count := uint64(len(txn.GetBlobHashes()))
	replaced := previous.blobCount()
	if !local && p.all.blobCount(txn.SenderID)-replaced+count > p.cfg.BlobSlots {
		return nil, txpoolcfg.BlobSlotsOverflow
	}
	used := p.totalBlobsInPool.Load() - replaced
	var held map[*metaTxn]bool
	if batch != nil {
		held = batch.held
		credit := batch.slots
		if held[previous] {
			credit -= replaced
		}
		used -= credit
	}
	return p.blobVictims(txn, used, held)
}

func (p *TxPool) blobVictims(txn *TxnSlot, used uint64, excluded map[*metaTxn]bool) (victims []*metaTxn, reason txpoolcfg.DiscardReason) {
	count, limit := uint64(len(txn.GetBlobHashes())), p.cfg.TotalBlobPoolLimit
	if count > limit {
		return nil, txpoolcfg.BlobPoolOverflow
	}
	if used <= limit-count {
		return nil, txpoolcfg.Success
	}
	baseFee, blobFee := p.pendingBaseFee.Load(), p.pendingBlobFee.Load()
	pays := func(slot *TxnSlot) bool { return coversTxnFees(slot, slot.GetGas(), baseFee, blobFee) }
	if !pays(txn) {
		return nil, txpoolcfg.BlobPoolOverflow
	}
	need := used - (limit - count)
	collect := func(mt *metaTxn) bool {
		if excluded[mt] || mt.TxnSlot.SenderID == txn.SenderID || slices.Contains(victims, mt) {
			return true
		}
		// A predecessor may have left the pool since this cap was indexed.
		if pays(mt.TxnSlot) && p.predecessorsMatch(mt.TxnSlot, pays) {
			return true
		}
		victims = append(victims, mt)
		need -= min(need, mt.blobCount())
		return need > 0
	}
	p.blobTxnsByFeeCap.Ascend(func(mt *metaTxn) bool {
		return mt.minFeeCap.LtUint64(baseFee) && collect(mt)
	})
	if need > 0 {
		p.blobTxnsByBlobFeeCap.Ascend(func(mt *metaTxn) bool {
			return mt.minBlobFeeCap < blobFee && collect(mt)
		})
	}
	if need != 0 {
		return nil, txpoolcfg.BlobPoolOverflow
	}
	return victims, txpoolcfg.Success
}

func (mt *metaTxn) blobCount() uint64 {
	if mt == nil {
		return 0
	}
	return uint64(len(mt.TxnSlot.GetBlobHashes()))
}

// Until the batch is ranked, both newcomers and their potential victims can
// release space. Keep their sidecars and indexes until admission is final.
type blobAdmissions struct {
	held       map[*metaTxn]bool
	slots      uint64
	contenders []*metaTxn
}

func (b *blobAdmissions) reserve(mt, previous *metaTxn, victims []*metaTxn) {
	if len(victims) != 0 && b.held == nil {
		b.held = make(map[*metaTxn]bool)
	}
	if b.held == nil {
		return
	}
	if b.held[previous] {
		delete(b.held, previous)
		b.slots -= previous.blobCount()
	}
	for _, victim := range victims {
		b.held[victim] = true
		b.slots += victim.blobCount()
	}
	b.held[mt] = true
	b.slots += mt.blobCount()
	b.contenders = append(b.contenders, mt)
}

func (p *TxPool) discardBlobOverflow(mt *metaTxn) {
	p.removeFromSubPool(mt, "blob pool overflow")
	p.discardLocked(mt, txpoolcfg.BlobPoolOverflow)
	p.accountsToRefresh[p.senders.senderID2Addr[mt.TxnSlot.SenderID]] = struct{}{}
}

func (p *TxPool) trimPending(b *blobAdmissions) bool {
	// A contender must fit both limits before its pending slot costs another transaction.
	checkBlobs := b != nil && len(b.contenders) != 0 && p.totalBlobsInPool.Load() > p.cfg.TotalBlobPoolLimit
	var overflow []*metaTxn
	for p.pending.Len() > p.pending.limit {
		mt := p.pending.PopWorst()
		if checkBlobs {
			overflow = append(overflow, mt)
		} else {
			p.discardPendingOverflow(mt)
		}
	}
	if len(overflow) != 0 {
		_, rejected := p.planBlobEvictions(b, overflow)
		if len(rejected) != 0 {
			for _, mt := range overflow {
				p.pending.Add(mt, p.logger)
			}
			for _, mt := range rejected {
				p.discardBlobOverflow(mt)
			}
			return false
		}
		for _, mt := range overflow {
			p.discardPendingOverflow(mt)
		}
	}
	return true
}

func (p *TxPool) discardPendingOverflow(mt *metaTxn) {
	p.discardLocked(mt, txpoolcfg.PendingPoolOverflow)
	senderID := mt.TxnSlot.SenderID
	if !mt.keyedNonce && p.all.blobCount(senderID) != 0 {
		p.accountsToRefresh[p.senders.senderID2Addr[senderID]] = struct{}{}
	}
}

func (p *TxPool) planBlobEvictions(b *blobAdmissions, pendingOverflow []*metaTxn) (victims, rejected []*metaTxn) {
	used := p.totalBlobsInPool.Load()
	excluded := b.held
	clear(excluded)
	for _, mt := range pendingOverflow {
		excluded[mt] = true
		used -= mt.blobCount()
	}
	if used <= p.cfg.TotalBlobPoolLimit {
		return nil, nil
	}
	// Charge surviving newcomers in submission order. Later entries cannot
	// supply eviction credit before their own blobs count toward the limit.
	active := make([]*metaTxn, 0, len(b.contenders))
	for _, mt := range b.contenders {
		if mt.discardReason == txpoolcfg.NotSet && !excluded[mt] {
			active = append(active, mt)
			excluded[mt] = true
			used -= mt.blobCount()
		}
	}
	for _, mt := range active {
		delete(excluded, mt)
		toEvict, reason := p.blobVictims(mt.TxnSlot, used, excluded)
		if reason != txpoolcfg.Success || (len(toEvict) != 0 && mt.currentSubPool != PendingSubPool) {
			excluded[mt] = true
			rejected = append(rejected, mt)
			continue
		}
		for _, victim := range toEvict {
			excluded[victim] = true
			used -= victim.blobCount()
		}
		victims = append(victims, toEvict...)
		used += mt.blobCount()
	}
	return victims, rejected
}

// A state read can fail partway through admission. Release provisional slots
// before unlocking even when the pool could not finish promotion.
func (p *TxPool) cancelBlobAdmissions(b *blobAdmissions) {
	for i := len(b.contenders) - 1; i >= 0 && p.totalBlobsInPool.Load() > p.cfg.TotalBlobPoolLimit; i-- {
		if mt := b.contenders[i]; mt.discardReason == txpoolcfg.NotSet {
			p.discardBlobOverflow(mt)
		}
	}
}

func (mt *metaTxn) chainFeeCaps(prevFee *uint256.Int, prevBlobFee, gasLimit, blobFee uint64) (*uint256.Int, uint64) {
	var fee *uint256.Int
	if frame, ok := mt.TxnSlot.Txn.(*types.FrameTransaction); ok {
		fee = frame.Fees.ExecutionFeeCap(gasLimit, frame.GetBlobGas(), uint256.NewInt(blobFee))
	} else {
		fee = mt.TxnSlot.GetFeeCap()
	}
	if mt.keyedNonce {
		return fee, blobFeeCap(mt.TxnSlot, math.MaxUint64)
	}
	if prevFee != nil && prevFee.Lt(fee) {
		fee = prevFee
	}
	return fee, blobFeeCap(mt.TxnSlot, prevBlobFee)
}

func (p *TxPool) indexSenderBlobs(senderID uint64, added *metaTxn) {
	var feeCap *uint256.Int
	blobCap, blobFee := uint64(math.MaxUint64), p.pendingBlobFee.Load()
	remaining := p.all.blobCount(senderID)
	if remaining == 0 {
		return
	}
	p.all.ascend(senderID, func(mt *metaTxn) bool {
		feeCap, blobCap = mt.chainFeeCaps(feeCap, blobCap, mt.TxnSlot.GetGas(), blobFee)
		if mt.TxnSlot.HasBlobs() {
			if mt == added {
				mt.minFeeCap, mt.minBlobFeeCap = *feeCap, blobCap
				p.blobTxnsByFeeCap.ReplaceOrInsert(mt)
				p.blobTxnsByBlobFeeCap.ReplaceOrInsert(mt)
			} else {
				p.setChainFeeCaps(mt, feeCap, blobCap)
			}
			remaining -= uint64(len(mt.TxnSlot.GetBlobHashes()))
		}
		return remaining != 0
	})
}

func (p *TxPool) predecessorsMatch(txn *TxnSlot, match func(*TxnSlot) bool) bool {
	ok := true
	if !txn.hasKeyedNonce() {
		p.all.ascend(txn.SenderID, func(prev *metaTxn) bool {
			if prev.keyedNonce || prev.TxnSlot.Nonce >= txn.Nonce {
				return false
			}
			ok = match(prev.TxnSlot)
			return ok
		})
	}
	return ok
}

func (p *TxPool) setChainFeeCaps(mt *metaTxn, feeCap *uint256.Int, blobCap uint64) {
	if !mt.TxnSlot.HasBlobs() {
		mt.minFeeCap, mt.minBlobFeeCap = *feeCap, blobCap
		return
	}
	if mt.minFeeCap != *feeCap {
		p.blobTxnsByFeeCap.Delete(mt)
		mt.minFeeCap = *feeCap
		p.blobTxnsByFeeCap.ReplaceOrInsert(mt)
	}
	if mt.minBlobFeeCap != blobCap {
		p.blobTxnsByBlobFeeCap.Delete(mt)
		mt.minBlobFeeCap = blobCap
		p.blobTxnsByBlobFeeCap.ReplaceOrInsert(mt)
	}
}

// Only an executable nonce chain may displace another sender. Earlier entries
// in the same batch may still be waiting for their sub-pool markers.
func (p *TxPool) checkBlobSender(txn *TxnSlot, previous *metaTxn, displaces bool, view kvcache.CacheView) (txpoolcfg.DiscardReason, error) {
	if displaces && txn.TxType() == FrameTxnType && txn.frameValidation == nil {
		return txpoolcfg.BlobPoolOverflow, nil
	}
	nonce, balance, codeHash, err := p.senders.info(view, txn.SenderID)
	if err != nil {
		return txpoolcfg.ErrGetSenderInfo, err
	}
	if txn.hasKeyedNonce() {
		if displaces && !codeHash.IsEmpty() {
			if _, hasAccountNonce := p.all.nonce(txn.SenderID); hasAccountNonce {
				return txpoolcfg.DelegatedTxnLimit, nil
			}
		}
		return txpoolcfg.NotSet, nil
	}
	if !p.blobChainFunded(txn, previous, balance) {
		return txpoolcfg.InsufficientFunds, nil
	}
	if !displaces {
		return txpoolcfg.NotSet, nil
	}
	if (!codeHash.IsEmpty() && nonce != txn.Nonce) ||
		(p.hasParkedLegacyFrame(txn.SenderID) && p.all.senderIDFrameTxn[txn.SenderID] != previous) {
		return txpoolcfg.BlobPoolOverflow, nil
	}
	baseFee, blobFee := p.pendingBaseFee.Load(), p.pendingBlobFee.Load()
	valid := p.predecessorsMatch(txn, func(slot *TxnSlot) bool {
		if slot.Nonce != nonce || (slot.TxType() == FrameTxnType && slot.frameValidation == nil) {
			return false
		}
		limits, err := protocol.TransactionGasLimits(slot.Txn, p.isAmsterdam())
		nonce++
		return err == nil && max(limits.Execution, limits.State) <= p.blockGasLimit.Load() && coversTxnFees(slot, limits.Total(), baseFee, blobFee)
	})
	if !valid || nonce != txn.Nonce {
		return txpoolcfg.BlobPoolOverflow, nil
	}
	return txpoolcfg.NotSet, nil
}

func (p *TxPool) blobChainFunded(txn *TxnSlot, previous *metaTxn, balance uint256.Int) bool {
	sender := p.senders.senderID2Addr[txn.SenderID]
	reserved := p.frameReservations[sender].cost
	if previous != nil && previous.TxnSlot.frameValidation != nil && previous.TxnSlot.frameValidation.Payer == sender {
		reserved.Sub(&reserved, frameMaxFee(previous.TxnSlot))
	}
	if txn.frameValidation != nil && txn.frameValidation.Payer == sender {
		reserved.Add(&reserved, frameMaxFee(txn))
	}
	if balance.Lt(&reserved) {
		return false
	}
	balance.Sub(&balance, &reserved)
	spend := func(slot *TxnSlot) bool {
		cost := requiredBalance(slot)
		if balance.Lt(cost) {
			return false
		}
		balance.Sub(&balance, cost)
		return true
	}
	return spend(txn) && p.predecessorsMatch(txn, spend)
}
