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
	"slices"

	"github.com/google/btree"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/execution/protocol"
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
func (p *TxPool) blobRoom(txn *TxnSlot, previous *metaTxn, local bool) (victims []*metaTxn, reason txpoolcfg.DiscardReason) {
	count, limit := uint64(len(txn.GetBlobHashes())), p.cfg.TotalBlobPoolLimit
	var replaced uint64
	if previous != nil {
		replaced = uint64(len(previous.TxnSlot.GetBlobHashes()))
	}
	if !local && p.all.blobCount(txn.SenderID)-replaced+count > p.cfg.BlobSlots {
		return nil, txpoolcfg.BlobSlotsOverflow
	}
	if count > limit {
		return nil, txpoolcfg.BlobPoolOverflow
	}
	used := p.totalBlobsInPool.Load() - replaced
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
		if mt == previous || slices.Contains(victims, mt) {
			return true
		}
		// A replacement earlier in this batch may have raised an inherited cap
		// before the sender's ordering fields are refreshed.
		if pays(mt.TxnSlot) && p.predecessorsMatch(mt.TxnSlot, pays) {
			return true
		}
		victims = append(victims, mt)
		need -= min(need, uint64(len(mt.TxnSlot.GetBlobHashes())))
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

// A bid can displace other senders only if its whole nonce prefix can execute.
// Earlier entries in this batch may not have received their sub-pool markers yet.
func (p *TxPool) canDisplaceBlobs(mt, previous *metaTxn, view kvcache.CacheView) (bool, error) {
	txn := mt.TxnSlot
	if txn.TxType() == FrameTxnType && txn.frameValidation == nil {
		return false, nil
	}
	if mt.keyedNonce {
		return true, nil
	}
	if p.hasParkedLegacyFrame(txn.SenderID) && p.all.senderIDFrameTxn[txn.SenderID] != previous {
		return false, nil
	}
	nonce, balance, codeHash, err := p.senders.info(view, txn.SenderID)
	if err != nil {
		return false, err
	}
	if !codeHash.IsEmpty() && nonce != txn.Nonce {
		return false, nil
	}
	sender := p.senders.senderID2Addr[txn.SenderID]
	reserved := p.frameReservations[sender].cost
	if previous != nil && previous.TxnSlot.frameValidation != nil && previous.TxnSlot.frameValidation.Payer == sender {
		reserved.Sub(&reserved, frameMaxFee(previous.TxnSlot))
	}
	if txn.frameValidation != nil && txn.frameValidation.Payer == sender {
		reserved.Add(&reserved, frameMaxFee(txn))
	}
	if balance.Lt(&reserved) {
		return false, nil
	}
	balance.Sub(&balance, &reserved)
	baseFee, blobFee := p.pendingBaseFee.Load(), p.pendingBlobFee.Load()
	valid := p.predecessorsMatch(txn, func(slot *TxnSlot) bool {
		if slot.Nonce != nonce || !coversTxnFees(slot, slot.GetGas(), baseFee, blobFee) {
			return false
		}
		if slot.TxType() == FrameTxnType && slot.frameValidation == nil {
			return false
		}
		limits, err := protocol.TransactionGasLimits(slot.Txn, p.isAmsterdam())
		if err != nil || max(limits.Execution, limits.State) > p.blockGasLimit.Load() {
			return false
		}
		cost := requiredBalance(slot)
		if balance.Lt(cost) {
			return false
		}
		balance.Sub(&balance, cost)
		nonce++
		return true
	})
	return valid && nonce == txn.Nonce && !balance.Lt(requiredBalance(txn)), nil
}
