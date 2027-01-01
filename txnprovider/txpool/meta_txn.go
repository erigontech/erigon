// Copyright 2024 The Erigon Authors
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
	"encoding/binary"
	"math"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

// blobFeeCap returns min(capSoFar, the txn's blob fee cap), or capSoFar for a txn without blobs.
func blobFeeCap(slot *TxnSlot, capSoFar uint64) uint64 {
	if !slot.HasBlobs() {
		return capSoFar
	}
	if c := slot.GetBlobFeeCap(); c.LtUint64(capSoFar) {
		return c.Uint64()
	}
	return capSoFar
}

func newMetaTxn(slot *TxnSlot, isLocal bool, timestamp uint64) *metaTxn {
	mt := &metaTxn{TxnSlot: slot, worstIndex: -1, bestIndex: -1, timestamp: timestamp}
	mt.minBlobFeeCap = math.MaxUint64 // set in onSenderStateChange
	if isLocal {
		mt.subPool = IsLocal
	}
	return mt
}

// metaTxn holds transaction and some metadata
type metaTxn struct {
	TxnSlot                   *TxnSlot
	minFeeCap                 uint256.Int
	minBlobFeeCap             uint64 // lowest blob fee cap up to this txn in its sender's nonce chain; set in onSenderStateChange
	nonceDistance             uint64 // how far their nonces are from the state's nonce for the sender
	cumulativeBalanceDistance uint64 // how far their cumulativeRequiredBalance are from the state's balance for the sender
	minTip                    uint64
	minExpiry                 uint64 // nearest frame deadline up to this txn in its sender's nonce chain; MaxUint64 if none
	followsRemote             bool   // a lower-nonce txn of the same sender is remote
	bestIndex                 int
	worstIndex                int
	timestamp                 uint64 // when it was added to pool
	subPool                   SubPoolMarker
	currentSubPool            SubPoolType
	announced                 bool // has entered pending once; a later return is not announced
	discardReason             txpoolcfg.DiscardReason
	minedBlockNum             uint64
}

// effectiveTip computes min(feeCap - baseFee, tip), or zero if feeCap < baseFee.
func effectiveTip(minFeeCap, pendingBaseFee *uint256.Int, minTip uint64) uint256.Int {
	if minFeeCap.Cmp(pendingBaseFee) < 0 {
		return uint256.Int{}
	}
	var diff uint256.Int
	diff.Sub(minFeeCap, pendingBaseFee)
	tip := uint256.NewInt(minTip)
	if diff.Cmp(tip) <= 0 {
		return diff
	}
	return *tip
}

// Returns true if the txn "mt" is better than the parameter txn "than"
// it first compares the subpool markers of the two meta txns, then,
// (since they have the same subpool marker, and thus same pool)
// depending on the pool - pending (P), basefee (B), queued (Q) -
// it compares the effective tip (for P), minFeeCap (for B), nonceDistance
// (for P, B, Q) and cumulative balance distance (for P, Q)
func (mt *metaTxn) better(than *metaTxn, pendingBaseFee uint256.Int) bool {
	subPool := mt.subPool
	thanSubPool := than.subPool
	if mt.minFeeCap.Cmp(&pendingBaseFee) >= 0 {
		subPool |= EnoughFeeCapBlock
	}
	if than.minFeeCap.Cmp(&pendingBaseFee) >= 0 {
		thanSubPool |= EnoughFeeCapBlock
	}
	if mt.followsRemote {
		subPool &^= IsLocal
	}
	if than.followsRemote {
		thanSubPool &^= IsLocal
	}
	if subPool != thanSubPool {
		return subPool > thanSubPool
	}

	switch mt.currentSubPool {
	case PendingSubPool:
		mtTip := effectiveTip(&mt.minFeeCap, &pendingBaseFee, mt.minTip)
		thanTip := effectiveTip(&than.minFeeCap, &pendingBaseFee, than.minTip)
		if mtTip.Cmp(&thanTip) != 0 {
			return mtTip.Cmp(&thanTip) > 0
		}
		// Compare nonce and cumulative balance. Just as a side note, it doesn't
		// matter if they're from same sender or not because we're comparing
		// nonce distance of the sender from state's nonce and not the actual
		// value of nonce.
		if mt.nonceDistance != than.nonceDistance {
			return mt.nonceDistance < than.nonceDistance
		}
		if mt.cumulativeBalanceDistance != than.cumulativeBalanceDistance {
			return mt.cumulativeBalanceDistance < than.cumulativeBalanceDistance
		}
	case BaseFeeSubPool:
		if mt.minFeeCap.Cmp(&than.minFeeCap) != 0 {
			return mt.minFeeCap.Cmp(&than.minFeeCap) > 0
		}
		// A sender's later nonce has at most the earlier nonce's minFeeCap, so on a tie the earlier nonce
		// must come first.
		if mt.nonceDistance != than.nonceDistance {
			return mt.nonceDistance < than.nonceDistance
		}
	case QueuedSubPool:
		if mt.nonceDistance != than.nonceDistance {
			return mt.nonceDistance < than.nonceDistance
		}
		if mt.cumulativeBalanceDistance != than.cumulativeBalanceDistance {
			return mt.cumulativeBalanceDistance < than.cumulativeBalanceDistance
		}
	}
	return mt.timestamp < than.timestamp
}

// frameExpiry returns the signed deadline of a frame transaction, or MaxUint64
// for a transaction that never expires.
func frameExpiry(slot *TxnSlot) uint64 {
	if frame, ok := slot.Txn.(*types.FrameTransaction); ok {
		if expiry := frame.ExpiryFrame(); expiry != nil {
			return binary.BigEndian.Uint64(expiry.Data)
		}
	}
	return math.MaxUint64
}

// A deadline counts for eviction only within this many slots of the pending block.
// A later one says little about the remaining value of a transaction.
const frameExpiryWindowSlots = 2

// closeExpiry returns minExpiry, or MaxUint64 when it is after expiryHorizon.
func (mt *metaTxn) closeExpiry(expiryHorizon uint64) uint64 {
	if mt.minExpiry > expiryHorizon {
		return math.MaxUint64
	}
	return mt.minExpiry
}

// worse orders transactions for eviction: first those less eligible at the current
// head, then the nearest close expiry, then the sub-pool's fee and nonce order.
func (mt *metaTxn) worse(than *metaTxn, pendingBaseFee uint256.Int, expiryHorizon uint64) bool {
	subPool := mt.subPool
	thanSubPool := than.subPool
	if mt.minFeeCap.Cmp(&pendingBaseFee) >= 0 {
		subPool |= EnoughFeeCapBlock
	}
	if than.minFeeCap.Cmp(&pendingBaseFee) >= 0 {
		thanSubPool |= EnoughFeeCapBlock
	}
	if subPool != thanSubPool {
		return subPool < thanSubPool
	}
	if expiry, thanExpiry := mt.closeExpiry(expiryHorizon), than.closeExpiry(expiryHorizon); expiry != thanExpiry {
		return expiry < thanExpiry
	}

	switch mt.currentSubPool {
	case 0, PendingSubPool:
		// Parked frames have no sub-pool. Keep pending fee ordering while their
		// eligibility markers qualify, even though they cannot be selected yet.
		if mt.currentSubPool == PendingSubPool || subPool >= BaseFeePoolBits+EnoughFeeCapBlock {
			mtTip := effectiveTip(&mt.minFeeCap, &pendingBaseFee, mt.minTip)
			thanTip := effectiveTip(&than.minFeeCap, &pendingBaseFee, than.minTip)
			if mtTip != thanTip {
				return mtTip.Lt(&thanTip)
			}
		}
		if (mt.currentSubPool == PendingSubPool || subPool >= BaseFeePoolBits) && mt.minFeeCap != than.minFeeCap {
			return mt.minFeeCap.Lt(&than.minFeeCap)
		}
		if mt.nonceDistance != than.nonceDistance {
			return mt.nonceDistance > than.nonceDistance
		}
		if mt.cumulativeBalanceDistance != than.cumulativeBalanceDistance {
			return mt.cumulativeBalanceDistance > than.cumulativeBalanceDistance
		}
	case BaseFeeSubPool:
		if mt.minFeeCap != than.minFeeCap {
			return mt.minFeeCap.Lt(&than.minFeeCap)
		}
		fallthrough
	case QueuedSubPool:
		if mt.nonceDistance != than.nonceDistance {
			return mt.nonceDistance > than.nonceDistance
		}
		if mt.cumulativeBalanceDistance != than.cumulativeBalanceDistance {
			return mt.cumulativeBalanceDistance > than.cumulativeBalanceDistance
		}
	}
	return mt.timestamp > than.timestamp
}

// SortByNonceLess orders transactions by sender and account nonce.
func SortByNonceLess(a, b *metaTxn) bool {
	if a.TxnSlot.SenderID != b.TxnSlot.SenderID {
		return a.TxnSlot.SenderID < b.TxnSlot.SenderID
	}
	return a.TxnSlot.Nonce < b.TxnSlot.Nonce
}
