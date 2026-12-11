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
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common/u256"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

type replacementDecision struct {
	reason      txpoolcfg.DiscardReason
	rebroadcast bool
}

// checkReplacement requires the pool lock and leaves pool state unchanged.
// Before insertion, senderCountDelta accounts for slots earlier inputs may add or will evict.
func (p *TxPool) checkReplacement(newTxn *TxnSlot, isLocal bool, previous *metaTxn, senderCountDelta int) replacementDecision {
	oldTxn := previous.TxnSlot
	if newTxn.TxType() == FrameTxnType || oldTxn.TxType() == FrameTxnType {
		if reason := validateFrameReplacement(oldTxn, newTxn, p.cfg.PriceBump, p.cfg.BlobPriceBump); reason != txpoolcfg.Success {
			return replacementDecision{reason: reason}
		}
	}
	if oldTxn.HasBlobs() && !newTxn.HasBlobs() {
		return replacementDecision{reason: txpoolcfg.BlobTxReplace}
	}
	if newTxn.TxType() == FrameTxnType && oldTxn.TxType() == FrameTxnType {
		// Frame replacements compare total budgets, not derived per-gas caps.
		return replacementDecision{}
	}
	priceBump := p.cfg.PriceBump

	if newTxn.HasBlobs() {
		// Blob txn threshold checks for replace txn
		if newTxn.TxType() != FrameTxnType {
			priceBump = p.cfg.BlobPriceBump
		}
		blobFeeThreshold, overflow := (&uint256.Int{}).MulDivOverflow(
			oldTxn.GetBlobFeeCap(),
			uint256.NewInt(100+p.cfg.BlobPriceBump),
			uint256.NewInt(100),
		)
		if newTxn.GetBlobFeeCap().Lt(blobFeeThreshold) && !overflow {
			return replacementDecision{reason: txpoolcfg.ReplaceUnderpriced}
		}
	}

	// Regular txn threshold checks
	tipThreshold := uint256.NewInt(0)
	tipThreshold = tipThreshold.Mul(oldTxn.GetTipCap(), uint256.NewInt(100+priceBump))
	tipThreshold.Div(tipThreshold, &u256.N100)
	feecapThreshold := uint256.NewInt(0)
	feecapThreshold.Mul(oldTxn.GetFeeCap(), uint256.NewInt(100+priceBump))
	feecapThreshold.Div(feecapThreshold, &u256.N100)

	if newTxn.GetValue().Cmp(oldTxn.GetValue()) > 0 {
		// To limit overdrafts, scale the required tip by the sender's pool count at
		// insertion. During precheck only the pooled entry has a reliable sender ID.
		senderCount := p.all.count(oldTxn.SenderID) + senderCountDelta
		tipThreshold.Mul(tipThreshold, uint256.NewInt(uint64(senderCount)))
	}
	if newTxn.GetTipCap().Cmp(tipThreshold) < 0 || newTxn.GetFeeCap().Cmp(feecapThreshold) < 0 {
		rebroadcast := isLocal && (previous.currentSubPool == PendingSubPool || previous.currentSubPool == BaseFeeSubPool)
		return replacementDecision{
			reason:      txpoolcfg.NotReplaced,
			rebroadcast: rebroadcast,
		}
	}
	return replacementDecision{}
}

// validateFrameReplacement checks replacements involving at least one frame.
// Fees must increase even when the configured percentage would round down to no increase.
func validateFrameReplacement(previous, replacement *TxnSlot, priceBump, blobPriceBump uint64) txpoolcfg.DiscardReason {
	oldFrame, oldIsFrame := previous.Txn.(*types.FrameTransaction)
	newFrame, newIsFrame := replacement.Txn.(*types.FrameTransaction)
	bothHaveBlobs := previous.HasBlobs() && replacement.HasBlobs()
	var oldCap, newCap *uint256.Int
	switch {
	case oldIsFrame && newIsFrame:
		oldCap, newCap = &oldFrame.Fees.MaxFee, &newFrame.Fees.MaxFee
	case bothHaveBlobs:
		// Comparing a frame's budget with each type-3 fee cap separately would
		// count the same wei toward both the execution and blob fee bumps.
		return txpoolcfg.BlobReplacementTypeMismatch
	default:
		oldCap, newCap = previous.GetFeeCap(), replacement.GetFeeCap()
	}
	if !frameReplacementFee(previous.GetTipCap(), replacement.GetTipCap(), priceBump) || !frameReplacementFee(oldCap, newCap, priceBump) {
		return txpoolcfg.NotReplaced
	}
	if bothHaveBlobs && !frameReplacementFee(oldCap, newCap, blobPriceBump) {
		return txpoolcfg.ReplaceUnderpriced
	}
	return txpoolcfg.Success
}

func frameReplacementFee(previous, replacement *uint256.Int, bump uint64) bool {
	if replacement.Cmp(previous) <= 0 {
		return false
	}
	var percent, threshold, remainder uint256.Int
	percent.SetUint64(bump)
	percent.AddUint64(&percent, 100)
	_, _, overflow := threshold.MulDivOverflowRem(previous, &percent, &u256.N100, &remainder)
	cmp := replacement.Cmp(&threshold)
	// A fractional threshold requires a strictly higher fee. Comparing instead
	// of rounding up also rejects a threshold just above MaxUint256.
	return !overflow && (cmp > 0 || cmp == 0 && remainder.IsZero())
}
