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
	"cmp"
	"math"
	"slices"
	"testing"

	"github.com/google/btree"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

func newBlobCapacityTestPool(t *testing.T, limit uint64) *TxPool {
	t.Helper()
	pool := seedBlobKZGTestPool(t, t.Context())
	require.NoError(t, pool.start(t.Context()))
	pool.cfg.TotalBlobPoolLimit = limit
	return pool
}

func makeSingleBlobSlot(id byte) TxnSlot {
	slot := makeBlobSlot(id, false)
	slot.Txn.(*types.BlobTx).BlobVersionedHashes = slot.GetBlobHashes()[:1]
	slot.BlobBundles = slot.BlobBundles[:1]
	return slot
}

func bumpBlobFees(txn *TxnSlot, factor uint64) {
	for _, fee := range []*uint256.Int{txn.GetTipCap(), txn.GetFeeCap(), txn.GetBlobFeeCap()} {
		fee.Mul(fee, uint256.NewInt(factor))
	}
}

func requireBlobAdmission(t *testing.T, pool *TxPool, slots TxnSlots, want ...txpoolcfg.DiscardReason) {
	t.Helper()
	reasons, err := pool.AddLocalTxns(t.Context(), slots)
	require.NoError(t, err)
	require.Equal(t, want, reasons)
	requireBlobIndexes(t, pool)
}

func requireBlobIndexes(t *testing.T, pool *TxPool) {
	t.Helper()
	var blobs []*metaTxn
	var lastSender, total, minBlob uint64
	var minFee uint256.Int
	pool.all.ascendAll(func(mt *metaTxn) bool {
		txn := mt.TxnSlot
		if txn.SenderID != lastSender || txn.hasKeyedNonce() {
			lastSender, minBlob = txn.SenderID, math.MaxUint64
			minFee.SetAllOne()
		}
		fee := txn.GetFeeCap()
		if frame, ok := txn.Txn.(*types.FrameTransaction); ok {
			fee = frame.ExecutionFeeCap(uint256.NewInt(pool.pendingBlobFee.Load()))
		}
		if minFee.Gt(fee) {
			minFee = *fee
		}
		if txn.HasBlobs() {
			if fee := txn.GetBlobFeeCap(); fee.IsUint64() {
				minBlob = min(minBlob, fee.Uint64())
			}
			require.Equal(t, minFee, mt.minFeeCap)
			require.Equal(t, minBlob, mt.minBlobFeeCap)
			require.Same(t, mt, pool.byHash[string(txn.IDHash[:])])
			blobs = append(blobs, mt)
			total += uint64(len(txn.GetBlobHashes()))
		}
		return true
	})
	require.Equal(t, total, pool.totalBlobsInPool.Load())
	require.LessOrEqual(t, total, pool.cfg.TotalBlobPoolLimit)
	check := func(index *btree.BTreeG[*metaTxn], feeOrder func(a, b *metaTxn) int) {
		t.Helper()
		slices.SortFunc(blobs, func(a, b *metaTxn) int {
			return cmp.Or(feeOrder(a, b), cmp.Compare(b.TxnSlot.Nonce, a.TxnSlot.Nonce), bytes.Compare(a.TxnSlot.IDHash[:], b.TxnSlot.IDHash[:]))
		})
		require.Equal(t, len(blobs), index.Len())
		i := 0
		index.Ascend(func(mt *metaTxn) bool {
			require.Same(t, blobs[i], mt)
			i++
			return true
		})
	}
	check(pool.blobTxnsByFeeCap, func(a, b *metaTxn) int { return a.minFeeCap.Cmp(&b.minFeeCap) })
	check(pool.blobTxnsByBlobFeeCap, func(a, b *metaTxn) int { return cmp.Compare(a.minBlobFeeCap, b.minBlobFeeCap) })
}

func TestBlobCapacityPrefersExecutableTxn(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 2)
	parked := makeBlobSlot(1, false)
	parked.GetFeeCap().SetUint64(pool.pendingBaseFee.Load() - 1)
	first, second := common.Address{1}, common.Address{2}
	var slots TxnSlots
	slots.Append(&parked, first[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success)
	require.Equal(t, 1, pool.baseFee.Len())

	executable := makeBlobSlot(2, false)
	slots = TxnSlots{}
	slots.Append(&executable, second[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success)
	require.Equal(t, executable.IDHash, pool.pending.Best().TxnSlot.IDHash)
	require.NotContains(t, pool.byHash, string(parked.IDHash[:]))
	require.Equal(t, pool.cfg.TotalBlobPoolLimit, pool.totalBlobsInPool.Load())
	require.NoError(t, pool.poolDB.View(t.Context(), func(tx kv.Tx) error {
		known, err := pool.IdHashKnown(tx, parked.IDHash[:])
		require.False(t, known, "a capacity eviction must allow a later retry")
		return err
	}))
}

func TestBlobCapacityPendingOverflowKeepsParkedTxn(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 2)
	pool.pending.limit = 1
	first, second, third := common.Address{1}, common.Address{2}, common.Address{3}
	pending := newTestTxnSlot(0, 0, 1, pool.pendingBaseFee.Load()*2, 100_000)
	pending.IDHash[0] = 1
	parked := makeBlobSlot(2, false)
	parked.GetFeeCap().SetUint64(pool.pendingBaseFee.Load() - 1)
	var slots TxnSlots
	slots.Append(pending, first[:], false)
	slots.Append(&parked, second[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success, txpoolcfg.Success)

	incoming := makeBlobSlot(3, false)
	slots = TxnSlots{}
	slots.Append(&incoming, third[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.PendingPoolOverflow)
	require.Contains(t, pool.byHash, string(parked.IDHash[:]))
	require.Equal(t, pending.IDHash, pool.pending.Best().TxnSlot.IDHash)
}

func TestBlobCapacityEvictsOnlyForPendingBatchWinners(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 2)
	pool.pending.limit = 1
	baseFee := pool.pendingBaseFee.Load()
	var slots TxnSlots
	for id, fee := range []uint64{baseFee - 2, baseFee - 1, baseFee, baseFee * 2} {
		blob := makeSingleBlobSlot(byte(id + 1))
		blob.GetFeeCap().SetUint64(fee)
		sender := common.Address{byte(id + 1)}
		slots.Append(&blob, sender[:], false)
	}
	requireBlobAdmission(t, pool, slots, txpoolcfg.BlobPoolOverflow, txpoolcfg.Success, txpoolcfg.PendingPoolOverflow, txpoolcfg.Success)
	require.Equal(t, slots.Txns[3].IDHash, pool.pending.Best().TxnSlot.IDHash)
	require.Equal(t, slots.Txns[1].IDHash, pool.baseFee.Best().TxnSlot.IDHash)
	select {
	case announced := <-pool.newPendingTxns:
		require.Equal(t, slots.Txns[3].IDHash[:], []byte(announced.Hashes()))
	default:
		t.Fatal("missing pending announcement")
	}
}

func TestBlobCapacityContendersShareOnePendingSlot(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 1)
	pool.pending.limit = 1
	baseFee := pool.pendingBaseFee.Load()
	var slots TxnSlots
	for id, fee := range []uint64{baseFee - 1, baseFee, 2 * baseFee} {
		blob := makeSingleBlobSlot(byte(id + 1))
		blob.GetFeeCap().SetUint64(fee)
		sender := common.Address{byte(id + 1)}
		slots.Append(&blob, sender[:], false)
	}
	requireBlobAdmission(t, pool, slots, txpoolcfg.BlobPoolOverflow, txpoolcfg.PendingPoolOverflow, txpoolcfg.Success)
	require.Equal(t, slots.Txns[2].IDHash, pool.pending.Best().TxnSlot.IDHash)
}

func TestBlobCapacityKeepsParkedTxnWhenPredecessorLosesPendingSlot(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 2)
	pool.pending.limit = 1
	first, second := common.Address{1}, common.Address{2}
	parked := makeBlobSlot(1, false)
	parked.GetFeeCap().SetUint64(pool.pendingBaseFee.Load() - 1)
	var slots TxnSlots
	slots.Append(&parked, first[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success)

	head := newTestTxnSlot(0, 0, 1, pool.pendingBaseFee.Load(), 100_000)
	head.IDHash[0] = 2
	tail := makeBlobSlot(3, false)
	tail.Nonce, tail.Txn.(*types.BlobTx).Nonce = 1, 1
	slots = TxnSlots{}
	slots.Append(head, second[:], false)
	slots.Append(&tail, second[:], true)
	requireBlobAdmission(t, pool, slots, txpoolcfg.PendingPoolOverflow, txpoolcfg.BlobNonceGap)
	require.Contains(t, pool.byHash, string(parked.IDHash[:]))
}

func TestBlobCapacityUsesNonceChainFees(t *testing.T) {
	for _, batch := range []string{"same batch", "out of nonce order", "next batch"} {
		t.Run(batch, func(t *testing.T) {
			pool := newBlobCapacityTestPool(t, 2)
			first, second := common.Address{1}, common.Address{2}
			earlier := newTestTxnSlot(0, 0, 1, pool.pendingBaseFee.Load()-1, 100_000)
			earlier.IDHash[0] = 1
			parked := makeBlobSlot(2, false)
			parked.Nonce, parked.Txn.(*types.BlobTx).Nonce = 1, 1
			var slots TxnSlots
			slots.Append(earlier, first[:], false)
			slots.Append(&parked, first[:], false)
			executable := makeBlobSlot(3, false)
			switch batch {
			case "out of nonce order":
				slots.Txns[0], slots.Txns[1] = slots.Txns[1], slots.Txns[0]
				slots.Append(&executable, second[:], false)
				requireBlobAdmission(t, pool, slots, txpoolcfg.BlobPoolOverflow, txpoolcfg.Success, txpoolcfg.Success)
			case "same batch":
				slots.Append(&executable, second[:], false)
				requireBlobAdmission(t, pool, slots, txpoolcfg.Success, txpoolcfg.BlobPoolOverflow, txpoolcfg.Success)
			default:
				requireBlobAdmission(t, pool, slots, txpoolcfg.Success, txpoolcfg.Success)
				require.Equal(t, 2, pool.baseFee.Len())
				slots = TxnSlots{}
				slots.Append(&executable, second[:], false)
				requireBlobAdmission(t, pool, slots, txpoolcfg.Success)
			}
			require.Equal(t, executable.IDHash, pool.pending.Best().TxnSlot.IDHash)
			require.Equal(t, earlier.IDHash, pool.baseFee.Best().TxnSlot.IDHash)
		})
	}
}

func TestBlobCapacitySeesEarlierReplacement(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 2)
	first, second := common.Address{1}, common.Address{2}
	earlier := newTestTxnSlot(0, 0, 1, 100_000, 100_000)
	earlier.IDHash[0] = 1
	blob := makeBlobSlot(2, false)
	blob.Nonce, blob.Txn.(*types.BlobTx).Nonce = 1, 1
	var slots TxnSlots
	slots.Append(earlier, first[:], false)
	slots.Append(&blob, first[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success, txpoolcfg.Success)

	replacement := newTestTxnSlot(0, 0, 2, 300_000, 100_000)
	replacement.IDHash[0] = 3
	contender := makeBlobSlot(4, false)
	slots = TxnSlots{}
	slots.Append(replacement, first[:], false)
	slots.Append(&contender, second[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success, txpoolcfg.BlobPoolOverflow)
	require.Contains(t, pool.byHash, string(blob.IDHash[:]))
	require.Equal(t, 2, pool.pending.Len())
}

func TestBlobCapacityLaterReplacementProtectsPayingTxns(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 1)
	pool.pending.limit = 3
	first, second, third := common.Address{1}, common.Address{2}, common.Address{3}
	fee := pool.pendingBaseFee.Load()
	head := newTestTxnSlot(0, 0, 1, fee/2, 100_000)
	head.IDHash[0] = 1
	tail := makeSingleBlobSlot(2)
	tail.Nonce, tail.Txn.(*types.BlobTx).Nonce = 1, 1
	tail.GetFeeCap().SetUint64(3 * fee)
	pending := newTestTxnSlot(0, 0, 1, fee, 100_000)
	pending.IDHash[0] = 3
	var slots TxnSlots
	slots.Append(head, first[:], false)
	slots.Append(&tail, first[:], false)
	slots.Append(pending, second[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Success)

	incoming := makeSingleBlobSlot(4)
	incoming.GetFeeCap().SetUint64(3 * fee)
	replacement := newTestTxnSlot(0, 0, 2, 2*fee, 100_000)
	replacement.IDHash[0] = 5
	slots = TxnSlots{}
	slots.Append(&incoming, third[:], false)
	slots.Append(replacement, first[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.BlobPoolOverflow, txpoolcfg.Success)
	require.Contains(t, pool.byHash, string(pending.IDHash[:]))
	require.Contains(t, pool.byHash, string(tail.IDHash[:]))
}

func TestBlobCapacityRequiresSpaceForTheWholeTxn(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 3)
	first, second, third := common.Address{1}, common.Address{2}, common.Address{3}
	parked := makeSingleBlobSlot(1)
	parked.GetFeeCap().SetUint64(pool.pendingBaseFee.Load() - 1)
	pending := makeBlobSlot(2, false)
	incoming := makeBlobSlot(3, false)
	var batch TxnSlots
	batch.Append(&parked, first[:], false)
	batch.Append(&pending, second[:], false)
	batch.Append(&incoming, third[:], false)
	requireBlobAdmission(t, pool, batch, txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.BlobPoolOverflow)
	require.Equal(t, uint64(3), pool.totalBlobsInPool.Load())
	require.Contains(t, pool.byHash, string(parked.IDHash[:]))
	require.Contains(t, pool.byHash, string(pending.IDHash[:]))
}

func TestBlobCapacityRejectsWithoutEviction(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 2)
	first, second := common.Address{1}, common.Address{2}
	parked := makeBlobSlot(1, false)
	parked.GetFeeCap().SetUint64(pool.pendingBaseFee.Load() - 1)
	var slots TxnSlots
	slots.Append(&parked, first[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success)

	gapped := makeBlobSlot(2, false)
	gapped.Nonce, gapped.Txn.(*types.BlobTx).Nonce = 1, 1
	badSidecar := makeBlobSlot(3, true)
	underpriced := makeBlobSlot(5, false)
	underpriced.GetFeeCap().SetUint64(pool.pendingBaseFee.Load() - 1)
	for _, tc := range []struct {
		slot *TxnSlot
		want txpoolcfg.DiscardReason
	}{
		{&gapped, txpoolcfg.BlobPoolOverflow},
		{&underpriced, txpoolcfg.BlobPoolOverflow},
		{&badSidecar, txpoolcfg.UnmatchedBlobTxExt},
	} {
		slots = TxnSlots{}
		slots.Append(tc.slot, second[:], true)
		requireBlobAdmission(t, pool, slots, tc.want)
		require.Contains(t, pool.byHash, string(parked.IDHash[:]))
		require.Equal(t, uint64(2), pool.totalBlobsInPool.Load())
	}

	prefix := newTestTxnSlot(0, 0, 1, 300_000, 100_000)
	prefix.IDHash[0] = 4
	prefix.GetValue().SetUint64(common.Ether - 300_000*100_000)
	slots = TxnSlots{}
	slots.Append(prefix, second[:], false)
	slots.Append(&gapped, second[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success, txpoolcfg.InsufficientFunds)
	require.Contains(t, pool.byHash, string(parked.IDHash[:]))
}

func TestBlobCapacityCreditsReplacedSlots(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 2)
	pool.cfg.BlobSlots = 2
	sender := common.Address{1}
	original := makeBlobSlot(1, false)
	var slots TxnSlots
	slots.Append(&original, sender[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success)

	replacement := makeBlobSlot(2, false)
	bumpBlobFees(&replacement, 2)
	slots = TxnSlots{}
	slots.Append(&replacement, sender[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success)
	require.Equal(t, replacement.IDHash, pool.pending.Best().TxnSlot.IDHash)
	require.Equal(t, uint64(2), pool.totalBlobsInPool.Load())
}

func TestBlobCapacityKeepsSlotsWhileFrameValidationIsPending(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 2)
	first, second := common.Address{1}, common.Address{2}
	parked := makeBlobSlot(1, false)
	parked.GetFeeCap().SetUint64(pool.pendingBaseFee.Load() - 1)
	var slots TxnSlots
	slots.Append(&parked, first[:], true)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success)

	pool.bogotaTime = common.NewUint64(0)
	var frames TxnSlots
	frames.Append(framePoolSlotWithNonce(t, second, 1, 1, 300_000), second[:], true)
	require.NoError(t, pool.withLockedState(t.Context(), nil, func(_ kv.TemporalTx, view kvcache.CacheView) error {
		restored, err := pool.restoreFramesLocked(0, frames, view)
		require.Len(t, restored, 1)
		return err
	}))
	incoming := makeBlobSlot(2, false)
	slots = TxnSlots{}
	slots.Append(&incoming, second[:], true)
	requireBlobAdmission(t, pool, slots, txpoolcfg.BlobPoolOverflow)
	require.Contains(t, pool.byHash, string(parked.IDHash[:]))
}

func TestBlobCapacityReclaimsBothFeeMarkets(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 2)
	var slots TxnSlots
	for id := byte(1); id <= 2; id++ {
		slot := makeSingleBlobSlot(id)
		slot.GetBlobFeeCap().SetUint64(pool.pendingBlobFee.Load())
		if id == 1 {
			slot.GetFeeCap().SetUint64(pool.pendingBaseFee.Load() - 1)
		}
		sender := common.Address{id}
		slots.Append(&slot, sender[:], true)
	}
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success, txpoolcfg.Success)

	pool.setBlobFee(pool.pendingBlobFee.Load() + 1)
	executable := makeBlobSlot(3, false)
	third := common.Address{3}
	var remote TxnSlots
	remote.Append(&executable, third[:], false)
	pool.AddRemoteTxns(t.Context(), remote, nil, nil)
	reasons, err := pool.processRemoteBatch(t.Context())
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	requireBlobIndexes(t, pool)
	require.Len(t, pool.byHash, 1)
	require.Equal(t, executable.IDHash, pool.pending.Best().TxnSlot.IDHash)
	require.Equal(t, uint64(2), pool.totalBlobsInPool.Load())
}

func TestBlobCapacityRechecksSenderBalance(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 4)
	first, second := common.Address{1}, common.Address{2}
	head, tail := makeBlobSlot(1, false), makeBlobSlot(2, false)
	tail.Nonce, tail.Txn.(*types.BlobTx).Nonce = 1, 1
	head.GetValue().SetUint64(common.Ether / 2)
	tail.GetValue().SetUint64(common.Ether / 2)
	executable := makeBlobSlot(3, false)
	var slots TxnSlots
	slots.Append(&head, first[:], false)
	slots.Append(&tail, first[:], false)
	slots.Append(&executable, second[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success, txpoolcfg.InsufficientFunds, txpoolcfg.Success)
	require.Equal(t, uint64(4), pool.totalBlobsInPool.Load())
	require.NoError(t, pool.poolDB.View(t.Context(), func(tx kv.Tx) error {
		known, err := pool.IdHashKnown(tx, tail.IDHash[:])
		require.False(t, known)
		return err
	}))

	var mined TxnSlots
	mined.Append(&head, first[:], false)
	change := newBlockChangeForAccounts(common.Hash{1}, 1, first)
	change.ChangeBatch[0].BlockHeight = 1
	change.BlockGasLimit = pool.blockGasLimit.Load()
	require.NoError(t, pool.OnNewBlock(t.Context(), change, TxnSlots{}, TxnSlots{}, mined))
	requireBlobIndexes(t, pool)
	slots = TxnSlots{}
	slots.Append(&tail, first[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success)
	require.Equal(t, 2, pool.pending.Len())
}

func TestBlobCapacityReleasesSlotsAfterBalanceChange(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 4)
	sender := common.Address{1}
	head, tail := makeBlobSlot(1, false), makeBlobSlot(2, false)
	tail.Nonce, tail.Txn.(*types.BlobTx).Nonce = 1, 1
	head.GetValue().SetUint64(common.Ether / 4)
	tail.GetValue().SetUint64(common.Ether / 4)
	var slots TxnSlots
	slots.Append(&head, sender[:], false)
	slots.Append(&tail, sender[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success, txpoolcfg.Success)

	replacement := makeBlobSlot(3, false)
	replacement.Nonce, replacement.Txn.(*types.BlobTx).Nonce = 1, 1
	replacement.GetValue().SetUint64(common.Ether * 3 / 4)
	bumpBlobFees(&replacement, 4)
	slots = TxnSlots{}
	slots.Append(&replacement, sender[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.InsufficientFunds)
	require.Contains(t, pool.byHash, string(tail.IDHash[:]))

	account := accounts.Account{Balance: *uint256.NewInt(common.Ether / 2), CodeHash: accounts.EmptyCodeHash}
	change := newBlockChangeForAccounts(common.Hash{1}, 0, sender)
	change.ChangeBatch[0].BlockHeight = 1
	change.BlockGasLimit = pool.blockGasLimit.Load()
	change.ChangeBatch[0].Changes[0].Data = accounts.SerialiseV3(&account)
	require.NoError(t, pool.OnNewBlock(t.Context(), change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	requireBlobIndexes(t, pool)
	require.Contains(t, pool.byHash, string(head.IDHash[:]))
	require.NotContains(t, pool.byHash, string(tail.IDHash[:]))
	require.Equal(t, uint64(2), pool.totalBlobsInPool.Load())
	require.NoError(t, pool.poolDB.View(t.Context(), func(tx kv.Tx) error {
		known, err := pool.IdHashKnown(tx, tail.IDHash[:])
		require.False(t, known)
		return err
	}))
	slots = TxnSlots{}
	slots.Append(&tail, sender[:], false)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.InsufficientFunds}, prepareTxnReasons(t, pool, slots, nil))
}

func TestBlobCapacityGrowingReplacementKeepsSuccessor(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 5)
	first, second := common.Address{1}, common.Address{2}
	head := makeSingleBlobSlot(1)
	head.GetFeeCap().SetUint64(pool.pendingBaseFee.Load() / 2)
	tail := makeBlobSlot(2, false)
	tail.Nonce, tail.Txn.(*types.BlobTx).Nonce = 1, 1
	other := makeBlobSlot(3, false)
	other.GetFeeCap().SetUint64(pool.pendingBaseFee.Load() - 1)
	var slots TxnSlots
	slots.Append(&head, first[:], false)
	slots.Append(&tail, first[:], false)
	slots.Append(&other, second[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Success)

	replacement := makeBlobSlot(4, false)
	bumpBlobFees(&replacement, 2)
	slots = TxnSlots{}
	slots.Append(&replacement, first[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success)
	require.Contains(t, pool.byHash, string(tail.IDHash[:]))
	require.NotContains(t, pool.byHash, string(other.IDHash[:]))
	require.Equal(t, 2, pool.pending.Len())
	require.Equal(t, uint64(4), pool.totalBlobsInPool.Load())
}

func TestBlobCapacityCreditsReplacedSlotsOnlyOnce(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 2)
	first, second := common.Address{1}, common.Address{2}
	head, pending := makeSingleBlobSlot(1), makeSingleBlobSlot(2)
	head.GetFeeCap().SetUint64(pool.pendingBaseFee.Load() - 1)
	var slots TxnSlots
	slots.Append(&head, first[:], false)
	slots.Append(&pending, second[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success, txpoolcfg.Success)

	replacement := makeBlobSlot(3, false)
	bumpBlobFees(&replacement, 2)
	slots = TxnSlots{}
	slots.Append(&replacement, first[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.BlobPoolOverflow)
	require.Contains(t, pool.byHash, string(head.IDHash[:]))
}

func TestBlobCapacityKeepsLowerNonceAtSameBlobFee(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 4)
	first, second := common.Address{1}, common.Address{2}
	head, tail := makeBlobSlot(1, false), makeBlobSlot(2, false)
	head.GetBlobFeeCap().SetUint64(pool.pendingBlobFee.Load())
	tail.Nonce, tail.Txn.(*types.BlobTx).Nonce = 1, 1
	var slots TxnSlots
	slots.Append(&head, first[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success)

	pool.setBlobFee(pool.pendingBlobFee.Load() + 1)
	executable := makeBlobSlot(3, false)
	slots = TxnSlots{}
	slots.Append(&tail, first[:], false)
	slots.Append(&executable, second[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.BlobPoolOverflow, txpoolcfg.Success)
	require.Contains(t, pool.byHash, string(head.IDHash[:]))
}

func newFrameBlobCapacityTestPool(t *testing.T, codeHash accounts.CodeHash) (*TxPool, common.Address, common.Address, *TxnSlot) {
	t.Helper()
	cfg := chain.AllProtocolChanges.Copy()
	cfg.BogotaTime = common.NewUint64(0)
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, codeHash, cfg)
	pool.ethBackend = &frameValidationBackend{payer: sender, balance: common.Ether, valid: true}
	other := common.Address{2}
	change := newBlockChangeForAccounts(common.Hash{1}, 0, other)
	change.ChangeBatch[0].BlockHeight = 1
	change.PendingBlockBaseFee, change.PendingBlobFeePerGas = 1000, 1
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	pool.cfg.TotalBlobPoolLimit = 1

	blob := new(TxnSlot)
	parser := NewTxnParseContext(pool.chainID)
	parser.WithSender(false)
	_, err := parser.ParseTransaction(makeWrappedBlobTxnRlpWithCellProofs(t, &pool.chainID, 1), 0, blob, nil, false, true, nil)
	require.NoError(t, err)
	blob.GetTipCap().SetUint64(1)
	return pool, sender, other, blob
}

func TestBlobCapacityKeyedFrameRequiresSenderSlot(t *testing.T) {
	for _, tc := range []struct {
		name     string
		code     accounts.CodeHash
		ordinary bool
		want     txpoolcfg.DiscardReason
	}{
		{"delegated with account nonce", testDelegationCodeHash(), true, txpoolcfg.DelegatedTxnLimit},
		{"delegated with free slot", testDelegationCodeHash(), false, txpoolcfg.Success},
		{"ordinary sender with account nonce", accounts.EmptyCodeHash, true, txpoolcfg.Success},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool, sender, other, parked := newFrameBlobCapacityTestPool(t, tc.code)
			parked.GetFeeCap().SetUint64(pool.pendingBaseFee.Load() - 1)
			var slots TxnSlots
			slots.Append(parked, other[:], true)
			requireBlobAdmission(t, pool, slots, txpoolcfg.Success)
			frame := framePoolSlotWithNonce(t, sender, 7, 1, 4000, uint256.Int{1})
			slots = TxnSlots{}
			slots.Append(framePoolSlotWithBlob(t, frame.Txn.(*types.FrameTransaction)), sender[:], true)
			if tc.ordinary {
				var prefix TxnSlots
				ordinary := newTestTxnSlot(0, 0, 1, 999, 21_000)
				ordinary.IDHash[0] = 2
				prefix.Append(ordinary, sender[:], true)
				requireBlobAdmission(t, pool, prefix, txpoolcfg.Success)
			}
			requireBlobAdmission(t, pool, slots, tc.want)
			_, kept := pool.byHash[string(parked.IDHash[:])]
			require.Equal(t, tc.want != txpoolcfg.Success, kept)
		})
	}
}

func TestBlobCapacityDelegatedFrameLosesSlotInBatch(t *testing.T) {
	pool, sender, other, parked := newFrameBlobCapacityTestPool(t, testDelegationCodeHash())
	parked.GetFeeCap().SetUint64(pool.pendingBaseFee.Load() - 1)
	var slots TxnSlots
	slots.Append(parked, other[:], true)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success)

	frame := framePoolSlotWithNonce(t, sender, 7, 1, 4000, uint256.Int{1})
	frame = framePoolSlotWithBlob(t, frame.Txn.(*types.FrameTransaction))
	ordinary := newTestTxnSlot(0, 0, 1, 999, 21_000)
	ordinary.IDHash[0] = 2
	slots = TxnSlots{}
	slots.Append(frame, sender[:], true)
	slots.Append(ordinary, sender[:], true)
	requireBlobAdmission(t, pool, slots, txpoolcfg.DelegatedTxnLimit, txpoolcfg.Success)
	require.Contains(t, pool.byHash, string(parked.IDHash[:]))
	require.Empty(t, pool.frameReservations)
}

func TestBlobCapacityRestoresFramesOnlyIntoFreeSlots(t *testing.T) {
	for _, tc := range []struct {
		name string
		keys []uint256.Int
	}{
		{"account nonce", nil},
		{"keyed nonce", []uint256.Int{{1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool, sender, other, parked := newFrameBlobCapacityTestPool(t, accounts.EmptyCodeHash)
			parked.GetFeeCap().SetUint64(pool.pendingBaseFee.Load() - 1)
			var slots TxnSlots
			slots.Append(parked, other[:], true)
			requireBlobAdmission(t, pool, slots, txpoolcfg.Success)
			frame := framePoolSlot(t, sender, 1, 4000, tc.keys...)
			slots = TxnSlots{}
			slots.Append(framePoolSlotWithBlob(t, frame.Txn.(*types.FrameTransaction)), sender[:], true)
			for _, free := range []int{0, 1} {
				pool.cfg.TotalBlobPoolLimit = uint64(1 + free)
				require.NoError(t, pool.withLockedState(t.Context(), nil, func(_ kv.TemporalTx, view kvcache.CacheView) error {
					restored, err := pool.restoreFramesLocked(0, slots, view)
					require.Len(t, restored, free)
					return err
				}))
				require.Contains(t, pool.byHash, string(parked.IDHash[:]))
				requireBlobIndexes(t, pool)
			}
		})
	}
}

func TestBlobCapacityUsesFrameBudgetInBatch(t *testing.T) {
	pool, sender, other, executable := newFrameBlobCapacityTestPool(t, accounts.EmptyCodeHash)
	baseFee := pool.pendingBaseFee.Load()
	frame := framePoolSlot(t, sender, 1, baseFee, uint256.Int{1})
	frame = framePoolSlotWithBlob(t, frame.Txn.(*types.FrameTransaction))
	executable.GetFeeCap().SetUint64(baseFee)
	var slots TxnSlots
	slots.Append(frame, sender[:], true)
	slots.Append(executable, other[:], true)
	requireBlobAdmission(t, pool, slots, txpoolcfg.BlobPoolOverflow, txpoolcfg.Success)
}
