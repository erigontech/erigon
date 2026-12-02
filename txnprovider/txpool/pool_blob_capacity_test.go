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
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

func newBlobCapacityTestPool(t *testing.T, limit uint64) *TxPool {
	t.Helper()
	pool := seedBlobKZGTestPool(t, t.Context())
	require.NoError(t, pool.start(t.Context()))
	pool.cfg.TotalBlobPoolLimit = limit
	return pool
}

func requireBlobAdmission(t *testing.T, pool *TxPool, slots TxnSlots, want ...txpoolcfg.DiscardReason) {
	t.Helper()
	reasons, err := pool.AddLocalTxns(t.Context(), slots)
	require.NoError(t, err)
	require.Equal(t, want, reasons)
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

func TestBlobCapacityUsesNonceChainFees(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 2)
	first, second := common.Address{1}, common.Address{2}
	earlier := newTestTxnSlot(0, 0, 1, pool.pendingBaseFee.Load()-1, 100_000)
	earlier.IDHash[0] = 1
	parked := makeBlobSlot(2, false)
	parked.Nonce, parked.Txn.(*types.BlobTx).Nonce = 1, 1
	var slots TxnSlots
	slots.Append(earlier, first[:], false)
	slots.Append(&parked, first[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success, txpoolcfg.Success)
	require.Equal(t, 2, pool.baseFee.Len())

	executable := makeBlobSlot(3, false)
	slots = TxnSlots{}
	slots.Append(&executable, second[:], false)
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success)
	require.Equal(t, executable.IDHash, pool.pending.Best().TxnSlot.IDHash)
	require.Equal(t, earlier.IDHash, pool.baseFee.Best().TxnSlot.IDHash)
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

func TestBlobCapacityRequiresSpaceForTheWholeTxn(t *testing.T) {
	pool := newBlobCapacityTestPool(t, 3)
	first, second, third := common.Address{1}, common.Address{2}, common.Address{3}
	parked := makeBlobSlot(1, false)
	parked.GetFeeCap().SetUint64(pool.pendingBaseFee.Load() - 1)
	parked.Txn.(*types.BlobTx).BlobVersionedHashes = parked.GetBlobHashes()[:1]
	parked.BlobBundles = parked.BlobBundles[:1]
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
	for _, tc := range []struct {
		slot *TxnSlot
		want txpoolcfg.DiscardReason
	}{
		{&gapped, txpoolcfg.BlobPoolOverflow},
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
	requireBlobAdmission(t, pool, slots, txpoolcfg.Success, txpoolcfg.BlobPoolOverflow)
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
	for _, cap := range []*uint256.Int{replacement.GetTipCap(), replacement.GetFeeCap(), replacement.GetBlobFeeCap()} {
		cap.Add(cap, cap)
	}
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
		slot := makeBlobSlot(id, false)
		slot.Txn.(*types.BlobTx).BlobVersionedHashes = slot.GetBlobHashes()[:1]
		slot.BlobBundles = slot.BlobBundles[:1]
		slot.GetBlobFeeCap().SetUint64(pool.pendingBlobFee.Load())
		if id == 1 {
			slot.GetFeeCap().SetUint64(pool.pendingBaseFee.Load() - 1)
		}
		sender := common.Address{id}
		slots.Append(&slot, sender[:], false)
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
	require.Len(t, pool.byHash, 1)
	require.Equal(t, executable.IDHash, pool.pending.Best().TxnSlot.IDHash)
	require.Equal(t, uint64(2), pool.totalBlobsInPool.Load())
}
