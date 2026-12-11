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
	"context"
	"encoding/binary"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

const announcementTestBaseFee = 200_000

func newAnnouncementTestPool(t *testing.T, cfg txpoolcfg.Config) (context.Context, *TxPool, [20]byte) {
	ctx, pool, senders := newAnnouncementTestPoolWithSenders(t, cfg, 1)
	return ctx, pool, senders[0]
}

// newAnnouncementTestPoolWithSenders funds senderCount senders at nonce 5.
func newAnnouncementTestPoolWithSenders(t *testing.T, cfg txpoolcfg.Config, senderCount int) (context.Context, *TxPool, [][20]byte) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	pool, err := New(ctx, make(chan Announcements, 100), mdbxtest.NewTestPoolDB(t), coreDB, cfg,
		kvcache.New(kvcache.DefaultCoherentConfig), chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, log.New())
	require.NoError(t, err)
	pool.started.Store(true)

	acc := accounts.Account{Nonce: 5, Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.EmptyCodeHash}
	senders := make([][20]byte, senderCount)
	changes := make([]*remoteproto.AccountChange, senderCount)
	for i := range senders {
		senders[i][0] = 0x42
		senders[i][1] = byte(i)
		changes[i] = &remoteproto.AccountChange{
			Action:  remoteproto.Action_UPSERT,
			Address: gointerfaces.ConvertAddressToH160(senders[i]),
			Data:    accounts.SerialiseV3(&acc),
		}
	}
	require.NoError(t, pool.OnNewBlock(ctx, &remoteproto.StateChangeBatch{
		PendingBlockBaseFee: announcementTestBaseFee,
		BlockGasLimit:       1_000_000,
		ChangeBatch: []*remoteproto.StateChange{{
			BlockHash: gointerfaces.ConvertHashToH256([32]byte{}),
			Changes:   changes,
		}},
	}, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	return ctx, pool, senders
}

func announcedHashes(pool *TxPool) [][32]byte {
	_, _, hashes := pool.AppendNewPeerAnnouncements(nil, nil, nil)
	announced := make([][32]byte, 0, len(hashes)/32)
	for i := 0; i < len(hashes); i += 32 {
		announced = append(announced, [32]byte(hashes[i:i+32]))
	}
	return announced
}

func TestNewPeerAnnouncementsSkipQueuedTxns(t *testing.T) {
	ctx, pool, sender := newAnnouncementTestPool(t, txpoolcfg.DefaultConfig)

	executable := newTestTxnSlot(5, 0, 300_000, 300_000, 100_000)
	executable.IDHash[0] = 0x01
	underpriced := newTestTxnSlot(6, 0, 1, announcementTestBaseFee-1, 100_000)
	underpriced.IDHash[0] = 0x02
	gapped := newTestTxnSlot(9, 0, 300_000, 300_000, 100_000)
	gapped.IDHash[0] = 0x03
	var txns TxnSlots
	for _, slot := range []*TxnSlot{executable, underpriced, gapped} {
		txns.Append(slot, sender[:], true)
	}
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Success}, reasons)
	require.Equal(t, PendingSubPool, pool.byHash[string(executable.IDHash[:])].currentSubPool)
	require.Equal(t, BaseFeeSubPool, pool.byHash[string(underpriced.IDHash[:])].currentSubPool)
	require.Equal(t, QueuedSubPool, pool.byHash[string(gapped.IDHash[:])].currentSubPool)

	require.ElementsMatch(t, [][32]byte{executable.IDHash, underpriced.IDHash}, announcedHashes(pool))
}

// addAnnouncementTestTxns adds pendingCount executable txns, then baseFeeCount underpriced ones, and returns
// the pending hashes.
func addAnnouncementTestTxns(t *testing.T, ctx context.Context, pool *TxPool, sender [20]byte, pendingCount, baseFeeCount int) [][32]byte {
	var txns TxnSlots
	var pending [][32]byte
	for i := range pendingCount + baseFeeCount {
		nonce := uint64(5 + i)
		feeCap := uint64(300_000)
		if i >= pendingCount {
			feeCap = announcementTestBaseFee - 1
		}
		slot := newTestTxnSlot(nonce, 0, feeCap, feeCap, 100_000)
		binary.BigEndian.PutUint64(slot.IDHash[:8], nonce)
		if i < pendingCount {
			pending = append(pending, slot.IDHash)
		}
		txns.Append(slot, sender[:], true)
	}
	_, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, pendingCount, pool.pending.Len())
	require.Equal(t, baseFeeCount, pool.baseFee.Len())
	return pending
}

func TestNewPeerAnnouncementsLimitPrefersPending(t *testing.T) {
	limit := int(txpoolcfg.DefaultConfig.NewPeerAnnouncementsLimit)
	ctx, pool, sender := newAnnouncementTestPool(t, txpoolcfg.DefaultConfig)
	pending := addAnnouncementTestTxns(t, ctx, pool, sender, limit-4, 8)

	announced := announcedHashes(pool)
	require.Len(t, announced, limit)
	require.Subset(t, announced, pending)
}

func TestNewPeerAnnouncementsConfiguredLimit(t *testing.T) {
	for _, tc := range []struct {
		limit uint64
		want  int
	}{
		{limit: 2, want: 2},
		{limit: 0, want: 6}, // zero disables the limit
	} {
		cfg := txpoolcfg.DefaultConfig
		cfg.NewPeerAnnouncementsLimit = tc.limit
		ctx, pool, sender := newAnnouncementTestPool(t, cfg)
		pending := addAnnouncementTestTxns(t, ctx, pool, sender, 3, 3)

		announced := announcedHashes(pool)
		require.Len(t, announced, tc.want, "limit %d", tc.limit)
		if tc.want <= len(pending) {
			require.Subset(t, pending, announced)
		}
	}
}

func TestNewPeerAnnouncementsLimitTakesBestBaseFeeTxns(t *testing.T) {
	cfg := txpoolcfg.DefaultConfig
	cfg.NewPeerAnnouncementsLimit = 2
	feeCaps := []uint64{190_000, 170_000, 180_000, 1_000}
	ctx, pool, senders := newAnnouncementTestPoolWithSenders(t, cfg, len(feeCaps))
	byFeeCap := map[uint64][32]byte{}
	for i, feeCap := range feeCaps {
		slot := newTestTxnSlot(5, 0, feeCap, feeCap, 100_000)
		slot.IDHash[0] = byte(i + 1)
		byFeeCap[feeCap] = slot.IDHash
		var txns TxnSlots
		txns.Append(slot, senders[i][:], true)
		_, err := pool.AddLocalTxns(ctx, txns)
		require.NoError(t, err)
	}
	heapOrder := make([]uint64, 0, len(feeCaps))
	for _, mt := range pool.baseFee.best.ms {
		heapOrder = append(heapOrder, mt.minFeeCap.Uint64())
	}
	require.Equal(t, feeCaps, heapOrder, "the base-fee heap must not be sorted for this test")

	require.ElementsMatch(t, [][32]byte{byFeeCap[190_000], byFeeCap[180_000]}, announcedHashes(pool))
}

func TestNewPeerAnnouncementsSkipUnvalidatedRemoteTxns(t *testing.T) {
	ctx, pool, sender := newAnnouncementTestPool(t, txpoolcfg.DefaultConfig)
	gapped := newTestTxnSlot(9, 0, 300_000, 300_000, 100_000)
	gapped.IDHash[0] = 0x01
	var txns TxnSlots
	txns.Append(gapped, sender[:], false)
	pool.AddRemoteTxns(ctx, txns, gointerfaces.ConvertHashToH512([64]byte{1}), nil)
	require.Len(t, pool.unprocessedRemoteTxns.Txns, 1)

	require.Empty(t, announcedHashes(pool))
}

func TestBestTxnsWithoutSlotsDoesNotCopy(t *testing.T) {
	txns := []*metaTxn{{}, {}, {}}
	var best []*metaTxn
	allocs := testing.AllocsPerRun(10, func() {
		best = bestTxns(txns, uint256.Int{}, 0)
	})
	require.Empty(t, best)
	require.Zero(t, allocs)
}
