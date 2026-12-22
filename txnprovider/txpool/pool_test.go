// Copyright 2021 The Erigon Authors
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
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"testing"
	"time"

	goethkzg "github.com/crate-crypto/go-eth-kzg"
	mapset "github.com/deckarep/golang-set/v3"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/tests/testforks"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/txnprovider"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

func newTestTxnSlot(nonce uint64, senderID uint64, tip, feeCap uint64, gas uint64) *TxnSlot {
	to := common.Address{1} // non-nil To means not a contract creation
	txn := &types.DynamicFeeTransaction{
		CommonTx: types.CommonTx{
			Nonce:    nonce,
			GasLimit: gas,
			To:       &to,
		},
		TipCap: *uint256.NewInt(tip),
		FeeCap: *uint256.NewInt(feeCap),
	}
	return &TxnSlot{
		Txn:      txn,
		Nonce:    nonce,
		SenderID: senderID,
	}
}

func newTestBlobTxnSlot(nonce uint64, senderID uint64, tip, feeCap uint64, gas uint64) *TxnSlot {
	to := common.Address{1}
	txn := &types.BlobTx{
		DynamicFeeTransaction: types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{
				Nonce:    nonce,
				GasLimit: gas,
				To:       &to,
			},
			TipCap: *uint256.NewInt(tip),
			FeeCap: *uint256.NewInt(feeCap),
		},
	}
	return &TxnSlot{
		Txn:      txn,
		Nonce:    nonce,
		SenderID: senderID,
	}
}

func newTestSetCodeTxnSlot(nonce uint64, senderID uint64, tip, feeCap uint64, gas uint64) *TxnSlot {
	to := common.Address{1} // non-nil To means not a contract creation
	txn := &types.SetCodeTransaction{
		DynamicFeeTransaction: types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{
				Nonce:    nonce,
				GasLimit: gas,
				To:       &to,
			},
			TipCap: *uint256.NewInt(tip),
			FeeCap: *uint256.NewInt(feeCap),
		},
		// Keep the transaction valid through the non-empty authorization check.
		Authorizations: []types.Authorization{{}},
	}
	return &TxnSlot{
		Txn:      txn,
		Nonce:    nonce,
		SenderID: senderID,
	}
}

var testDelegation = accounts.NewCode(types.AddressToDelegation(accounts.InternAddress(common.Address{2})))

func newTestPool(t testing.TB, configs ...*chain.Config) (context.Context, *TxPool, kv.RwDB, kv.TemporalRwDB) {
	t.Helper()

	chainConfig := chain.AllProtocolChanges
	if len(configs) > 0 {
		require.Len(t, configs, 1)
		chainConfig = configs[0]
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	poolDB := mdbxtest.NewTestPoolDB(t)
	pool, err := New(
		ctx,
		make(chan Announcements, 1),
		poolDB,
		coreDB,
		txpoolcfg.DefaultConfig,
		kvcache.New(kvcache.DefaultCoherentConfig),
		chainConfig,
		nil,
		nil,
		func() {},
		nil,
		nil,
		log.New(),
	)
	require.NoError(t, err)
	pool.started.Store(true)

	return ctx, pool, poolDB, coreDB
}

func newTestPoolWithFundedSender(t *testing.T, codeHash accounts.CodeHash, configs ...*chain.Config) (context.Context, *TxPool, kv.RwDB, kv.TemporalRwDB, common.Address) {
	t.Helper()

	ctx, pool, poolDB, coreDB := newTestPool(t, configs...)

	sender := common.Address{1}
	account := accounts.Account{
		Balance:  *uint256.NewInt(common.Ether),
		CodeHash: codeHash,
	}
	change := &remoteproto.StateChangeBatch{
		PendingBlockBaseFee: 1,
		BlockGasLimit:       1_000_000,
		ChangeBatch: []*remoteproto.StateChange{{
			BlockHash: gointerfaces.ConvertHashToH256(common.Hash{}),
			Changes: []*remoteproto.AccountChange{{
				Action:  remoteproto.Action_UPSERT,
				Address: gointerfaces.ConvertAddressToH160(sender),
				Data:    accounts.SerialiseV3(&account),
			}},
		}},
	}
	if codeHash == testDelegation.Hash {
		funded := change.ChangeBatch[0].Changes[0]
		funded.Action = remoteproto.Action_UPSERT_CODE
		funded.Code = testDelegation.Bytes
	}
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))

	return ctx, pool, poolDB, coreDB, sender
}

func TestUnwindRestoresTransactionsAboveAccountLimit(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	block := func(height byte, nonce uint64, direction remoteproto.Direction) *remoteproto.StateChangeBatch {
		change := newBlockChangeForAccounts(common.Hash{height}, nonce, sender)
		change.ChangeBatch[0].BlockHeight = uint64(height)
		change.ChangeBatch[0].Direction = direction
		return change
	}

	var first, rest TxnSlots
	first.Append(newTestSenderTxnSlot(t, sender, 0), sender[:], false)
	for nonce := uint64(1); nonce <= pool.cfg.AccountSlots+1; nonce++ {
		rest.Append(newTestSenderTxnSlot(t, sender, nonce), sender[:], false)
	}
	require.NoError(t, pool.OnNewBlock(ctx, block(1, 1, remoteproto.Direction_FORWARD), TxnSlots{}, TxnSlots{}, first))
	require.NoError(t, pool.OnNewBlock(ctx, block(2, pool.cfg.AccountSlots+2, remoteproto.Direction_FORWARD), TxnSlots{}, TxnSlots{}, rest))

	// The first unwind restores the higher nonces and puts the sender above the
	// admission limit. The second rewinds the account nonce to 0, so those
	// transactions can stay pending only if the pool also restores nonce 0.
	require.NoError(t, pool.OnNewBlock(ctx, block(1, 1, remoteproto.Direction_UNWIND), rest, TxnSlots{}, TxnSlots{}))
	require.EqualValues(t, pool.cfg.AccountSlots+1, pool.pending.Len())

	require.NoError(t, pool.OnNewBlock(ctx, block(0, 0, remoteproto.Direction_UNWIND), first, TxnSlots{}, TxnSlots{}))
	require.EqualValues(t, pool.cfg.AccountSlots+2, pool.pending.Len(), "the missing lowest nonce must make the whole chain pending")
	require.Zero(t, pool.queued.Len())
}

func TestReadPooledTransactionAcrossFlush(t *testing.T) {
	ctx, pool, db, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	slot := newTestSenderTxnSlot(t, sender, 0)
	want := slot.Rlp
	var slots TxnSlots
	slots.Append(slot, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, slots)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	// The caller opens its snapshot before the flush moves the encoding out of memory.
	tx, err := db.BeginRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = pool.flushNoFsync(ctx)
	require.NoError(t, err)
	require.Nil(t, slot.Rlp)
	row, err := tx.GetOne(kv.PoolTransaction, slot.IDHash[:])
	require.NoError(t, err)
	require.Nil(t, row)

	t.Run("by hash", func(t *testing.T) {
		got, err := pool.GetRlp(tx, slot.IDHash[:])
		require.NoError(t, err)
		require.Equal(t, want, got)
		var unknown common.Hash
		got, err = pool.GetRlp(tx, unknown[:])
		require.NoError(t, err)
		require.Nil(t, got)
	})
	t.Run("all", func(t *testing.T) {
		var got [][]byte
		pool.deprecatedForEach(func(raw []byte, from common.Address, subPool SubPoolType) {
			require.Equal(t, sender, from)
			require.Equal(t, PendingSubPool, subPool)
			got = append(got, raw)
		}, tx)
		require.Equal(t, [][]byte{want}, got)
	})
}

// TestRefusedTransactions: the pool turns away a transaction SetRefuses's
// function reports; a refusal is temporary, so a peer's copy may be fetched
// again.
func TestRefusedTransactions(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	refused := map[common.Hash]bool{}
	pool.SetRefuses(func(hash common.Hash) bool { return refused[hash] })

	add := func(nonce uint64, id byte) txpoolcfg.DiscardReason {
		txn := newTestTxnSlot(nonce, 0, 1, 2, 21_000)
		txn.IDHash = common.Hash{id}
		var txns TxnSlots
		txns.Append(txn, sender[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txns)
		require.NoError(t, err)
		require.Len(t, reasons, 1)
		return reasons[0]
	}
	refused[common.Hash{1}] = true
	require.Equal(t, txpoolcfg.Refused, add(0, 1))
	require.Equal(t, txpoolcfg.Success, add(0, 2))
	pending, baseFee, queued := pool.CountContent()
	require.Equal(t, 1, pending+baseFee+queued)
	require.True(t, refetchableDiscard(txpoolcfg.Refused))
}

// TestRefusedTransactionsStayInTheNode: a pooled transaction the node comes
// to refuse is neither announced nor served, flushed or not, and its sender's
// nonce chain keeps its order.
func TestRefusedTransactionsStayInTheNode(t *testing.T) {
	ctx, pool, db, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	refused := map[common.Hash]bool{}
	pool.SetRefuses(func(hash common.Hash) bool { return refused[hash] })
	first, second := newTestSenderTxnSlot(t, sender, 0), newTestSenderTxnSlot(t, sender, 1)
	want := bytes.Clone(second.Rlp)
	var slots TxnSlots
	slots.Append(first, sender[:], true)
	slots.Append(second, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, slots)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
	_, err = pool.flushNoFsync(ctx)
	require.NoError(t, err)

	refused[first.IDHash] = true
	tx, err := db.BeginRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	got, err := pool.GetRlp(tx, first.IDHash[:])
	require.NoError(t, err)
	require.Nil(t, got, "a refused body is not served")
	got, err = pool.GetRlp(tx, second.IDHash[:])
	require.NoError(t, err)
	require.Equal(t, want, got)
	// A reply to many hashes reads the pool in one batch.
	reply, err := (&Fetch{pool: pool}).encodePooledReply(tx, slices.Concat(first.IDHash[:], second.IDHash[:], make([]byte, 62*length.Hash)), 1)
	require.NoError(t, err)
	require.Equal(t, EncodePooledTransactions66([][]byte{want}, 1, nil), reply, "a refused body is not served in a batch")
	_, _, hashes, ok := pool.announcementsForNewPeers()
	require.True(t, ok)
	require.Equal(t, second.IDHash[:], hashes, "a refused transaction is not announced")
	require.Equal(t, []uint64{0, 1}, providedNonces(t, ctx, pool))
}

// TestRefusedRemoteTransactionNotAnnounced: a peer's transaction the node
// refuses is not announced while it waits for validation.
func TestRefusedRemoteTransactionNotAnnounced(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	slot := newTestSenderTxnSlot(t, sender, 0)
	pool.SetRefuses(func(hash common.Hash) bool { return hash == slot.IDHash })
	var txns TxnSlots
	txns.Append(slot, sender[:], false)
	pool.AddRemoteTxns(ctx, txns, gointerfaces.ConvertHashToH512([64]byte{1}), nil)
	require.Len(t, pool.unprocessedRemoteTxns.Txns, 1)
	_, _, hashes, ok := pool.announcementsForNewPeers()
	require.True(t, ok)
	require.Empty(t, hashes)
}

// TestRefusedUnwindForgetsMined: a mined transaction unwound while refused
// stays out of the pool and, once the refusal ends, is no longer known as
// mined, so a peer's copy is fetched.
func TestRefusedUnwindForgetsMined(t *testing.T) {
	ctx, pool, db, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	slot := newTestSenderTxnSlot(t, sender, 0)
	refused := false
	pool.SetRefuses(func(hash common.Hash) bool { return refused && hash == slot.IDHash })
	var txns TxnSlots
	txns.Append(slot, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	mined := newBlockChangeForAccounts(common.Hash{1}, 1, sender)
	mined.ChangeBatch[0].BlockHeight = 1
	require.NoError(t, pool.OnNewBlock(ctx, mined, TxnSlots{}, TxnSlots{}, txns))
	require.Empty(t, pool.byHash)

	refused = true
	unwind := newBlockChangeForAccounts(common.Hash{2}, 0, sender)
	unwind.ChangeBatch[0].Direction = remoteproto.Direction_UNWIND
	var unwound TxnSlots
	unwound.Append(slot, sender[:], false)
	require.NoError(t, pool.OnNewBlock(ctx, unwind, unwound, TxnSlots{}, TxnSlots{}))
	require.Empty(t, pool.byHash)

	refused = false
	tx, err := db.BeginRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	known, err := pool.IdHashKnown(tx, slot.IDHash[:])
	require.NoError(t, err)
	require.False(t, known)
}

func TestIdHashKnownDiscardReasons(t *testing.T) {
	ctx, pool, poolDB, _, _ := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	hash := common.Hash{1}
	for _, tc := range []struct {
		reason txpoolcfg.DiscardReason
		known  bool
	}{
		{txpoolcfg.NonceTooDistant, false},
		{txpoolcfg.NonceTooLow, true},
		{txpoolcfg.IntrinsicGas, true},
		{txpoolcfg.UnmatchedBlobTxExt, false}, // the delivered sidecar was bad, not the txn: another peer's body is welcome
	} {
		t.Run(tc.reason.String(), func(t *testing.T) {
			pool.discardReasonsLRU.Add(string(hash[:]), tc.reason)
			require.NoError(t, poolDB.View(ctx, func(tx kv.Tx) error {
				known, err := pool.IdHashKnown(tx, hash[:])
				require.NoError(t, err)
				require.Equal(t, tc.known, known)
				return nil
			}))
		})
	}
}

func TestHeldOrQueuedIdHashesSeparatesHeldQueuedAndRejected(t *testing.T) {
	ctx, pool, poolDB, _, _ := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	held, queued, rejected, unknown, replaced := common.Hash{1}, common.Hash{2}, common.Hash{3}, common.Hash{4}, common.Hash{5}
	pool.byHash[string(held[:])] = &metaTxn{TxnSlot: &TxnSlot{IDHash: held}}
	pool.unprocessedRemoteByHash[string(queued[:])] = &TxnSlot{IDHash: queued}
	frame := common.Hash{6}
	pool.remoteFrames.pending[string(frame[:])] = struct{}{} // left the remote queue, simulation still running
	pool.discardReasonsLRU.Add(string(rejected[:]), txpoolcfg.UnmatchedBlobTxExt)
	pool.discardReasonsLRU.Add(string(replaced[:]), txpoolcfg.ReplacedByHigherTip) // a refetched body would be dropped as known
	require.NoError(t, poolDB.Update(ctx, func(tx kv.RwTx) error {                 // its pool row is not removed yet
		return tx.Put(kv.PoolTransaction, rejected[:], []byte{1})
	}))
	require.NoError(t, poolDB.View(ctx, func(tx kv.Tx) error {
		gotHeld, gotQueued, err := pool.HeldOrQueuedIdHashes(tx, slices.Concat(held[:], queued[:], rejected[:], unknown[:], replaced[:], frame[:]))
		require.NoError(t, err)
		require.Equal(t, Hashes(slices.Concat(held[:], replaced[:])), gotHeld, "a discard that a refetch cannot change ends the retries")
		require.Equal(t, Hashes(slices.Concat(queued[:], frame[:])), gotQueued, "a rejected or unknown txn is neither held nor queued")
		return nil
	}))
}

func TestRejectedTransactionsCleanSenderActivity(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	pool.cfg.MaxNonceGap = 64

	for range 3 {
		var txns TxnSlots
		txn := newTestTxnSlot(65, 0, 1, 2, 21_000)
		txn.IDHash[0] = 1
		txns.Append(txn, sender[:], true)

		reasons, err := pool.AddLocalTxns(ctx, txns)
		require.NoError(t, err)
		require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooDistant}, reasons)
		require.Empty(t, pool.senders.senderIDs)
		require.Empty(t, pool.senders.senderID2Addr)
		require.Empty(t, pool.senderLastActivity)

		_, err = pool.flushNoFsync(ctx)
		require.NoError(t, err)
		require.Empty(t, pool.senderLastActivity)
	}
}

func TestFlushSenderActivity(t *testing.T) {
	for _, tc := range []struct {
		name      string
		remaining int
	}{
		{"last transaction", 0},
		{"sender still active", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
			var txns TxnSlots
			for i := 0; i <= tc.remaining; i++ {
				txn := newTestTxnSlot(uint64(i+1), 0, 1, 2, 21_000)
				txn.IDHash[0] = byte(i + 1)
				txns.Append(txn, sender[:], true)
			}
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			for _, reason := range reasons {
				require.Equal(t, txpoolcfg.Success, reason)
			}
			senderID := txns.Txns[0].SenderID
			require.Contains(t, pool.senderLastActivity, senderID)
			lastActivity := pool.senderLastActivity[senderID]
			mt := pool.byHash[string(txns.Txns[0].IDHash[:])]
			require.NotNil(t, mt)

			pool.lock.Lock()
			pool.removeFromSubPool(mt, "test")
			pool.discardLocked(mt, txpoolcfg.NonceTooLow)
			pool.lock.Unlock()
			_, err = pool.flushNoFsync(ctx)
			require.NoError(t, err)

			if tc.remaining == 0 {
				require.Empty(t, pool.senders.senderIDs)
				require.Empty(t, pool.senders.senderID2Addr)
				require.Empty(t, pool.senderLastActivity)
			} else {
				require.Equal(t, senderID, pool.senders.senderIDs[sender])
				require.Contains(t, pool.senderLastActivity, senderID)
				require.Equal(t, lastActivity, pool.senderLastActivity[senderID])
				require.True(t, pool.all.hasTxns(senderID))
			}
		})
	}
}

func TestPoolDeclaredGasCap(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config *chain.Config
		cap    uint64
	}{
		{"before Osaka", testforks.Forks["Prague"], params.MaxTxnGasLimit},
		{"Amsterdam", chain.AllProtocolChanges, math.MaxUint32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash, tc.config)
			pool.blockGasLimit.Store(2 * tc.cap)
			var txns TxnSlots
			for i, gas := range []uint64{tc.cap, tc.cap + 1} {
				slot := newTestTxnSlot(uint64(i), 0, 1, 2, gas)
				slot.IDHash[0] = byte(i + 1)
				txns.Append(slot, sender[:], true)
			}
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.GasLimitTooHigh}, reasons)
			pending, baseFee, queued := pool.CountContent()
			require.Equal(t, 1, pending+baseFee+queued)
			require.NotContains(t, pool.byHash, string(txns.Txns[1].IDHash[:]))
		})
	}
}

func TestAddLocalTxnsRejectsTipAboveFeeCap(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)

	tests := []struct {
		name string
		txn  *TxnSlot
	}{
		{
			name: "dynamic fee",
			txn:  newTestTxnSlot(0, 0, 2, 1, 21_000),
		},
		{
			name: "blob",
			txn:  newTestBlobTxnSlot(0, 0, 2, 1, 21_000),
		},
		{
			name: "set code",
			txn:  newTestSetCodeTxnSlot(0, 0, 2, 1, 21_000),
		},
	}

	for i, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			txn := test.txn
			txn.IDHash[0] = byte(i + 1)
			var txns TxnSlots
			txns.Append(txn, sender[:], true)

			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.TipAboveFeeCap}, reasons)

			pending, baseFee, queued := pool.CountContent()
			require.Zero(t, pending+baseFee+queued)
		})
	}
}

func TestAddLocalTxnsLimitsDelegatedSender(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, testDelegation.Hash)

	first := newTestTxnSlot(0, 0, 1, 2, 21_000)
	first.IDHash[0] = 1
	var txns TxnSlots
	txns.Append(first, sender[:], true)

	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	second := newTestTxnSlot(1, 0, 1, 2, 21_000)
	second.IDHash[0] = 2
	txns = TxnSlots{}
	txns.Append(second, sender[:], true)

	reasons, err = pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.DelegatedTxnLimit}, reasons)

	pending, baseFee, queued := pool.CountContent()
	require.Equal(t, 1, pending+baseFee+queued)
}

func TestAddLocalTxnsRejectsGappedDelegatedSender(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, testDelegation.Hash)

	txn := newTestTxnSlot(1, 0, 1, 2, 21_000)
	txn.IDHash[0] = 1
	var txns TxnSlots
	txns.Append(txn, sender[:], true)

	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.DelegatedNonceGap}, reasons)

	pending, baseFee, queued := pool.CountContent()
	require.Zero(t, pending+baseFee+queued)
}

func TestAddLocalTxnsAllowsDelegatedSenderReplacement(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, testDelegation.Hash)

	first := newTestTxnSlot(0, 0, 1, 2, 21_000)
	first.IDHash[0] = 1
	var txns TxnSlots
	txns.Append(first, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	replacement := newTestTxnSlot(0, 0, 2, 3, 21_000)
	replacement.IDHash[0] = 2
	txns = TxnSlots{}
	txns.Append(replacement, sender[:], true)
	reasons, err = pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	pending, baseFee, queued := pool.CountContent()
	require.Equal(t, 1, pending+baseFee+queued)
	require.NotContains(t, pool.byHash, string(first.IDHash[:]))
	require.Contains(t, pool.byHash, string(replacement.IDHash[:]))
}

func TestBogotaSenderCodeUnavailable(t *testing.T) {
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = common.NewUint64(0)
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.NewCode([]byte{0}).Hash, config)
	var txns TxnSlots
	txns.Append(newTestTxnSlot(0, 0, 1, 2, 21_000), sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.ErrGetSenderInfo}, reasons)
}

func TestBogotaRefreshesSenderCodeFromCommittedState(t *testing.T) {
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = common.NewUint64(0)
	for name, cache := range map[string]kvcache.Cache{"coherent": kvcache.New(kvcache.DefaultCoherentConfig), "latest batch": kvcache.NewLatestBatchCache()} {
		t.Run(name, func(t *testing.T) {
			ctx, pool, _, db := newTestPool(t, config)
			pool._stateCache = cache
			sender, other := common.Address{1}, common.Address{2}
			update := newBlockChangeForAccounts(common.Hash{1}, 0, sender, other)
			require.NoError(t, pool.OnNewBlock(ctx, update, TxnSlots{}, TxnSlots{}, TxnSlots{}))
			var pending TxnSlots
			for i, addr := range []common.Address{sender, other} {
				slot := newTestTxnSlot(0, 0, 1, uint64(i+2), 100_000)
				slot.Txn.SetSender(accounts.InternAddress(addr))
				pending.Append(encodeRemoteTxn(t, slot), addr[:], true)
			}
			reasons, err := pool.AddLocalTxns(ctx, pending)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)

			retired := accounts.NewCode(types.AddressToECDSADisabledDelegation(accounts.InternAddress(common.Address{2})))
			for i, code := range []accounts.Code{testDelegation, retired} {
				version := uint64(i + 1)
				update := newBlockChangeForAccounts(common.Hash{byte(version + 1)}, uint64(i), sender, other)
				update.ChangeBatch[0].BlockHeight = version
				update.StateChangesIncomplete = i == 1
				changes := update.ChangeBatch[0].Changes
				account := accounts.Account{Balance: *uint256.NewInt(common.Ether), CodeHash: code.Hash}
				changes[0].Data = accounts.SerialiseV3(&account)
				require.NoError(t, db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
					sd, err := execctx.NewSharedDomains(ctx, tx, log.New())
					require.NoError(t, err)
					defer sd.Close()
					for _, change := range changes {
						addr := gointerfaces.ConvertH160toAddress(change.Address)
						require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, addr[:], change.Data, version, nil))
					}
					require.NoError(t, sd.DomainPut(kv.CodeDomain, tx, sender[:], code.Bytes, version, nil))
					require.NoError(t, sd.Flush(ctx, tx))
					update.StateVersionId, err = tx.ReadSequence(string(kv.PlainStateVersion))
					return err
				}))
				require.NoError(t, pool.OnNewBlock(ctx, update, TxnSlots{}, TxnSlots{}, TxnSlots{}))
				if i == 0 {
					require.Equal(t, 2, pool.pending.Len(), "delegation keeps the sender eligible")
				} else {
					require.Empty(t, pool.byHash, "retiring the key evicts the sender's transaction and the nonce change evicts the other transaction")
				}
			}
		})
	}
}

func TestBogotaEvictsTransactionsFromECDSADisabledSender(t *testing.T) {
	for _, action := range []remoteproto.Action{remoteproto.Action_UPSERT_CODE, remoteproto.Action_CODE} {
		t.Run(action.String(), func(t *testing.T) { testBogotaEvictsECDSADisabledSender(t, action) })
	}
}

func testBogotaEvictsECDSADisabledSender(t *testing.T, action remoteproto.Action) {
	config := *chain.AllProtocolChanges
	config.BogotaTime = common.NewUint64(0)
	ctx, pool, poolDB, coreDB, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash, &config)
	var txns TxnSlots
	first := newTestSenderTxnSlot(t, sender, 0)
	txns.Append(first, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	changeSenderCode := func(version, height uint64, direction remoteproto.Direction, code []byte) {
		account := accounts.Account{Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.NewCode(code).Hash}
		data := accounts.SerialiseV3(&account)
		writeTestSenderState(t, ctx, coreDB, log.New(), sender, data, version)
		if action == remoteproto.Action_CODE {
			data = nil
		}
		change := &remoteproto.StateChangeBatch{
			StateVersionId: version, PendingBlockBaseFee: 1, BlockGasLimit: 1_000_000,
			ChangeBatch: []*remoteproto.StateChange{{
				Direction: direction, BlockHeight: height, BlockHash: gointerfaces.ConvertHashToH256(common.Hash{byte(height)}),
				Changes: []*remoteproto.AccountChange{{Action: action, Address: gointerfaces.ConvertAddressToH160(sender), Data: data, Code: code}},
			}},
		}
		require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	}
	changeSenderCode(1, 1, remoteproto.Direction_FORWARD, testDelegation.Bytes)
	require.Contains(t, pool.byHash, string(first.IDHash[:]))
	changeSenderCode(2, 2, remoteproto.Direction_FORWARD, types.AddressToECDSADisabledDelegation(accounts.InternAddress(common.Address{19: 0x42})))
	require.NotContains(t, pool.byHash, string(first.IDHash[:]))
	txns.Txns[0] = newTestTxnSlot(0, 0, 2, 3, 21_000)
	txns.Txns[0].IDHash[0]++
	reasons, err = pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.InvalidSender}, reasons)

	changeSenderCode(3, 1, remoteproto.Direction_UNWIND, testDelegation.Bytes)
	require.NoError(t, poolDB.View(ctx, func(tx kv.Tx) error {
		hash := first.IDHash[:]
		unknown, err := pool.FilterKnownIdHashes(tx, hash)
		require.NoError(t, err)
		require.Equal(t, Hashes(hash), unknown, "the pool should request the transaction when a peer announces it again")
		known, err := pool.IdHashKnown(tx, hash)
		require.NoError(t, err)
		require.False(t, known, "the pool should accept the transaction body for validation")
		return nil
	}))
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, submitRemoteTxns(t, pool, sender, first))
	require.Contains(t, pool.byHash, string(first.IDHash[:]))
}

func TestOnNewBlockLimitsNewlyDelegatedSender(t *testing.T) {
	ctx, pool, _, coreDB, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)

	var txns TxnSlots
	for i := range 3 {
		nonce := uint64(i)
		txn := newTestTxnSlot(nonce, 0, 1, 2, 21_000)
		txn.IDHash[0] = byte(nonce + 1)
		txns.Append(txn, sender[:], true)
	}

	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{
		txpoolcfg.Success,
		txpoolcfg.Success,
		txpoolcfg.Success,
	}, reasons)

	account := accounts.Account{
		Nonce:    1,
		Balance:  *uint256.NewInt(common.Ether),
		CodeHash: testDelegation.Hash,
	}
	writeTestSenderState(t, ctx, coreDB, log.New(), sender, accounts.SerialiseV3(&account), 1)
	change := &remoteproto.StateChangeBatch{
		StateVersionId:      1,
		PendingBlockBaseFee: 1,
		BlockGasLimit:       1_000_000,
		ChangeBatch: []*remoteproto.StateChange{{
			BlockHeight: 1,
			BlockHash:   gointerfaces.ConvertHashToH256(common.Hash{1}),
			Changes: []*remoteproto.AccountChange{{
				Action:  remoteproto.Action_UPSERT_CODE,
				Code:    testDelegation.Bytes,
				Address: gointerfaces.ConvertAddressToH160(sender),
				Data:    accounts.SerialiseV3(&account),
			}},
		}},
	}
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))

	pending, baseFee, queued := pool.CountContent()
	require.Equal(t, 1, pending+baseFee+queued)
	require.NotContains(t, pool.byHash, string(txns.Txns[0].IDHash[:]))
	require.Contains(t, pool.byHash, string(txns.Txns[1].IDHash[:]))
	require.NotContains(t, pool.byHash, string(txns.Txns[2].IDHash[:]))
}

func TestFromDBSkipsInvalidTransactions(t *testing.T) {
	ctx, pool, poolDB, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)

	invalidTxn := newTestTxnSlot(0, 0, 2, 1, 21_000)
	validTxn := newTestTxnSlot(0, 0, 1, 2, 21_000)
	require.NoError(t, poolDB.Update(ctx, func(tx kv.RwTx) error {
		for _, txn := range []*TxnSlot{invalidTxn, validTxn} {
			var encoded bytes.Buffer
			if err := txn.Txn.MarshalBinary(&encoded); err != nil {
				return err
			}
			value := make([]byte, len(sender)+encoded.Len())
			copy(value, sender[:])
			copy(value[len(sender):], encoded.Bytes())
			hash := txn.Txn.Hash()
			if err := tx.Put(kv.PoolTransaction, hash[:], value); err != nil {
				return err
			}
		}
		return nil
	}))

	require.NoError(t, pool.fromDB(ctx))

	validHash := validTxn.Txn.Hash()
	invalidHash := invalidTxn.Txn.Hash()
	require.Contains(t, pool.byHash, string(validHash[:]))
	require.NotContains(t, pool.byHash, string(invalidHash[:]))
}

func TestFromDBRestoresPersistedTxnsAfterInitialReset(t *testing.T) {
	ctx, pool, poolDB, coreDB := newTestPool(t)
	sender := common.Address{1}
	account := accounts.Account{Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.EmptyCodeHash}
	writeTestSenderState(t, ctx, coreDB, log.New(), sender, accounts.SerialiseV3(&account), 1)

	txn := newTestTxnSlot(0, 0, 1, 2, 21_000)
	hash := txn.Txn.Hash()
	var encoded bytes.Buffer
	require.NoError(t, txn.Txn.MarshalBinary(&encoded))
	require.NoError(t, poolDB.Update(ctx, func(tx kv.RwTx) error {
		return tx.Put(kv.PoolTransaction, hash[:], append(sender[:], encoded.Bytes()...))
	}))
	require.NoError(t, poolDB.View(ctx, func(tx kv.Tx) error {
		got, err := pool.GetRlp(tx, hash[:])
		require.NoError(t, err)
		require.Equal(t, encoded.Bytes(), got, "hash lookup must also serve rows before pool restoration")
		return nil
	}))

	reset := newBlockChangeForAccounts(common.Hash{1}, 0, sender)
	reset.StateVersionId = 1
	reset.StateChangesIncomplete = true
	require.NoError(t, pool.OnNewBlock(ctx, reset, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.NoError(t, pool.fromDB(ctx))

	require.Contains(t, pool.byHash, string(hash[:]))
}

// Rejections that depend on the sender's state are deleted too: a kept row is not in
// memory but still makes the hash look known.
func TestFromDBDeletesRejectedRows(t *testing.T) {
	ctx, pool, poolDB, coreDB := newTestPool(t)
	pool.cfg.MaxNonceGap = 1
	sender := common.Address{1}
	account := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.EmptyCodeHash}
	writeTestSenderState(t, ctx, coreDB, log.New(), sender, accounts.SerialiseV3(&account), 1)

	nonceTooLow := newTestTxnSlot(0, 0, 1, 2, 21_000)
	valid := newTestTxnSlot(1, 0, 1, 2, 21_000)
	insufficientFunds := newTestTxnSlot(2, 0, 1, 100_000_000_000_000, 21_000)
	nonceGap := newTestTxnSlot(10, 0, 1, 2, 21_000)
	require.NoError(t, poolDB.Update(ctx, func(tx kv.RwTx) error {
		for _, txn := range []*TxnSlot{nonceTooLow, valid, insufficientFunds, nonceGap} {
			var encoded bytes.Buffer
			if err := txn.Txn.MarshalBinary(&encoded); err != nil {
				return err
			}
			hash := txn.Txn.Hash()
			if err := tx.Put(kv.PoolTransaction, hash[:], append(sender[:], encoded.Bytes()...)); err != nil {
				return err
			}
		}
		return nil
	}))

	reset := newBlockChangeForAccounts(common.Hash{1}, 1, sender)
	reset.StateVersionId = 1
	require.NoError(t, pool.OnNewBlock(ctx, reset, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.NoError(t, pool.fromDB(ctx))
	require.Len(t, pool.deletedTxns, 3, "each rejected or evicted row must be queued once")
	_, err := pool.flush(ctx)
	require.NoError(t, err)

	require.NoError(t, poolDB.View(ctx, func(tx kv.Tx) error {
		for name, want := range map[string]struct {
			txn  *TxnSlot
			kept bool
		}{
			"nonce too low":      {nonceTooLow, false},
			"valid":              {valid, true},
			"insufficient funds": {insufficientFunds, false},
			"evicted nonce gap":  {nonceGap, false},
		} {
			hash := want.txn.Txn.Hash()
			has, err := tx.Has(kv.PoolTransaction, hash[:])
			require.NoError(t, err)
			require.Equal(t, want.kept, has, name)
		}
		return nil
	}))
}

// On reload, addLocked drops blob txns below p.pendingBlobFee, and the next flush deletes their rows.
func TestFromDBSkipsUnderpricedBlobTxns(t *testing.T) {
	const blobFee = 1_000_000
	ctx, pool, poolDB, _ := newTestPool(t)
	pricedSender, underpricedSender := common.Address{1}, common.Address{2}

	blobTxn := func(sender common.Address, blobFeeCap uint64) ([]byte, common.Hash) {
		wrapped := types.MakeV1WrappedBlobTxn(chain.AllProtocolChanges.ChainID)
		wrapped.Tx.MaxFeePerBlobGas = *uint256.NewInt(blobFeeCap)
		wrapped.Tx.FeeCap = *uint256.NewInt(1_000_000_000)
		wrapped.Tx.TipCap = *uint256.NewInt(1_000_000_000)
		var encoded bytes.Buffer
		require.NoError(t, wrapped.MarshalBinaryWrapped(&encoded))
		return append(sender[:], encoded.Bytes()...), wrapped.Tx.Hash()
	}
	priced, pricedHash := blobTxn(pricedSender, 2*blobFee)
	underpriced, underpricedHash := blobTxn(underpricedSender, blobFee/2)

	require.NoError(t, poolDB.Update(ctx, func(tx kv.RwTx) error {
		if err := tx.Put(kv.PoolTransaction, pricedHash[:], priced); err != nil {
			return err
		}
		return tx.Put(kv.PoolTransaction, underpricedHash[:], underpriced)
	}))

	reset := newBlockChangeForAccounts(common.Hash{1}, 0, pricedSender, underpricedSender)
	reset.PendingBlobFeePerGas = blobFee
	require.NoError(t, pool.OnNewBlock(ctx, reset, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.NoError(t, pool.fromDB(ctx))

	require.Contains(t, pool.byHash, string(pricedHash[:]))
	require.NotContains(t, pool.byHash, string(underpricedHash[:]))
	_, ok := pool.senders.getID(underpricedSender)
	require.True(t, ok)

	_, err := pool.flush(ctx)
	require.NoError(t, err)
	_, ok = pool.senders.getID(underpricedSender)
	require.False(t, ok, "flush must release the sender ID when its only transaction was rejected")
	_, ok = pool.senders.getID(pricedSender)
	require.True(t, ok)
	require.NoError(t, poolDB.View(ctx, func(tx kv.Tx) error {
		has, err := tx.Has(kv.PoolTransaction, underpricedHash[:])
		require.NoError(t, err)
		require.False(t, has)
		return nil
	}))
}

func TestFromDBSkipsBlobTxnWithBadSidecar(t *testing.T) {
	ctx, pool, poolDB, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	wrapped := types.MakeV1WrappedBlobTxn(chain.AllProtocolChanges.ChainID)
	wrapped.Tx.FeeCap = *uint256.NewInt(1_000_000_000)
	wrapped.Tx.TipCap = *uint256.NewInt(1_000_000_000)
	wrapped.Blobs[0][31] ^= 0x01
	var encoded bytes.Buffer
	require.NoError(t, wrapped.MarshalBinaryWrapped(&encoded))
	hash := wrapped.Tx.Hash()
	require.NoError(t, poolDB.Update(ctx, func(tx kv.RwTx) error {
		return tx.Put(kv.PoolTransaction, hash[:], append(sender[:], encoded.Bytes()...))
	}))

	require.NoError(t, pool.fromDB(ctx))

	require.NotContains(t, pool.byHash, string(hash[:]))
}

func TestGetCachedBlobTxnLockedSkipsUnparseableCachedRow(t *testing.T) {
	ctx, pool, poolDB, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)

	hash := common.Hash{0xAB, 0xCD}
	require.NoError(t, poolDB.Update(ctx, func(tx kv.RwTx) error {
		value := make([]byte, len(sender)+3)
		copy(value, sender[:])
		copy(value[len(sender):], []byte{0xff, 0xff, 0xff}) // not valid RLP
		return tx.Put(kv.PoolTransaction, hash[:], value)
	}))

	require.NoError(t, poolDB.View(ctx, func(tx kv.Tx) error {
		pool.lock.Lock()
		defer pool.lock.Unlock()
		mt, err := pool.getCachedBlobTxnLocked(tx, hash[:])
		require.NoError(t, err)
		require.Nil(t, mt)
		return nil
	}))
}

func TestGetCachedBlobTxnLockedSkipsTruncatedCachedRow(t *testing.T) {
	ctx, pool, poolDB, _, _ := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)

	hash := common.Hash{0xAB, 0xCD}
	require.NoError(t, poolDB.Update(ctx, func(tx kv.RwTx) error {
		// shorter than the 20-byte sender prefix v[20:] expects
		return tx.Put(kv.PoolTransaction, hash[:], []byte{0x01, 0x02, 0x03})
	}))

	require.NoError(t, poolDB.View(ctx, func(tx kv.Tx) error {
		pool.lock.Lock()
		defer pool.lock.Unlock()
		mt, err := pool.getCachedBlobTxnLocked(tx, hash[:])
		require.NoError(t, err)
		require.Nil(t, mt)
		return nil
	}))
}

func newAmsterdamPoolWithPendingSelfTransfer(t *testing.T, ctx context.Context, txnGasLimits ...uint64) *TxPool {
	t.Helper()

	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db := mdbxtest.NewTestPoolDB(t)
	pool, err := New(
		ctx,
		make(chan Announcements, 1),
		db,
		coreDB,
		txpoolcfg.DefaultConfig,
		kvcache.New(kvcache.DefaultCoherentConfig),
		chain.AllProtocolChanges,
		nil,
		nil,
		func() {},
		nil,
		nil,
		log.New(),
	)
	require.NoError(t, err)
	pool.started.Store(true)

	account := accounts.Account{
		Balance:  *uint256.NewInt(1 * common.Ether),
		CodeHash: accounts.EmptyCodeHash,
	}
	change := &remoteproto.StateChangeBatch{
		PendingBlockBaseFee: 200_000,
		BlockGasLimit:       40_000_000,
		ChangeBatch: []*remoteproto.StateChange{{
			BlockHeight: 0,
			BlockHash:   gointerfaces.ConvertHashToH256(common.Hash{}),
		}},
	}
	var slots TxnSlots
	for i, gasLimit := range txnGasLimits {
		sender := common.Address{byte(i + 1)}
		change.ChangeBatch[0].Changes = append(change.ChangeBatch[0].Changes, &remoteproto.AccountChange{
			Action:  remoteproto.Action_UPSERT,
			Address: gointerfaces.ConvertAddressToH160(sender),
			Data:    accounts.SerialiseV3(&account),
		})
		slot := newTestTxnSlot(0, 0, 300_000-uint64(i), 300_000-uint64(i), gasLimit)
		slot.Txn.(*types.DynamicFeeTransaction).To = &sender
		slot.Txn.SetSender(accounts.InternAddress(sender))
		slot.IDHash[0] = byte(i + 1)
		slot.Rlp = []byte{byte(i + 1)}
		slot.Size = uint32(len(slot.Rlp))
		slots.Append(slot, sender[:], true)
	}
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	reasons, err := pool.AddLocalTxns(ctx, slots)
	require.NoError(t, err)
	for _, reason := range reasons {
		require.Equal(t, txpoolcfg.Success, reason)
	}
	require.Equal(t, len(txnGasLimits), pool.pending.Len())

	return pool
}

func TestProvideTxnsAmsterdamGasAdmission(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		gas, execution, state uint64
		want                  int
	}{
		{"execution insufficient", 100_000, 50_000, 100_000, 0},
		{"both budgets equal", 100_000, 100_000, 100_000, 1},
		{"above execution cap", 30_000_000, 20_000_000, 40_000_000, 1},
		{"below execution cap", 30_000_000, params.MaxTxnGasLimit - 1, 40_000_000, 0},
		{"at execution cap", 30_000_000, params.MaxTxnGasLimit, 30_000_000, 1},
		{"at block gas limit", 40_000_000, params.MaxTxnGasLimit, 40_000_000, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := newAmsterdamPoolWithPendingSelfTransfer(t, t.Context(), tc.gas)
			txns, err := pool.ProvideTxns(t.Context(),
				txnprovider.WithGasTarget(mdgas.NewFullMdGas(tc.execution, tc.state, 0)))
			require.NoError(t, err)
			require.Len(t, txns, tc.want)
		})
	}
}

func TestPoolBlockGasLimitEquality(t *testing.T) {
	for _, updateSender := range []bool{false, true} {
		name := "block limit update"
		if updateSender {
			name = "sender state update"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			pool := newAmsterdamPoolWithPendingSelfTransfer(t, ctx, 100_000)
			change := &remoteproto.StateChangeBatch{
				PendingBlockBaseFee: 200_000, BlockGasLimit: 100_000,
				ChangeBatch: []*remoteproto.StateChange{{BlockHeight: 1, BlockHash: gointerfaces.ConvertHashToH256(common.Hash{1})}},
			}
			if updateSender {
				account := accounts.Account{Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.EmptyCodeHash}
				change.ChangeBatch[0].Changes = []*remoteproto.AccountChange{{
					Action: remoteproto.Action_UPSERT, Address: gointerfaces.ConvertAddressToH160(common.Address{1}), Data: accounts.SerialiseV3(&account),
				}}
			}
			require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
			require.Equal(t, 1, pool.pending.Len(), "a transaction may use the full block gas limit")
			txns, err := pool.ProvideTxns(ctx, txnprovider.WithGasTarget(mdgas.NewFullMdGas(100_000, 100_000, 0)))
			require.NoError(t, err)
			require.Len(t, txns, 1, "a pending transaction at the gas limit must be selectable")
		})
	}
}

func TestOnNewBlockKeepsTxnAtBlockGasLimitPending(t *testing.T) {
	ctx := t.Context()
	pool := newAmsterdamPoolWithPendingSelfTransfer(t, ctx, 40_000_000)
	change := &remoteproto.StateChangeBatch{
		PendingBlockBaseFee: 200_000,
		BlockGasLimit:       50_000_000,
		ChangeBatch: []*remoteproto.StateChange{{
			BlockHeight: 0,
			BlockHash:   gointerfaces.ConvertHashToH256(common.Hash{}),
		}},
	}
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Equal(t, 1, pool.pending.Len())

	change.BlockGasLimit = 40_000_000
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Equal(t, 1, pool.pending.Len())
	require.Equal(t, 0, pool.queued.Len())
}

func TestProvideTxnsUsesRemainingGasForAdmission(t *testing.T) {
	pool := newAmsterdamPoolWithPendingSelfTransfer(t, t.Context(), 100_000, 100_000)
	for _, tc := range []struct {
		execution uint64
		want      int
	}{
		{124_000, 2},
		{112_000, 2},
		{111_999, 1},
		{100_000, 1},
	} {
		txns, err := pool.ProvideTxns(t.Context(),
			txnprovider.WithGasTarget(mdgas.NewFullMdGas(tc.execution, 100_000, 0)))
		require.NoError(t, err)
		require.Len(t, txns, tc.want, "execution gas: %d", tc.execution)
	}
}

func TestProvideTxnsRejectsFrameAboveExecutionGasTarget(t *testing.T) {
	pool := newAmsterdamPoolWithPendingSelfTransfer(t, t.Context(), 100_000)
	frameTxn := &types.FrameTransaction{
		SenderAddress: common.Address{1}, Frames: []types.Frame{{Limits: mdgas.MdGas{Execution: 87_525}}},
	}
	pool.pending.best.ms[0].TxnSlot.Txn = frameTxn
	txns, err := pool.ProvideTxns(t.Context(),
		txnprovider.WithGasTarget(mdgas.NewFullMdGas(50_000, 100_000, 0)))
	require.NoError(t, err)
	require.Empty(t, txns)
}

func TestProvideTxnsContinuesAfterGasRejection(t *testing.T) {
	pool := newAmsterdamPoolWithPendingSelfTransfer(t, t.Context(), 100_000, 12_000)
	first, second := pool.pending.best.ms[0].TxnSlot, pool.pending.best.ms[1].TxnSlot
	require.Equal(t, uint64(100_000), first.GetGas())
	yielded := mapset.NewThreadUnsafeSet[[32]byte]()
	txns, err := pool.ProvideTxns(t.Context(),
		txnprovider.WithTxnIdsFilter(yielded),
		txnprovider.WithGasTarget(mdgas.NewFullMdGas(50_000, 100_000, 0)))
	require.NoError(t, err)
	require.Equal(t, []types.Transaction{second.Txn}, txns)
	require.False(t, yielded.Contains(first.IDHash))
	require.True(t, yielded.Contains(second.IDHash))
	require.Equal(t, 2, pool.pending.Len())

	txns, err = pool.ProvideTxns(t.Context(),
		txnprovider.WithTxnIdsFilter(yielded),
		txnprovider.WithGasTarget(mdgas.NewFullMdGas(100_000, 100_000, 0)))
	require.NoError(t, err)
	require.Equal(t, []types.Transaction{first.Txn}, txns)
}

func TestProvideTxnsReportsMissingWireSize(t *testing.T) {
	pool := newAmsterdamPoolWithPendingSelfTransfer(t, t.Context(), 100_000)
	slot := pool.pending.best.ms[0].TxnSlot
	slot.Rlp, slot.Size = nil, 0
	var logs bytes.Buffer
	pool.logger.SetHandler(log.LvlFilterHandler(log.LvlError, log.StreamHandler(&logs, log.LogfmtFormat())))

	txns, err := pool.ProvideTxns(t.Context())
	require.NoError(t, err)
	require.Empty(t, txns, "a transaction with unknown size cannot be charged to the byte budget")
	require.Contains(t, logs.String(), common.Hash(slot.IDHash).Hex())
}

func TestBestRejectsTxnAboveAmsterdamStateGasTarget(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	const gasLimit = uint64(100_000)
	pool := newAmsterdamPoolWithPendingSelfTransfer(t, ctx, gasLimit)

	var selected TxnsRlp
	_, count, err := pool.best(
		ctx,
		1,
		&selected,
		0,
		common.Hash{},
		nil,
		mdgas.NewFullMdGas(gasLimit, gasLimit-1, math.MaxUint64),
		nil,
		math.MaxInt,
	)
	require.NoError(t, err)
	require.Zero(t, count)
}

// TestBestYieldsTxnBelowLegacyMinGasPostAmsterdam pins the EIP-2780 floor in
// best. With execution gas left between TX_BASE_COST and the legacy 21,000, a
// zero-value self-transfer is still includable, so the scan must keep going
// instead of breaking out on the pre-Amsterdam threshold.
func TestBestYieldsTxnBelowLegacyMinGasPostAmsterdam(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	const gasLimit = uint64(15_000)
	require.Less(t, gasLimit, params.TxGas)
	require.GreaterOrEqual(t, gasLimit, params.TxBaseEIP2780)

	pool := newAmsterdamPoolWithPendingSelfTransfer(t, ctx, gasLimit)

	var selected TxnsRlp
	_, count, err := pool.best(
		ctx,
		1,
		&selected,
		0,
		common.Hash{},
		nil,
		mdgas.NewFullMdGas(gasLimit, gasLimit, math.MaxUint64),
		nil,
		math.MaxInt,
	)
	require.NoError(t, err)
	require.Equal(t, 1, count)
}

func writeTestSenderState(t testing.TB, ctx context.Context, coreDB kv.TemporalRwDB, logger log.Logger, addr [20]byte, value []byte, txNum uint64) {
	tx, err := coreDB.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	sd, err := execctx.NewSharedDomains(ctx, tx, logger)
	require.NoError(t, err)
	sd.SetDisableInlineTouchKey(true)

	require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, addr[:], value, txNum, nil))
	require.NoError(t, sd.Flush(ctx, tx))
	sd.Close()
	require.NoError(t, tx.Commit())
}

func TestNonceFromAddress(t *testing.T) {
	assert, require := assert.New(t), require.New(t)
	ch := make(chan Announcements, 100)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db := mdbxtest.NewTestPoolDB(t)
	cfg := txpoolcfg.DefaultConfig
	sendersCache := kvcache.New(kvcache.DefaultCoherentConfig)
	pool, err := New(ctx, ch, db, coreDB, cfg, sendersCache, chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, log.New())
	require.NoError(err)
	pool.started.Store(true)
	require.NotNil(pool)
	var stateVersionID uint64 = 0
	pendingBaseFee := uint64(200000)
	// start blocks from 0, set empty hash - then kvcache will also work on this
	h1 := gointerfaces.ConvertHashToH256([32]byte{})
	change := &remoteproto.StateChangeBatch{
		StateVersionId:      stateVersionID,
		PendingBlockBaseFee: pendingBaseFee,
		BlockGasLimit:       1000000,
		ChangeBatch: []*remoteproto.StateChange{
			{BlockHeight: 0, BlockHash: h1},
		},
	}
	var addr [20]byte
	addr[0] = 1
	acc := accounts.Account{
		Nonce:       2,
		Balance:     *uint256.NewInt(1 * common.Ether),
		CodeHash:    accounts.EmptyCodeHash,
		Incarnation: 1,
	}
	v := accounts.SerialiseV3(&acc)
	change.ChangeBatch[0].Changes = append(change.ChangeBatch[0].Changes, &remoteproto.AccountChange{
		Action:  remoteproto.Action_UPSERT,
		Address: gointerfaces.ConvertAddressToH160(addr),
		Data:    v,
	})
	tx, err := db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	err = pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{})
	require.NoError(err)

	{
		var txnSlots TxnSlots
		txnSlot1 := newTestTxnSlot(3, 0, 300000, 300000, 100000)
		txnSlot1.IDHash[0] = 1
		txnSlots.Append(txnSlot1, addr[:], true)

		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.Success, reason, reason.String())
		}
	}

	{
		txnSlots := TxnSlots{}
		txnSlot2 := newTestTxnSlot(4, 0, 300000, 300000, 100000)
		txnSlot2.IDHash[0] = 2
		txnSlot3 := newTestTxnSlot(6, 0, 300000, 300000, 100000)
		txnSlot3.IDHash[0] = 3
		txnSlots.Append(txnSlot2, addr[:], true)
		txnSlots.Append(txnSlot3, addr[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.Success, reason, reason.String())
		}
		nonce, ok := pool.NonceFromAddress(addr)
		assert.True(ok)
		assert.Equal(uint64(6), nonce)
	}
	// test too expensive tx
	{
		var txnSlots TxnSlots
		txnSlot1 := newTestTxnSlot(3, 0, 300000, 9*common.Ether, 100000)
		txnSlot1.IDHash[0] = 4
		txnSlots.Append(txnSlot1, addr[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.InsufficientFunds, reason, reason.String())
		}
	}

	// test too low nonce
	{
		var txnSlots TxnSlots
		txnSlot1 := newTestTxnSlot(1, 0, 300000, 300000, 100000)
		txnSlot1.IDHash[0] = 5
		txnSlots.Append(txnSlot1, addr[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.NonceTooLow, reason, reason.String())
		}
	}
}

func TestSetCodePrerequisiteRejections(t *testing.T) {
	for _, tc := range []struct {
		name     string
		config   *chain.Config
		creation bool
		want     txpoolcfg.DiscardReason
	}{
		{"before Prague", chain.TestChainBerlinConfig, true, txpoolcfg.TypeNotActivated},
		{"contract creation", chain.TestChainOsakaConfig, true, txpoolcfg.InvalidCreateTxn},
		{"missing authorizations", chain.TestChainOsakaConfig, false, txpoolcfg.NoAuthorizations},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash, tc.config)
			slot := newTestSetCodeTxnSlot(0, 0, 1, 2, 100_000)
			tx := slot.Txn.(*types.SetCodeTransaction)
			tx.Authorizations = nil
			if tc.creation {
				tx.To = nil
			}
			var txns TxnSlots
			txns.Append(slot, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{tc.want}, reasons)
		})
	}
}

func TestSetCodeAuthorizationAdmission(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	authority := crypto.PubkeyToAddress(key.PublicKey)

	for _, tc := range []struct {
		name   string
		gas    uint64
		feeCap uint64
		reason txpoolcfg.DiscardReason
	}{
		{"gas limit", params.MaxTxnGasLimit + 1, 2, txpoolcfg.GasLimitTooHigh},
		{"intrinsic gas", 21_000, 2, txpoolcfg.IntrinsicGas},
		{"insufficient funds", 100_000, common.Ether, txpoolcfg.InsufficientFunds},
		{"accepted", 100_000, 2, txpoolcfg.Success},
	} {
		for _, local := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/local=%t", tc.name, local), func(t *testing.T) {
				ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
				auth, err := types.SignAuthorization(key, pool.chainID, common.Address{2}, 0)
				require.NoError(t, err)
				txn := newTestSetCodeTxnSlot(0, 0, 0, tc.feeCap, tc.gas).Txn.(*types.SetCodeTransaction)
				txn.ChainID = pool.chainID
				txn.Authorizations = []types.Authorization{auth, {}}
				var encoded bytes.Buffer
				require.NoError(t, txn.MarshalBinary(&encoded))
				parseCtx := NewTxnParseContext(pool.chainID)
				parseCtx.WithSender(false)
				parseCtx.ValidateRLP(ValidateSerializedTxn)
				var slot TxnSlot
				_, err = parseCtx.ParseTransaction(encoded.Bytes(), 0, &slot, nil, false, false, nil)
				require.NoError(t, err)

				var txns TxnSlots
				txns.Append(&slot, sender[:], local)
				var reasons []txpoolcfg.DiscardReason
				if local {
					reasons, err = pool.AddLocalTxns(ctx, txns)
				} else {
					pool.AddRemoteTxns(ctx, txns, nil, nil)
					reasons, err = pool.processRemoteBatch(ctx)
				}
				require.NoError(t, err)
				require.Equal(t, []txpoolcfg.DiscardReason{tc.reason}, reasons)
				require.Empty(t, pool.unprocessedRemoteTxns.Txns)
				require.Empty(t, pool.unprocessedRemoteByHash)
				if tc.reason == txpoolcfg.Success {
					require.Contains(t, pool.byHash, string(slot.IDHash[:]))
					require.Equal(t, []AuthAndNonce{{authority, 0}}, slot.AuthAndNonces)
					require.Contains(t, pool.auths, AuthAndNonce{authority, 0})
				} else {
					require.NotContains(t, pool.byHash, string(slot.IDHash[:]))
					require.Empty(t, slot.AuthAndNonces)
					require.Empty(t, pool.auths)
				}
			})
		}
	}
}

func TestMultipleAuthorizations(t *testing.T) {
	addrA := common.HexToAddress("0xa")
	addrB := common.HexToAddress("0xb")
	cases := []struct {
		title          string
		sender         common.Address
		senderNonce    uint64
		authority      *common.Address
		authNonce      uint64
		feecap         uint64
		tipcap         uint64
		expectedReason txpoolcfg.DiscardReason
		replacedAuth   *AuthAndNonce
	}{
		{
			title:          "a setcode txn with sender=A and authority=B",
			sender:         addrA,
			senderNonce:    0,
			authority:      &addrB,
			authNonce:      0,
			feecap:         100_000,
			tipcap:         100_000,
			expectedReason: txpoolcfg.Success,
		},
		{
			title:          "A's own authorization with correct sender nonce, and same nonce for authorization",
			sender:         addrA,
			senderNonce:    1,
			authority:      &addrA,
			authNonce:      1,
			feecap:         100_000,
			tipcap:         100_000,
			expectedReason: txpoolcfg.InvalidAuthorizationNonce,
		},
		{
			title:          "own authorization with correct sender nonce, and one higher authority nonce",
			sender:         addrA,
			senderNonce:    1,
			authority:      &addrA,
			authNonce:      2,
			feecap:         100_000,
			tipcap:         100_000,
			expectedReason: txpoolcfg.Success,
		},
		{
			title:          "A sends senderNonce=(prev auth nonce) wtih existing own authorization of A ",
			sender:         addrA,
			senderNonce:    2,
			authority:      nil,
			authNonce:      0,
			feecap:         100_000,
			tipcap:         100_000,
			expectedReason: txpoolcfg.ErrAuthorityReserved,
		},

		{
			title:          "B sends with nonce as B's auth nonce of existing authorization sent by A",
			sender:         addrB,
			senderNonce:    0,
			authority:      nil,
			authNonce:      0,
			feecap:         100_000,
			tipcap:         100_000,
			expectedReason: txpoolcfg.ErrAuthorityReserved,
		},
		{
			title:          "B sends non-setcode txn senderNonce=(auth nonce + 1) with existing own authorization sent by A",
			sender:         addrB,
			senderNonce:    1,
			authority:      nil,
			authNonce:      0,
			feecap:         100_000,
			tipcap:         100_000,
			expectedReason: txpoolcfg.Success,
		},
		{
			title:          "B's existing authorization in pool, B sends new setcode txn with higher nonce and auth nonce",
			sender:         addrB,
			senderNonce:    2,
			authority:      &addrB,
			authNonce:      3,
			feecap:         100_000,
			tipcap:         100_000,
			expectedReason: txpoolcfg.Success,
		},
		{
			title:          "replace setcode txn sent By B with B's authorization, with higher tipcap and A's authorization",
			sender:         addrB,
			senderNonce:    2,
			authority:      &addrA,
			authNonce:      3,
			feecap:         200_000,
			tipcap:         200_000,
			expectedReason: txpoolcfg.Success,
			replacedAuth:   &AuthAndNonce{addrB, 3},
		},
		{
			title:          "B sends to replace own setcode txn with non setcode txn, with higher tipcap",
			sender:         addrB,
			senderNonce:    2,
			authority:      nil,
			authNonce:      0,
			feecap:         300_000,
			tipcap:         300_000,
			expectedReason: txpoolcfg.Success,
			replacedAuth:   &AuthAndNonce{addrA, 3},
		},
		{
			title:          "B sends to replace non setcode txn, with setcode txn (A's auth) with higher tipcap",
			sender:         addrB,
			senderNonce:    2,
			authority:      &addrA,
			authNonce:      3,
			feecap:         400_000,
			tipcap:         400_000,
			expectedReason: txpoolcfg.Success,
		},
		{
			title:          "B sends another setcode txn with B's authorization after setcode txn for A's authorization",
			sender:         addrB,
			senderNonce:    3,
			authority:      &addrB,
			authNonce:      4,
			feecap:         100_000,
			tipcap:         100_000,
			expectedReason: txpoolcfg.Success,
		},
	}

	ch := make(chan Announcements, 100)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db := mdbxtest.NewTestPoolDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	cfg := txpoolcfg.DefaultConfig
	sendersCache := kvcache.New(kvcache.DefaultCoherentConfig)
	pool, err := New(ctx, ch, db, coreDB, cfg, sendersCache, testforks.Forks["Prague"], nil, nil, func() {}, nil, nil, log.New())
	require.NoError(t, err)
	pool.started.Store(true)
	require.NotNil(t, pool)

	var stateVersionID uint64 = 0
	pendingBaseFee := uint64(50_000)
	h1 := gointerfaces.ConvertHashToH256([32]byte{})
	change := &remoteproto.StateChangeBatch{
		StateVersionId:      stateVersionID,
		PendingBlockBaseFee: pendingBaseFee,
		BlockGasLimit:       36_000_000,
		ChangeBatch: []*remoteproto.StateChange{
			{BlockHeight: 0, BlockHash: h1},
		},
	}
	require.NoError(t, err)

	acc := accounts.Account{
		Nonce:       0,
		Balance:     *uint256.NewInt(10 * common.Ether),
		CodeHash:    accounts.EmptyCodeHash,
		Incarnation: 1,
	}
	v := accounts.SerialiseV3(&acc)
	change.ChangeBatch[0].Changes = append(change.ChangeBatch[0].Changes, &remoteproto.AccountChange{
		Action:  remoteproto.Action_UPSERT,
		Address: gointerfaces.ConvertAddressToH160(addrA),
		Data:    v,
	}, &remoteproto.AccountChange{
		Action:  remoteproto.Action_UPSERT,
		Address: gointerfaces.ConvertAddressToH160(addrB),
		Data:    v,
	})

	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	err = pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{})
	require.NoError(t, err)

	idHash := 0
	for _, c := range cases {
		t.Run(c.title, func(t *testing.T) {
			t.Log("\n--- Testing " + c.title)
			var txnSlots TxnSlots
			var txnSlot1 *TxnSlot
			if c.authority != nil {
				txnSlot1 = newTestSetCodeTxnSlot(c.senderNonce, 0, c.tipcap, c.feecap, 100000)
				txnSlot1.AuthAndNonces = []AuthAndNonce{{*c.authority, c.authNonce}}
			} else {
				txnSlot1 = newTestTxnSlot(c.senderNonce, 0, c.tipcap, c.feecap, 100000)
			}
			txnSlot1.IDHash[0] = uint8(idHash)
			idHash++
			txnSlots.Append(txnSlot1, c.sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, txnSlots)
			require.NoError(t, err)
			assert.Equal(t, []txpoolcfg.DiscardReason{c.expectedReason}, reasons)
			if c.authority != nil && c.expectedReason == txpoolcfg.Success {
				_, ok := pool.auths[AuthAndNonce{*c.authority, c.authNonce}]
				assert.True(t, ok)
			}
			if c.replacedAuth != nil {
				_, ok := pool.auths[*c.replacedAuth]
				assert.False(t, ok)
			}
		})
	}
}

func TestReplaceWithHigherFee(t *testing.T) {
	assert, require := assert.New(t), require.New(t)
	ch := make(chan Announcements, 100)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db := mdbxtest.NewTestPoolDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cfg := txpoolcfg.DefaultConfig
	sendersCache := kvcache.New(kvcache.DefaultCoherentConfig)
	pool, err := New(ctx, ch, db, coreDB, cfg, sendersCache, chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, log.New())
	require.NoError(err)
	pool.started.Store(true)
	require.NotNil(pool)
	var stateVersionID uint64 = 0
	pendingBaseFee := uint64(200000)
	// start blocks from 0, set empty hash - then kvcache will also work on this
	h1 := gointerfaces.ConvertHashToH256([32]byte{})
	change := &remoteproto.StateChangeBatch{
		StateVersionId:      stateVersionID,
		PendingBlockBaseFee: pendingBaseFee,
		BlockGasLimit:       1000000,
		ChangeBatch: []*remoteproto.StateChange{
			{BlockHeight: 0, BlockHash: h1},
		},
	}
	var addr [20]byte
	addr[0] = 1
	acc := accounts.Account{
		Nonce:       2,
		Balance:     *uint256.NewInt(1 * common.Ether),
		CodeHash:    accounts.EmptyCodeHash,
		Incarnation: 1,
	}
	v := accounts.SerialiseV3(&acc)
	change.ChangeBatch[0].Changes = append(change.ChangeBatch[0].Changes, &remoteproto.AccountChange{
		Action:  remoteproto.Action_UPSERT,
		Address: gointerfaces.ConvertAddressToH160(addr),
		Data:    v,
	})
	tx, err := db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	err = pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{})
	require.NoError(err)

	{
		var txnSlots TxnSlots
		txnSlot := newTestTxnSlot(3, 0, 300000, 3000000, 100000)
		txnSlot.IDHash[0] = 1
		txnSlots.Append(txnSlot, addr[:], true)

		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.Success, reason, reason.String())
		}
	}
	// Bumped only feeCap, transaction not accepted
	{
		txnSlots := TxnSlots{}
		txnSlot := newTestTxnSlot(3, 0, 300000, 30000000, 100000)
		txnSlot.IDHash[0] = 2
		txnSlots.Append(txnSlot, addr[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.NotReplaced, reason, reason.String())
		}
		nonce, ok := pool.NonceFromAddress(addr)
		assert.True(ok)
		assert.Equal(uint64(3), nonce)
	}
	// Bumped only tip, transaction not accepted
	{
		txnSlots := TxnSlots{}
		txnSlot := newTestTxnSlot(3, 0, 3000000, 3000000, 100000)
		txnSlot.IDHash[0] = 3
		txnSlots.Append(txnSlot, addr[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.NotReplaced, reason, reason.String())
		}
		nonce, ok := pool.NonceFromAddress(addr)
		assert.True(ok)
		assert.Equal(uint64(3), nonce)
	}
	// Bumped both tip and feeCap by 10%, txn accepted
	{
		txnSlots := TxnSlots{}
		txnSlot := newTestTxnSlot(3, 0, 330000, 3300000, 100000)
		txnSlot.IDHash[0] = 4
		txnSlots.Append(txnSlot, addr[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.Success, reason, reason.String())
		}
		nonce, ok := pool.NonceFromAddress(addr)
		assert.True(ok)
		assert.Equal(uint64(3), nonce)
	}
}

func TestReverseNonces(t *testing.T) {
	assert, require := assert.New(t), require.New(t)
	ch := make(chan Announcements, 100)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db := mdbxtest.NewTestPoolDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cfg := txpoolcfg.DefaultConfig
	sendersCache := kvcache.New(kvcache.DefaultCoherentConfig)
	pool, err := New(ctx, ch, db, coreDB, cfg, sendersCache, chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, log.New())
	require.NoError(err)
	pool.started.Store(true)
	require.NotNil(pool)
	var stateVersionID uint64 = 0
	pendingBaseFee := uint64(1_000_000)
	// start blocks from 0, set empty hash - then kvcache will also work on this
	h1 := gointerfaces.ConvertHashToH256([32]byte{})
	change := &remoteproto.StateChangeBatch{
		StateVersionId:      stateVersionID,
		PendingBlockBaseFee: pendingBaseFee,
		BlockGasLimit:       1000000,
		ChangeBatch: []*remoteproto.StateChange{
			{BlockHeight: 0, BlockHash: h1},
		},
	}
	var addr [20]byte
	addr[0] = 1
	acc := accounts.Account{
		Nonce:       2,
		Balance:     *uint256.NewInt(1 * common.Ether),
		CodeHash:    accounts.EmptyCodeHash,
		Incarnation: 1,
	}
	v := accounts.SerialiseV3(&acc)
	change.ChangeBatch[0].Changes = append(change.ChangeBatch[0].Changes, &remoteproto.AccountChange{
		Action:  remoteproto.Action_UPSERT,
		Address: gointerfaces.ConvertAddressToH160(addr),
		Data:    v,
	})
	tx, err := db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	err = pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{})
	require.NoError(err)
	announced := func() (ids []byte) {
		select {
		case a := <-ch:
			for i := 0; i < a.Len(); i++ {
				_, _, hash := a.At(i)
				ids = append(ids, hash[0])
			}
		default:
		}
		slices.Sort(ids)
		return ids
	}
	// 1. Send high fee transaction with nonce gap
	{
		var txnSlots TxnSlots
		txnSlot := newTestTxnSlot(3, 0, 500_000, 3_000_000, 100000)
		txnSlot.IDHash[0] = 1
		txnSlots.Append(txnSlot, addr[:], true)

		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.Success, reason, reason.String())
		}
	}
	assert.Empty(announced(), "a txn with a nonce gap is not pending")
	// 2. Send low fee (below base fee) transaction without nonce gap
	{
		var txnSlots TxnSlots
		txnSlot := newTestTxnSlot(2, 0, 500_000, 500_000, 100000)
		txnSlot.IDHash[0] = 2
		txnSlots.Append(txnSlot, addr[:], true)

		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.Success, reason, reason.String())
		}
	}
	assert.Empty(announced(), "a txn below the base fee is not pending")

	{
		var txnSlots TxnSlots
		txnSlot := newTestTxnSlot(2, 0, 600_000, 3_000_000, 100000)
		txnSlot.IDHash[0] = 3
		txnSlots.Append(txnSlot, addr[:], true)

		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.Success, reason, reason.String())
		}
	}
	assert.Equal([]byte{1, 3}, announced(), "both txns become pending once, together")
}

// When local transaction is send to the pool, but it cannot replace existing transaction,
// the existing transaction gets "poked" and is getting re-broadcasted
// this is a workaround for cases when transactions are getting stuck for strange reasons
// even though logs show they are broadcast
func TestTxnPoke(t *testing.T) {
	assert, require := assert.New(t), require.New(t)
	ch := make(chan Announcements, 100)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db := mdbxtest.NewTestPoolDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cfg := txpoolcfg.DefaultConfig
	sendersCache := kvcache.New(kvcache.DefaultCoherentConfig)
	pool, err := New(ctx, ch, db, coreDB, cfg, sendersCache, chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, log.New())
	require.NoError(err)
	pool.started.Store(true)
	require.NotNil(pool)
	var stateVersionID uint64 = 0
	pendingBaseFee := uint64(200000)
	// start blocks from 0, set empty hash - then kvcache will also work on this
	h1 := gointerfaces.ConvertHashToH256([32]byte{})
	change := &remoteproto.StateChangeBatch{
		StateVersionId:      stateVersionID,
		PendingBlockBaseFee: pendingBaseFee,
		BlockGasLimit:       1000000,
		ChangeBatch: []*remoteproto.StateChange{
			{BlockHeight: 0, BlockHash: h1},
		},
	}
	var addr [20]byte
	addr[0] = 1
	acc := accounts.Account{
		Nonce:       2,
		Balance:     *uint256.NewInt(1 * common.Ether),
		CodeHash:    accounts.EmptyCodeHash,
		Incarnation: 1,
	}
	v := accounts.SerialiseV3(&acc)
	change.ChangeBatch[0].Changes = append(change.ChangeBatch[0].Changes, &remoteproto.AccountChange{
		Action:  remoteproto.Action_UPSERT,
		Address: gointerfaces.ConvertAddressToH160(addr),
		Data:    v,
	})
	tx, err := db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	err = pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{})
	require.NoError(err)

	var idHash Hashes
	{
		var txnSlots TxnSlots
		txnSlot := newTestTxnSlot(2, 0, 300000, 3000000, 100000)
		txnSlot.IDHash[0] = 1
		idHash = append(idHash, txnSlot.IDHash[:]...)
		txnSlots.Append(txnSlot, addr[:], true)

		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.Success, reason, reason.String())
		}
	}
	var promoted Announcements
	select {
	case promoted = <-ch:
		if !bytes.Equal(idHash, promoted.DedupHashes()) {
			t.Errorf("expected promoted %x, got %x", idHash, promoted)
		}
	default:
		t.Errorf("expected promotion")
	}
	// Send the same transaction, not accepted
	{
		txnSlots := TxnSlots{}
		txnSlot := newTestTxnSlot(2, 0, 300000, 3000000, 100000)
		txnSlot.IDHash[0] = 1
		txnSlots.Append(txnSlot, addr[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.DuplicateHash, reason, reason.String())
		}
		nonce, ok := pool.NonceFromAddress(addr)
		assert.True(ok)
		assert.Equal(uint64(2), nonce)
	}
	// Even though transaction not replaced, it gets poked
	select {
	case promoted = <-ch:
		if !bytes.Equal(idHash, promoted.Hashes()) {
			t.Errorf("expected promoted %x, got %x", idHash, promoted)
		}
	default:
		t.Errorf("expected promotion")
	}
	// Send different transaction, but only with tip bumped
	{
		txnSlots := TxnSlots{}
		txnSlot := newTestTxnSlot(2, 0, 3000000, 3000000, 100000)
		txnSlot.IDHash[0] = 2
		txnSlots.Append(txnSlot, addr[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.NotReplaced, reason, reason.String())
		}
		nonce, ok := pool.NonceFromAddress(addr)
		assert.True(ok)
		assert.Equal(uint64(2), nonce)
	}
	// Even though transaction not replaced, it gets poked
	select {
	case promoted = <-ch:
		if !bytes.Equal(idHash, promoted.Hashes()) {
			t.Errorf("expected promoted %x, got %x", idHash, promoted)
		}
	default:
		t.Errorf("expected promotion")
	}

	// Send the same transaction, but as remote
	{
		txnSlots := TxnSlots{}
		txnSlot := newTestTxnSlot(2, 0, 300000, 3000000, 100000)
		txnSlot.IDHash[0] = 1
		txnSlots.Append(txnSlot, addr[:], true)
		pool.AddRemoteTxns(ctx, txnSlots, nil, nil)
		nonce, ok := pool.NonceFromAddress(addr)
		assert.True(ok)
		assert.Equal(uint64(2), nonce)
	}
	// Remote transactions do not cause pokes
	select {
	case <-ch:
		t.Errorf("remote transactions should not cause re-broadcast")
	default:
	}
	// Send different transaction, but only with tip bumped, as a remote
	{
		txnSlots := TxnSlots{}
		txnSlot := newTestTxnSlot(2, 0, 3000000, 3000000, 100000)
		txnSlot.IDHash[0] = 2
		txnSlots.Append(txnSlot, addr[:], true)
		pool.AddRemoteTxns(ctx, txnSlots, nil, nil)
		nonce, ok := pool.NonceFromAddress(addr)
		assert.True(ok)
		assert.Equal(uint64(2), nonce)
	}
	// Remote transactions do not cause pokes
	select {
	case <-ch:
		t.Errorf("remote transactions should not cause re-broadcast")
	default:
	}
}

func TestShanghaiValidateTxn(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	asrt := assert.New(t)
	tests := map[string]struct {
		expected   txpoolcfg.DiscardReason
		dataLen    int
		isShanghai bool
		creation   bool
	}{
		"no shanghai": {
			expected:   txpoolcfg.Success,
			dataLen:    32,
			isShanghai: false,
			creation:   true,
		},
		"shanghai within bounds": {
			expected:   txpoolcfg.Success,
			dataLen:    32,
			isShanghai: true,
			creation:   true,
		},
		"shanghai exactly on bound - create tx": {
			expected:   txpoolcfg.Success,
			dataLen:    params.MaxInitCodeSize,
			isShanghai: true,
			creation:   true,
		},
		"shanghai one over bound - create tx": {
			expected:   txpoolcfg.InitCodeTooLarge,
			dataLen:    params.MaxInitCodeSize + 1,
			isShanghai: true,
			creation:   true,
		},
		"shanghai exactly on bound - calldata tx": {
			expected:   txpoolcfg.Success,
			dataLen:    params.MaxInitCodeSize,
			isShanghai: true,
			creation:   false,
		},
		"shanghai one over bound - calldata tx": {
			expected:   txpoolcfg.Success,
			dataLen:    params.MaxInitCodeSize + 1,
			isShanghai: true,
			creation:   false,
		},
	}

	logger := log.New()

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			ch := make(chan Announcements, 100)
			coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))

			cfg := txpoolcfg.DefaultConfig

			chainConfig := testforks.Forks["Paris"]
			if test.isShanghai {
				chainConfig = testforks.Forks["Shanghai"]
			}

			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			tx, err := coreDB.BeginTemporalRw(ctx)
			asrt.NoError(err)
			defer tx.Rollback()
			sd, err := execctx.NewSharedDomains(ctx, tx, logger)
			asrt.NoError(err)
			defer sd.Close()
			cache := kvcache.NewLatestBatchCache()
			pool, err := New(ctx, ch, nil, coreDB, cfg, cache, chainConfig, nil, nil, func() {}, nil, nil, logger)
			asrt.NoError(err)

			sndr := accounts.Account{Nonce: 0, Balance: *uint256.NewInt(math.MaxUint64)}
			sndrBytes := accounts.SerialiseV3(&sndr)
			txNum := uint64(0)
			err = sd.DomainPut(kv.AccountsDomain, tx, []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}, sndrBytes, txNum, nil)
			asrt.NoError(err)

			err = sd.Flush(ctx, tx)
			asrt.NoError(err)

			var to *common.Address
			if !test.creation {
				to = &common.Address{}
			}
			txn := &TxnSlot{
				Txn: &types.DynamicFeeTransaction{
					CommonTx: types.CommonTx{
						GasLimit: 500000,
						Data:     make([]byte, test.dataLen),
						To:       to,
					},
					FeeCap: *uint256.NewInt(21000),
				},
				SenderID: 0,
			}

			txns := TxnSlots{
				Txns:    append([]*TxnSlot{}, txn),
				Senders: Addresses{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
			}
			err = pool.senders.registerNewSenders(&txns, logger)
			asrt.NoError(err)
			view, err := cache.View(ctx, tx)
			asrt.NoError(err)
			pool.blockGasLimit.Store(30_000_000)
			reason, err := pool.validateOrdinaryTxn(txn, false, &admissionView{state: view}, false)
			asrt.NoError(err)

			if reason != test.expected {
				t.Errorf("expected %v, got %v", test.expected, reason)
			}
		})
	}
}

func TestPoolIntrinsicGasAdmission(t *testing.T) {
	for _, tc := range []struct {
		name, fork      string
		gasLimit        uint64
		nonZeroBytes    int
		accessListAddrs int
		want            txpoolcfg.DiscardReason
	}{
		{name: "before calldata floor", fork: "Cancun", gasLimit: 50_000, nonZeroBytes: 1_000, want: txpoolcfg.Success},
		{name: "below calldata floor", fork: "Prague", gasLimit: 50_000, nonZeroBytes: 1_000, want: txpoolcfg.IntrinsicGas},
		{name: "below execution cap", fork: "Amsterdam", gasLimit: 30_000_000, accessListAddrs: 4_010, want: txpoolcfg.Success},
		{name: "above execution cap", fork: "Amsterdam", gasLimit: 30_000_000, accessListAddrs: 4_011, want: txpoolcfg.GasLimitTooHigh},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash, testforks.Forks[tc.fork])
			pool.blockGasLimit.Store(tc.gasLimit + 1)
			slot := newTestTxnSlot(0, 0, 1, 2, tc.gasLimit)
			txn := slot.Txn.(*types.DynamicFeeTransaction)
			txn.Data = bytes.Repeat([]byte{1}, tc.nonZeroBytes)
			txn.AccessList = make(types.AccessList, tc.accessListAddrs)
			var txns TxnSlots
			txns.Append(slot, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{tc.want}, reasons)
		})
	}
}

func TestTooHighGasLimitTxnValidation(t *testing.T) {
	assert, require := assert.New(t), require.New(t)
	ch := make(chan Announcements, 100)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db := mdbxtest.NewTestPoolDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cfg := txpoolcfg.DefaultConfig
	sendersCache := kvcache.New(kvcache.DefaultCoherentConfig)
	pool, err := New(ctx, ch, db, coreDB, cfg, sendersCache, chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, log.New())
	require.NoError(err)
	pool.started.Store(true)
	require.NotNil(pool)
	var stateVersionID uint64 = 0
	pendingBaseFee := uint64(200000)
	// start blocks from 0, set empty hash - then kvcache will also work on this
	h1 := gointerfaces.ConvertHashToH256([32]byte{})
	change := &remoteproto.StateChangeBatch{
		StateVersionId:      stateVersionID,
		PendingBlockBaseFee: pendingBaseFee,
		BlockGasLimit:       1000000,
		ChangeBatch: []*remoteproto.StateChange{
			{BlockHeight: 0, BlockHash: h1},
		},
	}
	var addr [20]byte
	addr[0] = 1
	acc := accounts.Account{
		Nonce:       2,
		Balance:     *uint256.NewInt(1 * common.Ether),
		CodeHash:    accounts.EmptyCodeHash,
		Incarnation: 1,
	}
	v := accounts.SerialiseV3(&acc)
	change.ChangeBatch[0].Changes = append(change.ChangeBatch[0].Changes, &remoteproto.AccountChange{
		Action:  remoteproto.Action_UPSERT,
		Address: gointerfaces.ConvertAddressToH160(addr),
		Data:    v,
	})

	tx, err := db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()

	err = pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{})
	require.NoError(err)

	{
		var txnSlots TxnSlots
		txnSlot := newTestTxnSlot(2, 0, 300000, 300000, 1000001)
		txnSlot.IDHash[0] = 1
		txnSlots.Append(txnSlot, addr[:], true)

		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		assert.Len(reasons, 1)
		assert.Equal(txpoolcfg.GasLimitTooHigh, reasons[0])
	}
}

func TestSetCodeTxnValidationWithLargeAuthorizationValues(t *testing.T) {
	maxUint256 := new(uint256.Int).SetAllOne()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ch := make(chan Announcements, 1)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	cfg := txpoolcfg.DefaultConfig
	chainConfig := testforks.Forks["Prague"].Copy()
	chainConfig.ChainID = maxUint256
	cache := kvcache.NewLatestBatchCache()
	logger := log.New()
	pool, err := New(ctx, ch, nil, coreDB, cfg, cache, chainConfig, nil, nil, func() {}, nil, nil, logger)
	require.NoError(t, err)
	pool.blockGasLimit.Store(30_000_000)
	tx, err := coreDB.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	sd, err := execctx.NewSharedDomains(ctx, tx.(kv.TemporalTx), logger)
	require.NoError(t, err)
	defer sd.Close()

	sndr := accounts.Account{Nonce: 0, Balance: *uint256.NewInt(math.MaxUint64)}
	sndrBytes := accounts.SerialiseV3(&sndr)
	txNum := uint64(0)
	err = sd.DomainPut(kv.AccountsDomain, tx, []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}, sndrBytes, txNum, nil)
	require.NoError(t, err)

	err = sd.Flush(ctx, tx)
	require.NoError(t, err)

	txn := newTestSetCodeTxnSlot(0, 0, 0, 21000, 500000)

	txns := TxnSlots{
		Txns:    append([]*TxnSlot{}, txn),
		Senders: Addresses{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
	}
	err = pool.senders.registerNewSenders(&txns, logger)
	require.NoError(t, err)
	view, err := cache.View(ctx, tx)
	require.NoError(t, err)

	result, err := pool.validateOrdinaryTxn(txn, false, &admissionView{state: view}, false)
	require.NoError(t, err)
	assert.Equal(t, txpoolcfg.Success, result)
}

func TestValidateTxReturnsSenderInfoError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	ch := make(chan Announcements, 1)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	cache := kvcache.New(kvcache.DefaultCoherentConfig)
	logger := log.New()

	pool, err := New(ctx, ch, nil, coreDB, txpoolcfg.DefaultConfig, cache, chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, logger)
	require.NoError(t, err)
	pool.blockGasLimit.Store(30_000_000)

	var badAddr [20]byte
	badAddr[0] = 1
	writeTestSenderState(t, ctx, coreDB, logger, badAddr, []byte{0, 0, 0}, 0)

	txn := newTestTxnSlot(0, 0, 300_000, 300_000, 100_000)
	txn.IDHash[0] = 0xaa
	var txns TxnSlots
	txns.Append(txn, badAddr[:], true)

	require.NoError(t, pool.senders.registerNewSenders(&txns, logger))

	tx, err := coreDB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	view, err := cache.View(ctx, tx)
	require.NoError(t, err)

	reason, err := pool.validateOrdinaryTxn(txn, true, &admissionView{state: view}, false)
	require.Error(t, err)
	require.Equal(t, txpoolcfg.ErrGetSenderInfo, reason)
	require.ErrorContains(t, err, "validateTx: sender info")
	require.ErrorContains(t, err, "idHash=aa")
	require.ErrorContains(t, err, "senderID=1")
}

func TestAddLocalTxnsKeepsBatchOnSenderInfoError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	ch := make(chan Announcements, 1)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db := mdbxtest.NewTestPoolDB(t)
	cache := kvcache.New(kvcache.DefaultCoherentConfig)
	logger := log.New()

	pool, err := New(ctx, ch, db, coreDB, txpoolcfg.DefaultConfig, cache, chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, logger)
	require.NoError(t, err)
	pool.started.Store(true)
	pool.blockGasLimit.Store(30_000_000)

	var badAddr [20]byte
	badAddr[0] = 1
	writeTestSenderState(t, ctx, coreDB, logger, badAddr, []byte{0, 0, 0}, 0)

	var goodAddr [20]byte
	goodAddr[0] = 2
	goodAcc := accounts.Account{
		Nonce:       0,
		Balance:     *uint256.NewInt(common.Ether),
		CodeHash:    accounts.EmptyCodeHash,
		Incarnation: 1,
	}
	writeTestSenderState(t, ctx, coreDB, logger, goodAddr, accounts.SerialiseV3(&goodAcc), 1)

	badTxn := newTestTxnSlot(0, 0, 300_000, 300_000, 100_000)
	badTxn.IDHash[0] = 1
	goodTxn := newTestTxnSlot(0, 0, 300_000, 300_000, 100_000)
	goodTxn.IDHash[0] = 2

	var txns TxnSlots
	txns.Append(badTxn, badAddr[:], true)
	txns.Append(goodTxn, goodAddr[:], true)

	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.ErrGetSenderInfo, txpoolcfg.Success}, reasons)

	pending, baseFee, queued := pool.CountContent()
	require.Equal(t, 1, pending+baseFee+queued)
}

// Blob gas price bump + other requirements to replace existing txns in the pool
func TestBlobTxnReplacement(t *testing.T) {
	t.Parallel()
	assert, require := assert.New(t), require.New(t)
	ch := make(chan Announcements, 5)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db := mdbxtest.NewTestPoolDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cfg := txpoolcfg.DefaultConfig
	sendersCache := kvcache.New(kvcache.DefaultCoherentConfig)
	pool, err := New(ctx, ch, db, coreDB, cfg, sendersCache, testforks.Forks["Cancun"], nil, nil, func() {}, nil, nil, log.New())
	require.NoError(err)
	pool.started.Store(true)

	require.NotNil(pool)
	var stateVersionID uint64 = 0

	h1 := gointerfaces.ConvertHashToH256([32]byte{})
	change := &remoteproto.StateChangeBatch{
		StateVersionId:       stateVersionID,
		PendingBlockBaseFee:  200_000,
		BlockGasLimit:        math.MaxUint64,
		PendingBlobFeePerGas: 100_000,
		ChangeBatch: []*remoteproto.StateChange{
			{BlockHeight: 0, BlockHash: h1},
		},
	}
	var addr [20]byte
	addr[0] = 1

	// Add 1 eth to the user account, as a part of change
	acc := accounts.Account{
		Nonce:       2,
		Balance:     *uint256.NewInt(1 * common.Ether),
		CodeHash:    accounts.EmptyCodeHash,
		Incarnation: 1,
	}
	v := accounts.SerialiseV3(&acc)

	change.ChangeBatch[0].Changes = append(change.ChangeBatch[0].Changes, &remoteproto.AccountChange{
		Action:  remoteproto.Action_UPSERT,
		Address: gointerfaces.ConvertAddressToH160(addr),
		Data:    v,
	})
	tx, err := db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	err = pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{})
	require.NoError(err)

	tip, feeCap, blobFeeCap := uint256.NewInt(100_000), uint256.NewInt(200_000), uint256.NewInt(200_000)

	// add a blob txn to the pool
	{
		txnSlots := TxnSlots{}
		blobTxn := makeBlobTxn()

		blobTxn.IDHash[0] = 0x00
		blobTxn.Nonce = 0x2
		txnSlots.Append(&blobTxn, addr[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		t.Logf("Reasons %v", reasons)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.Success, reason, reason.String())
		}
	}

	{
		// try to replace it with 5% extra blob gas, 2x higher txn fee - should fail
		txnSlots := TxnSlots{}
		blobTxn := makeBlobTxn()
		blobTxn.Nonce = 0x2
		w := blobTxn.Txn.(*types.BlobTx)
		w.FeeCap.Mul(uint256.NewInt(2), feeCap)
		w.TipCap.Mul(uint256.NewInt(2), tip)
		// increase blobFeeCap by 10% - no good
		w.MaxFeePerBlobGas.Add(blobFeeCap, uint256.NewInt(1).Div(blobFeeCap, uint256.NewInt(10)))
		blobTxn.IDHash[0] = 0x01
		txnSlots.Append(&blobTxn, addr[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		t.Logf("Reasons %v", reasons)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.ReplaceUnderpriced, reason, reason.String())
		}
	}

	{
		txnSlots := TxnSlots{}
		// try to replace it with a regular txn - should fail
		regularTxn := &TxnSlot{
			Txn: &types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{
					Nonce:    0x2,
					GasLimit: 500000,
					Data:     make([]byte, 32),
				},
				FeeCap: *uint256.NewInt(1).Mul(uint256.NewInt(10), feeCap),
				TipCap: *uint256.NewInt(1).Mul(uint256.NewInt(10), tip),
			},
			Nonce:    0x2,
			SenderID: 0,
		}
		regularTxn.IDHash[0] = 0x02
		txnSlots.Append(regularTxn, addr[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		t.Logf("Reasons %v", reasons)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.BlobTxReplace, reason, reason.String())
		}
	}

	// Try to replace it with required price bump (configured in pool.cfg.BlobPriceBump for blob txns) to all transaction fields - should be successful only if all are bumped
	{
		blobTxn := makeBlobTxn()
		w := blobTxn.Txn.(*types.BlobTx)
		origTip := w.TipCap
		origFee := w.FeeCap
		blobTxn.Nonce = 0x2
		blobTxn.IDHash[0] = 0x03
		txnSlots := TxnSlots{}
		txnSlots.Append(&blobTxn, addr[:], true)

		// Get the config of the pool for BlobPriceBump and bump prices
		requiredPriceBump := pool.cfg.BlobPriceBump

		// Bump the tip only
		w.TipCap.MulDivOverflow(tip, uint256.NewInt(requiredPriceBump+100), uint256.NewInt(100))
		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		assert.Equal(txpoolcfg.ReplaceUnderpriced, reasons[0], reasons[0].String())

		// Bump the fee + tip
		w.FeeCap.MulDivOverflow(feeCap, uint256.NewInt(requiredPriceBump+100), uint256.NewInt(100))
		reasons, err = pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		assert.Equal(txpoolcfg.ReplaceUnderpriced, reasons[0], reasons[0].String())

		// Bump only Feecap
		w.TipCap = origTip
		reasons, err = pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		assert.Equal(txpoolcfg.ReplaceUnderpriced, reasons[0], reasons[0].String())

		// Bump fee cap + blobFee cap
		w.MaxFeePerBlobGas.MulDivOverflow(blobFeeCap, uint256.NewInt(requiredPriceBump+100), uint256.NewInt(100))
		reasons, err = pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		assert.Equal(txpoolcfg.NotReplaced, reasons[0], reasons[0].String())

		// Bump only blobFee cap
		w.FeeCap = origFee
		reasons, err = pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		assert.Equal(txpoolcfg.NotReplaced, reasons[0], reasons[0].String())

		// Bump all prices
		w.TipCap.MulDivOverflow(tip, uint256.NewInt(requiredPriceBump+100), uint256.NewInt(100))
		w.FeeCap.MulDivOverflow(feeCap, uint256.NewInt(requiredPriceBump+100), uint256.NewInt(100))
		reasons, err = pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		assert.Equal(txpoolcfg.Success, reasons[0], reasons[0].String())
	}
}

// Todo, make the txn more realistic with good values
func makeBlobTxn() TxnSlot {
	wrapperRlp, commitments := types.MakeBlobTxnRlp()
	commitment0 := commitments[0]
	commitment1 := commitments[1]
	tip, feeCap, blobFeeCap := uint256.NewInt(100_000), uint256.NewInt(200_000), uint256.NewInt(200_000)
	blobTxn := TxnSlot{}
	tctx := NewTxnParseContext(*uint256.NewInt(5))
	tctx.WithSender(false)
	if _, err := tctx.ParseTransaction(wrapperRlp, 0, &blobTxn, nil, false, true, nil); err != nil {
		panic(err)
	}
	// Set blob hashes and fee fields on the underlying transaction
	bt := blobTxn.Txn.(*types.BlobTx)
	bt.BlobVersionedHashes = make([]common.Hash, 2)
	bt.BlobVersionedHashes[0] = common.Hash(kzg.KZGToVersionedHash(commitment0))
	bt.BlobVersionedHashes[1] = common.Hash(kzg.KZGToVersionedHash(commitment1))
	bt.TipCap = *tip
	bt.FeeCap = *feeCap
	bt.MaxFeePerBlobGas = *blobFeeCap
	return blobTxn
}

type blobCellProofs struct {
	commitment goethkzg.KZGCommitment
	proofs     [goethkzg.CellsPerExtBlob]goethkzg.KZGProof
}

// testBlobCellProofs memoizes the commitment and cell proofs of a test blob filled with one byte value.
// Computing cell proofs is slow under the race detector.
var testBlobCellProofs sync.Map

func cellProofsForTestBlob(fill byte) (blobCellProofs, error) {
	compute, _ := testBlobCellProofs.LoadOrStore(fill, sync.OnceValues(func() (blobCellProofs, error) {
		blob := new(goethkzg.Blob)
		for i := range blob {
			blob[i] = fill
		}
		kzgCtx := kzg.Ctx()
		commitment, err := kzgCtx.BlobToKZGCommitment(blob, 0)
		if err != nil {
			return blobCellProofs{}, err
		}
		_, proofs, err := kzgCtx.ComputeCellsAndKZGProofs(blob, 4)
		return blobCellProofs{commitment: commitment, proofs: proofs}, err
	}))
	return compute.(func() (blobCellProofs, error))()
}

func makeWrappedBlobTxnRlpWithCellProofs(t testing.TB, chainID *uint256.Int, blobCount int) []byte {
	t.Helper()

	require := require.New(t)
	tipCap := uint256.NewInt(2 * common.GWei)
	feeCap := uint256.NewInt(30 * common.GWei)
	maxFeePerBlobGas := uint256.NewInt(500_000)

	wrapper := &types.BlobTxWrapper{
		Tx: types.BlobTx{
			DynamicFeeTransaction: types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{
					Nonce:    0,
					To:       &common.Address{1},
					GasLimit: 1_000_000,
					Value:    *uint256.NewInt(0),
					Data:     []byte{0x01},
				},
				ChainID: *chainID,
				TipCap:  *tipCap,
				FeeCap:  *feeCap,
			},
			MaxFeePerBlobGas: *maxFeePerBlobGas,
		},
		WrapperVersion: 1,
		Commitments:    make(types.BlobKzgs, blobCount),
		Blobs:          make(types.Blobs, blobCount),
		Proofs:         make(types.KZGProofs, 0, blobCount*int(params.CellsPerExtBlob)),
	}

	for i := range blobCount {
		for j := range wrapper.Blobs[i] {
			wrapper.Blobs[i][j] = byte(i + 1)
		}
		cached, err := cellProofsForTestBlob(byte(i + 1))
		require.NoError(err)

		copy(wrapper.Commitments[i][:], cached.commitment[:])
		for _, proof := range &cached.proofs {
			var proofBytes types.KZGProof
			copy(proofBytes[:], proof[:])
			wrapper.Proofs = append(wrapper.Proofs, proofBytes)
		}

		wrapper.Tx.BlobVersionedHashes = append(wrapper.Tx.BlobVersionedHashes, common.Hash(kzg.KZGToVersionedHash(cached.commitment)))
	}

	key, err := crypto.GenerateKey()
	require.NoError(err)
	signedTx, err := types.SignTx(wrapper, *types.LatestSignerForChainID(chainID), key)
	require.NoError(err)
	dt := &wrapper.Tx.DynamicFeeTransaction
	v, r, s := signedTx.RawSignatureValues()
	dt.V.Set(v)
	dt.R.Set(r)
	dt.S.Set(s)

	buf := bytes.NewBuffer(nil)
	require.NoError(wrapper.MarshalBinaryWrapped(buf))

	return buf.Bytes()
}

func TestDropRemoteAtNoGossip(t *testing.T) {
	assert, require := assert.New(t), require.New(t)
	ch := make(chan Announcements, 100)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db := mdbxtest.NewTestPoolDB(t)

	cfg := txpoolcfg.DefaultConfig
	cfg.NoGossip = true

	logger := log.New()
	sendersCache := kvcache.New(kvcache.DefaultCoherentConfig)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	txnPool, err := New(ctx, ch, db, coreDB, cfg, sendersCache, testforks.Forks["Shanghai"], nil, nil, func() {}, nil, nil, logger)
	require.NoError(err)
	require.NotNil(txnPool)

	err = txnPool.start(ctx)
	require.NoError(err)

	var stateVersionID uint64 = 0
	pendingBaseFee := uint64(1_000_000)
	// start blocks from 0, set empty hash - then kvcache will also work on this
	h1 := gointerfaces.ConvertHashToH256([32]byte{})
	change := &remoteproto.StateChangeBatch{
		StateVersionId:      stateVersionID,
		PendingBlockBaseFee: pendingBaseFee,
		BlockGasLimit:       1000000,
		ChangeBatch: []*remoteproto.StateChange{
			{BlockHeight: 0, BlockHash: h1},
		},
	}
	var addr [20]byte
	addr[0] = 1
	acc := accounts.Account{
		Nonce:       2,
		Balance:     *uint256.NewInt(1 * common.Ether),
		CodeHash:    accounts.EmptyCodeHash,
		Incarnation: 1,
	}
	v := accounts.SerialiseV3(&acc)
	change.ChangeBatch[0].Changes = append(change.ChangeBatch[0].Changes, &remoteproto.AccountChange{
		Action:  remoteproto.Action_UPSERT,
		Address: gointerfaces.ConvertAddressToH160(addr),
		Data:    v,
	})
	tx, err := db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	err = txnPool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{})
	require.NoError(err)
	// 1. Try Local TxnSlot
	{
		var txnSlots TxnSlots
		txnSlot := newTestTxnSlot(3, 0, 500_000, 3_000_000, 100000)
		txnSlot.IDHash[0] = 1
		txnSlots.Append(txnSlot, addr[:], true)

		reasons, err := txnPool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.Success, reason, reason.String())
		}
	}
	select {
	case annoucements := <-ch:
		for i := 0; i < annoucements.Len(); i++ {
			_, _, hash := annoucements.At(i)
			fmt.Printf("propagated hash %x\n", hash)
		}
	default:

	}

	// 2. Try same TxnSlot, but as remote; txn must be dropped
	{
		var txnSlots TxnSlots
		txnSlot := newTestTxnSlot(3, 0, 500_000, 3_000_000, 100000)
		txnSlot.IDHash[0] = 1
		txnSlots.Append(txnSlot, addr[:], true)

		txnPool.AddRemoteTxns(ctx, txnSlots, nil, nil)
	}

	// empty because AddRemoteTxns logic is intentionally empty
	assert.Empty(txnPool.unprocessedRemoteByHash)
	assert.Empty(txnPool.unprocessedRemoteTxns.Txns)

	require.NoError(txnPool.processRemoteTxns(ctx))

	checkAnnouncementEmpty := func() bool {
		select {
		case <-ch:
			return false
		default:
			return true
		}
	}
	// no announcement because unprocessedRemoteTxns is already empty
	assert.True(checkAnnouncementEmpty())
}

func TestBlobSlots(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	assert, require := assert.New(t), require.New(t)
	ch := make(chan Announcements, 5)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db := mdbxtest.NewTestPoolDB(t)
	cfg := txpoolcfg.DefaultConfig
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	// Setting limits for blobs in the pool
	cfg.TotalBlobPoolLimit = 20

	sendersCache := kvcache.New(kvcache.DefaultCoherentConfig)
	pool, err := New(ctx, ch, db, coreDB, cfg, sendersCache, testforks.Forks["Cancun"], nil, nil, func() {}, nil, nil, log.New())
	require.NoError(err)
	pool.started.Store(true)
	require.NotNil(pool)
	var stateVersionID uint64 = 0

	h1 := gointerfaces.ConvertHashToH256([32]byte{})
	change := &remoteproto.StateChangeBatch{
		StateVersionId:       stateVersionID,
		PendingBlockBaseFee:  200_000,
		BlockGasLimit:        math.MaxUint64,
		PendingBlobFeePerGas: 100_000,
		ChangeBatch: []*remoteproto.StateChange{
			{BlockHeight: 0, BlockHash: h1},
		},
	}
	var addr [20]byte

	// Add 1 eth to the user account, as a part of change
	acc := accounts.Account{
		Nonce:       0,
		Balance:     *uint256.NewInt(1 * common.Ether),
		CodeHash:    accounts.EmptyCodeHash,
		Incarnation: 1,
	}
	v := accounts.SerialiseV3(&acc)

	for i := range 11 {
		addr[0] = uint8(i + 1)
		change.ChangeBatch[0].Changes = append(change.ChangeBatch[0].Changes, &remoteproto.AccountChange{
			Action:  remoteproto.Action_UPSERT,
			Address: gointerfaces.ConvertAddressToH160(addr),
			Data:    v,
		})
	}

	tx, err := db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	err = pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{})
	require.NoError(err)

	// Adding 20 blobs from 10 different accounts
	for i := 0; i < int(cfg.TotalBlobPoolLimit/2); i++ {
		txnSlots := TxnSlots{}
		addr[0] = uint8(i + 1)
		blobTxn := makeBlobTxn() // makes a txn with 2 blobs
		blobTxn.IDHash[0] = uint8(2*i + 1)
		blobTxn.Nonce = 0
		txnSlots.Append(&blobTxn, addr[:], true)
		reasons, addErr := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(addErr)
		for _, reason := range reasons {
			assert.Equal(txpoolcfg.Success, reason, reason.String())
		}
	}

	// Adding another blob txn should reject
	txnSlots := TxnSlots{}
	addr[0] = 11
	blobTxn := makeBlobTxn()
	blobTxn.IDHash[0] = uint8(21)
	blobTxn.Nonce = 0

	txnSlots.Append(&blobTxn, addr[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txnSlots)
	require.NoError(err)
	for _, reason := range reasons {
		assert.Equal(txpoolcfg.BlobPoolOverflow, reason, reason.String())
	}
}

// TestOsakaProofShapeMismatchDiscardsCompletely verifies that when Osaka activates,
// pre-Osaka-shape blob transactions are fully discarded by best() — not just removed
// from the Pending sub-pool. This ensures totalBlobsInPool and byHash are cleaned up,
// so new Osaka-shaped blob transactions can be admitted.
func TestOsakaProofShapeMismatchDiscardsCompletely(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	require := require.New(t)

	ch := make(chan Announcements, 5)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db := mdbxtest.NewTestPoolDB(t)
	cfg := txpoolcfg.DefaultConfig
	cfg.TotalBlobPoolLimit = 2 // tight limit: one 2-blob txn fills it
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	sendersCache := kvcache.New(kvcache.DefaultCoherentConfig)
	pool, err := New(ctx, ch, db, coreDB, cfg, sendersCache, testforks.Forks["Cancun"], nil, nil, func() {}, nil, nil, log.New())
	require.NoError(err)
	pool.started.Store(true)

	// Fund one account
	var addr [20]byte
	addr[0] = 1
	h1 := gointerfaces.ConvertHashToH256([32]byte{})
	change := &remoteproto.StateChangeBatch{
		StateVersionId:       0,
		PendingBlockBaseFee:  200_000,
		BlockGasLimit:        math.MaxUint64,
		PendingBlobFeePerGas: 100_000,
		ChangeBatch: []*remoteproto.StateChange{
			{BlockHeight: 0, BlockHash: h1},
		},
	}
	acc := accounts.Account{
		Nonce:       0,
		Balance:     *uint256.NewInt(1 * common.Ether),
		CodeHash:    accounts.EmptyCodeHash,
		Incarnation: 1,
	}
	v := accounts.SerialiseV3(&acc)
	change.ChangeBatch[0].Changes = append(change.ChangeBatch[0].Changes, &remoteproto.AccountChange{
		Action:  remoteproto.Action_UPSERT,
		Address: gointerfaces.ConvertAddressToH160(addr),
		Data:    v,
	})

	tx, err := db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	err = pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{})
	require.NoError(err)

	// Step 1: Add a pre-Osaka-shape blob txn (2 blobs, 2 proofs — one per blob).
	blobTxn := makeBlobTxn()
	blobTxn.IDHash[0] = 33
	blobTxn.Nonce = 0
	{
		var txnSlots TxnSlots
		txnSlots.Append(&blobTxn, addr[:], true)
		reasons, addErr := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(addErr)
		require.Equal(txpoolcfg.Success, reasons[0], reasons[0].String())
	}

	// Sanity: pool has 2 blobs and 1 pending txn.
	require.Equal(uint64(2), pool.totalBlobsInPool.Load())
	require.Equal(1, pool.pending.Len())

	// Step 2: Simulate Osaka activation.
	pool.isPostOsaka.Store(true)

	// Step 3: Trigger best() via PeekBest — it will detect the proof-shape mismatch
	// and should fully discard the pre-Osaka txn.
	var txnsRlp TxnsRlp
	_, err = pool.PeekBest(ctx, 10, &txnsRlp, 0)
	require.NoError(err)

	// Step 4: Verify the pre-Osaka txn was fully discarded.
	require.Equal(0, pool.pending.Len(), "txn must be removed from pending")
	require.Equal(uint64(0), pool.totalBlobsInPool.Load(), "blob counter must be decremented to 0")
	_, inByHash := pool.byHash[string(blobTxn.IDHash[:])]
	require.False(inByHash, "txn must be removed from byHash")

	// Step 5: A valid Osaka-shaped blob txn must now be admittable (not rejected
	// with BlobPoolOverflow), proving the counters were properly cleaned up.
	chainID := testforks.Forks["Cancun"].ChainID
	osakaRlp := makeWrappedBlobTxnRlpWithCellProofs(t, chainID, 2)
	parseCtx := NewTxnParseContext(*chainID)
	parseCtx.WithSender(false)
	var osakaSlot TxnSlot
	_, err = parseCtx.ParseTransaction(osakaRlp, 0, &osakaSlot, nil, false, true, nil)
	require.NoError(err)
	osakaSlot.IDHash[0] = 34
	{
		var txnSlots TxnSlots
		txnSlots.Append(&osakaSlot, addr[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		require.Equal(txpoolcfg.Success, reasons[0], reasons[0].String())
	}
}

func TestWrappedSixBlobTxnExceedsRlpLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	require := require.New(t)

	chainID := testforks.Forks["Osaka"].ChainID
	rawTxn := makeWrappedBlobTxnRlpWithCellProofs(t, chainID, params.MaxBlobsPerTxn)

	parseCtx := NewTxnParseContext(*chainID)
	parseCtx.WithSender(false)
	parseCtx.ValidateRLP(ValidateSerializedTxn)

	var slot TxnSlot
	_, err := parseCtx.ParseTransaction(rawTxn, 0, &slot, nil, false, true, nil)
	require.NoError(err)
}

func TestGetBlobs(t *testing.T) {
	assert, require := assert.New(t), require.New(t)
	ch := make(chan Announcements, 5)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db := mdbxtest.NewTestPoolDB(t)
	cfg := txpoolcfg.DefaultConfig
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	// Setting limits for blobs in the pool
	cfg.TotalBlobPoolLimit = 20

	sendersCache := kvcache.New(kvcache.DefaultCoherentConfig)
	pool, err := New(ctx, ch, db, coreDB, cfg, sendersCache, testforks.Forks["Cancun"], nil, nil, func() {}, nil, nil, log.New())
	require.NoError(err)
	pool.started.Store(true)
	require.NotNil(pool)
	pool.blockGasLimit.Store(30000000)
	var stateVersionID uint64 = 0

	h1 := gointerfaces.ConvertHashToH256([32]byte{})
	change := &remoteproto.StateChangeBatch{
		StateVersionId:       stateVersionID,
		PendingBlockBaseFee:  200_000,
		BlockGasLimit:        math.MaxUint64,
		PendingBlobFeePerGas: 100_000,
		ChangeBatch: []*remoteproto.StateChange{
			{BlockHeight: 0, BlockHash: h1},
		},
	}
	var addr [20]byte

	// Add 1 eth to the user account, as a part of change
	acc := accounts.Account{
		Nonce:       0,
		Balance:     *uint256.NewInt(1 * common.Ether),
		CodeHash:    accounts.EmptyCodeHash,
		Incarnation: 1,
	}
	v := accounts.SerialiseV3(&acc)

	for i := range 11 {
		addr[0] = uint8(i + 1)
		change.ChangeBatch[0].Changes = append(change.ChangeBatch[0].Changes, &remoteproto.AccountChange{
			Action:  remoteproto.Action_UPSERT,
			Address: gointerfaces.ConvertAddressToH160(addr),
			Data:    v,
		})
	}

	tx, err := db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()
	err = pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{})
	require.NoError(err)
	blobHashes := make([]common.Hash, 0, 20)

	// Adding 2 blobs with 1 txn
	txnSlots := TxnSlots{}
	addr[0] = uint8(1)
	blobTxn := makeBlobTxn() // makes a txn with 2 blobs
	blobTxn.IDHash[0] = uint8(3)
	blobTxn.Nonce = 0
	blobTxn.Txn.(*types.BlobTx).GasLimit = 50000
	txnSlots.Append(&blobTxn, addr[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txnSlots)
	require.NoError(err)
	for _, reason := range reasons {
		assert.Equal(txpoolcfg.Success, reason, reason.String())
	}
	blobHashes = append(blobHashes, blobTxn.GetBlobHashes()...)

	blobBundles := pool.GetBlobs(blobHashes)
	require.Equal(len(blobBundles), len(blobHashes))
	blobs := make([][]byte, 0, len(blobBundles))
	proofs := make([]goethkzg.KZGProof, 0, len(blobBundles))
	for _, bb := range blobBundles {
		blobs = append(blobs, bb.Blob)
		proofs = append(proofs, bb.Proofs...)
	}
	require.Equal(len(proofs), len(blobHashes))
	blob0, _, proofs0 := blobTxn.BlobBundle(0)
	blob1, _, proofs1 := blobTxn.BlobBundle(1)
	assert.Equal(blob0, blobs[0])
	assert.Equal(blob1, blobs[1])
	assert.Equal(proofs0[0], proofs[0])
	assert.Equal(proofs1[0], proofs[1])
}

func TestGasLimitChanged(t *testing.T) {
	assert, require := assert.New(t), require.New(t)
	ch := make(chan Announcements, 100)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db := mdbxtest.NewTestPoolDB(t)
	cfg := txpoolcfg.DefaultConfig
	sendersCache := kvcache.New(kvcache.DefaultCoherentConfig)
	pool, err := New(ctx, ch, db, coreDB, cfg, sendersCache, chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, log.New())
	require.NoError(err)
	pool.started.Store(true)
	require.NotNil(pool)
	var stateVersionID uint64 = 0
	pendingBaseFee := uint64(200000)
	// start blocks from 0, set empty hash - then kvcache will also work on this
	h1 := gointerfaces.ConvertHashToH256([32]byte{})
	var addr [20]byte
	addr[0] = 1
	acc := accounts.Account{
		Nonce:       0,
		Balance:     *uint256.NewInt(1 * common.Ether),
		CodeHash:    accounts.EmptyCodeHash,
		Incarnation: 1,
	}
	v := accounts.SerialiseV3(&acc)
	tx, err := db.BeginRw(ctx)
	require.NoError(err)
	defer tx.Rollback()

	change := &remoteproto.StateChangeBatch{
		StateVersionId:      stateVersionID,
		PendingBlockBaseFee: pendingBaseFee,
		BlockGasLimit:       50_000,
		ChangeBatch: []*remoteproto.StateChange{
			{BlockHeight: 0, BlockHash: h1},
		},
	}
	change.ChangeBatch[0].Changes = append(change.ChangeBatch[0].Changes, &remoteproto.AccountChange{
		Action:  remoteproto.Action_UPSERT,
		Address: gointerfaces.ConvertAddressToH160(addr),
		Data:    v,
	})
	err = pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{})
	require.NoError(err)

	var txnSlots TxnSlots
	txnSlot1 := newTestTxnSlot(3, 0, 300000, 300000, 100_000)
	txnSlot1.IDHash[0] = 1
	txnSlots.Append(txnSlot1, addr[:], true)

	reasons, err := pool.AddLocalTxns(ctx, txnSlots)
	require.NoError(err)
	for _, reason := range reasons {
		assert.Equal(txpoolcfg.GasLimitTooHigh, reason)
	}

	change.ChangeBatch[0].Changes = nil
	change.BlockGasLimit = 150_000
	err = pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{})
	require.NoError(err)

	reasons, err = pool.AddLocalTxns(ctx, txnSlots)
	require.NoError(err)

	for _, reason := range reasons {
		assert.Equal(txpoolcfg.Success, reason, reason.String())
	}
}

// sender - immutable structure which stores only nonce and balance of account
type sender struct {
	balance uint256.Int
	nonce   uint64
}

func newSender(nonce uint64, balance uint256.Int) *sender {
	return &sender{nonce: nonce, balance: balance}
}

// TestZombieQueuedEviction verifies that queued transactions whose nonce is so far ahead of
// the sender's on-chain nonce that they can never become pending are evicted from the pool.
// This covers Bug #2: "zombie" queued txns on Gnosis Chain (e.g. on-chain nonce=281 but
// queued nonce=16814, a gap of 16,533 that can never be filled).
func TestZombieQueuedEviction(t *testing.T) {
	assert, require := assert.New(t), require.New(t)
	ch := make(chan Announcements, 100)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db := mdbxtest.NewTestPoolDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	cfg := txpoolcfg.DefaultConfig
	cfg.MaxNonceGap = 64 // explicit, same as default
	sendersCache := kvcache.New(kvcache.DefaultCoherentConfig)
	pool, err := New(ctx, ch, db, coreDB, cfg, sendersCache, chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, log.New())
	require.NoError(err)
	pool.started.Store(true)
	require.NotNil(pool)

	pendingBaseFee := uint64(200_000)
	h1 := gointerfaces.ConvertHashToH256([32]byte{})
	var senderAddr [20]byte
	senderAddr[0] = 0x42

	// Set sender's on-chain nonce = 5
	acc := accounts.Account{
		Nonce:       5,
		Balance:     *uint256.NewInt(1 * common.Ether),
		CodeHash:    accounts.EmptyCodeHash,
		Incarnation: 0,
	}
	v := accounts.SerialiseV3(&acc)
	change := &remoteproto.StateChangeBatch{
		StateVersionId:      0,
		PendingBlockBaseFee: pendingBaseFee,
		BlockGasLimit:       1_000_000,
		ChangeBatch: []*remoteproto.StateChange{
			{
				BlockHeight: 0,
				BlockHash:   h1,
				Changes: []*remoteproto.AccountChange{
					{
						Action:  remoteproto.Action_UPSERT,
						Address: gointerfaces.ConvertAddressToH160(senderAddr),
						Data:    v,
					},
				},
			},
		},
	}
	require.NoError(pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))

	t.Run("zombie tx with impossible nonce gap is evicted", func(t *testing.T) {
		// nonce = 5 + 64 + 1 = 70, gap=65 > MaxNonceGap(64)
		zombieNonce := uint64(5 + cfg.MaxNonceGap + 1)
		var txnSlots TxnSlots
		slot := newTestTxnSlot(zombieNonce, 0, 300_000, 300_000, 100_000)
		slot.IDHash[0] = 0xAA
		txnSlots.Append(slot, senderAddr[:], true)

		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		require.Len(reasons, 1)
		assert.Equal(txpoolcfg.NonceTooDistant, reasons[0],
			"zombie tx (nonce gap %d > MaxNonceGap %d) should be evicted with NonceTooDistant",
			zombieNonce-5, cfg.MaxNonceGap)

		_, _, queued := pool.CountContent()
		assert.Equal(0, queued, "queued pool should be empty after zombie eviction")
	})

	t.Run("tx at exactly MaxNonceGap boundary is kept", func(t *testing.T) {
		// nonce = 5 + 64 = 69, gap=64 == MaxNonceGap (NOT evicted)
		boundaryNonce := uint64(5 + cfg.MaxNonceGap)
		var txnSlots TxnSlots
		slot := newTestTxnSlot(boundaryNonce, 0, 300_000, 300_000, 100_000)
		slot.IDHash[0] = 0xBB
		txnSlots.Append(slot, senderAddr[:], true)

		reasons, err := pool.AddLocalTxns(ctx, txnSlots)
		require.NoError(err)
		require.Len(reasons, 1)
		// gap = boundaryNonce - noGapsNonce. noGapsNonce=5 (no consecutive txns).
		// 64 is NOT > 64, so the tx should be kept (in queued due to nonce gap).
		assert.Equal(txpoolcfg.Success, reasons[0],
			"tx at exactly MaxNonceGap boundary (gap=%d) should be accepted", cfg.MaxNonceGap)
	})

	t.Run("consecutive txns beyond MaxNonceGap are kept", func(t *testing.T) {
		// If there are consecutive txns 5, 6, 7, ..., 5+MaxNonceGap+5, they should all be kept
		// because the gap from noGapsNonce is always 0 for consecutive txns.
		var txnSlots TxnSlots
		baseNonce := uint64(5)
		// Clear the pool first by using a fresh pool
		ch2 := make(chan Announcements, 100)
		coreDB2 := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
		db2 := mdbxtest.NewTestPoolDB(t)
		cfg2 := txpoolcfg.DefaultConfig
		cfg2.MaxNonceGap = 10 // small gap for this test
		pool2, err := New(ctx, ch2, db2, coreDB2, cfg2, kvcache.New(kvcache.DefaultCoherentConfig),
			chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, log.New())
		require.NoError(err)
		pool2.started.Store(true)

		acc2 := accounts.Account{
			Nonce:    baseNonce,
			Balance:  *uint256.NewInt(10 * common.Ether),
			CodeHash: accounts.EmptyCodeHash,
		}
		v2 := accounts.SerialiseV3(&acc2)
		var addr2 [20]byte
		addr2[0] = 0x99
		change2 := &remoteproto.StateChangeBatch{
			StateVersionId:      0,
			PendingBlockBaseFee: pendingBaseFee,
			BlockGasLimit:       1_000_000,
			ChangeBatch: []*remoteproto.StateChange{
				{
					BlockHeight: 0,
					BlockHash:   gointerfaces.ConvertHashToH256([32]byte{1}),
					Changes: []*remoteproto.AccountChange{
						{Action: remoteproto.Action_UPSERT, Address: gointerfaces.ConvertAddressToH160(addr2), Data: v2},
					},
				},
			},
		}
		require.NoError(pool2.OnNewBlock(ctx, change2, TxnSlots{}, TxnSlots{}, TxnSlots{}))

		// Add consecutive txns: nonces 5, 6, 7, ..., 5+MaxNonceGap+5 = 20
		count := int(cfg2.MaxNonceGap + 5 + 1)
		for i := range count {
			txnSlots.Txns = nil
			txnSlots.Senders = txnSlots.Senders[:0]
			txnSlots.IsLocal = txnSlots.IsLocal[:0]
			slot := newTestTxnSlot(baseNonce+uint64(i), 0, 300_000, 300_000, 100_000)
			slot.IDHash[0] = uint8(0xC0 + i)
			txnSlots.Append(slot, addr2[:], true)
			reasons, err := pool2.AddLocalTxns(ctx, txnSlots)
			require.NoError(err)
			assert.Equal(txpoolcfg.Success, reasons[0],
				"consecutive tx nonce=%d should not be evicted (gap from noGapsNonce is 0)", baseNonce+uint64(i))
		}
		// All consecutive txns (no nonce gaps) should be accepted and promoted to pending.
		// The key check is that NONE were evicted with NonceTooDistant — verified above per-tx.
		pending2, _, queued2 := pool2.CountContent()
		assert.Equal(0, queued2, "no consecutive txns should be zombie-evicted (queued should be drained to pending)")
		assert.Equal(count, pending2, "all consecutive txns should be pending (no gaps, sufficient balance)")
	})
}

// TestStalePendingEvictionViaMineNonce verifies that when the execution layer
// correctly emits a state-diff UPSERT for an AuRa/Gnosis system-transaction
// sender (the apply loop sends the finalize writes to the accumulator), the txpool
// evicts the now-stale pending transactions.
//
// Scenario:
//  1. addr1 has two pending txns: T1 (nonce=0) and T2 (nonce=1).
//  2. The block mines T1 from the pool AND an AuRa system tx at nonce=1,
//     advancing the on-chain nonce to 2. Only T1 appears in minedTxns.
//  3. The EL (after the fix) emits addr1 with nonce=2 in
//     stateChanges. The pool receives this via OnNewBlock.
//  4. removeMined removes T1; onSenderStateChange(nonce=2) evicts T2 (nonce=1).
func TestStalePendingEvictionViaMineNonce(t *testing.T) {
	asrt := assert.New(t)
	req := require.New(t)
	logger := log.New()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	ch := make(chan Announcements, 100)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	cfg := txpoolcfg.DefaultConfig

	// LatestBatchCache — avoids coherence-version coupling.
	pool, err := New(ctx, ch, nil, coreDB, cfg, kvcache.NewLatestBatchCache(), chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, logger)
	req.NoError(err)
	pool.started.Store(true)
	req.NotNil(pool)

	var addr1 [20]byte
	addr1[0] = 1
	h0 := gointerfaces.ConvertHashToH256([32]byte{})

	// writeAccount writes addr1 to coreDB at the given nonce so that senders.info
	// (which reads from cache if present, otherwise from the DB) returns the expected value.
	writeAccount := func(nonce, txNum uint64) {
		tx, werr := coreDB.BeginTemporalRw(ctx)
		req.NoError(werr)
		defer tx.Rollback()
		sd, werr := execctx.NewSharedDomains(ctx, tx, logger)
		req.NoError(werr)
		a := accounts.Account{
			Nonce: nonce, Balance: *uint256.NewInt(1 * common.Ether),
			CodeHash: accounts.EmptyCodeHash, Incarnation: 1,
		}
		req.NoError(sd.DomainPut(kv.AccountsDomain, tx, addr1[:], accounts.SerialiseV3(&a), txNum, nil))
		req.NoError(sd.Flush(ctx, tx))
		sd.Close()
		req.NoError(tx.Commit())
	}

	serialiseAcc := func(nonce uint64) []byte {
		a := accounts.Account{
			Nonce: nonce, Balance: *uint256.NewInt(1 * common.Ether),
			CodeHash: accounts.EmptyCodeHash, Incarnation: 1,
		}
		return accounts.SerialiseV3(&a)
	}

	// ── Step 1: write addr1 nonce=0 to DB and bootstrap pool ─────────────────
	writeAccount(0, 0)
	initChange := &remoteproto.StateChangeBatch{
		StateVersionId: 0, PendingBlockBaseFee: 200_000, BlockGasLimit: 1_000_000,
		ChangeBatch: []*remoteproto.StateChange{{BlockHeight: 0, BlockHash: h0}},
	}
	initChange.ChangeBatch[0].Changes = append(initChange.ChangeBatch[0].Changes, &remoteproto.AccountChange{
		Action:  remoteproto.Action_UPSERT,
		Address: gointerfaces.ConvertAddressToH160(addr1),
		Data:    serialiseAcc(0),
	})
	req.NoError(pool.OnNewBlock(ctx, initChange, TxnSlots{}, TxnSlots{}, TxnSlots{}))

	// ── Step 2: add T1 (nonce=0) and T2 (nonce=1) to pending ────────────────
	T1 := newTestTxnSlot(0, 0, 300_000, 300_000, 100_000)
	T1.IDHash[0] = 1
	T2 := newTestTxnSlot(1, 0, 300_000, 300_000, 100_000)
	T2.IDHash[0] = 2
	var slots TxnSlots
	slots.Append(T1, addr1[:], true)
	slots.Append(T2, addr1[:], true)
	reasons, err := pool.AddLocalTxns(ctx, slots)
	req.NoError(err)
	for _, r := range reasons {
		asrt.Equal(txpoolcfg.Success, r, r.String())
	}
	pending, _, _ := pool.CountContent()
	asrt.Equal(2, pending, "both T1 and T2 should be in pending")

	// ── Step 3: advance DB nonce to 2 (T1 mined + AuRa system tx at nonce=1) ─
	writeAccount(2, 1)

	// ── Step 4: OnNewBlock with the correct stateChanges from the fixed EL ───
	// addr1 appears in stateChanges with nonce=2 because the apply loop sends the
	// finalize writes to the accumulator.
	h1 := gointerfaces.ConvertHashToH256([32]byte{1})
	blockChange := &remoteproto.StateChangeBatch{
		StateVersionId: 1, PendingBlockBaseFee: 200_000, BlockGasLimit: 1_000_000,
		ChangeBatch: []*remoteproto.StateChange{{BlockHeight: 1, BlockHash: h1}},
	}
	blockChange.ChangeBatch[0].Changes = append(blockChange.ChangeBatch[0].Changes, &remoteproto.AccountChange{
		Action:  remoteproto.Action_UPSERT,
		Address: gointerfaces.ConvertAddressToH160(addr1),
		Data:    serialiseAcc(2), // EL now correctly emits nonce=2
	})

	minedT1 := newTestTxnSlot(0, 0, 300_000, 300_000, 100_000)
	minedT1.IDHash[0] = 1
	var minedSlots TxnSlots
	minedSlots.Append(minedT1, addr1[:], true)

	req.NoError(pool.OnNewBlock(ctx, blockChange, TxnSlots{}, TxnSlots{}, minedSlots))

	// ── Step 5: T1 removed by removeMined; T2 evicted by onSenderStateChange ─
	// senderNonce=2 (from DB) > T2.Nonce=1 → NonceTooLow.
	pending, _, queued := pool.CountContent()
	asrt.Equal(0, pending, "T2 must be evicted: on-chain nonce=2 > T2.nonce=1")
	asrt.Equal(0, queued, "no queued txns expected")
}

// TestQueuedTxnPromotedAfterStaleAddLocal reproduces the failure mode observed
// on the kurtosis assertoor_regular_test in CI run 25366656375: a transaction
// added via AddLocalTxns gets misclassified into queued because senders.info
// returned the previous block's sender nonce, and then stays queued forever
// because no subsequent block touches that sender on-chain.
//
// Background: PR #20195 (pre-commit dispatch + overlay-aware RPC) lets an RPC
// client see a receipt — and submit the next-nonce tx — before the txpool has
// processed the dispatched StateChangeBatch. PR #20515 narrowed but did not
// close the resulting race: AddLocalTxns can still capture a cacheView whose
// LatestBatchCache lookups return the pre-block sender nonce. With NoNonceGaps
// unset, the new tx lands in queued. The only mechanism that re-evaluates a
// queued sender's bits is `addTxnsOnNewBlock`'s sendersWithChangedState loop,
// which depends on the sender appearing in stateChanges. If the sender's only
// outstanding tx is the misclassified one, its on-chain state never changes
// again and the tx is stuck (until the dormancy sweep evicts it).
//
// Scenario:
//  1. addr1 starts at on-chain nonce=0; OnNewBlock seeds the LatestBatchCache.
//  2. The chain advances addr1 to nonce=1 but the pool has not yet received
//     the corresponding StateChangeBatch. Modeled directly: write the new
//     on-chain state to the DB while the LatestBatchCache still holds nonce=0
//     from the seed batch — same observable conditions as the production
//     race when AddLocalTxns reads the cache before cache.OnNewBlock fires.
//  3. AddLocalTxns adds a nonce=1 tx. The cache hit returns nonce=0,
//     NoNonceGaps stays unset, the tx lands in queued.
//  4. A subsequent block arrives whose stateChanges does NOT touch addr1.
//  5. Assert: the queued tx has been re-evaluated against current state
//     (DB returns nonce=1) and promoted to pending.
//
// Today step 5 fails: addr1 is not in sendersWithChangedState for the new
// block, no onSenderStateChange call fires, and the tx stays queued.
func TestQueuedTxnPromotedAfterStaleAddLocal(t *testing.T) {
	asrt := assert.New(t)
	req := require.New(t)
	logger := log.New()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	ch := make(chan Announcements, 100)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	cfg := txpoolcfg.DefaultConfig

	// LatestBatchCache matches the in-process embedded RPC daemon configuration in
	// node/eth/backend.go and the cache the production failure was observed on.
	pool, err := New(ctx, ch, nil, coreDB, cfg, kvcache.NewLatestBatchCache(), chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, logger)
	req.NoError(err)
	pool.started.Store(true)
	req.NotNil(pool)

	var addr1 [20]byte
	addr1[0] = 1
	h0 := gointerfaces.ConvertHashToH256([32]byte{})

	serialiseAcc := func(nonce uint64) []byte {
		a := accounts.Account{
			Nonce: nonce, Balance: *uint256.NewInt(1 * common.Ether),
			CodeHash: accounts.EmptyCodeHash, Incarnation: 1,
		}
		return accounts.SerialiseV3(&a)
	}

	// 1) Bootstrap addr1 at nonce=0 in both DB and LatestBatchCache.
	writeTestSenderState(t, ctx, coreDB, logger, addr1, serialiseAcc(0), 0)
	initChange := &remoteproto.StateChangeBatch{
		StateVersionId: 0, PendingBlockBaseFee: 200_000, BlockGasLimit: 1_000_000,
		ChangeBatch: []*remoteproto.StateChange{{BlockHeight: 0, BlockHash: h0}},
	}
	initChange.ChangeBatch[0].Changes = append(initChange.ChangeBatch[0].Changes, &remoteproto.AccountChange{
		Action:  remoteproto.Action_UPSERT,
		Address: gointerfaces.ConvertAddressToH160(addr1),
		Data:    serialiseAcc(0),
	})
	req.NoError(pool.OnNewBlock(ctx, initChange, TxnSlots{}, TxnSlots{}, TxnSlots{}))

	// 2) Chain advances addr1 to nonce=1 (a tx from addr1 mined) but the pool
	// has not yet processed the StateChangeBatch for that block. The DB now
	// reflects the new on-chain state; the LatestBatchCache still holds nonce=0.
	writeTestSenderState(t, ctx, coreDB, logger, addr1, serialiseAcc(1), 1)

	// 3) AddLocalTxns runs in this race window. The LatestBatchCache hit returns
	// the stale nonce=0, so the nonce=1 tx is misclassified into queued.
	txn := newTestTxnSlot(1, 0, 300_000, 300_000, 100_000)
	txn.IDHash[0] = 1
	var slots TxnSlots
	slots.Append(txn, addr1[:], true)
	reasons, err := pool.AddLocalTxns(ctx, slots)
	req.NoError(err)
	for _, r := range reasons {
		asrt.Equal(txpoolcfg.Success, r, r.String())
	}
	pending, _, queued := pool.CountContent()
	asrt.Equal(0, pending, "race outcome: tx misclassified into queued, not pending")
	asrt.Equal(1, queued, "race outcome: tx misclassified into queued")

	// 4) Next block: stateChanges does NOT contain addr1. The sender's only
	// outstanding tx is the stuck queued one, so its on-chain state hasn't
	// changed since the block in step 2.
	h2 := gointerfaces.ConvertHashToH256([32]byte{2})
	block2Change := &remoteproto.StateChangeBatch{
		StateVersionId: 2, PendingBlockBaseFee: 200_000, BlockGasLimit: 1_000_000,
		ChangeBatch: []*remoteproto.StateChange{{BlockHeight: 2, BlockHash: h2}},
	}
	req.NoError(pool.OnNewBlock(ctx, block2Change, TxnSlots{}, TxnSlots{}, TxnSlots{}))

	// 5) The queued tx must have been re-evaluated against current state
	// (DB returns nonce=1) and promoted to pending.
	pending, _, queued = pool.CountContent()
	asrt.Equal(1, pending, "queued tx must be promoted after re-evaluation")
	asrt.Equal(0, queued, "queued must be empty after promotion")
}

// TestOnNewBlockRefreshesDepthMetrics pins that the txpool_pending/basefee/queued
// gauges reflect the live sub-pool sizes after each block. They must not depend on
// logStats, which only runs on the LogEvery tick (forced to 3 minutes for every node
// in cmd/utils/flags.go) — coupling the gauges to it left dashboards reading a value
// up to 3 minutes stale while the pool churned every block.
func TestOnNewBlockRefreshesDepthMetrics(t *testing.T) {
	asrt := assert.New(t)
	req := require.New(t)
	logger := log.New()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	ch := make(chan Announcements, 100)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	cfg := txpoolcfg.DefaultConfig
	pool, err := New(ctx, ch, nil, coreDB, cfg, kvcache.NewLatestBatchCache(), chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, logger)
	req.NoError(err)
	pool.started.Store(true)
	req.NotNil(pool)

	var addr1 [20]byte
	addr1[0] = 1
	h0 := gointerfaces.ConvertHashToH256([32]byte{})
	serialiseAcc := func(nonce uint64) []byte {
		a := accounts.Account{
			Nonce: nonce, Balance: *uint256.NewInt(1 * common.Ether),
			CodeHash: accounts.EmptyCodeHash, Incarnation: 1,
		}
		return accounts.SerialiseV3(&a)
	}

	writeTestSenderState(t, ctx, coreDB, logger, addr1, serialiseAcc(0), 0)
	initChange := &remoteproto.StateChangeBatch{
		StateVersionId: 0, PendingBlockBaseFee: 200_000, BlockGasLimit: 1_000_000,
		ChangeBatch: []*remoteproto.StateChange{{BlockHeight: 0, BlockHash: h0}},
	}
	initChange.ChangeBatch[0].Changes = append(initChange.ChangeBatch[0].Changes, &remoteproto.AccountChange{
		Action:  remoteproto.Action_UPSERT,
		Address: gointerfaces.ConvertAddressToH160(addr1),
		Data:    serialiseAcc(0),
	})
	req.NoError(pool.OnNewBlock(ctx, initChange, TxnSlots{}, TxnSlots{}, TxnSlots{}))

	// Executable txn (nonce 0 == on-chain nonce) → pending; nonce-gapped txn (nonce 3) → queued.
	execTxn := newTestTxnSlot(0, 0, 300_000, 300_000, 100_000)
	execTxn.IDHash[0] = 1
	gappedTxn := newTestTxnSlot(3, 0, 300_000, 300_000, 100_000)
	gappedTxn.IDHash[0] = 2
	var slots TxnSlots
	slots.Append(execTxn, addr1[:], true)
	slots.Append(gappedTxn, addr1[:], true)
	_, err = pool.AddLocalTxns(ctx, slots)
	req.NoError(err)

	_, _, wantQueued := pool.CountContent()
	req.Positive(wantQueued, "test needs a non-empty queued pool to be meaningful")

	// Poison the gauges so a stale reading can't accidentally match the live count.
	const sentinel = -12345
	pendingSubCounter.SetInt(sentinel)
	basefeeSubCounter.SetInt(sentinel)
	queuedSubCounter.SetInt(sentinel)

	// A subsequent block that touches no pool sender must still refresh the gauges.
	h1 := gointerfaces.ConvertHashToH256([32]byte{1})
	block1 := &remoteproto.StateChangeBatch{
		StateVersionId: 1, PendingBlockBaseFee: 200_000, BlockGasLimit: 1_000_000,
		ChangeBatch: []*remoteproto.StateChange{{BlockHeight: 1, BlockHash: h1}},
	}
	req.NoError(pool.OnNewBlock(ctx, block1, TxnSlots{}, TxnSlots{}, TxnSlots{}))

	pending, baseFee, queued := pool.CountContent()
	asrt.EqualValues(pending, pendingSubCounter.GetValue(), "pending gauge stale after OnNewBlock")
	asrt.EqualValues(baseFee, basefeeSubCounter.GetValue(), "baseFee gauge stale after OnNewBlock")
	asrt.EqualValues(queued, queuedSubCounter.GetValue(), "queued gauge stale after OnNewBlock")
}

type rangeProbePoolDB struct {
	kv.RwDB
	onRange func()
}

func (d rangeProbePoolDB) View(ctx context.Context, fn func(kv.Tx) error) error {
	return d.RwDB.View(ctx, func(tx kv.Tx) error {
		return fn(rangeProbeTx{Tx: tx, onRange: d.onRange})
	})
}

type rangeProbeTx struct {
	kv.Tx
	onRange func()
}

func (tx rangeProbeTx) Range(table string, from, to []byte, asc order.By, limit int) (stream.KV, error) {
	tx.onRange()
	return tx.Tx.Range(table, from, to, asc, limit)
}

func TestFromDBLoadsUnderPoolLock(t *testing.T) {
	ctx, pool, _, _, _ := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	reads := 0
	pool.poolDB = rangeProbePoolDB{RwDB: pool.poolDB, onRange: func() {
		reads++
		if pool.lock.TryLock() {
			pool.lock.Unlock()
			t.Error("fromDB must hold p.lock while it populates the pool")
		}
	}}

	require.NoError(t, pool.fromDB(ctx))
	require.Positive(t, reads)
}

// failingGetOnePoolDB hands out read transactions whose GetOne always fails, so
// a test can make OnNewBlock fail inside the lock.
type failingGetOnePoolDB struct {
	kv.RwDB
	err error
}

func (d failingGetOnePoolDB) BeginRo(ctx context.Context) (kv.Tx, error) {
	//nolint:gocritic // pass-through: the caller owns the rollback
	tx, err := d.RwDB.BeginRo(ctx)
	if err != nil {
		return nil, err
	}
	return failingGetOneTx{Tx: tx, err: d.err}, nil
}

type failingGetOneTx struct {
	kv.Tx
	err error
}

func (t failingGetOneTx) GetOne(_ string, _ []byte) ([]byte, error) { return nil, t.err }

// A block OnNewBlock failed to apply is not a block the pool has seen. The
// failure has to reach the deferred block that advances lastSeenBlock, which the
// same branch guards the waiter broadcast with, so a shadowed error there would
// leave the pool claiming progress it never made.
func TestOnNewBlockFailureKeepsChainProgress(t *testing.T) {
	ctx, pool, poolDB, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)

	// The blob lookup is the first read inside the lock, and it is the only one
	// whose error the compiler cannot see is dropped.
	blobTxn := newTestBlobTxnSlot(0, 0, 1, 2, 21_000)
	blobTxn.IDHash[0] = 7
	var unwindBlobTxns TxnSlots
	unwindBlobTxns.Append(blobTxn, sender[:], false)

	readErr := errors.New("pool read failed")
	pool.poolDB = failingGetOnePoolDB{RwDB: poolDB, err: readErr}

	before := pool.lastSeenBlock.Load()
	change := &remoteproto.StateChangeBatch{
		StateVersionId:      1,
		PendingBlockBaseFee: 1,
		BlockGasLimit:       1_000_000,
		ChangeBatch: []*remoteproto.StateChange{{
			BlockHeight: before + 1,
			BlockHash:   gointerfaces.ConvertHashToH256(common.Hash{1}),
		}},
	}
	require.ErrorIs(t, pool.OnNewBlock(ctx, change, TxnSlots{}, unwindBlobTxns, TxnSlots{}), readErr)
	require.Equal(t, before, pool.lastSeenBlock.Load())
}

// A txn that falls back to baseFee when the base fee rises, and returns when it falls, is
// announced once: when it first becomes pending.
func TestBaseFeeRoundTripAnnouncesOnce(t *testing.T) {
	ch := make(chan Announcements, 100)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	db := mdbxtest.NewTestPoolDB(t)
	sendersCache := kvcache.New(kvcache.DefaultCoherentConfig)
	pool, err := New(ctx, ch, db, coreDB, txpoolcfg.DefaultConfig, sendersCache, chain.AllProtocolChanges, nil, nil, func() {}, nil, nil, log.New())
	require.NoError(t, err)
	pool.started.Store(true)

	var addr [20]byte
	addr[0] = 1
	acc := accounts.Account{Balance: *uint256.NewInt(1 * common.Ether), CodeHash: accounts.EmptyCodeHash, Incarnation: 1}
	change := &remoteproto.StateChangeBatch{
		PendingBlockBaseFee: 1_000_000,
		BlockGasLimit:       1_000_000,
		ChangeBatch:         []*remoteproto.StateChange{{BlockHeight: 0, BlockHash: gointerfaces.ConvertHashToH256([32]byte{})}},
	}
	change.ChangeBatch[0].Changes = append(change.ChangeBatch[0].Changes, &remoteproto.AccountChange{
		Action:  remoteproto.Action_UPSERT,
		Address: gointerfaces.ConvertAddressToH160(addr),
		Data:    accounts.SerialiseV3(&acc),
	})
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))

	var txnSlots TxnSlots
	txnSlot := newTestTxnSlot(0, 0, 100_000, 2_000_000, 100_000)
	txnSlot.IDHash[0] = 1
	txnSlots.Append(txnSlot, addr[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txnSlots)
	require.NoError(t, err)
	require.Equal(t, txpoolcfg.Success, reasons[0], reasons[0].String())

	announced := 0
	drain := func() {
		for {
			select {
			case a := <-ch:
				announced += a.Len()
			default:
				return
			}
		}
	}
	drain()
	require.Equal(t, 1, announced, "the txn becomes pending on add")

	change.ChangeBatch[0].Changes = nil
	for _, baseFee := range []uint64{3_000_000, 1_000_000, 3_000_000, 1_000_000} {
		change.PendingBlockBaseFee = baseFee
		require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	}
	drain()
	require.Equal(t, 1, announced, "a return to pending is not a new pending txn")
}

func TestFromDBBlobsOutliveReadTx(t *testing.T) {
	require := require.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	chainConfig := testforks.Forks["Osaka"]
	coreDB := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	poolDB := mdbxtest.NewTestPoolDB(t)
	pool, err := New(ctx, make(chan Announcements, 5), poolDB, coreDB, txpoolcfg.DefaultConfig,
		kvcache.New(kvcache.DefaultCoherentConfig), chainConfig, nil, nil, func() {}, nil, nil, log.New())
	require.NoError(err)

	sender := common.Address{1}
	acc := accounts.Account{Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.EmptyCodeHash, Incarnation: 1}
	require.NoError(pool.OnNewBlock(ctx, &remoteproto.StateChangeBatch{
		PendingBlockBaseFee:  1,
		BlockGasLimit:        30_000_000,
		PendingBlobFeePerGas: 1,
		ChangeBatch: []*remoteproto.StateChange{{
			BlockHash: gointerfaces.ConvertHashToH256(common.Hash{}),
			Changes: []*remoteproto.AccountChange{{
				Action:  remoteproto.Action_UPSERT,
				Address: gointerfaces.ConvertAddressToH160(sender),
				Data:    accounts.SerialiseV3(&acc),
			}},
		}},
	}, TxnSlots{}, TxnSlots{}, TxnSlots{}))

	txnRlp := makeWrappedBlobTxnRlpWithCellProofs(t, chainConfig.ChainID, 2)
	parseCtx := NewTxnParseContext(*chainConfig.ChainID)
	parseCtx.WithSender(false)
	var slot TxnSlot
	_, err = parseCtx.ParseTransaction(txnRlp, 0, &slot, nil, false, true, nil)
	require.NoError(err)
	blobHashes := slot.GetBlobHashes()

	require.NoError(poolDB.Update(ctx, func(tx kv.RwTx) error {
		return tx.Put(kv.PoolTransaction, slot.IDHash[:], append(sender[:], txnRlp...))
	}))
	require.NoError(pool.fromDB(ctx))

	bundles := pool.GetBlobs(blobHashes)
	require.Len(bundles, len(blobHashes))
	require.NotEmpty(bundles[0].Blob)
	want := bytes.Clone(bundles[0].Blob)

	require.NoError(poolDB.Update(ctx, func(tx kv.RwTx) error {
		return tx.Delete(kv.PoolTransaction, slot.IDHash[:])
	}))
	filler := bytes.Repeat([]byte{0xaa}, len(txnRlp)+20)
	for i := range 16 {
		require.NoError(poolDB.Update(ctx, func(tx kv.RwTx) error {
			return tx.Put(kv.PoolTransaction, []byte{byte(i)}, filler)
		}))
	}

	bundles = pool.GetBlobs(blobHashes)
	require.Len(bundles, len(blobHashes))
	require.Equal(want, bundles[0].Blob, "blob loaded from the pool DB must not change after its read tx ends")
}

func TestAddLocalTxnsKeepsEachReplacementOutcome(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	pool.discardReasonsLRU.Resize(1)
	var txns TxnSlots
	for i, fee := range []uint64{2, 4, 8} {
		txn := newTestTxnSlot(0, 0, fee, fee, 100_000)
		txn.IDHash[0] = byte(i + 1)
		txns.Append(txn, sender[:], true)
	}

	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{
		txpoolcfg.ReplacedByHigherTip, txpoolcfg.ReplacedByHigherTip, txpoolcfg.Success,
	}, reasons)
}

func TestAddLocalTxnsClearsPreviousDiscardReason(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	txn := newTestTxnSlot(0, 0, 1, 2, 100_000)
	txn.IDHash[0] = 1
	var txns TxnSlots
	txns.Append(txn, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	hash := string(txn.IDHash[:])
	pool.lock.Lock()
	pooled := pool.byHash[hash]
	pool.removeFromSubPool(pooled, "test")
	pool.discardLocked(pooled, txpoolcfg.Mined)
	pool.lock.Unlock()

	reasons, err = pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Contains(t, pool.byHash, hash)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
}

func TestAddLocalTxnsKeepsOriginalWhenReplacementRejected(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)

	original := newTestTxnSlot(0, 0, 1, 2, 100_000)
	original.IDHash[0] = 1
	var txns TxnSlots
	txns.Append(original, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	replacement := newTestSetCodeTxnSlot(0, 0, 10, 20, 100_000)
	replacement.IDHash[0] = 2
	replacement.AuthAndNonces = []AuthAndNonce{{authority: sender, nonce: 7}}
	txns = TxnSlots{}
	txns.Append(replacement, sender[:], true)
	reasons, err = pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.InvalidAuthorizationNonce}, reasons)

	require.Empty(t, pool.deletedTxns, "a rejected submission has no stored row to delete")
	require.Contains(t, pool.byHash, string(original.IDHash[:]))
	require.NotContains(t, pool.byHash, string(replacement.IDHash[:]))
	pending, baseFee, queued := pool.CountContent()
	require.Equal(t, 1, pending+baseFee+queued)
}

func TestAddLocalTxnsReplacesSetCodeTxnWithSameAuthorization(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	auth := AuthAndNonce{authority: common.Address{9}, nonce: 3}

	original := newTestSetCodeTxnSlot(0, 0, 1, 2, 100_000)
	original.IDHash[0] = 1
	original.AuthAndNonces = []AuthAndNonce{auth}
	var txns TxnSlots
	txns.Append(original, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	replacement := newTestSetCodeTxnSlot(0, 0, 10, 20, 100_000)
	replacement.IDHash[0] = 2
	replacement.AuthAndNonces = []AuthAndNonce{auth}
	txns = TxnSlots{}
	txns.Append(replacement, sender[:], true)
	reasons, err = pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	require.NotContains(t, pool.byHash, string(original.IDHash[:]))
	require.Contains(t, pool.byHash, string(replacement.IDHash[:]))
	require.Same(t, pool.byHash[string(replacement.IDHash[:])], pool.auths[auth])
}

func TestOnNewBlockKeepsOriginalWhenUnwoundReplacementRejected(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)

	original := newTestTxnSlot(0, 0, 1, 2, 100_000)
	original.IDHash[0] = 1
	var txns TxnSlots
	txns.Append(original, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	replacement := newTestSetCodeTxnSlot(0, 0, 10, 20, 100_000)
	replacement.IDHash[0] = 2
	replacement.AuthAndNonces = []AuthAndNonce{{authority: sender, nonce: 7}}
	var unwind TxnSlots
	unwind.Append(replacement, sender[:], false)

	account := accounts.Account{Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.EmptyCodeHash}
	change := &remoteproto.StateChangeBatch{
		PendingBlockBaseFee: 1,
		BlockGasLimit:       1_000_000,
		ChangeBatch: []*remoteproto.StateChange{{
			BlockHash: gointerfaces.ConvertHashToH256(common.Hash{1}),
			Changes: []*remoteproto.AccountChange{{
				Action:  remoteproto.Action_UPSERT,
				Address: gointerfaces.ConvertAddressToH160(sender),
				Data:    accounts.SerialiseV3(&account),
			}},
		}},
	}
	require.NoError(t, pool.OnNewBlock(ctx, change, unwind, TxnSlots{}, TxnSlots{}))

	require.Contains(t, pool.byHash, string(original.IDHash[:]))
	require.NotContains(t, pool.byHash, string(replacement.IDHash[:]))
	senderID, ok := pool.senders.getID(sender)
	require.True(t, ok)
	kept := pool.all.get(senderID, 0)
	require.NotNil(t, kept)
	require.Equal(t, original.IDHash, kept.TxnSlot.IDHash)
	pending, baseFee, queued := pool.CountContent()
	require.Equal(t, 1, pending+baseFee+queued)
}

func TestRemoteBatchAboveAccountSlotsIsAccepted(t *testing.T) {
	_, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	pool.started.Store(true)
	var txns []*TxnSlot
	for nonce := range 2 * pool.cfg.AccountSlots {
		txns = append(txns, newTestSenderTxnSlot(t, sender, nonce))
	}
	for i, reason := range submitRemoteTxns(t, pool, sender, txns...) {
		require.Equal(t, txpoolcfg.Success, reason, "input %d", i)
	}
}

func TestOnNewBlockKeepsUnwoundLocalTxnLocal(t *testing.T) {
	for _, local := range []bool{true, false} {
		t.Run(fmt.Sprintf("local=%t", local), func(t *testing.T) {
			ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
			slotsCount := 1
			if local {
				slotsCount = int(txpoolcfg.DefaultConfig.AccountSlots) + 4
				var txns TxnSlots
				for nonce := range slotsCount {
					txn := newTestTxnSlot(uint64(nonce), 0, 1, 2, 100_000)
					txn.IDHash[0] = byte(nonce + 1)
					txns.Append(txn, sender[:], true)
				}
				reasons, err := pool.AddLocalTxns(ctx, txns)
				require.NoError(t, err)
				for _, reason := range reasons {
					require.Equal(t, txpoolcfg.Success, reason)
				}
			}

			changeWithNonce := func(nonce uint64, blockHash common.Hash) *remoteproto.StateChangeBatch {
				account := accounts.Account{Nonce: nonce, Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.EmptyCodeHash}
				return &remoteproto.StateChangeBatch{
					PendingBlockBaseFee: 1,
					BlockGasLimit:       1_000_000,
					ChangeBatch: []*remoteproto.StateChange{{
						BlockHash: gointerfaces.ConvertHashToH256(blockHash),
						Changes: []*remoteproto.AccountChange{{
							Action:  remoteproto.Action_UPSERT,
							Address: gointerfaces.ConvertAddressToH160(sender),
							Data:    accounts.SerialiseV3(&account),
						}},
					}},
				}
			}

			mined := newTestTxnSlot(0, 0, 1, 2, 100_000)
			mined.IDHash[0] = 1
			var minedTxns TxnSlots
			minedTxns.Append(mined, sender[:], false)
			require.NoError(t, pool.OnNewBlock(ctx, changeWithNonce(1, common.Hash{1}), TxnSlots{}, TxnSlots{}, minedTxns))
			require.NotContains(t, pool.byHash, string(mined.IDHash[:]))

			unwound := newTestTxnSlot(0, 0, 1, 2, 100_000)
			unwound.IDHash[0] = 1
			var unwindTxns TxnSlots
			unwindTxns.Append(unwound, sender[:], false)
			require.NoError(t, pool.OnNewBlock(ctx, changeWithNonce(0, common.Hash{2}), unwindTxns, TxnSlots{}, TxnSlots{}))

			pending, baseFee, queued := pool.CountContent()
			require.Equal(t, slotsCount, pending+baseFee+queued)
			reunwound := pool.byHash[string(unwound.IDHash[:])]
			require.NotNil(t, reunwound)
			require.Equal(t, local, reunwound.subPool&IsLocal != 0)
		})
	}
}

func newTestSenderTxnSlot(t *testing.T, sender common.Address, nonce uint64) *TxnSlot {
	t.Helper()
	slot := newTestTxnSlot(nonce, 0, 1, 2, 100_000)
	slot.Txn.SetSender(accounts.InternAddress(sender))
	return encodeRemoteTxn(t, slot)
}

func providedNonces(t *testing.T, ctx context.Context, pool *TxPool) []uint64 {
	t.Helper()
	txns, err := pool.ProvideTxns(ctx)
	require.NoError(t, err)
	nonces := make([]uint64, len(txns))
	for i, txn := range txns {
		nonces[i] = txn.GetNonce()
	}
	return nonces
}

// A reorg re-injects the unwound txn as remote while the sender's next txn stays
// local.
func TestProvideTxnsKeepsSenderNonceOrderAfterUnwind(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	pool.started.Store(true)

	block := func(height byte, nonce uint64, direction remoteproto.Direction) *remoteproto.StateChangeBatch {
		account := accounts.Account{Nonce: nonce, Balance: *uint256.NewInt(common.Ether), CodeHash: accounts.EmptyCodeHash}
		return &remoteproto.StateChangeBatch{
			PendingBlockBaseFee: 1,
			BlockGasLimit:       1_000_000,
			ChangeBatch: []*remoteproto.StateChange{{
				BlockHeight: uint64(height),
				BlockHash:   gointerfaces.ConvertHashToH256(common.Hash{height}),
				Direction:   direction,
				Changes: []*remoteproto.AccountChange{{
					Action:  remoteproto.Action_UPSERT,
					Address: gointerfaces.ConvertAddressToH160(sender),
					Data:    accounts.SerialiseV3(&account),
				}},
			}},
		}
	}

	var local TxnSlots
	local.Append(newTestSenderTxnSlot(t, sender, 0), sender[:], true)
	local.Append(newTestSenderTxnSlot(t, sender, 1), sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, local)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)

	var mined TxnSlots
	mined.Append(newTestSenderTxnSlot(t, sender, 0), sender[:], false)
	require.NoError(t, pool.OnNewBlock(ctx, block(1, 1, remoteproto.Direction_FORWARD), TxnSlots{}, TxnSlots{}, mined))

	var unwound TxnSlots
	unwound.Append(newTestSenderTxnSlot(t, sender, 0), sender[:], false)
	require.NoError(t, pool.OnNewBlock(ctx, block(0, 0, remoteproto.Direction_UNWIND), unwound, TxnSlots{}, TxnSlots{}))
	pending, _, _ := pool.CountContent()
	require.Equal(t, 2, pending)

	require.Equal(t, []uint64{0, 1}, providedNonces(t, ctx, pool))
}

// One sender's nonces can reach the pool by different routes: a lower nonce via
// devp2p (remote) and a higher nonce via RPC (local).
func TestProvideTxnsKeepsSenderNonceOrderForRemoteThenLocal(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	pool.started.Store(true)

	var remote TxnSlots
	remote.Append(newTestSenderTxnSlot(t, sender, 0), sender[:], false)
	pool.AddRemoteTxns(ctx, remote, nil, nil)
	require.NoError(t, pool.processRemoteTxns(ctx))

	var local TxnSlots
	local.Append(newTestSenderTxnSlot(t, sender, 1), sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, local)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	pending, _, _ := pool.CountContent()
	require.Equal(t, 2, pending)

	require.Equal(t, []uint64{0, 1}, providedNonces(t, ctx, pool))
}

func submitRemoteTxns(t *testing.T, pool *TxPool, sender common.Address, txns ...*TxnSlot) []txpoolcfg.DiscardReason {
	t.Helper()
	var slots TxnSlots
	for _, txn := range txns {
		slots.Append(txn, sender[:], false)
	}
	pool.AddRemoteTxns(t.Context(), slots, nil, nil)
	reasons, err := pool.processRemoteBatch(t.Context())
	require.NoError(t, err)
	return reasons
}

// With SetCode or type-3 blob inputs, preparation opens the first state view.
// Run f when admission opens the next view, before it takes the lock to validate.
func onAdmissionView(pool *TxPool, f func()) {
	cache := &stateViewProbe{Cache: pool._stateCache}
	cache.onView = func() { cache.onView = f }
	pool._stateCache = cache
}

// Keep the transaction above the block gas limit during preparation and let it fit at admission.
func raiseGasLimitAtAdmission(pool *TxPool, gas uint64) {
	pool.blockGasLimit.Store(gas - 1)
	onAdmissionView(pool, func() { pool.blockGasLimit.Store(gas) })
}

func newTestSetCodeWithAuthorization(t *testing.T, chainID uint256.Int, nonce uint64) (*TxnSlot, AuthAndNonce) {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	auth, err := types.SignAuthorization(key, chainID, common.Address{2}, 0)
	require.NoError(t, err)
	slot := newTestSetCodeTxnSlot(nonce, 0, 1, 2, 100_000)
	slot.Txn.(*types.SetCodeTransaction).Authorizations = []types.Authorization{auth}
	return encodeRemoteTxn(t, slot), AuthAndNonce{crypto.PubkeyToAddress(key.PublicKey), 0}
}

func seedRemoteNonceChain(t *testing.T, pool *TxPool, sender common.Address, count uint64) []*TxnSlot {
	t.Helper()
	txns := make([]*TxnSlot, count)
	for nonce := range count {
		txns[nonce] = newTestSenderTxnSlot(t, sender, nonce)
	}
	reasons := submitRemoteTxns(t, pool, sender, txns...)
	require.Equal(t, slices.Repeat([]txpoolcfg.DiscardReason{txpoolcfg.Success}, len(txns)), reasons)
	return txns
}

func TestRemoteSenderPenaltyFollowsBatchOrder(t *testing.T) {
	for _, order := range []string{"ordinary then SetCode", "SetCode then ordinary", "SetCode then SetCode"} {
		t.Run(order, func(t *testing.T) {
			_, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
			pool.cfg.AccountSlots = 2
			seedRemoteNonceChain(t, pool, sender, 3)

			setCode, auth := newTestSetCodeWithAuthorization(t, pool.chainID, 4)
			first, second := newTestSenderTxnSlot(t, sender, 3), setCode
			switch order {
			case "SetCode then ordinary":
				first, second = second, first
			case "SetCode then SetCode":
				first, _ = newTestSetCodeWithAuthorization(t, pool.chainID, 3)
			}

			// The first input's penalty frees a slot for the second. If the second
			// is SetCode, its authorizations must be ready when that slot opens.
			reasons := submitRemoteTxns(t, pool, sender, first, second)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Spammer, txpoolcfg.Success}, reasons)
			require.Equal(t, 3, pool.all.count(first.SenderID), "one penalty leaves two seeded transactions plus the admitted input")
			require.Nil(t, first.AuthAndNonces, "a penalized input does not need authorization recovery")
			if second == setCode {
				require.Equal(t, []AuthAndNonce{auth}, setCode.AuthAndNonces)
			}
		})
	}
}

func TestRemoteAdmissionAboveAccountSlots(t *testing.T) {
	_, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	pool.cfg.AccountSlots = 2

	pooled, auth := newTestSetCodeWithAuthorization(t, pool.chainID, 2)
	resubmitted := *pooled
	reasons := submitRemoteTxns(t, pool, sender, newTestSenderTxnSlot(t, sender, 0), newTestSenderTxnSlot(t, sender, 1), pooled)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Success}, reasons)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.DuplicateHash}, submitRemoteTxns(t, pool, sender, newTestSenderTxnSlot(t, sender, 0)))
	require.Len(t, pool.byHash, 3, "a duplicate must not trigger the sender penalty")

	// The first input evicts the highest nonce. The copy now needs its own admission and authorization recovery.
	reasons = submitRemoteTxns(t, pool, sender, newTestSenderTxnSlot(t, sender, 3), &resubmitted)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Spammer, txpoolcfg.Success}, reasons)
	installed := pool.byHash[string(resubmitted.IDHash[:])]
	require.NotNil(t, installed)
	require.Same(t, &resubmitted, installed.TxnSlot)
	require.Same(t, installed, pool.auths[auth])
}

func TestSenderPenaltyKeepsBatchTogetherForPromotion(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	other := common.Address{2}
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, sender, other), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	pool.cfg.AccountSlots, pool.cfg.MaxNonceGap = 2, 1
	seedRemoteNonceChain(t, pool, sender, 3)

	// The penalty makes SetCode eligible for admission. The other sender's
	// nonce 2 survives only if promotion also sees its nonce 0 later in the batch.
	setCode, _ := newTestSetCodeWithAuthorization(t, pool.chainID, 2)
	var txns TxnSlots
	txns.Append(encodeRemoteTxn(t, newTestTxnSlot(2, 0, 2, 3, 100_000)), other[:], false)
	txns.Append(newTestSenderTxnSlot(t, sender, 3), sender[:], false)
	txns.Append(setCode, sender[:], false)
	txns.Append(encodeRemoteTxn(t, newTestTxnSlot(0, 0, 2, 3, 100_000)), other[:], false)
	pool.AddRemoteTxns(ctx, txns, nil, nil)
	reasons, err := pool.processRemoteBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Spammer, txpoolcfg.Success, txpoolcfg.Success}, reasons)
}

func TestRemoteSpammerKeepsLocalTransactions(t *testing.T) {
	for _, tc := range []struct {
		name      string
		localFrom int
		localTo   int
		want      []uint64
	}{
		{"local", 0, 17, []uint64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}},
		{"local suffix", 9, 17, []uint64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}},
		{"local prefix", 0, 9, []uint64{0, 1, 2, 3, 4, 5, 6, 7, 8}},
		{"local middle", 12, 13, []uint64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}},
		{"remote", 17, 17, []uint64{0, 1, 2, 3, 4, 5, 6, 7, 8}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, poolDB, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
			require.NoError(t, pool.start(ctx))
			pool.cfg.AccountSlots = 16
			pool.cfg.MaxNonceGap = 64

			for i := range 17 {
				txn := newTestTxnSlot(uint64(i), 0, 1, 2, 21_000)
				txn.IDHash[0] = byte(i + 1)
				var slots TxnSlots
				isLocal := i >= tc.localFrom && i < tc.localTo
				slots.Append(txn, sender[:], isLocal)
				if isLocal {
					reasons, err := pool.AddLocalTxns(ctx, slots)
					require.NoError(t, err)
					require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
				} else {
					pool.AddRemoteTxns(ctx, slots, nil, nil)
					require.NoError(t, pool.processRemoteTxns(ctx))
				}
			}
			pending, baseFee, queued := pool.CountContent()
			require.Equal(t, 17, pending)
			require.Zero(t, baseFee)
			require.Zero(t, queued)

			replay := newTestTxnSlot(82, 0, 1, 2, 21_000)
			replay.IDHash[0] = 99
			var slots TxnSlots
			slots.Append(replay, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, slots)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooDistant}, reasons)
			require.NoError(t, poolDB.View(ctx, func(tx kv.Tx) error {
				known, err := pool.IdHashKnown(tx, replay.IDHash[:])
				require.NoError(t, err)
				require.False(t, known)
				return nil
			}))

			pool.AddRemoteTxns(ctx, slots, nil, nil)
			require.NoError(t, pool.processRemoteTxns(ctx))
			require.NotContains(t, pool.byHash, string(replay.IDHash[:]))
			var nonces []uint64
			pool.all.ascend(replay.SenderID, func(mt *metaTxn) bool {
				nonces = append(nonces, mt.TxnSlot.Nonce)
				return true
			})
			require.Equal(t, tc.want, nonces)
			pending, baseFee, queued = pool.CountContent()
			require.Equal(t, len(tc.want), pending)
			require.Zero(t, baseFee)
			require.Zero(t, queued)
		})
	}
}

func TestRemoteCopyStaysEvictedAfterSenderPenalty(t *testing.T) {
	_, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	pool.cfg.AccountSlots = 2
	highest := seedRemoteNonceChain(t, pool, sender, 3)[2]

	// A later penalty can evict the original without changing the result for an earlier copy.
	resubmitted := *highest
	reasons := submitRemoteTxns(t, pool, sender, &resubmitted, newTestSenderTxnSlot(t, sender, 3))
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.DuplicateHash, txpoolcfg.Spammer}, reasons)
	require.NotContains(t, pool.byHash, string(highest.IDHash[:]), "the earlier copy must stay evicted")
}

func TestRemoteCopiesBetweenSenderPenalties(t *testing.T) {
	ctx, pool, _, _ := newTestPool(t)
	senderA, senderB := common.Address{1}, common.Address{2}
	block := newBlockChangeForAccounts(common.Hash{1}, 0, senderA, senderB)
	require.NoError(t, pool.OnNewBlock(ctx, block, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	pool.cfg.AccountSlots = 1

	slot := func(sender common.Address, nonce uint64) *TxnSlot {
		feeCap := uint64(sender[0]) + 1 // Unsigned transactions need distinct bodies to have distinct hashes.
		return encodeRemoteTxn(t, newTestTxnSlot(nonce, 0, 1, feeCap, 100_000))
	}
	for _, sender := range []common.Address{senderA, senderB} {
		reasons := submitRemoteTxns(t, pool, sender, slot(sender, 0), slot(sender, 1))
		require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
	}

	// Each copy sees only the penalties that came before it.
	copyA, copyB := slot(senderA, 1), slot(senderB, 1)
	var inputs TxnSlots
	inputs.Append(slot(senderA, 2), senderA[:], false)
	inputs.Append(copyA, senderA[:], false)
	inputs.Append(copyB, senderB[:], false)
	inputs.Append(slot(senderB, 2), senderB[:], false)
	pool.AddRemoteTxns(ctx, inputs, nil, nil)
	reasons, err := pool.processRemoteBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Spammer, txpoolcfg.Success, txpoolcfg.DuplicateHash, txpoolcfg.Spammer}, reasons)
	require.Contains(t, pool.byHash, string(copyA.IDHash[:]))
	require.NotContains(t, pool.byHash, string(copyB.IDHash[:]))
}

func TestPlannedEvictionKeepsReplacementIndexed(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	original := seedRemoteNonceChain(t, pool, sender, 2)[1]
	replacement := encodeRemoteTxn(t, newTestTxnSlot(original.Nonce, 0, 2, 4, 100_000))
	var slots TxnSlots
	slots.Append(replacement, sender[:], false)
	slots.Append(newTestSenderTxnSlot(t, sender, 2), sender[:], false)
	batch := newAdmissionBatch(slots, nil)
	batch.txns[1].reason = txpoolcfg.Spammer

	err := pool.withLockedState(ctx, &slots, func(state kvcache.CacheView) error {
		// The eviction names the original entry. Insertion installs its replacement first.
		batch.txns[1].evictions = []*metaTxn{pool.byHash[string(original.IDHash[:])]}
		_, err := pool.addTxns(state, batch.txns, batch.cellsByHash, false)
		return err
	})
	require.NoError(t, err)
	installed := pool.byHash[string(replacement.IDHash[:])]
	require.NotNil(t, installed)
	require.Same(t, installed, pool.all.get(replacement.SenderID, replacement.Nonce))
}

func TestRemoteSetCodeKeepsSpammerAfterEviction(t *testing.T) {
	for _, stage := range []string{"initial precheck", "admission recheck"} {
		t.Run(stage, func(t *testing.T) {
			_, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
			pool.cfg.AccountSlots = 2
			highest := newTestSenderTxnSlot(t, sender, 2)
			reasons := submitRemoteTxns(t, pool, sender,
				newTestSenderTxnSlot(t, sender, 0), newTestSenderTxnSlot(t, sender, 1), highest)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Success}, reasons)

			setCode := remoteSetCodeTxn(t, 3, 1)
			if stage == "admission recheck" {
				// The gas limit rejects this input before the precheck reaches the sender limit.
				raiseGasLimitAtAdmission(pool, setCode.GetGas())
			}
			reasons = submitRemoteTxns(t, pool, sender, setCode)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Spammer}, reasons)
			require.NotContains(t, pool.byHash, string(highest.IDHash[:]), "the penalty must evict the highest pooled nonce")
			require.Len(t, pool.byHash, 2, "the penalty frees one slot")
			require.NotContains(t, pool.byHash, string(setCode.IDHash[:]))
		})
	}
}

func TestDeferredSetCodeRechecksSenderPenaltyInBatchOrder(t *testing.T) {
	for _, tc := range []struct {
		name  string
		nonce uint64
		want  txpoolcfg.DiscardReason
	}{
		{"nonce still spent", 0, txpoolcfg.NonceTooLow},
		{"nonce available after unwind", 2, txpoolcfg.Success},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
			pool.cfg.AccountSlots = 2
			head := newBlockChangeForAccounts(common.Hash{2}, 3, sender)
			head.ChangeBatch[0].BlockHeight = 1
			require.NoError(t, pool.OnNewBlock(ctx, head, TxnSlots{}, TxnSlots{}, TxnSlots{}))
			lower, higher := newTestSenderTxnSlot(t, sender, 3), newTestSenderTxnSlot(t, sender, 4)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success},
				submitRemoteTxns(t, pool, sender, lower, higher))

			// The precheck defers the spent SetCode nonce. Before admission, an unwind
			// lowers the account nonce and restores a third transaction for this sender.
			onAdmissionView(pool, func() {
				unwind := newBlockChangeForAccounts(common.Hash{1}, 1, sender)
				unwind.ChangeBatch[0].Direction = remoteproto.Direction_UNWIND
				var restored TxnSlots
				restored.Append(newTestSenderTxnSlot(t, sender, 1), sender[:], false)
				require.NoError(t, pool.OnNewBlock(ctx, unwind, restored, TxnSlots{}, TxnSlots{}))
			})

			ordinary := newTestSenderTxnSlot(t, sender, 5)
			reasons := submitRemoteTxns(t, pool, sender, ordinary, remoteSetCodeTxn(t, tc.nonce, 1))
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Spammer, tc.want}, reasons)
			require.NotContains(t, pool.byHash, string(ordinary.IDHash[:]))
			require.NotContains(t, pool.byHash, string(higher.IDHash[:]))
			require.Contains(t, pool.byHash, string(lower.IDHash[:]), "a preparation retry must not charge the penalty twice")
		})
	}
}

func TestRemoteSenderPenaltyWaitsForFinalAdmission(t *testing.T) {
	for _, interruption := range []string{"state read error", "state recovery"} {
		t.Run(interruption, func(t *testing.T) {
			ctx, pool, _, coreDB, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
			pool.cfg.AccountSlots = 2
			highest := seedRemoteNonceChain(t, pool, sender, 3)[2]

			// The first input's penalty would free a slot for SetCode. The state
			// view can change while signer recovery runs outside the lock.
			ordinary := newTestSenderTxnSlot(t, sender, 3)
			setCode := remoteSetCodeTxn(t, 4, 1)
			raiseGasLimitAtAdmission(pool, setCode.GetGas())
			readErr := errors.New("state read interrupted")
			setCode.Txn = &authorizationReadProbe{Transaction: setCode.Txn, pool: pool, onUnlocked: func() {
				if interruption == "state recovery" {
					pool.MarkStateStale()
				} else {
					pool._chainDB = &failSecondTemporalReadDB{TemporalRoDB: coreDB, reads: 1, err: readErr}
				}
			}}
			var slots TxnSlots
			slots.Append(ordinary, sender[:], false)
			slots.Append(setCode, sender[:], false)
			pool.AddRemoteTxns(ctx, slots, nil, nil)

			reasons, err := pool.processRemoteBatch(ctx)
			require.Empty(t, reasons)
			require.Len(t, pool.unprocessedRemoteTxns.Txns, 2)
			assert.Contains(t, pool.byHash, string(highest.IDHash[:]), "queued inputs must not have evicted a transaction")
			if interruption == "state recovery" {
				require.NoError(t, err)
				require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
			} else {
				require.ErrorIs(t, err, readErr)
			}
			reasons, err = pool.processRemoteBatch(ctx)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Spammer, txpoolcfg.Success}, reasons)
			require.NotContains(t, pool.byHash, string(highest.IDHash[:]))
			require.NotContains(t, pool.byHash, string(ordinary.IDHash[:]))
			require.Contains(t, pool.byHash, string(setCode.IDHash[:]))
			require.Len(t, pool.byHash, 3, "one penalty leaves two original transactions and the new SetCode")
		})
	}
}

func TestDeferredSetCodeInputsSharePreparationRetry(t *testing.T) {
	_, pool, _, coreDB, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	first, second := remoteSetCodeTxn(t, 0, 1), remoteSetCodeTxn(t, 1, 1)
	gas := first.GetGas()
	pool.blockGasLimit.Store(gas - 1)

	// Both inputs become eligible in the same view. Allow one more read for
	// admission to validate them after authorization recovery.
	retries := &failSecondTemporalReadDB{TemporalRoDB: coreDB, err: errors.New("opened a second state view for preparation retries")}
	onAdmissionView(pool, func() {
		pool.blockGasLimit.Store(gas)
		pool._chainDB = retries
	})
	reasons := submitRemoteTxns(t, pool, sender, first, second)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
	require.Equal(t, 1, retries.reads, "both inputs should share one preparation retry")
}

func TestCancellationStopsPreparationBetweenInputs(t *testing.T) {
	for _, phase := range []string{"initial preparation", "preparation retry"} {
		t.Run(phase, func(t *testing.T) {
			ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			first, next := remoteSetCodeTxn(t, 0, 1), remoteSetCodeTxn(t, 1, 1)
			if phase == "preparation retry" {
				raiseGasLimitAtAdmission(pool, first.GetGas())
			}
			first.Txn = &authorizationReadProbe{Transaction: first.Txn, pool: pool, onUnlocked: cancel}

			var txns TxnSlots
			txns.Append(first, sender[:], true)
			txns.Append(next, sender[:], true)
			_, err := pool.AddLocalTxns(ctx, txns)
			require.ErrorIs(t, err, context.Canceled)
			require.NotNil(t, first.AuthAndNonces, "cancellation must happen during the first recovery")
			require.Nil(t, next.AuthAndNonces, "the next recovery must not start after cancellation")
		})
	}
}

func TestDeferredSetCodeSharesRetryAcrossSenderPenalties(t *testing.T) {
	checkSharedPreparationRetry(t, chain.AllProtocolChanges, func(id byte) *TxnSlot {
		return encodeRemoteTxn(t, newTestSetCodeTxnSlot(3, 0, 1, uint64(id), 100_000))
	})
}

func TestDeferredBlobsShareRetryAcrossSenderPenalties(t *testing.T) {
	checkSharedPreparationRetry(t, testforks.Forks["Prague"], func(id byte) *TxnSlot {
		// The penalty frees nonce 1, so the blob has a contiguous nonce chain.
		blob := makeBlobSlot(id, false)
		blob.Nonce = 1
		blob.Txn.(*types.BlobTx).Nonce = blob.Nonce
		return &blob
	})
}

func checkSharedPreparationRetry(t *testing.T, config *chain.Config, deferred func(id byte) *TxnSlot) {
	t.Helper()
	ctx, pool, _, _ := newTestPool(t, config)
	senders := []common.Address{{1}, {2}, {3}, {4}}
	block := newBlockChangeForAccounts(common.Hash{1}, 0, senders...)
	block.BlockGasLimit = 30_000_000
	require.NoError(t, pool.OnNewBlock(ctx, block, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	pool.cfg.AccountSlots = 1

	var pooled, inputs TxnSlots
	var want []txpoolcfg.DiscardReason
	for i, sender := range senders {
		id := byte(i + 2)
		feeCap := uint64(id) // Give each sender's transactions distinct hashes.
		for nonce := range uint64(2) {
			pooled.Append(encodeRemoteTxn(t, newTestTxnSlot(nonce, 0, 1, feeCap, 100_000)), sender[:], false)
		}
		inputs.Append(encodeRemoteTxn(t, newTestTxnSlot(2, 0, 1, feeCap, 100_000)), sender[:], false)
		inputs.Append(deferred(id), sender[:], false)
		want = append(want, txpoolcfg.Spammer, txpoolcfg.Success)
	}
	pool.AddRemoteTxns(ctx, pooled, nil, nil)
	require.NoError(t, pool.processRemoteTxns(ctx))
	require.Len(t, pool.byHash, 2*len(senders))

	cache := &stateViewProbe{Cache: pool._stateCache}
	pool._stateCache = cache
	pool.AddRemoteTxns(ctx, inputs, gointerfaces.ConvertHashToH512([64]byte{1}), nil)
	reasons, err := pool.processRemoteBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, want, reasons)
	require.LessOrEqual(t, cache.views, 3, "one precheck, one pass to plan the penalties, and one to admit the batch")
}

func TestPreparationRetryRechecksEarlierGasLimitRejection(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	setCode := remoteSetCodeTxn(t, 1, 1)
	gas := setCode.GetGas()
	ordinary := encodeRemoteTxn(t, newTestTxnSlot(0, 0, 1, 2, gas+1))

	// The first admission pass rejects the ordinary input and schedules SetCode
	// recovery. Both inputs fit when admission reopens the state view.
	raiseGasLimitAtAdmission(pool, gas)
	setCode.Txn = &authorizationReadProbe{Transaction: setCode.Txn, pool: pool, onUnlocked: func() {
		pool.blockGasLimit.Store(gas + 1)
	}}
	var txns TxnSlots
	txns.Append(ordinary, sender[:], true)
	txns.Append(setCode, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
}

func nonceRetryBlob(t testing.TB, fork string, nonce uint64) (*TxPool, *TxnSlot) {
	t.Helper()
	pool := seedBlobKZGTestPool(t, t.Context())
	require.NoError(t, pool.start(t.Context()))
	pool.cfg.MaxNonceGap = 64
	pool.cfg.AccountSlots = 128
	pool.chainConfig = testforks.Forks[fork].Copy()
	pool.pragueTime, pool.osakaTime = pool.chainConfig.PragueTime, pool.chainConfig.OsakaTime
	slot := makeBlobTxn()
	if fork == "Osaka" {
		slot = TxnSlot{}
		wire := makeWrappedBlobTxnRlpWithCellProofs(t, &pool.chainID, 2)
		parse := NewTxnParseContext(pool.chainID)
		parse.WithSender(false)
		_, err := parse.ParseTransaction(wire, 0, &slot, nil, false, true, nil)
		require.NoError(t, err)
	}
	slot.Nonce = nonce
	blob := slot.Txn.(*types.BlobTx)
	blob.Nonce, blob.ChainID = nonce, pool.chainID
	blob.TipCap, blob.FeeCap = *uint256.NewInt(300_000), *uint256.NewInt(300_000)
	slot.IDHash = blob.Hash()
	return pool, &slot
}

func nonceRetrySender(t testing.TB, pool *TxPool, nonce uint64) {
	t.Helper()
	change := newBlockChangeForAccounts(common.Hash{}, nonce, common.Address{1})
	change.PendingBlockBaseFee, change.PendingBlobFeePerGas = 200_000, 100_000
	change.BlockGasLimit = 30_000_000
	change.ChangeBatch[0].BlockHeight = pool.lastSeenBlock.Load() + 1
	require.NoError(t, pool.OnNewBlock(t.Context(), change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
}

func prepareTxnReasons(t *testing.T, pool *TxPool, txns TxnSlots, sources []remoteSource) []txpoolcfg.DiscardReason {
	t.Helper()
	batch, err := pool.prepareTxns(t.Context(), txns, sources)
	require.NoError(t, err)
	return batch.reasons()
}

func TestBlobNonceRetryPrecheck(t *testing.T) {
	for _, fork := range []string{"Cancun", "Osaka"} {
		t.Run(fork, func(t *testing.T) {
			pool, slot := nonceRetryBlob(t, fork, 1000)
			var txns TxnSlots
			sender := common.Address{1}
			txns.Append(slot, sender[:], false)
			reasons, err := pool.AddLocalTxns(t.Context(), txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooDistant}, reasons)
			for nonce := uint64(1); nonce <= 3; nonce++ {
				nonceRetrySender(t, pool, nonce)
				reasons = prepareTxnReasons(t, pool, txns, nil)
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooDistant}, reasons)
			}
		})
	}
}

func TestBlobNonceRetryAfterSenderPenalty(t *testing.T) {
	pool, blob := nonceRetryBlob(t, "Prague", 5)
	pool.cfg.MaxNonceGap = 1
	pool.cfg.AccountSlots = 2
	sender := common.Address{1}

	var txns TxnSlots
	txns.Append(blob, sender[:], true)
	reasons, err := pool.AddLocalTxns(t.Context(), txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooDistant}, reasons)

	reasons = submitRemoteTxns(t, pool, sender,
		newTestSenderTxnSlot(t, sender, 0), newTestSenderTxnSlot(t, sender, 1), newTestSenderTxnSlot(t, sender, 2))
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Success}, reasons)

	// Counting the evicted nonce as a possible predecessor would let the retry
	// reach insertion, where the higher blob fee would reject it with FeeTooLow.
	pool.setBlobFee(blob.GetBlobFeeCap().Uint64() + 1)
	txns.Append(remoteSetCodeTxn(t, 3, 1), sender[:], false)
	reasons, err = pool.AddLocalTxns(t.Context(), txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooDistant, txpoolcfg.Spammer}, reasons)
}

func TestBlobNonceRetryWaitsForPenaltiesAcrossPreparation(t *testing.T) {
	pool, blob := nonceRetryBlob(t, "Prague", 6)
	pool.cfg.MaxNonceGap, pool.cfg.AccountSlots = 1, 2
	sender, other := common.Address{1}, common.Address{2}
	var inputs TxnSlots
	inputs.Append(blob, sender[:], true)
	reasons, err := pool.AddLocalTxns(t.Context(), inputs)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooDistant}, reasons)
	highest := newTestSenderTxnSlot(t, sender, 2)
	submitRemoteTxns(t, pool, sender, newTestSenderTxnSlot(t, sender, 0),
		newTestSenderTxnSlot(t, sender, 1), highest)
	require.Len(t, pool.byHash, 3)

	// The local SetCode input forces a preparation retry. The remote SetCode
	// input's penalty removes a predecessor, so the blob must fail the nonce-gap
	// check before its sidecar is read.
	blob.BlobBundles = nil
	setCode := remoteSetCodeTxn(t, 0, 1)
	pool.blockGasLimit.Store(setCode.GetGas() - 1)
	onAdmissionView(pool, func() { pool.blockGasLimit.Store(30_000_000) })
	inputs.Append(setCode, other[:], true)
	inputs.Append(remoteSetCodeTxn(t, 3, 1), sender[:], false)
	reasons, err = pool.AddLocalTxns(t.Context(), inputs)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooDistant, txpoolcfg.Success, txpoolcfg.Spammer}, reasons)
	require.NotContains(t, pool.byHash, string(highest.IDHash[:]), "the sender penalty must evict nonce 2")
}

type publishOnAccountRead struct {
	kvcache.CacheView
	address common.Address
	publish func()
}

func (v publishOnAccountRead) Get(key []byte) ([]byte, error) {
	if bytes.Equal(key, v.address[:]) {
		v.publish()
	}
	return v.CacheView.Get(key)
}

func TestPartialAdmissionRetriesWhenBlobNoLongerNeedsPreparation(t *testing.T) {
	ctx := t.Context()
	pool, blob := nonceRetryBlob(t, "Prague", 100)
	sender, other := common.Address{1}, common.Address{2}
	// The pool's coherent cache can update an open view when both announcements
	// use the same state version.
	cache := pool._stateCache
	cache.OnNewBlock(newBlockChangeForAccounts(common.Hash{1}, blob.Nonce, sender, other))
	pool.discardReasonsLRU.Add(string(blob.IDHash[:]), txpoolcfg.NonceTooDistant)

	var slots TxnSlots
	slots.Append(blob, sender[:], false)
	slots.Append(remoteSetCodeTxn(t, 0, 1), other[:], false)
	slots.Append(newTestSenderTxnSlot(t, sender, 0), sender[:], false)
	batch := newAdmissionBatch(slots, nil)
	err := pool.withLockedState(ctx, &slots, func(view kvcache.CacheView) error {
		// Admission has already found the blob eligible when it reads the next
		// sender. The updated nonce makes the blob ineligible in the final gap check.
		publish := func() { cache.OnNewBlock(newBlockChangeForAccounts(common.Hash{2}, 1, sender, other)) }
		return pool.validateTxns(&batch, publishOnAccountRead{view, other, publish})
	})
	want := []txpoolcfg.DiscardReason{txpoolcfg.NonceTooDistant, txpoolcfg.NonceTooLow, txpoolcfg.NonceTooLow}
	require.Equal(t, want, batch.reasons())
	require.ErrorIs(t, err, errPreparationRequired, "a partial pass must retry even when the final nonce check leaves nothing to prepare")

	require.NoError(t, pool.prepareCandidates(ctx, batch.txns, batch.cellsByHash))
	require.NoError(t, pool.withLockedState(ctx, &slots, func(view kvcache.CacheView) error {
		return pool.validateTxns(&batch, view)
	}))
	require.Equal(t, want, batch.reasons())
}

func TestBlobNonceRetryEligibilityChanges(t *testing.T) {
	for _, mode := range []string{"sender nonce", "pooled predecessors", "batch predecessors", "reorg", "evicted discard", "disabled gap limit", "gap boundary"} {
		t.Run(mode, func(t *testing.T) {
			pool, slot := nonceRetryBlob(t, "Cancun", 65)
			var txns TxnSlots
			sender := common.Address{1}
			txns.Append(slot, sender[:], false)
			reasons, err := pool.AddLocalTxns(t.Context(), txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooDistant}, reasons)
			var prefix TxnSlots
			for nonce := range uint64(65) {
				ordinary := newTestTxnSlot(nonce, 0, 300_000, 300_000, 100_000)
				ordinary.IDHash[0], ordinary.IDHash[31] = byte(nonce+1), 0xab
				prefix.Append(ordinary, sender[:], true)
			}
			switch mode {
			case "sender nonce":
				nonceRetrySender(t, pool, 65)
			case "pooled predecessors":
				reasons, err = pool.AddLocalTxns(t.Context(), prefix)
				require.NoError(t, err)
				for _, reason := range reasons {
					require.Equal(t, txpoolcfg.Success, reason)
				}
			case "batch predecessors":
				prefix.Append(slot, sender[:], false)
				txns = prefix
			case "reorg":
				nonceRetrySender(t, pool, 66)
				reasons = prepareTxnReasons(t, pool, txns, nil)
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooLow}, reasons)
				nonceRetrySender(t, pool, 65)
			case "evicted discard":
				pool.discardReasonsLRU.Purge()
			case "disabled gap limit":
				pool.cfg.MaxNonceGap = 0
			case "gap boundary":
				nonceRetrySender(t, pool, 1)
			}
			reasons = prepareTxnReasons(t, pool, txns, nil)
			for _, reason := range reasons {
				require.Equal(t, txpoolcfg.NotSet, reason)
			}
			if mode == "evicted discard" || mode == "disabled gap limit" || mode == "gap boundary" {
				return
			}
			reasons, err = pool.AddLocalTxns(t.Context(), txns)
			require.NoError(t, err)
			for _, reason := range reasons {
				require.Equal(t, txpoolcfg.Success, reason)
			}
			require.Contains(t, pool.byHash, string(slot.IDHash[:]))
		})
	}
}

func TestBlobNonceRetryFrameBypass(t *testing.T) {
	for _, parked := range []bool{false, true} {
		t.Run(fmt.Sprintf("parked=%t", parked), func(t *testing.T) {
			pool, slot := nonceRetryBlob(t, "Cancun", 1000)
			var txns TxnSlots
			sender := common.Address{1}
			txns.Append(slot, sender[:], false)
			reasons, err := pool.AddLocalTxns(t.Context(), txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooDistant}, reasons)
			frame := framePoolSlot(t, sender, 300_000, 300_000)
			if parked {
				pool.chainConfig.BogotaTime = common.NewUint64(0)
				pool.bogotaTime = pool.chainConfig.BogotaTime
				pool.ethBackend = &frameValidationBackend{payer: sender, balance: common.Ether, valid: true}
				var frames TxnSlots
				frames.Append(frame, sender[:], true)
				reasons, err = pool.AddLocalTxns(t.Context(), frames)
				require.NoError(t, err)
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
				pool.lock.Lock()
				pooled := pool.byHash[string(frame.IDHash[:])]
				pool.removeFromSubPool(pooled, "test revalidation")
				got := pool.parkedFrame(frame.SenderID)
				pool.lock.Unlock()
				require.Same(t, pooled, got)
			} else {
				txns.Append(frame, sender[:], true)
			}
			reasons = prepareTxnReasons(t, pool, txns, nil)
			require.Equal(t, txpoolcfg.NotSet, reasons[0])
		})
	}
}

func TestBlobNonceRetryStillChecksHonestSidecar(t *testing.T) {
	pool, slot := nonceRetryBlob(t, "Cancun", 1000)
	var txns TxnSlots
	sender := common.Address{1}
	txns.Append(slot, sender[:], false)
	reasons, err := pool.AddLocalTxns(t.Context(), txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooDistant}, reasons)
	slot.BlobBundles[0].Blob[31] ^= 1
	reasons = prepareTxnReasons(t, pool, txns, nil)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooDistant}, reasons)
	nonceRetrySender(t, pool, 1000)
	reasons = prepareTxnReasons(t, pool, txns, nil)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.UnmatchedBlobTxExt}, reasons)
	slot.BlobBundles[0].Blob[31] ^= 1
	reasons, err = pool.AddLocalTxns(t.Context(), txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
}

func TestBlobNonceRetryNonceBounds(t *testing.T) {
	for _, tc := range []struct {
		nonce uint64
		want  txpoolcfg.DiscardReason
	}{
		{math.MaxUint64 - 1000, txpoolcfg.NonceTooDistant},
		{math.MaxUint64 - 64, txpoolcfg.NotSet},
		{math.MaxUint64, txpoolcfg.NotSet},
	} {
		t.Run(fmt.Sprint(tc.nonce), func(t *testing.T) {
			pool, slot := nonceRetryBlob(t, "Cancun", math.MaxUint64)
			var txns TxnSlots
			sender := common.Address{1}
			txns.Append(slot, sender[:], false)
			reasons, err := pool.AddLocalTxns(t.Context(), txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooDistant}, reasons)
			nonceRetrySender(t, pool, tc.nonce)
			reasons = prepareTxnReasons(t, pool, txns, nil)
			require.Equal(t, []txpoolcfg.DiscardReason{tc.want}, reasons)
		})
	}
}

// TestPeekBestOfNoneWaitsForTheBlock: a peek at no transactions returns once
// the pool has seen the block, and leaves the pool as it was.
func TestPeekBestOfNoneWaitsForTheBlock(t *testing.T) {
	pool := newAmsterdamPoolWithPendingSelfTransfer(t, t.Context(), 21_000)
	short, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err := pool.PeekBest(short, 0, &TxnsRlp{}, 1)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	done := make(chan error, 1)
	go func() {
		_, err := pool.PeekBest(t.Context(), 0, &TxnsRlp{}, 1)
		done <- err
	}()
	require.NoError(t, pool.OnNewBlock(t.Context(), &remoteproto.StateChangeBatch{
		PendingBlockBaseFee: 200_000,
		BlockGasLimit:       40_000_000,
		ChangeBatch:         []*remoteproto.StateChange{{BlockHeight: 1, BlockHash: gointerfaces.ConvertHashToH256(common.Hash{1})}},
	}, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the peek did not return once the pool saw the block")
	}
	require.Equal(t, 1, pool.pending.Len())
}

// TestProvideTxnsWaitsForTheParentHash: a provider asked for the parent's
// hash waits until the pool's view is that block, not only its height: after
// a replacement at the parent's height, and after a retreat below the view.
func TestProvideTxnsWaitsForTheParentHash(t *testing.T) {
	pool := newAmsterdamPoolWithPendingSelfTransfer(t, t.Context(), 21_000)
	see := func(changes ...*remoteproto.StateChange) {
		t.Helper()
		require.NoError(t, pool.OnNewBlock(t.Context(), &remoteproto.StateChangeBatch{
			PendingBlockBaseFee: 200_000,
			BlockGasLimit:       40_000_000,
			ChangeBatch:         changes,
		}, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	}
	block := func(n uint64, hash common.Hash) *remoteproto.StateChange {
		return &remoteproto.StateChange{BlockHeight: n, BlockHash: gointerfaces.ConvertHashToH256(hash)}
	}
	unwind := func(n uint64, hash common.Hash) *remoteproto.StateChange {
		c := block(n, hash)
		c.Direction = remoteproto.Direction_UNWIND
		return c
	}
	provide := func(n uint64, hash common.Hash) <-chan error {
		done := make(chan error, 1)
		go func() {
			txns, err := pool.ProvideTxns(t.Context(), txnprovider.WithParentBlockNum(n), txnprovider.WithParentBlockHash(hash))
			if err == nil && len(txns) != 1 {
				err = fmt.Errorf("%d transactions provided", len(txns))
			}
			done <- err
		}()
		return done
	}
	provided := func(done <-chan error) {
		t.Helper()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("the provider did not return once the pool saw the parent")
		}
	}
	waits := func(done <-chan error) {
		t.Helper()
		require.Never(t, func() bool { return len(done) > 0 }, 300*time.Millisecond, 10*time.Millisecond, "provided on a view of another block")
	}
	a, b, c := common.Hash{0xa}, common.Hash{0xb}, common.Hash{0xc}

	see(block(1, a))
	provided(provide(1, a))

	done := provide(1, b)
	waits(done)
	see(unwind(0, common.Hash{}), block(1, b))
	provided(done)

	see(block(2, c))
	done = provide(1, b)
	waits(done)
	see(unwind(1, b))
	provided(done)
}

// TestProvideTxnsRechecksTheParentUnderTheLock: a view that moves off the
// parent while a provider past the wait takes the pool lock sends it back to
// waiting.
func TestProvideTxnsRechecksTheParentUnderTheLock(t *testing.T) {
	pool := newAmsterdamPoolWithPendingSelfTransfer(t, t.Context(), 21_000)
	see := func(changes ...*remoteproto.StateChange) {
		t.Helper()
		require.NoError(t, pool.OnNewBlock(t.Context(), &remoteproto.StateChangeBatch{
			PendingBlockBaseFee: 200_000,
			BlockGasLimit:       40_000_000,
			ChangeBatch:         changes,
		}, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	}
	block := func(n uint64, hash common.Hash) *remoteproto.StateChange {
		return &remoteproto.StateChange{BlockHeight: n, BlockHash: gointerfaces.ConvertHashToH256(hash)}
	}
	a, b := common.Hash{0xa}, common.Hash{0xb}
	see(block(1, a))

	pool.lock.Lock()
	done := make(chan error, 1)
	go func() {
		_, err := pool.ProvideTxns(t.Context(), txnprovider.WithParentBlockNum(1), txnprovider.WithParentBlockHash(a))
		done <- err
	}()
	// The provider passes the wait on a and blocks on the lock; the view then
	// moves to b, as a block update under the lock would.
	time.Sleep(100 * time.Millisecond)
	pool.lastSeenHash.Store(&b)
	pool.lock.Unlock()
	require.Never(t, func() bool { return len(done) > 0 }, 300*time.Millisecond, 10*time.Millisecond, "provided on a view of another block")

	unwind := block(0, common.Hash{})
	unwind.Direction = remoteproto.Direction_UNWIND
	see(unwind, block(1, a))
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the provider did not return once the pool saw the parent")
	}
}

// TestProvideTxnsOnTheHeadAfterStart: the pool's first notification, the
// executed head's snapshot at startup, gives the pool that head's hash for its
// view.
func TestProvideTxnsOnTheHeadAfterStart(t *testing.T) {
	ctx, pool, _, _ := newTestPool(t)
	head := common.Hash{0xd}
	require.NoError(t, pool.OnNewBlock(ctx, &remoteproto.StateChangeBatch{
		StateChangesIncomplete: true,
		PendingBlockBaseFee:    1,
		BlockGasLimit:          1_000_000,
		ChangeBatch:            []*remoteproto.StateChange{{BlockHeight: 3, BlockHash: gointerfaces.ConvertHashToH256(head)}},
	}, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	short, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	_, err := pool.ProvideTxns(short, txnprovider.WithParentBlockNum(3), txnprovider.WithParentBlockHash(head))
	require.NoError(t, err)
}

// A transaction larger than the pool's size limit is refused when added and
// dropped when reloaded or unwound; one at the limit is kept, as both are
// without one.
func TestSetMaxTxnSize(t *testing.T) {
	slot := func(nonce uint64, data int) *TxnSlot {
		s := newTestTxnSlot(nonce, 0, 1, 2, 100_000)
		s.Txn.(*types.DynamicFeeTransaction).Data = make([]byte, data)
		var encoded bytes.Buffer
		require.NoError(t, s.Txn.MarshalBinary(&encoded))
		s.Rlp, s.Size, s.IDHash = encoded.Bytes(), uint32(encoded.Len()), s.Txn.Hash()
		return s
	}
	small, large := slot(0, 0), slot(1, 2)
	require.Greater(t, large.Size, small.Size)
	limit := uint64(small.Size)

	for _, limited := range []bool{false, true} {
		ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
		if limited {
			pool.SetMaxTxnSize(limit)
		}
		var txns TxnSlots
		txns.Append(small, sender[:], true)
		txns.Append(large, sender[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txns)
		require.NoError(t, err)
		want := txpoolcfg.Success
		if limited {
			want = txpoolcfg.RLPTooLong
		}
		require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, want}, reasons, "limited %v", limited)
	}

	for _, limited := range []bool{false, true} {
		ctx, pool, poolDB, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
		require.NoError(t, poolDB.Update(ctx, func(tx kv.RwTx) error {
			for _, s := range []*TxnSlot{small, large} {
				if err := tx.Put(kv.PoolTransaction, s.IDHash[:], append(sender[:], s.Rlp...)); err != nil {
					return err
				}
			}
			return nil
		}))
		if limited {
			pool.SetMaxTxnSize(limit)
		}
		require.NoError(t, pool.fromDB(ctx))
		require.Contains(t, pool.byHash, string(small.IDHash[:]), "limited %v", limited)
		if limited {
			require.NotContains(t, pool.byHash, string(large.IDHash[:]))
		} else {
			require.Contains(t, pool.byHash, string(large.IDHash[:]))
		}
	}

	// An unwind restores them under the same limit.
	for _, limited := range []bool{false, true} {
		ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
		if limited {
			pool.SetMaxTxnSize(limit)
		}
		var txns TxnSlots
		txns.Append(small, sender[:], true)
		txns.Append(large, sender[:], true)
		require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, sender), txns, TxnSlots{}, TxnSlots{}))
		require.Contains(t, pool.byHash, string(small.IDHash[:]), "limited %v", limited)
		if limited {
			require.NotContains(t, pool.byHash, string(large.IDHash[:]))
		} else {
			require.Contains(t, pool.byHash, string(large.IDHash[:]))
		}
	}
}
