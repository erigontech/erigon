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
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcache"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

type frameValidationBackend struct {
	remoteproto.ETHBACKENDClient
	payer          common.Address
	balance        uint64
	paymaster      bool
	valid          bool
	rejection      remoteproto.FrameValidationReply_RejectionReason
	err            error
	calls          []common.Hash
	deadlines      []time.Time
	onValidate     func()
	dependencies   []*typesproto.H160
	proxies        []*typesproto.H160
	creationNonces []*remoteproto.FrameCreationNonce
	signers        []*remoteproto.FrameSignerDependency
}

func (b *frameValidationBackend) FrameValidation(ctx context.Context, req *remoteproto.FrameValidationRequest, opts ...grpc.CallOption) (*remoteproto.FrameValidationReply, error) {
	if b.onValidate != nil {
		b.onValidate()
	}
	tx, err := types.DecodeTransaction(req.Transaction)
	if err != nil {
		return nil, err
	}
	b.calls = append(b.calls, tx.Hash())
	deadline, _ := ctx.Deadline()
	b.deadlines = append(b.deadlines, deadline)
	if b.err != nil {
		return nil, b.err
	}
	var expiry uint64
	dependencies := append([]*typesproto.H160(nil), b.dependencies...)
	if frame, ok := tx.(*types.FrameTransaction); ok {
		if first := frame.ExpiryFrame(); first != nil {
			expiry = binary.BigEndian.Uint64(first.Data)
			dependencies = append(dependencies, gointerfaces.ConvertAddressToH160(types.FrameExpiryVerifier))
		}
	}
	return &remoteproto.FrameValidationReply{
		Valid:             b.valid,
		RejectionReason:   b.rejection,
		Payer:             gointerfaces.ConvertAddressToH160(b.payer),
		PayerBalance:      gointerfaces.ConvertUint256IntToH256(uint256.NewInt(b.balance)),
		Paymaster:         b.paymaster,
		Deadline:          expiry,
		Dependencies:      dependencies,
		CreationNonces:    b.creationNonces,
		ProxyDependencies: b.proxies,
		Signers:           b.signers,
	}, nil
}

func framePoolSlot(t *testing.T, sender common.Address, tip, feePerGas uint64) *TxnSlot {
	t.Helper()
	return framePoolSlotWithNonce(t, sender, 0, tip, feePerGas)
}

func framePoolSlotWithNonce(t *testing.T, sender common.Address, nonce, tip, feePerGas uint64) *TxnSlot {
	t.Helper()
	return framePoolSlotFromTransaction(t, framePoolTransaction(sender, nonce, tip, feePerGas))
}

func framePoolTransaction(sender common.Address, nonce, tip, feePerGas uint64) *types.FrameTransaction {
	tx := &types.FrameTransaction{
		ChainID:       *uint256.NewInt(1),
		Nonce:         nonce,
		SenderAddress: sender,
		Frames:        []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 100}}},
		Fees:          types.FrameFees{TipCap: *uint256.NewInt(tip)},
	}
	tx.Fees.MaxFee.Mul(uint256.NewInt(tx.GetGasLimit()), uint256.NewInt(feePerGas))
	return tx
}

func framePoolSlotFromTransaction(t *testing.T, tx *types.FrameTransaction) *TxnSlot {
	t.Helper()
	return encodeRemoteTxn(t, &TxnSlot{Txn: tx, Nonce: tx.Nonce})
}

func requireLocalFrameResult(t *testing.T, ctx context.Context, pool *TxPool, frame *TxnSlot, want txpoolcfg.DiscardReason) {
	t.Helper()
	requireLocalTxnResult(t, ctx, pool, frame.Txn.(*types.FrameTransaction).SenderAddress, frame, want)
}

func requireLocalTxnResult(t *testing.T, ctx context.Context, pool *TxPool, sender common.Address, txn *TxnSlot, want txpoolcfg.DiscardReason) {
	t.Helper()
	var txns TxnSlots
	txns.Append(txn, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{want}, reasons)
}

func framePoolSlotOverValidationLimit(t *testing.T, sender common.Address) *TxnSlot {
	t.Helper()
	tx := framePoolTransaction(sender, 0, 1, 2)
	tx.Frames[0].Limits.Execution = 150_000
	tx.Fees.MaxFee.SetUint64(2 * tx.GetGasLimit())
	require.NoError(t, tx.Validate())
	return framePoolSlotFromTransaction(t, tx)
}

func framePoolSlotWithInvalidProof(t *testing.T, sender common.Address) *TxnSlot {
	t.Helper()
	tx := framePoolTransaction(sender, 0, 1, 2)
	require.NoError(t, tx.Validate())
	claim := types.FrameClaim{Verifier: types.FrameSecp256k1Verifier, Key: common.Hash{1}}
	proof := claim.ProofFrame(make([]byte, crypto.SignatureLength), 3_100)
	tx.Frames = append([]types.Frame{proof}, tx.Frames...)
	return framePoolSlotFromTransaction(t, tx)
}

func TestFramePoolBogotaActivation(t *testing.T) {
	for _, tc := range []struct {
		name     string
		forkTime *uint64
		want     txpoolcfg.DiscardReason
	}{
		{"disabled", nil, txpoolcfg.TypeNotActivated},
		{"genesis", common.NewUint64(0), txpoolcfg.Success},
		{"scheduled", common.NewUint64(math.MaxUint64), txpoolcfg.TypeNotActivated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chainConfig := chain.AllProtocolChanges.Copy()
			chainConfig.BogotaTime = tc.forkTime
			_, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash, chainConfig)
			slot := framePoolSlot(t, sender, 1, 2)
			require.Equal(t, tc.want, pool.validateFrame(slot, true))
		})
	}
	t.Run("activation boundary", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			chainConfig := chain.AllProtocolChanges.Copy()
			chainConfig.BogotaTime = common.NewUint64(uint64(time.Now().Unix()) + 1)
			_, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash, chainConfig)
			slot := framePoolSlot(t, sender, 1, 2)
			require.Equal(t, txpoolcfg.TypeNotActivated, pool.validateFrame(slot, true))
			time.Sleep(time.Second)
			require.Equal(t, txpoolcfg.Success, pool.validateFrame(slot, true))
		})
	})
}

func TestFramePoolPrecheckBeforeProofs(t *testing.T) {
	for _, tc := range []struct {
		name   string
		proofs int
		limits mdgas.MdGas
		want   string
	}{
		{"proofs", 15, mdgas.MdGas{Execution: 100}, "frame validation exceeds gas limit"},
		{"prefix execution", 1, mdgas.MdGas{Execution: 93_001}, "frame validation exceeds gas limit"},
		{"prefix state", 1, mdgas.MdGas{Execution: 100, State: 500_001}, "frame validation exceeds gas limit"},
		{"within budget", 1, mdgas.MdGas{Execution: 93_000, State: 500_000}, "verification frame 0 failed: invalid native proof"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame := framePoolTransaction(common.Address{1}, 0, 1, 2)
			frame.Frames[0].Limits = tc.limits
			proofs := make([]types.Frame, tc.proofs)
			for i := range proofs {
				proofs[i] = (types.FrameClaim{Verifier: types.FrameSecp256k1Verifier, Key: common.Hash{1}}).ProofFrame(nil, 7000)
			}
			frame.Frames = slices.Concat(proofs, frame.Frames)
			var encoded bytes.Buffer
			require.NoError(t, frame.MarshalBinary(&encoded))
			for _, withSender := range []bool{false, true} {
				t.Run(fmt.Sprintf("gossip/withSender=%t", withSender), func(t *testing.T) {
					fetch := NewFetch(t.Context(), nil, nil, nil, nil, frame.ChainID, log.New())
					fetch.pooledTxnsParseCtx.WithSender(withSender)
					var slot TxnSlot
					var sender common.Address
					_, err := fetch.pooledTxnsParseCtx.ParseTransaction(encoded.Bytes(), 0, &slot, sender[:], false, true, nil)
					require.ErrorContains(t, err, tc.want)
				})
			}
			t.Run("RPC", func(t *testing.T) {
				pool := &addMockTxPool{}
				server := NewGrpcServer(t.Context(), pool, mdbxtest.NewTestPoolDB(t), nil, frame.ChainID, log.New())
				reply, err := server.Add(t.Context(), &txpoolproto.AddRequest{RlpTxs: [][]byte{encoded.Bytes()}})
				require.NoError(t, err)
				require.Len(t, reply.Errors, 1)
				require.Contains(t, reply.Errors[0], tc.want)
				require.Equal(t, []txpoolproto.ImportResult{txpoolproto.ImportResult_INVALID}, reply.Imported)
				require.Zero(t, pool.addLocalSlotsLen)
			})
		})
	}
}

func TestFramePoolDirectAdmissionChecksProofs(t *testing.T) {
	for _, name := range []string{"constructed", "replaced parsed transaction"} {
		t.Run(name, func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			slot := framePoolSlotWithInvalidProof(t, sender)
			if name == "replaced parsed transaction" {
				valid := framePoolSlot(t, sender, 1, 2)
				parser := NewTxnParseContext(*valid.Txn.GetChainID())
				var parsed TxnSlot
				var parsedSender common.Address
				_, err := parser.ParseTransaction(valid.Rlp, 0, &parsed, parsedSender[:], false, true, nil)
				require.NoError(t, err)
				parsed.Txn = slot.Txn
				slot = &parsed
			}
			var txns TxnSlots
			txns.Append(slot, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.InvalidFrame}, reasons)
			require.Empty(t, pool.ethBackend.(*frameValidationBackend).calls)
		})
	}
}

func TestFramePoolPrecheckPanicReleasesLock(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	var txns TxnSlots
	txns.Append(framePoolSlot(t, sender, 1, 2), sender[:], false)
	batch := newAdmissionBatch(txns, nil)
	// Force a panic during the locked policy checks.
	pool.frameRejections = nil
	require.Panics(t, func() { _, _ = pool.prepareFrames(ctx, ctx, &batch, nil) })
	unlocked := pool.lock.TryLock()
	if unlocked {
		pool.lock.Unlock()
	}
	require.True(t, unlocked, "panic recovery must be able to acquire the pool lock")
}

func TestFramePoolStateChangeProofValidation(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	// An invalid proof exposes whether the parser repeats verification.
	slot := framePoolSlotWithInvalidProof(t, sender)
	fetch := NewFetch(ctx, nil, pool, nil, nil, *slot.Txn.GetChainID(), log.New())
	var parsed TxnSlot
	_, err := fetch.stateChangesParseCtx.ParseTransaction(slot.Rlp, 0, &parsed, nil, false, false, nil)
	require.ErrorContains(t, err, "invalid native proof")

	change := &remoteproto.StateChange{Direction: remoteproto.Direction_FORWARD, Txs: [][]byte{slot.Rlp}}
	batch := &remoteproto.StateChangeBatch{ChangeBatch: []*remoteproto.StateChange{change}}
	fetch.collectStateChangeTxns(batch)
	require.Len(t, fetch.pendingTxnChanges, 1)
	require.Equal(t, slot.IDHash, fetch.pendingTxnChanges[0].txn.IDHash)
	require.Equal(t, sender, common.Address(fetch.pendingTxnChanges[0].sender))

	fetch.pendingTxnChanges = nil
	change.Direction = remoteproto.Direction_UNWIND
	fetch.collectStateChangeTxns(batch)
	require.Empty(t, fetch.pendingTxnChanges)
}

func TestFramePoolBudgetDoesNotRestrictMinedTransactions(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	signer := crypto.PubkeyToAddress(key.PublicKey)
	claim := types.FrameClaim{Verifier: types.FrameSecp256k1Verifier, Key: common.BytesToHash(signer[:]), Message: common.Hash{1}}
	sig, err := crypto.Sign(claim.Message[:], key)
	require.NoError(t, err)
	witness := append([]byte{sig[crypto.RecoveryIDOffset]}, sig[:crypto.RecoveryIDOffset]...)
	frame := framePoolTransaction(sender, 0, 1, 2)
	proofs := make([]types.Frame, 15)
	for i := range proofs {
		proofs[i] = claim.ProofFrame(witness, 7000)
	}
	frame.Frames = slices.Concat(proofs, frame.Frames)
	require.NoError(t, frame.Validate())
	var encoded bytes.Buffer
	require.NoError(t, frame.MarshalBinary(&encoded))
	fetch := NewFetch(ctx, nil, pool, nil, nil, frame.ChainID, log.New())
	var slot TxnSlot
	var parsedSender common.Address
	_, err = fetch.stateChangesParseCtx.ParseTransaction(encoded.Bytes(), 0, &slot, nil, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, fetch.stateChangesParseCtx.recoverSender(slot.Txn, parsedSender[:]))
	require.Equal(t, sender, parsedSender)

	var txns TxnSlots
	txns.Append(&slot, parsedSender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.InvalidFrame}, reasons)
	require.Empty(t, pool.ethBackend.(*frameValidationBackend).calls)
}

func TestFramePoolDelegatedSenderLimit(t *testing.T) {
	for _, tc := range []struct {
		name       string
		frameFirst bool
		batch      bool
	}{
		{name: "ordinary first"},
		{name: "frame first", frameFirst: true},
		{name: "ordinary first in batch", batch: true},
		{name: "frame first in batch", frameFirst: true, batch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chainConfig := chain.AllProtocolChanges.Copy()
			chainConfig.BogotaTime = common.NewUint64(0)
			ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, testDelegation.Hash, chainConfig)
			pool.ethBackend = &frameValidationBackend{payer: sender, balance: common.Ether, valid: true}
			frameNonce, ordinaryNonce := uint64(1), uint64(0)
			if tc.frameFirst && !tc.batch {
				frameNonce, ordinaryNonce = 0, 1
			}
			frame := framePoolSlotWithNonce(t, sender, frameNonce, 1, 2)
			ordinary := newTestTxnSlot(ordinaryNonce, 0, 1, 2, 21_000)
			ordinary.IDHash[0] = 2
			slots := []*TxnSlot{ordinary, frame}
			if tc.frameFirst {
				slots[0], slots[1] = slots[1], slots[0]
			}
			var txns TxnSlots
			for _, slot := range slots {
				txns.Append(slot, sender[:], true)
			}
			var reasons []txpoolcfg.DiscardReason
			if tc.batch {
				var err error
				reasons, err = pool.AddLocalTxns(ctx, txns)
				require.NoError(t, err)
			} else {
				for _, slot := range slots {
					var single TxnSlots
					single.Append(slot, sender[:], true)
					result, err := pool.AddLocalTxns(ctx, single)
					require.NoError(t, err)
					reasons = append(reasons, result...)
				}
			}
			wantReasons := []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.DelegatedTxnLimit}
			kept := slots[0]
			if tc.batch {
				kept = ordinary
				if tc.frameFirst {
					wantReasons[0], wantReasons[1] = wantReasons[1], wantReasons[0]
				}
			}
			require.Equal(t, wantReasons, reasons)
			require.Len(t, pool.byHash, 1)
			require.Contains(t, pool.byHash, string(kept.IDHash[:]))
			require.Equal(t, 1, pool.pending.Len())
			if kept == frame {
				require.Equal(t, frame.Txn.(*types.FrameTransaction).Fees.MaxFee, pool.frameReservations[sender].cost)
			} else {
				require.Empty(t, pool.frameReservations)
			}
		})
	}
}

func TestFramePoolNewlyDelegatedSender(t *testing.T) {
	for _, nonce := range []uint64{0, 1} {
		t.Run(fmt.Sprintf("account nonce %d", nonce), func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			frame := framePoolSlot(t, sender, 1, 2)
			ordinary := newTestTxnSlot(1, 0, 1, 2, 21_000)
			ordinary.IDHash[0] = 2
			var txns TxnSlots
			txns.Append(ordinary, sender[:], true)
			txns.Append(frame, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
			require.Len(t, pool.byHash, 2)

			change := newBlockChangeForAccounts(common.Hash{1}, nonce, sender)
			account := accounts.Account{Nonce: nonce, Balance: *uint256.NewInt(common.Ether), CodeHash: testDelegation.Hash}
			funded := change.ChangeBatch[0].Changes[0]
			funded.Action = remoteproto.Action_UPSERT_CODE
			funded.Data = accounts.SerialiseV3(&account)
			funded.Code = testDelegation.Bytes
			require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))

			require.Len(t, pool.byHash, 1)
			require.Equal(t, 1, pool.pending.Len())
			if nonce == 1 {
				require.Contains(t, pool.byHash, string(ordinary.IDHash[:]))
				require.Empty(t, pool.frameReservations)
				reason, ok := pool.discardReasonsLRU.Get(string(frame.IDHash[:]))
				require.True(t, ok)
				require.Equal(t, txpoolcfg.NonceTooLow, reason)
			} else {
				require.Contains(t, pool.byHash, string(frame.IDHash[:]))
				require.Equal(t, frame.Txn.(*types.FrameTransaction).Fees.MaxFee, pool.frameReservations[sender].cost)
			}
		})
	}
}

func TestFramePoolSharesOrdinaryBalance(t *testing.T) {
	for _, tc := range []struct {
		name       string
		frameFirst bool
		batch      bool
	}{
		{name: "ordinary first"},
		{name: "frame first", frameFirst: true},
		{name: "ordinary first in batch", batch: true},
		{name: "frame first in batch", frameFirst: true, batch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, sponsored := range []bool{false, true} {
				name := "self paid"
				if sponsored {
					name = "sponsored"
				}
				t.Run(name, func(t *testing.T) {
					ctx, pool, payer := framePoolEnv(t)
					pool.ethBackend.(*frameValidationBackend).balance = common.Ether
					sender := payer
					if sponsored {
						sender = common.Address{2}
					}
					var frameNonce, ordinaryNonce uint64
					if !sponsored {
						if tc.frameFirst {
							ordinaryNonce = 1
						} else {
							frameNonce = 1
						}
					}
					frame := framePoolSlotWithNonce(t, sender, frameNonce, 1, 2)
					ordinary := newTestTxnSlot(ordinaryNonce, 0, 1, 2, 21_000)
					ordinary.IDHash[0] = 2
					ordinary.Txn.GetValue().SetUint64(common.Ether - 42_000)
					var txns TxnSlots
					txns.Append(ordinary, payer[:], true)
					want := []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.InsufficientFunds}
					wantOrdinaryPool := PendingSubPool
					if tc.frameFirst {
						txns = TxnSlots{}
						txns.Append(frame, sender[:], true)
						txns.Append(ordinary, payer[:], true)
						want[1] = txpoolcfg.Success
						wantOrdinaryPool = QueuedSubPool
					} else {
						txns.Append(frame, sender[:], true)
					}
					if tc.batch {
						reasons, err := pool.AddLocalTxns(ctx, txns)
						require.NoError(t, err)
						require.Equal(t, want, reasons)
					} else {
						for i, txn := range txns.Txns {
							var single TxnSlots
							single.Append(txn, txns.Senders.At(i), true)
							reasons, err := pool.AddLocalTxns(ctx, single)
							require.NoError(t, err)
							require.Equal(t, []txpoolcfg.DiscardReason{want[i]}, reasons)
						}
					}
					require.Equal(t, wantOrdinaryPool, pool.byHash[string(ordinary.IDHash[:])].currentSubPool)
					require.Equal(t, 1, pool.pending.Len(), "the payer cannot fund both transactions")
				})
			}
		})
	}
}

type stateCommitOnReadDB struct {
	kv.TemporalRoDB
	commit func()
}

func (db *stateCommitOnReadDB) BeginTemporalRo(ctx context.Context) (kv.TemporalTx, error) {
	tx, err := db.TemporalRoDB.BeginTemporalRo(ctx) //nolint:gocritic // the returned transaction is owned by the caller
	if err == nil && db.commit != nil {
		commit := db.commit
		db.commit = nil
		commit()
	}
	return tx, err
}

func TestFramePoolRecoveryRefreshesOrdinaryPayer(t *testing.T) {
	for _, tc := range []struct {
		name         string
		beforeCommit bool
		failedUpdate bool
	}{
		{"incomplete batch", false, false},
		{"incomplete batch before commit", true, false},
		{"failed update", false, true},
		{"failed update before commit", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, payer := framePoolEnv(t)
			backend := pool.ethBackend.(*frameValidationBackend)
			backend.balance = common.Ether
			ordinary := newTestTxnSlot(0, 0, 1, 2, 21_000)
			ordinary.Txn.GetValue().SetUint64(common.Ether / 2)
			ordinary.IDHash = ordinary.Txn.Hash()
			frameSender := common.Address{2}
			frame := framePoolSlot(t, frameSender, 1, 2)
			var txns TxnSlots
			txns.Append(ordinary, payer[:], true)
			txns.Append(frame, frameSender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
			require.Equal(t, 2, pool.pending.Len())

			backend.balance = 500_000
			account := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(backend.balance), CodeHash: accounts.EmptyCodeHash}
			coreDB := pool._chainDB.(kv.TemporalRwDB)
			change := newBlockChangeForAccounts(common.Hash{1}, 0)
			change.StateChangesIncomplete = !tc.failedUpdate
			require.NoError(t, coreDB.View(ctx, func(tx kv.Tx) error {
				var err error
				change.StateVersionId, err = rawdb.GetStateVersion(tx)
				return err
			}))
			change.StateVersionId++
			if tc.failedUpdate {
				readErr := errors.New("state read failed")
				pool._chainDB = stateReadHookDB{coreDB, func() error { return readErr }}
				require.ErrorIs(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}), readErr)
				pool._chainDB = coreDB
			}
			commit := func() {
				writeTestSenderState(t, ctx, coreDB, pool.logger, payer, accounts.SerialiseV3(&account), 1)
			}
			if tc.beforeCommit {
				pool._chainDB = &stateCommitOnReadDB{TemporalRoDB: coreDB, commit: commit}
			} else {
				commit()
			}
			require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
			require.Contains(t, pool.byHash, string(frame.IDHash[:]), "a mined ordinary transaction must not consume the frame payer's remaining balance")
			require.NotContains(t, pool.byHash, string(ordinary.IDHash[:]))
			require.Equal(t, PendingSubPool, pool.byHash[string(frame.IDHash[:])].currentSubPool)
			require.Equal(t, frame.Txn.(*types.FrameTransaction).Fees.MaxFee, pool.frameReservations[payer].cost)
			require.Equal(t, !tc.failedUpdate, change.StateChangesIncomplete, "a shared batch must not be modified")
		})
	}
}

func TestFramePoolReservationReleasePromotesOrdinary(t *testing.T) {
	for _, action := range []string{"replacement", "mined", "expired", "revalidation rejected", "revalidation payer change", "pool overflow"} {
		t.Run(action, func(t *testing.T) {
			ctx, pool, payer := framePoolEnv(t)
			deadline := uint64(time.Now().Add(time.Hour).Unix())
			backend := pool.ethBackend.(*frameValidationBackend)
			backend.balance = common.Ether
			sender := common.Address{2}
			tx := &types.FrameTransaction{
				ChainID: *uint256.NewInt(1), SenderAddress: sender,
				Frames: []types.Frame{
					{Mode: types.FrameVerify, Target: &types.FrameExpiryVerifier, Data: binary.BigEndian.AppendUint64(nil, deadline), Limits: mdgas.MdGas{Execution: 5_000}},
					{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 100}},
				},
				Fees: types.FrameFees{TipCap: *uint256.NewInt(1)},
			}
			tx.Fees.MaxFee.SetUint64(2 * tx.GetGasLimit())
			var encoded bytes.Buffer
			require.NoError(t, tx.MarshalBinary(&encoded))
			frame := &TxnSlot{Txn: tx, IDHash: tx.Hash(), Rlp: encoded.Bytes(), Size: uint32(encoded.Len())}
			ordinary := newTestTxnSlot(0, 0, 1, 4, 21_000)
			ordinary.IDHash[0] = 2
			ordinary.Txn.GetValue().SetUint64(common.Ether - 84_000)
			var txns TxnSlots
			txns.Append(frame, sender[:], true)
			txns.Append(ordinary, payer[:], true)
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
			require.Equal(t, QueuedSubPool, pool.byHash[string(ordinary.IDHash[:])].currentSubPool)

			change := newBlockChangeForAccounts(common.Hash{1}, 0)
			var mined TxnSlots
			switch action {
			case "replacement":
				backend.payer = common.Address{3}
				var replacement TxnSlots
				replacement.Append(framePoolSlot(t, sender, 2, 4), sender[:], true)
				reasons, err := pool.AddLocalTxns(ctx, replacement)
				require.NoError(t, err)
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
			case "mined":
				mined.Append(frame, sender[:], false)
			case "expired":
				change.ChangeBatch[0].BlockTime = deadline + 1
			case "revalidation rejected":
				backend.valid = false
				change = newBlockChangeForAccounts(common.Hash{1}, 0, sender)
			case "revalidation payer change":
				backend.payer = common.Address{3}
				change = newBlockChangeForAccounts(common.Hash{1}, 0, sender)
			case "pool overflow":
				pool.baseFee.limit = 0
				change.PendingBlockBaseFee = 3
			}
			if action != "replacement" {
				require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, mined))
			}
			require.NotContains(t, pool.frameReservations, payer)
			require.Equal(t, PendingSubPool, pool.byHash[string(ordinary.IDHash[:])].currentSubPool)
		})
	}
}

func TestFramePoolRevalidationRefreshesSenderNonceChain(t *testing.T) {
	for _, action := range []string{"revalidation rejected", "expired", "parked pool overflow"} {
		t.Run(action, func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			deadline := uint64(time.Now().Add(time.Hour).Unix())
			backend := pool.ethBackend.(*frameValidationBackend)
			payer := common.Address{0x44}
			backend.payer = payer
			tx := &types.FrameTransaction{
				ChainID: *uint256.NewInt(1), SenderAddress: sender,
				Frames: []types.Frame{
					{Mode: types.FrameVerify, Target: &types.FrameExpiryVerifier, Data: binary.BigEndian.AppendUint64(nil, deadline), Limits: mdgas.MdGas{Execution: 5_000}},
					{Mode: types.FrameVerify, Flags: types.FrameApproveExecution, Limits: mdgas.MdGas{Execution: 100}},
					{Mode: types.FrameVerify, Flags: types.FrameApprovePayment, Target: &payer, Limits: mdgas.MdGas{Execution: 100}},
				},
				Fees: types.FrameFees{TipCap: *uint256.NewInt(1)},
			}
			tx.Fees.MaxFee.SetUint64(2 * tx.GetGasLimit())
			var encoded bytes.Buffer
			require.NoError(t, tx.MarshalBinary(&encoded))
			frame := &TxnSlot{Txn: tx, IDHash: tx.Hash(), Rlp: encoded.Bytes(), Size: uint32(encoded.Len())}
			ordinary := newTestTxnSlot(1, 0, 1, 2, 21_000)
			ordinary.IDHash[0] = 0x77
			var ordinaryRLP bytes.Buffer
			require.NoError(t, ordinary.Txn.MarshalBinary(&ordinaryRLP))
			ordinary.Rlp = ordinaryRLP.Bytes()
			ordinary.Size = uint32(ordinaryRLP.Len())
			var txns TxnSlots
			txns.Append(frame, sender[:], true)
			txns.Append(ordinary, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
			require.Equal(t, 2, pool.pending.Len())

			change := newBlockChangeForAccounts(common.Hash{1}, 0, payer)
			change.ChangeBatch[0].BlockHeight = 1
			switch action {
			case "revalidation rejected":
				backend.valid = false
			case "expired":
				change.ChangeBatch[0].BlockTime = deadline + 1
			case "parked pool overflow":
				pool.pending.limit, pool.baseFee.limit, pool.queued.limit = 1, 0, 1
				backend.err = context.DeadlineExceeded
			}
			require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
			wantSelected := 0
			if action == "parked pool overflow" {
				require.Zero(t, pool.byHash[string(frame.IDHash[:])].currentSubPool)
				backend.err = nil
				otherSender := common.Address{0x55}
				var other TxnSlots
				other.Append(framePoolSlot(t, otherSender, 1, 2), otherSender[:], true)
				reasons, addErr := pool.AddLocalTxns(ctx, other)
				require.NoError(t, addErr)
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
				require.Contains(t, pool.byHash, string(frame.IDHash[:]))
				require.NotContains(t, pool.byHash, string(ordinary.IDHash[:]), "evict the blocked successor before its parked predecessor")
				wantSelected = 1
			} else {
				require.NotContains(t, pool.byHash, string(frame.IDHash[:]))
				mt := pool.byHash[string(ordinary.IDHash[:])]
				require.NotNil(t, mt)
				require.Equal(t, QueuedSubPool, mt.currentSubPool, "nonce 1 cannot execute without nonce 0")
				require.Zero(t, mt.subPool&NoNonceGaps)
			}
			var selected TxnsRlp
			_, count, err := pool.best(ctx, 10, &selected, 1, nil,
				mdgas.FullMdGas{MdGas: mdgas.MdGas{Execution: 1_000_000, State: 1_000_000}}, nil, 1_000_000)
			require.NoError(t, err)
			require.Equal(t, wantSelected, count)
			require.NotContains(t, selected.ParsedTxn, ordinary.Txn)
		})
	}
}

func TestFramePoolSharedBalanceReplacements(t *testing.T) {
	ctx, pool, payer := framePoolEnv(t)
	pool.ethBackend.(*frameValidationBackend).balance = common.Ether
	sender := common.Address{2}
	add := func(slot *TxnSlot, sender common.Address) txpoolcfg.DiscardReason {
		var txns TxnSlots
		txns.Append(slot, sender[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txns)
		require.NoError(t, err)
		return reasons[0]
	}
	frame := framePoolSlot(t, sender, 1, 2)
	require.Equal(t, txpoolcfg.Success, add(frame, sender))
	frameCost := frame.Txn.(*types.FrameTransaction).Fees.MaxFee.Uint64()
	for _, tc := range []struct {
		fee      uint64
		cost     uint64
		wantPool SubPoolType
	}{
		{2, common.Ether - frameCost, PendingSubPool},
		{4, common.Ether, QueuedSubPool},
		{8, common.Ether - frameCost, PendingSubPool},
	} {
		ordinary := newTestTxnSlot(0, 0, tc.fee, tc.fee, 21_000)
		ordinary.IDHash[0] = byte(tc.fee)
		ordinary.Txn.GetValue().SetUint64(tc.cost - 21_000*tc.fee)
		require.Equal(t, txpoolcfg.Success, add(ordinary, payer))
		require.Equal(t, tc.wantPool, pool.byHash[string(ordinary.IDHash[:])].currentSubPool)
		require.Equal(t, frame.Txn.(*types.FrameTransaction).Fees.MaxFee, pool.frameReservations[payer].cost)
	}

	replacement := framePoolSlot(t, sender, 2, 4)
	require.Equal(t, txpoolcfg.InsufficientFunds, add(replacement, sender))
	require.Contains(t, pool.byHash, string(frame.IDHash[:]))
	require.Equal(t, frame.Txn.(*types.FrameTransaction).Fees.MaxFee, pool.frameReservations[payer].cost)

	ordinary := newTestTxnSlot(0, 0, 16, 16, 21_000)
	ordinary.IDHash[0] = 16
	ordinary.Txn.GetValue().SetUint64(common.Ether - 2*frameCost - 21_000*16)
	require.Equal(t, txpoolcfg.Success, add(ordinary, payer))
	require.Equal(t, txpoolcfg.Success, add(replacement, sender))
	require.NotContains(t, pool.byHash, string(frame.IDHash[:]))
	require.Equal(t, replacement.Txn.(*types.FrameTransaction).Fees.MaxFee, pool.frameReservations[payer].cost)
	require.Equal(t, 2, pool.pending.Len())
}

func TestFramePoolReservationExcludesReplacedOrdinary(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	pool.ethBackend.(*frameValidationBackend).balance = common.Ether
	frame := framePoolSlot(t, sender, 2, 4)
	frameCost := frame.GetGas() * frame.GetFeeCap().Uint64()
	first := newTestTxnSlot(0, 0, 1, 2, 21_000)
	first.IDHash[0] = 1
	second := newTestTxnSlot(1, 0, 1, 2, 21_000)
	second.IDHash[0] = 2
	second.Txn.GetValue().SetUint64(common.Ether - frameCost - 42_000)
	var txns TxnSlots
	txns.Append(first, sender[:], true)
	txns.Append(second, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
	txns = TxnSlots{}
	txns.Append(frame, sender[:], true)
	reasons, err = pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	require.NotContains(t, pool.byHash, string(first.IDHash[:]))
	require.Equal(t, frame.Txn.(*types.FrameTransaction).Fees.MaxFee, pool.frameReservations[sender].cost)
	require.Equal(t, 2, pool.pending.Len())
}

func TestFramePoolAccountNonceConflictsWithAuthorization(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	ordinary := newTestSetCodeTxnSlot(0, 0, 1, 2, 100_000)
	ordinary.IDHash[0] = 2
	frameSender := common.Address{2}
	ordinary.AuthAndNonces = []AuthAndNonce{{frameSender, 0}}
	var txns TxnSlots
	txns.Append(ordinary, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	reservation := pool.auths[AuthAndNonce{frameSender, 0}]
	require.NotNil(t, reservation)
	txns = TxnSlots{}
	txns.Append(framePoolSlot(t, frameSender, 1, 2), frameSender[:], true)
	reasons, err = pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.ErrAuthorityReserved}, reasons)
	require.Same(t, reservation, pool.auths[AuthAndNonce{frameSender, 0}])
}

func TestFramePoolValidationErrorIsolated(t *testing.T) {
	for _, local := range []bool{true, false} {
		name := "remote"
		if local {
			name = "local"
		}
		t.Run(name, func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			backend := pool.ethBackend.(*frameValidationBackend)
			backend.err = errors.New("validation backend unavailable")
			frame := framePoolSlot(t, sender, 1, 2)
			ordinary := newTestTxnSlot(0, 0, 1, 2, 21_000)
			ordinary.IDHash[0] = 2
			var txns TxnSlots
			txns.Append(frame, sender[:], local)
			txns.Append(ordinary, sender[:], local)
			if local {
				reasons, err := pool.AddLocalTxns(ctx, txns)
				require.NoError(t, err)
				require.Equal(t, txpoolcfg.FrameValidationUnavailable, reasons[0])
				require.Equal(t, txpoolcfg.Success, reasons[1])
			} else {
				pool.started.Store(true)
				pool.AddRemoteTxns(ctx, txns, nil, nil)
				require.NoError(t, pool.processRemoteTxns(ctx))
				require.Len(t, pool.remoteFrames.ready, 1)
				pool.processRemoteFrame(ctx, <-pool.remoteFrames.ready)
				require.Empty(t, pool.unprocessedRemoteTxns.Txns)
				require.Empty(t, pool.unprocessedRemoteByHash)
			}
			require.NotContains(t, pool.byHash, string(frame.IDHash[:]))
			require.Contains(t, pool.byHash, string(ordinary.IDHash[:]))
			require.Empty(t, pool.frameReservations)
		})
	}
}

func TestFramePoolRejectionCache(t *testing.T) {
	for _, local := range []bool{true, false} {
		name := "remote"
		if local {
			name = "local"
		}
		t.Run(name, func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			pool.started.Store(true)
			backend := pool.ethBackend.(*frameValidationBackend)
			backend.valid = false
			frame := framePoolSlot(t, sender, 1, 2)
			add := func(want txpoolcfg.DiscardReason) {
				var txns TxnSlots
				txns.Append(framePoolSlot(t, sender, 1, 2), sender[:], local)
				if local {
					reasons, err := pool.AddLocalTxns(ctx, txns)
					require.NoError(t, err)
					require.Equal(t, []txpoolcfg.DiscardReason{want}, reasons)
				} else {
					pool.AddRemoteTxns(ctx, txns, nil, nil)
					require.NoError(t, pool.processRemoteTxns(ctx))
					require.Len(t, pool.remoteFrames.ready, 1)
					pool.processRemoteFrame(ctx, <-pool.remoteFrames.ready)
					require.Empty(t, pool.unprocessedRemoteTxns.Txns)
					require.Empty(t, pool.unprocessedRemoteByHash)
				}
			}
			known := func(want bool) {
				require.NoError(t, pool.poolDB.View(ctx, func(tx kv.Tx) error {
					got, err := pool.IdHashKnown(tx, frame.IDHash[:])
					require.NoError(t, err)
					require.Equal(t, want, got)
					return nil
				}))
			}

			add(txpoolcfg.InvalidFrame)
			add(txpoolcfg.InvalidFrame)
			require.Len(t, backend.calls, 1, "the same rejected frame must not be simulated again against unchanged state")
			require.NotContains(t, pool.byHash, string(frame.IDHash[:]))
			known(true)

			require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
			known(false)
			backend.valid = true
			add(txpoolcfg.Success)
			require.Len(t, backend.calls, 2)
			require.Contains(t, pool.byHash, string(frame.IDHash[:]))
			require.Len(t, pool.newPendingTxns, 1, "initial admission must announce the frame")
			<-pool.newPendingTxns

			add(txpoolcfg.DuplicateHash)
			require.Len(t, backend.calls, 2, "a pooled frame without blobs needs no new simulation")
			if local {
				require.Len(t, pool.newPendingTxns, 1, "local resubmission must announce the frame again")
				announced := <-pool.newPendingTxns
				require.Equal(t, Hashes(frame.IDHash[:]), announced.Hashes())
			} else {
				require.Empty(t, pool.newPendingTxns)
			}
		})
	}
}

func TestFramePoolRejectionCacheWithinBatch(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	backend.valid = false
	var txns TxnSlots
	for range 2 {
		txns.Append(framePoolSlot(t, sender, 1, 2), sender[:], true)
	}
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.InvalidFrame, txpoolcfg.InvalidFrame}, reasons)
	require.Len(t, backend.calls, 1, "duplicates prepared before simulation must share the rejection")
}

func TestFramePoolDuplicateCannotInvalidateParkedFrame(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	frame := framePoolSlot(t, sender, 1, 2)
	requireLocalFrameResult(t, ctx, pool, frame, txpoolcfg.Success)

	mt := pool.byHash[string(frame.IDHash[:])]
	pool.lock.Lock()
	pool.parkFrameLocked(mt, "test revalidation")
	pool.lock.Unlock()
	backend.valid = false
	requireLocalFrameResult(t, ctx, pool, frame, txpoolcfg.DuplicateHash)

	backend.valid = true
	require.NoError(t, pool.revalidateFrames(ctx, []*metaTxn{mt}, pool.stateGeneration, pool.stateBlockHash))
	require.Same(t, mt, pool.byHash[string(frame.IDHash[:])])
	require.Equal(t, PendingSubPool, mt.currentSubPool)
}

func TestFramePoolRemoteBlobCopyCannotInvalidateParkedFrame(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	backend.balance = common.Ether
	pool.pendingBlobFee.Store(1)
	tx := framePoolSlot(t, sender, 1, 2).Txn.(*types.FrameTransaction)
	tx.Fees.MaxFee.AddUint64(&tx.Fees.MaxFee, params.GasPerBlob)
	frame := framePoolSlotWithBlob(t, tx)

	// The remote copy reaches the worker after the local submission has been admitted and parked.
	remoteCopy := *frame
	submitRemoteTxns(t, pool, sender, &remoteCopy)
	require.Len(t, pool.remoteFrames.ready, 1)
	requireLocalFrameResult(t, ctx, pool, frame, txpoolcfg.Success)

	pool.lock.Lock()
	mt := pool.byHash[string(frame.IDHash[:])]
	pool.parkFrameLocked(mt, "test revalidation")
	pool.lock.Unlock()
	backend.valid, backend.rejection = false, remoteproto.FrameValidationReply_NONCE_TOO_LOW
	pool.processRemoteFrame(ctx, <-pool.remoteFrames.ready)
	require.Len(t, backend.calls, 2, "the remote blob copy must be simulated")

	backend.valid, backend.rejection = true, remoteproto.FrameValidationReply_UNSPECIFIED
	require.NoError(t, pool.revalidateFrames(ctx, []*metaTxn{mt}, pool.stateGeneration, pool.stateBlockHash))
	require.Len(t, backend.calls, 3, "the parked frame must get its own simulation")
	require.Same(t, mt, pool.byHash[string(frame.IDHash[:])])
	require.Equal(t, PendingSubPool, mt.currentSubPool)
	require.Equal(t, tx.Fees.MaxFee, pool.frameReservations[sender].cost)
}

func TestFramePoolRemoteDuplicateSkippedAfterKZGFailure(t *testing.T) {
	ctx, pool, blobSender := framePoolEnv(t)
	pool.pendingBlobFee.Store(1)
	frameSender := common.Address{2}
	pooled := framePoolSlot(t, frameSender, 1, 2)
	requireLocalFrameResult(t, ctx, pool, pooled, txpoolcfg.Success)
	original := pool.byHash[string(pooled.IDHash[:])]

	frame := framePoolSlot(t, blobSender, 1, 2).Txn.(*types.FrameTransaction)
	frame.Fees.MaxFee.AddUint64(&frame.Fees.MaxFee, params.GasPerBlob)
	bad := framePoolSlotWithBlob(t, frame)
	bad.BlobBundles[0].Proofs[0][0] ^= 1
	duplicate := framePoolSlotFromTransaction(t, pooled.Txn.(*types.FrameTransaction))
	var batch TxnSlots
	batch.Append(bad, blobSender[:], false)
	batch.Append(duplicate, frameSender[:], false)
	reasons, err := pool.AddLocalTxns(ctx, batch)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.SkippedAfterKZGFailure}, reasons)
	require.Same(t, original, pool.byHash[string(pooled.IDHash[:])])
	require.NotContains(t, pool.byHash, string(bad.IDHash[:]))
}

func TestFramePoolResimulatesRemovedDuplicate(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	frame := framePoolSlot(t, sender, 1, 2)
	requireLocalFrameResult(t, ctx, pool, frame, txpoolcfg.Success)

	other := common.Address{7}
	independent := framePoolSlot(t, other, 1, 2)
	var txns TxnSlots
	txns.Append(frame, sender[:], true)
	txns.Append(independent, other[:], true)
	backend.calls = nil
	backend.onValidate = func() {
		backend.onValidate = nil
		pool.lock.Lock()
		defer pool.lock.Unlock()
		mt := pool.byHash[string(frame.IDHash[:])]
		pool.removeFromSubPool(mt, "test removal")
		pool.discardLocked(mt, txpoolcfg.Mined)
	}
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
	require.Equal(t, []common.Hash{independent.IDHash, frame.IDHash}, backend.calls)
}

// A restored frame can hold a future nonce while it waits for simulation.
// A new frame must still use the sender's current on-chain nonce.
func restoreParkedFrame(t *testing.T, pool *TxPool, frame *TxnSlot) {
	t.Helper()
	sender := frame.Txn.(*types.FrameTransaction).SenderAddress
	var restored TxnSlots
	restored.Append(frame, sender[:], true)
	pool.lock.Lock()
	defer pool.lock.Unlock()
	require.Len(t, pool.restoreFramesLocked(pool.lastSeenBlock.Load(), restored), 1)
}

func TestFramePoolBatchReplacements(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		replacementType           byte
		feePerGas                 uint64
		wantReplacement, wantNext txpoolcfg.DiscardReason
	}{
		{"ordinary replacement displaces the original hash", DynamicFeeTxnType, 4, txpoolcfg.Success, txpoolcfg.NotReplaced},
		{"underpriced ordinary replacement leaves the original hash pooled", DynamicFeeTxnType, 2, txpoolcfg.NotReplaced, txpoolcfg.DuplicateHash},
		{"frame replacement displaces the original hash", FrameTxnType, 4, txpoolcfg.Success, txpoolcfg.NotReplaced},
		{"underpriced frame leaves the original hash pooled", FrameTxnType, 2, txpoolcfg.NotReplaced, txpoolcfg.DuplicateHash},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			backend := pool.ethBackend.(*frameValidationBackend)
			original := framePoolSlot(t, sender, 1, 2)
			requireLocalFrameResult(t, ctx, pool, original, txpoolcfg.Success)

			next := framePoolSlotFromTransaction(t, original.Txn.(*types.FrameTransaction)) // same hash, separate slot
			var replacement *TxnSlot
			var wantCalls []common.Hash
			if tc.replacementType == FrameTxnType {
				replacement = framePoolSlot(t, sender, 2, tc.feePerGas)
				wantCalls = append(wantCalls, common.Hash(replacement.IDHash))
			} else {
				replacement = encodeRemoteTxn(t, newTestTxnSlot(0, 0, 2, tc.feePerGas, 21_000))
			}
			if tc.replacementType == FrameTxnType || tc.wantReplacement == txpoolcfg.Success {
				wantCalls = append(wantCalls, common.Hash(next.IDHash))
			}

			// Give each simulation a different payer so a reservation kept from the wrong input is visible.
			firstBatchPayer := common.Address{2}
			backend.calls = nil
			backend.payer = firstBatchPayer
			backend.onValidate = func() {
				if len(backend.calls) != 0 {
					backend.payer = common.Address{3}
				}
			}
			var batch TxnSlots
			batch.Append(replacement, sender[:], true)
			batch.Append(next, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, batch)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{tc.wantReplacement, tc.wantNext}, reasons)
			require.Equal(t, wantCalls, backend.calls)

			require.Len(t, pool.byHash, 1)
			wantFrame, wantPayer := original, sender
			if tc.wantReplacement == txpoolcfg.Success {
				if tc.replacementType != FrameTxnType {
					require.Contains(t, pool.byHash, string(replacement.IDHash[:]))
					require.Empty(t, pool.frameReservations)
					return
				}
				wantFrame, wantPayer = replacement, firstBatchPayer
			}
			entry := pool.byHash[string(wantFrame.IDHash[:])]
			require.NotNil(t, entry)
			require.Same(t, wantFrame, entry.TxnSlot)
			require.NotNil(t, wantFrame.frameValidation)
			require.Equal(t, wantPayer, wantFrame.frameValidation.Payer)
			require.Equal(t, map[common.Address]frameReservation{
				wantPayer: {cost: *frameMaxFee(wantFrame)},
			}, pool.frameReservations)
		})
	}
}

func TestFramePoolSameNonceReplacementUsesOneStateView(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	requireLocalFrameResult(t, ctx, pool, framePoolSlot(t, sender, 10, 20), txpoolcfg.Success)

	// Raising the transfer value makes the required tip depend on whether
	// the first input takes a slot. The new frame can compete at nonce zero
	// either way, so simulation need not wait for that decision.
	ordinary := newTestTxnSlot(0, 0, 12, 30, 21_000)
	ordinary.Txn.GetValue().SetUint64(1)
	var batch TxnSlots
	batch.Append(encodeRemoteTxn(t, newTestTxnSlot(1, 0, 1, common.Ether, 21_000)), sender[:], true)
	batch.Append(encodeRemoteTxn(t, ordinary), sender[:], true)
	batch.Append(framePoolSlot(t, sender, 20, 40), sender[:], true)

	probe := &stateViewProbe{Cache: pool._stateCache}
	pool._stateCache = probe
	reasons, err := pool.AddLocalTxns(ctx, batch)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.InsufficientFunds, txpoolcfg.ReplacedByHigherTip, txpoolcfg.Success}, reasons)
	require.Equal(t, 1, probe.views, "only admission needs an account view")
}

func stallFrameSimulation(pool *TxPool, slow *TxnSlot) {
	backend := pool.ethBackend
	pool.ethBackend = &frameValidationFuncBackend{validate: func(ctx context.Context, req *remoteproto.FrameValidationRequest) (*remoteproto.FrameValidationReply, error) {
		if bytes.Equal(req.Transaction, slow.Rlp) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return backend.FrameValidation(ctx, req)
	}}
}

func TestFramePoolEligibleReplacementPreservesSimulationOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, pool, sender := framePoolEnv(t)
		other := common.Address{2}
		restoreParkedFrame(t, pool, framePoolSlotWithNonce(t, sender, 1, 1, 2))
		replacement := encodeRemoteTxn(t, newTestTxnSlot(1, 0, 2, 4, 21_000))
		next := framePoolSlot(t, sender, 1, 2)
		slow := framePoolSlot(t, other, 1, 2)
		stallFrameSimulation(pool, slow)

		var batch TxnSlots
		batch.Append(replacement, sender[:], true)
		batch.Append(next, sender[:], true)
		batch.Append(slow, other[:], true)
		reasons, err := pool.AddLocalTxns(ctx, batch)
		require.NoError(t, err)
		require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.FrameValidationUnavailable}, reasons)
		require.Contains(t, pool.byHash, string(next.IDHash[:]))
	})
}

func TestFramePoolRejectedReplacementPreservesValidationBudget(t *testing.T) {
	const blockGasLimit = 1_000_000
	const (
		unchanged = iota
		changeHeadDuringSimulation
		badSelfAuthorization
		pooledAuthorization
		claimAuthorizationInBatch
		earlierSenderInputs
		earlierFrameReplacement
	)
	for _, tc := range []struct {
		name        string
		newSlot     func(nonce, senderID, tip, feeCap, gas uint64) *TxnSlot
		gas, feeCap uint64
		wantReason  txpoolcfg.DiscardReason
		setup       int
	}{
		{"SetCode above gas limit", newTestSetCodeTxnSlot, blockGasLimit + 1, 4, txpoolcfg.GasLimitTooHigh, unchanged},
		{"dynamic fee above gas limit", newTestTxnSlot, blockGasLimit + 1, 4, txpoolcfg.GasLimitTooHigh, unchanged},
		{"dynamic fee below the replacement price", newTestTxnSlot, 21_000, 2, txpoolcfg.NotReplaced, unchanged},
		{"earlier inputs raise the replacement tip", newTestTxnSlot, 21_000, 4, txpoolcfg.NotReplaced, earlierSenderInputs},
		{"earlier frame raises the replacement price", newTestTxnSlot, 21_000, 4, txpoolcfg.NotReplaced, earlierFrameReplacement},
		{"underfunded dynamic fee", newTestTxnSlot, 21_000, common.Ether, txpoolcfg.InsufficientFunds, unchanged},
		{"SetCode with a bad self-authorization nonce", newTestSetCodeTxnSlot, 100_000, 4, txpoolcfg.InvalidAuthorizationNonce, badSelfAuthorization},
		{"SetCode with a reserved authorization", newTestSetCodeTxnSlot, 100_000, 4, txpoolcfg.ErrAuthorityReserved, pooledAuthorization},
		{"SetCode with an authorization claimed earlier in the batch", newTestSetCodeTxnSlot, 100_000, 4, txpoolcfg.ErrAuthorityReserved, claimAuthorizationInBatch},
		{"dynamic fee above the new head's gas limit", newTestTxnSlot, blockGasLimit + 1, 4, txpoolcfg.GasLimitTooHigh, changeHeadDuringSimulation},
		{"SetCode above the new head's gas limit", newTestSetCodeTxnSlot, blockGasLimit + 1, 4, txpoolcfg.GasLimitTooHigh, changeHeadDuringSimulation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, pool, sender := framePoolEnv(t)
				otherSender := common.Address{2}
				rejected := tc.newSlot(0, 0, 2, tc.feeCap, tc.gas)
				var holder *TxnSlot
				switch tc.setup {
				case badSelfAuthorization, pooledAuthorization, claimAuthorizationInBatch:
					var auth AuthAndNonce
					holder, auth = newTestSetCodeWithAuthorization(t, pool.chainID, 1)
					rejected.Txn.(*types.SetCodeTransaction).Authorizations = holder.Txn.GetAuthorizations()
					if tc.setup == badSelfAuthorization {
						sender = auth.authority // The authorization and the transaction both use nonce zero.
					}
					require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, sender, otherSender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
				}
				pool.blockGasLimit.Store(blockGasLimit)
				original := framePoolSlot(t, sender, 1, 2)
				requireLocalFrameResult(t, ctx, pool, original, txpoolcfg.Success)

				var batch TxnSlots
				var want []txpoolcfg.DiscardReason
				wantPooledFrame := original
				switch tc.setup {
				case earlierSenderInputs:
					// With a higher transfer value, a tip of 2 is enough for one pooled entry but too low for three.
					rejected.Txn.GetValue().SetUint64(1)
					rejected = encodeRemoteTxn(t, rejected)
					batch.Append(newTestSenderTxnSlot(t, sender, 2), sender[:], true)
					batch.Append(newTestSenderTxnSlot(t, sender, 3), sender[:], true)
					want = append(want, txpoolcfg.Success, txpoolcfg.Success)
				case earlierFrameReplacement:
					wantPooledFrame = framePoolSlot(t, sender, 4, 8)
					batch.Append(wantPooledFrame, sender[:], true)
					want = append(want, txpoolcfg.Success)
				case pooledAuthorization:
					requireLocalTxnResult(t, ctx, pool, sender, holder, txpoolcfg.Success)
				case claimAuthorizationInBatch:
					batch.Append(holder, sender[:], true)
					want = append(want, txpoolcfg.Success)
				}
				blocked := framePoolSlotWithNonce(t, sender, 1, 1, 2)
				independent := framePoolSlot(t, otherSender, 1, 2)
				if tc.setup == claimAuthorizationInBatch {
					// This sender also replaces a frame, but uses a different account nonce reservation.
					restoreParkedFrame(t, pool, framePoolSlotWithNonce(t, otherSender, 1, 1, 2))
				}
				backend := pool.ethBackend.(*frameValidationBackend)
				changeHead := tc.setup == changeHeadDuringSimulation
				if changeHead {
					// The replacement fits until simulation asks for a retry at the new head.
					pool.blockGasLimit.Store(tc.gas)
				}
				pool.ethBackend = &frameValidationFuncBackend{validate: func(ctx context.Context, req *remoteproto.FrameValidationRequest) (*remoteproto.FrameValidationReply, error) {
					if bytes.Equal(req.Transaction, blocked.Rlp) {
						if changeHead {
							changeHead = false
							change := newBlockChangeForAccounts(common.Hash{2}, 0)
							change.BlockGasLimit = blockGasLimit
							require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
							return nil, status.Error(codes.Aborted, "head changed")
						}
						<-ctx.Done()
						return nil, ctx.Err()
					}
					return backend.FrameValidation(ctx, req)
				}}

				batch.Append(rejected, sender[:], true)
				batch.Append(blocked, sender[:], true)
				want = append(want, tc.wantReason, txpoolcfg.InvalidFrame)
				if tc.setup == claimAuthorizationInBatch {
					batch.Append(encodeRemoteTxn(t, newTestTxnSlot(1, 0, 2, 4, 21_000)), otherSender[:], true)
					want = append(want, txpoolcfg.Success)
				}
				batch.Append(independent, otherSender[:], true)
				reasons, err := pool.AddLocalTxns(ctx, batch)
				require.NoError(t, err)
				require.Equal(t, append(want, txpoolcfg.Success), reasons)
				require.Contains(t, pool.byHash, string(wantPooledFrame.IDHash[:]))
				require.Contains(t, pool.byHash, string(independent.IDHash[:]))
			})
		})
	}
}

func TestFramePoolPrioritizesNewlyEligibleFrameOnRetry(t *testing.T) {
	for _, conflict := range []string{"higher tip", "reclaimed authorization"} {
		t.Run(conflict, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, pool, first := framePoolEnv(t)
				second := common.Address{2}
				require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, first, second), TxnSlots{}, TxnSlots{}, TxnSlots{}))
				restoreParkedFrame(t, pool, framePoolSlotWithNonce(t, first, 1, 10, 20))
				restoreParkedFrame(t, pool, framePoolSlotWithNonce(t, second, 1, 10, 20))

				// Increasing the transfer value makes the required tip depend on sender
				// count. This tip covers one pooled transaction but not two.
				replacement := func(fee uint64) *TxnSlot {
					tx := newTestTxnSlot(1, 0, 12, fee, 21_000)
					tx.Txn.GetValue().SetUint64(1)
					return encodeRemoteTxn(t, tx)
				}
				blocked := framePoolSlot(t, first, 1, 2)
				eligible := framePoolSlot(t, second, 1, 2)
				var batch TxnSlots
				var want []txpoolcfg.DiscardReason
				switch conflict {
				case "higher tip":
					batch.Append(newTestSenderTxnSlot(t, first, 2), first[:], true)
					batch.Append(replacement(30), first[:], true)
					want = []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.NotReplaced}
				case "reclaimed authorization":
					holder, _ := newTestSetCodeWithAuthorization(t, pool.chainID, 2)
					requireLocalTxnResult(t, ctx, pool, first, holder, txpoolcfg.Success)
					claim := func(nonce uint64) *TxnSlot {
						tx := newTestSetCodeTxnSlot(nonce, 0, 12, 30, 100_000)
						tx.Txn.(*types.SetCodeTransaction).Authorizations = holder.Txn.GetAuthorizations()
						return encodeRemoteTxn(t, tx)
					}
					batch.Append(encodeRemoteTxn(t, newTestTxnSlot(2, 0, 2, 4, 21_000)), first[:], true)
					batch.Append(claim(3), first[:], true)
					batch.Append(claim(1), first[:], true)
					want = []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.ErrAuthorityReserved}
				}
				batch.Append(blocked, first[:], true)
				// The second replacement becomes eligible once validation rules out
				// the earlier transaction that would have raised its required tip.
				batch.Append(encodeRemoteTxn(t, newTestTxnSlot(2, 0, 1, common.Ether, 21_000)), second[:], true)
				batch.Append(replacement(31), second[:], true)
				batch.Append(eligible, second[:], true)

				pool.ethBackend.(*frameValidationBackend).payer = second
				stallFrameSimulation(pool, blocked)
				reasons, err := pool.AddLocalTxns(ctx, batch)
				require.NoError(t, err)
				want = append(want, txpoolcfg.InvalidFrame, txpoolcfg.InsufficientFunds, txpoolcfg.Success, txpoolcfg.Success)
				require.Equal(t, want, reasons)
				require.Contains(t, pool.byHash, string(eligible.IDHash[:]))
			})
		})
	}
}

func TestFramePoolBlobReplacementBelowPendingBlobFee(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	original := framePoolSlot(t, sender, 1, 2)
	requireLocalFrameResult(t, ctx, pool, original, txpoolcfg.Success)
	backend := pool.ethBackend.(*frameValidationBackend)
	backend.calls = nil

	raw := makeWrappedBlobTxnRlpWithCellProofs(t, &pool.chainID, 1)
	blob := parseWrappedTestSlot(t, pool.chainID, raw)
	pool.pendingBlobFee.Store(blob.GetBlobFeeCap().Uint64() + 1)
	blocked := framePoolSlotWithNonce(t, sender, 1, 1, 2)
	var batch TxnSlots
	batch.Append(blob, sender[:], true)
	batch.Append(blocked, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, batch)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.FeeTooLow, txpoolcfg.InvalidFrame}, reasons)
	require.Empty(t, backend.calls, "the blob cannot free the sender's frame slot")
}

func TestFramePoolReplacementAfterAuthorizationRelease(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	holderSender := common.Address{3}
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, sender, holderSender), TxnSlots{}, TxnSlots{}, TxnSlots{}))

	holder, auth := newTestSetCodeWithAuthorization(t, pool.chainID, 0)
	requireLocalTxnResult(t, ctx, pool, holderSender, holder, txpoolcfg.Success)
	restoreParkedFrame(t, pool, framePoolSlotWithNonce(t, sender, 1, 1, 2))
	require.Same(t, holder, pool.auths[auth].TxnSlot)

	release := encodeRemoteTxn(t, newTestTxnSlot(0, 0, 2, 4, 21_000))
	claim := newTestSetCodeTxnSlot(1, 0, 2, 4, 100_000)
	claim.Txn.(*types.SetCodeTransaction).Authorizations = holder.Txn.GetAuthorizations()
	claim = encodeRemoteTxn(t, claim)
	next := framePoolSlot(t, sender, 1, 2)
	var batch TxnSlots
	batch.Append(release, holderSender[:], true)
	batch.Append(claim, sender[:], true)
	batch.Append(next, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, batch)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Success}, reasons)
	require.Same(t, claim, pool.auths[auth].TxnSlot)
}

func TestFramePoolDeferredReplacementFreesSenderSlot(t *testing.T) {
	for _, tc := range []struct {
		name       string
		newSlot    func(nonce, senderID, tip, feeCap, gas uint64) *TxnSlot
		wantReason txpoolcfg.DiscardReason
	}{
		{"SetCode", newTestSetCodeTxnSlot, txpoolcfg.Success},
		{"dynamic fee", newTestTxnSlot, txpoolcfg.Success},
		{"SetCode with a reserved authorization", newTestSetCodeTxnSlot, txpoolcfg.ErrAuthorityReserved},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			original := framePoolSlotWithNonce(t, sender, 1, 1, 2)
			restoreParkedFrame(t, pool, original)

			replacement := tc.newSlot(original.Nonce, 0, 2, 4, 100_000)
			if tc.wantReason == txpoolcfg.ErrAuthorityReserved {
				holder, _ := newTestSetCodeWithAuthorization(t, pool.chainID, original.Nonce+1)
				requireLocalTxnResult(t, ctx, pool, sender, holder, txpoolcfg.Success)
				replacement.Txn.(*types.SetCodeTransaction).Authorizations = holder.Txn.GetAuthorizations()
			}
			replacement = encodeRemoteTxn(t, replacement)
			pool.blockGasLimit.Store(replacement.GetGas() - 1)
			other := common.Address{2}
			independent := framePoolSlot(t, other, 1, 2)
			next := framePoolSlot(t, sender, 1, 2)
			backend := pool.ethBackend.(*frameValidationBackend)
			backend.calls = nil
			backend.onValidate = func() { pool.blockGasLimit.Store(replacement.GetGas()) }

			var batch TxnSlots
			batch.Append(replacement, sender[:], true)
			batch.Append(next, sender[:], true)
			batch.Append(independent, other[:], true)
			reasons, err := pool.AddLocalTxns(ctx, batch)
			require.NoError(t, err)
			wantFrame, wantCalls := txpoolcfg.InvalidFrame, []common.Hash{independent.IDHash}
			if tc.wantReason == txpoolcfg.Success {
				wantFrame, wantCalls = txpoolcfg.Success, append(wantCalls, next.IDHash)
			}
			require.Equal(t, []txpoolcfg.DiscardReason{tc.wantReason, wantFrame, txpoolcfg.Success}, reasons)
			require.Equal(t, wantCalls, backend.calls)
		})
	}
}

func TestFramePoolRechecksReplacementTipAfterSenderCountDrops(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	original := framePoolSlotWithNonce(t, sender, 1, 10, 20)
	restoreParkedFrame(t, pool, original)
	successor := newTestSenderTxnSlot(t, sender, 2)
	requireLocalTxnResult(t, ctx, pool, sender, successor, txpoolcfg.Success)

	// The higher transfer value makes this tip sufficient only after the successor leaves.
	replacement := newTestTxnSlot(original.Nonce, 0, 12, 30, 21_000)
	replacement.Txn.GetValue().SetUint64(1)
	blocked := framePoolSlot(t, sender, 1, 2)
	other := common.Address{2}
	independent := framePoolSlot(t, other, 1, 2)
	backend := pool.ethBackend.(*frameValidationBackend)
	backend.calls = nil
	backend.onValidate = func() {
		backend.onValidate = nil
		pool.lock.Lock()
		defer pool.lock.Unlock()
		entry := pool.byHash[string(successor.IDHash[:])]
		pool.removeFromSubPool(entry, "test removal")
		pool.discardLocked(entry, txpoolcfg.Mined)
	}
	var batch TxnSlots
	// The first input passes validation but cannot outbid the parked frame.
	// Counting it as another slot must not prevent the next replacement.
	batch.Append(encodeRemoteTxn(t, newTestTxnSlot(original.Nonce, 0, 1, 2, 21_000)), sender[:], true)
	batch.Append(encodeRemoteTxn(t, replacement), sender[:], true)
	batch.Append(blocked, sender[:], true)
	batch.Append(independent, other[:], true)
	reasons, err := pool.AddLocalTxns(ctx, batch)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NotReplaced, txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Success}, reasons)
	require.Equal(t, []common.Hash{independent.IDHash, blocked.IDHash}, backend.calls)
}

func TestFramePoolMissingDuplicateAtInsertion(t *testing.T) {
	_, pool, sender := framePoolEnv(t)
	frame := framePoolSlot(t, sender, 1, 2)
	pool.lock.Lock()
	defer pool.lock.Unlock()
	require.Equal(t, txpoolcfg.FrameValidationUnavailable, pool.finalizeFrameRejection(frame, txpoolcfg.DuplicateHash))
}

func TestFramePoolSenderPolicyRejectionCache(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	add := func(nonce, tip, feePerGas uint64, want txpoolcfg.DiscardReason) *TxnSlot {
		t.Helper()
		frame := framePoolSlotWithNonce(t, sender, nonce, tip, feePerGas)
		var txns TxnSlots
		txns.Append(frame, sender[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txns)
		require.NoError(t, err)
		require.Equal(t, []txpoolcfg.DiscardReason{want}, reasons)
		return frame
	}
	first := add(0, 1, 2, txpoolcfg.Success)
	rejected := add(1, 2, 4, txpoolcfg.InvalidFrame)
	add(1, 2, 4, txpoolcfg.InvalidFrame)
	require.Len(t, backend.calls, 1, "sender conflicts must be rejected before simulation")
	require.NoError(t, pool.poolDB.View(ctx, func(tx kv.Tx) error {
		known, err := pool.IdHashKnown(tx, rejected.IDHash[:])
		require.NoError(t, err)
		require.True(t, known)
		return nil
	}))
	pool.lock.Lock()
	mt := pool.byHash[string(first.IDHash[:])]
	pool.removeFromSubPool(mt, "test")
	pool.discardLocked(mt, txpoolcfg.Mined)
	pool.lock.Unlock()
	require.NoError(t, pool.poolDB.View(ctx, func(tx kv.Tx) error {
		known, err := pool.IdHashKnown(tx, rejected.IDHash[:])
		require.NoError(t, err)
		require.False(t, known)
		return nil
	}))
	add(1, 2, 4, txpoolcfg.Success)
	require.Len(t, backend.calls, 2, "removing the conflicting frame must allow retry without waiting for a block")
}

func TestFramePoolSenderConflictClearedDuringAdmission(t *testing.T) {
	for _, tc := range []struct {
		name        string
		senderNonce uint64
		cached      bool
		expired     bool
		want        txpoolcfg.DiscardReason
	}{
		{name: "fresh conflict", want: txpoolcfg.Success},
		{name: "cached conflict", cached: true, want: txpoolcfg.Success},
		{name: "expired deadline", expired: true, want: txpoolcfg.FrameValidationUnavailable},
		{name: "consumed nonce", senderNonce: 1, expired: true, want: txpoolcfg.NonceTooLow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			backend := pool.ethBackend.(*frameValidationBackend)
			require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, tc.senderNonce, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
			blocker := framePoolSlotWithNonce(t, sender, tc.senderNonce, 1, 2)
			var txns TxnSlots
			txns.Append(blocker, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

			candidateNonce := uint64(1)
			if tc.senderNonce != 0 {
				candidateNonce = 0
			}
			candidate := framePoolSlotWithNonce(t, sender, candidateNonce, 1, 2)
			txns.Txns[0] = candidate
			if tc.cached {
				reasons, err = pool.AddLocalTxns(ctx, txns)
				require.NoError(t, err)
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.InvalidFrame}, reasons)
			}
			otherSender := common.Address{2}
			txns.Append(framePoolSlot(t, otherSender, 1, 2), otherSender[:], true)
			generation := pool.stateGeneration
			synctest.Test(t, func(t *testing.T) {
				backend.onValidate = func() {
					backend.onValidate = nil
					pool.lock.Lock()
					mt := pool.byHash[string(blocker.IDHash[:])]
					pool.removeFromSubPool(mt, "test")
					pool.discardLocked(mt, txpoolcfg.PendingPoolOverflow)
					pool.lock.Unlock()
					if tc.expired {
						time.Sleep(frameValidationTimeout)
						synctest.Wait()
					}
				}
				reasons, err = pool.AddLocalTxns(t.Context(), txns)
				require.NoError(t, err)
				require.Equal(t, generation, pool.stateGeneration)
				require.Equal(t, []txpoolcfg.DiscardReason{tc.want, txpoolcfg.Success}, reasons)
				if tc.want == txpoolcfg.Success {
					require.Contains(t, backend.calls, common.Hash(candidate.IDHash), "a cleared conflict must retry simulation before admission")
					require.Contains(t, pool.byHash, string(candidate.IDHash[:]))
				} else {
					require.NotContains(t, backend.calls, common.Hash(candidate.IDHash))
					require.NotContains(t, pool.byHash, string(candidate.IDHash[:]))
				}
			})
		})
	}
}

func TestFramePoolUnavailableSimulationChecksAccountNonce(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	change := newBlockChangeForAccounts(common.Hash{1}, 1, sender)
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	backend := pool.ethBackend.(*frameValidationBackend)
	backend.err = status.Error(codes.Unavailable, "backend unavailable")

	requireLocalFrameResult(t, ctx, pool, framePoolSlot(t, sender, 1, 2), txpoolcfg.NonceTooLow)
	current := framePoolSlotWithNonce(t, sender, 1, 1, 2)
	requireLocalFrameResult(t, ctx, pool, current, txpoolcfg.FrameValidationUnavailable)
	require.Equal(t, txpoolcfg.NotSet, pool.KnownTxnReason(current.IDHash[:]))

	backend.err = nil
	requireLocalFrameResult(t, ctx, pool, current, txpoolcfg.Success)
}

func TestFramePoolUnavailableWithNewSenderConflict(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 1, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	blocker := framePoolSlotWithNonce(t, sender, 2, 1, 2)
	backend := pool.ethBackend.(*frameValidationBackend)
	backend.err = status.Error(codes.Unavailable, "backend unavailable")
	backend.onValidate = func() {
		backend.onValidate = nil
		restoreParkedFrame(t, pool, blocker)
	}

	stale := framePoolSlot(t, sender, 1, 2)
	current := framePoolSlotWithNonce(t, sender, 1, 1, 2)
	var txns TxnSlots
	txns.Append(stale, sender[:], true)
	txns.Append(current, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.NonceTooLow, txpoolcfg.InvalidFrame}, reasons)

	rejection, ok := pool.frameRejections.Peek(string(stale.IDHash[:]))
	require.True(t, ok)
	require.Equal(t, frameRejection{generation: pool.stateGeneration, reason: txpoolcfg.NonceTooLow}, rejection)
	rejection, ok = pool.frameRejections.Peek(string(current.IDHash[:]))
	require.True(t, ok)
	require.Equal(t, common.Hash(blocker.IDHash), rejection.blocker)
}

func TestFramePoolRetryClearsEarlierSimulationFailure(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	blocker := framePoolSlotWithNonce(t, sender, 1, 1, 2)
	var pooled TxnSlots
	pooled.Append(blocker, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, pooled)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	otherSender := common.Address{2}
	first := framePoolSlot(t, otherSender, 1, 2)
	blocked := framePoolSlot(t, sender, 1, 2)
	var batch TxnSlots
	batch.Append(first, otherSender[:], true)
	batch.Append(blocked, sender[:], true)

	backend := pool.ethBackend.(*frameValidationBackend)
	backend.calls = nil
	backend.onValidate = func() {
		if len(backend.calls) != 0 {
			backend.err = nil
			return
		}
		backend.err = errors.New("validation temporarily unavailable")
		// A sender conflict that clears during simulation can trigger a batch retry at the same head.
		pool.lock.Lock()
		defer pool.lock.Unlock()
		mt := pool.byHash[string(blocker.IDHash[:])]
		pool.removeFromSubPool(mt, "test")
		pool.discardLocked(mt, txpoolcfg.PendingPoolOverflow)
	}

	reasons, err = pool.AddLocalTxns(ctx, batch)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
	require.Contains(t, pool.byHash, string(first.IDHash[:]))
	require.Contains(t, pool.byHash, string(blocked.IDHash[:]))
}

func TestFramePoolConsumedNonceBeforeSenderConflict(t *testing.T) {
	for _, cached := range []bool{false, true} {
		t.Run(fmt.Sprintf("cached=%t", cached), func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			backend := pool.ethBackend.(*frameValidationBackend)
			blocker := framePoolSlotWithNonce(t, sender, 1, 1, 2)
			if !cached {
				require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 1, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
			}
			var txns TxnSlots
			txns.Append(blocker, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

			candidate := framePoolSlot(t, sender, 1, 2)
			server := NewGrpcServer(ctx, pool, pool.poolDB, nil, *candidate.Txn.GetChainID(), log.New())
			submit := func(want txpoolproto.ImportResult, reason txpoolcfg.DiscardReason) {
				t.Helper()
				reply, err := server.Add(ctx, &txpoolproto.AddRequest{RlpTxs: [][]byte{candidate.Rlp}})
				require.NoError(t, err)
				require.Equal(t, []string{reason.String()}, reply.Errors)
				require.Equal(t, []txpoolproto.ImportResult{want}, reply.Imported)
			}
			if cached {
				submit(txpoolproto.ImportResult_INVALID, txpoolcfg.InvalidFrame)
				rejection, ok := pool.frameRejections.Get(string(candidate.IDHash[:]))
				require.True(t, ok)
				require.Equal(t, common.Hash(blocker.IDHash), rejection.blocker)
				require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 1, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
				require.Contains(t, pool.byHash, string(blocker.IDHash[:]))
			}
			calls := len(backend.calls)
			for range 2 {
				submit(txpoolproto.ImportResult_STALE, txpoolcfg.NonceTooLow)
			}
			require.Len(t, backend.calls, calls, "consumed account nonces do not need simulation")
			require.NotContains(t, pool.byHash, string(candidate.IDHash[:]))
			if cached {
				change := newBlockChangeForAccounts(common.Hash{2}, 0, sender)
				change.ChangeBatch[0].Direction = remoteproto.Direction_UNWIND
				require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
				submit(txpoolproto.ImportResult_INVALID, txpoolcfg.InvalidFrame)
			}
		})
	}
}

type failingFrameCacheView struct {
	kvcache.CacheView
	err error
}

func (v failingFrameCacheView) Get([]byte) ([]byte, error) { return nil, v.err }

func TestFramePoolFailedBlockUpdateWakesWaiters(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	var txns TxnSlots
	txns.Append(framePoolSlot(t, sender, 1, 2), sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		generation, height := pool.stateGeneration, pool.lastSeenBlock.Load()
		done := make(chan bool, 1)
		go func() { done <- pool.waitForStateChange(ctx, generation) }()
		synctest.Wait()
		readErr := errors.New("state read failed")
		change := newBlockChangeForAccounts(common.Hash{1}, 0, sender)
		change.ChangeBatch[0].BlockHeight = height + 1
		_, err := pool.applyBlockUpdate(change, TxnSlots{}, TxnSlots{}, TxnSlots{}, failingFrameCacheView{err: readErr}, nil, 0)
		require.ErrorIs(t, err, readErr)
		require.Equal(t, height, pool.lastSeenBlock.Load())
		synctest.Wait()
		select {
		case changed := <-done:
			require.True(t, changed)
		default:
			t.Fatal("a failed block update must wake waiters when the generation changes")
		}
	})
}

func TestFramePoolValidationReleasesLock(t *testing.T) {
	for _, local := range []bool{true, false} {
		name := "remote"
		if local {
			name = "local"
		}
		t.Run(name, func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			backend := pool.ethBackend.(*frameValidationBackend)
			backend.onValidate = func() {
				require.True(t, pool.lock.TryLock(), "frame simulation must not hold the pool lock")
				pool.lock.Unlock()
			}
			frame := framePoolSlot(t, sender, 1, 2)
			var txns TxnSlots
			txns.Append(frame, sender[:], local)
			if local {
				reasons, err := pool.AddLocalTxns(ctx, txns)
				require.NoError(t, err)
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
			} else {
				pool.started.Store(true)
				pool.AddRemoteTxns(ctx, txns, nil, nil)
				require.NoError(t, pool.processRemoteTxns(ctx))
			}
			if !local {
				require.Len(t, pool.remoteFrames.ready, 1)
				pool.processRemoteFrame(ctx, <-pool.remoteFrames.ready)
			}
			require.Contains(t, pool.byHash, string(frame.IDHash[:]))
			require.Len(t, backend.calls, 1)
		})
	}
}

func TestFramePoolValidationUsesFreshState(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	backend.onValidate = func() {
		if len(backend.calls) == 0 {
			require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
			backend.valid = false
		} else {
			backend.valid = true
		}
	}
	frame := framePoolSlot(t, sender, 1, 2)
	var txns TxnSlots
	txns.Append(frame, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	require.Len(t, backend.calls, 2, "a block change must invalidate both positive and negative validation results")
	require.Contains(t, pool.byHash, string(frame.IDHash[:]))
}

func TestFramePoolValidationPinsHead(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	hash := common.Hash{1}
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(hash, 0, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	backend := pool.ethBackend.(*frameValidationBackend)
	pool.ethBackend = &frameValidationFuncBackend{validate: func(ctx context.Context, req *remoteproto.FrameValidationRequest) (*remoteproto.FrameValidationReply, error) {
		require.Equal(t, gointerfaces.ConvertHashToH256(hash), req.ExpectedBlockHash)
		return backend.FrameValidation(ctx, req)
	}}
	var txns TxnSlots
	txns.Append(framePoolSlot(t, sender, 1, 2), sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
}

func TestFramePoolAdmissionWaitsForHeadNotification(t *testing.T) {
	for _, local := range []bool{true, false} {
		name := "remote"
		if local {
			name = "local"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				_, pool, sender := framePoolEnv(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				oldHead, newHead := common.Hash{1}, common.Hash{2}
				require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(oldHead, 0, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
				backend := pool.ethBackend.(*frameValidationBackend)
				var heads []common.Hash
				var deadlines []time.Time
				pool.ethBackend = &frameValidationFuncBackend{validate: func(ctx context.Context, req *remoteproto.FrameValidationRequest) (*remoteproto.FrameValidationReply, error) {
					head := common.Hash(gointerfaces.ConvertH256ToHash(req.ExpectedBlockHash))
					heads = append(heads, head)
					deadline, _ := ctx.Deadline()
					deadlines = append(deadlines, deadline)
					if head != newHead {
						return nil, status.Error(codes.Aborted, "frame validation head changed")
					}
					return backend.FrameValidation(ctx, req)
				}}
				frame := framePoolSlot(t, sender, 1, 2)
				var txns TxnSlots
				txns.Append(frame, sender[:], local)
				var reasons []txpoolcfg.DiscardReason
				var err error
				done := make(chan struct{})
				if local {
					go func() {
						defer close(done)
						reasons, err = pool.AddLocalTxns(ctx, txns)
					}()
				} else {
					pool.started.Store(true)
					pool.AddRemoteTxns(ctx, txns, nil, nil)
					require.NoError(t, pool.processRemoteTxns(ctx))
					go func() {
						defer close(done)
						pool.processRemoteFrame(ctx, <-pool.remoteFrames.ready)
					}()
				}
				synctest.Wait()
				select {
				case <-done:
					t.Fatal("admission returned before the pool received the new head")
				default:
				}
				require.Equal(t, []common.Hash{oldHead}, heads, "wait for the notification instead of repeating requests against the old head")
				require.Empty(t, pool.frameValidationGate, "waiting for state must release the simulation gate")
				require.True(t, pool.lock.TryLock(), "waiting for state must release the pool lock")
				pool.lock.Unlock()
				time.Sleep(time.Second)
				require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(newHead, 0, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
				<-done
				require.NoError(t, err)
				if local {
					require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
				}
				require.Equal(t, []common.Hash{oldHead, newHead}, heads)
				require.Equal(t, deadlines[0], deadlines[1], "a head change must not restart the admission deadline")
				require.Contains(t, pool.byHash, string(frame.IDHash[:]))
				require.Empty(t, pool.remoteFrames.pending)
			})
		})
	}
}

func TestFramePoolValidationBatchDeadline(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	var txns TxnSlots
	for _, address := range []common.Address{sender, {2}} {
		txns.Append(framePoolSlot(t, address, 1, 2), address[:], true)
	}
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
	require.Len(t, backend.deadlines, 2)
	require.Equal(t, backend.deadlines[0], backend.deadlines[1], "one slow batch must not get a new timeout for every frame")
}

func TestFramePoolBatchKeepsFirstValidationForRepeatedSlot(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	secondPayer := common.Address{2}
	backend.onValidate = func() {
		if len(backend.calls) == 1 {
			backend.payer = secondPayer
		}
	}
	frame := framePoolSlot(t, sender, 1, 2)
	var txns TxnSlots
	txns.Append(frame, sender[:], true)
	txns.Append(frame, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.DuplicateHash}, reasons)
	require.Equal(t, sender, frame.frameValidation.Payer)
	require.Contains(t, pool.frameReservations, sender)
	require.NotContains(t, pool.frameReservations, secondPayer)
}

func TestRemoteFrameAdmissionAfterSenderPenalty(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	pool.cfg.AccountSlots = 1
	blocker := framePoolSlotWithNonce(t, sender, 2, 1, 2)
	reasons := submitRemoteTxns(t, pool, sender, newTestSenderTxnSlot(t, sender, 0), blocker)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	require.Len(t, pool.remoteFrames.ready, 1)
	pool.processRemoteFrame(ctx, <-pool.remoteFrames.ready)
	require.Contains(t, pool.byHash, string(blocker.IDHash[:]))

	// Gossip admits ordinary transactions before dispatching frames from the same
	// batch. Their penalties can free a frame's slot even when the frame arrived first.
	candidate := framePoolSlotWithNonce(t, sender, 1, 1, 2)
	reasons = submitRemoteTxns(t, pool, sender, candidate, newTestSenderTxnSlot(t, sender, 3))
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Spammer}, reasons)
	require.NotContains(t, pool.byHash, string(blocker.IDHash[:]))
	require.Len(t, pool.remoteFrames.ready, 1)
	pool.processRemoteFrame(ctx, <-pool.remoteFrames.ready)
	require.Contains(t, pool.byHash, string(candidate.IDHash[:]))
}

func TestAdmissionPreparesDeferredBlobAndSetCodeAfterStateChange(t *testing.T) {
	ctx, pool, blob, txns := newPoolWithBlobTxn(t, "Bogota")
	sender := txns.Senders.AddressAt(0)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	auth, err := types.SignAuthorization(key, pool.chainID, common.Address{3}, 7)
	require.NoError(t, err)
	setCode := newTestSetCodeTxnSlot(blob.Nonce+1, 0, 1, 2, 100_000)
	setCode.Txn.(*types.SetCodeTransaction).Authorizations = []types.Authorization{auth}
	setCode.IDHash = setCode.Txn.Hash()
	txns.Append(setCode, sender[:], true)

	frameSender := common.Address{2}
	txns.Append(framePoolSlot(t, frameSender, 1, 2), frameSender[:], true)
	backend := &frameValidationBackend{payer: frameSender, balance: common.Ether, valid: true}
	pool.ethBackend = backend
	// A reorg during frame simulation can make a previously spent nonce usable again.
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, setCode.Nonce+1, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	backend.onValidate = func() {
		backend.onValidate = nil
		require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{2}, blob.Nonce, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	}

	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Success}, reasons)
	owner := pool.auths[AuthAndNonce{crypto.PubkeyToAddress(key.PublicKey), auth.Nonce}]
	require.NotNil(t, owner, "the recovered signer and nonce must be reserved")
	require.Same(t, setCode, owner.TxnSlot)
	for _, hash := range blob.GetBlobHashes() {
		cells, _ := pool.blobs.cells.Peek(hash)
		require.NotNil(t, cells, "missing verified cells for blob %s", hash)
	}
}

func TestFrameSidecarVerificationAcrossPreparationRetry(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		retryLimit              uint64
		newHead                 bool
		wantFrame, wantBodyOnly txpoolcfg.DiscardReason
	}{
		{"pool has room", 1, false, txpoolcfg.NotSet, txpoolcfg.UnequalBlobTxExt},
		{"pool fills before retry", 0, false, txpoolcfg.BlobPoolOverflow, txpoolcfg.BlobPoolOverflow},
		{"frame needs a new simulation", 1, true, txpoolcfg.NotSet, txpoolcfg.UnequalBlobTxExt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			frameSender := common.Address{2}
			body := framePoolTransaction(frameSender, 0, 1, 2)
			frame := framePoolSlotWithBlob(t, body)
			setCode := remoteSetCodeTxn(t, 0, 1)
			var slots TxnSlots
			slots.Append(frame, frameSender[:], true)
			slots.Append(setCode, sender[:], true)
			// A separate input with the same signed body must supply its own sidecar.
			slots.Append(encodeRemoteTxn(t, &TxnSlot{Txn: frame.Txn}), frameSender[:], true)

			// SetCode becomes eligible after the precheck and forces a second admission pass.
			pool.blockGasLimit.Store(setCode.GetGas() - 1)
			batch, err := pool.prepareTxns(ctx, slots, nil)
			require.NoError(t, err)
			pool.blockGasLimit.Store(setCode.GetGas())
			generation, err := pool.prepareFrames(ctx, ctx, &batch, nil)
			require.NoError(t, err)
			validate := func() error {
				return pool.withLockedState(ctx, &slots, func(view kvcache.CacheView) error {
					if frameErr := pool.applyFrameValidation(ctx, batch.txns, generation, view); frameErr != nil {
						return frameErr
					}
					return pool.validateTxns(&batch, view)
				})
			}
			require.ErrorIs(t, validate(), errPreparationRequired)
			hash := frame.GetBlobHashes()[0]
			verifiedCells := batch.cellsByHash[hash]
			require.NotNil(t, verifiedCells)

			require.NoError(t, pool.prepareCandidates(ctx, batch.txns, batch.cellsByHash))
			if tc.newHead {
				require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
				require.ErrorIs(t, validate(), errFrameStateChanged)
				generation, err = pool.prepareFrames(ctx, ctx, &batch, nil)
				require.NoError(t, err)
			}
			pool.cfg.TotalBlobPoolLimit = tc.retryLimit
			require.NoError(t, validate())
			require.Equal(t, tc.wantFrame, batch.txns[0].reason)
			require.Equal(t, tc.wantBodyOnly, batch.txns[2].reason)
			require.Same(t, verifiedCells, batch.cellsByHash[hash], "the admission retry recomputed the frame's blob cells")
		})
	}
}

func TestFrameSidecarRejectionAcrossPreparationRetry(t *testing.T) {
	for _, tc := range []struct {
		name             string
		firstBlobLimit   uint64
		retryBlobLimit   uint64
		advanceHead      bool
		expireSimulation bool
	}{
		{name: "pool fills after proof failure", firstBlobLimit: 1, retryBlobLimit: 0},
		{name: "pool gains space for verification", firstBlobLimit: 0, retryBlobLimit: 1},
		{name: "new head before deadline", firstBlobLimit: 1, retryBlobLimit: 1, advanceHead: true},
		{name: "simulation expires at new head", firstBlobLimit: 1, retryBlobLimit: 1, advanceHead: true, expireSimulation: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, pool, sender := framePoolEnv(t)
				frameSender := common.Address{2}
				body := framePoolTransaction(frameSender, 0, 1, 2)
				frame := framePoolSlotWithBlob(t, body)
				frame.BlobBundles[0].Blob[31] ^= 1 // The proof still covers the original blob.
				pool.cfg.TotalBlobPoolLimit = tc.firstBlobLimit

				// SetCode becomes eligible at admission. Change the pool state during
				// signer recovery, after the frame's first check and before the retry.
				setCode := remoteSetCodeTxn(t, 0, 1)
				raiseGasLimitAtAdmission(pool, setCode.GetGas())
				setCode.Txn = &authorizationReadProbe{Transaction: setCode.Txn, pool: pool, onUnlocked: func() {
					pool.cfg.TotalBlobPoolLimit = tc.retryBlobLimit
					if tc.advanceHead {
						require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
					}
					if tc.expireSimulation {
						time.Sleep(frameValidationTimeout)
						synctest.Wait()
					}
				}}

				var txns TxnSlots
				txns.Append(frame, frameSender[:], true)
				txns.Append(setCode, sender[:], true)
				otherSender := common.Address{3}
				otherFrame := framePoolSlot(t, otherSender, 1, 2)
				txns.Append(otherFrame, otherSender[:], true)
				reasons, err := pool.AddLocalTxns(ctx, txns)
				require.NoError(t, err)
				otherReason := txpoolcfg.Success
				wantCalls := []common.Hash{frame.IDHash, otherFrame.IDHash}
				if tc.expireSimulation {
					otherReason = txpoolcfg.FrameValidationUnavailable
				} else if tc.advanceHead {
					wantCalls = append(wantCalls, otherFrame.IDHash)
				}
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.UnmatchedBlobTxExt, txpoolcfg.Success, otherReason}, reasons)
				require.ElementsMatch(t, wantCalls, pool.ethBackend.(*frameValidationBackend).calls)
			})
		})
	}
}

func TestFramePoolStaleBatchPreservesPrecheckRejection(t *testing.T) {
	_, pool, sender := framePoolEnv(t)
	invalidTx := framePoolTransaction(sender, 0, 3, 2)
	invalidTx.Frames[0].Mode = 4
	invalid := framePoolSlotFromTransaction(t, invalidTx)
	rejected := framePoolSlot(t, common.Address{2}, 1, 2)
	pending := framePoolSlot(t, common.Address{3}, 1, 2)
	ordinary := newTestTxnSlot(0, 0, 1, 2, 21_000)
	ordinary.IDHash[0] = 4
	pool.frameRejections.Add(string(rejected.IDHash[:]), frameRejection{generation: pool.stateGeneration, reason: txpoolcfg.InvalidFrame})
	var txns TxnSlots
	for _, frame := range []*TxnSlot{invalid, rejected, pending} {
		address := frame.Txn.(*types.FrameTransaction).SenderAddress
		txns.Append(frame, address[:], true)
	}
	txns.Append(ordinary, sender[:], true)
	calls := 0
	pool.ethBackend = &frameValidationFuncBackend{validate: func(ctx context.Context, req *remoteproto.FrameValidationRequest) (*remoteproto.FrameValidationReply, error) {
		calls++
		require.Equal(t, pending.Rlp, req.Transaction)
		require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	synctest.Test(t, func(t *testing.T) {
		reasons, err := pool.AddLocalTxns(t.Context(), txns)
		require.NoError(t, err)
		require.Equal(t, []txpoolcfg.DiscardReason{
			txpoolcfg.InvalidFrame, txpoolcfg.FrameValidationUnavailable,
			txpoolcfg.FrameValidationUnavailable, txpoolcfg.Success,
		}, reasons)
		require.Equal(t, 1, calls, "precheck failures must not reach simulation")
		require.Contains(t, pool.byHash, string(ordinary.IDHash[:]))
	})
}

func TestFramePoolStaleBatchReannouncesLocalDuplicate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, pool, sender := framePoolEnv(t)
		original := framePoolSlot(t, sender, 1, 2)
		requireLocalFrameResult(t, ctx, pool, original, txpoolcfg.Success)

		other := common.Address{7}
		slow := framePoolSlot(t, other, 1, 2)
		pool.ethBackend = &frameValidationFuncBackend{validate: func(ctx context.Context, req *remoteproto.FrameValidationRequest) (*remoteproto.FrameValidationReply, error) {
			require.Equal(t, slow.Rlp, req.Transaction)
			change := newBlockChangeForAccounts(common.Hash{2}, 0, other)
			require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
			// Only count announcements from the resubmission.
			for len(pool.newPendingTxns) > 0 {
				<-pool.newPendingTxns
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}}

		var batch TxnSlots
		batch.Append(framePoolSlot(t, sender, 1, 2), sender[:], true)
		batch.Append(slow, other[:], true)
		reasons, err := pool.AddLocalTxns(ctx, batch)
		require.NoError(t, err)
		require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.DuplicateHash, txpoolcfg.FrameValidationUnavailable}, reasons)
		require.Len(t, pool.newPendingTxns, 1)
		announced := <-pool.newPendingTxns
		require.Equal(t, Hashes(original.IDHash[:]), announced.Hashes())
	})
}

func TestFramePoolStaleBatchPreservesSenderConflict(t *testing.T) {
	for _, tc := range []struct {
		name        string
		senderNonce uint64
		want        txpoolcfg.DiscardReason
	}{
		{name: "nonce conflict", want: txpoolcfg.InvalidFrame},
		{name: "consumed nonce", senderNonce: 1, want: txpoolcfg.NonceTooLow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, tc.senderNonce, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
			blocker := framePoolSlotWithNonce(t, sender, tc.senderNonce, 1, 2)
			var txns TxnSlots
			txns.Append(blocker, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

			candidateNonce := uint64(1)
			if tc.senderNonce != 0 {
				candidateNonce = 0
			}
			candidate := framePoolSlotWithNonce(t, sender, candidateNonce, 1, 2)
			otherSender := common.Address{2}
			pending := framePoolSlot(t, otherSender, 1, 2)
			txns.Txns[0] = candidate
			txns.Append(pending, otherSender[:], true)
			calls := 0
			pool.ethBackend = &frameValidationFuncBackend{validate: func(ctx context.Context, req *remoteproto.FrameValidationRequest) (*remoteproto.FrameValidationReply, error) {
				calls++
				require.Equal(t, pending.Rlp, req.Transaction)
				require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{2}, 0, otherSender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
				<-ctx.Done()
				return nil, ctx.Err()
			}}
			synctest.Test(t, func(t *testing.T) {
				reasons, err := pool.AddLocalTxns(t.Context(), txns)
				require.NoError(t, err)
				require.Equal(t, []txpoolcfg.DiscardReason{tc.want, txpoolcfg.FrameValidationUnavailable}, reasons)
				require.Equal(t, 1, calls, "sender conflicts must not reach simulation")
				require.Contains(t, pool.byHash, string(blocker.IDHash[:]))
				require.NotContains(t, pool.byHash, string(candidate.IDHash[:]))
				rejection, ok := pool.frameRejections.Get(string(candidate.IDHash[:]))
				require.True(t, ok)
				require.Equal(t, tc.want, rejection.reason)
				require.True(t, rejection.applies(pool, pool.stateGeneration))
			})
		})
	}
}

func TestFramePoolHeadNotificationTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, pool, sender := framePoolEnv(t)
		backend := pool.ethBackend.(*frameValidationBackend)
		backend.err = status.Error(codes.Aborted, "frame validation head changed")
		var txns TxnSlots
		for _, address := range []common.Address{sender, {2}} {
			txns.Append(framePoolSlot(t, address, 1, 2), address[:], true)
		}
		ordinary := newTestTxnSlot(0, 0, 1, 2, 21_000)
		ordinary.IDHash[0] = 2
		txns.Append(ordinary, sender[:], true)

		started := time.Now()
		reasons, err := pool.AddLocalTxns(t.Context(), txns)
		require.NoError(t, err)
		require.Equal(t, frameValidationTimeout, time.Since(started))
		require.Equal(t, []txpoolcfg.DiscardReason{
			txpoolcfg.FrameValidationUnavailable, txpoolcfg.FrameValidationUnavailable, txpoolcfg.Success,
		}, reasons)
		require.Len(t, backend.calls, 1, "no repeated backend calls while the pool head is unchanged")
		for _, txn := range txns.Txns[:2] {
			known, err := pool.IdHashKnown(nil, txn.IDHash[:])
			require.NoError(t, err)
			require.False(t, known, "timed-out frames must remain eligible for resubmission")
		}
		require.Contains(t, pool.byHash, string(ordinary.IDHash[:]))
	})
}

func TestFramePoolUnwindDoesNotWaitForHeadNotification(t *testing.T) {
	_, pool, sender := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	backend.err = status.Error(codes.Aborted, "frame validation head changed")
	var unwound TxnSlots
	unwound.Append(framePoolSlot(t, sender, 1, 2), sender[:], true)
	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		require.NoError(t, pool.OnNewBlock(t.Context(), newBlockChangeForAccounts(common.Hash{1}, 0, sender), unwound, TxnSlots{}, TxnSlots{}))
		require.Zero(t, time.Since(started), "state updates must return so the next notification can be processed")
		require.Len(t, backend.calls, 1)
	})
}

type frameValidationFuncBackend struct {
	remoteproto.ETHBACKENDClient
	validate func(context.Context, *remoteproto.FrameValidationRequest) (*remoteproto.FrameValidationReply, error)
}

func (b *frameValidationFuncBackend) FrameValidation(ctx context.Context, req *remoteproto.FrameValidationRequest, _ ...grpc.CallOption) (*remoteproto.FrameValidationReply, error) {
	return b.validate(ctx, req)
}

func TestFramePoolBoundsConcurrentValidation(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var calls atomic.Int32
	pool.ethBackend = &frameValidationFuncBackend{validate: func(ctx context.Context, req *remoteproto.FrameValidationRequest) (*remoteproto.FrameValidationReply, error) {
		if calls.Add(1) == 1 {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return backend.FrameValidation(ctx, req)
	}}
	var first TxnSlots
	first.Append(framePoolSlot(t, sender, 1, 2), sender[:], true)
	done := make(chan error, 1)
	go func() {
		_, err := pool.AddLocalTxns(ctx, first)
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first validation did not start")
	}
	limited, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	var second TxnSlots
	other := common.Address{2}
	second.Append(framePoolSlot(t, other, 1, 2), other[:], true)
	_, err := pool.AddLocalTxns(limited, second)
	unblock()
	require.NoError(t, <-done)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.EqualValues(t, 1, calls.Load(), "concurrent admission must not multiply backend simulation work")
}

func TestFramePoolRevalidationReleasesLock(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	frame := framePoolSlot(t, sender, 1, 2)
	var txns TxnSlots
	txns.Append(frame, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	backend := pool.ethBackend.(*frameValidationBackend)
	backend.onValidate = func() {
		require.True(t, pool.lock.TryLock(), "frame revalidation must not hold the pool lock")
		pool.lock.Unlock()
		pending, _, _ := pool.CountContent()
		require.Zero(t, pending, "a frame awaiting revalidation must not be selected")
	}
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Len(t, backend.calls, 2)
	require.Contains(t, pool.byHash, string(frame.IDHash[:]))
	require.Equal(t, 1, pool.pending.Len())
}

func TestFramePoolHeadChangeDiscardsInFlightRevalidation(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	frame := framePoolSlot(t, sender, 1, 2)
	var txns TxnSlots
	txns.Append(frame, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	mt, reservation := pool.byHash[string(frame.IDHash[:])], pool.frameReservations[sender]

	headA, headB := common.Hash{1}, common.Hash{2}
	pool.lock.Lock()
	parked, generation := pool.invalidateFrames(newBlockChangeForAccounts(headA, 1, sender)), pool.stateGeneration
	pool.lock.Unlock()

	backend := pool.ethBackend.(*frameValidationBackend)
	release, doneB := make(chan struct{}), make(chan error, 1)
	releaseB := sync.OnceFunc(func() { close(release) })
	defer releaseB()
	pool.ethBackend = &frameValidationFuncBackend{validate: func(ctx context.Context, req *remoteproto.FrameValidationRequest) (*remoteproto.FrameValidationReply, error) {
		if gointerfaces.ConvertH256ToHash(req.ExpectedBlockHash) == headA {
			go func() {
				doneB <- pool.OnNewBlock(t.Context(), newBlockChangeForAccounts(headB, 1), TxnSlots{}, TxnSlots{}, TxnSlots{})
			}()
			require.True(t, pool.waitForStateChange(ctx, generation))
			return &remoteproto.FrameValidationReply{}, nil
		}
		<-release
		return backend.FrameValidation(ctx, req)
	}}
	require.NoError(t, pool.revalidateFrames(ctx, parked, generation, headA))
	pool.lock.Lock()
	pooled, subPool, reserved := pool.byHash[string(frame.IDHash[:])], mt.currentSubPool, pool.frameReservations[sender]
	pool.lock.Unlock()
	require.Same(t, mt, pooled)
	require.Zero(t, subPool)
	require.Equal(t, reservation, reserved)

	releaseB()
	require.NoError(t, <-doneB)
	require.Equal(t, PendingSubPool, mt.currentSubPool)
	require.Equal(t, reservation, pool.frameReservations[sender])
	var selected TxnsRlp
	_, err = pool.PeekBest(ctx, 1, &selected, 0)
	require.NoError(t, err)
	require.Len(t, selected.Txns, 1)
}

func framePoolSlotWithBlob(t *testing.T, frame *types.FrameTransaction) *TxnSlot {
	t.Helper()
	wrapped, err := types.DecodeWrappedTransaction(makeWrappedBlobTxnRlpWithCellProofs(t, &frame.ChainID, 1))
	require.NoError(t, err)
	blob := wrapped.(*types.BlobTxWrapper)
	frame.BlobVersionedHashes = blob.Tx.BlobVersionedHashes
	wrapper := &types.FrameTxWrapper{
		FrameTransaction: frame, WrapperVersion: 1,
		Blobs: blob.Blobs, Commitments: blob.Commitments, Proofs: blob.Proofs,
	}
	var encoded bytes.Buffer
	require.NoError(t, wrapper.MarshalBinaryWrapped(&encoded))
	return parseWrappedTestSlot(t, frame.ChainID, encoded.Bytes())
}

func TestFramePoolBlobFeeFloor(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	pool.pendingBlobFee.Store(1)
	frame := framePoolTransaction(sender, 0, 0, pool.cfg.MinFeeCap)
	slot := framePoolSlotWithBlob(t, frame)
	require.True(t, frame.Fees.MaxFee.LtUint64(frame.GetBlobGas()))
	var txns TxnSlots
	txns.Append(slot, sender[:], false)
	reasons, err := pool.addNewTxns(ctx, txns, nil)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.FeeTooLow}, reasons)
	require.Zero(t, pool.totalBlobsInPool.Load())
	require.Empty(t, pool.frameReservations)
}

func TestRemoteFrameChecksPooledSidecar(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	pool.ethBackend.(*frameValidationBackend).balance = common.Ether
	frame := framePoolTransaction(sender, 0, 1, 2)
	frame.Fees.MaxFee.SetUint64(2*frame.GetGasLimit() + 2*params.GasPerBlob)
	slot := framePoolSlotWithBlob(t, frame)
	pool.cfg.BlobSlots = 0
	var initial TxnSlots
	initial.Append(slot, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, initial)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	hashes := slot.GetBlobHashes()
	originalCells := pool.GetBlobs(hashes)[0].Cells
	require.NotNil(t, originalCells)

	pool.cfg.TotalBlobPoolLimit = 1
	replay := parseWrappedTestSlot(t, frame.ChainID, slot.Rlp)
	var txns TxnSlots
	txns.Append(replay, sender[:], false)
	batch := newAdmissionBatch(txns, nil)
	_, err = pool.prepareFrames(ctx, ctx, &batch, nil)
	require.NoError(t, err)
	require.True(t, batch.txns[0].canReuseSidecarCheck, "frame preparation must recognize the matching pooled sidecar")
	reasons, err = pool.addNewTxns(ctx, txns, nil)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.DuplicateHash}, reasons)

	replay.BlobBundles[0].Proofs[0][0] ^= 1
	reasons, err = pool.addNewTxns(ctx, txns, nil)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.UnmatchedBlobTxExt}, reasons)

	wrapped, err := types.DecodeWrappedTransaction(slot.Rlp)
	require.NoError(t, err)
	bumped := wrapped.(*types.FrameTxWrapper)
	bumped.Fees.TipCap.SetUint64(2)
	bumped.Fees.MaxFee.Mul(&bumped.Fees.MaxFee, uint256.NewInt(2))
	var encoded bytes.Buffer
	require.NoError(t, bumped.MarshalBinaryWrapped(&encoded))
	replacement := parseWrappedTestSlot(t, frame.ChainID, encoded.Bytes())

	// A remote fee bump has a new hash and must satisfy the sender's blob limit.
	pool.cfg.BlobSlots = 1
	txns.Txns[0] = replacement
	reasons, err = pool.addNewTxns(ctx, txns, nil)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	require.NotContains(t, pool.byHash, string(slot.IDHash[:]))
	require.Contains(t, pool.byHash, string(replacement.IDHash[:]))
	require.Same(t, originalCells, pool.GetBlobs(hashes)[0].Cells, "frame fee bump must keep the cached cells")
}

func TestFramePoolRemoteBlobPriceLimit(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	pool.cfg.MinFeeCap = 20
	change := newBlockChangeForAccounts(common.Hash{1}, 0, sender)
	change.PendingBlockBaseFee, change.PendingBlobFeePerGas = 1, 2
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))

	// The budget covers the execution price limit exactly when blob gas costs 1 wei.
	frame := framePoolTransaction(sender, 0, 1, pool.cfg.MinFeeCap)
	frame.Fees.MaxFee.AddUint64(&frame.Fees.MaxFee, params.GasPerBlob)
	slot := framePoolSlotWithBlob(t, frame)
	var txns TxnSlots
	txns.Append(slot, sender[:], false)
	reasons, err := pool.addNewTxns(ctx, txns, nil)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.UnderPriced}, reasons)
	require.Empty(t, pool.ethBackend.(*frameValidationBackend).calls)

	change = newBlockChangeForAccounts(common.Hash{2}, 0)
	change.PendingBlockBaseFee, change.PendingBlobFeePerGas = 1, 1
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	reasons, err = pool.addNewTxns(ctx, txns, nil)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	require.Equal(t, PendingSubPool, pool.byHash[string(slot.IDHash[:])].currentSubPool)
}

func TestFramePoolSponsoredBlobFeeFalls(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	pool.cfg.MinFeeCap = 10
	backend := pool.ethBackend.(*frameValidationBackend)
	backend.payer, backend.balance = common.Address{9}, common.Ether
	change := newBlockChangeForAccounts(common.Hash{1}, 0, sender, backend.payer)
	change.PendingBlockBaseFee, change.PendingBlobFeePerGas = 10, 2
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	frame := framePoolTransaction(sender, 0, 1, 1)
	frame.Frames[0].Limits.Execution = 10_000
	frame.Fees.MaxFee.SetUint64(frame.GetGasLimit()*10 + params.GasPerBlob)
	slot := framePoolSlotWithBlob(t, frame)
	var txns TxnSlots
	txns.Append(slot, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	require.Equal(t, BaseFeeSubPool, pool.byHash[string(slot.IDHash[:])].currentSubPool)

	change = newBlockChangeForAccounts(common.Hash{2}, 0)
	change.PendingBlockBaseFee, change.PendingBlobFeePerGas = 10, 1
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Equal(t, PendingSubPool, pool.byHash[string(slot.IDHash[:])].currentSubPool)
	require.Equal(t, uint256.NewInt(10), &pool.byHash[string(slot.IDHash[:])].minFeeCap)
	provided, err := pool.ProvideTxns(ctx)
	require.NoError(t, err)
	require.Len(t, provided, 1)
	require.IsType(t, &types.FrameTxWrapper{}, provided[0])
	var network bytes.Buffer
	require.NoError(t, provided[0].(*types.FrameTxWrapper).MarshalBinaryWrapped(&network))
	require.Equal(t, slot.Rlp, network.Bytes())
}

func TestFramePoolUnwindPooledBlobPreservesReservation(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	backend.balance = common.Ether
	pool.pendingBlobFee.Store(1)

	frameTx := framePoolTransaction(sender, 0, 1, 2)
	frameTx.Fees.MaxFee.SetUint64(2*frameTx.GetGasLimit() + 2*params.GasPerBlob)
	frame := framePoolSlotWithBlob(t, frameTx)

	failRevalidation := false
	pool.ethBackend = &frameValidationFuncBackend{validate: func(ctx context.Context, req *remoteproto.FrameValidationRequest) (*remoteproto.FrameValidationReply, error) {
		if failRevalidation {
			failRevalidation = false
			return nil, context.DeadlineExceeded
		}
		reply, validationErr := backend.FrameValidation(ctx, req)
		if validationErr != nil {
			return nil, validationErr
		}
		budget, err := frameTx.Fees.Budget(frameTx.GetGasLimit(), frameTx.GetBlobGas(), uint256.NewInt(pool.pendingBaseFee.Load()), uint256.NewInt(pool.pendingBlobFee.Load()))
		if err != nil {
			return nil, err
		}
		reply.MaxCost = gointerfaces.ConvertUint256IntToH256(&budget.MaxCost)
		return reply, nil
	}}
	ordinary := newTestTxnSlot(1, 0, 1, 2, 21_000)
	ordinary.IDHash[0] = 2
	var txns TxnSlots
	txns.Append(frame, sender[:], true)
	txns.Append(ordinary, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
	reservation := pool.frameReservations[sender]

	// Unwind must tolerate a blob transaction that is still pooled.
	var unwind TxnSlots
	unwind.Append(&TxnSlot{Txn: frame.Txn, IDHash: frame.IDHash}, sender[:], false)
	change := newBlockChangeForAccounts(common.Hash{1}, 0, sender)
	change.PendingBlobFeePerGas = 2
	change.ChangeBatch[0].Direction = remoteproto.Direction_UNWIND
	failRevalidation = true
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, unwind, TxnSlots{}))
	require.Zero(t, pool.byHash[string(frame.IDHash[:])].currentSubPool)
	require.Equal(t, reservation, pool.frameReservations[sender])

	var mined TxnSlots
	mined.Append(frame, sender[:], false)
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{2}, 1, sender), TxnSlots{}, TxnSlots{}, mined))
	require.Empty(t, pool.frameReservations, "mining the only frame must release its reservation exactly")
	require.Equal(t, PendingSubPool, pool.byHash[string(ordinary.IDHash[:])].currentSubPool)
}

func TestFramePoolUnwindPreservesLocalFlag(t *testing.T) {
	for _, tc := range []struct {
		name  string
		local bool
	}{
		{name: "local", local: true},
		{name: "remote"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			frame := framePoolSlot(t, sender, 1, 2)
			var txns TxnSlots
			txns.Append(frame, sender[:], tc.local)
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

			txns.IsLocal[0] = false
			require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, sender), TxnSlots{}, TxnSlots{}, txns))
			require.NotContains(t, pool.byHash, string(frame.IDHash[:]))

			var unwind TxnSlots
			unwind.Append(framePoolSlot(t, sender, 1, 2), sender[:], false)
			require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{2}, 0, sender), unwind, TxnSlots{}, TxnSlots{}))
			restored := pool.byHash[string(frame.IDHash[:])]
			require.NotNil(t, restored)
			require.Equal(t, tc.local, restored.subPool&IsLocal != 0)
		})
	}
}

func TestFramePoolUnwindRestoresNonceChain(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	pool.queued.limit = 0
	pool.ethBackend.(*frameValidationBackend).balance = common.Ether
	frame := framePoolSlot(t, sender, 1, 2)
	blob := &TxnSlot{}
	encoded := makeWrappedBlobTxnRlpWithCellProofs(t, uint256.NewInt(1), 1)
	parser := NewTxnParseContext(*uint256.NewInt(1))
	parser.WithSender(false)
	_, err := parser.ParseTransaction(encoded, 0, blob, nil, false, true, nil)
	require.NoError(t, err)
	blob.Nonce = 1
	blob.Txn.(*types.BlobTx).Nonce = 1

	var txns TxnSlots
	txns.Append(frame, sender[:], true)
	txns.Append(blob, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)

	mined := newBlockChangeForAccounts(common.Hash{1}, 2, sender)
	mined.ChangeBatch[0].BlockHeight = 1
	require.NoError(t, pool.OnNewBlock(ctx, mined, TxnSlots{}, TxnSlots{}, txns))
	require.Empty(t, pool.byHash)

	var unwind, unwindBlobs TxnSlots
	unwind.Append(frame, sender[:], false)
	unwindBlobs.Append(&TxnSlot{Txn: blob.Txn, Nonce: blob.Nonce, IDHash: blob.IDHash}, sender[:], false)
	change := newBlockChangeForAccounts(common.Hash{2}, 0, sender)
	change.ChangeBatch[0].Direction = remoteproto.Direction_UNWIND
	require.NoError(t, pool.OnNewBlock(ctx, change, unwind, unwindBlobs, TxnSlots{}))

	for _, txn := range txns.Txns {
		restored := pool.byHash[string(txn.IDHash[:])]
		require.NotNil(t, restored, "transaction type %d with nonce %d was not restored", txn.TxType(), txn.Nonce)
		require.NotZero(t, restored.subPool&IsLocal)
		require.Equal(t, PendingSubPool, restored.currentSubPool)
	}
}

func TestFramePoolUnwindDoesNotReplaceBeforeValidation(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	ordinary := newTestTxnSlot(0, 0, 1, 2, 21_000)
	ordinary.IDHash[0] = 1
	var txns TxnSlots
	txns.Append(ordinary, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	backend := pool.ethBackend.(*frameValidationBackend)
	backend.err = context.DeadlineExceeded
	frame := framePoolSlot(t, sender, 2, 4)
	var unwind TxnSlots
	unwind.Append(frame, sender[:], false)
	change := newBlockChangeForAccounts(common.Hash{1}, 0, sender)
	change.ChangeBatch[0].Direction = remoteproto.Direction_UNWIND
	require.NoError(t, pool.OnNewBlock(ctx, change, unwind, TxnSlots{}, TxnSlots{}))
	require.Contains(t, pool.byHash, string(ordinary.IDHash[:]))
	require.Equal(t, PendingSubPool, pool.byHash[string(ordinary.IDHash[:])].currentSubPool)
	require.NotContains(t, pool.byHash, string(frame.IDHash[:]))
	require.Empty(t, backend.calls, "restoration cannot replace an admitted transaction without validation")
}

func TestFramePoolUnwindPreservesPooledNonceChain(t *testing.T) {
	for _, outcome := range []string{"valid", "invalid", "unavailable", "head mismatch", "backend error", "delegated", "nonce gap limit"} {
		t.Run(outcome, func(t *testing.T) {
			codeHash := accounts.EmptyCodeHash
			if outcome == "delegated" {
				codeHash = testDelegation.Hash
			}
			chainConfig := chain.AllProtocolChanges.Copy()
			chainConfig.BogotaTime = common.NewUint64(0)
			ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, codeHash, chainConfig)
			backend := &frameValidationBackend{payer: sender, balance: common.Ether, valid: true}
			pool.ethBackend = backend
			blockChange := func(hash common.Hash, nonce uint64) *remoteproto.StateChangeBatch {
				change := newBlockChangeForAccounts(hash, nonce, sender)
				account := accounts.Account{Nonce: nonce, Balance: *uint256.NewInt(common.Ether), CodeHash: codeHash}
				change.ChangeBatch[0].Changes[0].Data = accounts.SerialiseV3(&account)
				return change
			}
			frame := framePoolSlot(t, sender, 1, 2)
			var frameTxns TxnSlots
			frameTxns.Append(frame, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, frameTxns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

			mined := blockChange(common.Hash{1}, 1)
			mined.ChangeBatch[0].BlockHeight = 1
			require.NoError(t, pool.OnNewBlock(ctx, mined, TxnSlots{}, TxnSlots{}, frameTxns))
			require.Empty(t, pool.byHash)

			var successors TxnSlots
			if outcome == "delegated" || outcome == "nonce gap limit" {
				count := uint64(1)
				if outcome == "nonce gap limit" {
					pool.cfg.MaxNonceGap = 1
					count = 2
				}
				for nonce := uint64(1); nonce <= count; nonce++ {
					txn := newTestTxnSlot(nonce, 0, 1, 2, 100_000)
					txn.IDHash[0] = byte(nonce)
					successors.Append(txn, sender[:], true)
				}
			} else {
				wrapped, parseErr := types.DecodeWrappedTransaction(makeWrappedBlobTxnRlpWithCellProofs(t, uint256.NewInt(1), 1))
				require.NoError(t, parseErr)
				wrapper := wrapped.(*types.BlobTxWrapper)
				wrapper.Tx.Nonce = 1
				var encoded bytes.Buffer
				require.NoError(t, wrapper.MarshalBinaryWrapped(&encoded))
				blob := &TxnSlot{}
				parser := NewTxnParseContext(*uint256.NewInt(1))
				parser.WithSender(false)
				_, parseErr = parser.ParseTransaction(encoded.Bytes(), 0, blob, nil, false, true, nil)
				require.NoError(t, parseErr)
				successors.Append(blob, sender[:], true)
			}
			reasons, err = pool.AddLocalTxns(ctx, successors)
			require.NoError(t, err)
			for _, reason := range reasons {
				require.Equal(t, txpoolcfg.Success, reason)
			}
			require.Equal(t, len(successors.Txns), pool.pending.Len())
			pool.queued.limit = 0

			backend.onValidate = func() {
				for _, txn := range successors.Txns {
					mt := pool.byHash[string(txn.IDHash[:])]
					require.NotNil(t, mt, "pooled successor must survive while its predecessor is being restored")
					require.Equal(t, QueuedSubPool, mt.currentSubPool)
				}
				var selected TxnsRlp
				_, err := pool.PeekBest(ctx, 10, &selected, 0)
				require.NoError(t, err)
				require.Empty(t, selected.Txns)
			}
			switch outcome {
			case "invalid":
				backend.valid = false
			case "unavailable":
				backend.err = context.DeadlineExceeded
			case "head mismatch":
				backend.err = status.Error(codes.Aborted, "frame validation head changed")
			case "backend error":
				backend.err = errors.New("validation backend unavailable")
			}
			change := blockChange(common.Hash{2}, 0)
			change.ChangeBatch[0].Direction = remoteproto.Direction_UNWIND
			require.NoError(t, pool.OnNewBlock(ctx, change, frameTxns, TxnSlots{}, TxnSlots{}))
			if outcome == "invalid" {
				require.Empty(t, pool.byHash, "failed restoration must recheck the remaining nonce gap")
				return
			}
			if backend.err != nil {
				restored := pool.byHash[string(frame.IDHash[:])]
				require.NotNil(t, restored, "retryable validation failures must retain unwound frames")
				require.Zero(t, restored.currentSubPool)
				require.Nil(t, restored.TxnSlot.frameValidation)
				require.Empty(t, pool.frameReservations)
				for _, txn := range successors.Txns {
					mt := pool.byHash[string(txn.IDHash[:])]
					require.NotNil(t, mt)
					require.Equal(t, QueuedSubPool, mt.currentSubPool)
				}
				backend.err = nil
				require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{3}, 0), TxnSlots{}, TxnSlots{}, TxnSlots{}))
			}
			restored := pool.byHash[string(frame.IDHash[:])]
			require.NotNil(t, restored)
			require.Equal(t, PendingSubPool, restored.currentSubPool)
			if outcome == "delegated" {
				require.Len(t, pool.byHash, 1)
				reason, ok := pool.discardReasonsLRU.Get(string(successors.Txns[0].IDHash[:]))
				require.True(t, ok)
				require.Equal(t, txpoolcfg.DelegatedTxnLimit, reason)
				return
			}
			for _, txn := range successors.Txns {
				mt := pool.byHash[string(txn.IDHash[:])]
				require.NotNil(t, mt)
				require.Equal(t, PendingSubPool, mt.currentSubPool)
				require.NotZero(t, mt.subPool&IsLocal)
				require.Equal(t, txn.BlobBundles, mt.TxnSlot.BlobBundles)
			}
		})
	}
}

func TestFramePoolUnwindKeepsUnrelatedQueueLimit(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	otherSender := common.Address{2}
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 1, sender, otherSender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	pool.pending.limit, pool.baseFee.limit, pool.queued.limit = 2, 0, 1

	successor := newTestTxnSlot(1, 0, 1, 2, 21_000)
	successor.IDHash[0] = 1
	var txns TxnSlots
	txns.Append(successor, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	backend.onValidate = func() {
		var unrelated TxnSlots
		for nonce := uint64(2); nonce <= 3; nonce++ {
			txn := newTestTxnSlot(nonce, 0, 1, 2, 21_000)
			txn.IDHash[0] = byte(nonce)
			unrelated.Append(txn, otherSender[:], false)
		}
		reasons, err := pool.AddLocalTxns(ctx, unrelated)
		require.NoError(t, err)
		require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.QueuedPoolOverflow}, reasons)
		require.Contains(t, pool.byHash, string(successor.IDHash[:]))
		require.Equal(t, 2, pool.queued.Len(), "restoring chains must not consume the unrelated queue's allowance")
	}
	var unwound TxnSlots
	frame := framePoolSlot(t, sender, 1, 2)
	unwound.Append(frame, sender[:], false)
	change := newBlockChangeForAccounts(common.Hash{2}, 0, sender)
	change.ChangeBatch[0].Direction = remoteproto.Direction_UNWIND
	require.NoError(t, pool.OnNewBlock(ctx, change, unwound, TxnSlots{}, TxnSlots{}))
	require.Equal(t, 2, pool.pending.Len())
	require.Equal(t, 1, pool.queued.Len())
}

func TestFramePoolUnwindKeepsTotalCapacity(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	pool.pending.limit, pool.baseFee.limit, pool.queued.limit = 2, 0, 0
	frame := framePoolSlot(t, sender, 1, 2)
	var frameTxns TxnSlots
	frameTxns.Append(frame, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, frameTxns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 1, sender), TxnSlots{}, TxnSlots{}, frameTxns))

	successor := newTestTxnSlot(1, 0, 1, 2, 21_000)
	successor.IDHash[0] = 1
	var txns TxnSlots
	txns.Append(successor, sender[:], true)
	reasons, err = pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	backend.onValidate = func() {
		var later TxnSlots
		for nonce := uint64(2); nonce <= 3; nonce++ {
			txn := newTestTxnSlot(nonce, 0, 1, 2, 21_000)
			txn.IDHash[0] = byte(nonce)
			later.Append(txn, sender[:], true)
		}
		reasons, err := pool.AddLocalTxns(ctx, later)
		require.NoError(t, err)
		require.Len(t, pool.byHash, 2, "restoring chains still count toward total capacity")
		require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.QueuedPoolOverflow, txpoolcfg.QueuedPoolOverflow}, reasons)
	}
	change := newBlockChangeForAccounts(common.Hash{2}, 0, sender)
	change.ChangeBatch[0].Direction = remoteproto.Direction_UNWIND
	require.NoError(t, pool.OnNewBlock(ctx, change, frameTxns, TxnSlots{}, TxnSlots{}))
	require.Equal(t, 2, pool.pending.Len())
	require.Zero(t, pool.queued.Len())
	for _, txn := range []*TxnSlot{frame, successor} {
		require.Contains(t, pool.byHash, string(txn.IDHash[:]))
	}
}

func TestFramePoolReloadRestoresNonceChain(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	pool.chainID.SetUint64(1)
	pool.ethBackend.(*frameValidationBackend).balance = common.Ether
	frame := framePoolSlot(t, sender, 1, 2)
	frameRlp := frame.Rlp

	wrapped, err := types.DecodeWrappedTransaction(makeWrappedBlobTxnRlpWithCellProofs(t, uint256.NewInt(1), 1))
	require.NoError(t, err)
	wrapper := wrapped.(*types.BlobTxWrapper)
	wrapper.Tx.Nonce = 1
	var encoded bytes.Buffer
	require.NoError(t, wrapper.MarshalBinaryWrapped(&encoded))
	blob := &TxnSlot{}
	parser := NewTxnParseContext(*uint256.NewInt(1))
	parser.WithSender(false)
	_, err = parser.ParseTransaction(encoded.Bytes(), 0, blob, nil, false, true, nil)
	require.NoError(t, err)

	var txns TxnSlots
	txns.Append(frame, sender[:], true)
	txns.Append(blob, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
	require.Equal(t, 2, pool.pending.Len())
	_, err = pool.flushNoFsync(ctx)
	require.NoError(t, err)

	restored, err := New(ctx, make(chan Announcements, 1), pool.poolDB, pool._chainDB,
		pool.cfg, pool._stateCache, pool.chainConfig, nil, nil, func() {}, nil,
		pool.ethBackend, log.New())
	require.NoError(t, err)
	restored.chainID.SetUint64(1)
	require.NoError(t, restored.OnNewBlock(ctx, newBlockChangeForAccounts(pool.stateBlockHash, 0, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.NoError(t, restored.start(ctx))
	for _, txn := range txns.Txns {
		mt := restored.byHash[string(txn.IDHash[:])]
		require.NotNil(t, mt, "transaction type %d with nonce %d was not restored", txn.TxType(), txn.Nonce)
		require.Equal(t, PendingSubPool, mt.currentSubPool)
		require.NotZero(t, mt.subPool&IsLocal)
		require.Equal(t, txn.BlobBundles, mt.TxnSlot.BlobBundles)
		require.Contains(t, restored.senderLastActivity, mt.TxnSlot.SenderID)
	}
	var selected TxnsRlp
	_, err = restored.PeekBest(ctx, 2, &selected, 0)
	require.NoError(t, err)
	require.Equal(t, [][]byte{frameRlp, encoded.Bytes()}, selected.Txns)
}

func TestFramePoolReloadValidationBudgets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, pool, sender := framePoolEnv(t)
		pool.chainID.SetUint64(1)
		backend := pool.ethBackend.(*frameValidationBackend)
		var frames []*TxnSlot
		require.NoError(t, pool.poolDB.Update(ctx, func(tx kv.RwTx) error {
			for _, address := range []common.Address{sender, {2}} {
				frame := framePoolSlot(t, address, 1, 2)
				frames = append(frames, frame)
				if err := tx.Put(kv.PoolTransaction, frame.IDHash[:], append(address[:], frame.Rlp...)); err != nil {
					return err
				}
			}
			return nil
		}))

		pool.ethBackend = &frameValidationFuncBackend{validate: func(ctx context.Context, req *remoteproto.FrameValidationRequest) (*remoteproto.FrameValidationReply, error) {
			// Each validation fits its own budget, but together they exceed one budget.
			select {
			case <-time.After(frameValidationTimeout * 3 / 4):
				return backend.FrameValidation(ctx, req)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}}
		pool.started.Store(false)
		require.NoError(t, pool.start(t.Context()))
		for _, frame := range frames {
			mt := pool.byHash[string(frame.IDHash[:])]
			require.NotNil(t, mt, "other restored frames must not consume this frame's validation budget")
			require.Equal(t, PendingSubPool, mt.currentSubPool)
		}
	})
}

func TestFramePoolRestoredTransactionsReleaseLock(t *testing.T) {
	for _, mode := range []string{"unwind", "reload"} {
		t.Run(mode, func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			pool.chainID.SetUint64(1)
			backend := pool.ethBackend.(*frameValidationBackend)
			backend.onValidate = func() {
				require.True(t, pool.lock.TryLock(), "restored frame simulation must not hold the pool lock")
				pool.lock.Unlock()
			}
			frame := framePoolSlot(t, sender, 1, 2)
			var txns TxnSlots
			txns.Append(frame, sender[:], true)
			if mode == "unwind" {
				require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, sender), txns, TxnSlots{}, TxnSlots{}))
			} else {
				require.NoError(t, pool.poolDB.Update(ctx, func(tx kv.RwTx) error {
					return tx.Put(kv.PoolTransaction, frame.IDHash[:], append(sender[:], frame.Rlp...))
				}))
				pool.started.Store(false)
				require.NoError(t, pool.start(ctx))
			}
			require.Contains(t, pool.byHash, string(frame.IDHash[:]))
			require.Len(t, backend.calls, 1)
		})
	}
}

func TestFramePoolStartupUsesAnnouncedHead(t *testing.T) {
	for _, mode := range []string{"new local transaction", "restored local transaction"} {
		t.Run(mode, func(t *testing.T) {
			chainConfig := chain.AllProtocolChanges.Copy()
			chainConfig.BogotaTime = common.NewUint64(0)
			ctx, pool, poolDB, coreDB, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash, chainConfig)
			pool.chainID.SetUint64(1)
			executed := &types.Header{Number: uint256.Int{20}, Time: 20}
			ahead := &types.Header{Number: uint256.Int{22}, Time: 44}
			executedHead := executed.Hash()
			require.NoError(t, coreDB.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
				for _, header := range []*types.Header{executed, ahead} {
					if err := rawdb.WriteHeader(tx, header); err != nil {
						return err
					}
					if err := rawdb.WriteCanonicalHash(tx, header.Hash(), header.Number.Uint64()); err != nil {
						return err
					}
				}
				rawdb.WriteHeadBlockHash(tx, ahead.Hash())
				if err := rawdb.WriteHeadHeaderHash(tx, ahead.Hash()); err != nil {
					return err
				}
				return stages.SaveStageProgress(tx, stages.Execution, executed.Number.Uint64())
			}))
			reset := newBlockChangeForAccounts(executedHead, 0, sender)
			reset.StateChangesIncomplete = true
			reset.ChangeBatch[0].BlockHeight = executed.Number.Uint64()
			reset.ChangeBatch[0].BlockTime = executed.Time
			require.NoError(t, pool.OnNewBlock(ctx, reset, TxnSlots{}, TxnSlots{}, TxnSlots{}))
			backend := &frameValidationBackend{payer: sender, balance: 1_000_000, valid: true}
			pool.ethBackend = &frameValidationFuncBackend{validate: func(ctx context.Context, req *remoteproto.FrameValidationRequest) (*remoteproto.FrameValidationReply, error) {
				if req.ExpectedBlockHash == nil || gointerfaces.ConvertH256ToHash(req.ExpectedBlockHash) != executedHead {
					return nil, status.Error(codes.Aborted, "frame validation head changed")
				}
				return backend.FrameValidation(ctx, req)
			}}
			frame := framePoolSlot(t, sender, 1, 2)
			if mode == "restored local transaction" {
				require.NoError(t, poolDB.Update(ctx, func(tx kv.RwTx) error {
					if err := tx.Put(kv.PoolTransaction, frame.IDHash[:], append(sender[:], frame.Rlp...)); err != nil {
						return err
					}
					return tx.Put(kv.RecentLocalTransaction, make([]byte, 8), frame.IDHash[:])
				}))
			}
			pool.started.Store(false)
			require.NoError(t, pool.start(ctx))
			require.Equal(t, executedHead, pool.stateBlockHash)
			if mode == "new local transaction" {
				var txns TxnSlots
				txns.Append(frame, sender[:], true)
				reasons, err := pool.AddLocalTxns(ctx, txns)
				require.NoError(t, err)
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
			}
			require.Contains(t, pool.byHash, string(frame.IDHash[:]))
			require.Equal(t, 1, pool.pending.Len())
			require.NotZero(t, pool.byHash[string(frame.IDHash[:])].subPool&IsLocal)
		})
	}
}

func writePoolTransactionRow(t *testing.T, db kv.RwDB, hash common.Hash, sender common.Address, encoded []byte) {
	t.Helper()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.PoolTransaction, hash[:], append(sender[:], encoded...))
	}))
}

func hasPoolTransactionRow(t *testing.T, db kv.RoDB, hash common.Hash) bool {
	t.Helper()
	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	present, err := tx.Has(kv.PoolTransaction, hash[:])
	require.NoError(t, err)
	return present
}

func TestFramePoolReloadDeletesInvalidEncoding(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	pool.chainID.SetUint64(1)
	frame := framePoolSlot(t, sender, 1, 2)
	var fields []rlp.RawValue
	require.NoError(t, rlp.DecodeBytes(frame.Rlp[1:], &fields))
	oldFees, err := rlp.EncodeToBytes([]uint64{1, 2, 3})
	require.NoError(t, err)
	fields[len(fields)-2] = oldFees
	payload, err := rlp.EncodeToBytes(fields)
	require.NoError(t, err)
	encoded := append([]byte{types.FrameTxType}, payload...)
	hash := crypto.Keccak256Hash(encoded)
	writePoolTransactionRow(t, pool.poolDB, hash, sender, encoded)
	pool.started.Store(false)
	require.NoError(t, pool.start(ctx))
	require.Empty(t, pool.byHash)
	_, err = pool.flushNoFsync(ctx)
	require.NoError(t, err)
	require.False(t, hasPoolTransactionRow(t, pool.poolDB, hash), "undecodable rows must not survive every restart")
}

func TestFramePoolReloadDeletesRecentRootTransaction(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	backend.err = status.Error(codes.Unavailable, "validation backend unavailable")
	recentRootVerifier := common.HexToAddress("0x8272D9679689Ea2f307140CdF9002D27dC00Ffff")
	oneRootReference := make([]byte, 72)
	tx := &types.FrameTransaction{
		ChainID:       pool.chainID,
		SenderAddress: sender,
		Frames: []types.Frame{
			{Mode: types.FrameVerify, Target: &recentRootVerifier, Data: oneRootReference, Limits: mdgas.MdGas{Execution: 20_000}},
			{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 100}},
		},
		Fees: types.FrameFees{TipCap: *uint256.NewInt(1)},
	}
	tx.Fees.MaxFee.SetUint64(tx.GetGasLimit())
	frame := framePoolSlotFromTransaction(t, tx)
	writePoolTransactionRow(t, pool.poolDB, frame.IDHash, sender, frame.Rlp)

	pool.started.Store(false)
	require.NoError(t, pool.start(ctx))
	require.Empty(t, backend.calls, "the prefix must be rejected before simulation")
	require.NotContains(t, pool.byHash, string(frame.IDHash[:]))
	require.Empty(t, pool.all.senderIDFrameTxn)
	require.Empty(t, pool.frameReservations)
	_, err := pool.flushNoFsync(ctx)
	require.NoError(t, err)
	require.False(t, hasPoolTransactionRow(t, pool.poolDB, frame.IDHash), "the next restart must not load the rejected transaction again")
}

func TestFramePoolReloadDeletesRejectedRows(t *testing.T) {
	for _, tc := range []struct {
		name          string
		valid         bool
		backendErr    error
		alreadyPooled bool
		wantKept      bool
	}{
		{name: "accepted", valid: true, wantKept: true},
		{name: "rejected by simulation"},
		{name: "backend unavailable", backendErr: errors.New("validation backend unavailable"), wantKept: true},
		{name: "head mismatch", backendErr: status.Error(codes.Aborted, "frame validation head changed"), wantKept: true},
		{name: "deadline", backendErr: context.DeadlineExceeded, wantKept: true},
		{name: "duplicate", valid: true, alreadyPooled: true, wantKept: true},
		{name: "rejected but already pooled", alreadyPooled: true, wantKept: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			pool.chainID.SetUint64(1)
			backend := pool.ethBackend.(*frameValidationBackend)
			frame := framePoolSlot(t, sender, 1, 2)
			if tc.alreadyPooled {
				var txns TxnSlots
				txns.Append(frame, sender[:], true)
				reasons, err := pool.AddLocalTxns(ctx, txns)
				require.NoError(t, err)
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
				_, err = pool.flushNoFsync(ctx)
				require.NoError(t, err)
			} else {
				writePoolTransactionRow(t, pool.poolDB, frame.IDHash, sender, frame.Rlp)
			}
			backend.valid, backend.err = tc.valid, tc.backendErr
			backend.calls = nil

			pool.started.Store(false)
			require.NoError(t, pool.start(ctx))
			if tc.alreadyPooled {
				require.Empty(t, backend.calls)
			} else {
				require.Len(t, backend.calls, 1)
			}
			require.Equal(t, tc.wantKept, pool.byHash[string(frame.IDHash[:])] != nil)
			if tc.wantKept && !tc.alreadyPooled {
				require.Contains(t, pool.senderLastActivity, pool.byHash[string(frame.IDHash[:])].TxnSlot.SenderID)
			}
			if tc.backendErr != nil {
				mt := pool.byHash[string(frame.IDHash[:])]
				require.Zero(t, mt.currentSubPool)
				require.Nil(t, mt.TxnSlot.frameValidation)
				require.Empty(t, pool.frameReservations)
			}
			_, err := pool.flushNoFsync(ctx)
			require.NoError(t, err)
			require.Equal(t, tc.wantKept, hasPoolTransactionRow(t, pool.poolDB, frame.IDHash), "rejected restored rows must be removed on flush")
			if tc.backendErr != nil {
				backend.err, backend.valid = nil, true
				require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0), TxnSlots{}, TxnSlots{}, TxnSlots{}))
				mt := pool.byHash[string(frame.IDHash[:])]
				require.NotNil(t, mt)
				require.Equal(t, PendingSubPool, mt.currentSubPool)
				require.NotNil(t, mt.TxnSlot.frameValidation)
				require.Equal(t, mt.TxnSlot.Txn.(*types.FrameTransaction).Fees.MaxFee, pool.frameReservations[sender].cost)
			}
		})
	}
}

func TestFramePoolReloadDeletesRejectedNonceSuccessor(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	pool.chainID.SetUint64(1)
	frame := framePoolSlot(t, sender, 1, 2)
	ordinary := newTestTxnSlot(1, 0, 1, 2, 1)
	require.NoError(t, pool.poolDB.Update(ctx, func(tx kv.RwTx) error {
		for _, txn := range []*TxnSlot{frame, ordinary} {
			var encoded bytes.Buffer
			if err := txn.Txn.MarshalBinary(&encoded); err != nil {
				return err
			}
			txn.IDHash = txn.Txn.Hash()
			if err := tx.Put(kv.PoolTransaction, txn.IDHash[:], append(sender[:], encoded.Bytes()...)); err != nil {
				return err
			}
		}
		return nil
	}))

	pool.started.Store(false)
	require.NoError(t, pool.start(ctx))
	require.Contains(t, pool.byHash, string(frame.IDHash[:]))
	require.NotContains(t, pool.byHash, string(ordinary.IDHash[:]))
	_, err := pool.flushNoFsync(ctx)
	require.NoError(t, err)
	require.NoError(t, pool.poolDB.View(ctx, func(tx kv.Tx) error {
		for _, txn := range []*TxnSlot{frame, ordinary} {
			persisted, err := tx.Has(kv.PoolTransaction, txn.IDHash[:])
			require.NoError(t, err)
			require.Equal(t, txn == frame, persisted, "transaction type %d", txn.TxType())
		}
		return nil
	}))
}

func TestFramePoolReloadErrorRetainsTransaction(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	pool.chainID.SetUint64(1)
	backend := pool.ethBackend.(*frameValidationBackend)
	frame := framePoolSlot(t, sender, 1, 2)
	require.NoError(t, pool.poolDB.Update(ctx, func(tx kv.RwTx) error {
		return tx.Put(kv.PoolTransaction, frame.IDHash[:], append(sender[:], frame.Rlp...))
	}))
	backend.err = errors.New("validation backend unavailable")
	pool.started.Store(false)
	require.NoError(t, pool.start(ctx))
	require.Contains(t, pool.byHash, string(frame.IDHash[:]))
	require.Zero(t, pool.byHash[string(frame.IDHash[:])].currentSubPool)
	require.NoError(t, pool.poolDB.View(ctx, func(tx kv.Tx) error {
		known, err := pool.IdHashKnown(tx, frame.IDHash[:])
		require.NoError(t, err)
		require.True(t, known, "retained frames must not need to be fetched again")
		return nil
	}))
	backend.err = nil
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Equal(t, PendingSubPool, pool.byHash[string(frame.IDHash[:])].currentSubPool)
	_, err := pool.flushNoFsync(ctx)
	require.NoError(t, err)
	require.NoError(t, pool.poolDB.View(ctx, func(tx kv.Tx) error {
		persisted, err := tx.Has(kv.PoolTransaction, frame.IDHash[:])
		require.NoError(t, err)
		require.True(t, persisted)
		return nil
	}))
}

func TestFramePoolRevalidationQueuesNonceSuccessor(t *testing.T) {
	for _, funding := range []string{"sender", "sponsor"} {
		t.Run(funding, func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			backend := pool.ethBackend.(*frameValidationBackend)
			frameTx := &types.FrameTransaction{
				ChainID: *uint256.NewInt(1), SenderAddress: sender,
				Frames: []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 100}}},
				Fees:   types.FrameFees{TipCap: *uint256.NewInt(1)},
			}
			if funding == "sponsor" {
				backend.payer = common.Address{2}
				frameTx.Frames[0].Flags = types.FrameApproveExecution
				frameTx.Frames = append(frameTx.Frames, types.Frame{Mode: types.FrameVerify, Flags: types.FrameApprovePayment, Target: &backend.payer, Limits: mdgas.MdGas{Execution: 100}})
			}
			frameTx.Fees.MaxFee.SetUint64(2 * frameTx.GetGasLimit())
			frame := &TxnSlot{Txn: frameTx}
			ordinary := newTestTxnSlot(1, 0, 1, 2, 21_000)
			var txns TxnSlots
			for _, txn := range []*TxnSlot{frame, ordinary} {
				var encoded bytes.Buffer
				require.NoError(t, txn.Txn.MarshalBinary(&encoded))
				txn.IDHash, txn.Rlp, txn.Size = txn.Txn.Hash(), encoded.Bytes(), uint32(encoded.Len())
				txns.Append(txn, sender[:], true)
			}
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
			require.Equal(t, 2, pool.pending.Len())

			checkParked := func() {
				require.Zero(t, pool.byHash[string(frame.IDHash[:])].currentSubPool)
				var selected TxnsRlp
				_, err := pool.PeekBest(ctx, 10, &selected, 1)
				require.NoError(t, err)
				require.Empty(t, selected.Txns, "a parked frame cannot supply its successor's account nonce")
				require.Equal(t, QueuedSubPool, pool.byHash[string(ordinary.IDHash[:])].currentSubPool)
			}
			backend.onValidate = checkParked
			backend.err = context.DeadlineExceeded
			change := newBlockChangeForAccounts(common.Hash{1}, 0, backend.payer)
			change.ChangeBatch[0].BlockHeight = 1
			require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
			checkParked()

			backend.err = nil
			change = newBlockChangeForAccounts(common.Hash{2}, 0)
			change.ChangeBatch[0].BlockHeight = 2
			require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
			require.Len(t, backend.calls, 3)
			for _, txn := range txns.Txns {
				require.Equal(t, PendingSubPool, pool.byHash[string(txn.IDHash[:])].currentSubPool)
			}
		})
	}
}

func TestFramePoolRevalidationUnavailableRetriesOnNextBlock(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	frame := framePoolSlot(t, sender, 1, 2)
	ordinarySender := common.Address{2}
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{}, 0, ordinarySender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	ordinary := newTestTxnSlot(0, 0, 1, 2, 21_000)
	ordinary.IDHash[0] = 3
	var txns TxnSlots
	txns.Append(frame, sender[:], true)
	txns.Append(ordinary, ordinarySender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
	require.Equal(t, 2, pool.pending.Len())
	reservation := pool.frameReservations[sender]

	backend.err = context.DeadlineExceeded
	change := newBlockChangeForAccounts(common.Hash{1}, 0, sender)
	change.ChangeBatch[0].BlockHeight = 1
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Equal(t, uint64(1), pool.lastSeenBlock.Load())
	require.Contains(t, pool.byHash, string(frame.IDHash[:]))
	require.Zero(t, pool.byHash[string(frame.IDHash[:])].currentSubPool)
	require.Equal(t, reservation, pool.frameReservations[sender])
	require.Equal(t, PendingSubPool, pool.byHash[string(ordinary.IDHash[:])].currentSubPool)
	require.Equal(t, 1, pool.pending.Len())

	backend.err = nil
	change = newBlockChangeForAccounts(common.Hash{2}, 1)
	change.ChangeBatch[0].BlockHeight = 2
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Len(t, backend.calls, 3, "parked transactions must be retried without another dependency change")
	require.Equal(t, PendingSubPool, pool.byHash[string(frame.IDHash[:])].currentSubPool)
	require.Equal(t, reservation, pool.frameReservations[sender])
	require.Equal(t, 2, pool.pending.Len())
}

func TestFramePoolParkedEvictionPriority(t *testing.T) {
	for _, frameFee := range []uint64{2, 10} {
		t.Run(fmt.Sprintf("frame fee %d", frameFee), func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			backend := pool.ethBackend.(*frameValidationBackend)
			ordinarySender := common.Address{2}
			change := newBlockChangeForAccounts(common.Hash{1}, 0, ordinarySender)
			require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
			pool.pending.limit, pool.baseFee.limit, pool.queued.limit = 1, 0, 0

			frame := framePoolSlot(t, sender, 1, frameFee)
			var frames TxnSlots
			frames.Append(frame, sender[:], false)
			reasons, err := pool.addNewTxns(ctx, frames, nil)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

			backend.err = context.DeadlineExceeded
			change = newBlockChangeForAccounts(common.Hash{2}, 0, sender)
			require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
			require.Zero(t, pool.byHash[string(frame.IDHash[:])].currentSubPool)

			ordinary := newTestTxnSlot(0, 0, 1, 5, 21_000)
			ordinary.IDHash[0] = 1
			var txns TxnSlots
			txns.Append(ordinary, ordinarySender[:], false)
			reasons, err = pool.addNewTxns(ctx, txns, nil)
			require.NoError(t, err)
			require.Len(t, pool.byHash, 1)
			if frameFee > 5 {
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.PendingPoolOverflow}, reasons)
				require.Contains(t, pool.byHash, string(frame.IDHash[:]))
				require.NotContains(t, pool.byHash, string(ordinary.IDHash[:]))
				require.Zero(t, pool.pending.Len())
				require.Equal(t, frame.Txn.(*types.FrameTransaction).Fees.MaxFee, pool.frameReservations[sender].cost)
			} else {
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
				require.NotContains(t, pool.byHash, string(frame.IDHash[:]))
				require.Contains(t, pool.byHash, string(ordinary.IDHash[:]))
				require.Equal(t, 1, pool.pending.Len())
				require.Empty(t, pool.frameReservations)
			}
		})
	}
}

func TestFramePoolParkedCapacity(t *testing.T) {
	ctx, pool, payer := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	pool.pending.limit, pool.baseFee.limit, pool.queued.limit = 1, 1, 1
	capacity := pool.pending.limit + pool.baseFee.limit + pool.queued.limit
	var frames []*TxnSlot
	for i := byte(1); i <= 8; i++ {
		backend.err = nil
		sender := common.Address{100, i}
		frame := framePoolSlot(t, sender, 1, uint64(i)+1)
		frames = append(frames, frame)
		var txns TxnSlots
		txns.Append(frame, sender[:], false)
		reasons, err := pool.addNewTxns(ctx, txns, nil)
		require.NoError(t, err)
		require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
		require.Equal(t, 1, pool.pending.Len())
		require.LessOrEqual(t, len(pool.byHash), capacity)

		backend.err = context.DeadlineExceeded
		change := newBlockChangeForAccounts(common.Hash{i}, 0, payer)
		change.ChangeBatch[0].BlockHeight = uint64(i)
		require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
		require.Zero(t, pool.pending.Len()+pool.baseFee.Len()+pool.queued.Len())
		require.LessOrEqual(t, len(pool.byHash), capacity)
	}

	var reserved uint256.Int
	for i, frame := range frames {
		_, retained := pool.byHash[string(frame.IDHash[:])]
		require.Equal(t, i >= len(frames)-capacity, retained, "retain the highest-fee frames")
		if retained {
			require.Contains(t, pool.all.senderIDFrameTxn, frame.SenderID)
			reserved.Add(&reserved, &frame.Txn.(*types.FrameTransaction).Fees.MaxFee)
		} else {
			require.NotContains(t, pool.all.senderIDFrameTxn, frame.SenderID)
			require.Zero(t, pool.all.count(frame.SenderID))
		}
	}
	require.Len(t, pool.byHash, capacity)
	require.Len(t, pool.all.senderIDFrameTxn, capacity)
	require.Equal(t, reserved, pool.frameReservations[payer].cost)
}

func TestFramePoolParkedCapacityWithOrdinaryOrphan(t *testing.T) {
	for _, name := range []string{"no parked frames", "one parked frame"} {
		t.Run(name, func(t *testing.T) {
			ctx, pool, payer := framePoolEnv(t)
			senders := []common.Address{{2}, {3}, {4}, {5}}
			change := newBlockChangeForAccounts(common.Hash{1}, 0, senders...)
			require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
			pool.pending.limit, pool.baseFee.limit, pool.queued.limit = 1, 1, 1

			orphan := newTestTxnSlot(0, 0, 1, 2, 21_000)
			orphan.IDHash[0] = 1
			var initial TxnSlots
			initial.Append(orphan, senders[0][:], true)
			reasons, err := pool.AddLocalTxns(ctx, initial)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
			// An ordinary txn left in the pool's indexes but outside every sub-pool.
			pool.pending.Remove(pool.byHash[string(orphan.IDHash[:])], "test", pool.logger)
			require.Zero(t, pool.pending.Len())
			require.Contains(t, pool.byHash, string(orphan.IDHash[:]))

			if name == "one parked frame" {
				frame := framePoolSlot(t, payer, 1, 2)
				var frames TxnSlots
				frames.Append(frame, payer[:], true)
				reasons, err = pool.AddLocalTxns(ctx, frames)
				require.NoError(t, err)
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
				pool.ethBackend.(*frameValidationBackend).err = context.DeadlineExceeded
				change = newBlockChangeForAccounts(common.Hash{2}, 0, payer)
				require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
				require.Zero(t, pool.byHash[string(frame.IDHash[:])].currentSubPool)
			}

			var txns TxnSlots
			for i, txn := range []*TxnSlot{
				newTestTxnSlot(0, 0, 1, 2, 21_000),
				newTestTxnSlot(0, 0, 0, 0, 21_000),
				newTestTxnSlot(1, 0, 1, 2, 21_000),
			} {
				txn.IDHash[0] = byte(i + 2)
				txns.Append(txn, senders[i+1][:], true)
			}
			require.NotPanics(t, func() {
				reasons, err = pool.AddLocalTxns(ctx, txns)
			})
			require.NoError(t, err)
			require.Equal(t, 1, pool.pending.Len())
			if name == "one parked frame" {
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.BaseFeePoolOverflow, txpoolcfg.QueuedPoolOverflow}, reasons)
				require.Zero(t, pool.baseFee.Len()+pool.queued.Len())
				require.Len(t, pool.byHash, 3)
				require.Len(t, pool.all.senderIDFrameTxn, 1)
				require.Contains(t, pool.frameReservations, payer)
			} else {
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success, txpoolcfg.Success}, reasons)
				require.Equal(t, 1, pool.baseFee.Len())
				require.Equal(t, 1, pool.queued.Len())
				require.Empty(t, pool.all.senderIDFrameTxn)
				require.Empty(t, pool.frameReservations)
			}
		})
	}
}

func TestFramePoolRevalidationIgnoresReplacedEntry(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	frame := framePoolSlot(t, sender, 1, 2)
	requireLocalFrameResult(t, ctx, pool, frame, txpoolcfg.Success)

	pool.lock.Lock()
	mt := pool.byHash[string(frame.IDHash[:])]
	pool.parkFrameLocked(mt, "test revalidation")
	pool.lock.Unlock()
	ordinary := encodeRemoteTxn(t, newTestTxnSlot(0, 0, 2, 4, 21_000))
	backend.onValidate = func() {
		backend.onValidate = nil
		var replacement TxnSlots
		replacement.Append(ordinary, sender[:], true)
		replacementReasons, addErr := pool.AddLocalTxns(ctx, replacement)
		require.NoError(t, addErr)
		require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, replacementReasons)
	}
	backend.valid = false
	require.NoError(t, pool.revalidateFrames(ctx, []*metaTxn{mt}, pool.stateGeneration, pool.stateBlockHash))
	require.NotContains(t, pool.byHash, string(frame.IDHash[:]))
	require.Contains(t, pool.byHash, string(ordinary.IDHash[:]))

	backend.valid, backend.calls = true, nil
	requireLocalFrameResult(t, ctx, pool, frame, txpoolcfg.NotReplaced)
	require.Equal(t, []common.Hash{common.Hash(frame.IDHash)}, backend.calls)
}

func TestFramePoolRevalidationAllowsResubmission(t *testing.T) {
	for _, tc := range []struct {
		name            string
		simulationValid bool
		payerBalance    uint64
	}{
		{"simulation rejection", false, 1_000_000},
		{"insufficient payer balance", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			backend := pool.ethBackend.(*frameValidationBackend)
			frame := framePoolSlot(t, sender, 1, 2)
			requireLocalFrameResult(t, ctx, pool, frame, txpoolcfg.Success)
			_, err := pool.flushNoFsync(ctx)
			require.NoError(t, err)

			backend.valid, backend.balance = tc.simulationValid, tc.payerBalance
			pool.lock.Lock()
			pending := pool.invalidateFrames(&remoteproto.StateChangeBatch{ChangeBatch: []*remoteproto.StateChange{{Changes: []*remoteproto.AccountChange{{
				Address: gointerfaces.ConvertAddressToH160(sender), Action: remoteproto.Action_STORAGE,
			}}}}})
			generation := pool.stateGeneration
			pool.lock.Unlock()
			require.NoError(t, pool.revalidateFrames(ctx, pending, generation, pool.stateBlockHash))
			require.NotContains(t, pool.byHash, string(frame.IDHash[:]))
			require.Empty(t, pool.frameReservations)
			backend.valid, backend.balance = true, 1_000_000
			if !tc.simulationValid {
				calls := len(backend.calls)
				requireLocalFrameResult(t, ctx, pool, frame, txpoolcfg.InvalidFrame)
				require.Len(t, backend.calls, calls, "the revalidation rejection applies until the head changes")
				require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{1}, 0, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
			}
			require.NoError(t, pool.poolDB.View(ctx, func(tx kv.Tx) error {
				persisted, readErr := tx.Has(kv.PoolTransaction, frame.IDHash[:])
				require.NoError(t, readErr)
				require.True(t, persisted)
				known, readErr := pool.IdHashKnown(tx, frame.IDHash[:])
				require.NoError(t, readErr)
				require.False(t, known)
				return nil
			}))

			resubmitted := framePoolSlot(t, sender, 1, 2)
			requireLocalFrameResult(t, ctx, pool, resubmitted, txpoolcfg.Success)
			require.Contains(t, pool.byHash, string(frame.IDHash[:]))
			require.Equal(t, frame.Txn.(*types.FrameTransaction).Fees.MaxFee, pool.frameReservations[sender].cost)
		})
	}
}

func TestFramePoolIncompleteNotifications(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	backend := pool.ethBackend.(*frameValidationBackend)
	frame := framePoolSlot(t, sender, 1, 2)
	var txns TxnSlots
	txns.Append(frame, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	backend.valid, backend.calls = false, nil
	backend.onValidate = func() {
		require.Zero(t, pool.byHash[string(frame.IDHash[:])].currentSubPool, "park before simulation")
	}
	change := newBlockChangeForAccounts(common.Hash{1}, 0)
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Empty(t, backend.calls)
	require.Contains(t, pool.byHash, string(frame.IDHash[:]))

	change = newBlockChangeForAccounts(common.Hash{2}, 0)
	change.StateChangesIncomplete = true
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Equal(t, []common.Hash{frame.IDHash}, backend.calls)
	require.NotContains(t, pool.byHash, string(frame.IDHash[:]))
	require.Empty(t, pool.frameReservations)
}

func TestFramePoolExpiry(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		deadline               uint64
		blockTime              uint64
		baseFee                uint64
		elapsed                time.Duration
		gnosis                 bool
		expired                bool
		withProof              bool
		verifierChanged        bool
		verifierBalanceChanged bool
	}{
		{name: "before deadline", deadline: 100, blockTime: 87, baseFee: 1},
		{name: "at deadline", deadline: 100, blockTime: 88, baseFee: 1},
		{name: "waiting for base fee", deadline: 100, blockTime: 87, baseFee: 2},
		{name: "expired after proof", deadline: 100, blockTime: 89, baseFee: 1, withProof: true, expired: true},
		{name: "expired", deadline: 100, blockTime: 89, baseFee: 1, expired: true},
		{name: "expired below base fee", deadline: 100, blockTime: 89, baseFee: 2, expired: true},
		{name: "expired zero deadline", baseFee: 1, expired: true},
		{name: "missed slot", deadline: 100, blockTime: 88, elapsed: 101 * time.Second, baseFee: 1, expired: true},
		{name: "short slots at deadline", deadline: 100, blockTime: 95, baseFee: 1, gnosis: true},
		{name: "short slots past deadline", deadline: 100, blockTime: 96, baseFee: 1, gnosis: true, expired: true},
		{name: "verifier code changed", deadline: 100, blockTime: 87, baseFee: 1, verifierChanged: true},
		{name: "verifier balance changed", deadline: 100, blockTime: 87, baseFee: 1, verifierBalanceChanged: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, pool, sender := framePoolEnv(t)
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				now := uint64(time.Now().Unix())
				deadline := tc.deadline
				if deadline != 0 {
					deadline += now
				}
				if tc.gnosis {
					pool.chainConfig.Aura = &chain.AuRaConfig{}
				}
				initial := newBlockChangeForAccounts(common.Hash{1}, 0)
				initial.ChangeBatch[0].BlockTime = now
				initial.PendingBlockBaseFee = tc.baseFee
				require.NoError(t, pool.OnNewBlock(ctx, initial, TxnSlots{}, TxnSlots{}, TxnSlots{}))
				tx := &types.FrameTransaction{
					ChainID: *uint256.NewInt(1), SenderAddress: sender,
					Frames: []types.Frame{
						{Mode: types.FrameVerify, Target: &types.FrameExpiryVerifier, Data: binary.BigEndian.AppendUint64(nil, deadline), Limits: mdgas.MdGas{Execution: 5_000}},
						{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 100}},
					},
					Fees: types.FrameFees{TipCap: *uint256.NewInt(1)},
				}
				if tc.withProof {
					proof := (types.FrameClaim{Verifier: common.Address{9}, Key: common.Hash{1}}).ProofFrame(nil, 5000)
					tx.Frames = append([]types.Frame{proof}, tx.Frames...)
				}
				tx.Fees.MaxFee.SetUint64(tx.GetGasLimit())
				var encoded bytes.Buffer
				require.NoError(t, tx.MarshalBinary(&encoded))
				slot := &TxnSlot{Txn: tx, IDHash: tx.Hash(), Rlp: encoded.Bytes(), Size: uint32(encoded.Len())}
				var txns TxnSlots
				txns.Append(slot, sender[:], true)
				reasons, err := pool.AddLocalTxns(ctx, txns)
				require.NoError(t, err)
				require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
				backend := pool.ethBackend.(*frameValidationBackend)
				require.Len(t, backend.calls, 1)
				backend.calls = nil
				backend.valid = false
				wantPool := PendingSubPool
				if tc.baseFee > 1 {
					wantPool = BaseFeeSubPool
				}
				require.Equal(t, wantPool, pool.byHash[string(slot.IDHash[:])].currentSubPool)

				change := &remoteproto.StateChangeBatch{
					PendingBlockBaseFee: tc.baseFee, BlockGasLimit: 1_000_000,
					ChangeBatch: []*remoteproto.StateChange{{BlockHeight: 1, BlockTime: now + tc.blockTime, BlockHash: gointerfaces.ConvertHashToH256(common.Hash{2})}},
				}
				if tc.verifierChanged {
					change.ChangeBatch[0].Changes = []*remoteproto.AccountChange{{
						Address: gointerfaces.ConvertAddressToH160(types.FrameExpiryVerifier), Action: remoteproto.Action_CODE, Code: []byte{0xfe},
					}}
				}
				if tc.verifierBalanceChanged {
					acc := accounts.NewAccount()
					acc.Balance.SetUint64(1)
					change.ChangeBatch[0].Changes = []*remoteproto.AccountChange{{
						Address: gointerfaces.ConvertAddressToH160(types.FrameExpiryVerifier), Action: remoteproto.Action_UPSERT, Data: accounts.SerialiseV3(&acc),
					}}
				}
				time.Sleep(tc.elapsed)
				require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
				if tc.verifierChanged {
					require.Equal(t, []common.Hash{slot.IDHash}, backend.calls)
				} else {
					require.Empty(t, backend.calls, "the fixed deadline must not require another simulation")
				}
				if tc.expired || tc.verifierChanged {
					require.NotContains(t, pool.byHash, string(slot.IDHash[:]))
					require.Empty(t, pool.frameReservations)
					require.Empty(t, pool.all.senderIDFrameTxn)
					require.Zero(t, pool.pending.Len()+pool.baseFee.Len()+pool.queued.Len())
					reason, ok := pool.discardReasonsLRU.Get(string(slot.IDHash[:]))
					require.True(t, ok)
					require.Equal(t, txpoolcfg.FrameStateChanged, reason)
					return
				}
				require.Contains(t, pool.byHash, string(slot.IDHash[:]))
				require.Equal(t, slot.Txn.(*types.FrameTransaction).Fees.MaxFee, pool.frameReservations[sender].cost)
				require.Equal(t, wantPool, pool.byHash[string(slot.IDHash[:])].currentSubPool)
			})
		})
	}
}

func TestFramePoolCreationNonceChanges(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		minNonce, maxNonce, nonce uint64
		revalidate                bool
	}{
		{"CREATE balance change", 1, 1, 1, false},
		{"CREATE nonce change", 1, 1, 2, true},
		{"CREATE2 nonce change", 0, math.MaxUint64 - 1, 2, false},
		{"CREATE2 nonce exhausted", 0, math.MaxUint64 - 1, math.MaxUint64, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, pool, sender := framePoolEnv(t)
			factory := common.Address{2}
			backend := pool.ethBackend.(*frameValidationBackend)
			backend.dependencies = []*typesproto.H160{gointerfaces.ConvertAddressToH160(factory)}
			backend.creationNonces = []*remoteproto.FrameCreationNonce{{Address: gointerfaces.ConvertAddressToH160(factory), MinNonce: tc.minNonce, MaxNonce: tc.maxNonce}}
			tx := &types.FrameTransaction{
				ChainID: *uint256.NewInt(1), SenderAddress: sender,
				Frames: []types.Frame{
					{Mode: types.FrameDefault, Target: &factory, Limits: mdgas.MdGas{Execution: 10_000, State: 400_000}},
					{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 100}},
				},
				Fees: types.FrameFees{TipCap: *uint256.NewInt(1)},
			}
			tx.Fees.MaxFee.SetUint64(tx.GetGasLimit())
			var encoded bytes.Buffer
			require.NoError(t, tx.MarshalBinary(&encoded))
			slot := &TxnSlot{Txn: tx, IDHash: tx.Hash(), Rlp: encoded.Bytes(), Size: uint32(encoded.Len())}
			var txns TxnSlots
			txns.Append(slot, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
			backend.calls, backend.valid = nil, false
			acc := accounts.NewAccount()
			acc.Nonce = tc.nonce
			acc.Balance.SetUint64(2)
			change := newBlockChangeForAccounts(common.Hash{1}, 0)
			change.ChangeBatch[0].Changes = []*remoteproto.AccountChange{{
				Address: gointerfaces.ConvertAddressToH160(factory), Action: remoteproto.Action_UPSERT, Data: accounts.SerialiseV3(&acc),
			}}
			require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
			if tc.revalidate {
				require.Equal(t, []common.Hash{slot.IDHash}, backend.calls)
				require.NotContains(t, pool.byHash, string(slot.IDHash[:]))
				require.Empty(t, pool.frameReservations)
			} else {
				require.Empty(t, backend.calls)
				require.Contains(t, pool.byHash, string(slot.IDHash[:]))
			}
		})
	}
}

func TestFramePoolReservationsAndReplacement(t *testing.T) {
	chainConfig := chain.AllProtocolChanges.Copy()
	chainConfig.BogotaTime = common.NewUint64(0)
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash, chainConfig)
	backend := &frameValidationBackend{payer: common.Address{9}, balance: 50_000, valid: true}
	pool.ethBackend = backend
	add := func(sender common.Address, tip, fee uint64) txpoolcfg.DiscardReason {
		var txns TxnSlots
		txns.Append(framePoolSlot(t, sender, tip, fee), sender[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txns)
		require.NoError(t, err)
		return reasons[0]
	}
	require.Equal(t, txpoolcfg.Success, add(sender, 1, 2))
	require.Equal(t, txpoolcfg.InsufficientFunds, add(common.Address{2}, 1, 2))
	backend.payer = common.Address{8}
	backend.balance = 100_000
	require.Equal(t, txpoolcfg.Success, add(sender, 2, 4))
	backend.payer = common.Address{9}
	backend.balance = 50_000
	require.Equal(t, txpoolcfg.Success, add(common.Address{2}, 1, 2), "replacement must release the old payer reservation")
}

func TestFramePoolProxyLimit(t *testing.T) {
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = common.NewUint64(0)
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash, config)
	pool.cfg.AccountSlots = 1
	proxy := gointerfaces.ConvertAddressToH160(common.Address{8})
	backend := &frameValidationBackend{payer: common.Address{9}, balance: 1_000_000, valid: true, proxies: []*typesproto.H160{proxy}}
	pool.ethBackend = backend
	add := func(slot *TxnSlot) txpoolcfg.DiscardReason {
		t.Helper()
		addr := slot.Txn.(*types.FrameTransaction).SenderAddress
		var txns TxnSlots
		txns.Append(slot, addr[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txns)
		require.NoError(t, err)
		return reasons[0]
	}
	require.Equal(t, txpoolcfg.Success, add(framePoolSlot(t, sender, 1, 2)))
	secondSender := common.Address{2}
	retry := framePoolSlot(t, secondSender, 1, 2)
	reason := add(retry)
	require.Equal(t, txpoolcfg.FrameProxyLimit, reason)
	require.Equal(t, "frame proxy transaction limit reached", reason.String())
	require.NoError(t, pool.poolDB.View(ctx, func(tx kv.Tx) error {
		known, err := pool.IdHashKnown(tx, retry.IDHash[:])
		require.NoError(t, err)
		require.False(t, known, "peers must be able to announce the rejected frame again")
		return nil
	}))
	require.Equal(t, txpoolcfg.Success, add(framePoolSlot(t, sender, 2, 4)))
	backend.proxies = nil
	require.Equal(t, txpoolcfg.Success, add(framePoolSlot(t, sender, 4, 8)))
	backend.proxies = []*typesproto.H160{proxy}
	require.Equal(t, txpoolcfg.Success, add(retry))

	// The block changes the second sender's validation path to a different proxy.
	nextProxy := gointerfaces.ConvertAddressToH160(common.Address{7})
	backend.proxies = []*typesproto.H160{nextProxy}
	change := newBlockChangeForAccounts(common.Hash{1}, 0, secondSender)
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Equal(t, PendingSubPool, pool.byHash[string(retry.IDHash[:])].currentSubPool)
	require.Equal(t, txpoolcfg.FrameProxyLimit, add(framePoolSlot(t, common.Address{3}, 1, 2)))
	backend.proxies = []*typesproto.H160{proxy}
	occupant := framePoolSlot(t, common.Address{4}, 1, 2)
	require.Equal(t, txpoolcfg.Success, add(occupant))

	// Revalidation against a full proxy drops the moving frame and frees its previous slot.
	change = newBlockChangeForAccounts(common.Hash{2}, 0, secondSender)
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.NotContains(t, pool.byHash, string(retry.IDHash[:]))
	require.Contains(t, pool.byHash, string(occupant.IDHash[:]))
	probe := framePoolSlot(t, common.Address{5}, 1, 2)
	require.Equal(t, txpoolcfg.FrameProxyLimit, add(probe))
	backend.proxies = []*typesproto.H160{nextProxy}
	require.Equal(t, txpoolcfg.Success, add(probe))
}

func TestFramePoolPaymasterLimit(t *testing.T) {
	chainConfig := chain.AllProtocolChanges.Copy()
	chainConfig.BogotaTime = common.NewUint64(0)
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash, chainConfig)
	pool.ethBackend = &frameValidationBackend{payer: common.Address{9}, balance: 1_000_000, paymaster: true, valid: true}
	for i, address := range []common.Address{sender, {2}} {
		var txns TxnSlots
		txns.Append(framePoolSlot(t, address, 1, 2), address[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txns)
		require.NoError(t, err)
		if i == 0 {
			require.Equal(t, txpoolcfg.Success, reasons[0])
		} else {
			require.Equal(t, txpoolcfg.InvalidFrame, reasons[0])
		}
	}
}

func TestFramePoolReplacementNeedsFeeIncrease(t *testing.T) {
	chainConfig := chain.AllProtocolChanges.Copy()
	chainConfig.BogotaTime = common.NewUint64(0)
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash, chainConfig)
	pool.ethBackend = &frameValidationBackend{payer: common.Address{9}, balance: 1_000_000, valid: true}
	first := framePoolSlot(t, sender, 1, 2)
	var txns TxnSlots
	txns.Append(first, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, txpoolcfg.Success, reasons[0])
	replacement := framePoolSlot(t, sender, 2, 2)
	txns.Txns[0] = replacement
	reasons, err = pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, txpoolcfg.NotReplaced, reasons[0])
}

func TestBlobFrameReplacementRequiresBlobPriceBump(t *testing.T) {
	slot := func(tip, maxFee uint64) *TxnSlot {
		return &TxnSlot{Txn: &types.FrameTransaction{
			BlobVersionedHashes: []common.Hash{{1}},
			Fees:                types.FrameFees{TipCap: *uint256.NewInt(tip), MaxFee: *uint256.NewInt(maxFee)},
		}}
	}
	previous := slot(10, 100)
	require.Equal(t, txpoolcfg.ReplaceUnderpriced, validateFrameReplacement(previous, slot(11, 199), 10, 100))
	require.Equal(t, txpoolcfg.Success, validateFrameReplacement(previous, slot(11, 200), 10, 100))
}

func TestMixedBlobReplacement(t *testing.T) {
	hashes := []common.Hash{{1}}
	frame := &TxnSlot{Txn: &types.FrameTransaction{
		Frames:              []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 80_000}}},
		BlobVersionedHashes: hashes,
		Fees:                types.FrameFees{TipCap: uint256.Int{11}, MaxFee: uint256.Int{200 * params.GasPerBlob}},
	}}
	blob := func(tip, feeCap uint64) *TxnSlot {
		slot := newTestBlobTxnSlot(0, 0, tip, feeCap, frame.GetGas())
		tx := slot.Txn.(*types.BlobTx)
		tx.BlobVersionedHashes = hashes
		tx.MaxFeePerBlobGas.SetUint64(feeCap)
		return slot
	}
	pool := &TxPool{cfg: txpoolcfg.DefaultConfig}
	// Each candidate clears both fee bumps if the frame budget is counted twice.
	for _, tc := range []struct {
		name                  string
		previous, replacement *TxnSlot
	}{
		{"blob to frame", blob(10, 100), frame},
		{"frame to blob", frame, blob(22, 1_000)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decision := pool.checkReplacement(tc.replacement, true, newMetaTxn(tc.previous, true, 0), 0)
			require.Equal(t, txpoolcfg.BlobReplacementTypeMismatch, decision.reason)
			require.Equal(t, txpoolproto.ImportResult_INVALID, mapDiscardReasonToProto(decision.reason))
		})
	}
}

func TestFramePoolReplacementIncreasesGasBudget(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	pool.ethBackend.(*frameValidationBackend).balance = common.Ether
	first := framePoolSlot(t, sender, 10, 100)
	var txns TxnSlots
	txns.Append(first, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	replacement := framePoolTransaction(sender, 0, 15, 150)
	intrinsic, _, _, err := replacement.GasLimits()
	require.NoError(t, err)
	replacement.Frames[0].Limits.Execution = 2*first.GetGas() - intrinsic
	txns.Txns[0] = framePoolSlotFromTransaction(t, replacement)
	require.Equal(t, 2*first.GetGas(), txns.Txns[0].GetGas())
	replacementHash, err := types.TransactionHashFromEncoding(txns.Txns[0].Rlp)
	require.NoError(t, err)
	reasons, err = pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	require.Contains(t, pool.byHash, string(replacementHash[:]))
	require.NotContains(t, pool.byHash, string(first.IDHash[:]))
}

func framePoolEnv(t *testing.T) (context.Context, *TxPool, common.Address) {
	t.Helper()
	chainConfig := chain.AllProtocolChanges.Copy()
	chainConfig.BogotaTime = common.NewUint64(0)
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash, chainConfig)
	pool.ethBackend = &frameValidationBackend{payer: sender, balance: 1_000_000, valid: true}
	return ctx, pool, sender
}

// After adoption, the pool evicts the sender's ECDSA transaction and keeps its frame transaction.
func TestFramePoolSenderAdoptsCode(t *testing.T) {
	ctx, pool, sender := framePoolEnv(t)
	frame := framePoolSlot(t, sender, 1, 2)
	ordinary := newTestTxnSlot(1, 0, 1, 2, 21_000)
	ordinary.IDHash[0] = 2
	var txns TxnSlots
	txns.Append(ordinary, sender[:], true)
	txns.Append(frame, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)

	adopted := accounts.NewCode([]byte{0})
	change := newBlockChangeForAccounts(common.Hash{1}, 0, sender)
	account := accounts.Account{Balance: *uint256.NewInt(common.Ether), CodeHash: adopted.Hash}
	announced := change.ChangeBatch[0].Changes[0]
	announced.Action = remoteproto.Action_UPSERT_CODE
	announced.Data = accounts.SerialiseV3(&account)
	announced.Code = adopted.Bytes
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))

	require.NotContains(t, pool.byHash, string(ordinary.IDHash[:]))
	reason, ok := pool.discardReasonsLRU.Get(string(ordinary.IDHash[:]))
	require.True(t, ok)
	require.Equal(t, txpoolcfg.InvalidSender, reason)
	require.Contains(t, pool.byHash, string(frame.IDHash[:]))
}

func TestAddedBlobsOfFrameReplacement(t *testing.T) {
	_, pool, sender := framePoolEnv(t)
	frame := framePoolTransaction(sender, 0, 1, 2)
	pooled := framePoolSlotWithBlob(t, frame)
	pooled.SenderID = 7
	ordinary := makeBlobSlot(1, false)
	ordinary.SenderID, ordinary.Nonce = pooled.SenderID, pooled.Nonce
	require.EqualValues(t, 1, pool.addedBlobs(pooled, senderPenalty{}))

	entry := newMetaTxn(pooled, false, 0)
	pool.all.replaceOrInsert(entry, pool.logger)
	require.Zero(t, pool.addedBlobs(pooled, senderPenalty{}), "replaces the pooled frame")
	require.EqualValues(t, 1, pool.addedBlobs(&ordinary, senderPenalty{}), "only the additional blob counts for a replacement")
	require.EqualValues(t, 1, pool.addedBlobs(pooled, senderPenalty{lowest: entry}), "the penalty already removed the frame from the admission view")
}
