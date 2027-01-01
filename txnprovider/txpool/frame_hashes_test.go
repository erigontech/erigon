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
	"crypto/ecdsa"
	"crypto/rand"
	"slices"
	"sync"
	"testing"
	"time"

	mapset "github.com/deckarep/golang-set/v3"
	"github.com/hashicorp/golang-lru/v2/simplelru"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/txnprovider"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

func hb(h common.Hash) []byte { return h[:] }

// framePoolVariant returns one transaction with a proof for the secp256k1
// protocol verifier. Variants differ only in the proof bytes, so they share the
// transaction hash: both proofs are valid signatures of one message.
func framePoolVariant(t *testing.T, sender common.Address, proof byte) *TxnSlot {
	t.Helper()
	tx := framePoolTransaction(sender, 0, 1, 2)
	signer := crypto.PubkeyToAddress(frameVariantKey.PublicKey)
	key, msg := common.BytesToHash(signer[:]), common.Hash{1}
	sig, err := crypto.Sign(msg[:], frameVariantKey)
	require.NoError(t, err)
	witness := append([]byte{sig[crypto.RecoveryIDOffset]}, sig[:crypto.RecoveryIDOffset]...)
	if proof == otherValidFrameProof {
		witness = otherFrameVariantWitness(t, msg, witness)
	}
	claim := types.FrameClaim{Verifier: types.FrameSecp256k1Verifier, Key: hb(key), Message: hb(msg)}
	tx.Frames = append([]types.Frame{claim.ProofFrame(witness, 7000)}, tx.Frames...)
	tx.Fees.MaxFee.SetUint64(2 * tx.GetGasLimit())
	require.NoError(t, tx.Validate())

	var encoded bytes.Buffer
	require.NoError(t, tx.MarshalBinary(&encoded))
	slot := &TxnSlot{}
	_, err = NewTxnParseContext(tx.ChainID).ParseTransaction(encoded.Bytes(), 0, slot, make([]byte, 20), false, true, nil)
	require.NoError(t, err)
	return slot
}

// otherFrameVariantWitness signs msg with a random nonce, so the result is a
// second valid low-s signature of the same message.
func otherFrameVariantWitness(t *testing.T, msg common.Hash, first []byte) []byte {
	t.Helper()
	order := uint256.MustFromBig(frameVariantKey.Params().N)
	halfOrder := new(uint256.Int).Rsh(order, 1)
	for {
		bigR, bigS, err := ecdsa.Sign(rand.Reader, frameVariantKey, msg[:])
		require.NoError(t, err)
		r, s := uint256.MustFromBig(bigR), uint256.MustFromBig(bigS)
		if s.Gt(halfOrder) {
			s.Sub(order, s)
		}
		witness := make([]byte, 65)
		r.WriteToSlice(witness[1:33])
		s.WriteToSlice(witness[33:])
		for witness[0] = 0; witness[0] < 2; witness[0]++ {
			pub, err := crypto.Ecrecover(msg[:], append(slices.Clone(witness[1:]), witness[0]))
			if err == nil && bytes.Equal(pub, crypto.MarshalPubkeyStd(&frameVariantKey.PublicKey)) && !bytes.Equal(witness, first) {
				return witness
			}
		}
	}
}

var frameVariantKey, _ = crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")

const validFrameProof, otherValidFrameProof = 0xaa, 0xab

// The backend accepts every variant.
func framePoolVariantEnv(t *testing.T) (context.Context, *TxPool, common.Address, *int) {
	t.Helper()
	ctx, pool, sender := framePoolEnv(t)
	pool.started.Store(true)
	simulations := new(int)
	pool.ethBackend = &frameValidationFuncBackend{validate: func(_ context.Context, req *remoteproto.FrameValidationRequest) (*remoteproto.FrameValidationReply, error) {
		*simulations++
		return &remoteproto.FrameValidationReply{
			Valid:        true,
			Payer:        gointerfaces.ConvertAddressToH160(sender),
			PayerBalance: gointerfaces.ConvertUint256IntToH256(frameMaxFee(framePoolVariant(t, sender, validFrameProof))),
		}, nil
	}}
	return ctx, pool, sender, simulations
}

func addRemoteFrame(t *testing.T, ctx context.Context, pool *TxPool, sender common.Address, slot *TxnSlot) {
	t.Helper()
	var txns TxnSlots
	txns.Append(slot, sender[:], false)
	pool.AddRemoteTxns(ctx, txns, nil, nil)
	require.NoError(t, pool.processRemoteTxns(ctx))
	require.Len(t, pool.remoteFrames.ready, 1)
	pool.processRemoteFrame(ctx, <-pool.remoteFrames.ready)
}

func addLocalFrame(t *testing.T, ctx context.Context, pool *TxPool, sender common.Address, slot *TxnSlot) txpoolcfg.DiscardReason {
	t.Helper()
	var txns TxnSlots
	txns.Append(slot, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Len(t, reasons, 1)
	return reasons[0]
}

func idHashKnown(t *testing.T, ctx context.Context, pool *TxPool, slot *TxnSlot) (known bool) {
	t.Helper()
	require.NoError(t, pool.poolDB.View(ctx, func(tx kv.Tx) (err error) {
		known, err = pool.IdHashKnown(tx, slot.IDHash[:])
		return err
	}))
	return known
}

func TestFramePoolIDIsThePayloadHash(t *testing.T) {
	sender := common.Address{1}
	valid, other := framePoolVariant(t, sender, validFrameProof), framePoolVariant(t, sender, otherValidFrameProof)
	require.Equal(t, valid.Txn.Hash(), other.Txn.Hash(), "variants share the transaction hash")
	for _, slot := range []*TxnSlot{valid, other} {
		require.Equal(t, crypto.Keccak256Hash(slot.Rlp), common.Hash(slot.IDHash))
	}
	require.NotEqual(t, valid.IDHash, other.IDHash)
}

func TestFramePoolRejectedVariantDoesNotBlockAValidOne(t *testing.T) {
	ctx, pool, sender, _ := framePoolVariantEnv(t)
	valid, rejected := framePoolVariant(t, sender, validFrameProof), framePoolVariant(t, sender, otherValidFrameProof)
	simulate := pool.ethBackend.(*frameValidationFuncBackend).validate
	pool.ethBackend = &frameValidationFuncBackend{validate: func(ctx context.Context, req *remoteproto.FrameValidationRequest) (*remoteproto.FrameValidationReply, error) {
		reply, err := simulate(ctx, req)
		if err == nil && crypto.Keccak256Hash(req.Transaction) == common.Hash(rejected.IDHash) {
			reply.Valid = false
		}
		return reply, err
	}}

	addRemoteFrame(t, ctx, pool, sender, rejected)
	require.Empty(t, pool.byHash)
	require.True(t, idHashKnown(t, ctx, pool, rejected), "the rejected payload is not fetched again")
	require.False(t, idHashKnown(t, ctx, pool, valid), "a peer's announcement of the valid payload is still fetched")

	addRemoteFrame(t, ctx, pool, sender, valid)
	require.Contains(t, pool.byHash, string(valid.IDHash[:]))
}

func TestFramePoolDropsAVariantOfAValidatedTransaction(t *testing.T) {
	for _, local := range []bool{true, false} {
		name := "remote"
		if local {
			name = "local"
		}
		t.Run(name, func(t *testing.T) {
			ctx, pool, sender, simulations := framePoolVariantEnv(t)
			pooled, variant := framePoolVariant(t, sender, validFrameProof), framePoolVariant(t, sender, otherValidFrameProof)
			require.Equal(t, txpoolcfg.Success, addLocalFrame(t, ctx, pool, sender, pooled))
			require.Equal(t, 1, *simulations)

			if local {
				require.Equal(t, txpoolcfg.DuplicateHash, addLocalFrame(t, ctx, pool, sender, variant))
			} else {
				addRemoteFrame(t, ctx, pool, sender, variant)
			}
			require.Equal(t, 1, *simulations, "the variant is dropped before its proofs are checked")
			require.Contains(t, pool.byHash, string(pooled.IDHash[:]))
			require.NotContains(t, pool.byHash, string(variant.IDHash[:]))
		})
	}

	t.Run("a parked transaction counts", func(t *testing.T) {
		ctx, pool, sender, simulations := framePoolVariantEnv(t)
		pooled, variant := framePoolVariant(t, sender, validFrameProof), framePoolVariant(t, sender, otherValidFrameProof)
		require.Equal(t, txpoolcfg.Success, addLocalFrame(t, ctx, pool, sender, pooled))
		pool.lock.Lock()
		pool.parkFrameLocked(pool.byHash[string(pooled.IDHash[:])], "test")
		pool.lock.Unlock()

		require.Equal(t, txpoolcfg.DuplicateHash, addLocalFrame(t, ctx, pool, sender, variant))
		require.Equal(t, 1, *simulations)
	})

	t.Run("a local copy of the pooled transaction is announced again", func(t *testing.T) {
		ctx, pool, sender, _ := framePoolVariantEnv(t)
		require.Equal(t, txpoolcfg.Success, addLocalFrame(t, ctx, pool, sender, framePoolVariant(t, sender, validFrameProof)))
		require.Len(t, pool.newPendingTxns, 1)
		<-pool.newPendingTxns

		require.Equal(t, txpoolcfg.DuplicateHash, addLocalFrame(t, ctx, pool, sender, framePoolVariant(t, sender, validFrameProof)))
		require.Len(t, pool.newPendingTxns, 1)
	})
}

func TestFramePoolLookupByHash(t *testing.T) {
	ctx, pool, sender, _ := framePoolVariantEnv(t)
	frame := framePoolVariant(t, sender, validFrameProof)
	require.Equal(t, txpoolcfg.Success, addLocalFrame(t, ctx, pool, sender, frame))
	txnHash, payloadHash := frame.Txn.Hash(), common.Hash(frame.IDHash)

	server := NewGrpcServer(ctx, pool, pool.poolDB, nil, *frame.Txn.GetChainID(), log.New())
	rpcLookup := func(hash common.Hash) []byte {
		reply, err := server.Transactions(ctx, &txpoolproto.TransactionsRequest{Hashes: []*typesproto.H256{gointerfaces.ConvertHashToH256(hash)}})
		require.NoError(t, err)
		return reply.RlpTxs[0]
	}
	require.Equal(t, frame.Rlp, rpcLookup(txnHash), "JSON-RPC finds a pending frame transaction by its transaction hash")
	require.Empty(t, rpcLookup(payloadHash))

	p2pLookup := func(hash common.Hash) (rlp []byte) {
		require.NoError(t, pool.poolDB.View(ctx, func(tx kv.Tx) (err error) {
			rlp, err = pool.GetRlp(tx, hash[:])
			return err
		}))
		return rlp
	}
	require.Equal(t, frame.Rlp, p2pLookup(payloadHash), "peers request a frame transaction by its payload hash")
	require.Empty(t, p2pLookup(txnHash))

	pool.lock.Lock()
	mt := pool.byHash[string(frame.IDHash[:])]
	pool.removeFromSubPool(mt, "test")
	pool.discardLocked(mt, txpoolcfg.Mined)
	pool.lock.Unlock()
	require.Empty(t, rpcLookup(txnHash))
	require.Empty(t, pool.framesByTxnHash)
}

// The block builder and the warmup share a set of hashes with the pool. They
// fill it with Hash(), so the pool must use the transaction hash there too.
func TestFramePoolTracksProvidedTransactionsByTransactionHash(t *testing.T) {
	ctx, pool, sender, _ := framePoolVariantEnv(t)
	frame := framePoolVariant(t, sender, validFrameProof)
	require.Equal(t, txpoolcfg.Success, addLocalFrame(t, ctx, pool, sender, frame))

	yielded := mapset.NewSet[[32]byte]()
	provided, err := pool.ProvideTxns(ctx, txnprovider.WithTxnIdsFilter(yielded))
	require.NoError(t, err)
	require.Len(t, provided, 1)
	require.Equal(t, []([32]byte){provided[0].Hash()}, yielded.ToSlice())

	provided, err = pool.ProvideTxns(ctx, txnprovider.WithTxnIdsFilter(yielded))
	require.NoError(t, err)
	require.Empty(t, provided)

	warmed, err := pool.WarmupTxns(ctx, common.Hash{}, 0, 30_000_000, 10, mapset.NewSet[[32]byte](frame.Txn.Hash()))
	require.NoError(t, err)
	require.Empty(t, warmed)
}

// An older binary stored a frame row and its local flag under another ID.
func TestFramePoolMovesAStoredRowToItsIDHash(t *testing.T) {
	ctx, pool, sender, _ := framePoolVariantEnv(t)
	frame := framePoolVariant(t, sender, validFrameProof)
	pool.chainID = *frame.Txn.GetChainID()
	oldKey := common.Hash{0xde, 0xad}
	require.NoError(t, pool.poolDB.Update(ctx, func(tx kv.RwTx) error {
		if err := tx.Put(kv.RecentLocalTransaction, make([]byte, 8), oldKey[:]); err != nil {
			return err
		}
		return tx.Put(kv.PoolTransaction, oldKey[:], append(sender[:], frame.Rlp...))
	}))

	require.NoError(t, pool.poolDB.View(ctx, func(tx kv.Tx) error {
		rlp, err := pool.GetRlpByTxnHash(tx, oldKey)
		require.NoError(t, err)
		require.Empty(t, rlp, "a stored frame row is not served by its row key")
		return nil
	}))

	require.NoError(t, pool.fromDB(ctx))
	restored := pool.byHash[string(frame.IDHash[:])]
	require.NotNil(t, restored)
	require.NotZero(t, restored.subPool&IsLocal, "the local flag follows the row")
	_, err := pool.flush(ctx)
	require.NoError(t, err)

	require.NoError(t, pool.poolDB.View(ctx, func(tx kv.Tx) error {
		row, err := tx.GetOne(kv.PoolTransaction, oldKey[:])
		require.NoError(t, err)
		require.Nil(t, row)
		row, err = tx.GetOne(kv.PoolTransaction, frame.IDHash[:])
		require.NoError(t, err)
		require.Equal(t, append(sender[:], frame.Rlp...), row)
		return nil
	}))
}

func TestFramePoolKeepsStoredRowsItCannotRestore(t *testing.T) {
	ctx, pool, _, _ := framePoolVariantEnv(t)
	var err error
	pool.discardReasonsLRU, err = simplelru.NewLRU[string, txpoolcfg.DiscardReason](1, nil)
	require.NoError(t, err)
	oldKeys := []common.Hash{{0xde, 0xad}, {0xbe, 0xef}}
	for i, oldKey := range oldKeys {
		sender := common.Address{byte(i + 1)}
		frame := framePoolVariant(t, sender, validFrameProof)
		pool.chainID = *frame.Txn.GetChainID()
		require.NoError(t, pool.poolDB.Update(ctx, func(tx kv.RwTx) error {
			return tx.Put(kv.PoolTransaction, oldKey[:], append(sender[:], frame.Rlp...))
		}))
		writeTestSenderState(t, ctx, pool._chainDB.(kv.TemporalRwDB), log.New(), sender, []byte{0, 0, 0}, uint64(i+2))
		pool.auths[AuthAndNonce{sender, frame.Nonce}] = map[*metaTxn]struct{}{{}: {}}
	}

	require.NoError(t, pool.fromDB(ctx))
	require.Empty(t, pool.byHash)
	_, err = pool.flush(ctx)
	require.NoError(t, err)

	require.NoError(t, pool.poolDB.View(ctx, func(tx kv.Tx) error {
		for _, oldKey := range oldKeys {
			row, err := tx.GetOne(kv.PoolTransaction, oldKey[:])
			require.NoError(t, err)
			require.NotNil(t, row)
		}
		return nil
	}))
}

// Both variants pass the first duplicate check before either is pooled.
func TestFramePoolDropsAVariantPooledDuringItsValidation(t *testing.T) {
	ctx, pool, sender, _ := framePoolVariantEnv(t)
	simulate := pool.ethBackend.(*frameValidationFuncBackend).validate
	variantReason := make(chan txpoolcfg.DiscardReason, 1)
	variant := framePoolVariant(t, sender, otherValidFrameProof)
	var first sync.Once
	pool.ethBackend = &frameValidationFuncBackend{validate: func(simulation context.Context, req *remoteproto.FrameValidationRequest) (*remoteproto.FrameValidationReply, error) {
		first.Do(func() {
			go func() {
				var txns TxnSlots
				txns.Append(variant, sender[:], true)
				reasons, err := pool.AddLocalTxns(ctx, txns)
				if err != nil {
					reasons = []txpoolcfg.DiscardReason{txpoolcfg.NotSet}
				}
				variantReason <- reasons[0]
			}()
			time.Sleep(200 * time.Millisecond)
		})
		return simulate(simulation, req)
	}}

	// Either copy may be pooled first: the gate is released before admission.
	reason := addLocalFrame(t, ctx, pool, sender, framePoolVariant(t, sender, validFrameProof))
	require.ElementsMatch(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.DuplicateHash}, []txpoolcfg.DiscardReason{reason, <-variantReason})
}

func TestFramePoolDropsAVariantInTheSameLocalBatch(t *testing.T) {
	ctx, pool, sender, _ := framePoolVariantEnv(t)
	var txns TxnSlots
	txns.Append(framePoolVariant(t, sender, validFrameProof), sender[:], true)
	txns.Append(framePoolVariant(t, sender, otherValidFrameProof), sender[:], true)

	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.DuplicateHash}, reasons)
}

func TestFramePoolDoesNotSimulateAVariantPooledBeforeItsTurn(t *testing.T) {
	ctx, pool, sender, simulations := framePoolVariantEnv(t)
	require.Equal(t, txpoolcfg.Success, addLocalFrame(t, ctx, pool, sender, framePoolVariant(t, sender, validFrameProof)))
	require.Equal(t, 1, *simulations)

	result := pool.simulateFrameResult(ctx, framePoolVariant(t, sender, otherValidFrameProof), pool.stateGeneration, pool.stateBlockHash)
	require.Equal(t, txpoolcfg.DuplicateHash, result.reason)
	require.Equal(t, 1, *simulations)
}

func TestFramePoolDeletesTheStoredRowsOfAFrameItRejects(t *testing.T) {
	ctx, pool, sender, _ := framePoolVariantEnv(t)
	frame := framePoolVariant(t, sender, validFrameProof)
	pool.chainID = *frame.Txn.GetChainID()
	pool.blockGasLimit.Store(1)
	oldKey := common.Hash{0xde, 0xad}
	require.NoError(t, pool.poolDB.Update(ctx, func(tx kv.RwTx) error {
		for _, key := range []common.Hash{oldKey, frame.IDHash} {
			if err := tx.Put(kv.PoolTransaction, key[:], append(sender[:], frame.Rlp...)); err != nil {
				return err
			}
		}
		return nil
	}))

	require.NoError(t, pool.fromDB(ctx))
	require.Empty(t, pool.byHash)
	_, err := pool.flush(ctx)
	require.NoError(t, err)

	require.NoError(t, pool.poolDB.View(ctx, func(tx kv.Tx) error {
		for _, key := range []common.Hash{oldKey, frame.IDHash} {
			row, err := tx.GetOne(kv.PoolTransaction, key[:])
			require.NoError(t, err)
			require.Nil(t, row)
		}
		return nil
	}))
}
