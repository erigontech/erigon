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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/tests/testforks"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/sentryproto"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

type replySentry struct {
	sentryproto.UnimplementedSentryServer
	requests  []uint64
	penalized chan [64]byte
}

func (s *replySentry) SendMessageById(_ context.Context, req *sentryproto.SendMessageByIdRequest) (*sentryproto.SentPeers, error) {
	id, _, _, err := ParseGetPooledTransactions66(req.Data.Data, 0, nil)
	if err != nil {
		return nil, err
	}
	s.requests = append(s.requests, id)
	return &sentryproto.SentPeers{Peers: []*typesproto.H512{req.PeerId}}, nil
}

func (s *replySentry) PenalizePeer(_ context.Context, req *sentryproto.PenalizePeerRequest) (*emptypb.Empty, error) {
	s.penalized <- gointerfaces.ConvertH512ToHash(req.PeerId)
	return &emptypb.Empty{}, nil
}

type knownReplyTest struct {
	ctx    context.Context
	pool   *TxPool
	db     kv.RwDB
	server *GrpcServer
	signed types.Transaction
	slot   *TxnSlot
}

// newKnownReplyTest signs txn and returns its network encoding.
func newKnownReplyTest(t *testing.T, txn func(*knownReplyTest) types.Transaction) (*knownReplyTest, []byte) {
	ctx, pool, poolDB, _ := newTestPool(t, testforks.Forks["Amsterdam"])
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	require.NoError(t, pool.OnNewBlock(ctx, newBlockChangeForAccounts(common.Hash{}, 0, sender), TxnSlots{}, TxnSlots{}, TxnSlots{}))
	test := &knownReplyTest{ctx: ctx, pool: pool, db: poolDB, server: NewGrpcServer(ctx, pool, poolDB, nil, pool.chainID, pool.logger)}
	test.signed, err = types.SignTx(txn(test), *types.LatestSignerForChainID(&pool.chainID), key)
	require.NoError(t, err)
	var encoded bytes.Buffer
	if wrapper, ok := test.signed.(*types.BlobTxWrapper); ok {
		require.NoError(t, wrapper.MarshalBinaryWrapped(&encoded))
	} else {
		require.NoError(t, test.signed.MarshalBinary(&encoded))
	}
	test.slot = parseWrappedTestSlot(t, pool.chainID, encoded.Bytes())
	return test, encoded.Bytes()
}

func newKnownBlobReplyTest(t *testing.T) (*knownReplyTest, []byte) {
	return newKnownReplyTest(t, func(test *knownReplyTest) types.Transaction {
		return types.MakeV1WrappedBlobTxn(&test.pool.chainID)
	})
}

func newReplyPeer(t *testing.T, id byte) (sentryproto.SentryClient, *replySentry, [64]byte) {
	server := &replySentry{penalized: make(chan [64]byte, 1)}
	client, err := direct.NewSentryClientDirect(direct.ETH68, server)
	require.NoError(t, err)
	return client, server, [64]byte{id}
}

func (k *knownReplyTest) handle(t *testing.T, client sentryproto.SentryClient, peer [64]byte, id sentryproto.MessageId, data []byte) {
	t.Helper()
	require.NoError(t, k.db.View(k.ctx, func(tx kv.Tx) error {
		return k.pool.p2pFetcher.handleInboundMessageWithTx(k.ctx, tx, &sentryproto.InboundMessage{Id: id, Data: data, PeerId: gointerfaces.ConvertHashToH512(peer)}, client)
	}))
}

func (k *knownReplyTest) announce(t *testing.T, client sentryproto.SentryClient, peer [64]byte) {
	t.Helper()
	buf := make([]byte, 128)
	n := encodeAnnouncements([]byte{k.slot.TxType()}, []uint32{k.slot.Size}, k.slot.IDHash[:], buf)
	k.handle(t, client, peer, sentryproto.MessageId_NEW_POOLED_TRANSACTION_HASHES_68, buf[:n])
}

func (k *knownReplyTest) addLocal(t *testing.T, encoded []byte) *TxnSlot {
	t.Helper()
	reply, err := k.server.Add(k.ctx, &txpoolproto.AddRequest{RlpTxs: [][]byte{encoded}})
	require.NoError(t, err)
	require.Equal(t, []txpoolproto.ImportResult{txpoolproto.ImportResult_SUCCESS}, reply.Imported, "%v", reply.Errors)
	return k.pool.byHash[string(k.slot.IDHash[:])].TxnSlot
}

func (k *knownReplyTest) reply(t *testing.T, client sentryproto.SentryClient, peer [64]byte, requestID uint64, encoded []byte) []txpoolcfg.DiscardReason {
	t.Helper()
	k.handle(t, client, peer, sentryproto.MessageId_POOLED_TRANSACTIONS_66, EncodePooledTransactions66([][]byte{encoded}, requestID, nil))
	reasons, err := k.pool.processRemoteBatch(k.ctx)
	require.NoError(t, err)
	return reasons
}

func requirePenalized(t *testing.T, server *replySentry, peer [64]byte) {
	t.Helper()
	select {
	case got := <-server.penalized:
		require.Equal(t, peer, got)
	case <-time.After(10 * time.Second):
		t.Fatal("peer was not penalized")
	}
}

// badBlobProof keeps the commitments, so only the KZG proof check can fail.
func badBlobProof(t *testing.T, signed types.Transaction, encoded []byte) []byte {
	t.Helper()
	blob := signed.(*types.BlobTxWrapper).Blobs[0][:]
	i := bytes.Index(encoded, blob)
	require.Positive(t, i)
	bad := bytes.Clone(encoded)
	bad[i+31] ^= 0x01
	return bad
}

func TestRequestedReplyOfBlobTxnAdmittedInFlight(t *testing.T) {
	for _, tc := range []struct {
		name string
		bad  bool
		want txpoolcfg.DiscardReason
	}{
		{"valid duplicate", false, txpoolcfg.DuplicateHash},
		{"bad proof", true, txpoolcfg.UnmatchedBlobTxExt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test, encoded := newKnownBlobReplyTest(t)
			client, server, peer := newReplyPeer(t, 1)
			test.announce(t, client, peer)
			require.Len(t, server.requests, 1)
			pooled := test.addLocal(t, encoded)

			reply := encoded
			if tc.bad {
				reply = badBlobProof(t, test.signed, encoded)
			}
			require.Equal(t, []txpoolcfg.DiscardReason{tc.want}, test.reply(t, client, peer, server.requests[0], reply))
			if tc.bad {
				requirePenalized(t, server, peer)
			} else {
				require.Empty(t, server.penalized)
			}
			require.Same(t, pooled, test.pool.byHash[string(test.slot.IDHash[:])].TxnSlot)
			require.Len(t, test.pool.byHash, 1)
		})
	}
}

func TestRequestedReplyReusesPooledSidecar(t *testing.T) {
	test, encoded := newKnownBlobReplyTest(t)
	client, server, peer := newReplyPeer(t, 1)
	test.announce(t, client, peer)
	test.addLocal(t, encoded)
	// A KZG check would reject this sidecar, so only reuse lets it pass.
	for _, h := range test.slot.GetBlobHashes()[:1] {
		test.pool.blobs.bundles[h][0].bundle.Blob[31] ^= 0x01
	}
	reasons := test.reply(t, client, peer, server.requests[0], badBlobProof(t, test.signed, encoded))
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.DuplicateHash}, reasons)
	require.Empty(t, server.penalized)
}

func TestUnsolicitedReplyOfKnownBlobTxnIsDropped(t *testing.T) {
	test, encoded := newKnownBlobReplyTest(t)
	client, server, peer := newReplyPeer(t, 1)
	otherClient, otherServer, other := newReplyPeer(t, 2)
	test.announce(t, client, peer)
	test.announce(t, otherClient, other)
	require.Len(t, server.requests, 1)
	require.Empty(t, otherServer.requests)
	test.addLocal(t, encoded)

	require.Empty(t, test.reply(t, otherClient, other, 1, badBlobProof(t, test.signed, encoded)), "an unsolicited copy of a known txn must not reach admission")
	require.Empty(t, otherServer.penalized)
}

func TestRequestedReplyOfKnownNonBlobTxnIsDropped(t *testing.T) {
	test, encoded := newKnownReplyTest(t, func(test *knownReplyTest) types.Transaction {
		txn := newTestTxnSlot(0, 0, 1, 2, 21_000).Txn.(*types.DynamicFeeTransaction)
		txn.ChainID = test.pool.chainID
		return txn
	})
	client, server, peer := newReplyPeer(t, 1)
	test.announce(t, client, peer)
	require.Len(t, server.requests, 1)
	test.addLocal(t, encoded)

	require.Empty(t, test.reply(t, client, peer, server.requests[0], encoded))
	require.Empty(t, server.penalized)
}
