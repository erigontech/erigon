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

package rpc_test

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez"
	"github.com/erigontech/erigon/eez/announce"
	"github.com/erigontech/erigon/eez/compose"
	"github.com/erigontech/erigon/eez/composer"
	"github.com/erigontech/erigon/eez/deriver/derivertest"
	"github.com/erigontech/erigon/eez/follower"
	"github.com/erigontech/erigon/eez/internal/testfixtures"
	"github.com/erigontech/erigon/eez/protocol"
	eezrpc "github.com/erigontech/erigon/eez/rpc"
	"github.com/erigontech/erigon/eez/seqsig"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/types"
	erigonrpc "github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/txnprovider"
)

// TestRender is T-NET-9 on the field set: a 0x76 transaction renders the
// fields of the reference client's SystemTransaction serializer and the
// location fields every transaction has.
func TestRender(t *testing.T) {
	eez.Register()
	tx, err := systemtx.New(protocol.SystemTx{ChainID: 6290, Nonce: 2, To: protocol.EEZL2Address, Value: *uint256.NewInt(3), Input: []byte{1}})
	require.NoError(t, err)
	b, err := json.Marshal(ethapi.NewRPCTransaction(tx, common.Hash{1}, 10, 5, 0, uint256.NewInt(7), nil, 0))
	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(b, &fields))

	keys := make([]string, 0, len(fields))
	for k := range fields {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	require.Equal(t, []string{
		"blockHash", "blockNumber", "blockTimestamp", "chainId", "from", "gas", "gasPrice", "hash", "input",
		"nonce", "r", "s", "to", "transactionIndex", "type", "v", "value",
	}, keys)
	require.Equal(t, "0x76", fields["type"])
	require.Equal(t, "0x1e8480", fields["gas"])
	require.Equal(t, "0x0", fields["gasPrice"])
	require.Equal(t, "0x1892", fields["chainId"])
	require.Equal(t, protocol.SystemAddress, common.HexToAddress(fields["from"].(string)))
}

func renderedKeys(t *testing.T, tx types.Transaction) (map[string]any, []string) {
	t.Helper()
	b, err := json.Marshal(ethapi.NewRPCTransaction(tx, common.Hash{1}, 10, 5, 0, uint256.NewInt(7), nil, 0))
	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(b, &fields))
	keys := make([]string, 0, len(fields))
	for k := range fields {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return fields, keys
}

// TestRenderV01 checks the field sets of types 0x45 and 0x46: those of the
// rollupX v0.1 serializers but sourceHash, blobVersionedHashes and
// authorizationList, and version and blocks.
func TestRenderV01(t *testing.T) {
	eez.Register()
	native, err := systemtx.NewNative(protocol.NativeTx{ChainID: 699169, GasLimit: 1_000, To: protocol.RollupXEEZL2Address, Input: []byte{1}})
	require.NoError(t, err)
	fields, keys := renderedKeys(t, native)
	require.Equal(t, []string{
		"accessList", "blockHash", "blockNumber", "blockTimestamp", "chainId", "from", "gas", "gasPrice", "hash", "input",
		"nonce", "r", "s", "to", "transactionIndex", "type", "v", "value", "yParity",
	}, keys)
	require.Equal(t, "0x45", fields["type"])
	require.Equal(t, "0x3e8", fields["gas"])
	require.Equal(t, "0x0", fields["gasPrice"])
	require.Equal(t, "0x0", fields["yParity"])
	require.Equal(t, protocol.NativeSystemAddress, common.HexToAddress(fields["from"].(string)))

	history, err := systemtx.NewHistory(protocol.HistoryTx{ChainID: 699169, Blocks: []protocol.HistoryBlock{{Number: 1, Hash: common.Hash{1}}}})
	require.NoError(t, err)
	fields, keys = renderedKeys(t, history)
	require.Equal(t, []string{
		"blockHash", "blockNumber", "blockTimestamp", "chainId", "from", "gas", "gasPrice", "hash", "input",
		"nonce", "r", "s", "to", "transactionIndex", "type", "v", "value", "yParity",
	}, keys)
	require.Equal(t, "0x46", fields["type"])
	require.Equal(t, "0x1e8480", fields["gas"])
	require.Equal(t, "0x", fields["input"])
	require.Equal(t, protocol.HistoryAddress, common.HexToAddress(fields["to"].(string)))
}

// TestDecodeBatch decodes the window-84 batch and the span it carries.
func TestDecodeBatch(t *testing.T) {
	w, err := testfixtures.LoadWindow("captured-devnet-window-84")
	require.NoError(t, err)
	b, err := eezrpc.DecodeBatch(w.PostBatch)
	require.NoError(t, err)
	require.Equal(t, []hexutil.Uint64{1}, b.RollupIDs)
	require.Empty(t, b.PayloadError)
	require.Equal(t, hexutil.Uint64(1), b.Payload.RollupID)
	require.Len(t, b.Payload.Blocks, len(w.Blocks))
	post, err := w.OracleHash("window_post_block_hash")
	require.NoError(t, err)
	last := b.Entries[len(b.Entries)-1].RollupUpdates
	require.Equal(t, post, last[len(last)-1].NewRoot)

	_, err = eezrpc.DecodeBatch([]byte{1, 2, 3, 4})
	require.ErrorIs(t, err, protocol.ErrSelector)
}

// TestDecodeBatchRefusesAliases: eez_decodeBatch refuses an input whose
// offsets alias one large proof, and decodes one without its final padding.
func TestDecodeBatchRefusesAliases(t *testing.T) {
	w, err := testfixtures.LoadWindow("captured-devnet-window-84")
	require.NoError(t, err)
	_, err = eezrpc.DecodeBatch(w.PostBatch[:len(w.PostBatch)-31])
	require.NoError(t, err)

	b, err := protocol.DecodePostAndVerifyBatch(w.PostBatch)
	require.NoError(t, err)
	b.Proofs = [][]byte{bytes.Repeat([]byte{0xab}, 64<<10)}
	enc, err := protocol.EncodePostAndVerifyBatch(b)
	require.NoError(t, err)
	// proofs, the tenth field of the batch tuple at 36, has the last tail.
	input, err := testfixtures.AliasLast(enc, 36, 36+9*32, 1024)
	require.NoError(t, err)

	_, err = protocol.DecodePostAndVerifyBatch(input)
	require.NoError(t, err)
	_, err = eezrpc.DecodeBatch(input)
	require.ErrorContains(t, err, "size limit")
}

// TestAPI serves the eez namespace over JSON-RPC for a booted follower.
func TestAPI(t *testing.T) {
	c := derivertest.NewComposer(t)
	b := c.Compose(nil, derivertest.Block{Coinbase: common.Address{1}, Extra: []byte{}, Txs: [][]byte{c.Transfer(common.Address{2}, 1)}})
	l1Block := c.Post(derivertest.Posting{Batch: b}).Header.Number

	api := eezrpc.NewAPI()
	server := erigonrpc.NewServer(1, false, false, true, log.New(), 0)
	require.NoError(t, server.RegisterAPI(api.API()))
	t.Cleanup(server.Stop)
	hs := httptest.NewServer(server)
	t.Cleanup(hs.Close)
	client, err := erigonrpc.DialContext(t.Context(), hs.URL, log.New())
	require.NoError(t, err)
	t.Cleanup(client.Close)

	var status eezrpc.FollowerStatus
	require.ErrorContains(t, client.CallContext(t.Context(), &status, "eez_followerStatus"), eezrpc.ErrNoFollower.Error())

	_, chain := derivertest.NewL2(t)
	cfg := follower.DefaultConfig
	cfg.Dir = t.TempDir()
	f, err := follower.New(c.L1, chain, derivertest.Config(), cfg, log.New())
	require.NoError(t, err)
	require.NoError(t, f.Boot(t.Context()))
	api.Attach(f)

	require.NoError(t, client.CallContext(t.Context(), &status, "eez_followerStatus"))
	require.Equal(t, hexutil.Uint64(1), status.Cursor)
	require.Equal(t, hexutil.Uint64(l1Block), status.LastSettlement.L1Block)

	var s *eezrpc.Settlement
	require.NoError(t, client.CallContext(t.Context(), &s, "eez_settlement", hexutil.Uint64(1)))
	require.Equal(t, status.LastSettlement, s)
	for _, n := range []hexutil.Uint64{0, 2} {
		s = &eezrpc.Settlement{}
		require.NoError(t, client.CallContext(t.Context(), &s, "eez_settlement", n))
		require.Nil(t, s, "block %d", n)
	}

	input, err := protocol.EncodePostAndVerifyBatch(b.Batch)
	require.NoError(t, err)
	var decoded eezrpc.Batch
	require.NoError(t, client.CallContext(t.Context(), &decoded, "eez_decodeBatch", hexutil.Bytes(input)))
	require.Len(t, decoded.Payload.Blocks, 1)
	require.Equal(t, b.Blocks[0].Transactions()[0].Hash(), decoded.Payload.Blocks[0].Transactions[0])
}

// listen serves api through handler, of its server, and returns its URL.
func listen(t *testing.T, api *eezrpc.API, handler func(*erigonrpc.Server) http.Handler) string {
	t.Helper()
	server := erigonrpc.NewServer(1, false, false, true, log.New(), 0)
	require.NoError(t, server.RegisterAPI(api.API()))
	t.Cleanup(server.Stop)
	hs := httptest.NewServer(handler(server))
	t.Cleanup(hs.Close)
	return hs.URL
}

// serve returns a client of api over JSON-RPC.
func serve(t *testing.T, api *eezrpc.API) *erigonrpc.Client {
	t.Helper()
	url := listen(t, api, func(s *erigonrpc.Server) http.Handler { return s })
	client, err := erigonrpc.DialContext(t.Context(), url, log.New())
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return client
}

func followerStatus(t *testing.T, client *erigonrpc.Client) map[string]any {
	t.Helper()
	var raw json.RawMessage
	require.NoError(t, client.CallContext(t.Context(), &raw, "eez_followerStatus"))
	var fields map[string]any
	require.NoError(t, json.Unmarshal(raw, &fields))
	return fields
}

// TestFollowerStatus renders the status of a follower before boot, of an
// L1-only follower, and of one that follows signed heads: the derivation
// fields as before, the sync mode and phase, L1's finalized block and root,
// the devp2p and overlay peers, the latest head of each signing source and
// the head's source, null where there is none.
func TestFollowerStatus(t *testing.T) {
	c := derivertest.NewComposer(t)
	settled := c.Compose(nil, derivertest.Block{Coinbase: common.Address{1}, Extra: []byte{}, Txs: [][]byte{c.Transfer(common.Address{2}, 1)}})
	c.Post(derivertest.Posting{Batch: settled})
	f, err := c.L1.Head(t.Context())
	require.NoError(t, err)
	require.NoError(t, c.L1.Finalize(f.Number))
	unsettled := c.Compose(nil, derivertest.Block{Coinbase: common.Address{3}, Extra: []byte{}, Txs: [][]byte{}}).Blocks[0]

	api := eezrpc.NewAPI()
	client := serve(t, api)
	attach := func(cfg follower.Config) *follower.Follower {
		_, chain := derivertest.NewL2(t)
		cfg.Dir = t.TempDir()
		fl, err := follower.New(c.L1, chain, derivertest.Config(), cfg, log.New())
		require.NoError(t, err)
		api.Attach(fl)
		return fl
	}
	keys := []string{
		"anchor", "cursor", "finalized", "headSource", "l1Finalized", "l1Scanned", "lastSettlement", "overlayPeers",
		"peers", "phase", "safe", "signedHeads", "syncMode",
	}

	attach(follower.DefaultConfig)
	fields := followerStatus(t, client)
	require.Equal(t, keys, slices.Sorted(maps.Keys(fields)))
	require.Equal(t, "booting", fields["phase"])
	require.Equal(t, "l1_only", fields["syncMode"])
	require.Equal(t, "0x0", fields["cursor"])
	for _, k := range []string{"anchor", "lastSettlement", "overlayPeers", "signedHeads", "headSource"} {
		require.Nil(t, fields[k], k)
	}

	require.NoError(t, attach(follower.DefaultConfig).Boot(t.Context()))
	fields = followerStatus(t, client)
	require.Equal(t, keys, slices.Sorted(maps.Keys(fields)))
	require.Equal(t, "0x1", fields["cursor"])
	require.Equal(t, "following", fields["phase"])
	require.Equal(t, map[string]any{
		"l1Block":     hexutil.Uint64(f.Number).String(),
		"l1BlockHash": f.Hash.Hex(),
		"root":        settled.Blocks[0].Hash().Hex(),
		"l2Block":     "0x1",
	}, fields["anchor"])
	require.Equal(t, "0x0", fields["peers"])
	require.Nil(t, fields["overlayPeers"])
	require.Nil(t, fields["signedHeads"])
	require.Equal(t, "derivation", fields["headSource"])

	heads := make(chan *seqsig.VerifiedHead, 1)
	var overlayPeers atomic.Int64
	cfg := follower.DefaultConfig
	cfg.Heads = heads
	cfg.PeerCount = func(context.Context) (uint64, error) { return 3, nil }
	cfg.OverlayPeerCount = func() int { return int(overlayPeers.Load()) }
	fl := attach(cfg)
	require.NoError(t, fl.Boot(t.Context()))
	require.Eventually(t, func() bool { return followerStatus(t, client)["peers"] == "0x3" }, 10*time.Second, time.Millisecond)
	fields = followerStatus(t, client)
	require.Equal(t, "0x0", fields["overlayPeers"])
	require.Equal(t, []any{}, fields["signedHeads"])

	overlayPeers.Store(2)
	signer := common.HexToAddress("0x5e9")
	heads <- &seqsig.VerifiedHead{Signer: signer, Block: unsettled, Head: seqsig.Head{
		RollupID: 1, Number: unsettled.NumberU64(), BlockHash: unsettled.Hash(), ParentHash: unsettled.ParentHash(),
		EpochMs: 1_700_000_000_000, Counter: 7,
	}}
	require.NoError(t, fl.StepOverlay(t.Context()))
	fields = followerStatus(t, client)
	require.Equal(t, keys, slices.Sorted(maps.Keys(fields)))
	require.Equal(t, "0x2", fields["overlayPeers"])
	require.Equal(t, []any{map[string]any{
		"signer":  signer.Hex(),
		"epochMs": "0x18bcfe56800",
		"counter": "0x7",
		"number":  "0x2",
		"hash":    unsettled.Hash().Hex(),
	}}, fields["signedHeads"])
	require.Equal(t, "signed_head", fields["headSource"])
}

// TestUnsafeBlockAnnouncement serves the announcement kept for the canonical
// block at a number, and null for another block, a number without a block, or
// a node that keeps none.
func TestUnsafeBlockAnnouncement(t *testing.T) {
	c := derivertest.NewComposer(t)
	b := c.Compose(nil,
		derivertest.Block{Coinbase: common.Address{1}, Extra: []byte{}, Txs: [][]byte{}},
		derivertest.Block{Coinbase: common.Address{1}, Extra: []byte{}, Txs: [][]byte{}},
	)
	c.Post(derivertest.Posting{Batch: b})

	api := eezrpc.NewAPI()
	client := serve(t, api)
	announcement := func(n uint64) string {
		t.Helper()
		var raw json.RawMessage
		require.NoError(t, client.CallContext(t.Context(), &raw, "eez_getUnsafeBlockAnnouncement", hexutil.Uint64(n)))
		return string(raw)
	}
	require.Equal(t, "null", announcement(1), "no follower")

	_, chain := derivertest.NewL2(t)
	cfg := follower.DefaultConfig
	cfg.Dir = t.TempDir()
	f, err := follower.New(c.L1, chain, derivertest.Config(), cfg, log.New())
	require.NoError(t, err)
	require.NoError(t, f.Boot(t.Context()))
	api.Attach(f)
	require.Equal(t, "null", announcement(1), "no store")

	st, err := announce.Open(t.Context(), t.TempDir(), log.New())
	require.NoError(t, err)
	defer st.Close()
	api.AttachAnnouncements(st)
	require.NoError(t, st.Put(t.Context(), 1, b.Blocks[0].Hash(), []byte{1, 2}))
	require.NoError(t, st.Put(t.Context(), 2, common.Hash{2}, []byte{3}))
	require.Equal(t, `"0x0102"`, announcement(1))
	require.Equal(t, "null", announcement(2), "another block's")
	require.Equal(t, "null", announcement(3), "no block")
}

// TestSettersNotServed: the methods that attach what the API reports on are
// not served, so a caller cannot detach the announcement store.
func TestSettersNotServed(t *testing.T) {
	c := derivertest.NewComposer(t)
	b := c.Compose(nil, derivertest.Block{Coinbase: common.Address{1}, Extra: []byte{}, Txs: [][]byte{}})
	c.Post(derivertest.Posting{Batch: b})
	_, chain := derivertest.NewL2(t)
	cfg := follower.DefaultConfig
	cfg.Dir = t.TempDir()
	f, err := follower.New(c.L1, chain, derivertest.Config(), cfg, log.New())
	require.NoError(t, err)
	require.NoError(t, f.Boot(t.Context()))
	st, err := announce.Open(t.Context(), t.TempDir(), log.New())
	require.NoError(t, err)
	defer st.Close()
	require.NoError(t, st.Put(t.Context(), 1, b.Blocks[0].Hash(), []byte{1}))

	api := eezrpc.NewAPI()
	api.Attach(f)
	api.AttachAnnouncements(st)
	client := serve(t, api)
	for _, method := range []string{"eez_attach", "eez_attachSequencer", "eez_attachWitnesses", "eez_attachAnnouncements", "eez_aPI"} {
		var rerr erigonrpc.Error
		require.ErrorAs(t, client.CallContext(t.Context(), nil, method, nil), &rerr, method)
		require.Equal(t, -32601, rerr.ErrorCode(), method)
	}
	var raw json.RawMessage
	require.NoError(t, client.CallContext(t.Context(), &raw, "eez_getUnsafeBlockAnnouncement", hexutil.Uint64(1)))
	require.Equal(t, `"0x01"`, string(raw), "still attached")
}

// TestServedMethods: every exported method of API is served, but those that
// attach what it reports on.
func TestServedMethods(t *testing.T) {
	iface := eezrpc.NewAPI().API().Iface
	require.NotNil(t, iface)
	setters := []string{"API", "Attach", "AttachAnnouncements", "AttachAttester", "AttachComposer", "AttachEvents", "AttachSequencer", "AttachSettlement", "AttachWitnesses"}
	for m := range reflect.TypeFor[*eezrpc.API]().Methods() {
		_, served := iface.MethodByName(m.Name)
		require.Equal(t, !slices.Contains(setters, m.Name), served, m.Name)
	}
}

type noTxns struct{}

func (noTxns) ProvideTxns(context.Context, ...txnprovider.ProvideOption) ([]types.Transaction, error) {
	return nil, nil
}

// TestSequencerStatus serves eez_sequencerStatus for a sequencer that
// produced a slot.
func TestSequencerStatus(t *testing.T) {
	c := derivertest.NewComposer(t)
	api := eezrpc.NewAPI()
	_, err := api.SequencerStatus(t.Context())
	require.ErrorIs(t, err, eezrpc.ErrNoSequencer)
	_, err = api.ExecutionWitnessByNumber(t.Context(), 1)
	require.ErrorIs(t, err, eezrpc.ErrNoWitnesses)

	_, chain := derivertest.NewL2(t)
	f, err := follower.New(c.L1, chain, derivertest.Config(), follower.DefaultConfig, log.New())
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = f.Run(ctx) }()
	timing := sequencer.Timing{L1: 12 * time.Second, L2: 2 * time.Second, Proof: 4 * time.Second, Slack: 1500 * time.Millisecond}
	s, err := sequencer.New(derivertest.Config(), sequencer.Config{Timing: timing}, f, noTxns{}, log.New())
	require.NoError(t, err)
	genesis, err := chain.HeaderByNumber(t.Context(), 0)
	require.NoError(t, err)
	require.NoError(t, s.Handle(t.Context(), sequencer.SyncSlot{Height: 6, Time: genesis.Time + 12}))
	api.AttachSequencer(s)

	status, err := api.SequencerStatus(t.Context())
	require.NoError(t, err)
	head, err := chain.Head(t.Context())
	require.NoError(t, err)
	want := &eezrpc.SequencerStatus{Live: 3, Future: 2, Sync: 1, SyncHeight: 6, LastProduced: &eezrpc.BlockRef{Number: 6, Hash: head.Hash()}}
	require.Equal(t, want, status)

	settlement := composer.NewSettlement(composer.Config{}, nil, nil, nil, nil, nil, nil, nil, nil, log.New())
	t.Cleanup(settlement.Close)
	api.AttachSettlement(settlement)
	status, err = api.SequencerStatus(t.Context())
	require.NoError(t, err)
	want.Batches = []eezrpc.BatchStatus{}
	require.Equal(t, want, status)
}

// TestComposerStatus serves eez_composerStatus for a composer in the
// sequencer's process and for one linked to it.
func TestComposerStatus(t *testing.T) {
	api := eezrpc.NewAPI()
	client := serve(t, api)
	var raw json.RawMessage
	require.ErrorContains(t, client.CallContext(t.Context(), &raw, "eez_composerStatus"), eezrpc.ErrNoComposer.Error())

	pool := composer.NewHeldPool(nil, log.New())
	require.NoError(t, pool.Push(&composer.Held{Raw: []byte{1}, Hash: common.Hash{1}, Sender: common.Address{1}, Direction: composer.Outbound}, 0))
	c := composer.NewComposer(&composer.Batcher{}, nil, &composer.CrossChain{Pool: pool}, log.New())
	api.AttachComposer(c, nil)
	var status eezrpc.ComposerStatus
	require.NoError(t, client.CallContext(t.Context(), &status, "eez_composerStatus"))
	require.Equal(t, eezrpc.HeldStatus{}, status.Held.Inbound)
	require.Equal(t, hexutil.Uint64(1), status.Held.Outbound.Queued)
	require.NotNil(t, status.Held.Outbound.OldestMs)
	require.Nil(t, status.Link)
	require.Nil(t, status.LastSyncSlot)

	link, err := compose.NewClient("http://127.0.0.1:1", nil, compose.Config{}, common.Address{}, seqsig.Domain{}, "test", log.New())
	require.NoError(t, err)
	t.Cleanup(func() { _ = link.Close() })
	api.AttachComposer(c, link)
	require.NoError(t, client.CallContext(t.Context(), &status, "eez_composerStatus"))
	require.Equal(t, compose.LinkConnecting, status.Link.State)
	require.Equal(t, "127.0.0.1:1", status.Link.Target)
	require.Equal(t, link.Instance().String(), status.Link.Instance)
	require.Equal(t, "test", status.Link.Name)
	require.Nil(t, status.Link.LastTicket)
}
