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

package compose

import (
	"context"
	"crypto/tls"
	"net"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/internal/testfixtures"
	"github.com/erigontech/erigon/eez/seqsig"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/execution/types"
)

var testKey, _ = crypto.HexToECDSA("59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d")

// testSequencer is the address of testKey, which signs the test heads.
var testSequencer = crypto.PubkeyToAddress(testKey.PublicKey)

// sealedChain returns n blocks whose bodies match their headers, each the
// parent of the next, from the zero hash.
func sealedChain(n int) []*types.Block {
	var parent common.Hash
	var out []*types.Block
	for i := range n {
		b := types.NewBlock(&types.Header{Number: *uint256.NewInt(uint64(i + 1)), ParentHash: parent, Time: uint64(2 * (i + 1)), GasLimit: testGasLimit}, nil, nil, nil, nil, nil)
		out, parent = append(out, b), b.Hash()
	}
	return out
}

// following is a client following a harness's sequencer.
type following struct {
	*harness
	client   *Client
	heads    chan *seqsig.VerifiedHead
	requests chan Request
	newest   *NewestTicket
	// stop ends Follow, whose return done has.
	stop context.CancelFunc
	done chan error
}

// follow has a client of h subscribe with c, expecting signer's heads.
func follow(t *testing.T, h *harness, c Config, signer common.Address) *following {
	t.Helper()
	return followAt(t, h, "http://"+h.addr, nil, c, signer)
}

// followAt is follow through the listener of h at url, reached under
// tlsConfig.
func followAt(t *testing.T, h *harness, url string, tlsConfig *tls.Config, c Config, signer common.Address) *following {
	t.Helper()
	client, err := NewClient(url, tlsConfig, c, signer, testDomain, "test", log.New())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	f := &following{harness: h, client: client, heads: make(chan *seqsig.VerifiedHead, 8), requests: make(chan Request, 8), newest: NewNewestTicket(), done: make(chan error, 1)}
	var ctx context.Context
	ctx, f.stop = context.WithCancel(t.Context())
	t.Cleanup(f.stop)
	go func() { f.done <- client.Follow(ctx, f.heads, f.requests, f.newest) }()
	return f
}

// signedHarness returns a harness whose sequencer signs its heads with
// testKey.
func signedHarness(t *testing.T) *harness {
	t.Helper()
	h := newHarnessOf(t, testSequencer)
	h.heads.signWith(testKey)
	return h
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("nothing received")
		var zero T
		return zero
	}
}

// TestClientFollowsTheSequencer: a subscribed client hands each head,
// verified, to the follower, puts each ticket in place of the one not
// taken, due by its time left from its arrival, answers through Submit and
// reads the blocks under a head with Blocks.
func TestClientFollowsTheSequencer(t *testing.T) {
	h := signedHarness(t)
	chain := sealedChain(3)
	for _, b := range chain {
		h.blocks[b.Hash()] = b
		h.headers[b.NumberU64()] = b.Header()
	}
	h.heads.sign(chain[0])
	f := follow(t, h, testConfig, testSequencer)
	head := receive(t, f.heads)
	require.Equal(t, chain[0].Hash(), head.Head.BlockHash)
	require.Equal(t, chain[0].Hash(), head.Block.Hash())
	link := f.client.Link()
	require.Equal(t, LinkConnected, link.State)
	require.Equal(t, h.addr, link.Target)
	require.Equal(t, f.client.Instance(), link.Instance)
	require.Nil(t, link.Ticket)
	h.heads.sign(chain[1])
	require.Equal(t, chain[1].Hash(), receive(t, f.heads).Head.BlockHash)

	built := make(chan error, 1)
	issued := time.Now()
	go func() {
		_, err := h.remote.Build(t.Context(), sequencer.Live, chain[1].Header(), chain[1].Time()+2, time.Second)
		built <- err
	}()
	receive(t, f.newest.arrived)
	in := f.newest.peek()
	require.NotNil(t, in)
	require.Equal(t, chain[1].Hash(), common.BytesToHash(in.Ticket.GetParent().GetHash()))
	require.Equal(t, chain[1].Time()+2, in.Ticket.GetTimestamp())
	require.WithinDuration(t, issued.Add(time.Second), in.Deadline, 200*time.Millisecond)
	id := in.Ticket.GetId()
	taken := f.client.Link().Ticket
	require.NotNil(t, taken)
	require.Equal(t, TakenTicket{ID: id, Parent: chain[1].NumberU64(), Timestamp: chain[1].Time() + 2, Kind: "live", Taken: taken.Taken}, *taken)
	reply, err := f.client.Submit(t.Context(), &composepb.Answer{TicketId: &id, SequencerInstance: in.Sequencer[:], Kind: &composepb.Answer_NotReady{NotReady: "test"}})
	require.NoError(t, err)
	require.NotNil(t, reply.GetAccepted())
	require.ErrorIs(t, receive(t, built), sequencer.ErrComposerUnavailable)

	blocks, err := f.client.Blocks(t.Context(), chain[2].Hash(), 3)
	require.NoError(t, err)
	require.Len(t, blocks, 3)
	for i, b := range blocks {
		require.Equal(t, chain[2-i].Hash(), b.Hash())
	}
}

// disposing returns a dispose frame charging nothing for batch b.
func disposing(b byte) *composepb.Frame {
	batch, n := common.Hash{b}, uint64(8)
	return &composepb.Frame{Kind: &composepb.Frame_Dispose{Dispose: &composepb.Dispose{Dispositions: []*composepb.BatchDisposition{
		{BatchId: batch[:], Block: &composepb.BlockRef{Number: &n, Hash: batch[:]}},
	}}}}
}

// TestClientPassesFramesOnInOrder: outcome and dispose frames reach the
// producer in their order.
func TestClientPassesFramesOnInOrder(t *testing.T) {
	h := signedHarness(t)
	chain := sealedChain(1)
	h.heads.sign(chain[0])
	f := follow(t, h, testConfig, testSequencer)
	receive(t, f.heads)
	for b := byte(1); b <= 2; b++ {
		h.remote.sendFrame(f.client.Instance(), 1, disposing(b))
	}
	for b := byte(1); b <= 2; b++ {
		r := receive(t, f.requests)
		require.Equal(t, common.Hash{b}, common.BytesToHash(r.Dispose.GetDispositions()[0].GetBatchId()))
	}
}

// TestClientRefused: a sequencer that refuses the composer's config, or
// welcomes it as another signer's, stops it: no retry fixes either.
func TestClientRefused(t *testing.T) {
	h := signedHarness(t)
	other := testConfig
	other.L2BlockTimeMs++
	f := follow(t, h, other, testSequencer)
	require.ErrorIs(t, receive(t, f.done), ErrRefused)
	require.Equal(t, LinkRefused, f.client.Link().State)
	require.ErrorIs(t, receive(t, follow(t, h, testConfig, common.Address{0xba}).done), ErrRefused)
}

// TestClientRejectsHeadsOfAnotherSigner: a head the sequencer of the link
// did not sign is not followed.
func TestClientRejectsHeadsOfAnotherSigner(t *testing.T) {
	h := signedHarness(t)
	chain := sealedChain(3)
	h.heads.sign(chain[0])
	f := follow(t, h, testConfig, testSequencer)
	require.Equal(t, chain[0].Hash(), receive(t, f.heads).Head.BlockHash)
	other, err := crypto.GenerateKey()
	require.NoError(t, err)
	h.heads.signWith(other)
	h.heads.sign(chain[1])
	select {
	case head := <-f.heads:
		t.Fatalf("followed head %d of another signer", head.Head.Number)
	case <-time.After(200 * time.Millisecond):
	}
	h.heads.signWith(testKey)
	h.heads.sign(chain[2])
	require.Equal(t, chain[2].Hash(), receive(t, f.heads).Head.BlockHash)
}

// TestClientLinkDuringAnOutage: the link is disconnected from the end of a
// subscription through every retry.
func TestClientLinkDuringAnOutage(t *testing.T) {
	h := signedHarness(t)
	client, err := NewClient("http://"+h.addr, nil, testConfig, testSequencer, testDomain, "test", log.New())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	events := testfixtures.CaptureEvents(&client.logger)
	failures := func() int { return len(events.All("eez.composer.sequencer.disconnected")) }
	require.Equal(t, LinkConnecting, client.Link().State)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- client.Follow(ctx, make(chan *seqsig.VerifiedHead, 8), make(chan Request, 8), NewNewestTicket())
	}()
	require.Eventually(t, client.connected, 5*time.Second, 5*time.Millisecond)
	h.grpc.Stop()
	require.Eventually(t, func() bool { return failures() == 1 }, 5*time.Second, time.Millisecond)
	down := client.Link()
	require.Equal(t, LinkDisconnected, down.State)
	require.Eventually(t, func() bool {
		require.Equal(t, down, client.Link())
		return failures() == 3
	}, 5*time.Second, time.Millisecond)
	cancel()
	require.ErrorIs(t, receive(t, done), context.Canceled)
	require.Equal(t, down, client.Link())
}

// TestClientLinkEndsWithFollow: the link of a subscribed client is
// disconnected once Follow has returned.
func TestClientLinkEndsWithFollow(t *testing.T) {
	f := follow(t, signedHarness(t), testConfig, testSequencer)
	require.Eventually(t, f.client.connected, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, uint64(1), f.client.Peers())
	f.stop()
	require.ErrorIs(t, receive(t, f.done), context.Canceled)
	require.Equal(t, LinkDisconnected, f.client.Link().State)
	require.Zero(t, f.client.Peers())
}

// TestClientReconnectsWithinItsRetryBound: after a sequencer outage the
// composer subscribes again within its own retry bound of the sequencer's
// return, not on the connection's slower backoff.
func TestClientReconnectsWithinItsRetryBound(t *testing.T) {
	if testing.Short() {
		t.Skip("a 30 s outage")
	}
	lis, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	require.NoError(t, lis.Close())
	h := signedHarness(t)
	client, err := NewClient("http://"+addr, nil, testConfig, testSequencer, testDomain, "test", log.New())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	go func() {
		_ = client.Follow(ctx, make(chan *seqsig.VerifiedHead, 8), make(chan Request, 8), NewNewestTicket())
	}()
	require.Eventually(t, func() bool { return client.Link().State == LinkDisconnected }, 10*time.Second, 10*time.Millisecond)
	time.Sleep(30 * time.Second)
	back, err := new(net.ListenConfig).Listen(t.Context(), "tcp", addr)
	require.NoError(t, err)
	g := h.server.GRPC(nil)
	go func() { _ = g.Serve(back) }()
	t.Cleanup(g.Stop)
	start := time.Now()
	require.Eventually(t, client.connected, 150*time.Second, 20*time.Millisecond)
	require.LessOrEqual(t, time.Since(start), reconnectMax+time.Second)
}

// TestClientHandsOverAHeadDroppedAtAFullQueue: a head dropped because the
// follower's queue was full is handed over when the sequencer sends it again
// on the next subscription; duplicates are the follower's to drop.
func TestClientHandsOverAHeadDroppedAtAFullQueue(t *testing.T) {
	h := signedHarness(t)
	chain := sealedChain(9)
	h.heads.sign(chain[0])
	f := follow(t, h, testConfig, testSequencer)
	require.Eventually(t, func() bool { return len(f.heads) == 1 }, 5*time.Second, 5*time.Millisecond)
	for i, b := range chain[1:] {
		h.heads.sign(b)
		if i+2 <= cap(f.heads) {
			require.Eventually(t, func() bool { return len(f.heads) == i+2 }, 5*time.Second, 5*time.Millisecond)
		}
	}
	time.Sleep(100 * time.Millisecond)
	for range cap(f.heads) {
		receive(t, f.heads)
	}
	// The sequencer ends the subscription; the composer subscribes again.
	h.remote.mu.Lock()
	h.remote.sessions.get(f.client.Instance()).end("test")
	h.remote.mu.Unlock()
	require.Equal(t, chain[8].Hash(), receive(t, f.heads).Head.BlockHash, "the head dropped at the full queue")
}

// TestClientServesTheBlocksItBuilt: a block this process built and the
// sequencer accepted is served without a request once a head names it.
func TestClientServesTheBlocksItBuilt(t *testing.T) {
	h := signedHarness(t)
	chain := sealedChain(2)
	h.heads.sign(chain[0])
	f := follow(t, h, testConfig, testSequencer)
	receive(t, f.heads)
	require.Equal(t, uint64(1), f.client.Peers())
	f.client.Remember(chain[1])
	blocks, err := f.client.Blocks(t.Context(), chain[1].Hash(), 64)
	require.NoError(t, err)
	require.Equal(t, []*types.Block{chain[1]}, blocks, "the sequencer serves neither")
}

// TestWellFormed: an outcome or dispose frame whose hashes are not 32 bytes
// is malformed: a block hash, a culprit, a disposed batch id, its block or
// transaction.
func TestWellFormed(t *testing.T) {
	id, n := uint64(3), uint64(8)
	hash, short := make([]byte, 32), []byte{0xf}
	rejected := func(block, culprit []byte) Request {
		return Request{Outcome: &composepb.Outcome{
			TicketId: &id, Block: &composepb.BlockRef{Number: &n, Hash: block},
			Kind: &composepb.Outcome_Rejected{Rejected: &composepb.Rejected{Culprit: culprit}},
		}}
	}
	dispose := func(batch, block, tx []byte) Request {
		return Request{Dispose: &composepb.Dispose{Dispositions: []*composepb.BatchDisposition{
			{BatchId: batch, Block: &composepb.BlockRef{Number: &n, Hash: block}, Txs: []*composepb.DisposedTx{{Hash: tx}}},
		}}}
	}
	for _, c := range []struct {
		name    string
		request Request
		ok      bool
	}{
		{"rejected for a culprit", rejected(hash, hash), true},
		{"rejected without a culprit", rejected(hash, nil), true},
		{"disposed", dispose(hash, hash, hash), true},
		{"an outcome without a kind", Request{Outcome: &composepb.Outcome{TicketId: &id, Block: &composepb.BlockRef{Number: &n, Hash: hash}}}, false},
		{"a short block hash", rejected(short, nil), false},
		{"a short culprit", rejected(hash, short), false},
		{"a short disposed batch id", dispose(short, hash, hash), false},
		{"a short disposed block hash", dispose(hash, short, hash), false},
		{"a short disposed transaction", dispose(hash, hash, short), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			if err := wellFormed(c.request); c.ok {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}
