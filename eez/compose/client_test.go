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
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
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
	// done has Follow's return.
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
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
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

// TestClientPassesFramesOnInOrder: outcome and dispose frames reach the
// producer in their order, numbered in the session's numbering.
func TestClientPassesFramesOnInOrder(t *testing.T) {
	h := signedHarness(t)
	chain := sealedChain(1)
	h.heads.sign(chain[0])
	f := follow(t, h, testConfig, testSequencer)
	receive(t, f.heads)
	for range 2 {
		_, ok := h.remote.pushFrame(f.client.Instance(), 1, &composepb.Frame{Kind: &composepb.Frame_Dispose{Dispose: &composepb.Dispose{}}})
		require.True(t, ok)
	}
	for seq := uint64(1); seq <= 2; seq++ {
		r := receive(t, f.requests)
		require.NotNil(t, r.Dispose)
		require.Equal(t, FrameNumber{Sequencer: h.remote.instance, Numbering: 1, Seq: seq}, r.Frame)
	}
}

// TestClientRefused: a sequencer that refuses the composer's config, or
// welcomes it as another signer's, stops it: no retry fixes either.
func TestClientRefused(t *testing.T) {
	h := signedHarness(t)
	other := testConfig
	other.L2BlockTimeMs++
	require.ErrorIs(t, receive(t, follow(t, h, other, testSequencer).done), ErrRefused)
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

// TestFramesPassedOnOnce: each frame reaches the producer once, one sent
// again only to be acknowledged again; a gap or a frame numbered 0 ends the
// subscription; another sequencer process, or a new numbering of the same,
// counts from 1 again and is reported first.
func TestFramesPassedOnOnce(t *testing.T) {
	c := &Client{logger: log.New()}
	requests := make(chan Request, 16)
	var position framePosition
	first, second := Instance{1}, Instance{2}
	require.Empty(t, position.follow(first, 1))
	dispose := func(seq uint64) *composepb.Frame {
		return &composepb.Frame{Seq: &seq, Kind: &composepb.Frame_Dispose{Dispose: &composepb.Dispose{}}}
	}
	take := func(seqs ...uint64) {
		t.Helper()
		for _, seq := range seqs {
			require.NoError(t, c.take(t.Context(), dispose(seq), &position, requests), "frame %d", seq)
		}
	}
	passed := func() []string {
		var out []string
		for {
			select {
			case r := <-requests:
				kind := "taken"
				if r.Resent {
					kind = "resent"
				}
				out = append(out, fmt.Sprint(kind, " ", r.Frame.Seq))
			default:
				return out
			}
		}
	}
	take(1, 2, 1, 2, 3)
	require.Equal(t, []string{"taken 1", "taken 2", "resent 2", "taken 3"}, passed())
	for _, seq := range []uint64{5, 0} {
		require.Error(t, c.take(t.Context(), dispose(seq), &position, requests))
	}
	require.Empty(t, passed())
	require.Empty(t, position.follow(first, 1), "the same numbering goes on")
	take(2, 3, 4)
	require.Equal(t, []string{"resent 3", "taken 4"}, passed())
	require.Contains(t, position.follow(second, 1), "took the place of")
	take(1)
	require.Equal(t, []string{"taken 1"}, passed())
	require.Contains(t, position.follow(second, 3), "afresh in numbering 3")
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
	time.Sleep(30 * time.Second)
	back, err := new(net.ListenConfig).Listen(t.Context(), "tcp", addr)
	require.NoError(t, err)
	g := h.server.GRPC(nil)
	go func() { _ = g.Serve(back) }()
	t.Cleanup(g.Stop)
	start := time.Now()
	require.Eventually(t, client.welcomed.Load, 150*time.Second, 20*time.Millisecond)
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
	h.remote.notify()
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

// TestClientSkipsMalformedFrames: an outcome or dispose frame whose hashes
// are not 32 bytes is skipped, counted as taken, never passed on: a staged
// batch id, a block hash, a culprit, a disposed batch id or transaction.
func TestClientSkipsMalformedFrames(t *testing.T) {
	c := &Client{logger: log.New()}
	id, n := uint64(3), uint64(8)
	hash, short := make([]byte, 32), []byte{0xf}
	outcome := func(block []byte, kind any) *composepb.Frame {
		o := &composepb.Outcome{TicketId: &id, Block: &composepb.BlockRef{Number: &n, Hash: block}}
		switch k := kind.(type) {
		case *composepb.Outcome_Staged:
			o.Kind = k
		case *composepb.Outcome_Rejected:
			o.Kind = k
		}
		return &composepb.Frame{Kind: &composepb.Frame_Outcome{Outcome: o}}
	}
	dispose := func(batch, tx []byte) *composepb.Frame {
		return &composepb.Frame{Kind: &composepb.Frame_Dispose{Dispose: &composepb.Dispose{Dispositions: []*composepb.BatchDisposition{
			{BatchId: batch, Txs: []*composepb.DisposedTx{{Hash: tx}}},
		}}}}
	}
	for _, c2 := range []struct {
		name  string
		frame *composepb.Frame
		ok    bool
	}{
		{"staged", outcome(hash, &composepb.Outcome_Staged{Staged: hash}), true},
		{"rejected without a culprit", outcome(hash, &composepb.Outcome_Rejected{Rejected: &composepb.Rejected{}}), true},
		{"disposed", dispose(hash, hash), true},
		{"a short staged batch id", outcome(hash, &composepb.Outcome_Staged{Staged: short}), false},
		{"a short block hash", outcome(short, &composepb.Outcome_Staged{Staged: hash}), false},
		{"a short culprit", outcome(hash, &composepb.Outcome_Rejected{Rejected: &composepb.Rejected{Culprit: short}}), false},
		{"a short disposed batch id", dispose(short, hash), false},
		{"a short disposed transaction", dispose(hash, short), false},
	} {
		t.Run(c2.name, func(t *testing.T) {
			requests := make(chan Request, 1)
			var position framePosition
			position.follow(Instance{1}, 1)
			seq := uint64(1)
			c2.frame.Seq = &seq
			require.NoError(t, c.take(t.Context(), c2.frame, &position, requests))
			require.Equal(t, uint64(1), position.through, "taken")
			require.Len(t, requests, map[bool]int{true: 1, false: 0}[c2.ok])
		})
	}
}
