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
	"bytes"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

// testComposer is a composer process subscribed through the harness.
type testComposer struct {
	h       *harness
	secret  []byte
	stream  grpc.ServerStreamingClient[composepb.Frame]
	welcome *composepb.Welcome
}

// composer subscribes composer process b, past its welcome.
func (h *harness) composer(t *testing.T, b byte) *testComposer {
	t.Helper()
	c := &testComposer{h: h, secret: secretOf(b), stream: h.subscribe(t, testConfig, secretOf(b))}
	c.welcome = next(t, c.stream).GetWelcome()
	require.NotNil(t, c.welcome)
	return c
}

// ticket returns the next ticket the composer gets.
func (c *testComposer) ticket(t *testing.T) *composepb.Ticket {
	t.Helper()
	for {
		if tk := next(t, c.stream).GetTicket(); tk != nil {
			return tk
		}
	}
}

// submit answers ticket with a.
func (c *testComposer) submit(t *testing.T, ticket *composepb.Ticket, a *composepb.Answer) *composepb.SubmitReply {
	t.Helper()
	id := ticket.GetId()
	a.TicketId, a.SequencerInstance, a.Secret = &id, c.welcome.GetInstance(), c.secret
	reply, err := c.h.client.Submit(t.Context(), a)
	require.NoError(t, err)
	return reply
}

// answerBlock answers ticket with b.
func (c *testComposer) answerBlock(t *testing.T, ticket *composepb.Ticket, b *types.Block) *composepb.SubmitReply {
	t.Helper()
	enc, err := rlp.EncodeToBytes(b)
	require.NoError(t, err)
	return c.submit(t, ticket, &composepb.Answer{Kind: &composepb.Answer_Block{Block: enc}})
}

// child returns a block on parent that follows the header rule, claiming
// gasUsed.
func child(parent *types.Block, gasUsed uint64, coinbase byte, txs ...types.Transaction) *types.Block {
	in := inputs(parent.Header())
	return types.NewBlock(&types.Header{
		Number: *uint256.NewInt(in.Number), ParentHash: in.ParentHash, Time: in.Time, GasLimit: in.GasLimit, GasUsed: gasUsed,
		Coinbase: common.Address{coinbase},
	}, txs, nil, nil, nil, nil)
}

// built is a Build's result.
type built struct {
	block *types.Block
	err   error
}

// build runs Build for the Live child of parent in the background.
func (h *harness) build(t *testing.T, parent *types.Block, within time.Duration) <-chan built {
	t.Helper()
	out := make(chan built, 1)
	go func() {
		b, err := h.remote.Build(t.Context(), sequencer.Live, parent.Header(), parent.Time()+2, within)
		out <- built{b, err}
	}()
	return out
}

func wait(t *testing.T, done <-chan built) built {
	t.Helper()
	select {
	case b := <-done:
		return b
	case <-time.After(5 * time.Second):
		t.Fatal("Build did not return")
		return built{}
	}
}

// TestRank: established composers' blocks rank first, then newly joined
// ones', then struck ones', whatever their gas; within a standing the most
// gas ranks first, then the earlier answer. Ported from eez-rollup0
// crates/eez-compose-rpc/src/selection.rs at 4e99732.
func TestRank(t *testing.T) {
	answers := []received{
		{composer: instance(5), arrival: 0, gasUsed: 900},
		{composer: instance(4), arrival: 1, gasUsed: 600},
		{composer: instance(3), arrival: 4, gasUsed: 300},
		{composer: instance(2), arrival: 3, gasUsed: 300},
		{composer: instance(1), arrival: 2, gasUsed: 400},
	}
	rank(answers, func(i Instance) Standing {
		switch i[0] {
		case 5:
			return Struck
		case 4:
			return NewlyJoined
		}
		return Established
	})
	var order []byte
	for _, a := range answers {
		order = append(order, a.composer[0])
	}
	require.Equal(t, []byte{1, 2, 3, 4, 5}, order)
}

// TestBuildTakesTheBestBlock: every connected composer gets the ticket after
// its parent's head; the ticket closes once each answered, and the block
// claiming the most gas is imported first and taken.
func TestBuildTakesTheBestBlock(t *testing.T) { overEachTransport(t, testBuildTakesTheBestBlock) }

func testBuildTakesTheBestBlock(t *testing.T, h *harness) {
	parent := testChain(1)[0]
	h.heads.sign(parent)
	a, b := h.composer(t, 1), h.composer(t, 2)
	done := h.build(t, parent, 0)
	light, heavy := child(parent, 100, 0xa), child(parent, 900, 0xb)
	tk := a.ticket(t)
	require.Equal(t, parent.Hash(), common.BytesToHash(tk.GetParent().GetHash()))
	require.NotNil(t, tk.GetLive())
	require.NotNil(t, a.answerBlock(t, tk, light).GetAccepted())
	require.NotNil(t, b.answerBlock(t, b.ticket(t), heavy).GetAccepted())
	got := wait(t, done)
	require.NoError(t, got.err)
	require.Equal(t, heavy.Hash(), got.block.Hash())
	require.Equal(t, []common.Hash{heavy.Hash()}, h.imported)
}

// TestBuildStrikesARefusedBlock: a block the node refuses strikes its
// composer, whose blocks then rank last, and the next block is taken.
func TestBuildStrikesARefusedBlock(t *testing.T) { overEachTransport(t, testBuildStrikesARefusedBlock) }

func testBuildStrikesARefusedBlock(t *testing.T, h *harness) {
	parent := testChain(1)[0]
	h.heads.sign(parent)
	a, b := h.composer(t, 1), h.composer(t, 2)
	// Established, so that the strike is what ranks a last.
	h.remote.mu.Lock()
	h.remote.lastTicket = NewlyJoinedTickets
	h.remote.mu.Unlock()
	bad, good := child(parent, 900, 0xa), child(parent, 100, 0xb)
	h.rejected[bad.Hash()] = true
	done := h.build(t, parent, 0)
	a.answerBlock(t, a.ticket(t), bad)
	b.answerBlock(t, b.ticket(t), good)
	got := wait(t, done)
	require.NoError(t, got.err)
	require.Equal(t, good.Hash(), got.block.Hash())
	require.Equal(t, []common.Hash{bad.Hash(), good.Hash()}, h.imported)
	h.remote.mu.Lock()
	defer h.remote.mu.Unlock()
	require.Equal(t, Struck, h.remote.sessions.standing(InstanceOf(a.secret), h.remote.lastTicket+1))
	require.Equal(t, Established, h.remote.sessions.standing(InstanceOf(b.secret), h.remote.lastTicket+1))
}

// TestBuildUnavailable: with no composer connected, or none giving a block,
// Build fails ErrComposerUnavailable naming why.
func TestBuildUnavailable(t *testing.T) { overEachTransport(t, testBuildUnavailable) }

func testBuildUnavailable(t *testing.T, h *harness) {
	parent := testChain(1)[0]
	h.heads.sign(parent)
	got := wait(t, h.build(t, parent, 0))
	require.ErrorIs(t, got.err, sequencer.ErrComposerUnavailable)
	require.ErrorContains(t, got.err, "no composer is connected")

	c := h.composer(t, 1)
	done := h.build(t, parent, 0)
	require.NotNil(t, c.submit(t, c.ticket(t), &composepb.Answer{Kind: &composepb.Answer_NotReady{NotReady: "still syncing"}}).GetAccepted())
	got = wait(t, done)
	require.ErrorIs(t, got.err, sequencer.ErrComposerUnavailable)
	require.ErrorContains(t, got.err, "not ready: still syncing")

	done = h.build(t, parent, 100*time.Millisecond)
	c.ticket(t)
	got = wait(t, done)
	require.ErrorContains(t, got.err, "no answer within 100 ms")
}

// TestSubmitRefuses: an answer for another sequencer process, from no
// session, to no ticket, a second one, or a block off the header rule, with
// a system transaction, a transaction the sequencer refuses or that does not
// decode, or of another kind than the ticket's, is refused and never taken.
func TestSubmitRefuses(t *testing.T) {
	systemtx.Register()
	h := newHarness(t)
	parent := testChain(1)[0]
	h.heads.sign(parent)
	c := h.composer(t, 1)
	done := h.build(t, parent, time.Second)
	tk := c.ticket(t)
	refused := func(want composepb.SubmitRefusal, reply *composepb.SubmitReply) {
		t.Helper()
		require.Equal(t, want, reply.GetRefused(), reply.GetDetail())
	}
	nothing := &composepb.Answer{Kind: &composepb.Answer_Nothing{Nothing: &composepb.Unit{}}}
	refused(composepb.SubmitRefusal_SUBMIT_REFUSAL_INVALID, c.submit(t, tk, nothing))

	other := *c
	other.welcome = &composepb.Welcome{Instance: make([]byte, 16)}
	refused(composepb.SubmitRefusal_SUBMIT_REFUSAL_WRONG_SEQUENCER, other.answerBlock(t, tk, child(parent, 1, 1)))
	stranger := *c
	stranger.secret = secretOf(9)
	refused(composepb.SubmitRefusal_SUBMIT_REFUSAL_UNKNOWN_SESSION, stranger.answerBlock(t, tk, child(parent, 1, 1)))
	unknown := &composepb.Ticket{Id: new(uint64)}
	*unknown.Id = 99
	refused(composepb.SubmitRefusal_SUBMIT_REFUSAL_UNKNOWN_TICKET, c.answerBlock(t, unknown, child(parent, 1, 1)))
	refused(composepb.SubmitRefusal_SUBMIT_REFUSAL_DUPLICATE, c.answerBlock(t, tk, child(parent, 1, 1)))
	got := wait(t, done)
	require.ErrorContains(t, got.err, "does not fit a live ticket")

	for _, row := range []struct {
		name  string
		block func() *types.Block
		enc   []byte
		want  composepb.SubmitRefusal
		in    string
	}{
		{name: "undecodable", enc: []byte{0xc1}, want: composepb.SubmitRefusal_SUBMIT_REFUSAL_MALFORMED},
		{name: "another timestamp", want: composepb.SubmitRefusal_SUBMIT_REFUSAL_INVALID, in: "timestamp", block: func() *types.Block {
			b := child(parent, 1, 1)
			h := b.Header()
			h.Time++
			return types.NewBlock(h, nil, nil, nil, nil, nil)
		}},
		{name: "a system transaction", want: composepb.SubmitRefusal_SUBMIT_REFUSAL_INVALID, in: "system transaction", block: func() *types.Block {
			tx, err := systemtx.New(protocol.SystemTx{ChainID: 2, To: protocol.EEZL2Address})
			require.NoError(t, err)
			return child(parent, 1, 1, tx)
		}},
		{name: "a refused transaction", want: composepb.SubmitRefusal_SUBMIT_REFUSAL_REFUSED_TXS, in: "refuses", block: func() *types.Block {
			tx := types.NewTransaction(0, common.Address{1}, uint256.NewInt(1), 21_000, uint256.NewInt(1), nil)
			h.mu.Lock()
			h.refused[tx.Hash()] = true
			h.mu.Unlock()
			return child(parent, 1, 1, tx)
		}},
	} {
		done := h.build(t, parent, time.Second)
		tk := c.ticket(t)
		var reply *composepb.SubmitReply
		if row.block != nil {
			b := row.block()
			reply = c.answerBlock(t, tk, b)
			if row.want == composepb.SubmitRefusal_SUBMIT_REFUSAL_REFUSED_TXS {
				hash := b.Transactions()[0].Hash()
				require.Equal(t, [][]byte{hash[:]}, reply.GetRefusedTxs())
			}
		} else {
			reply = c.submit(t, tk, &composepb.Answer{Kind: &composepb.Answer_Block{Block: row.enc}})
		}
		refused(row.want, reply)
		require.Contains(t, reply.GetDetail(), row.in, row.name)
		got := wait(t, done)
		require.ErrorIs(t, got.err, sequencer.ErrComposerUnavailable, row.name)
	}
	require.Empty(t, h.imported)
}

// TestSubmitRefusesABlockOverTheDABudget: a block whose transactions take
// more DA bytes than a block may, over which its slot could not settle in
// one batch, is refused.
func TestSubmitRefusesABlockOverTheDABudget(t *testing.T) {
	overEachTransport(t, testSubmitRefusesABlockOverTheDABudget)
}

func testSubmitRefusesABlockOverTheDABudget(t *testing.T, h *harness) {
	parent := testChain(1)[0]
	h.heads.sign(parent)
	c := h.composer(t, 1)
	budget := sequencer.DABudget(6, sequencer.MaxBatchGas)
	big := types.NewTransaction(0, common.Address{1}, uint256.NewInt(1), testGasLimit, uint256.NewInt(1), bytes.Repeat([]byte{1}, budget))
	done := h.build(t, parent, time.Second)
	reply := c.answerBlock(t, c.ticket(t), child(parent, 1, 1, big))
	require.Equal(t, composepb.SubmitRefusal_SUBMIT_REFUSAL_INVALID, reply.GetRefused())
	require.Contains(t, reply.GetDetail(), "DA bytes")
	require.ErrorIs(t, wait(t, done).err, sequencer.ErrComposerUnavailable)
}

// TestOversizedBlockRefused: a block over the size one may have is refused,
// plain or rich.
func TestOversizedBlockRefused(t *testing.T) { overEachTransport(t, testOversizedBlockRefused) }

func testOversizedBlockRefused(t *testing.T, h *harness) {
	parent := testChain(1)[0]
	h.heads.sign(parent)
	c := h.composer(t, 1)
	header := child(parent, 1, 1).Header()
	header.Extra = make([]byte, params.MaxRlpBlockSize)
	big := types.NewBlockWithHeader(header, nil)
	done := h.build(t, parent, 10*time.Second)
	replies := []*composepb.SubmitReply{c.answerBlock(t, c.ticket(t), big)}
	require.ErrorIs(t, wait(t, done).err, sequencer.ErrComposerUnavailable)

	enc, err := rlp.EncodeToBytes(big)
	require.NoError(t, err)
	out := h.asked(t, parent)
	replies = append(replies, rich(c, t, c.ticket(t), &composepb.RichSyncBlock{Block: enc}))
	require.NotEmpty(t, answered(t, out).GetFailed())
	for _, reply := range replies {
		require.Equal(t, composepb.SubmitRefusal_SUBMIT_REFUSAL_INVALID, reply.GetRefused())
		require.Contains(t, reply.GetDetail(), "bytes, over the")
	}
	require.Empty(t, h.imported)
}

// TestSubmitLate: an answer to a ticket that closed early, on another
// composer's block, is refused LATE.
func TestSubmitLate(t *testing.T) { overEachTransport(t, testSubmitLate) }

func testSubmitLate(t *testing.T, h *harness) {
	parent := testChain(1)[0]
	h.heads.sign(parent)
	a, b := h.composer(t, 1), h.composer(t, 2)
	// b is behind on block tickets: the ticket waits for it only while no
	// block has arrived.
	h.remote.mu.Lock()
	h.remote.sessions.get(InstanceOf(b.secret)).blockPace.behind = true
	h.remote.mu.Unlock()
	done := h.build(t, parent, time.Second)
	block := child(parent, 1, 1)
	a.answerBlock(t, a.ticket(t), block)
	require.Equal(t, block.Hash(), wait(t, done).block.Hash())
	refused := b.answerBlock(t, b.ticket(t), child(parent, 2, 2))
	require.Equal(t, composepb.SubmitRefusal_SUBMIT_REFUSAL_LATE, refused.GetRefused())
}
