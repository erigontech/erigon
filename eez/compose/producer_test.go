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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

// fakeLink records the answers and acknowledgements a producer sends, and
// replies to each answer with reply, accepted when nil.
type fakeLink struct {
	answers chan *composepb.Answer
	acks    chan FrameNumber
	reply   func(*composepb.Answer) *composepb.SubmitReply
}

func (l *fakeLink) Submit(_ context.Context, a *composepb.Answer) (*composepb.SubmitReply, error) {
	l.answers <- a
	if l.reply != nil {
		return l.reply(a), nil
	}
	return &composepb.SubmitReply{Outcome: &composepb.SubmitReply_Accepted{Accepted: &composepb.Unit{}}}, nil
}

func (l *fakeLink) Acknowledge(_ context.Context, n FrameNumber) { l.acks <- n }

func (l *fakeLink) Remember(*types.Block) {}

// fakeComposer records what a producer has it do, in order.
type fakeComposer struct {
	mu     sync.Mutex
	events []string
	// outcomes are the outcomes applied.
	outcomes []*composepb.Outcome
	// awaits reports whether a rich Sync ticket waits for its L1 parent.
	awaits atomic.Bool
	// rich is the block a rich Sync ticket is answered with, nil for none.
	rich *types.Block
}

func (c *fakeComposer) note(e string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, e)
}

func (c *fakeComposer) seen() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.events...)
}

func (c *fakeComposer) Ticket(_ context.Context, t *composepb.Ticket) *composepb.Answer {
	c.note("ticket")
	if c.rich == nil {
		return &composepb.Answer{Kind: &composepb.Answer_Nothing{Nothing: &composepb.Unit{}}}
	}
	enc, err := rlp.EncodeToBytes(c.rich)
	if err != nil {
		panic(err)
	}
	return &composepb.Answer{Kind: &composepb.Answer_Rich{Rich: &composepb.RichSyncBlock{Block: enc}}}
}

func (c *fakeComposer) Outcome(o *composepb.Outcome) *composepb.RichSyncBlock {
	c.note("outcome " + outcomeName(o))
	c.mu.Lock()
	defer c.mu.Unlock()
	c.outcomes = append(c.outcomes, o)
	return nil
}

func (c *fakeComposer) Dispose(*composepb.Dispose) { c.note("dispose") }

func (c *fakeComposer) AwaitsL1Parent(context.Context, sequencer.L1Ref) bool { return c.awaits.Load() }

func (c *fakeComposer) Requeue() (int, int, int) {
	c.note("requeue")
	return 0, 0, 0
}

// producing is a running producer with its fakes.
type producing struct {
	p        *Producer
	link     *fakeLink
	composer *fakeComposer
	requests chan Request
	newest   *NewestTicket
	heads    *HeadWatch
	parent   *types.Header
	// txs are the transactions proposed blocks carry; refused the
	// transactions refused.
	txs     []types.Transaction
	refused chan []common.Hash
}

func newProducing(t *testing.T) *producing {
	t.Helper()
	parent := &types.Header{Number: *uint256.NewInt(7), Time: 14, GasLimit: testGasLimit}
	x := &producing{
		link:     &fakeLink{answers: make(chan *composepb.Answer, 8), acks: make(chan FrameNumber, 8)},
		composer: &fakeComposer{}, requests: make(chan Request, 8), newest: NewNewestTicket(), heads: NewHeadWatch(),
		parent: parent, refused: make(chan []common.Hash, 1),
	}
	x.p = newProducer(ProducerConfig{
		Header: func(_ context.Context, hash common.Hash) (*types.Header, error) {
			if hash == parent.Hash() {
				return parent, nil
			}
			return nil, nil
		},
		Propose: func(_ context.Context, parent *types.Header, ts uint64) (*types.Block, error) {
			x.composer.note("propose")
			return types.NewBlock(&types.Header{Number: *uint256.NewInt(parent.Number.Uint64() + 1), ParentHash: parent.Hash(), Time: ts, GasLimit: testGasLimit}, x.txs, nil, nil, nil, nil), nil
		},
		Composer: x.composer,
		Refuse:   func(_ context.Context, txs []common.Hash) { x.refused <- txs },
	}, x.link, x.requests, x.newest, x.heads, log.New())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		x.p.Run(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return x
}

// ticket puts a ticket of kind on parent, numbered id and due in within.
func (x *producing) ticket(id uint64, parent common.Hash, within time.Duration, sync *composepb.SyncTicket) {
	n, ts := x.parent.Number.Uint64(), x.parent.Time+2
	t := &composepb.Ticket{Id: &id, Parent: &composepb.BlockRef{Number: &n, Hash: parent[:]}, Timestamp: &ts}
	if sync != nil {
		t.Kind = &composepb.Ticket_Sync{Sync: sync}
	} else {
		t.Kind = &composepb.Ticket_Live{Live: &composepb.Unit{}}
	}
	x.newest.put(&TicketIn{Ticket: t, Sequencer: Instance{9}, Deadline: time.Now().Add(within)})
}

// none checks that no answer goes out for a while.
func (x *producing) none(t *testing.T) {
	t.Helper()
	select {
	case a := <-x.link.answers:
		t.Fatalf("answered ticket %d", a.GetTicketId())
	case <-time.After(100 * time.Millisecond):
	}
}

// TestProducerBuildsOnTheAdoptedParent: a block ticket waits until the
// head is its parent, then is answered with the block proposed on it at its
// timestamp.
func TestProducerBuildsOnTheAdoptedParent(t *testing.T) {
	x := newProducing(t)
	x.ticket(1, x.parent.Hash(), 5*time.Second, nil)
	x.none(t)
	x.heads.Moved(x.parent.Hash())
	a := receive(t, x.link.answers)
	require.Equal(t, uint64(1), a.GetTicketId())
	require.Equal(t, Instance{9}, Instance(a.GetSequencerInstance()))
	var b types.Block
	require.NoError(t, rlp.DecodeBytes(a.GetBlock(), &b))
	require.Equal(t, x.parent.Hash(), b.ParentHash())
	require.Equal(t, x.parent.Time+2, b.Time())
}

// TestProducerNotReady: a ticket whose parent is not adopted shortly before
// its deadline is answered "not ready", in time.
func TestProducerNotReady(t *testing.T) {
	x := newProducing(t)
	x.ticket(1, x.parent.Hash(), 300*time.Millisecond, nil)
	start := time.Now()
	a := receive(t, x.link.answers)
	require.NotEmpty(t, a.GetNotReady())
	require.Less(t, time.Since(start), 300*time.Millisecond)
}

// TestProducerSupersededTicketUnanswered: a later ticket ends the wait for
// an earlier one's parent; only the later one is answered.
func TestProducerSupersededTicketUnanswered(t *testing.T) {
	x := newProducing(t)
	x.heads.Moved(x.parent.Hash())
	x.ticket(1, common.Hash{0xd}, 5*time.Second, nil)
	x.none(t)
	x.ticket(2, x.parent.Hash(), 5*time.Second, nil)
	require.Equal(t, uint64(2), receive(t, x.link.answers).GetTicketId())
	x.none(t)
}

// TestProducerAppliesFramesBeforeTheTicket: a frame passed on before a
// ticket is applied, and acknowledged, before the ticket's block is built.
func TestProducerAppliesFramesBeforeTheTicket(t *testing.T) {
	x := newProducing(t)
	x.heads.Moved(x.parent.Hash())
	n := FrameNumber{Sequencer: Instance{9}, Numbering: 1, Seq: 1}
	x.requests <- Request{Frame: n, Dispose: &composepb.Dispose{}}
	x.ticket(1, x.parent.Hash(), 5*time.Second, nil)
	receive(t, x.link.answers)
	require.Equal(t, []string{"dispose", "propose"}, x.composer.seen())
	require.Equal(t, n, receive(t, x.link.acks))
}

// TestProducerRefusesCarriedTransactions: a block refused for transactions
// the sequencer refuses has those it carries refused, and only those.
func TestProducerRefusesCarriedTransactions(t *testing.T) {
	x := newProducing(t)
	x.txs = []types.Transaction{types.NewTransaction(0, common.Address{1}, uint256.NewInt(1), 21_000, uint256.NewInt(1), nil)}
	carried, other := x.txs[0].Hash(), common.Hash{0xe}
	x.link.reply = func(*composepb.Answer) *composepb.SubmitReply {
		return &composepb.SubmitReply{
			Outcome:    &composepb.SubmitReply_Refused{Refused: composepb.SubmitRefusal_SUBMIT_REFUSAL_REFUSED_TXS},
			RefusedTxs: [][]byte{carried[:], other[:]},
		}
	}
	x.heads.Moved(x.parent.Hash())
	x.ticket(1, x.parent.Hash(), 5*time.Second, nil)
	receive(t, x.link.answers)
	require.Equal(t, []common.Hash{carried}, receive(t, x.refused))
}

// richSync is a rich Sync ticket on L1 parent 30.
func richSync() *composepb.SyncTicket {
	n, ts := uint64(30), uint64(360)
	return &composepb.SyncTicket{L1Parent: &composepb.L1BlockRef{Number: &n, Hash: []byte{0x30}, Timestamp: &ts}}
}

// outcomeOf is o for b, answered to ticket id.
func outcomeOf(id uint64, b *types.Block, o *composepb.Outcome) *composepb.Outcome {
	n, hash := b.NumberU64(), b.Hash()
	o.TicketId, o.Block = &id, &composepb.BlockRef{Number: &n, Hash: hash[:]}
	return o
}

var notPosted = &composepb.Outcome_NotPosted{NotPosted: &composepb.Unit{}}

// TestProducerRichSync: a rich Sync ticket waits for the L1 node to reach
// its L1 parent, then is answered with the composed block, which awaits its
// outcome; an outcome for another block is not applied.
func TestProducerRichSync(t *testing.T) {
	x := newProducing(t)
	x.composer.rich = types.NewBlock(&types.Header{Number: *uint256.NewInt(8), ParentHash: x.parent.Hash()}, nil, nil, nil, nil, nil)
	x.composer.awaits.Store(true)
	x.heads.Moved(x.parent.Hash())
	x.ticket(1, x.parent.Hash(), 5*time.Second, richSync())
	x.none(t)
	x.composer.awaits.Store(false)
	require.NotNil(t, receive(t, x.link.answers).GetRich())

	other := types.NewBlock(&types.Header{Number: *uint256.NewInt(8), Extra: []byte{1}}, nil, nil, nil, nil, nil)
	staged := &composepb.Outcome_Staged{Staged: []byte{0xf}}
	n := FrameNumber{Sequencer: Instance{9}, Numbering: 1}
	for i, b := range []*types.Block{other, x.composer.rich} {
		n.Seq = uint64(i + 1)
		x.requests <- Request{Frame: n, Outcome: outcomeOf(1, b, &composepb.Outcome{Kind: staged})}
		require.Equal(t, n, receive(t, x.link.acks))
	}
	require.Equal(t, []string{"ticket", "outcome staged"}, x.composer.seen())
}

// TestProducerReleasesARefusedRichAnswer: a refused rich Sync answer gets
// no outcome; its block's transactions return to the pool uncharged.
func TestProducerReleasesARefusedRichAnswer(t *testing.T) {
	x := newProducing(t)
	x.composer.rich = types.NewBlock(&types.Header{Number: *uint256.NewInt(8), ParentHash: x.parent.Hash()}, nil, nil, nil, nil, nil)
	x.link.reply = func(*composepb.Answer) *composepb.SubmitReply {
		return &composepb.SubmitReply{Outcome: &composepb.SubmitReply_Refused{Refused: composepb.SubmitRefusal_SUBMIT_REFUSAL_LATE}}
	}
	x.heads.Moved(x.parent.Hash())
	x.ticket(1, x.parent.Hash(), 5*time.Second, richSync())
	receive(t, x.link.answers)
	require.Eventually(t, func() bool { return len(x.composer.seen()) == 2 }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, []string{"ticket", "outcome not_posted"}, x.composer.seen())
	require.Equal(t, x.composer.rich.Hash(), common.BytesToHash(x.composer.outcomes[0].GetBlock().GetHash()))
}

// TestProducerReleasesTheCandidateAtTheNextComposition: a rich Sync block
// that got no outcome by the next rich Sync ticket is released, uncharged,
// before the composition.
func TestProducerReleasesTheCandidateAtTheNextComposition(t *testing.T) {
	x := newProducing(t)
	x.composer.rich = types.NewBlock(&types.Header{Number: *uint256.NewInt(8), ParentHash: x.parent.Hash()}, nil, nil, nil, nil, nil)
	x.heads.Moved(x.parent.Hash())
	x.ticket(1, x.parent.Hash(), 5*time.Second, richSync())
	receive(t, x.link.answers)
	x.ticket(2, x.parent.Hash(), 5*time.Second, richSync())
	receive(t, x.link.answers)
	require.Equal(t, []string{"ticket", "outcome not_posted", "ticket"}, x.composer.seen())
}

// TestProducerRestarted: a sequencer restart requeues what is in flight and
// drops the block awaiting its outcome, whose outcome is then not applied.
func TestProducerRestarted(t *testing.T) {
	x := newProducing(t)
	x.composer.rich = types.NewBlock(&types.Header{Number: *uint256.NewInt(8), ParentHash: x.parent.Hash()}, nil, nil, nil, nil, nil)
	x.heads.Moved(x.parent.Hash())
	x.ticket(1, x.parent.Hash(), 5*time.Second, richSync())
	receive(t, x.link.answers)
	x.requests <- Request{Restarted: "test"}
	n := FrameNumber{Sequencer: Instance{9}, Numbering: 1, Seq: 1}
	x.requests <- Request{Frame: n, Outcome: outcomeOf(1, x.composer.rich, &composepb.Outcome{Kind: notPosted})}
	require.Equal(t, n, receive(t, x.link.acks))
	require.Equal(t, []string{"ticket", "requeue"}, x.composer.seen())
}

// TestComposerProcessBuildsTheSequencersBlock: across the link, a composer
// process adopts the parent from the sequencer's signed head, builds the
// block the sequencer's ticket asks for and answers it; the sequencer takes
// that block.
func TestComposerProcessBuildsTheSequencersBlock(t *testing.T) {
	h := signedHarness(t)
	chain := sealedChain(common.Hash{}, 1)
	parent := chain[0]
	h.headers[parent.NumberU64()] = parent.Header()
	h.heads.sign(parent)
	f := follow(t, h, testConfig, testSequencer)
	watch := NewHeadWatch()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		// The follower adopts each head the link verifies.
		for {
			select {
			case head := <-f.heads:
				watch.Moved(head.Head.BlockHash)
			case <-ctx.Done():
				return
			}
		}
	}()
	tx := types.NewTransaction(0, common.Address{1}, uint256.NewInt(1), 21_000, uint256.NewInt(1), nil)
	p := NewProducer(ProducerConfig{
		Header: func(_ context.Context, hash common.Hash) (*types.Header, error) {
			if hash == parent.Hash() {
				return parent.Header(), nil
			}
			return nil, nil
		},
		Propose: func(_ context.Context, parent *types.Header, ts uint64) (*types.Block, error) {
			in := inputs(parent)
			return types.NewBlock(&types.Header{Number: *uint256.NewInt(in.Number), ParentHash: in.ParentHash, Time: ts, GasLimit: in.GasLimit}, []types.Transaction{tx}, nil, nil, nil, nil), nil
		},
		Composer: &fakeComposer{},
	}, f.client, f.requests, f.newest, watch, log.New())
	done := make(chan struct{})
	go func() {
		p.Run(ctx)
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()
	require.Eventually(t, func() bool { return watch.Head() == parent.Hash() }, 5*time.Second, 10*time.Millisecond, "subscribed")
	b, err := h.remote.Build(t.Context(), sequencer.Live, parent.Header(), parent.Time()+2, 2*time.Second)
	require.NoError(t, err)
	require.Equal(t, parent.Hash(), b.ParentHash())
	require.Equal(t, []common.Hash{tx.Hash()}, []common.Hash{b.Transactions()[0].Hash()})
	require.Equal(t, []common.Hash{b.Hash()}, h.imported)
}
