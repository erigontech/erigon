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
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

// testL1Parent is the L1 block rich Sync tickets are built on.
var testL1Parent = common.Hash{0x1a}

// richOf returns a valid rich Sync block on parent at the ticket's
// timestamp: a table load, a user transaction, and one inbound L1
// transaction, claiming gasUsed, from composer b.
func richOf(t *testing.T, parent *types.Block, gasUsed uint64, b byte) *composepb.RichSyncBlock {
	t.Helper()
	systemtx.Register()
	load, err := systemtx.NewNative(protocol.NativeTx{
		ChainID:    testL2ChainID,
		SourceHash: protocol.SourceHash(testL2ChainID, testL1Parent, 0),
		GasLimit:   protocol.NativeTxGasCap,
		To:         protocol.EEZL2Address,
		Input:      protocol.LoadExecutionTableSelector[:],
	})
	require.NoError(t, err)
	l2Key, err := crypto.GenerateKey()
	require.NoError(t, err)
	user := types.MustSignNewTx(l2Key, *types.LatestSignerForChainID(uint256.NewInt(testL2ChainID)),
		types.NewTransaction(uint64(b), common.Address{b}, uint256.NewInt(1), 21_000, uint256.NewInt(1), nil))
	l1Key, err := crypto.GenerateKey()
	require.NoError(t, err)
	in := types.MustSignNewTx(l1Key, *types.LatestSignerForChainID(uint256.NewInt(testL1ChainID)),
		types.NewTransaction(7, common.Address{0xe}, uint256.NewInt(0), 100_000, uint256.NewInt(1), []byte{b}))
	block := child(parent, gasUsed, b, load, user)
	enc, err := rlp.EncodeToBytes(block)
	require.NoError(t, err)
	encode := func(tx types.Transaction) []byte {
		var buf bytes.Buffer
		require.NoError(t, tx.MarshalBinary(&buf))
		return buf.Bytes()
	}
	batchTx := func(tx types.Transaction, key *types.Signer, direction composepb.Direction) *composepb.BatchTx {
		sender, err := tx.Sender(*key)
		require.NoError(t, err)
		hash, from, nonce := tx.Hash(), sender.Value(), tx.GetNonce()
		return &composepb.BatchTx{Hash: hash[:], Sender: from[:], Direction: direction, Nonce: &nonce}
	}
	ts, inHash := parent.Time()+2, in.Hash()
	return &composepb.RichSyncBlock{
		Block:           enc,
		Compositions:    []*composepb.Composition{{HeldTx: inHash[:]}},
		OutboundUserTxs: [][]byte{encode(user)},
		InboundL1Txs:    [][]byte{encode(in)},
		L1Context:       &composepb.SettlementContext{ParentHash: testL1Parent[:], Timestamp: &ts},
		Txs: []*composepb.BatchTx{
			batchTx(user, types.LatestSignerForChainID(uint256.NewInt(testL2ChainID)), composepb.Direction_DIRECTION_OUTBOUND),
			batchTx(in, types.LatestSignerForChainID(uint256.NewInt(testL1ChainID)), composepb.Direction_DIRECTION_INBOUND),
		},
	}
}

// richTicket returns the settlement's rich Sync ticket for the child of
// parent, with a minute to answer.
func richTicket(parent *types.Block) *composepb.Ticket {
	n, hash, ts, left, one := parent.NumberU64(), parent.Hash(), parent.Time()+2, uint64(60_000), uint64(1)
	return &composepb.Ticket{
		Parent: &composepb.BlockRef{Number: &n, Hash: hash[:]}, Timestamp: &ts, TimeLeftMs: &left,
		Kind: &composepb.Ticket_Sync{Sync: &composepb.SyncTicket{
			L1Parent: &composepb.L1BlockRef{Number: &one, Hash: testL1Parent[:], Timestamp: &one},
			Target:   &composepb.BundleTarget{Kind: &composepb.BundleTarget_Exact{Exact: &composepb.ExactTarget{Block: &one, Timestamp: &ts}}},
		}},
	}
}

// asked runs the settlement's rich Sync ticket for the child of parent in
// the background.
func (h *harness) asked(t *testing.T, parent *types.Block) <-chan *composepb.Answer {
	t.Helper()
	h.mu.Lock()
	h.headers[parent.NumberU64()] = parent.Header()
	h.mu.Unlock()
	out := make(chan *composepb.Answer, 1)
	go func() { out <- h.remote.Ticket(t.Context(), richTicket(parent)) }()
	return out
}

func answered(t *testing.T, out <-chan *composepb.Answer) *composepb.Answer {
	t.Helper()
	select {
	case a := <-out:
		return a
	case <-time.After(5 * time.Second):
		t.Fatal("no answer")
		return nil
	}
}

// outcome returns the next outcome frame c gets.
func (c *testComposer) outcome(t *testing.T) *composepb.Outcome {
	t.Helper()
	for {
		if o := next(t, c.stream).GetOutcome(); o != nil {
			return o
		}
	}
}

func rich(c *testComposer, t *testing.T, tk *composepb.Ticket, r *composepb.RichSyncBlock) *composepb.SubmitReply {
	t.Helper()
	return c.submit(t, tk, &composepb.Answer{Kind: &composepb.Answer_Rich{Rich: r}})
}

// TestRichTicketHoldsTheBest: the settlement's rich Sync ticket goes to
// every composer; the best rich block is answered and held. Staged records
// its composer as the batch's builder. No composer gets an outcome: the next
// frame each gets is the next ticket.
func TestRichTicketHoldsTheBest(t *testing.T) { overEachTransport(t, testRichTicketHoldsTheBest) }

func testRichTicketHoldsTheBest(t *testing.T, h *harness) {
	events := &logRecords{}
	h.remote.logger = log.New()
	h.remote.logger.SetHandler(events)
	parent := testChain(1)[0]
	h.heads.sign(parent)
	a, b := h.composer(t, 1), h.composer(t, 2)
	out := h.asked(t, parent)
	light, heavy := richOf(t, parent, 100, 1), richOf(t, parent, 900, 2)
	require.NotNil(t, rich(a, t, a.ticket(t), light).GetAccepted())
	require.NotNil(t, rich(b, t, b.ticket(t), heavy).GetAccepted())
	got := answered(t, out).GetRich()
	require.Equal(t, heavy.GetBlock(), got.GetBlock())
	held := events.last("eez.sequencer.ticket.answered")
	require.Equal(t, "sync", held["kind"])
	require.IsType(t, int64(0), held["elapsedMs"])
	require.Empty(t, h.imported, "the settlement imports it")

	post := common.Hash{0x9}
	require.Nil(t, h.remote.Outcome(SyncOutcome{Kind: Staged, Batch: post}))
	h.remote.mu.Lock()
	require.Equal(t, InstanceOf(b.secret), h.remote.batchBuilders[post].composer)
	h.remote.mu.Unlock()
	h.asked(t, parent)
	for _, c := range []*testComposer{a, b} {
		require.NotNil(t, next(t, c.stream).GetTicket())
	}
}

// TestRichOutcomeOffersTheNext: a refused block strikes its composer, which
// hears so, and the next answer takes its place; one judged alike would
// not.
func TestRichOutcomeOffersTheNext(t *testing.T) { overEachTransport(t, testRichOutcomeOffersTheNext) }

func testRichOutcomeOffersTheNext(t *testing.T, h *harness) {
	parent := testChain(1)[0]
	h.heads.sign(parent)
	a, b := h.composer(t, 1), h.composer(t, 2)
	out := h.asked(t, parent)
	first, second := richOf(t, parent, 900, 1), richOf(t, parent, 100, 2)
	rich(a, t, a.ticket(t), first)
	rich(b, t, b.ticket(t), second)
	require.Equal(t, first.GetBlock(), answered(t, out).GetRich().GetBlock())
	offered := h.remote.Outcome(SyncOutcome{Kind: BlockRefused})
	require.Equal(t, second.GetBlock(), offered.GetBlock())
	refused := a.outcome(t)
	require.NotNil(t, refused.GetBlockRefused())
	block := new(types.Block)
	require.NoError(t, rlp.DecodeBytes(first.GetBlock(), block))
	require.Equal(t, block.NumberU64(), refused.GetBlock().GetNumber())
	require.Equal(t, block.Hash(), common.BytesToHash(refused.GetBlock().GetHash()))
	h.remote.mu.Lock()
	require.Equal(t, Struck, h.remote.sessions.standing(InstanceOf(a.secret), h.remote.lastTicket+1))
	h.remote.mu.Unlock()
	require.Nil(t, h.remote.Outcome(SyncOutcome{Kind: ProverFailed, Charge: true}))
	require.True(t, b.outcome(t).GetProverFailed().GetChargeAttempt())
}

// TestRichJudgedAlike: a rejection's verdict, its culprit named, goes to an
// identical answer of another composer too, which is struck, whether its turn
// came or the slot ended first.
func TestRichJudgedAlike(t *testing.T) { overEachTransport(t, testRichJudgedAlike) }

func testRichJudgedAlike(t *testing.T, h *harness) {
	parent := testChain(1)[0]
	h.heads.sign(parent)
	a, b, c := h.composer(t, 1), h.composer(t, 2), h.composer(t, 3)
	out := h.asked(t, parent)
	same, other := richOf(t, parent, 900, 1), richOf(t, parent, 100, 2)
	rich(a, t, a.ticket(t), same)
	rich(b, t, b.ticket(t), same)
	rich(c, t, c.ticket(t), other)
	answered(t, out)
	culprit := common.BytesToHash(same.Txs[0].Hash)
	offered := h.remote.Outcome(SyncOutcome{Kind: Rejected, Culprit: culprit})
	require.Equal(t, other.GetBlock(), offered.GetBlock())
	for _, c := range []*testComposer{a, b} {
		require.Equal(t, culprit[:], c.outcome(t).GetRejected().GetCulprit())
		h.remote.mu.Lock()
		require.Equal(t, Struck, h.remote.sessions.standing(InstanceOf(c.secret), h.remote.lastTicket+1))
		h.remote.mu.Unlock()
	}
}

// TestRichNotPostedStrikes: NotPosted, the held block's batch not posted,
// strikes its composer, so a block that fails alone does not win every
// slot; the other answer is released unstruck. Neither gets an outcome.
func TestRichNotPostedStrikes(t *testing.T) { overEachTransport(t, testRichNotPostedStrikes) }

func testRichNotPostedStrikes(t *testing.T, h *harness) {
	parent := testChain(1)[0]
	h.heads.sign(parent)
	a, b := h.composer(t, 1), h.composer(t, 2)
	out := h.asked(t, parent)
	rich(a, t, a.ticket(t), richOf(t, parent, 900, 1))
	rich(b, t, b.ticket(t), richOf(t, parent, 100, 2))
	answered(t, out)
	require.Nil(t, h.remote.Outcome(SyncOutcome{Kind: NotPosted}))
	h.remote.mu.Lock()
	later := h.remote.lastTicket + 1
	require.Equal(t, Struck, h.remote.sessions.standing(InstanceOf(a.secret), later))
	require.NotEqual(t, Struck, h.remote.sessions.standing(InstanceOf(b.secret), later))
	h.remote.mu.Unlock()
	h.asked(t, parent)
	for _, c := range []*testComposer{a, b} {
		require.NotNil(t, next(t, c.stream).GetTicket())
	}
}

// TestRichTicketWithoutABlock: "nothing to compose" answers nothing; with
// none of those, a failure or a refused answer fails the ticket, and no
// answer at all answers nothing.
func TestRichTicketWithoutABlock(t *testing.T) { overEachTransport(t, testRichTicketWithoutABlock) }

func testRichTicketWithoutABlock(t *testing.T, h *harness) {
	parent := testChain(1)[0]
	h.heads.sign(parent)
	c := h.composer(t, 1)

	out := h.asked(t, parent)
	c.submit(t, c.ticket(t), &composepb.Answer{Kind: &composepb.Answer_Nothing{Nothing: &composepb.Unit{}}})
	require.NotNil(t, answered(t, out).GetNothing())

	out = h.asked(t, parent)
	c.submit(t, c.ticket(t), &composepb.Answer{Kind: &composepb.Answer_Failed{Failed: "no L1 node"}})
	require.Contains(t, answered(t, out).GetFailed(), "no L1 node")

	out = h.asked(t, parent)
	bad := richOf(t, parent, 1, 1)
	bad.L1Context.ParentHash = make([]byte, 32)
	reply := rich(c, t, c.ticket(t), bad)
	require.Equal(t, composepb.SubmitRefusal_SUBMIT_REFUSAL_INVALID, reply.GetRefused())
	require.Contains(t, reply.GetDetail(), "L1 context")
	require.NotEmpty(t, answered(t, out).GetFailed())

	short := richTicket(parent)
	left := uint64(sequencer.MinTicket.Milliseconds() - 1)
	short.TimeLeftMs = &left
	require.NotNil(t, h.remote.Ticket(t.Context(), short).GetNothing(), "too little time: no ticket")
}

// TestCheckRichRefuses: a rich Sync block whose transactions do not match
// what it says of them is refused INVALID, naming why.
func TestCheckRichRefuses(t *testing.T) { overEachTransport(t, testCheckRichRefuses) }

func testCheckRichRefuses(t *testing.T, h *harness) {
	parent := testChain(1)[0]
	h.heads.sign(parent)
	c := h.composer(t, 1)
	for name, edit := range map[string]func(*composepb.RichSyncBlock){
		"not the block's user transactions": func(r *composepb.RichSyncBlock) { r.OutboundUserTxs = nil },
		"is not listed":                     func(r *composepb.RichSyncBlock) { r.Txs = r.Txs[:1] },
		"the answer says":                   func(r *composepb.RichSyncBlock) { *r.Txs[0].Nonce++ },
		"compositions do not name":          func(r *composepb.RichSyncBlock) { r.Compositions[0].HeldTx = make([]byte, 32) },
		"has no composition":                func(r *composepb.RichSyncBlock) { r.Compositions = nil },
	} {
		out := h.asked(t, parent)
		r := richOf(t, parent, 1, 1)
		edit(r)
		reply := rich(c, t, c.ticket(t), r)
		require.Equal(t, composepb.SubmitRefusal_SUBMIT_REFUSAL_INVALID, reply.GetRefused(), name)
		require.Contains(t, reply.GetDetail(), name)
		require.NotEmpty(t, answered(t, out).GetFailed(), name)
	}
}

// TestDisposeGoesToTheBuilder: a staged batch's disposition forgets its
// builder; one that charges a transaction goes to it and strikes it, when it
// is still in the session it answered in. That of a batch with no builder is
// dropped.
func TestDisposeGoesToTheBuilder(t *testing.T) { overEachTransport(t, testDisposeGoesToTheBuilder) }

func testDisposeGoesToTheBuilder(t *testing.T, h *harness) {
	parent := testChain(1)[0]
	h.heads.sign(parent)
	c := h.composer(t, 1)
	composer := InstanceOf(c.secret)
	staged := func(post common.Hash) *composepb.RichSyncBlock {
		out := h.asked(t, parent)
		r := richOf(t, parent, 1, 1)
		rich(c, t, c.ticket(t), r)
		answered(t, out)
		h.remote.Outcome(SyncOutcome{Kind: Staged, Batch: post})
		return r
	}
	dispose := func(post common.Hash, txs ...*composepb.DisposedTx) {
		h.remote.Dispose(&composepb.BatchDisposition{BatchId: post[:], Txs: txs})
		h.remote.mu.Lock()
		defer h.remote.mu.Unlock()
		require.Empty(t, h.remote.batchBuilders)
	}
	struckUntil := func() uint64 {
		h.remote.mu.Lock()
		defer h.remote.mu.Unlock()
		return h.remote.sessions.get(composer).strikeUntil
	}
	settled, failed, lost := common.Hash{0x9}, common.Hash{0xa}, common.Hash{0xb}
	r := staged(settled)
	charge := &composepb.DisposedTx{Hash: r.Txs[0].Hash, Disposition: composepb.TxDisposition_TX_DISPOSITION_CHARGE}
	dispose(settled)
	dispose(settled, charge)
	require.Zero(t, struckUntil())

	staged(failed)
	dispose(failed, charge)
	var d *composepb.Dispose
	for d == nil {
		d = next(t, c.stream).GetDispose()
	}
	require.Equal(t, failed[:], d.GetDispositions()[0].GetBatchId(), "the settled batch's went nowhere")
	require.Equal(t, uint64(StrikeTickets)+h.remote.lastTicket, struckUntil())

	staged(lost)
	h.remote.mu.Lock()
	s := h.remote.sessions.get(composer)
	s.id, s.strikeUntil = s.id+1, 0
	h.remote.mu.Unlock()
	dispose(lost, charge)
	require.Zero(t, struckUntil(), "the process came back in another session")
}

// logRecords keeps the context of each record logged to it.
type logRecords struct {
	mu   sync.Mutex
	ctxs []map[string]any
}

func (r *logRecords) Log(rec *log.Record) error {
	ctx := map[string]any{}
	for i := 0; i+1 < len(rec.Ctx); i += 2 {
		if k, ok := rec.Ctx[i].(string); ok {
			ctx[k] = rec.Ctx[i+1]
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ctxs = append(r.ctxs, ctx)
	return nil
}

func (*logRecords) Enabled(context.Context, log.Lvl) bool { return true }

// last returns the context of the last record naming event.
func (r *logRecords) last(event string) map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, ctx := range slices.Backward(r.ctxs) {
		if ctx["event"] == event {
			return ctx
		}
	}
	return nil
}
