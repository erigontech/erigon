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

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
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
// its composer as the batch's builder and tells it so; the other answer is
// released NotPosted.
func TestRichTicketHoldsTheBest(t *testing.T) {
	h := newHarness(t)
	parent := testChain(1)[0]
	h.heads.sign(parent)
	a, b := h.composer(t, 1), h.composer(t, 2)
	out := h.asked(t, parent)
	light, heavy := richOf(t, parent, 100, 1), richOf(t, parent, 900, 2)
	require.NotNil(t, rich(a, t, a.ticket(t), light).GetAccepted())
	require.NotNil(t, rich(b, t, b.ticket(t), heavy).GetAccepted())
	got := answered(t, out).GetRich()
	require.Equal(t, heavy.GetBlock(), got.GetBlock())
	require.Empty(t, h.imported, "the settlement imports it")

	post := common.Hash{0x9}
	require.Nil(t, h.remote.Outcome(&composepb.Outcome{Kind: &composepb.Outcome_Staged{Staged: post[:]}}))
	require.Equal(t, post[:], b.outcome(t).GetStaged())
	require.NotNil(t, a.outcome(t).GetNotPosted())
	h.remote.mu.Lock()
	defer h.remote.mu.Unlock()
	require.Equal(t, InstanceOf(b.secret), h.remote.batchBuilders[post].composer)
}

// TestRichOutcomeOffersTheNext: a refused block strikes its composer, which
// hears so, and the next answer takes its place; one judged alike would
// not.
func TestRichOutcomeOffersTheNext(t *testing.T) {
	h := newHarness(t)
	parent := testChain(1)[0]
	h.heads.sign(parent)
	a, b := h.composer(t, 1), h.composer(t, 2)
	out := h.asked(t, parent)
	first, second := richOf(t, parent, 900, 1), richOf(t, parent, 100, 2)
	rich(a, t, a.ticket(t), first)
	rich(b, t, b.ticket(t), second)
	require.Equal(t, first.GetBlock(), answered(t, out).GetRich().GetBlock())
	offered := h.remote.Outcome(&composepb.Outcome{Kind: &composepb.Outcome_BlockRefused{BlockRefused: &composepb.Unit{}}})
	require.Equal(t, second.GetBlock(), offered.GetBlock())
	require.NotNil(t, a.outcome(t).GetBlockRefused())
	h.remote.mu.Lock()
	require.Equal(t, Struck, h.remote.sessions.standing(InstanceOf(a.secret), h.remote.lastTicket+1))
	h.remote.mu.Unlock()
	require.Nil(t, h.remote.Outcome(&composepb.Outcome{Kind: &composepb.Outcome_ProverFailed{ProverFailed: &composepb.ProverFailed{}}}))
	require.NotNil(t, b.outcome(t).GetProverFailed())
}

// TestRichNotPostedStrikes: NotPosted, the held block's batch not posted,
// strikes its composer, so a block that fails alone does not win every
// slot; the other answer is released unstruck.
func TestRichNotPostedStrikes(t *testing.T) {
	h := newHarness(t)
	parent := testChain(1)[0]
	h.heads.sign(parent)
	a, b := h.composer(t, 1), h.composer(t, 2)
	out := h.asked(t, parent)
	rich(a, t, a.ticket(t), richOf(t, parent, 900, 1))
	rich(b, t, b.ticket(t), richOf(t, parent, 100, 2))
	answered(t, out)
	require.Nil(t, h.remote.Outcome(&composepb.Outcome{Kind: &composepb.Outcome_NotPosted{NotPosted: &composepb.Unit{}}}))
	require.NotNil(t, a.outcome(t).GetNotPosted())
	require.NotNil(t, b.outcome(t).GetNotPosted())
	h.remote.mu.Lock()
	defer h.remote.mu.Unlock()
	next := h.remote.lastTicket + 1
	require.Equal(t, Struck, h.remote.sessions.standing(InstanceOf(a.secret), next))
	require.NotEqual(t, Struck, h.remote.sessions.standing(InstanceOf(b.secret), next))
}

// TestRichTicketWithoutABlock: "nothing to compose" answers nothing; with
// none of those, a failure or a refused answer fails the ticket, and no
// answer at all answers nothing.
func TestRichTicketWithoutABlock(t *testing.T) {
	h := newHarness(t)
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
func TestCheckRichRefuses(t *testing.T) {
	h := newHarness(t)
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

// TestDisposeGoesToTheBuilder: a staged batch's dispositions go to its
// builder; one that charges a transaction strikes it once, and the builder
// is forgotten with the batch's last disposition. Those of a batch with no
// builder are dropped.
func TestDisposeGoesToTheBuilder(t *testing.T) {
	h := newHarness(t)
	parent := testChain(1)[0]
	h.heads.sign(parent)
	c := h.composer(t, 1)
	out := h.asked(t, parent)
	r := richOf(t, parent, 1, 1)
	rich(c, t, c.ticket(t), r)
	answered(t, out)
	post := common.Hash{0x9}
	h.remote.Outcome(&composepb.Outcome{Kind: &composepb.Outcome_Staged{Staged: post[:]}})
	c.outcome(t)
	keep := true
	charge := func(keepReleased bool) *composepb.Dispose {
		return &composepb.Dispose{Dispositions: []*composepb.BatchDisposition{{
			BatchId: post[:], KeepReleased: &keepReleased,
			Txs: []*composepb.DisposedTx{{Hash: r.Txs[0].Hash, Disposition: composepb.TxDisposition_TX_DISPOSITION_CHARGE}},
		}}}
	}
	h.remote.Dispose(charge(keep))
	var d *composepb.Dispose
	for d == nil {
		d = next(t, c.stream).GetDispose()
	}
	require.Equal(t, post[:], d.GetDispositions()[0].GetBatchId())
	h.remote.mu.Lock()
	until := h.remote.sessions.get(InstanceOf(c.secret)).strikeUntil
	h.remote.mu.Unlock()
	require.Equal(t, uint64(StrikeTickets)+h.remote.lastTicket, until)
	h.remote.mu.Lock()
	h.remote.lastTicket += 10
	h.remote.mu.Unlock()
	h.remote.Dispose(charge(false))
	h.remote.mu.Lock()
	require.Equal(t, until, h.remote.sessions.get(InstanceOf(c.secret)).strikeUntil, "struck once a batch")
	require.Empty(t, h.remote.batchBuilders)
	h.remote.mu.Unlock()
}
