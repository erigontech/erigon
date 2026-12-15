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

package composer

import (
	"context"
	"math"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
)

// answered has a Local of a pool holding txs answer them in a rich Sync
// block at height 8, drained.
func answered(t *testing.T, txs ...*Held) (*Local, *types.Block) {
	t.Helper()
	pool := NewHeldPool()
	for _, tx := range txs {
		push(t, pool, tx, 0)
	}
	l := NewLocal(pool, log.New())
	block := types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(8)}, nil)
	l.answer(block, pool.PopN(math.MaxInt), nil)
	return l, block
}

func outcome(block *types.Block, o *composepb.Outcome) *composepb.Outcome {
	n, hash := block.NumberU64(), block.Hash()
	o.Block = &composepb.BlockRef{Number: &n, Hash: hash[:]}
	return o
}

func disposed(b *composepb.BatchDisposition, how map[*Held]composepb.TxDisposition, txs ...*Held) *composepb.Dispose {
	for _, tx := range txs {
		b.Txs = append(b.Txs, &composepb.DisposedTx{Hash: tx.Hash[:], Disposition: how[tx]})
	}
	return &composepb.Dispose{Dispositions: []*composepb.BatchDisposition{b}}
}

// TestLocalOutcome: Staged keeps a block's transactions in flight; any
// other outcome returns them to the pool, charged or with a culprit's nonce
// chain evicted as it says. One naming another block at the height is not
// the composer's.
func TestLocalOutcome(t *testing.T) {
	yes, no := true, false
	a, b := addr(0xa), addr(0xb)
	for _, c := range []struct {
		name string
		o    *composepb.Outcome
		// culprit, when set, is the held transaction Rejected names.
		culprit bool
		other   bool
		// queued are the transactions requeued, by sender, with their
		// attempts.
		queued map[common.Address]uint32
	}{
		{name: "staged", o: &composepb.Outcome{Kind: &composepb.Outcome_Staged{Staged: []byte{0xf}}}},
		{name: "not posted", o: &composepb.Outcome{Kind: &composepb.Outcome_NotPosted{NotPosted: &composepb.Unit{}}}, queued: map[common.Address]uint32{a: 0, b: 0}},
		{name: "block refused", o: &composepb.Outcome{Kind: &composepb.Outcome_BlockRefused{BlockRefused: &composepb.Unit{}}}, queued: map[common.Address]uint32{a: 1, b: 1}},
		{name: "prover failed, charged", o: &composepb.Outcome{Kind: &composepb.Outcome_ProverFailed{ProverFailed: &composepb.ProverFailed{ChargeAttempt: &yes}}}, queued: map[common.Address]uint32{a: 1, b: 1}},
		{name: "prover failed, uncharged", o: &composepb.Outcome{Kind: &composepb.Outcome_ProverFailed{ProverFailed: &composepb.ProverFailed{ChargeAttempt: &no}}}, queued: map[common.Address]uint32{a: 0, b: 0}},
		{name: "rejected for a culprit", o: &composepb.Outcome{Kind: &composepb.Outcome_Rejected{Rejected: &composepb.Rejected{}}}, culprit: true, queued: map[common.Address]uint32{b: 0}},
		{name: "rejected", o: &composepb.Outcome{Kind: &composepb.Outcome_Rejected{Rejected: &composepb.Rejected{}}}, queued: map[common.Address]uint32{a: 1, b: 1}},
		{name: "another block", o: &composepb.Outcome{Kind: &composepb.Outcome_NotPosted{NotPosted: &composepb.Unit{}}}, other: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			culprit, other := held(a, 0, Outbound, 1), held(b, 0, Inbound, 2)
			behind := held(a, 1, Outbound, 3)
			l, block := answered(t, culprit, other)
			push(t, l.pool, behind, 0)
			if c.culprit {
				c.o.GetRejected().Culprit = culprit.Hash[:]
			}
			if c.other {
				block = types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(8), Extra: []byte{1}}, nil)
			}
			l.Outcome(outcome(block, c.o))
			got := map[common.Address]uint32{}
			for _, tx := range l.pool.PopN(math.MaxInt) {
				if tx != behind {
					got[tx.Sender] = tx.Attempts
				}
			}
			require.Equal(t, len(c.queued), len(got), "%v", got)
			for sender, attempts := range c.queued {
				require.Equal(t, attempts, got[sender], sender)
			}
			if c.queued == nil {
				require.Contains(t, l.answered, uint64(8), "in flight")
			} else {
				require.Empty(t, l.answered)
			}
			require.Equal(t, c.culprit, !l.pool.Holds(behind.Hash), "a culprit's chain goes with it")
		})
	}
}

// TestLocalStagedMarksComposed: a staged answer's transactions are marked
// held by the Sync block that commits next.
func TestLocalStagedMarksComposed(t *testing.T) {
	tx := held(addr(0xa), 0, Outbound, 1)
	l, block := answered(t, tx)
	other := types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(8), Extra: []byte{1}}, nil)
	l.Outcome(outcome(other, &composepb.Outcome{Kind: &composepb.Outcome_Staged{Staged: []byte{0xf}}}))
	require.Zero(t, tx.sync, "another block")
	l.Outcome(outcome(block, &composepb.Outcome{Kind: &composepb.Outcome_Staged{Staged: []byte{0xf}}}))
	require.Equal(t, uint64(8), tx.sync)
}

// TestLocalDispose: a staged batch's dispositions release, charge, requeue
// and forget its transactions; released bodies are kept while the ledger
// holds them. A batch not staged here is not the composer's.
func TestLocalDispose(t *testing.T) {
	const (
		release = composepb.TxDisposition_TX_DISPOSITION_RELEASE
		requeue = composepb.TxDisposition_TX_DISPOSITION_REQUEUE
		charged = composepb.TxDisposition_TX_DISPOSITION_CHARGE
		forget  = composepb.TxDisposition_TX_DISPOSITION_FORGET
		exclude = composepb.TxDisposition_TX_DISPOSITION_EXCLUDE
	)
	a, b := addr(0xa), addr(0xb)
	post := common.Hash{0xf}
	staged := func(t *testing.T, txs ...*Held) *Local {
		l, block := answered(t, txs...)
		l.Outcome(outcome(block, &composepb.Outcome{Kind: &composepb.Outcome_Staged{Staged: post[:]}}))
		return l
	}
	t.Run("a failed batch", func(t *testing.T) {
		spent, x, y := held(a, 0, Inbound, 1), held(a, 1, Inbound, 2), held(b, 0, Outbound, 3)
		l := staged(t, spent, x, y)
		l.Dispose(disposed(&composepb.BatchDisposition{BatchId: post[:]}, map[*Held]composepb.TxDisposition{spent: release, x: charged, y: exclude}, spent, x, y))
		require.Equal(t, []*Held{x, y}, l.pool.PopN(math.MaxInt))
		require.Equal(t, []uint32{0, 1, 0}, []uint32{spent.Attempts, x.Attempts, y.Attempts})
		require.Empty(t, l.answered)
		require.Empty(t, l.staged)
		l.pool.mu.Lock()
		require.NotContains(t, l.pool.inFlight, spent.Hash)
		l.pool.mu.Unlock()
	})
	t.Run("exclusions run out", func(t *testing.T) {
		x, behind := held(a, 0, Inbound, 1), held(a, 1, Inbound, 2)
		x.Exclusions = maxExclusions - 1
		l := staged(t, x)
		push(t, l.pool, behind, 0)
		l.Dispose(disposed(&composepb.BatchDisposition{BatchId: post[:]}, map[*Held]composepb.TxDisposition{x: exclude}, x))
		require.Zero(t, l.pool.Len(), "evicted with its chain")
		require.Zero(t, x.Attempts)
	})
	t.Run("a staged batch released, then final", func(t *testing.T) {
		tx := held(a, 0, Outbound, 1)
		l := staged(t, tx)
		keep := true
		l.Dispose(disposed(&composepb.BatchDisposition{BatchId: post[:], KeepReleased: &keep}, map[*Held]composepb.TxDisposition{tx: release}, tx))
		require.True(t, l.pool.Holds(tx.Hash), "settled short of finality")
		l.Dispose(disposed(&composepb.BatchDisposition{BatchId: post[:]}, map[*Held]composepb.TxDisposition{tx: forget}, tx))
		require.False(t, l.pool.Holds(tx.Hash))
		require.Empty(t, l.answered)
		require.Empty(t, l.staged)
	})
	t.Run("a batch not staged here", func(t *testing.T) {
		tx := held(a, 0, Inbound, 1)
		l := staged(t, tx)
		n := uint64(8)
		for _, d := range []*composepb.BatchDisposition{{BatchId: []byte{0xe}}, {RefuseAt: &n}} {
			l.Dispose(disposed(d, map[*Held]composepb.TxDisposition{tx: requeue}, tx))
		}
		require.Zero(t, l.pool.Len())
		require.Contains(t, l.answered, uint64(8))
	})
}

// TestLocalRequeue: every block answered, staged or awaiting its outcome,
// returns its transactions to the pool uncharged, oldest first; nothing is
// left in flight.
func TestLocalRequeue(t *testing.T) {
	staged, waiting := held(addr(0xa), 0, Outbound, 1), held(addr(0xb), 0, Inbound, 2)
	l, block := answered(t, staged)
	require.True(t, l.pending())
	l.Outcome(outcome(block, &composepb.Outcome{Kind: &composepb.Outcome_Staged{Staged: []byte{0xf}}}))
	require.False(t, l.pending(), "staged")
	push(t, l.pool, waiting, 0)
	l.answer(types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(9)}, nil), l.pool.PopN(math.MaxInt), nil)
	require.True(t, l.pending())

	blocks, txs, spent := l.requeue()
	require.Equal(t, 2, blocks)
	require.Equal(t, 2, txs)
	require.Zero(t, spent)
	require.Empty(t, l.answered)
	require.Empty(t, l.staged)
	require.False(t, l.pending())
	got := l.pool.PopN(math.MaxInt)
	require.Equal(t, []*Held{staged, waiting}, got)
	for _, tx := range got {
		require.Zero(t, tx.Attempts)
	}
}

// TestAwaitsL1Parent: a rich Sync ticket waits for the L1 parent only while
// the composer holds something to compose, queued or awaiting an outcome,
// and its L1 node is below the parent; at it or past it, waiting gains
// nothing.
func TestAwaitsL1Parent(t *testing.T) {
	ctx := t.Context()
	pool := NewHeldPool()
	var best uint64 = 9
	c := NewComposer(&Batcher{}, nil, func() uint64 { return 0 }, &CrossChain{Pool: pool, L1Head: func(context.Context) (*l1.Header, error) {
		return &l1.Header{Number: best}, nil
	}}, log.New())
	parent := sequencer.L1Ref{Number: 10}
	require.False(t, c.AwaitsL1Parent(ctx, parent), "nothing to compose")
	push(t, pool, held(addr(0xa), 0, Outbound, 1), 0)
	require.True(t, c.AwaitsL1Parent(ctx, parent))
	for _, best = range []uint64{10, 11} {
		require.False(t, c.AwaitsL1Parent(ctx, parent), "best block %d", best)
	}
	best = 9
	c.local.answer(types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(8)}, nil), pool.PopN(math.MaxInt), nil)
	require.True(t, c.AwaitsL1Parent(ctx, parent), "a block awaiting its outcome")
}

// TestLocalRequeueSkipsReleased: a batch L1 confirmed (released, bodies
// kept) holds no reservation; a sequencer restart does not requeue its
// transactions but counts them spent.
func TestLocalRequeueSkipsReleased(t *testing.T) {
	out, in := held(addr(0xa), 0, Outbound, 1), held(addr(0xb), 0, Inbound, 2)
	l, block := answered(t, out, in)
	post := []byte{0xf}
	l.Outcome(outcome(block, &composepb.Outcome{Kind: &composepb.Outcome_Staged{Staged: post}}))
	keep, release := true, composepb.TxDisposition_TX_DISPOSITION_RELEASE
	l.Dispose(disposed(&composepb.BatchDisposition{BatchId: post, KeepReleased: &keep}, map[*Held]composepb.TxDisposition{out: release, in: release}, out, in))
	blocks, txs, spent := l.requeue()
	require.Equal(t, 1, blocks)
	require.Zero(t, txs)
	require.Equal(t, 2, spent)
	require.Empty(t, l.pool.PopN(math.MaxInt), "confirmed transactions queued again")
}

// TestLocalAnswerOverStaged: answering a height again returns the
// transactions of the block answered there before, staged or not,
// uncharged.
func TestLocalAnswerOverStaged(t *testing.T) {
	a, b := held(addr(0xa), 0, Inbound, 1), held(addr(0xb), 0, Inbound, 2)
	l, block := answered(t, a)
	l.Outcome(outcome(block, &composepb.Outcome{Kind: &composepb.Outcome_Staged{Staged: []byte{0xf}}}))
	push(t, l.pool, b, 0)
	other := block.Header()
	other.Extra = []byte{1}
	l.answer(types.NewBlockWithHeader(other, nil), l.pool.PopN(math.MaxInt), nil)
	require.Equal(t, []*Held{a}, l.pool.PopN(math.MaxInt), "the replaced block's")
	_, txs, _ := l.requeue()
	require.Equal(t, 1, txs)
	require.Equal(t, []*Held{b}, l.pool.PopN(math.MaxInt))
	require.Zero(t, a.Attempts)
}

// TestLocalRelease: a block awaiting its outcome gives its transactions back
// uncharged, released by its answer or with every other such block; a
// staged block keeps them in flight.
func TestLocalRelease(t *testing.T) {
	waiting, staged := held(addr(0xa), 0, Inbound, 1), held(addr(0xb), 0, Inbound, 2)
	l, block := answered(t, staged)
	l.Outcome(outcome(block, &composepb.Outcome{Kind: &composepb.Outcome_Staged{Staged: []byte{0xf}}}))
	push(t, l.pool, waiting, 0)
	next := types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(9)}, nil)
	rich := richOf(t, next)
	l.answer(next, l.pool.PopN(math.MaxInt), rich)

	l.release(richOf(t, block))
	l.release(&composepb.RichSyncBlock{})
	require.Zero(t, l.pool.Len(), "a staged block and an unknown one release nothing")
	l.release(rich)
	require.Equal(t, []*Held{waiting}, l.pool.PopN(math.MaxInt))
	require.Zero(t, waiting.Attempts)
	require.NotContains(t, l.answered, uint64(9))

	l.answer(next, []*Held{waiting}, nil)
	l.releaseUnstaged()
	require.Equal(t, []*Held{waiting}, l.pool.PopN(math.MaxInt))
	require.Contains(t, l.answered, uint64(8), "staged")
}

// richOf is the rich Sync answer carrying block.
func richOf(t *testing.T, block *types.Block) *composepb.RichSyncBlock {
	t.Helper()
	enc, err := rlp.EncodeToBytes(block)
	require.NoError(t, err)
	return &composepb.RichSyncBlock{Block: enc}
}

// TestLocalReleaseBindsToItsAnswer: the refusal of an answer releases that
// answer only, not a later answer of the same block, as after a sequencer
// restart.
func TestLocalReleaseBindsToItsAnswer(t *testing.T) {
	tx := held(addr(0xa), 0, Inbound, 1)
	pool := NewHeldPool()
	push(t, pool, tx, 0)
	l := NewLocal(pool, log.New())
	block := types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(8)}, nil)
	before, after := richOf(t, block), richOf(t, block)
	l.answer(block, pool.PopN(math.MaxInt), before)
	l.requeue()
	l.answer(block, pool.PopN(math.MaxInt), after)
	l.release(before)
	require.Contains(t, l.answered, uint64(8), "the later answer of the same block is not the refused one")
	l.release(after)
	require.NotContains(t, l.answered, uint64(8))
	require.Equal(t, []*Held{tx}, pool.PopN(math.MaxInt))
}
