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
	"math"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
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
	l.answer(block, pool.PopN(math.MaxInt))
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

func at(n uint64) *composepb.BatchDisposition { return &composepb.BatchDisposition{RefuseAt: &n} }

// TestLocalOutcome: NotPosted and BlockRefused return a block's
// transactions at once, BlockRefused charged; any other outcome names a
// committed block, whose transactions wait for their disposition. One
// naming another block at the height is not the composer's.
func TestLocalOutcome(t *testing.T) {
	charge := true
	for _, c := range []struct {
		name    string
		o       *composepb.Outcome
		other   bool
		queued  bool
		charged bool
	}{
		{name: "not posted", o: &composepb.Outcome{Kind: &composepb.Outcome_NotPosted{NotPosted: &composepb.Unit{}}}, queued: true},
		{name: "block refused", o: &composepb.Outcome{Kind: &composepb.Outcome_BlockRefused{BlockRefused: &composepb.Unit{}}}, queued: true, charged: true},
		{name: "staged", o: &composepb.Outcome{Kind: &composepb.Outcome_Staged{Staged: []byte{0xf}}}},
		{name: "prover failed", o: &composepb.Outcome{Kind: &composepb.Outcome_ProverFailed{ProverFailed: &composepb.ProverFailed{ChargeAttempt: &charge}}}},
		{name: "rejected", o: &composepb.Outcome{Kind: &composepb.Outcome_Rejected{Rejected: &composepb.Rejected{}}}},
		{name: "another block", o: &composepb.Outcome{Kind: &composepb.Outcome_NotPosted{NotPosted: &composepb.Unit{}}}, other: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			tx := held(addr(0xa), 0, Outbound, 1)
			l, block := answered(t, tx)
			if c.other {
				block = types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(8), Extra: []byte{1}}, nil)
			}
			l.Outcome(outcome(block, c.o))
			if c.queued {
				require.Equal(t, []*Held{tx}, l.pool.PopN(math.MaxInt))
				require.Equal(t, c.charged, tx.Attempts == 1)
				require.Empty(t, l.answered)
				return
			}
			require.Zero(t, l.pool.Len())
			require.Contains(t, l.answered, uint64(8))
			require.Equal(t, !c.other, tx.sync == 8, "the committed block holds it")
		})
	}
}

// TestLocalDispose: a batch's dispositions release, charge, requeue and
// forget its transactions. A refusal's culprit is evicted with the rest of
// its chain unless it ran; a staged batch is named by its posting; bodies
// released are kept while the ledger holds them.
func TestLocalDispose(t *testing.T) {
	const (
		release = composepb.TxDisposition_TX_DISPOSITION_RELEASE
		requeue = composepb.TxDisposition_TX_DISPOSITION_REQUEUE
		charged = composepb.TxDisposition_TX_DISPOSITION_CHARGE
		forget  = composepb.TxDisposition_TX_DISPOSITION_FORGET
		exclude = composepb.TxDisposition_TX_DISPOSITION_EXCLUDE
	)
	a, b := addr(0xa), addr(0xb)
	t.Run("a failed batch", func(t *testing.T) {
		spent, x, y := held(a, 0, Inbound, 1), held(a, 1, Inbound, 2), held(b, 0, Outbound, 3)
		l, _ := answered(t, spent, x, y)
		l.Dispose(disposed(at(8), map[*Held]composepb.TxDisposition{spent: release, x: charged, y: exclude}, spent, x, y))
		require.Equal(t, []*Held{x, y}, l.pool.PopN(math.MaxInt))
		require.Equal(t, []uint32{0, 1, 0}, []uint32{spent.Attempts, x.Attempts, y.Attempts})
		require.Empty(t, l.answered)
		l.pool.mu.Lock()
		require.NotContains(t, l.pool.inFlight, spent.Hash)
		l.pool.mu.Unlock()
	})
	for _, ran := range []bool{false, true} {
		t.Run(map[bool]string{false: "a refusal's culprit", true: "a culprit that ran"}[ran], func(t *testing.T) {
			culprit, behind, other := held(a, 0, Outbound, 1), held(a, 1, Outbound, 2), held(b, 0, Inbound, 3)
			queued := held(a, 2, Outbound, 4)
			l, block := answered(t, culprit, behind, other)
			push(t, l.pool, queued, 0)
			l.Outcome(outcome(block, &composepb.Outcome{Kind: &composepb.Outcome_Rejected{Rejected: &composepb.Rejected{Culprit: culprit.Hash[:]}}}))
			how := map[*Held]composepb.TxDisposition{culprit: requeue, behind: requeue, other: requeue}
			if ran {
				how[culprit] = release
			}
			l.Dispose(disposed(at(8), how, culprit, behind, other))
			if ran {
				require.Equal(t, []*Held{behind, other, queued}, l.pool.PopN(math.MaxInt), "its nonce is spent: the chain stands")
			} else {
				require.Equal(t, []*Held{other}, l.pool.PopN(math.MaxInt))
				require.True(t, l.pool.Holds(culprit.Hash), "the committed block held it")
			}
			require.Zero(t, culprit.Attempts+behind.Attempts+other.Attempts)
		})
	}
	t.Run("a staged batch released, then final", func(t *testing.T) {
		tx := held(a, 0, Outbound, 1)
		l, block := answered(t, tx)
		post := common.Hash{0xf}
		l.Outcome(outcome(block, &composepb.Outcome{Kind: &composepb.Outcome_Staged{Staged: post[:]}}))
		keep := true
		l.Dispose(disposed(&composepb.BatchDisposition{BatchId: post[:], KeepReleased: &keep}, map[*Held]composepb.TxDisposition{tx: release}, tx))
		require.True(t, l.pool.Holds(tx.Hash), "settled short of finality")
		l.Dispose(disposed(&composepb.BatchDisposition{BatchId: post[:]}, map[*Held]composepb.TxDisposition{tx: forget}, tx))
		require.False(t, l.pool.Holds(tx.Hash))
		require.Empty(t, l.answered)
		require.Empty(t, l.staged)
	})
	t.Run("a batch the composer did not stage", func(t *testing.T) {
		tx := held(a, 0, Inbound, 1)
		l, _ := answered(t, tx)
		l.Dispose(disposed(&composepb.BatchDisposition{BatchId: []byte{0xe}}, map[*Held]composepb.TxDisposition{tx: requeue}, tx))
		require.Zero(t, l.pool.Len())
		require.Contains(t, l.answered, uint64(8))
	})
}
