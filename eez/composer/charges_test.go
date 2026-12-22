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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/sequencer"
)

// The charge tests are ported from eez-rollup0
// crates/eez-composer/src/charges.rs at 4c29db4.

// counted is a held transaction's hash, attempts and exclusions.
type counted struct {
	hash                 common.Hash
	attempts, exclusions uint32
}

// exits is how many held transactions left for each of reasons so far.
func exits(reasons ...string) []uint64 {
	out := make([]uint64, 0, len(reasons))
	for _, r := range reasons {
		out = append(out, counterValue(fmt.Sprintf(`eez_held_exits_total{reason=%q}`, r)))
	}
	return out
}

func counts(p *HeldPool) []counted {
	var out []counted
	for _, tx := range all(p) {
		out = append(out, counted{tx.Hash, tx.Attempts, tx.Exclusions})
	}
	return out
}

// TestChargeAtTheBound: each kind of charge counts on its own: a transaction
// reaching its bound leaves with the later nonces of its chain; the other
// direction and other senders stay.
func TestChargeAtTheBound(t *testing.T) {
	a, b := addr(0xa), addr(0xb)
	for _, exclusion := range []bool{false, true} {
		p := poolOn()
		root := held(a, 0, Inbound, 1)
		one, reason := counted{common.Hash{2}, 1, 0}, "attempts"
		if exclusion {
			reason = "exclusions"
			root.Exclusions, one = maxExclusions-1, counted{common.Hash{2}, 0, 1}
		} else {
			root.Attempts = maxAttempts - 1
		}
		for _, tx := range []*Held{root, held(b, 0, Inbound, 2), held(a, 1, Inbound, 3), held(a, 0, Outbound, 4), held(a, 2, Inbound, 5)} {
			push(t, p, tx, 0)
		}
		before := exits(reason, "behind_evicted")
		charged, evicted := charge(p, log.New(), []common.Hash{{2}, {1}, {3}}, at(5, 0x55), exclusion)
		require.Equal(t, []uint64{before[0] + 1, before[1] + 2}, exits(reason, "behind_evicted"))
		require.Equal(t, [2]int{1, 3}, [2]int{charged, evicted}, "exclusion %t", exclusion)
		require.Equal(t, []counted{one, {common.Hash{4}, 0, 0}}, counts(p), "exclusion %t", exclusion)
	}
}

// TestChargeOfAStandingBlock: a charge names a block the sequencer found does
// not stay on the chain as built, so at the bound it evicts a transaction and
// a later nonce built into it while it is still canonical here. One built into
// another block, at the same height too, is skipped.
func TestChargeOfAStandingBlock(t *testing.T) {
	block := at(5, 0x55)
	p := poolOn(block)
	bounded, behind, moved := held(addr(0xa), 0, Inbound, 1), held(addr(0xa), 1, Inbound, 2), held(addr(0xb), 0, Inbound, 3)
	bounded.Attempts = maxAttempts - 1
	for _, tx := range []*Held{bounded, behind, moved} {
		push(t, p, tx, 0)
	}
	p.RecordBlock([]*Held{bounded, behind}, block)
	p.RecordBlock([]*Held{moved}, at(5, 0x99))
	charged, evicted := charge(p, log.New(), []common.Hash{bounded.Hash, moved.Hash}, block, false)
	require.Equal(t, [2]int{0, 2}, [2]int{charged, evicted})
	require.Equal(t, []counted{{moved.Hash, 0, 0}}, counts(p))
}

// framed is the block reference of b in a frame.
func framed(number uint64, b byte) *composepb.BlockRef {
	hash := common.Hash{b}
	return &composepb.BlockRef{Number: &number, Hash: hash[:]}
}

// charging returns a composer whose pool holds txs, built into block 8.
func charging(t *testing.T, txs ...*Held) *Composer {
	t.Helper()
	p := poolOn(at(8, 0x88))
	for _, tx := range txs {
		push(t, p, tx, 0)
	}
	p.RecordBlock(txs, at(8, 0x88))
	return NewComposer(&Batcher{}, nil, &CrossChain{Pool: p}, log.New())
}

// TestOutcome: a block refused, a rejection without a culprit and a provers'
// failure that charges count an attempt against each transaction built into
// the block; a rejection evicts its culprit's chain and charges nothing. One
// naming another block at the height charges nothing.
func TestOutcome(t *testing.T) {
	yes, no := true, false
	rejected := func(culprit []byte) *composepb.Outcome {
		return &composepb.Outcome{Kind: &composepb.Outcome_Rejected{Rejected: &composepb.Rejected{Culprit: culprit}}}
	}
	x, behind, y := common.Hash{1}, common.Hash{2}, common.Hash{3}
	uncharged, charged := []counted{{x, 0, 0}, {behind, 0, 0}, {y, 0, 0}}, []counted{{x, 1, 0}, {behind, 0, 0}, {y, 1, 0}}
	for _, c := range []struct {
		name string
		o    *composepb.Outcome
		hash byte
		want []counted
	}{
		{"block refused", &composepb.Outcome{Kind: &composepb.Outcome_BlockRefused{BlockRefused: &composepb.Unit{}}}, 0x88, charged},
		{"prover failed, charged", &composepb.Outcome{Kind: &composepb.Outcome_ProverFailed{ProverFailed: &composepb.ProverFailed{ChargeAttempt: &yes}}}, 0x88, charged},
		{"prover failed, uncharged", &composepb.Outcome{Kind: &composepb.Outcome_ProverFailed{ProverFailed: &composepb.ProverFailed{ChargeAttempt: &no}}}, 0x88, uncharged},
		{"rejected", rejected(nil), 0x88, charged},
		{"rejected for a culprit", rejected(x[:]), 0x88, []counted{{y, 0, 0}}},
		{"rejected for one it does not hold", rejected(behind[:]), 0x88, charged},
		{"another block", rejected(x[:]), 0x99, uncharged},
	} {
		t.Run(c.name, func(t *testing.T) {
			a := addr(0xa)
			comp := charging(t)
			p := comp.x.Pool
			txs := []*Held{held(a, 0, Outbound, 1), held(a, 1, Outbound, 2), held(addr(0xb), 0, Inbound, 3)}
			for _, tx := range txs {
				push(t, p, tx, 0)
			}
			p.RecordBlock([]*Held{txs[0], txs[2]}, at(8, 0x88))
			c.o.Block = framed(8, c.hash)
			before := exits("refused", "behind_refused")
			comp.Outcome(c.o)
			require.Equal(t, c.want, counts(p))
			gone := uint64(len(txs)-len(c.want)) / 2
			require.Equal(t, []uint64{before[0] + gone, before[1] + gone}, exits("refused", "behind_refused"))
		})
	}
}

// TestDispose: a disposition charges its transactions an attempt or an
// exclusion, about the batch's block, and none it does not name.
func TestDispose(t *testing.T) {
	x, y, z, bounded := held(addr(1), 0, Inbound, 1), held(addr(2), 0, Outbound, 2), held(addr(3), 0, Inbound, 3), held(addr(4), 0, Inbound, 4)
	bounded.Exclusions = maxExclusions - 1
	c := charging(t, x, y, z, bounded)
	batch := common.Hash{0xf}
	dispose := func(block byte, how composepb.TxDisposition, txs ...*Held) *composepb.BatchDisposition {
		d := &composepb.BatchDisposition{BatchId: batch[:], Block: framed(8, block)}
		for _, tx := range txs {
			d.Txs = append(d.Txs, &composepb.DisposedTx{Hash: tx.Hash[:], Disposition: how})
		}
		return d
	}
	c.Dispose(&composepb.Dispose{Dispositions: []*composepb.BatchDisposition{
		dispose(0x88, composepb.TxDisposition_TX_DISPOSITION_CHARGE, x),
		dispose(0x88, composepb.TxDisposition_TX_DISPOSITION_EXCLUDE, y, bounded),
		dispose(0x99, composepb.TxDisposition_TX_DISPOSITION_CHARGE, x, z),
		dispose(0x88, composepb.TxDisposition_TX_DISPOSITION_UNSPECIFIED, z),
	}})
	require.Equal(t, []counted{{x.Hash, 1, 0}, {y.Hash, 0, 1}, {z.Hash, 0, 0}}, counts(c.x.Pool))
}

// TestAwaitsL1Parent: a rich Sync ticket waits for the L1 parent only while a
// drain may take a held transaction and the L1 node is below the parent; at it
// or past it, waiting gains nothing.
func TestAwaitsL1Parent(t *testing.T) {
	ctx := t.Context()
	pool := poolOn(at(8, 0x88))
	var best uint64 = 9
	c := NewComposer(&Batcher{}, nil, &CrossChain{Pool: pool, L1Head: func(context.Context) (*l1.Header, error) {
		return &l1.Header{Number: best}, nil
	}}, log.New())
	parent := sequencer.L1Ref{Number: 10}
	require.False(t, c.AwaitsL1Parent(ctx, parent), "nothing to compose")
	tx := held(addr(0xa), 0, Outbound, 1)
	push(t, pool, tx, 0)
	require.True(t, c.AwaitsL1Parent(ctx, parent))
	for _, best = range []uint64{10, 11} {
		require.False(t, c.AwaitsL1Parent(ctx, parent), "best block %d", best)
	}
	best = 9
	pool.RecordBlock([]*Held{tx}, at(8, 0x88))
	require.False(t, c.AwaitsL1Parent(ctx, parent), "its block stands")
}
