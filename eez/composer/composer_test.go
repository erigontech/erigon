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
	"bytes"
	"context"
	"crypto/ecdsa"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/compose/composepb"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/follower"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/l1/post"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/prove"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/execution/types"
)

func TestDecide(t *testing.T) {
	c := &Composer{cfg: Config{K: 4, MaxBlocks: 8}}
	const ts, target = 1000, 50
	for _, r := range []struct {
		name         string
		cursor, sync uint64
		mode         sequencer.Mode
		target       uint64
		inFlight     bool
		want         emission
	}{
		{"steady", 0, 8, sequencer.ModeSteady, target, false, emission{kind: emitAnchor, cursor: 0, sync: 8, target: post.Target{Block: target, Time: ts}}},
		{"catch-up", 0, 8, sequencer.ModeCatchup, target, false, emission{kind: emitAnchor, cursor: 0, sync: 8, target: post.Target{Block: target}}},
		{"empty", 0, 8, sequencer.ModeEmpty, 0, false, emission{}},
		{"in flight", 0, 8, sequencer.ModeSteady, target, true, emission{}},
		{"cap", 4, 12, sequencer.ModeSteady, target, false, emission{kind: emitAnchor, cursor: 4, sync: 12, target: post.Target{Block: target, Time: ts}}},
		{"backlog", 0, 12, sequencer.ModeSteady, target, false, emission{kind: emitChunk, cursor: 0, sync: 12, target: post.Target{Block: target}}},
		{"backlog in catch-up", 0, 12, sequencer.ModeCatchup, target, false, emission{kind: emitChunk, cursor: 0, sync: 12, target: post.Target{Block: target}}},
		{"backlog of an empty slot", 0, 12, sequencer.ModeEmpty, 0, false, emission{kind: emitChunk, cursor: 0, sync: 12}},
		{"backlog in flight", 0, 12, sequencer.ModeSteady, target, true, emission{}},
	} {
		t.Run(r.name, func(t *testing.T) {
			require.Equal(t, r.want, c.decide(r.cursor, r.sync, ts, r.target, r.mode, r.inFlight))
		})
	}
}

var testSigner = types.LatestSignerForChainID(uint256.NewInt(6290))

// testChain is a chain of blocks 0..n, those in full carrying a transfer.
// As the node's block reader does, it reads no block above its head.
type testChain struct {
	blocks []*types.Block
	head   uint64
	// reads counts the blocks and headers read.
	reads atomic.Int64
}

func newTestChain(t *testing.T, n uint64, full ...uint64) *testChain {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	c := &testChain{}
	var parent common.Hash
	for i := range n + 1 {
		h := &types.Header{Number: *uint256.NewInt(i), ParentHash: parent, Time: 1000 + 2*i, TxHash: empty.RootHash, Extra: []byte{}}
		var txs []types.Transaction
		for _, f := range full {
			if f == i {
				to := common.Address{1}
				tx, err := types.SignTx(&types.LegacyTx{CommonTx: types.CommonTx{Nonce: i, GasLimit: 21000, To: &to, Data: bytes.Repeat([]byte{1}, 200)}}, *testSigner, key)
				require.NoError(t, err)
				txs = []types.Transaction{tx}
			}
		}
		b := types.NewBlock(h, txs, nil, nil, nil, nil)
		c.blocks = append(c.blocks, b)
		parent = b.Hash()
	}
	c.head = n
	return c
}

func (c *testChain) BlockByNumber(_ context.Context, n uint64) (*types.Block, error) {
	c.reads.Add(1)
	if n > c.head {
		return nil, nil
	}
	return c.blocks[n], nil
}

func (c *testChain) HeaderByNumber(ctx context.Context, n uint64) (*types.Header, error) {
	b, err := c.BlockByNumber(ctx, n)
	if b == nil {
		return nil, err
	}
	return b.Header(), err
}

func (c *testChain) header(n uint64) *types.Header { return c.blocks[n].Header() }

type witnessStore struct{ missing map[uint64]bool }

func (w witnessStore) Get(_ context.Context, n uint64, _ common.Hash) (json.RawMessage, error) {
	if w.missing[n] {
		return nil, nil
	}
	return json.RawMessage(`{"state":["0x01"],"codes":[],"keys":["0x02"],"headers":[]}`), nil
}

var testProof = bytes.Repeat([]byte{0x11}, 65)

type proven struct {
	l1Parent   common.Hash
	time       uint64
	from, to   uint64
	batch      *protocol.ProofSystemBatch
	start      time.Time
	per        time.Duration
	witnessed  []uint64
	witnessErr error
}

type testProver struct {
	mu     sync.Mutex
	proven []proven
	err    error
	// before runs as a session begins.
	before func()
	// attesting, when set, are the proof systems that attest, else all of
	// the batch's.
	attesting []common.Address
}

func (p *testProver) ProveBy(ctx context.Context, w *prove.Window, start time.Time, per time.Duration) ([]prove.Attestation, error) {
	if p.before != nil {
		p.before()
	}
	got := proven{l1Parent: w.L1Parent, time: w.Time, from: w.From, to: w.To, batch: w.Batch, start: start, per: per}
	if w.Anchor == nil || w.Anchor.Number.Uint64()+1 != w.From {
		return nil, errors.New("window without its anchor")
	}
	if uint64(len(w.Hashes)) != w.To-w.From+1 {
		return nil, errors.New("window without its hashes")
	}
	for n := w.From; n <= w.To; n++ {
		b, wit, err := w.Block(ctx, n)
		if err == nil && b.Hash() != w.Hashes[n-w.From] {
			err = fmt.Errorf("block %d is not the window's", n)
		}
		if err != nil {
			got.witnessErr = err
			break
		}
		if b.NumberU64() == n && wit != nil && len(wit.State) == 1 && len(wit.Keys) == 1 {
			got.witnessed = append(got.witnessed, n)
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.proven = append(p.proven, got)
	if got.witnessErr != nil {
		return nil, got.witnessErr
	}
	if p.err != nil {
		return nil, p.err
	}
	attesting := p.attesting
	if attesting == nil {
		attesting = w.Batch.ProofSystems
	}
	var atts []prove.Attestation
	for _, ps := range attesting {
		atts = append(atts, prove.Attestation{ProofSystem: ps, Proof: append(bytes.Clone(testProof), ps[0])})
	}
	return atts, nil
}

type testPoster struct {
	key     *ecdsa.PrivateKey
	mu      sync.Mutex
	inputs  [][]byte
	gas     []uint64
	txs     []types.Transaction
	sent    []post.Target
	bundles [][]common.Hash
	sends   int
	err     error
	// pooled has the postings sent through the mempool.
	pooled bool
	// hang has Sign wait for its context.
	hang bool
}

func (p *testPoster) Sign(ctx context.Context, input []byte, gas uint64) (types.Transaction, error) {
	if p.hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	to := common.Address{0xee}
	tx, err := types.SignTx(&types.DynamicFeeTransaction{CommonTx: types.CommonTx{Nonce: uint64(len(p.inputs)), GasLimit: gas, To: &to, Data: input}, ChainID: *uint256.NewInt(1)}, *types.LatestSignerForChainID(uint256.NewInt(1)), p.key)
	if err != nil {
		return nil, err
	}
	p.inputs, p.gas, p.txs = append(p.inputs, input), append(p.gas, gas), append(p.txs, tx)
	return tx, nil
}

func (p *testPoster) Send(_ context.Context, txs []types.Transaction, target post.Target) (post.Sent, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sends++
	p.sent = append(p.sent, target)
	var hashes []common.Hash
	for _, tx := range txs {
		hashes = append(hashes, tx.Hash())
	}
	p.bundles = append(p.bundles, hashes)
	if errors.Is(p.err, post.ErrUnsure) {
		return post.Sent{Block: max(target.Block, 99), Pooled: true}, p.err
	}
	if p.err != nil {
		return post.Sent{}, p.err
	}
	return post.Sent{Block: max(target.Block, 99), Time: target.Time, Pooled: p.pooled}, nil
}

func (p *testPoster) fail(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.err = err
}

// targets returns the targets of the postings signed so far, once all are
// sent.
func (h *harness) targets(t *testing.T) []post.Target {
	t.Helper()
	p := h.poster
	require.Eventually(t, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.sends == len(p.inputs)
	}, 5*time.Second, time.Millisecond)
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.sent)
}

func (h *harness) resolution(height uint64) (Resolution, bool) {
	h.c.ledger.mu.Lock()
	defer h.c.ledger.mu.Unlock()
	e := h.c.ledger.entries[height]
	if e == nil {
		return Pending, false
	}
	return e.resolution, true
}

// quiet is an L1 on which no posting lands before the observers stop.
type quiet struct{}

func (quiet) HeaderByNumber(_ context.Context, n uint64) (*l1.Header, error) {
	return &l1.Header{Number: n}, nil
}

func (quiet) Head(context.Context) (*l1.Header, error)                  { return &l1.Header{Number: 1}, nil }
func (quiet) Receipt(context.Context, common.Hash) (*l1.Receipt, error) { return nil, nil }
func (quiet) HasTransaction(context.Context, common.Hash) (bool, error) { return false, nil }

type harness struct {
	chain  *testChain
	prover *testProver
	poster *testPoster
	cursor atomic.Uint64
	final  atomic.Uint64
	c      *Composer
	// l1Final is L1's last finalized block.
	l1Final atomic.Uint64
	// rewound are the blocks headTo moved the head back to.
	rewound []common.Hash
}

func newHarness(t *testing.T, chain *testChain, maxBlocks uint64, node Receipts) *harness {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	h := &harness{chain: chain, prover: &testProver{}, poster: &testPoster{key: key}}
	if node == nil {
		node = quiet{}
	}
	cfg := Config{
		Batcher: &Batcher{RollupID: 1, ProofSystems: []common.Address{{0xab}}, Signer: testSigner},
		K:       4, MaxBlocks: maxBlocks, MaxGas: MaxPostBatchGas, Proof: time.Second, Slack: 100 * time.Millisecond,
	}
	obs := &Observer{Node: node, RollupID: 1, EEZ: eezL1, Every: time.Millisecond, Logger: log.New()}
	headTo := func(_ context.Context, hash common.Hash) error {
		h.rewound = append(h.rewound, hash)
		return nil
	}
	h.c = New(cfg, chain, witnessStore{}, h.prover, h.poster, obs, h.cursor.Load, h.final.Load, h.l1Final.Load, headTo, log.New())
	t.Cleanup(h.c.Close)
	return h
}

// begin records p in the ledger as the batch of a rich Sync block the
// composer answered, staged when p has a posting.
func (h *harness) begin(p Posted[*Held]) uint64 {
	if l := h.c.local; l != nil && len(p.Txs) > 0 {
		a := &answer{txs: slices.Clone(p.Txs)}
		if p.Terminal != nil {
			a.block = p.Terminal.Hash()
		}
		l.answered[p.Height] = a
		if p.Post != (common.Hash{}) {
			l.staged[p.Post] = p.Height
		}
	}
	return h.c.ledger.Begin(p)
}

// refusedFor is the outcome of the Sync block terminal, refused for
// culprit.
func refusedFor(terminal *types.Header, culprit *Held) *composepb.Outcome {
	return &composepb.Outcome{Block: blockRef(terminal.Number.Uint64(), terminal.Hash()), Kind: &composepb.Outcome_Rejected{Rejected: &composepb.Rejected{Culprit: culprit.Hash[:]}}}
}

// slot runs the Sync slot at sync the way the sequencer does.
func (h *harness) slot(t *testing.T, sync, target uint64, mode sequencer.Mode) {
	t.Helper()
	ctx := t.Context()
	h.c.RecoverFailed(ctx)
	ts := h.chain.header(sync).Time
	var l1Parent sequencer.L1Ref
	if target > 0 {
		l1Parent.Number = target - 1
	}
	require.Equal(t, sequencer.Composed{Empty: true}, h.c.ComposeSyncSlot(ctx, h.chain.header(sync-1), ts, l1Parent, mode))
	h.c.SyncCommitted(ctx, h.chain.header(sync))
}

// requireWindow checks the posting of blocks from..to: proven over the
// window with its witnesses, posted with the proof, settling the cursor's
// block to the terminal.
func (h *harness) requireWindow(t *testing.T, i int, from, to uint64, target post.Target) {
	t.Helper()
	p := h.prover.proven[i]
	require.Equal(t, [2]uint64{from, to}, [2]uint64{p.from, p.to})
	var want []uint64
	for n := from; n <= to; n++ {
		want = append(want, n)
	}
	require.Equal(t, want, p.witnessed)
	u := p.batch.Entries[0].RollupUpdates[0]
	require.Equal(t, h.chain.blocks[from-1].Hash(), u.CurrentRoot)
	require.Equal(t, h.chain.blocks[to].Hash(), u.NewRoot)
	require.Equal(t, [][]byte{append(bytes.Clone(testProof), 0xab)}, p.batch.Proofs)
	input, err := protocol.EncodePostAndVerifyBatch(p.batch)
	require.NoError(t, err)
	require.Equal(t, input, h.poster.inputs[i])
	require.Equal(t, uint64(MaxPostBatchGas), h.poster.gas[i])
	require.Equal(t, target, h.targets(t)[i])
}

func TestComposerPostsAnAnchor(t *testing.T) {
	h := newHarness(t, newTestChain(t, 16, 3, 9), 8, nil)
	h.slot(t, 8, 50, sequencer.ModeSteady)
	require.Len(t, h.targets(t), 1)
	ts := h.chain.header(8).Time
	h.requireWindow(t, 0, 1, 8, post.Target{Block: 50, Time: ts})
	p := h.prover.proven[0]
	require.Equal(t, time.Unix(int64(ts), 0).Add(-100*time.Millisecond-time.Second), p.start)
	require.Equal(t, time.Second, p.per)
	at, ok := h.c.ledger.Blocking(0)
	require.True(t, ok)
	require.Equal(t, uint64(8), at)
	require.Equal(t, h.poster.txs[0].Hash(), h.c.ledger.entries[8].Post)
	kept := h.c.ledger.entries[8].Batch
	require.Equal(t, h.prover.proven[0].batch.Entries, kept.Entries)
	require.Nil(t, kept.CallData, "the ledger keeps no DA")
	require.Nil(t, kept.Proofs)

	// One batch in flight: derivation must pass it first.
	h.slot(t, 12, 52, sequencer.ModeSteady)
	require.Len(t, h.targets(t), 1)
	h.cursor.Store(8)
	h.slot(t, 16, 54, sequencer.ModeSteady)
	require.Len(t, h.targets(t), 2)
	h.requireWindow(t, 1, 9, 16, post.Target{Block: 54, Time: h.chain.header(16).Time})
}

func TestComposerCatchup(t *testing.T) {
	h := newHarness(t, newTestChain(t, 8), 8, nil)
	before := time.Now()
	h.slot(t, 8, 50, sequencer.ModeCatchup)
	h.requireWindow(t, 0, 1, 8, post.Target{Block: 50})
	p := h.prover.proven[0]
	require.Zero(t, p.per)
	require.WithinRange(t, p.start, before.Add(time.Second), time.Now().Add(time.Second))
}

func TestComposerEmptySlot(t *testing.T) {
	h := newHarness(t, newTestChain(t, 8), 8, nil)
	h.slot(t, 8, 0, sequencer.ModeEmpty)
	require.Empty(t, h.prover.proven)
	require.Empty(t, h.targets(t))
	_, ok := h.c.ledger.Blocking(0)
	require.False(t, ok)
}

// TestComposerChunk: a backlog over the cap posts up to the highest empty
// grid block within it, here block 4, as block 8 carries a transfer.
func TestComposerChunk(t *testing.T) {
	h := newHarness(t, newTestChain(t, 12, 2, 8), 8, nil)
	h.slot(t, 12, 50, sequencer.ModeSteady)
	require.Len(t, h.targets(t), 1)
	h.requireWindow(t, 0, 1, 4, post.Target{Block: 50})
	require.Zero(t, h.prover.proven[0].per)
	at, ok := h.c.ledger.Blocking(0)
	require.True(t, ok)
	require.Equal(t, uint64(4), at)
}

// TestComposerFallsBackToAChunk: an anchor over the gas limit gives way to
// the largest chunk within it, unpinned at the slot's L1 block.
func TestComposerFallsBackToAChunk(t *testing.T) {
	chain := newTestChain(t, 12, 9, 10, 11)
	h := newHarness(t, chain, 12, nil)
	chunk, err := h.c.cfg.Batcher.AnchorBatch(chain.blocks[0].Hash(), chain.blocks[1:9])
	require.NoError(t, err)
	h.c.cfg.MaxGas, err = PostBatchGas(chunk)
	require.NoError(t, err)
	h.slot(t, 12, 50, sequencer.ModeSteady)
	require.Len(t, h.targets(t), 1)
	p := h.prover.proven[0]
	require.Equal(t, [2]uint64{1, 8}, [2]uint64{p.from, p.to})
	require.Equal(t, post.Target{Block: 50}, h.targets(t)[0])
	require.Equal(t, h.c.cfg.MaxGas, h.poster.gas[0])
}

func TestComposerPostsNothingItCannotProve(t *testing.T) {
	t.Run("prover failure", func(t *testing.T) {
		h := newHarness(t, newTestChain(t, 12), 8, nil)
		h.prover.err = errors.New("prover down")
		h.slot(t, 8, 50, sequencer.ModeSteady)
		require.NotEmpty(t, h.prover.proven)
		require.Empty(t, h.targets(t))
		_, ok := h.c.ledger.Blocking(0)
		require.False(t, ok)
		h.prover.err = nil
		h.slot(t, 12, 52, sequencer.ModeSteady)
		require.Len(t, h.targets(t), 1)
	})
	t.Run("missing witness", func(t *testing.T) {
		h := newHarness(t, newTestChain(t, 8), 8, nil)
		// Block 3 is in the anchor's window and in the chunk's after it.
		h.c.witnesses = witnessStore{missing: map[uint64]bool{3: true}}
		h.slot(t, 8, 50, sequencer.ModeSteady)
		require.Empty(t, h.targets(t))
		require.Len(t, h.prover.proven, 2)
		for _, p := range h.prover.proven {
			require.ErrorContains(t, p.witnessErr, "no witness of block 3")
		}
		require.Equal(t, []common.Hash{h.chain.blocks[2].Hash()}, h.rewound, "the head moves below the block to rebuild it")
	})
	t.Run("send failure", func(t *testing.T) {
		h := newHarness(t, newTestChain(t, 12), 12, nil)
		h.poster.fail(errors.New("builder down"))
		h.slot(t, 8, 50, sequencer.ModeSteady)
		require.Eventually(t, func() bool { r, _ := h.resolution(8); return r == Failed }, 5*time.Second, time.Millisecond)
		h.poster.fail(nil)
		h.slot(t, 12, 52, sequencer.ModeSteady)
		require.Len(t, h.targets(t), 2)
		h.requireWindow(t, 1, 1, 12, post.Target{Block: 52, Time: h.chain.header(12).Time})
	})
	t.Run("another block committed", func(t *testing.T) {
		h := newHarness(t, newTestChain(t, 8), 8, nil)
		ctx := t.Context()
		h.c.ComposeSyncSlot(ctx, h.chain.header(7), h.chain.header(8).Time, sequencer.L1Ref{Number: 49}, sequencer.ModeSteady)
		h.c.SyncCommitted(ctx, h.chain.header(7))
		require.Empty(t, h.prover.proven)
	})
}

// TestComposerRewoundUnder: blocks a rewind took after the slot was decided
// fail its posting, and none reads as a block without a witness.
func TestComposerRewoundUnder(t *testing.T) {
	t.Run("before the posting", func(t *testing.T) {
		h := newHarness(t, newTestChain(t, 8), 8, nil)
		ctx := t.Context()
		h.c.ComposeSyncSlot(ctx, h.chain.header(7), h.chain.header(8).Time, sequencer.L1Ref{Number: 49}, sequencer.ModeSteady)
		h.chain.head = 2
		h.c.SyncCommitted(ctx, h.chain.header(8))
		require.Empty(t, h.prover.proven)
		require.Empty(t, h.targets(t))
		require.Empty(t, h.rewound)
	})
	t.Run("while proving", func(t *testing.T) {
		h := newHarness(t, newTestChain(t, 8), 8, nil)
		h.prover.before = func() { h.chain.head = 2 }
		h.slot(t, 8, 50, sequencer.ModeSteady)
		require.Len(t, h.prover.proven, 1)
		require.ErrorContains(t, h.prover.proven[0].witnessErr, "no canonical block 3")
		require.Empty(t, h.targets(t))
		require.Empty(t, h.rewound)
	})
}

func TestComposerRecovers(t *testing.T) {
	t.Run("a failed batch posts again", func(t *testing.T) {
		h := newHarness(t, newTestChain(t, 12), 12, nil)
		h.slot(t, 8, 50, sequencer.ModeSteady)
		h.targets(t)
		h.c.ledger.MarkFailed(8, h.poster.txs[0].Hash(), false)
		h.slot(t, 12, 52, sequencer.ModeSteady)
		require.Len(t, h.targets(t), 2)
		h.requireWindow(t, 1, 1, 12, post.Target{Block: 52, Time: h.chain.header(12).Time})
	})
	t.Run("an L1 reorg rolls a settlement out", func(t *testing.T) {
		node := &rolling{}
		h := newHarness(t, newTestChain(t, 12), 12, node)
		h.slot(t, 8, 50, sequencer.ModeSteady)
		// Sends run off the slot: the first is sent before the second.
		h.targets(t)
		h.c.ledger.MarkSettled(8, h.poster.txs[0].Hash())
		h.cursor.Store(8)
		h.c.RecoverFailed(t.Context())
		h.cursor.Store(4)
		h.c.RecoverFailed(t.Context())
		// Off L1 and out of the node's pool, its posting fails once L1 moves
		// on; the recovery that watches it again takes the verdict when it
		// comes first.
		require.Eventually(t, func() bool {
			node.head.Add(1)
			r, ok := h.resolution(8)
			return !ok || r == Failed
		}, 5*time.Second, time.Millisecond)
		h.slot(t, 12, 52, sequencer.ModeSteady)
		require.Len(t, h.targets(t), 2)
		h.requireWindow(t, 1, 5, 12, post.Target{Block: 52, Time: h.chain.header(12).Time})
	})
	t.Run("finality ends a settlement", func(t *testing.T) {
		h := newHarness(t, newTestChain(t, 8), 8, nil)
		h.slot(t, 8, 50, sequencer.ModeSteady)
		h.c.ledger.MarkSettled(8, h.poster.txs[0].Hash())
		h.cursor.Store(8)
		h.final.Store(8)
		h.c.RecoverFailed(t.Context())
		require.Empty(t, h.c.ledger.entries)
	})
}

// settling is an L1 on which every posting settles at its terminal.
type settling struct {
	terminal common.Hash
	t        *testing.T
}

func (s settling) HeaderByNumber(_ context.Context, n uint64) (*l1.Header, error) {
	return &l1.Header{Number: n}, nil
}

func (s settling) Head(context.Context) (*l1.Header, error) { return &l1.Header{Number: 1}, nil }

func (settling) HasTransaction(context.Context, common.Hash) (bool, error) { return true, nil }

func (s settling) Receipt(context.Context, common.Hash) (*l1.Receipt, error) {
	return receipt(1, batchPosted(s.t, eezL1), performed(s.t, eezL1, 1, s.terminal)), nil
}

func TestComposerObserves(t *testing.T) {
	chain := newTestChain(t, 8)
	h := newHarness(t, chain, 8, settling{terminal: chain.blocks[8].Hash(), t: t})
	h.slot(t, 8, 50, sequencer.ModeSteady)
	require.Eventually(t, func() bool {
		h.c.ledger.mu.Lock()
		defer h.c.ledger.mu.Unlock()
		e := h.c.ledger.entries[8]
		return e != nil && e.resolution == Settled
	}, 5*time.Second, time.Millisecond)
}

// TestComposerWaitsOnAPooledPosting: a posting sent through the mempool
// holds the gate while the node has it, up to pooledGrace L1 blocks past its
// target; past them it fails, and the next posting replaces it at its nonce.
func TestComposerWaitsOnAPooledPosting(t *testing.T) {
	node := &rolling{}
	node.head.Store(99)
	node.has.Store(true)
	h := newHarness(t, newTestChain(t, 12), 12, node)
	h.poster.pooled = true
	h.slot(t, 8, 50, sequencer.ModeSteady)
	require.Len(t, h.targets(t), 1)
	node.head.Store(99 + pooledGrace)
	asked := node.asked.Load()
	require.Eventually(t, func() bool { return node.asked.Load() > asked+20 }, 5*time.Second, time.Millisecond)
	r, ok := h.resolution(8)
	require.True(t, ok)
	require.Equal(t, Pending, r)
	h.slot(t, 12, 52, sequencer.ModeSteady)
	require.Len(t, h.targets(t), 1, "the pooled posting holds the gate within its grace")
	node.head.Store(100 + pooledGrace)
	require.Eventually(t, func() bool { r, _ := h.resolution(8); return r == Failed }, 5*time.Second, time.Millisecond)
	h.slot(t, 12, 52, sequencer.ModeSteady)
	require.Len(t, h.targets(t), 2)
	h.requireWindow(t, 1, 1, 12, post.Target{Block: 52, Time: h.chain.header(12).Time})
}

// TestComposerAuditsLandedSettlements: finality audits the posting of a
// settlement that landed, not one derivation passed without it.
func TestComposerAuditsLandedSettlements(t *testing.T) {
	t.Run("landed", func(t *testing.T) {
		chain := newTestChain(t, 8)
		node := newLanding(t, chain.blocks[8].Hash())
		h := newHarness(t, chain, 8, node)
		h.slot(t, 8, 50, sequencer.ModeSteady)
		require.Eventually(t, func() bool { r, _ := h.resolution(8); return r == Settled }, 5*time.Second, time.Millisecond)
		h.cursor.Store(8)
		h.final.Store(8)
		asked := node.asked.Load()
		h.c.RecoverFailed(t.Context())
		h.c.Close()
		require.Equal(t, asked+1, node.asked.Load(), "audited")
	})
	t.Run("passed without landing", func(t *testing.T) {
		node := &rolling{}
		node.head.Store(1000)
		h := newHarness(t, newTestChain(t, 8), 8, node)
		h.slot(t, 8, 50, sequencer.ModeSteady)
		require.Eventually(t, func() bool { r, _ := h.resolution(8); return r == Failed }, 5*time.Second, time.Millisecond)
		h.cursor.Store(8)
		h.final.Store(8)
		asked := node.asked.Load()
		h.c.RecoverFailed(t.Context())
		h.c.Close()
		_, ok := h.resolution(8)
		require.False(t, ok, "finalized")
		require.Equal(t, asked, node.asked.Load(), "not audited")
	})
}

// TestComposerChunkReadsOnce: falling back from a backlog to its smallest
// chunk reads the backlog's blocks once, not once per larger candidate.
func TestComposerChunkReadsOnce(t *testing.T) {
	const sync = 48
	var full []uint64
	for n := uint64(1); n < sync; n++ {
		if n%4 != 0 {
			full = append(full, n)
		}
	}
	chain := newTestChain(t, sync, full...)
	h := newHarness(t, chain, sync, nil)
	small, err := h.c.cfg.Batcher.AnchorBatch(chain.blocks[0].Hash(), chain.blocks[1:5])
	require.NoError(t, err)
	h.c.cfg.MaxGas, err = PostBatchGas(small)
	require.NoError(t, err)
	h.slot(t, sync, 50, sequencer.ModeSteady)
	require.Len(t, h.targets(t), 1)
	require.Equal(t, [2]uint64{1, 4}, [2]uint64{h.prover.proven[0].from, h.prover.proven[0].to})
	// The anchor's blocks, the chunk's below it, the cursor and the window's.
	require.LessOrEqual(t, chain.reads.Load(), int64(sync+(sync-4)+1+4))
}

// TestComposerWatchesAnUnsureSend: a posting whose send failed without an
// answer may have reached L1: it holds the gate while the node has it, and
// fails once the node has lost it.
func TestComposerWatchesAnUnsureSend(t *testing.T) {
	node := &rolling{}
	node.head.Store(99)
	node.has.Store(true)
	h := newHarness(t, newTestChain(t, 12), 12, node)
	h.poster.fail(fmt.Errorf("%w: connection reset", post.ErrUnsure))
	h.slot(t, 8, 50, sequencer.ModeSteady)
	require.Eventually(t, func() bool { return node.asked.Load() > 20 }, 5*time.Second, time.Millisecond)
	r, ok := h.resolution(8)
	require.True(t, ok)
	require.Equal(t, Pending, r)
	h.poster.fail(nil)
	h.slot(t, 12, 52, sequencer.ModeSteady)
	require.Len(t, h.targets(t), 1, "the unsure posting holds the gate")
	node.has.Store(false)
	require.Eventually(t, func() bool { r, _ := h.resolution(8); return r == Failed }, 5*time.Second, time.Millisecond)
	h.slot(t, 12, 52, sequencer.ModeSteady)
	require.Len(t, h.targets(t), 2)
}

// hung is an L1 node that answers no read before its context ends.
type hung struct{}

func (hung) Head(ctx context.Context) (*l1.Header, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (hung) HeaderByNumber(ctx context.Context, _ uint64) (*l1.Header, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (hung) Receipt(ctx context.Context, _ common.Hash) (*l1.Receipt, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (hung) HasTransaction(ctx context.Context, _ common.Hash) (bool, error) {
	<-ctx.Done()
	return false, ctx.Err()
}

// TestComposerOutlivesAHungL1: the L1 reads the composer makes on the
// sequencer's goroutine end within L1Read, so a node that stops answering
// does not hold block production.
func TestComposerOutlivesAHungL1(t *testing.T) {
	within := func(t *testing.T, f func()) {
		t.Helper()
		done := make(chan struct{})
		go func() {
			defer close(done)
			f()
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the sequencer waits on L1")
		}
	}
	t.Run("a settlement checked", func(t *testing.T) {
		h := newHarness(t, newTestChain(t, 12), 12, hung{})
		h.c.cfg.L1Read = 50 * time.Millisecond
		h.slot(t, 8, 50, sequencer.ModeSteady)
		h.targets(t)
		h.c.ledger.MarkSettled(8, h.poster.txs[0].Hash())
		ctx := t.Context()
		within(t, func() {
			h.c.RecoverFailed(ctx)
			h.c.ComposeSyncSlot(ctx, h.chain.header(11), h.chain.header(12).Time, sequencer.L1Ref{Number: 51}, sequencer.ModeSteady)
		})
		r, _ := h.resolution(8)
		require.Equal(t, Settled, r, "an unanswered read changes nothing")
	})
	t.Run("a posting signed", func(t *testing.T) {
		h := newHarness(t, newTestChain(t, 12), 12, hung{})
		h.c.cfg.L1Read = 50 * time.Millisecond
		h.poster.hang = true
		ctx := t.Context()
		within(t, func() {
			h.c.ComposeSyncSlot(ctx, h.chain.header(7), h.chain.header(8).Time, sequencer.L1Ref{Number: 49}, sequencer.ModeSteady)
			h.c.SyncCommitted(ctx, h.chain.header(8))
		})
		_, ok := h.c.ledger.Blocking(0)
		require.False(t, ok, "nothing posted")
	})
	t.Run("a partial batch disposed of", func(t *testing.T) {
		h := newHarness(t, newTestChain(t, 8), 8, hung{})
		h.c.cfg.L1Read = 50 * time.Millisecond
		pool := NewHeldPool()
		h.c.Recover(pool, nil)
		require.NoError(t, pool.Push(held(addr(0xa), 0, Inbound, 1), 0))
		h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: h.chain.header(8), Txs: pool.PopN(1)})
		h.c.ledger.MarkSettledPartial(8, common.Hash{0xf})
		h.cursor.Store(8)
		within(t, func() { h.c.RecoverFailed(t.Context()) })
		r, _ := h.resolution(8)
		require.Equal(t, SettledPartial, r, "an unanswered read changes nothing")
	})
}

// rolling is an L1 node whose head and pool the test moves; no posting has
// a receipt. While down, its head reads fail.
type rolling struct {
	head  atomic.Uint64
	has   atomic.Bool
	down  atomic.Bool
	asked atomic.Int64
}

func (r *rolling) Head(context.Context) (*l1.Header, error) {
	if r.down.Load() {
		return nil, errors.New("node down")
	}
	return &l1.Header{Number: r.head.Load()}, nil
}

func (r *rolling) HeaderByNumber(_ context.Context, n uint64) (*l1.Header, error) {
	if r.down.Load() {
		return nil, errors.New("node down")
	}
	return &l1.Header{Number: n}, nil
}

func (r *rolling) Receipt(context.Context, common.Hash) (*l1.Receipt, error) {
	r.asked.Add(1)
	return nil, nil
}

func (r *rolling) HasTransaction(context.Context, common.Hash) (bool, error) {
	return r.has.Load(), nil
}

// TestComposerRewatchesFromAKnownHead: a settlement watched again while the
// L1 head cannot be read waits for it, so the grace of a posting the node
// holds counts from the head, not from block zero.
func TestComposerRewatchesFromAKnownHead(t *testing.T) {
	node := &rolling{}
	node.head.Store(1)
	h := newHarness(t, newTestChain(t, 12), 12, node)
	ctx := t.Context()
	h.slot(t, 8, 50, sequencer.ModeSteady)
	h.targets(t)
	h.cursor.Store(8)
	h.c.RecoverFailed(ctx)
	node.has.Store(true)
	node.head.Store(100)
	node.down.Store(true)
	h.cursor.Store(4)
	h.c.RecoverFailed(ctx)
	time.Sleep(50 * time.Millisecond)
	node.down.Store(false)
	time.Sleep(200 * time.Millisecond)
	r, ok := h.resolution(8)
	require.True(t, ok)
	require.Equal(t, Pending, r, "the node holds it within its grace from block 100")
}

// TestComposerIgnoresAStaleWatch: a bundle's first watch, still running
// when an L1 reorg rolls its settlement out and the posting is watched again
// from the pool, does not fail it once L1 passes the bundle's block.
func TestComposerIgnoresAStaleWatch(t *testing.T) {
	node := &rolling{}
	node.head.Store(1)
	h := newHarness(t, newTestChain(t, 12), 12, node)
	ctx := t.Context()
	h.slot(t, 8, 50, sequencer.ModeSteady)
	h.targets(t)
	h.cursor.Store(8)
	h.c.RecoverFailed(ctx)
	r, _ := h.resolution(8)
	require.Equal(t, Settled, r, "derivation confirmed it")
	node.has.Store(true)
	node.head.Store(98)
	h.cursor.Store(4)
	h.c.RecoverFailed(ctx)
	node.head.Store(100)
	asked := node.asked.Load()
	require.Eventually(t, func() bool { return node.asked.Load() > asked+40 }, 5*time.Second, time.Millisecond)
	r, ok := h.resolution(8)
	require.True(t, ok)
	require.Equal(t, Pending, r, "the posting back in the pool may land")
	h.slot(t, 12, 52, sequencer.ModeSteady)
	require.Len(t, h.targets(t), 1, "the gate holds")
}

// TestComposerFallsBackFromAFreshCursor: the chunk replacing a failed anchor
// starts where derivation is when it is posted.
func TestComposerFallsBackFromAFreshCursor(t *testing.T) {
	h := newHarness(t, newTestChain(t, 12), 12, nil)
	h.prover.err = errors.New("prover down")
	ctx := t.Context()
	h.c.RecoverFailed(ctx)
	h.c.ComposeSyncSlot(ctx, h.chain.header(11), h.chain.header(12).Time, sequencer.L1Ref{Number: 49}, sequencer.ModeSteady)
	h.cursor.Store(4)
	h.c.SyncCommitted(ctx, h.chain.header(12))
	require.Len(t, h.prover.proven, 2)
	require.Equal(t, [2]uint64{1, 12}, [2]uint64{h.prover.proven[0].from, h.prover.proven[0].to})
	require.Equal(t, [2]uint64{5, 8}, [2]uint64{h.prover.proven[1].from, h.prover.proven[1].to})
}

// slotted is an L1 on which no posting lands, its block of number n having
// time times[n]; failed fails the header reads.
type slotted struct {
	times  map[uint64]uint64
	failed error
}

func (slotted) Head(context.Context) (*l1.Header, error) { return &l1.Header{Number: 1 << 20}, nil }

func (s slotted) HeaderByNumber(_ context.Context, n uint64) (*l1.Header, error) {
	if s.failed != nil {
		return nil, s.failed
	}
	return &l1.Header{Number: n, Time: s.times[n]}, nil
}

func (slotted) Receipt(context.Context, common.Hash) (*l1.Receipt, error) { return nil, nil }
func (slotted) HasTransaction(context.Context, common.Hash) (bool, error) { return false, nil }

// TestComposerChargesOnlyItsOwnFailures: a batch that failed in its L1 slot,
// or that the builder refused, failed for what it holds; one whose slot no
// block took, or that never reached the builder, did not.
func TestComposerChargesOnlyItsOwnFailures(t *testing.T) {
	for _, c := range []struct {
		name    string
		shift   uint64 // of the time of the target block from the pin
		read    error
		send    error
		skipped bool
	}{
		{name: "a failure in its slot"},
		{name: "a missed slot", shift: 12, skipped: true},
		{name: "a slot that cannot be read", read: errors.New("node down"), skipped: true},
		{name: "a refused bundle", send: fmt.Errorf("%w: simulation reverted (-32000)", post.ErrBundleRefused)},
		{name: "a transport failure", send: errors.New("connection refused"), skipped: true},
		{name: "a send no builder answered", send: fmt.Errorf("%w: eth_sendBundle: connection refused", post.ErrUnsure), skipped: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			chain := newTestChain(t, 8)
			ts := chain.header(8).Time
			h := newHarness(t, chain, 8, slotted{times: map[uint64]uint64{100: ts + c.shift}, failed: c.read})
			h.poster.err = c.send
			h.slot(t, 8, 100, sequencer.ModeSteady)
			require.Eventually(t, func() bool { r, _ := h.resolution(8); return r == Failed }, 5*time.Second, time.Millisecond)
			h.c.ledger.mu.Lock()
			defer h.c.ledger.mu.Unlock()
			require.Equal(t, c.skipped, h.c.ledger.entries[8].SlotSkipped)
		})
	}
}

// TestComposerRolledOutTransactionsStayReleased: a settlement derivation
// passed, which an L1 reorg rolls out, is watched again with its
// transactions left released.
func TestComposerRolledOutTransactionsStayReleased(t *testing.T) {
	node := &rolling{}
	node.head.Store(1)
	node.has.Store(true)
	h := newHarness(t, newTestChain(t, 8), 8, node)
	pool := NewHeldPool()
	h.c.Recover(pool, nil)
	sender := addr(0xa)
	tx := held(sender, 0, Inbound, 1)
	require.NoError(t, pool.Push(tx, 0))
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: h.chain.header(8), Txs: pool.PopN(1)})
	h.c.ledger.MarkSettled(8, common.Hash{0xf})
	h.cursor.Store(8)
	h.c.RecoverFailed(t.Context())
	h.cursor.Store(4)
	h.c.RecoverFailed(t.Context())
	r, ok := h.resolution(8)
	require.True(t, ok)
	require.Equal(t, Pending, r, "watched again")
	pool.mu.Lock()
	require.Empty(t, pool.inFlight)
	pool.mu.Unlock()
	require.NoError(t, pool.Push(held(sender, 0, Inbound, 9), 0))
}

// TestComposerReleasesSettledTransactions: once derivation passes a
// settled batch, its held transactions are no longer reserved.
func TestComposerReleasesSettledTransactions(t *testing.T) {
	h := newHarness(t, newTestChain(t, 8), 8, nil)
	pool := NewHeldPool()
	h.c.Recover(pool, nil)
	tx := held(addr(0xa), 0, Inbound, 1)
	require.NoError(t, pool.Push(tx, 0))
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Txs: pool.PopN(1)})
	h.c.ledger.MarkSettled(8, common.Hash{0xf})
	h.cursor.Store(8)
	h.c.RecoverFailed(t.Context())
	pool.mu.Lock()
	defer pool.mu.Unlock()
	require.Empty(t, pool.inFlight)
}

// TestComposerRequeuesRolledOutTransactions: a settlement an L1 reorg rolls
// out, whether derivation had confirmed it or not, is watched again; once
// its posting has left L1 for good, recovery requeues its transactions
// uncharged for the next drain to revalidate, but for one a copy sent again
// since holds.
func TestComposerRequeuesRolledOutTransactions(t *testing.T) {
	for _, c := range []struct {
		name      string
		confirmed bool
		// resent sends the trigger again once derivation released it.
		resent bool
	}{
		{name: "unconfirmed"},
		{name: "confirmed", confirmed: true},
		{name: "a trigger sent again in flight", confirmed: true, resent: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			node := &rolling{}
			node.head.Store(1)
			h := newHarness(t, newTestChain(t, 8), 8, node)
			pool := NewHeldPool()
			h.c.Recover(pool, func(context.Context, *types.Header) (*types.Header, error) { return nil, nil })
			in, out := held(addr(0xa), 0, Inbound, 1), held(addr(0xb), 0, Outbound, 2)
			require.NoError(t, pool.Push(in, 0))
			require.NoError(t, pool.Push(out, 0))
			h.cursor.Store(5)
			h.c.RecoverFailed(t.Context())
			h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: h.chain.header(8), Txs: pool.PopN(2)})
			h.c.ledger.MarkSettled(8, common.Hash{0xf})
			if c.confirmed {
				h.cursor.Store(8)
				h.c.RecoverFailed(t.Context())
			}
			again := held(addr(0xa), 0, Inbound, 1)
			if c.resent {
				require.NoError(t, pool.Push(again, 0))
				require.Equal(t, []*Held{again}, pool.PopN(math.MaxInt))
			}
			h.cursor.Store(4)
			h.c.RecoverFailed(t.Context())
			r, ok := h.resolution(8)
			require.True(t, ok)
			require.Equal(t, Pending, r, "watched again")
			require.Eventually(t, func() bool {
				node.head.Add(1)
				h.c.RecoverFailed(t.Context())
				_, ok := h.resolution(8)
				return !ok
			}, 5*time.Second, time.Millisecond)
			require.True(t, pool.Holds(out.Hash), "never a plain transaction once composed")
			if c.resent {
				require.Equal(t, []*Held{out}, pool.PopN(math.MaxInt), "the copy in flight holds the trigger's hash")
				pool.mu.Lock()
				require.Same(t, again, pool.inFlight[in.Hash].owner)
				pool.mu.Unlock()
			} else {
				require.Equal(t, []*Held{in, out}, pool.PopN(math.MaxInt))
			}
			require.Zero(t, in.Attempts+out.Attempts)
		})
	}
}

// TestComposerDisposesOfPartialTransactions: once derivation passes a batch
// L1 kept part of, the outbound transactions in its rebuilt block and the
// triggers L1 has are spent and let go; the rest return to the pool, and
// only the one where L1 stopped is charged.
func TestComposerDisposesOfPartialTransactions(t *testing.T) {
	for _, c := range []struct {
		name     string
		attempts uint32 // of the first unspent outbound transaction
		lookup   error
		allSpent bool
		// settler is the posting derivation recorded for the height, none
		// when zero.
		settler common.Hash
		// queued are the transactions back in the pool, with their attempts.
		queued map[common.Hash]uint32
		kept   bool // the batch waits for the next call
	}{
		{name: "the rest requeued, the first unspent charged", settler: common.Hash{0xf}, queued: map[common.Hash]uint32{{2}: 1, {4}: 0}},
		{name: "the charge evicts the chain", settler: common.Hash{0xf}, attempts: 2, queued: map[common.Hash]uint32{{4}: 0}},
		{name: "another posting's settlement charges none", settler: common.Hash{0xe}, attempts: 2, queued: map[common.Hash]uint32{{2}: 2, {4}: 0}},
		{name: "no settlement record charges none", attempts: 2, queued: map[common.Hash]uint32{{2}: 2, {4}: 0}},
		{name: "a lookup failing", settler: common.Hash{0xf}, lookup: errors.New("node down"), queued: map[common.Hash]uint32{}, kept: true},
		{name: "every transaction spent", settler: common.Hash{0xf}, allSpent: true, queued: map[common.Hash]uint32{}},
	} {
		t.Run(c.name, func(t *testing.T) {
			chain := newTestChain(t, 8, 8)
			node := &triggers{landed: map[common.Hash]bool{}, failed: c.lookup}
			h := newHarness(t, chain, 8, node)
			if c.settler != (common.Hash{}) {
				h.c.Settlements(settlements(deriver.Record{TxHash: c.settler, LastL2Block: 8}))
			}
			pool := NewHeldPool()
			h.c.Recover(pool, nil)
			// a's outbound transaction ran: it is in the block derivation rebuilt.
			ran := held(addr(0xa), 0, Outbound, 1)
			ran.Hash = chain.blocks[8].Transactions()[0].Hash()
			cut := held(addr(0xb), 0, Outbound, 2)
			cut.Attempts = c.attempts
			behind := held(addr(0xb), 1, Outbound, 5)
			landed, dropped := held(addr(0xc), 0, Inbound, 3), held(addr(0xd), 0, Inbound, 4)
			node.landed[landed.Hash] = true
			if c.allSpent {
				cut, behind = held(addr(0xb), 0, Inbound, 2), nil
				node.landed[cut.Hash], node.landed[dropped.Hash] = true, true
			}
			for _, tx := range []*Held{ran, cut, behind, landed, dropped} {
				if tx != nil {
					require.NoError(t, pool.Push(tx, 0))
				}
			}
			txs := pool.PopN(math.MaxInt)
			if behind != nil {
				// b's second transaction missed the batch: it waits in the pool.
				pool.PushFront([]*Held{behind})
				txs = slices.DeleteFunc(txs, func(tx *Held) bool { return tx == behind })
				c.queued = maps.Clone(c.queued)
				if c.attempts < maxAttempts-1 || c.settler != (common.Hash{0xf}) {
					c.queued[behind.Hash] = 0
				}
			}
			h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: chain.header(8), Txs: txs})
			h.c.ledger.MarkSettledPartial(8, common.Hash{0xf})
			h.cursor.Store(8)

			h.c.RecoverFailed(t.Context())
			r, _ := h.resolution(8)
			if c.kept {
				require.Equal(t, SettledPartial, r)
			} else {
				require.Equal(t, Settled, r)
				h.c.ledger.mu.Lock()
				var spent []common.Hash
				for _, tx := range h.c.ledger.entries[8].Txs {
					spent = append(spent, tx.Hash)
				}
				h.c.ledger.mu.Unlock()
				require.Contains(t, spent, landed.Hash, "kept for a reorg")
				require.Contains(t, spent, ran.Hash, "kept for a reorg")
				require.Equal(t, c.allSpent, slices.Contains(spent, dropped.Hash), "only what ran is kept")
			}
			got := map[common.Hash]uint32{}
			for _, tx := range pool.PopN(math.MaxInt) {
				got[tx.Hash] = tx.Attempts
			}
			require.Equal(t, c.queued, got)
			if !c.kept {
				pool.mu.Lock()
				defer pool.mu.Unlock()
				require.Len(t, pool.inFlight, len(got), "only the requeued, now drained, are reserved")
			}
		})
	}
}

// TestComposerRestartsADisposalDerivationMoved: a settlement derivation
// replaces, or rolls out, while disposal reads what ran leaves the batch for
// the next call, the pool untouched.
func TestComposerRestartsADisposalDerivationMoved(t *testing.T) {
	for _, c := range []struct {
		name string
		move func(h *harness, settlement *atomic.Pointer[deriver.Record])
	}{
		{name: "the settlement replaced", move: func(_ *harness, settlement *atomic.Pointer[deriver.Record]) {
			settlement.Store(&deriver.Record{TxHash: common.Hash{0xe}, LastL2Block: 8})
		}},
		{name: "the settlement rolled out", move: func(h *harness, _ *atomic.Pointer[deriver.Record]) { h.cursor.Store(7) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			node := &triggers{landed: map[common.Hash]bool{}}
			h := newHarness(t, newTestChain(t, 8), 8, node)
			var settlement atomic.Pointer[deriver.Record]
			settlement.Store(&deriver.Record{TxHash: common.Hash{0xf}, LastL2Block: 8})
			h.c.Settlements(func(from, to uint64) []deriver.Record { return settlements(*settlement.Load())(from, to) })
			pool := NewHeldPool()
			h.c.Recover(pool, nil)
			ran, cut := held(addr(0xa), 0, Inbound, 1), held(addr(0xb), 0, Inbound, 2)
			node.landed[ran.Hash] = true
			require.NoError(t, pool.Push(ran, 0))
			require.NoError(t, pool.Push(cut, 0))
			h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: h.chain.header(8), Txs: pool.PopN(2)})
			h.c.ledger.MarkSettledPartial(8, common.Hash{0xf})
			h.cursor.Store(8)
			var once sync.Once
			node.read = func() { once.Do(func() { c.move(h, &settlement) }) }

			h.c.RecoverFailed(t.Context())
			r, ok := h.resolution(8)
			require.True(t, ok)
			require.Equal(t, SettledPartial, r)
			require.Zero(t, pool.Len())
			require.Zero(t, cut.Attempts)
		})
	}
}

// TestComposerDisposesOfAPartialBatchLedByOutbound: the outbound
// transaction leading a partial batch, in the block derivation rebuilt, ran;
// L1 stopped at the first unspent trigger.
func TestComposerDisposesOfAPartialBatchLedByOutbound(t *testing.T) {
	chain := newTestChain(t, 8, 8)
	h := newHarness(t, chain, 8, &triggers{landed: map[common.Hash]bool{}})
	h.c.Settlements(settlements(deriver.Record{TxHash: common.Hash{0xf}, LastL2Block: 8}))
	pool := NewHeldPool()
	h.c.Recover(pool, nil)
	out, cut := held(addr(0xa), 0, Outbound, 1), held(addr(0xb), 0, Inbound, 2)
	out.Hash = chain.blocks[8].Transactions()[0].Hash()
	for _, tx := range []*Held{out, cut} {
		require.NoError(t, pool.Push(tx, 0))
	}
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: chain.header(8), Txs: pool.PopN(math.MaxInt)})
	h.c.ledger.MarkSettledPartial(8, common.Hash{0xf})
	h.cursor.Store(8)
	h.c.RecoverFailed(t.Context())
	require.Equal(t, []*Held{cut}, pool.PopN(math.MaxInt))
	require.Equal(t, uint32(1), cut.Attempts, "where L1 stopped")
	require.Zero(t, out.Attempts)
}

// TestPartialCulprit: L1 stopped a partial batch at its first unspent
// outbound transaction, else at its first inbound one when unspent; a later
// inbound transaction may only be stuck behind one that ran and reverted.
func TestPartialCulprit(t *testing.T) {
	a, b := addr(0xa), addr(0xb)
	spentOf := func(txs ...*Held) func(*Held) bool {
		return func(tx *Held) bool { return slices.ContainsFunc(txs, func(s *Held) bool { return s.Hash == tx.Hash }) }
	}
	t.Run("the first unspent outbound", func(t *testing.T) {
		keptOut, cutOut := held(a, 5, Outbound, 1), held(a, 6, Outbound, 2)
		includedIn, droppedIn := held(b, 3, Inbound, 3), held(b, 4, Inbound, 4)
		// Drain order may lead with an inbound transaction.
		txs := []*Held{includedIn, keptOut, cutOut, droppedIn}
		require.Equal(t, cutOut, partialCulprit(txs, spentOf(includedIn, keptOut)))
	})
	t.Run("the first inbound when unspent", func(t *testing.T) {
		keptOut, droppedIn, behindIn := held(a, 5, Outbound, 1), held(b, 4, Inbound, 4), held(b, 5, Inbound, 5)
		require.Equal(t, droppedIn, partialCulprit([]*Held{keptOut, droppedIn, behindIn}, spentOf(keptOut)))
	})
	t.Run("none behind a spent inbound", func(t *testing.T) {
		revertedIn, stuckIn := held(b, 3, Inbound, 3), held(b, 4, Inbound, 4)
		require.Nil(t, partialCulprit([]*Held{revertedIn, stuckIn}, spentOf(revertedIn)))
	})
	t.Run("none when all are spent", func(t *testing.T) {
		x, y := held(a, 1, Inbound, 1), held(a, 2, Inbound, 2)
		require.Nil(t, partialCulprit([]*Held{x, y}, spentOf(x, y)))
	})
}

// TestComposerChunkWithinTheGasLimit: a candidate over the gas limit gives
// way to the next one down the grid.
func TestComposerChunkWithinTheGasLimit(t *testing.T) {
	chain := newTestChain(t, 12, 5, 6, 7)
	h := newHarness(t, chain, 8, nil)
	small, err := h.c.cfg.Batcher.AnchorBatch(chain.blocks[0].Hash(), chain.blocks[1:5])
	require.NoError(t, err)
	h.c.cfg.MaxGas, err = PostBatchGas(small)
	require.NoError(t, err)
	h.slot(t, 12, 50, sequencer.ModeSteady)
	require.Len(t, h.targets(t), 1)
	require.Equal(t, [2]uint64{1, 4}, [2]uint64{h.prover.proven[0].from, h.prover.proven[0].to})
	require.Equal(t, post.Target{Block: 50}, h.targets(t)[0])
}

// landing is an L1 on which postings settle at terminal until it drops them,
// back to its pool when pooled, or, reorged, includes them again as again
// has them.
type landing struct {
	t        *testing.T
	terminal atomic.Pointer[common.Hash]
	gone     atomic.Bool
	pooled   atomic.Bool
	head     atomic.Uint64
	again    atomic.Pointer[func() *l1.Receipt]
	asked    atomic.Int64
}

func (l *landing) Head(context.Context) (*l1.Header, error) {
	return &l1.Header{Number: l.head.Load()}, nil
}

func (l *landing) HasTransaction(context.Context, common.Hash) (bool, error) {
	return !l.gone.Load() || l.pooled.Load(), nil
}

func (l *landing) HeaderByNumber(_ context.Context, n uint64) (*l1.Header, error) {
	return &l1.Header{Number: n}, nil
}

func (l *landing) Receipt(context.Context, common.Hash) (*l1.Receipt, error) {
	l.asked.Add(1)
	if l.gone.Load() {
		return nil, nil
	}
	if again := l.again.Load(); again != nil {
		return (*again)(), nil
	}
	return receipt(1, batchPosted(l.t, eezL1), performed(l.t, eezL1, 1, *l.terminal.Load())), nil
}

func newLanding(t *testing.T, terminal common.Hash) *landing {
	l := &landing{t: t}
	l.terminal.Store(&terminal)
	l.head.Store(1)
	return l
}

// TestComposerSettlementLeftL1: a settlement whose posting an L1 reorg
// dropped, or included again without settling, before derivation saw it
// fails, and the next slot posts again, though the cursor never moved.
func TestComposerSettlementLeftL1(t *testing.T) {
	for name, leave := range map[string]func(l *landing){
		"dropped": func(l *landing) { l.gone.Store(true) },
		"reverted": func(l *landing) {
			again := func() *l1.Receipt { return receipt(0) }
			l.again.Store(&again)
		},
		"posted without settling": func(l *landing) {
			again := func() *l1.Receipt { return receipt(1, batchPosted(t, eezL1)) }
			l.again.Store(&again)
		},
	} {
		t.Run(name, func(t *testing.T) {
			chain := newTestChain(t, 12)
			node := newLanding(t, chain.blocks[8].Hash())
			h := newHarness(t, chain, 12, node)
			h.slot(t, 8, 50, sequencer.ModeSteady)
			require.Eventually(t, func() bool { r, _ := h.resolution(8); return r == Settled }, 5*time.Second, time.Millisecond)
			h.slot(t, 12, 52, sequencer.ModeSteady)
			require.Len(t, h.targets(t), 1, "the settlement holds the gate while on L1")
			leave(node)
			require.Eventually(t, func() bool {
				h.c.RecoverFailed(t.Context())
				node.head.Add(1)
				_, ok := h.resolution(8)
				return !ok
			}, 5*time.Second, time.Millisecond, "dropped")
			h.c.ComposeSyncSlot(t.Context(), h.chain.header(11), h.chain.header(12).Time, sequencer.L1Ref{Number: 51}, sequencer.ModeSteady)
			h.c.SyncCommitted(t.Context(), h.chain.header(12))
			require.Len(t, h.targets(t), 2)
			h.requireWindow(t, 1, 1, 12, post.Target{Block: 52, Time: h.chain.header(12).Time})
		})
	}
}

// TestComposerRejudgesFromTheBlockScan: a settlement derivation has yet to
// see is judged again from the scan of its block, which shows the entries its
// triggers applied after the posting's own logs.
func TestComposerRejudgesFromTheBlockScan(t *testing.T) {
	chain := newTestChain(t, 12)
	terminal := chain.blocks[8].Hash()
	node := newLanding(t, terminal)
	h := newHarness(t, chain, 12, node)
	h.c.observer.Scan = func(context.Context, uint64) ([]l1.ScannedBatch, error) {
		h.poster.mu.Lock()
		defer h.poster.mu.Unlock()
		return []l1.ScannedBatch{{TxHash: h.poster.txs[0].Hash(), Settlement: protocol.Settlement{Applied: []protocol.AppliedEntry{{}}, FinalState: terminal}}}, nil
	}
	h.slot(t, 8, 50, sequencer.ModeSteady)
	require.Eventually(t, func() bool { r, _ := h.resolution(8); return r == Settled }, 5*time.Second, time.Millisecond)
	posted := func() *l1.Receipt { return receipt(1, batchPosted(t, eezL1)) }
	node.again.Store(&posted)
	h.c.RecoverFailed(t.Context())
	r, ok := h.resolution(8)
	require.True(t, ok)
	require.Equal(t, Settled, r, "the posting's own logs show no settlement, its block's scan does")
}

// TestComposerSettlementBackInThePool: a settlement whose posting an L1 reorg
// returned to the node's pool holds the gate, its nonce taken, until it
// lands again.
func TestComposerSettlementBackInThePool(t *testing.T) {
	for name, seen := range map[string]bool{"before derivation saw it": false, "after derivation saw it": true} {
		t.Run(name, func(t *testing.T) {
			chain := newTestChain(t, 12)
			node := newLanding(t, chain.blocks[8].Hash())
			h := newHarness(t, chain, 12, node)
			h.slot(t, 8, 50, sequencer.ModeSteady)
			require.Eventually(t, func() bool { r, _ := h.resolution(8); return r == Settled }, 5*time.Second, time.Millisecond)
			if seen {
				h.cursor.Store(8)
				h.c.RecoverFailed(t.Context())
				h.cursor.Store(4)
			}
			node.pooled.Store(true)
			node.gone.Store(true)
			h.c.RecoverFailed(t.Context())
			r, ok := h.resolution(8)
			require.True(t, ok)
			require.Equal(t, Pending, r)
			h.slot(t, 12, 52, sequencer.ModeSteady)
			require.Len(t, h.targets(t), 1, "the posting back in the pool holds the gate")
			node.gone.Store(false)
			require.Eventually(t, func() bool { r, _ := h.resolution(8); return r == Settled }, 5*time.Second, time.Millisecond)
		})
	}
}

// TestComposerSettlementLeftL1IsFree: the held transactions of a settlement
// whose posting L1 dropped are watched again, and return to the pool
// uncharged once it has left L1 for good.
func TestComposerSettlementLeftL1IsFree(t *testing.T) {
	chain := newTestChain(t, 8)
	node := &rolling{}
	node.head.Store(1)
	h := newHarness(t, chain, 8, node)
	pool := NewHeldPool()
	h.c.Recover(pool, func(context.Context, *types.Header) (*types.Header, error) { return nil, nil })
	tx := held(addr(0xa), 0, Inbound, 1)
	require.NoError(t, pool.Push(tx, 0))
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: chain.header(8), Txs: pool.PopN(1)})
	h.c.ledger.MarkSettled(8, common.Hash{0xf})
	require.Eventually(t, func() bool {
		node.head.Add(1)
		h.c.RecoverFailed(t.Context())
		_, ok := h.resolution(8)
		return !ok
	}, 5*time.Second, time.Millisecond)
	require.Equal(t, []*Held{tx}, pool.PopN(math.MaxInt))
	require.Zero(t, tx.Attempts)
}

// TestComposerDisposesOfPartialSettlements: derivation passing a partial
// settlement settles it, and finality ends it.
func TestComposerDisposesOfPartialSettlements(t *testing.T) {
	h := newHarness(t, newTestChain(t, 8), 8, nil)
	h.slot(t, 8, 50, sequencer.ModeSteady)
	h.targets(t)
	h.c.ledger.MarkSettledPartial(8, h.poster.txs[0].Hash())
	h.cursor.Store(8)
	h.final.Store(8)
	h.c.RecoverFailed(t.Context())
	require.Empty(t, h.c.ledger.entries)
}

// TestComposerReleasesABatchSettledDuringItsDisposal: a partial batch whose
// verdict settles it whole while its disposal reads L1 is released by the
// cursor before its finality audit.
func TestComposerReleasesABatchSettledDuringItsDisposal(t *testing.T) {
	trigger := held(addr(0xa), 0, Inbound, 1)
	post := common.Hash{0xf}
	node := &triggers{landed: map[common.Hash]bool{post: true, trigger.Hash: true}}
	h := newHarness(t, newTestChain(t, 8), 8, node)
	pool := NewHeldPool()
	h.c.Recover(pool, nil)
	require.NoError(t, pool.Push(trigger, 0))
	watch := h.begin(Posted[*Held]{Height: 8, Post: post, Txs: pool.PopN(1)})
	var once sync.Once
	node.read = func() { once.Do(func() { h.c.ledger.Report(8, post, watch, Settled, false) }) }
	h.cursor.Store(8)
	h.final.Store(8)
	h.c.RecoverFailed(t.Context())
	h.c.RecoverFailed(t.Context())
	h.c.Close()
	require.Empty(t, h.c.ledger.entries)
	require.False(t, pool.Holds(trigger.Hash), "reserved still")
}

// TestComposerAuditsFinality: a finalized settlement's posting is looked up
// on L1 before it leaves the ledger; one missing returns the settlement's
// transactions to the pool. Until then a settled outbound transaction stays
// held, as an L2 rewind may return it to the rollup's pool.
func TestComposerAuditsFinality(t *testing.T) {
	for _, gone := range []bool{false, true} {
		t.Run(fmt.Sprintf("gone=%v", gone), func(t *testing.T) {
			chain := newTestChain(t, 8, 8)
			node := newLanding(t, chain.blocks[8].Hash())
			h := newHarness(t, chain, 8, node)
			pool := NewHeldPool()
			h.c.Recover(pool, nil)
			out := held(addr(0xa), 0, Outbound, 1)
			out.Hash = chain.blocks[8].Transactions()[0].Hash()
			require.NoError(t, pool.Push(out, 0))
			h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: chain.header(8), Txs: pool.PopN(1)})
			h.c.ledger.MarkSettled(8, common.Hash{0xf})
			h.cursor.Store(8)
			h.c.RecoverFailed(t.Context())
			require.True(t, pool.Holds(out.Hash), "settled, not final")
			before := node.asked.Load()
			node.gone.Store(gone)
			h.final.Store(8)
			h.c.RecoverFailed(t.Context())
			require.Empty(t, h.c.ledger.entries)
			require.Eventually(t, func() bool { return node.asked.Load() > before }, 5*time.Second, time.Millisecond)
			h.c.Close()
			require.Equal(t, gone, pool.Holds(out.Hash))
			require.Equal(t, gone, pool.Len() == 1)
		})
	}
}

// TestComposerForgetsAFinalizedBatchThatNeverLanded: a batch derivation
// passed without a verdict on its posting is not looked for at finality;
// what ran of it is final in the block derivation built.
func TestComposerForgetsAFinalizedBatchThatNeverLanded(t *testing.T) {
	chain := newTestChain(t, 8, 8)
	h := newHarness(t, chain, 8, &triggers{landed: map[common.Hash]bool{}})
	pool := NewHeldPool()
	h.c.Recover(pool, nil)
	out := held(addr(0xa), 0, Outbound, 1)
	out.Hash = chain.blocks[8].Transactions()[0].Hash()
	require.NoError(t, pool.Push(out, 0))
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: chain.header(8), Txs: pool.PopN(1)})
	h.cursor.Store(8)
	h.c.RecoverFailed(t.Context())
	require.True(t, pool.Holds(out.Hash), "ran, not final")
	h.final.Store(8)
	h.c.RecoverFailed(t.Context())
	h.c.Close()
	require.Empty(t, h.c.ledger.entries)
	require.False(t, pool.Holds(out.Hash), "final")
	require.Zero(t, pool.Len())
}

// triggers is an L1 on which the held transactions in landed have receipts,
// in the L1 blocks at gives.
type triggers struct {
	landed map[common.Hash]bool
	at     map[common.Hash]uint64
	failed error
	// read, when set, runs on each receipt read.
	read func()
	// mu guards asked: recovery reads receipts concurrently.
	mu    sync.Mutex
	asked []common.Hash
}

func (l *triggers) HeaderByNumber(_ context.Context, n uint64) (*l1.Header, error) {
	return &l1.Header{Number: n}, nil
}

func (l *triggers) Head(context.Context) (*l1.Header, error) { return &l1.Header{Number: 1}, nil }

func (l *triggers) Receipt(_ context.Context, h common.Hash) (*l1.Receipt, error) {
	l.mu.Lock()
	l.asked = append(l.asked, h)
	l.mu.Unlock()
	if l.read != nil {
		l.read()
	}
	if l.failed != nil {
		return nil, l.failed
	}
	if l.landed[h] {
		return &l1.Receipt{Status: 1, BlockNumber: l.at[h]}, nil
	}
	return nil, nil
}

func (l *triggers) HasTransaction(_ context.Context, h common.Hash) (bool, error) {
	return l.landed[h], l.failed
}

// slowTriggers is triggers answering each receipt read after delay.
type slowTriggers struct {
	triggers
	delay time.Duration
}

func (l *slowTriggers) Receipt(ctx context.Context, h common.Hash) (*l1.Receipt, error) {
	select {
	case <-time.After(l.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return l.triggers.Receipt(ctx, h)
}

// TestComposerReadsReceiptsWithinL1Read: recovery reads its triggers'
// receipts together within one L1Read, so a node answering each in time
// neither holds a batch back nor holds the sequencer for one read after
// another.
func TestComposerReadsReceiptsWithinL1Read(t *testing.T) {
	const n = 12
	setup := func(t *testing.T) (*harness, *HeldPool) {
		node := &slowTriggers{triggers: triggers{landed: map[common.Hash]bool{}}, delay: 50 * time.Millisecond}
		h := newHarness(t, newTestChain(t, 8), 8, node)
		h.c.cfg.L1Read = 100 * time.Millisecond
		pool := NewHeldPool()
		h.c.Recover(pool, func(context.Context, *types.Header) (*types.Header, error) { return nil, nil })
		for i := byte(1); i <= n; i++ {
			require.NoError(t, pool.Push(held(addr(i), 0, Inbound, i), 0))
		}
		h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: h.chain.header(8), Txs: pool.PopN(n)})
		return h, pool
	}
	recover := func(t *testing.T, h *harness) {
		t.Helper()
		start := time.Now()
		h.c.RecoverFailed(t.Context())
		require.Less(t, time.Since(start), 300*time.Millisecond, "not one read after another")
	}
	t.Run("a partial batch", func(t *testing.T) {
		h, pool := setup(t)
		h.c.ledger.MarkSettledPartial(8, common.Hash{0xf})
		h.cursor.Store(8)
		recover(t, h)
		r, _ := h.resolution(8)
		require.Equal(t, Settled, r)
		require.Equal(t, n, pool.Len())
	})
	t.Run("a failed batch", func(t *testing.T) {
		h, pool := setup(t)
		h.c.ledger.MarkFailed(8, common.Hash{0xf}, true)
		recover(t, h)
		_, ok := h.resolution(8)
		require.False(t, ok)
		require.Equal(t, n, pool.Len())
	})
}

// TestComposerChargeEvictsTheChain: a transaction out of attempts takes
// the rest of its chain in the batch with it.
func TestComposerChargeEvictsTheChain(t *testing.T) {
	h := newHarness(t, newTestChain(t, 8), 8, &triggers{landed: map[common.Hash]bool{}})
	pool := NewHeldPool()
	h.c.Recover(pool, func(context.Context, *types.Header) (*types.Header, error) { return nil, nil })
	root := held(addr(0xa), 0, Inbound, 1)
	root.Attempts = 2
	require.NoError(t, pool.Push(root, 0))
	require.NoError(t, pool.Push(held(addr(0xa), 1, Inbound, 2), 0))
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: h.chain.header(8), Txs: pool.PopN(2)})
	h.c.ledger.MarkFailed(8, common.Hash{0xf}, false)
	h.c.RecoverFailed(t.Context())
	require.Empty(t, pool.PopN(math.MaxInt))
}

// TestComposerRecoversOutboundTransactions: an outbound transaction of a
// failed batch is the rollup's, never on L1: it is requeued, charged,
// without a lookup.
func TestComposerRecoversOutboundTransactions(t *testing.T) {
	out := held(addr(0xa), 0, Outbound, 1)
	node := &triggers{landed: map[common.Hash]bool{out.Hash: true}}
	h := newHarness(t, newTestChain(t, 8), 8, node)
	pool := NewHeldPool()
	h.c.Recover(pool, func(context.Context, *types.Header) (*types.Header, error) { return nil, nil })
	require.NoError(t, pool.Push(out, 0))
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: h.chain.header(8), Txs: pool.PopN(1)})
	h.c.ledger.MarkFailed(8, common.Hash{0xf}, false)
	h.c.RecoverFailed(t.Context())
	require.Equal(t, []*Held{out}, pool.PopN(math.MaxInt))
	require.Equal(t, uint32(1), out.Attempts)
	require.NotContains(t, node.asked, out.Hash)
}

func TestComposerRecoversHeldTransactions(t *testing.T) {
	a, b := addr(0xa), addr(0xb)
	for _, c := range []struct {
		name       string
		attempts   uint32 // of a's transaction
		skipped    bool
		landed     bool // a's transaction
		substitute error
		lookup     error
		// queued are the transactions back in the pool, with their attempts.
		queued   map[common.Hash]uint32
		replaced bool
		kept     bool // the failure stays for the next trigger
		// culprit names the transaction the provers refused the batch for.
		culprit common.Hash
	}{
		{name: "requeued, charged", queued: map[common.Hash]uint32{{1}: 1, {2}: 0, {3}: 1}, replaced: true},
		{name: "a refused transaction goes with its chain, the rest free", culprit: common.Hash{1}, queued: map[common.Hash]uint32{{3}: 0}, replaced: true},
		{name: "a refused transaction goes alone, the rest free", attempts: 2, culprit: common.Hash{3}, queued: map[common.Hash]uint32{{1}: 2, {2}: 0}, replaced: true},
		{name: "a refused trigger that landed leaves its chain", landed: true, culprit: common.Hash{1}, queued: map[common.Hash]uint32{{1}: 0, {2}: 0, {3}: 0}, replaced: true},
		{name: "a skipped slot is free", skipped: true, queued: map[common.Hash]uint32{{1}: 0, {2}: 0, {3}: 0}, replaced: true},
		{name: "a landed trigger is released", landed: true, queued: map[common.Hash]uint32{{2}: 0, {3}: 1}, replaced: true},
		{name: "the third failure evicts the chain", attempts: 2, queued: map[common.Hash]uint32{{3}: 1}, replaced: true},
		{name: "a height L1 settled waits for derivation", substitute: follower.ErrBelowSafe, queued: map[common.Hash]uint32{{2}: 0}, kept: true},
		{name: "a block no longer canonical", substitute: follower.ErrNotCanonical, queued: map[common.Hash]uint32{{1}: 1, {2}: 0, {3}: 1}, replaced: true},
		{name: "a stale parent waits for the next trigger", substitute: follower.ErrStaleParent, queued: map[common.Hash]uint32{{2}: 0}, kept: true},
		{name: "a substitution failing", substitute: errors.New("chain busy"), queued: map[common.Hash]uint32{{2}: 0}, kept: true},
		{name: "a lookup failing", lookup: errors.New("node down"), queued: map[common.Hash]uint32{{2}: 0}, kept: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			node := &triggers{landed: map[common.Hash]bool{}, failed: c.lookup}
			h := newHarness(t, newTestChain(t, 8), 8, node)
			pool := NewHeldPool()
			var replaced []common.Hash
			h.c.Recover(pool, func(_ context.Context, failed *types.Header) (*types.Header, error) {
				replaced = append(replaced, failed.Hash())
				return nil, c.substitute
			})
			txA := held(a, 0, Inbound, 1)
			txA.Attempts = c.attempts
			require.NoError(t, pool.Push(txA, 0))
			require.NoError(t, pool.Push(held(a, 1, Inbound, 2), 0))
			require.NoError(t, pool.Push(held(b, 0, Inbound, 3), 0))
			drained := pool.PopN(3)
			// a's second transaction did not make the batch: it waits in the pool.
			inBatch := []*Held{drained[0], drained[2]}
			pool.PushFront([]*Held{drained[1]})
			if c.landed {
				node.landed[txA.Hash] = true
			}
			p := Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: h.chain.header(8), Txs: inBatch}
			for _, tx := range inBatch {
				if tx.Hash == c.culprit {
					// A refused batch is never staged.
					p.Post, p.Outcome = common.Hash{}, refusedFor(p.Terminal, tx)
				}
			}
			h.begin(p)
			h.c.ledger.MarkFailed(8, p.Post, c.skipped)

			h.c.RecoverFailed(t.Context())
			if c.replaced {
				require.Equal(t, []common.Hash{h.chain.blocks[8].Hash()}, replaced)
			}
			_, failing := h.c.ledger.Blocking(0)
			require.Equal(t, c.kept, failing)
			got := map[common.Hash]uint32{}
			for _, tx := range pool.PopN(math.MaxInt) {
				got[tx.Hash] = tx.Attempts
			}
			require.Equal(t, c.queued, got)
			if !c.kept {
				pool.mu.Lock()
				require.Len(t, pool.inFlight, len(got), "only the requeued, now drained, are reserved")
				pool.mu.Unlock()
			}
		})
	}
}

// TestComposerDisposesOfAFailedBatchL1Settled: a failed batch whose height
// L1 settled after all is disposed of by what ran once derivation passes it:
// a trigger that landed is let go, one that did not returns to the pool.
func TestComposerDisposesOfAFailedBatchL1Settled(t *testing.T) {
	node := &triggers{landed: map[common.Hash]bool{}}
	h := newHarness(t, newTestChain(t, 8), 8, node)
	pool := NewHeldPool()
	h.c.Recover(pool, func(context.Context, *types.Header) (*types.Header, error) { return nil, follower.ErrBelowSafe })
	ran, cut := held(addr(0xa), 0, Inbound, 1), held(addr(0xb), 0, Inbound, 2)
	node.landed[ran.Hash] = true
	require.NoError(t, pool.Push(ran, 0))
	require.NoError(t, pool.Push(cut, 0))
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: h.chain.header(8), Txs: pool.PopN(2)})
	h.c.ledger.MarkFailed(8, common.Hash{0xf}, false)
	h.c.RecoverFailed(t.Context())
	require.Zero(t, pool.Len(), "nothing requeued before derivation passes the height")
	h.cursor.Store(8)
	h.c.RecoverFailed(t.Context())
	r, ok := h.resolution(8)
	require.True(t, ok)
	require.Equal(t, Settled, r)
	h.c.ledger.mu.Lock()
	require.Equal(t, []*Held{ran}, h.c.ledger.entries[8].Txs, "what ran is kept for a reorg")
	h.c.ledger.mu.Unlock()
	require.Equal(t, []*Held{cut}, pool.PopN(math.MaxInt))
	pool.mu.Lock()
	defer pool.mu.Unlock()
	require.NotContains(t, pool.inFlight, ran.Hash)
}

// TestComposerDisposesOfAFailedOutboundBatchL1Settled: a failed batch whose
// height L1 settled after all is disposed of by what ran, as a partial one:
// an outbound transaction not in the settled block waits again, charged
// only when the composer's own posting settled the height.
func TestComposerDisposesOfAFailedOutboundBatchL1Settled(t *testing.T) {
	for _, c := range []struct {
		name     string
		settler  common.Hash
		attempts uint32
	}{
		{name: "its own posting", settler: common.Hash{0xf}, attempts: 1},
		{name: "another posting", settler: common.Hash{0xe}},
	} {
		t.Run(c.name, func(t *testing.T) {
			chain := newTestChain(t, 8)
			h := newHarness(t, chain, 8, &triggers{landed: map[common.Hash]bool{}})
			h.c.Settlements(settlements(deriver.Record{TxHash: c.settler, LastL2Block: 8}))
			pool := NewHeldPool()
			h.c.Recover(pool, func(context.Context, *types.Header) (*types.Header, error) { return nil, follower.ErrBelowSafe })
			out := held(addr(0xa), 0, Outbound, 1)
			require.NoError(t, pool.Push(out, 0))
			h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: chain.header(8), Txs: pool.PopN(1)})
			h.c.ledger.MarkFailed(8, common.Hash{0xf}, false)
			h.c.RecoverFailed(t.Context())
			h.cursor.Store(8)
			h.c.RecoverFailed(t.Context())
			require.Equal(t, []*Held{out}, pool.PopN(math.MaxInt))
			require.Equal(t, c.attempts, out.Attempts, "where L1 stopped")
		})
	}
}

// TestComposerEjectsAnOutboundCulprit: an outbound transaction the provers
// refused a batch for is evicted with the rest of its chain; composed, it
// stays held, so the sequencer never takes it as a plain transaction.
func TestComposerEjectsAnOutboundCulprit(t *testing.T) {
	h := newHarness(t, newTestChain(t, 8), 8, &triggers{landed: map[common.Hash]bool{}})
	pool := NewHeldPool()
	h.c.Recover(pool, func(context.Context, *types.Header) (*types.Header, error) { return nil, nil })
	for n := range uint64(3) {
		require.NoError(t, pool.Push(held(addr(0xa), n, Outbound, byte(n+1)), 0))
	}
	require.NoError(t, pool.Push(held(addr(0xb), 0, Outbound, 9), 0))
	inBatch := pool.PopN(2)
	pool.Composed(inBatch, 8)
	h.begin(Posted[*Held]{Height: 8, Terminal: h.chain.header(8), Txs: inBatch, Outcome: refusedFor(h.chain.header(8), inBatch[1])})
	h.c.ledger.MarkFailed(8, common.Hash{}, false)
	h.c.RecoverFailed(t.Context())
	require.Equal(t, []common.Hash{{1}, {9}}, hashes(pool.PopN(math.MaxInt)))
	require.Zero(t, inBatch[0].Attempts)
	require.True(t, pool.Holds(common.Hash{2}))
	require.False(t, pool.Holds(common.Hash{3}), "never in a Sync block")
}

// senders is an L1 on which each posting in from has a receipt from its
// sender.
type senders struct {
	from map[common.Hash]common.Address
}

func (s senders) HeaderByNumber(_ context.Context, n uint64) (*l1.Header, error) {
	return &l1.Header{Number: n}, nil
}

func (senders) Head(context.Context) (*l1.Header, error) { return &l1.Header{Number: 1}, nil }

func (s senders) Receipt(_ context.Context, h common.Hash) (*l1.Receipt, error) {
	from, ok := s.from[h]
	if !ok {
		return nil, nil
	}
	return &l1.Receipt{Status: 1, From: from}, nil
}

func (senders) HasTransaction(context.Context, common.Hash) (bool, error) { return false, nil }

// logLines is a log sink safe for the composer's goroutines.
type logLines struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logLines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logLines) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func captureLogs(c *Composer) *logLines {
	lines := &logLines{}
	logger := log.New()
	logger.SetHandler(log.StreamHandler(lines, log.TerminalFormatNoColor()))
	c.logger = logger
	return lines
}

// newIndex is derivation's index of records, in L1 order.
func newIndex(records ...deriver.Record) *deriver.Index {
	x := new(deriver.Index)
	for _, r := range records {
		x.Append(r)
	}
	return x
}

// settlements is derivation's index of records, in L1 order, as the
// composer reads it.
func settlements(records ...deriver.Record) func(from, to uint64) []deriver.Record {
	return newIndex(records...).Settling
}

// TestComposerAttributesSettlements: each settlement derivation passes is
// logged as this composer's, by the posting it recorded or by its poster's
// address for a posting from before a restart, or as another poster's,
// which an error reports unless external batches are expected.
func TestComposerAttributesSettlements(t *testing.T) {
	for _, expect := range []bool{false, true} {
		t.Run(fmt.Sprintf("expect=%v", expect), func(t *testing.T) {
			other := common.Address{0xe}
			node := senders{from: map[common.Hash]common.Address{{0xe}: other}}
			h := newHarness(t, newTestChain(t, 12), 12, node)
			poster := crypto.PubkeyToAddress(h.poster.key.PublicKey)
			node.from[common.Hash{0xd}] = poster
			h.c.cfg.Poster, h.c.cfg.ExpectExternal = poster, expect
			h.c.Settlements(settlements(
				deriver.Record{TxHash: common.Hash{0xf}, LastL2Block: 4},
				deriver.Record{TxHash: common.Hash{0xe}, LastL2Block: 8},
				deriver.Record{TxHash: common.Hash{0xd}, LastL2Block: 12},
			))
			lines := captureLogs(h.c)
			h.c.RecoverFailed(t.Context())
			h.begin(Posted[*Held]{Height: 4, Post: common.Hash{0xf}})
			h.c.ledger.MarkSettled(4, common.Hash{0xf})
			h.cursor.Store(12)
			h.c.RecoverFailed(t.Context())
			h.c.Close()
			out := lines.String()
			require.Equal(t, 2, strings.Count(out, "event=eez.composer.batch.confirmed"), out)
			require.Contains(t, out, "to=4")
			require.Contains(t, out, "to=12")
			if expect {
				require.Regexp(t, `INFO.*event=eez.composer.batch.external .*to=8`, out)
				require.NotContains(t, out, "external.unexpected")
			} else {
				require.Regexp(t, `EROR.*event=eez.composer.batch.external.unexpected .*to=8`, out)
			}
		})
	}
}

// TestComposerAuditsASupersededPosting: a finalized height another poster
// settled is no reorg: the posting it superseded is not looked for.
func TestComposerAuditsASupersededPosting(t *testing.T) {
	chain := newTestChain(t, 8, 8)
	node := &triggers{landed: map[common.Hash]bool{}}
	h := newHarness(t, chain, 8, node)
	h.c.Settlements(settlements(deriver.Record{TxHash: common.Hash{0xe}, LastL2Block: 8}))
	pool := NewHeldPool()
	h.c.Recover(pool, nil)
	// The rival's block carries the outbound transaction.
	out := held(addr(0xa), 0, Outbound, 1)
	out.Hash = chain.blocks[8].Transactions()[0].Hash()
	require.NoError(t, pool.Push(out, 0))
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: chain.header(8), Txs: pool.PopN(1)})
	lines := captureLogs(h.c)
	h.cursor.Store(8)
	h.final.Store(8)
	h.c.RecoverFailed(t.Context())
	h.c.RecoverFailed(t.Context())
	h.c.Close()
	require.Empty(t, h.c.ledger.entries)
	require.NotContains(t, lines.String(), "finality_audit.rolled_out")
	require.Zero(t, pool.Len())
	require.False(t, pool.Holds(out.Hash), "final in the rival's block")
}

// TestComposerAuditsASettlementReplaced: an L1 reorg that replaces a
// settlement with a rival's at the same height moves no cursor; at
// finality, of the composer's transactions those the final block holds are
// final and the others return to the pool, whether its posting left L1 or
// landed again without the settlement. A batch disposed of against a first
// rival, its block holding kept, is decided by a second rival's, which holds
// none. A block that cannot be read returns them all.
func TestComposerAuditsASettlementReplaced(t *testing.T) {
	for _, c := range []struct {
		name string
		// landed has the composer's posting settle the height first.
		landed bool
		// back lands the posting again after the reorg.
		back bool
		// unread leaves the final block unreadable.
		unread bool
		// resent has omitted sent again and drained by a later batch before
		// finality, settled when settledAgain: that copy keeps its hold.
		resent, settledAgain bool
		// requeued lists the transactions back in the pool, kept and
		// omitted.
		requeued func(kept, omitted *Held) []*Held
	}{
		{name: "the posting left L1", landed: true, requeued: func(_, o *Held) []*Held { return []*Held{o} }},
		{name: "the posting back without the settlement", landed: true, back: true, requeued: func(_, o *Held) []*Held { return []*Held{o} }},
		{name: "a second rival", requeued: func(k, o *Held) []*Held { return []*Held{k, o} }},
		{name: "the final block unreadable", landed: true, unread: true, requeued: func(k, o *Held) []*Held { return []*Held{k, o} }},
		{name: "a later copy in flight", landed: true, resent: true, requeued: func(*Held, *Held) []*Held { return nil }},
		{name: "a later copy settled", landed: true, resent: true, settledAgain: true, requeued: func(*Held, *Held) []*Held { return nil }},
	} {
		t.Run(c.name, func(t *testing.T) {
			chain := newTestChain(t, 8, 8)
			node := &triggers{landed: map[common.Hash]bool{}}
			h := newHarness(t, chain, 8, node)
			var settlement atomic.Pointer[deriver.Record]
			first := common.Hash{0xf}
			if !c.landed {
				first = common.Hash{0xe}
			}
			settlement.Store(&deriver.Record{TxHash: first, LastL2Block: 8})
			h.c.Settlements(func(from, to uint64) []deriver.Record { return settlements(*settlement.Load())(from, to) })
			pool := NewHeldPool()
			h.c.Recover(pool, nil)
			kept := held(addr(0xa), 0, Outbound, 1)
			kept.Hash = chain.blocks[8].Transactions()[0].Hash()
			omitted := held(addr(0xb), 0, Outbound, 2)
			require.NoError(t, pool.Push(kept, 0))
			require.NoError(t, pool.Push(omitted, 0))
			h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: chain.header(8), Txs: pool.PopN(2)})
			if c.landed {
				h.c.ledger.MarkSettled(8, common.Hash{0xf})
			}
			h.cursor.Store(8)
			h.c.RecoverFailed(t.Context())
			if c.landed {
				require.True(t, pool.Holds(omitted.Hash), "settled, held until final")
			}
			// The reorg: a rival's block at height 8, holding kept alone, or,
			// replacing the first rival's, nothing.
			settlement.Store(&deriver.Record{TxHash: common.Hash{0xd}, LastL2Block: 8})
			if !c.landed {
				require.True(t, pool.Holds(kept.Hash), "ran in the first rival's block")
				h.chain.blocks[8] = types.NewBlockWithHeader(chain.header(8), nil)
			}
			if c.back {
				node.mu.Lock()
				node.landed[common.Hash{0xf}] = true
				node.mu.Unlock()
			}
			if c.unread {
				h.chain.head = 7
			}
			if c.resent {
				again := held(addr(0xb), 0, Outbound, 2)
				require.NoError(t, pool.Push(again, 0))
				require.Equal(t, []*Held{again}, pool.PopN(1))
				if c.settledAgain {
					pool.Release([]*Held{again})
				}
			}
			h.final.Store(8)
			h.c.RecoverFailed(t.Context())
			h.c.Close()
			want := c.requeued(kept, omitted)
			require.ElementsMatch(t, want, pool.PopN(math.MaxInt))
			if c.resent {
				require.True(t, pool.Holds(omitted.Hash), "the later copy keeps its hold")
				pool.Drop([]*Held{omitted})
				require.True(t, pool.Holds(omitted.Hash), "dropping the old copy leaves the later one's hold")
			}
			if !slices.Contains(want, kept) {
				require.False(t, pool.Holds(kept.Hash), "final in the rival's block")
			}
		})
	}
}

// TestComposerAuditsAPostingSupersededAndPruned: a posting another poster
// superseded is not looked for at finality, when derivation has pruned the
// settlement that superseded it.
func TestComposerAuditsAPostingSupersededAndPruned(t *testing.T) {
	chain := newTestChain(t, 8, 8)
	node := &triggers{landed: map[common.Hash]bool{}}
	h := newHarness(t, chain, 8, node)
	var pruned atomic.Bool
	rival := settlements(deriver.Record{TxHash: common.Hash{0xe}, LastL2Block: 8})
	h.c.Settlements(func(from, to uint64) []deriver.Record {
		if pruned.Load() {
			return nil
		}
		return rival(from, to)
	})
	pool := NewHeldPool()
	h.c.Recover(pool, nil)
	out := held(addr(0xa), 0, Outbound, 1)
	out.Hash = chain.blocks[8].Transactions()[0].Hash()
	require.NoError(t, pool.Push(out, 0))
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: chain.header(8), Txs: pool.PopN(1)})
	lines := captureLogs(h.c)
	h.cursor.Store(8)
	h.c.RecoverFailed(t.Context())
	pruned.Store(true)
	h.final.Store(8)
	h.c.RecoverFailed(t.Context())
	h.c.Close()
	require.Empty(t, h.c.ledger.entries)
	require.NotContains(t, lines.String(), "finality_audit.rolled_out")
	require.Zero(t, pool.Len())
	require.False(t, pool.Holds(out.Hash), "final in the rival's block")
}

// TestComposerAttributesPastPrunedSettlements: settlements derivation pruned
// before they were attributed are skipped, not waited for; those L1
// finalized after are no longer watched for replacement.
func TestComposerAttributesPastPrunedSettlements(t *testing.T) {
	h := newHarness(t, newTestChain(t, 12), 12, senders{from: map[common.Hash]common.Address{}})
	x := newIndex(
		deriver.Record{L1Block: 1, TxHash: common.Hash{0x4}, LastL2Block: 4},
		deriver.Record{L1Block: 2, TxHash: common.Hash{0x8}, LastL2Block: 8},
		deriver.Record{L1Block: 3, TxHash: common.Hash{0xc}, LastL2Block: 12},
	)
	h.c.Settlements(x.Settling)
	h.begin(Posted[*Held]{Height: 12, Post: common.Hash{0xc}})
	lines := captureLogs(h.c)
	h.cursor.Store(4)
	h.c.RecoverFailed(t.Context())
	x.Prune(3)
	h.cursor.Store(12)
	h.c.RecoverFailed(t.Context())
	require.Len(t, h.c.attributed, 1)
	h.final.Store(12)
	h.c.RecoverFailed(t.Context())
	require.Empty(t, h.c.attributed)
	h.c.Close()
	out := lines.String()
	require.Equal(t, 1, strings.Count(out, "event=eez.composer.batch.confirmed to=12 "), out)
}

// TestComposerReleasesItsOwnSettlementQuietly: a batch derivation passed
// before its verdict, settled whole by its own posting, is no partial one.
func TestComposerReleasesItsOwnSettlementQuietly(t *testing.T) {
	chain := newTestChain(t, 8, 8)
	h := newHarness(t, chain, 8, &triggers{landed: map[common.Hash]bool{}})
	h.c.Settlements(settlements(deriver.Record{TxHash: common.Hash{0xf}, LastL2Block: 8}))
	pool := NewHeldPool()
	h.c.Recover(pool, nil)
	out := held(addr(0xa), 0, Outbound, 1)
	out.Hash = chain.blocks[8].Transactions()[0].Hash()
	require.NoError(t, pool.Push(out, 0))
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: chain.header(8), Txs: pool.PopN(1)})
	lines := captureLogs(h.c)
	h.cursor.Store(8)
	h.c.RecoverFailed(t.Context())
	h.c.Close()
	r, _ := h.resolution(8)
	require.Equal(t, Settled, r)
	require.NotContains(t, lines.String(), "recovery.settled_partial")
	require.NotContains(t, lines.String(), "recovery.nonce_burned")
	require.True(t, pool.Holds(out.Hash), "settled, not final")
}

// TestComposerEvents: a slot logs its invocation, and each posting its kind
// as dispatched and its verdict as observed.
func TestComposerEvents(t *testing.T) {
	t.Run("anchor", func(t *testing.T) {
		chain := newTestChain(t, 8)
		h := newHarness(t, chain, 8, newLanding(t, chain.blocks[8].Hash()))
		lines := captureLogs(h.c)
		h.slot(t, 8, 50, sequencer.ModeSteady)
		require.Eventually(t, func() bool { r, _ := h.resolution(8); return r == Settled }, 5*time.Second, time.Millisecond)
		h.c.Close()
		out := lines.String()
		require.Regexp(t, `event=eez.composer.sync_slot.invoked .*mode=steady`, out)
		require.Regexp(t, `event=eez.composer.phase1.bundle.dispatched .*to=8`, out)
		require.Regexp(t, `INFO.*event=eez.composer.bundle.observed .*verdict=settled`, out)
	})
	t.Run("refused", func(t *testing.T) {
		h := newHarness(t, newTestChain(t, 8), 8, &triggers{landed: map[common.Hash]bool{}})
		lines := captureLogs(h.c)
		pool := NewHeldPool()
		h.c.Recover(pool, func(context.Context, *types.Header) (*types.Header, error) { return nil, nil })
		for n := range uint64(3) {
			require.NoError(t, pool.Push(held(addr(0xa), n, Inbound, byte(n+1)), 0))
		}
		inBatch := pool.PopN(2)
		h.begin(Posted[*Held]{Height: 8, Terminal: h.chain.header(8), Txs: inBatch, Outcome: refusedFor(h.chain.header(8), inBatch[0])})
		h.c.ledger.MarkFailed(8, common.Hash{}, false)
		h.c.RecoverFailed(t.Context())
		out := lines.String()
		require.Regexp(t, `EROR.*event=eez.composer.prover.poison_ejected .*nonce=0`, out)
		require.Regexp(t, `EROR.*event=eez.composer.prover.poison_in_flight_evicted .*nonce=1`, out)
		require.Regexp(t, `EROR.*event=eez.composer.prover.poison_queued_evicted .*nonce=2`, out)
		require.Empty(t, pool.PopN(math.MaxInt))
	})
	t.Run("chunk", func(t *testing.T) {
		h := newHarness(t, newTestChain(t, 12, 2, 8), 8, nil)
		lines := captureLogs(h.c)
		h.slot(t, 12, 50, sequencer.ModeSteady)
		h.targets(t)
		h.c.Close()
		require.Regexp(t, `event=eez.composer.emission.historical_chunk .*to=4`, lines.String())
	})
}

// TestComposerRollsOutADisposedPartialBatch: the rest of a disposed partial
// batch requeues in drain order; the transactions that ran stay held until
// an L1 reorg rolls the batch out, and once its posting has left L1 for
// good recovery requeues exactly them, uncharged.
func TestComposerRollsOutADisposedPartialBatch(t *testing.T) {
	chain := newTestChain(t, 8, 8)
	ran := held(addr(0xa), 0, Outbound, 1)
	ran.Hash = chain.blocks[8].Transactions()[0].Hash()
	cut, landed := held(addr(0xb), 0, Outbound, 2), held(addr(0xc), 0, Inbound, 3)
	dropped := held(addr(0xd), 0, Inbound, 4)
	node := &reorged{landed: map[common.Hash]bool{landed.Hash: true}}
	node.head.Store(1)
	h := newHarness(t, chain, 8, node)
	pool := NewHeldPool()
	h.c.Recover(pool, func(context.Context, *types.Header) (*types.Header, error) { return nil, nil })
	for _, tx := range []*Held{ran, cut, landed, dropped} {
		require.NoError(t, pool.Push(tx, 0))
	}
	h.cursor.Store(5)
	h.c.RecoverFailed(t.Context())
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: chain.header(8), Txs: pool.PopN(math.MaxInt)})
	h.c.ledger.MarkSettledPartial(8, common.Hash{0xf})
	h.cursor.Store(8)
	h.c.RecoverFailed(t.Context())
	require.Equal(t, []*Held{cut, dropped}, pool.PopN(math.MaxInt))
	require.True(t, pool.Holds(ran.Hash), "ran, not final")
	node.dropped.Store(true)
	h.cursor.Store(4)
	h.c.RecoverFailed(t.Context())
	require.Eventually(t, func() bool {
		node.head.Add(1)
		h.c.RecoverFailed(t.Context())
		_, ok := h.resolution(8)
		return !ok
	}, 5*time.Second, time.Millisecond)
	require.Equal(t, []*Held{ran, landed}, pool.PopN(math.MaxInt))
	require.Zero(t, ran.Attempts+landed.Attempts)
}

// TestComposerRollsOutARefusedPartialBatch: the culprit of a refused batch
// L1 kept part of is charged once and waits in the pool: once an L1 reorg
// rolls the batch out, recovery requeues what ran and charges nothing more.
func TestComposerRollsOutARefusedPartialBatch(t *testing.T) {
	chain := newTestChain(t, 8, 8)
	ran := held(addr(0xa), 0, Outbound, 1)
	ran.Hash = chain.blocks[8].Transactions()[0].Hash()
	culprit := held(addr(0xb), 0, Outbound, 2)
	node := &reorged{landed: map[common.Hash]bool{}}
	node.head.Store(1)
	h := newHarness(t, chain, 8, node)
	pool := NewHeldPool()
	h.c.Recover(pool, func(context.Context, *types.Header) (*types.Header, error) { return nil, nil })
	for _, tx := range []*Held{ran, culprit} {
		require.NoError(t, pool.Push(tx, 0))
	}
	h.cursor.Store(5)
	h.c.RecoverFailed(t.Context())
	h.begin(Posted[*Held]{Height: 8, Terminal: chain.header(8), Txs: pool.PopN(math.MaxInt), Outcome: refusedFor(chain.header(8), culprit)})
	h.c.ledger.MarkSettledPartial(8, common.Hash{})
	h.cursor.Store(8)
	h.c.RecoverFailed(t.Context())
	require.Equal(t, []*Held{culprit}, pool.PopN(math.MaxInt), "the culprit charged")
	require.Equal(t, uint32(1), culprit.Attempts)
	pool.PushFront([]*Held{culprit})
	node.dropped.Store(true)
	h.cursor.Store(4)
	h.c.RecoverFailed(t.Context())
	require.Eventually(t, func() bool {
		node.head.Add(1)
		h.c.RecoverFailed(t.Context())
		_, ok := h.resolution(8)
		return !ok
	}, 5*time.Second, time.Millisecond)
	require.Equal(t, []*Held{ran, culprit}, pool.PopN(math.MaxInt))
	require.Zero(t, ran.Attempts)
	require.Equal(t, uint32(1), culprit.Attempts)
}

// reorged is a rolling L1 on which the transactions in landed have
// receipts until an L1 reorg drops them.
type reorged struct {
	rolling
	landed  map[common.Hash]bool
	dropped atomic.Bool
}

func (r *reorged) Receipt(_ context.Context, h common.Hash) (*l1.Receipt, error) {
	if !r.dropped.Load() && r.landed[h] {
		return &l1.Receipt{Status: 1}, nil
	}
	return nil, nil
}

// TestComposerKeepsAPartialBatchItCannotRead: a partial batch whose rebuilt
// block cannot be read waits for the next call.
func TestComposerKeepsAPartialBatchItCannotRead(t *testing.T) {
	h := newHarness(t, newTestChain(t, 8), 8, &triggers{landed: map[common.Hash]bool{}})
	pool := NewHeldPool()
	h.c.Recover(pool, nil)
	require.NoError(t, pool.Push(held(addr(0xa), 0, Outbound, 1), 0))
	h.begin(Posted[*Held]{Height: 9, Post: common.Hash{0xf}, Txs: pool.PopN(1)})
	h.c.ledger.MarkSettledPartial(9, common.Hash{0xf})
	h.cursor.Store(9)
	h.c.RecoverFailed(t.Context())
	r, _ := h.resolution(9)
	require.Equal(t, SettledPartial, r)
	require.Zero(t, pool.Len())
}

// TestComposerChargesARefusedCulpritL1Settled: a batch the provers refused
// whose height L1 settled after all charges its culprit unless the culprit
// ran; the rest requeue uncharged, the batch never having been posted.
func TestComposerChargesARefusedCulpritL1Settled(t *testing.T) {
	for _, ran := range []bool{false, true} {
		t.Run(fmt.Sprintf("ran=%v", ran), func(t *testing.T) {
			chain := newTestChain(t, 8, 8)
			h := newHarness(t, chain, 8, &triggers{landed: map[common.Hash]bool{}})
			pool := NewHeldPool()
			h.c.Recover(pool, func(context.Context, *types.Header) (*types.Header, error) { return nil, follower.ErrBelowSafe })
			other, culprit := held(addr(0xa), 0, Outbound, 1), held(addr(0xb), 0, Outbound, 2)
			if ran {
				culprit.Hash = chain.blocks[8].Transactions()[0].Hash()
			}
			behind := held(addr(0xb), 1, Outbound, 3)
			for _, tx := range []*Held{other, culprit, behind} {
				require.NoError(t, pool.Push(tx, 0))
			}
			inBatch := pool.PopN(2)
			pool.Composed(inBatch, 8)
			h.begin(Posted[*Held]{Height: 8, Terminal: chain.header(8), Txs: inBatch, Outcome: refusedFor(chain.header(8), culprit)})
			h.c.ledger.MarkFailed(8, common.Hash{}, false)
			h.c.RecoverFailed(t.Context())
			h.cursor.Store(8)
			h.c.RecoverFailed(t.Context())
			want := []*Held{other, culprit, behind}
			if ran {
				want = []*Held{other, behind}
			}
			require.Equal(t, want, pool.PopN(math.MaxInt))
			require.Zero(t, other.Attempts)
			require.Equal(t, !ran, culprit.Attempts == 1)
			pool.mu.Lock()
			defer pool.mu.Unlock()
			require.Equal(t, ran, pool.settled[culprit.Hash] != nil, "a culprit that ran stays held until final")
			require.Empty(t, pool.discarded, "none evicted")
		})
	}
}

// auditing returns a harness, its L1 and its pool, whose ledger holds a
// batch settled at height 8 by a posting at L1 block 90, carrying a trigger
// landing at each of the L1 blocks at, with L1 final at 100.
func auditing(t *testing.T, at ...uint64) (*harness, *triggers, *HeldPool, []*Held) {
	t.Helper()
	post := common.Hash{0xf}
	node := &triggers{landed: map[common.Hash]bool{post: true}, at: map[common.Hash]uint64{post: 90}}
	h := newHarness(t, newTestChain(t, 8), 8, node)
	h.l1Final.Store(100)
	pool := NewHeldPool()
	h.c.Recover(pool, nil)
	var txs []*Held
	for i, b := range at {
		tx := held(addr(0xa), uint64(i), Inbound, byte(i+1))
		node.landed[tx.Hash], node.at[tx.Hash] = true, b
		require.NoError(t, pool.Push(tx, 0))
		txs = append(txs, tx)
	}
	h.begin(Posted[*Held]{Height: 8, Post: post, Txs: pool.PopN(len(at))})
	h.c.ledger.MarkSettled(8, post)
	h.cursor.Store(8)
	h.final.Store(8)
	return h, node, pool, txs
}

// audit runs RecoverFailed and waits for the audits it starts.
func (h *harness) audit(t *testing.T) {
	h.c.RecoverFailed(t.Context())
	h.c.wg.Wait()
}

// idle audits with L1's finality unchanged and requires no read of node.
func (h *harness) idle(t *testing.T, node *triggers, msg string) {
	t.Helper()
	reads := len(node.asked)
	h.audit(t)
	require.Len(t, node.asked, reads, msg)
}

// TestComposerAuditWaitsForTheTriggersFinality: a trigger whose receipt L1
// has yet to finalize at the audit, landing after its settlement, is
// audited again once L1 finalizes the receipt's block, not before:
// forgotten once final, returned to the pool once a reorg drops it, kept
// for the block a reorg moves it to, kept for the next finality when a read
// fails.
func TestComposerAuditWaitsForTheTriggersFinality(t *testing.T) {
	for _, c := range []struct {
		name string
		at   uint64
		// during finalizes the receipt's block during the first audit.
		during bool
		// then changes L1 before it finalizes the receipt's block.
		then func(node *triggers, trigger *Held)
		// next is the L1 block the batch then waits for.
		next           uint64
		kept, requeued bool
	}{
		{name: "final at the audit", at: 100},
		{name: "finalized after", at: 101},
		// Finality read after the receipt would vouch for a block a reorg
		// may have replaced since.
		{name: "finalized during the reads", at: 101, during: true},
		{name: "rolled out", at: 101, then: func(node *triggers, trigger *Held) { node.landed[trigger.Hash] = false }, requeued: true},
		{name: "moved", at: 101, then: func(node *triggers, trigger *Held) { node.at[trigger.Hash] = 102 }, next: 102},
		// Requeued, the trigger would no longer be tracked.
		{name: "unread", at: 101, then: func(node *triggers, _ *Held) { node.failed = errors.New("node down") }, next: 102, kept: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, node, pool, txs := auditing(t, c.at)
			if c.during {
				var reads atomic.Int32
				// The posting's receipt, then the trigger's.
				node.read = func() {
					if reads.Add(1) == 2 {
						h.l1Final.Store(101)
					}
				}
			}
			h.audit(t)
			if c.at > 100 {
				_, ok := h.resolution(8)
				require.True(t, ok, "kept for another audit")
				if !c.during {
					h.idle(t, node, "audited again before L1 finalized the receipt's block")
				}
				if c.then != nil {
					c.then(node, txs[0])
				}
				h.l1Final.Store(101)
				h.audit(t)
			}
			if c.next > 0 {
				h.idle(t, node, "audited again before L1 finalized the block it waits for")
				reads := len(node.asked)
				h.l1Final.Store(c.next)
				h.audit(t)
				require.Greater(t, len(node.asked), reads, "audited once L1 finalized it")
			}
			h.c.Close()
			_, ok := h.resolution(8)
			require.Equal(t, c.kept, ok)
			require.Equal(t, c.requeued, pool.Len() == 1)
		})
	}
}

// TestComposerAuditAwaitsTheLatestTrigger: a batch kept for triggers L1 has
// yet to finalize is audited again once L1 finalizes the latest of their
// receipts' blocks, reading those receipts alone.
func TestComposerAuditAwaitsTheLatestTrigger(t *testing.T) {
	h, node, pool, _ := auditing(t, 101, 103, 102)
	h.audit(t)
	h.l1Final.Store(102)
	h.idle(t, node, "audited again before L1 finalized the latest receipt's block")
	reads := len(node.asked)
	h.l1Final.Store(103)
	h.audit(t)
	require.Len(t, node.asked, reads+3, "the triggers' receipts, not the posting's")
	h.c.Close()
	require.Empty(t, h.c.ledger.entries)
	require.Zero(t, pool.Len())
}

// TestComposerAuditFailureRequeues: a finality audit that cannot read L1
// returns the settlement's transactions to the pool, where the drain drops
// those whose nonces are spent.
func TestComposerAuditFailureRequeues(t *testing.T) {
	h := newHarness(t, newTestChain(t, 8), 8, &triggers{failed: errors.New("node down")})
	pool := NewHeldPool()
	h.c.Recover(pool, nil)
	out := held(addr(0xa), 0, Outbound, 1)
	require.NoError(t, pool.Push(out, 0))
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Txs: pool.PopN(1)})
	h.c.ledger.MarkSettled(8, common.Hash{0xf})
	h.cursor.Store(8)
	h.final.Store(8)
	h.c.RecoverFailed(t.Context())
	h.c.Close()
	require.Equal(t, []*Held{out}, pool.PopN(math.MaxInt))
}

// TestComposerPostsTheQuorum: a batch sized for every configured proof
// system is posted with those that attested, in order.
func TestComposerPostsTheQuorum(t *testing.T) {
	h := newHarness(t, newTestChain(t, 8), 8, nil)
	a, b, c := common.Address{0xa}, common.Address{0xb}, common.Address{0xc}
	h.c.cfg.Batcher.ProofSystems = []common.Address{a, b, c}
	h.prover.attesting = []common.Address{a, c}
	h.slot(t, 8, 50, sequencer.ModeSteady)
	require.Len(t, h.targets(t), 1)
	posted, err := protocol.DecodePostAndVerifyBatch(h.poster.inputs[0])
	require.NoError(t, err)
	require.Equal(t, []common.Address{a, c}, posted.ProofSystems)
	require.Equal(t, []uint64{0, 1}, posted.RollupIDsWithProofSystems[0].ProofSystemIndexes)
	require.Equal(t, [][]byte{append(bytes.Clone(testProof), 0xa), append(bytes.Clone(testProof), 0xc)}, posted.Proofs)
}

// TestComposerAttributesEachSettlementOnce: a settlement is attributed once,
// when derivation has passed all of it; those before the first call are
// not, nor one ending at an earlier one's block, which settled none.
func TestComposerAttributesEachSettlementOnce(t *testing.T) {
	h := newHarness(t, newTestChain(t, 12), 12, senders{from: map[common.Hash]common.Address{}})
	h.c.Settlements(settlements(
		deriver.Record{TxHash: common.Hash{0x4}, LastL2Block: 4},
		deriver.Record{TxHash: common.Hash{0x8}, LastL2Block: 8},
		deriver.Record{TxHash: common.Hash{0x9}, LastL2Block: 8},
		deriver.Record{TxHash: common.Hash{0xc}, LastL2Block: 12},
	))
	for _, height := range []uint64{4, 8, 12} {
		h.begin(Posted[*Held]{Height: height, Post: common.Hash{byte(height)}})
	}
	lines := captureLogs(h.c)
	for _, cursor := range []uint64{4, 6, 12, 12} {
		h.cursor.Store(cursor)
		h.c.RecoverFailed(t.Context())
	}
	h.c.Close()
	out := lines.String()
	require.NotContains(t, out, "event=eez.composer.batch.confirmed to=4 ", "before the first call")
	require.Equal(t, 1, strings.Count(out, "event=eez.composer.batch.confirmed to=8 "), out)
	require.Equal(t, 1, strings.Count(out, "event=eez.composer.batch.confirmed to=12 "), out)
	require.NotContains(t, out, "eez.composer.batch.unattributed", out)
}

// TestComposerAttributesPastAPrunedPrefix: attribution resumes at the first
// settlement derivation keeps, however many blocks it pruned before it,
// without reading the index once per block.
func TestComposerAttributesPastAPrunedPrefix(t *testing.T) {
	h := newHarness(t, newTestChain(t, 12), 12, senders{from: map[common.Hash]common.Address{}})
	x := newIndex(deriver.Record{L1Block: 1, TxHash: common.Hash{0x1}, LastL2Block: 4})
	reads := 0
	h.c.Settlements(func(from, to uint64) []deriver.Record {
		reads++
		return x.Settling(from, to)
	})
	h.begin(Posted[*Held]{Height: 100_004, Post: common.Hash{0xd}})
	lines := captureLogs(h.c)
	h.cursor.Store(4)
	h.c.RecoverFailed(t.Context())
	x.Append(deriver.Record{L1Block: 2, TxHash: common.Hash{0x2}, LastL2Block: 100_000})
	x.Append(deriver.Record{L1Block: 3, TxHash: common.Hash{0xd}, LastL2Block: 100_004})
	x.Prune(3)
	h.cursor.Store(100_004)
	reads = 0
	h.c.RecoverFailed(t.Context())
	h.c.Close()
	require.Equal(t, 1, strings.Count(lines.String(), "event=eez.composer.batch.confirmed to=100004 "), lines.String())
	require.Less(t, reads, 10)
}

// TestComposerAttributesReplacedSettlements: a settlement an L1 reorg
// replaced, the cursor never seen to move back, is attributed again with
// those after it; one unchanged is not. A settlement missing below the
// cursor, derivation retreating before it moves the cursor back, is not
// taken for final.
func TestComposerAttributesReplacedSettlements(t *testing.T) {
	other := common.Address{0xe}
	h := newHarness(t, newTestChain(t, 12), 12, senders{from: map[common.Hash]common.Address{{0xe}: other, {0xf}: other}})
	ours := []deriver.Record{
		{TxHash: common.Hash{0x4}, LastL2Block: 4, L1Block: 9, L1BlockHash: common.Hash{0x09}},
		{TxHash: common.Hash{0x8}, LastL2Block: 8, L1Block: 10, L1BlockHash: common.Hash{0x0a}},
		{TxHash: common.Hash{0xc}, LastL2Block: 12, L1Block: 11, L1BlockHash: common.Hash{0x0b}},
	}
	var index atomic.Pointer[[]deriver.Record]
	index.Store(&ours)
	h.c.Settlements(func(from, to uint64) []deriver.Record { return settlements(*index.Load()...)(from, to) })
	for _, r := range ours[1:] {
		h.begin(Posted[*Held]{Height: r.LastL2Block, Post: r.TxHash})
	}
	lines := captureLogs(h.c)
	h.cursor.Store(4)
	h.c.RecoverFailed(t.Context())
	h.cursor.Store(12)
	h.c.RecoverFailed(t.Context())
	// A reorg of L1 block 11: another poster settles the same height.
	replaced := []deriver.Record{ours[0], ours[1], {TxHash: common.Hash{0xe}, LastL2Block: 12, L1Block: 11, L1BlockHash: common.Hash{0x1b}}}
	index.Store(&replaced)
	h.c.RecoverFailed(t.Context())
	// A reorg of L1 blocks 10 and 11, seen with the cursor not yet moved back.
	retreated := ours[:1]
	index.Store(&retreated)
	h.c.RecoverFailed(t.Context())
	// Derived again: another poster settles up to 10 first.
	deeper := []deriver.Record{
		ours[0],
		{TxHash: common.Hash{0xf}, LastL2Block: 10, L1Block: 10, L1BlockHash: common.Hash{0x2a}},
		{TxHash: common.Hash{0xe}, LastL2Block: 12, L1Block: 11, L1BlockHash: common.Hash{0x2b}},
	}
	index.Store(&deeper)
	h.c.RecoverFailed(t.Context())
	h.c.RecoverFailed(t.Context())
	h.c.Close()
	out := lines.String()
	require.Equal(t, 1, strings.Count(out, "event=eez.composer.batch.confirmed to=8 "), out)
	require.Equal(t, 1, strings.Count(out, "event=eez.composer.batch.confirmed to=12 "), out)
	require.Equal(t, 1, strings.Count(out, "event=eez.composer.batch.external.unexpected to=10 "), out)
	require.Equal(t, 2, strings.Count(out, "event=eez.composer.batch.external.unexpected to=12 "), out)
}

// prevalidator records the blocks offered to it.
type prevalidator struct {
	testProver
	mu      sync.Mutex
	offered []offered
}

type offered struct {
	number, anchor uint64
	block          *types.Block
	witnessed      bool
}

func (p *prevalidator) Prevalidate(ctx context.Context, _, number uint64, load func(ctx context.Context) (*types.Header, *types.Block, *prove.Witness, error)) {
	anchor, b, wit, err := load(ctx)
	o := offered{number: number, block: b, witnessed: err == nil && wit != nil && len(wit.State) == 1}
	if anchor != nil {
		o.anchor = anchor.Number.Uint64()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.offered = append(p.offered, o)
}

// TestComposerPrevalidates: a block the node recorded is offered with its
// witness, a session beginning at the settled cursor; one settled, or
// replaced since it was recorded, is not.
func TestComposerPrevalidates(t *testing.T) {
	chain := newTestChain(t, 8)
	h := newHarness(t, chain, 8, nil)
	p := &prevalidator{}
	h.c.prover = p
	h.cursor.Store(4)
	replaced := types.CopyHeader(chain.header(7))
	replaced.Extra = []byte{1}
	for _, header := range []*types.Header{chain.header(6), chain.header(3), replaced} {
		h.c.Prevalidate(header)
		h.c.wg.Wait()
	}
	h.c.Close()
	h.c.Prevalidate(chain.header(8))
	h.c.wg.Wait()
	p.mu.Lock()
	defer p.mu.Unlock()
	require.Len(t, p.offered, 3, "none after Close")
	require.Equal(t, offered{number: 6, anchor: 4, block: chain.blocks[6], witnessed: true}, p.offered[0])
	require.Nil(t, p.offered[1].block, "settled")
	require.Nil(t, p.offered[2].block, "replaced")
}
