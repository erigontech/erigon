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
	"github.com/erigontech/erigon/eez/seqsig"
	"github.com/erigontech/erigon/eez/sequencer"
	"github.com/erigontech/erigon/execution/types"
)

func TestDecide(t *testing.T) {
	c := &Settlement{cfg: Config{K: 4, MaxBlocks: 8}}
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
	c      *Settlement
	// composer takes the dispositions of the batches begun, once recover set
	// its pool.
	composer *disposer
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
	h.c = NewSettlement(cfg, chain, witnessStore{}, h.prover, h.poster, obs, h.cursor.Load, h.final.Load, headTo, log.New())
	t.Cleanup(h.c.Close)
	return h
}

// recover has the settlement charge the held transactions of pool, through a
// composer answering no ticket, and replace a failed Sync block with
// substitute.
func (h *harness) recover(pool *HeldPool, substitute func(context.Context, *types.Header) (*types.Header, error)) {
	h.composer = &disposer{direct: direct{NewComposer(&Batcher{}, nil, &CrossChain{Pool: pool}, h.c.logger)}}
	h.c.ComposeWith(h.composer)
	h.c.Recover(substitute)
}

// replaced is a substitution that succeeds.
func replaced(context.Context, *types.Header) (*types.Header, error) { return nil, nil }

// disposer is a composer of no transaction: it only takes dispositions, and
// records them.
type disposer struct {
	direct
	disposed []*composepb.BatchDisposition
}

func (d *disposer) Dispose(x *composepb.Dispose) {
	d.disposed = append(d.disposed, x.GetDispositions()...)
	d.direct.Dispose(x)
}

// requireDisposed checks that the batches of posts, in order, were each
// disposed of once since the last call, charging no transaction.
func (h *harness) requireDisposed(t *testing.T, posts ...common.Hash) {
	t.Helper()
	var got []common.Hash
	for _, d := range h.composer.disposed {
		require.Empty(t, d.GetTxs())
		got = append(got, common.BytesToHash(d.GetBatchId()))
	}
	require.Equal(t, posts, got)
	h.composer.disposed = nil
}

// begin records p in the ledger as the batch of a rich Sync block built of
// its held transactions.
func (h *harness) begin(p Posted[*Held]) uint64 {
	if h.composer != nil && len(p.Txs) > 0 {
		h.composer.x.Pool.RecordBlock(p.Txs, seqsig.BlockID{Number: p.Height, Hash: p.Terminal.Hash()})
	}
	return h.c.ledger.Begin(Posted[BatchTx]{Height: p.Height, Post: p.Post, Terminal: p.Terminal, Batch: p.Batch, Txs: asBatchTxs(p.Txs...)})
}

// asBatchTxs returns txs as the settlement's ledger keeps them.
func asBatchTxs(txs ...*Held) []BatchTx {
	out := make([]BatchTx, len(txs))
	for i, tx := range txs {
		out[i] = BatchTx{Hash: tx.Hash, Sender: tx.Sender, Direction: tx.Direction, Nonce: tx.Nonce}
	}
	return out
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
		h.recover(poolOn(), nil)
		h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: h.chain.header(8), Txs: []*Held{held(addr(0xa), 0, Inbound, 1)}})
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

// TestComposerRolledOutTransactionsAreFree: a settlement an L1 reorg rolls
// out, derivation having confirmed it, disposed of part of it or neither, is
// watched again; once its posting has left L1 for good, its Sync block is
// replaced and no transaction is charged.
func TestComposerRolledOutTransactionsAreFree(t *testing.T) {
	post := common.Hash{0xf}
	for _, c := range []struct {
		name             string
		seen, partial    bool
		before, replaced []common.Hash
	}{
		{name: "unseen by derivation"},
		{name: "confirmed", seen: true, before: []common.Hash{post}},
		{name: "disposed of", seen: true, partial: true, before: []common.Hash{post}},
	} {
		t.Run(c.name, func(t *testing.T) {
			node := &rolling{}
			node.head.Store(1)
			h := newHarness(t, newTestChain(t, 8), 8, node)
			pool := poolOn()
			var rebuilt []common.Hash
			h.recover(pool, func(_ context.Context, failed *types.Header) (*types.Header, error) {
				rebuilt = append(rebuilt, failed.Hash())
				return nil, nil
			})
			txs := []*Held{held(addr(0xa), 0, Inbound, 1), held(addr(0xb), 0, Outbound, 2)}
			for _, tx := range txs {
				push(t, pool, tx, 0)
			}
			h.cursor.Store(5)
			h.c.RecoverFailed(t.Context())
			h.begin(Posted[*Held]{Height: 8, Post: post, Terminal: h.chain.header(8), Txs: txs})
			if c.partial {
				h.c.ledger.MarkSettledPartial(8, post)
			} else {
				h.c.ledger.MarkSettled(8, post)
			}
			if c.seen {
				h.cursor.Store(8)
				h.c.RecoverFailed(t.Context())
			}
			h.requireDisposed(t, c.before...)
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
			h.requireDisposed(t, post)
			require.Equal(t, []common.Hash{h.chain.blocks[8].Hash()}, rebuilt)
			require.Equal(t, txs, all(pool))
		})
	}
}

// TestComposerRolloutFreesTheNextBatch: a batch posted on a settlement an L1
// reorg rolls out fails for that, not for what it holds: recovery charges
// none of its transactions, whether it failed before the rollout was seen.
func TestComposerRolloutFreesTheNextBatch(t *testing.T) {
	first, next := common.Hash{0xf}, common.Hash{0xe}
	for _, before := range []bool{false, true} {
		t.Run(fmt.Sprintf("failed before %t", before), func(t *testing.T) {
			node := &rolling{}
			node.head.Store(1)
			node.has.Store(true)
			h := newHarness(t, newTestChain(t, 16), 16, node)
			pool := poolOn()
			// Derivation moved the head below both Sync blocks.
			h.recover(pool, func(context.Context, *types.Header) (*types.Header, error) { return nil, follower.ErrNotCanonical })
			settled := held(addr(0xa), 0, Outbound, 1)
			behind, other := held(addr(0xa), 1, Outbound, 2), held(addr(0xb), 0, Inbound, 3)
			for _, tx := range []*Held{settled, behind, other} {
				push(t, pool, tx, 0)
			}
			h.begin(Posted[*Held]{Height: 8, Post: first, Terminal: h.chain.header(8), Txs: []*Held{settled}})
			h.c.ledger.MarkSettled(8, first)
			h.cursor.Store(8)
			h.c.RecoverFailed(t.Context())
			h.requireDisposed(t, first)
			h.begin(Posted[*Held]{Height: 12, Post: next, Terminal: h.chain.header(12), Txs: []*Held{behind, other}})
			fail := func() { h.c.ledger.MarkFailed(12, next, false) }
			if before {
				fail()
			}
			h.cursor.Store(4)
			h.c.RecoverFailed(t.Context())
			if !before {
				fail()
				h.c.RecoverFailed(t.Context())
			}
			h.requireDisposed(t, next)
			require.Equal(t, []*Held{settled, behind, other}, all(pool))
		})
	}
}

// TestComposerDisposesOfPartialTransactions: once derivation passes a batch
// L1 kept part of, only the transaction where L1 stopped is charged, and only
// when the composer's own posting settled the height; those that ran stay
// held until that is final.
func TestComposerDisposesOfPartialTransactions(t *testing.T) {
	// ran's hash is that of the rebuilt block's transaction.
	cut, behind, landed, dropped := common.Hash{2}, common.Hash{5}, common.Hash{3}, common.Hash{4}
	for _, c := range []struct {
		name     string
		attempts uint32 // of the first unspent outbound transaction
		lookup   error
		allSpent bool
		// settler is the posting derivation recorded for the height, none
		// when zero.
		settler common.Hash
		// rest are the transactions held but ran, as counted.
		rest []counted
		kept bool // the batch waits for the next call
	}{
		{name: "the first unspent charged", settler: common.Hash{0xf}, rest: []counted{{cut, 1, 0}, {behind, 0, 0}, {landed, 0, 0}, {dropped, 0, 0}}},
		{name: "the charge evicts the chain", settler: common.Hash{0xf}, attempts: 2, rest: []counted{{landed, 0, 0}, {dropped, 0, 0}}},
		{name: "another posting's settlement charges none", settler: common.Hash{0xe}, attempts: 2, rest: []counted{{cut, 2, 0}, {behind, 0, 0}, {landed, 0, 0}, {dropped, 0, 0}}},
		{name: "no settlement record charges none", attempts: 2, rest: []counted{{cut, 2, 0}, {behind, 0, 0}, {landed, 0, 0}, {dropped, 0, 0}}},
		{name: "a lookup failing", settler: common.Hash{0xf}, lookup: errors.New("node down"), rest: []counted{{cut, 0, 0}, {behind, 0, 0}, {landed, 0, 0}, {dropped, 0, 0}}, kept: true},
		{name: "every transaction spent", settler: common.Hash{0xf}, allSpent: true, rest: []counted{{cut, 0, 0}, {behind, 0, 0}, {landed, 0, 0}, {dropped, 0, 0}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			chain := newTestChain(t, 8, 8)
			node := &triggers{landed: map[common.Hash]bool{landed: true}, failed: c.lookup}
			h := newHarness(t, chain, 8, node)
			if c.settler != (common.Hash{}) {
				h.c.Settlements(settlements(deriver.Record{TxHash: c.settler, LastL2Block: 8}))
			}
			pool := poolOn()
			h.recover(pool, nil)
			direction := Outbound
			if c.allSpent {
				direction = Inbound
				node.landed[cut], node.landed[dropped] = true, true
			}
			ran, stopped := held(addr(0xa), 0, Outbound, 1), held(addr(0xb), 0, direction, 2)
			ran.Hash = chain.blocks[8].Transactions()[0].Hash()
			stopped.Attempts = c.attempts
			// The next nonce of the transaction cut missed the batch.
			missed := held(addr(0xb), 1, direction, 5)
			in, out := held(addr(0xc), 0, Inbound, 3), held(addr(0xd), 0, Inbound, 4)
			for _, tx := range []*Held{ran, stopped, missed, in, out} {
				push(t, pool, tx, 0)
			}
			h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: chain.header(8), Txs: []*Held{ran, stopped, in, out}})
			h.c.ledger.MarkSettledPartial(8, common.Hash{0xf})
			h.cursor.Store(8)

			h.c.RecoverFailed(t.Context())
			r, _ := h.resolution(8)
			if c.kept {
				require.Equal(t, SettledPartial, r)
				require.Empty(t, h.composer.disposed)
			} else {
				require.Equal(t, Settled, r)
				require.Len(t, h.composer.disposed, 1)
			}
			require.Equal(t, append([]counted{{ran.Hash, 0, 0}}, c.rest...), counts(pool))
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
			pool := poolOn()
			h.recover(pool, nil)
			ran, cut := held(addr(0xa), 0, Inbound, 1), held(addr(0xb), 0, Inbound, 2)
			node.landed[ran.Hash] = true
			push(t, pool, ran, 0)
			push(t, pool, cut, 0)
			h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: h.chain.header(8), Txs: []*Held{ran, cut}})
			h.c.ledger.MarkSettledPartial(8, common.Hash{0xf})
			h.cursor.Store(8)
			var once sync.Once
			node.read = func() { once.Do(func() { c.move(h, &settlement) }) }

			h.c.RecoverFailed(t.Context())
			r, ok := h.resolution(8)
			require.True(t, ok)
			require.Equal(t, SettledPartial, r)
			require.Empty(t, h.composer.disposed)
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
	pool := poolOn()
	h.recover(pool, nil)
	out, cut := held(addr(0xa), 0, Outbound, 1), held(addr(0xb), 0, Inbound, 2)
	out.Hash = chain.blocks[8].Transactions()[0].Hash()
	push(t, pool, out, 0)
	push(t, pool, cut, 0)
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: chain.header(8), Txs: []*Held{out, cut}})
	h.c.ledger.MarkSettledPartial(8, common.Hash{0xf})
	h.cursor.Store(8)
	h.c.RecoverFailed(t.Context())
	require.Equal(t, []counted{{out.Hash, 0, 0}, {cut.Hash, 1, 0}}, counts(pool), "where L1 stopped")
}

// TestPartialCulprit: L1 stopped a partial batch at its first unspent
// outbound transaction, else at its first inbound one when unspent; a later
// inbound transaction may only be stuck behind one that ran and reverted.
func TestPartialCulprit(t *testing.T) {
	a, b := addr(0xa), addr(0xb)
	spentOf := func(txs ...*Held) func(BatchTx) bool {
		return func(tx BatchTx) bool {
			return slices.ContainsFunc(txs, func(s *Held) bool { return s.Hash == tx.Hash })
		}
	}
	culprit := func(spent func(BatchTx) bool, txs ...*Held) *common.Hash {
		tx, ok := partialCulprit(asBatchTxs(txs...), spent)
		if !ok {
			return nil
		}
		return &tx.Hash
	}
	t.Run("the first unspent outbound", func(t *testing.T) {
		keptOut, cutOut := held(a, 5, Outbound, 1), held(a, 6, Outbound, 2)
		includedIn, droppedIn := held(b, 3, Inbound, 3), held(b, 4, Inbound, 4)
		// Drain order may lead with an inbound transaction.
		require.Equal(t, &cutOut.Hash, culprit(spentOf(includedIn, keptOut), includedIn, keptOut, cutOut, droppedIn))
	})
	t.Run("the first inbound when unspent", func(t *testing.T) {
		keptOut, droppedIn, behindIn := held(a, 5, Outbound, 1), held(b, 4, Inbound, 4), held(b, 5, Inbound, 5)
		require.Equal(t, &droppedIn.Hash, culprit(spentOf(keptOut), keptOut, droppedIn, behindIn))
	})
	t.Run("none behind a spent inbound", func(t *testing.T) {
		revertedIn, stuckIn := held(b, 3, Inbound, 3), held(b, 4, Inbound, 4)
		require.Nil(t, culprit(spentOf(revertedIn), revertedIn, stuckIn))
	})
	t.Run("none when all are spent", func(t *testing.T) {
		x, y := held(a, 1, Inbound, 1), held(a, 2, Inbound, 2)
		require.Nil(t, culprit(spentOf(x, y), x, y))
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

// TestComposerSettlementLeftL1: a settlement, whole or partial, whose posting
// an L1 reorg dropped, or included again without settling, before derivation
// saw it fails, and the next slot posts again, though the cursor never moved.
func TestComposerSettlementLeftL1(t *testing.T) {
	for left, leave := range map[string]func(l *landing){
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
		for _, was := range []Resolution{Settled, SettledPartial} {
			t.Run(was.String()+", "+left, func(t *testing.T) {
				chain := newTestChain(t, 12)
				terminal := chain.blocks[8].Hash()
				if was == SettledPartial {
					terminal = common.Hash{0xba}
				}
				node := newLanding(t, terminal)
				h := newHarness(t, chain, 12, node)
				h.slot(t, 8, 50, sequencer.ModeSteady)
				require.Eventually(t, func() bool { r, _ := h.resolution(8); return r == was }, 5*time.Second, time.Millisecond)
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
// whose posting L1 dropped are watched again, and charged nothing once it has
// left L1 for good.
func TestComposerSettlementLeftL1IsFree(t *testing.T) {
	chain := newTestChain(t, 8)
	node := &rolling{}
	node.head.Store(1)
	h := newHarness(t, chain, 8, node)
	pool := poolOn()
	h.recover(pool, replaced)
	tx := held(addr(0xa), 0, Inbound, 1)
	push(t, pool, tx, 0)
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: chain.header(8), Txs: []*Held{tx}})
	h.c.ledger.MarkSettled(8, common.Hash{0xf})
	require.Eventually(t, func() bool {
		node.head.Add(1)
		h.c.RecoverFailed(t.Context())
		_, ok := h.resolution(8)
		return !ok
	}, 5*time.Second, time.Millisecond)
	h.requireDisposed(t, common.Hash{0xf})
	require.Equal(t, []*Held{tx}, all(pool))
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

// TestComposerDisposesOnceOfABatchSettledDuringItsDisposal: a partial batch
// whose verdict settles it whole while its disposal reads L1 is disposed of
// once, by the cursor, before finality ends it.
func TestComposerDisposesOnceOfABatchSettledDuringItsDisposal(t *testing.T) {
	trigger := held(addr(0xa), 0, Inbound, 1)
	post := common.Hash{0xf}
	node := &triggers{landed: map[common.Hash]bool{post: true, trigger.Hash: true}}
	h := newHarness(t, newTestChain(t, 8), 8, node)
	pool := poolOn()
	h.recover(pool, nil)
	push(t, pool, trigger, 0)
	watch := h.begin(Posted[*Held]{Height: 8, Post: post, Terminal: h.chain.header(8), Txs: []*Held{trigger}})
	var once sync.Once
	node.read = func() { once.Do(func() { h.c.ledger.Report(8, post, watch, Settled, false) }) }
	h.cursor.Store(8)
	h.final.Store(8)
	h.c.RecoverFailed(t.Context())
	h.c.RecoverFailed(t.Context())
	h.requireDisposed(t, post)
	require.Empty(t, h.c.ledger.entries)
	require.Equal(t, []*Held{trigger}, all(pool))
}

// triggers is an L1 on which the held transactions in landed have receipts.
type triggers struct {
	landed map[common.Hash]bool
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
		return &l1.Receipt{Status: 1}, nil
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
	setup := func(t *testing.T) *harness {
		node := &slowTriggers{triggers: triggers{landed: map[common.Hash]bool{}}, delay: 50 * time.Millisecond}
		h := newHarness(t, newTestChain(t, 8), 8, node)
		h.c.cfg.L1Read = 100 * time.Millisecond
		h.recover(poolOn(), replaced)
		var txs []*Held
		for i := byte(1); i <= n; i++ {
			txs = append(txs, held(addr(i), 0, Inbound, i))
		}
		h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: h.chain.header(8), Txs: txs})
		return h
	}
	recover := func(t *testing.T, h *harness) {
		t.Helper()
		start := time.Now()
		h.c.RecoverFailed(t.Context())
		require.Less(t, time.Since(start), 300*time.Millisecond, "not one read after another")
	}
	t.Run("a partial batch", func(t *testing.T) {
		h := setup(t)
		h.c.ledger.MarkSettledPartial(8, common.Hash{0xf})
		h.cursor.Store(8)
		recover(t, h)
		r, _ := h.resolution(8)
		require.Equal(t, Settled, r)
		h.requireDisposed(t, common.Hash{0xf})
	})
	t.Run("a failed batch", func(t *testing.T) {
		h := setup(t)
		h.c.ledger.MarkFailed(8, common.Hash{0xf}, true)
		recover(t, h)
		_, ok := h.resolution(8)
		require.False(t, ok)
		h.requireDisposed(t, common.Hash{0xf})
	})
}

// TestComposerChargeEvictsTheChain: a transaction out of attempts takes
// the rest of its chain in the batch with it.
func TestComposerChargeEvictsTheChain(t *testing.T) {
	h := newHarness(t, newTestChain(t, 8), 8, &triggers{landed: map[common.Hash]bool{}})
	pool := poolOn()
	h.recover(pool, replaced)
	root, behind := held(addr(0xa), 0, Inbound, 1), held(addr(0xa), 1, Inbound, 2)
	root.Attempts = maxAttempts - 1
	push(t, pool, root, 0)
	push(t, pool, behind, 0)
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: h.chain.header(8), Txs: []*Held{root, behind}})
	h.c.ledger.MarkFailed(8, common.Hash{0xf}, false)
	h.c.RecoverFailed(t.Context())
	require.Empty(t, all(pool))
}

// TestComposerRecoversOutboundTransactions: an outbound transaction of a
// failed batch is the rollup's, never on L1: it is charged without a lookup.
func TestComposerRecoversOutboundTransactions(t *testing.T) {
	out := held(addr(0xa), 0, Outbound, 1)
	node := &triggers{landed: map[common.Hash]bool{out.Hash: true}}
	h := newHarness(t, newTestChain(t, 8), 8, node)
	pool := poolOn()
	h.recover(pool, replaced)
	push(t, pool, out, 0)
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: h.chain.header(8), Txs: []*Held{out}})
	h.c.ledger.MarkFailed(8, common.Hash{0xf}, false)
	h.c.RecoverFailed(t.Context())
	require.Equal(t, []counted{{out.Hash, 1, 0}}, counts(pool))
	require.NotContains(t, node.asked, out.Hash)
}

// TestComposerRecoversHeldTransactions: a failed batch's Sync block is
// replaced, and the transactions that did not land are charged when the
// failure is theirs; all stay held but a chain out of attempts.
func TestComposerRecoversHeldTransactions(t *testing.T) {
	a, b := addr(0xa), addr(0xb)
	first, missed, other := common.Hash{1}, common.Hash{2}, common.Hash{3}
	uncharged := []counted{{first, 0, 0}, {missed, 0, 0}, {other, 0, 0}}
	charged := []counted{{first, 1, 0}, {missed, 0, 0}, {other, 1, 0}}
	for _, c := range []struct {
		name       string
		attempts   uint32 // of a's transaction
		skipped    bool
		excluded   bool
		landed     bool // a's transaction
		substitute error
		lookup     error
		held       []counted
		replaced   bool
		kept       bool // the failure stays for the next trigger
	}{
		{name: "charged", held: charged, replaced: true},
		{name: "a missed target block is an exclusion", excluded: true, held: []counted{{first, 0, 1}, {missed, 0, 0}, {other, 0, 1}}, replaced: true},
		{name: "a skipped slot is free", skipped: true, held: uncharged, replaced: true},
		{name: "a landed trigger is not charged", landed: true, held: []counted{{first, 0, 0}, {missed, 0, 0}, {other, 1, 0}}, replaced: true},
		{name: "the third failure evicts the chain", attempts: 2, held: []counted{{other, 1, 0}}, replaced: true},
		{name: "a height L1 settled waits for derivation", substitute: follower.ErrBelowSafe, held: uncharged, kept: true},
		{name: "a block no longer canonical", substitute: follower.ErrNotCanonical, held: charged, replaced: true},
		{name: "a stale parent waits for the next trigger", substitute: follower.ErrStaleParent, held: uncharged, kept: true},
		{name: "a substitution failing", substitute: errors.New("chain busy"), held: uncharged, kept: true},
		{name: "a lookup failing", lookup: errors.New("node down"), held: uncharged, kept: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			node := &triggers{landed: map[common.Hash]bool{first: c.landed}, failed: c.lookup}
			h := newHarness(t, newTestChain(t, 8), 8, node)
			pool := poolOn()
			var rebuilt []common.Hash
			h.recover(pool, func(_ context.Context, failed *types.Header) (*types.Header, error) {
				rebuilt = append(rebuilt, failed.Hash())
				return nil, c.substitute
			})
			// a's second transaction did not make the batch.
			txs := []*Held{held(a, 0, Inbound, 1), held(a, 1, Inbound, 2), held(b, 0, Inbound, 3)}
			txs[0].Attempts = c.attempts
			for _, tx := range txs {
				push(t, pool, tx, 0)
			}
			watch := h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: h.chain.header(8), Txs: []*Held{txs[0], txs[2]}})
			if c.excluded {
				h.c.ledger.Report(8, common.Hash{0xf}, watch, Dropped, false)
			} else {
				h.c.ledger.MarkFailed(8, common.Hash{0xf}, c.skipped)
			}

			h.c.RecoverFailed(t.Context())
			if c.replaced {
				require.Equal(t, []common.Hash{h.chain.blocks[8].Hash()}, rebuilt)
			}
			_, failing := h.c.ledger.Blocking(0)
			require.Equal(t, c.kept, failing)
			require.Equal(t, c.kept, len(h.composer.disposed) == 0)
			require.Equal(t, c.held, counts(pool))
		})
	}
}

// TestComposerDisposesOfAFailedBatchL1Settled: a failed batch whose height
// L1 settled after all is disposed of by what ran once derivation passes it,
// as a partial one: where L1 stopped is charged only when the composer's own
// posting settled the height.
func TestComposerDisposesOfAFailedBatchL1Settled(t *testing.T) {
	for _, c := range []struct {
		name      string
		direction Direction
		settler   common.Hash
		attempts  uint32
	}{
		{name: "its own posting", direction: Outbound, settler: common.Hash{0xf}, attempts: 1},
		{name: "another posting", direction: Outbound, settler: common.Hash{0xe}},
		{name: "an inbound one behind a spent trigger", direction: Inbound, settler: common.Hash{0xf}},
	} {
		t.Run(c.name, func(t *testing.T) {
			ran, cut := held(addr(0xa), 0, Inbound, 1), held(addr(0xb), 0, c.direction, 2)
			node := &triggers{landed: map[common.Hash]bool{ran.Hash: true}}
			h := newHarness(t, newTestChain(t, 8), 8, node)
			h.c.Settlements(settlements(deriver.Record{TxHash: c.settler, LastL2Block: 8}))
			pool := poolOn()
			h.recover(pool, func(context.Context, *types.Header) (*types.Header, error) { return nil, follower.ErrBelowSafe })
			push(t, pool, ran, 0)
			push(t, pool, cut, 0)
			h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: h.chain.header(8), Txs: []*Held{ran, cut}})
			h.c.ledger.MarkFailed(8, common.Hash{0xf}, false)
			h.c.RecoverFailed(t.Context())
			require.Empty(t, h.composer.disposed, "not before derivation passes the height")
			h.cursor.Store(8)
			h.c.RecoverFailed(t.Context())
			r, ok := h.resolution(8)
			require.True(t, ok)
			require.Equal(t, Settled, r)
			require.Len(t, h.composer.disposed, 1)
			require.Equal(t, []counted{{ran.Hash, 0, 0}, {cut.Hash, c.attempts, 0}}, counts(pool))
		})
	}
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

func captureLogs(to *log.Logger) *logLines {
	lines := &logLines{}
	logger := log.New()
	logger.SetHandler(log.StreamHandler(lines, log.TerminalFormatNoColor()))
	*to = logger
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
			lines := captureLogs(&h.c.logger)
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
	lines := captureLogs(&h.c.logger)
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

// TestComposerDisposesOfItsOwnSettlementQuietly: a batch derivation passed
// before its verdict, settled whole by its own posting, is no partial one.
func TestComposerDisposesOfItsOwnSettlementQuietly(t *testing.T) {
	chain := newTestChain(t, 8, 8)
	h := newHarness(t, chain, 8, &triggers{landed: map[common.Hash]bool{}})
	h.c.Settlements(settlements(deriver.Record{TxHash: common.Hash{0xf}, LastL2Block: 8}))
	h.recover(poolOn(), nil)
	out := held(addr(0xa), 0, Outbound, 1)
	out.Hash = chain.blocks[8].Transactions()[0].Hash()
	h.begin(Posted[*Held]{Height: 8, Post: common.Hash{0xf}, Terminal: chain.header(8), Txs: []*Held{out}})
	lines := captureLogs(&h.c.logger)
	h.cursor.Store(8)
	h.c.RecoverFailed(t.Context())
	h.c.Close()
	r, _ := h.resolution(8)
	require.Equal(t, Settled, r)
	require.NotContains(t, lines.String(), "recovery.settled_partial")
	h.requireDisposed(t, common.Hash{0xf})
}

// TestComposerEvents: a slot logs its invocation, and each posting its kind
// as dispatched and its verdict as observed.
func TestComposerEvents(t *testing.T) {
	t.Run("anchor", func(t *testing.T) {
		chain := newTestChain(t, 8)
		h := newHarness(t, chain, 8, newLanding(t, chain.blocks[8].Hash()))
		lines := captureLogs(&h.c.logger)
		h.slot(t, 8, 50, sequencer.ModeSteady)
		require.Eventually(t, func() bool { r, _ := h.resolution(8); return r == Settled }, 5*time.Second, time.Millisecond)
		h.c.Close()
		out := lines.String()
		require.Regexp(t, `event=eez.composer.sync_slot.invoked .*mode=steady`, out)
		require.Regexp(t, `event=eez.composer.phase1.bundle.dispatched .*to=8`, out)
		require.Regexp(t, `INFO.*event=eez.composer.bundle.observed .*verdict=settled`, out)
	})
	t.Run("chunk", func(t *testing.T) {
		h := newHarness(t, newTestChain(t, 12, 2, 8), 8, nil)
		lines := captureLogs(&h.c.logger)
		h.slot(t, 12, 50, sequencer.ModeSteady)
		h.targets(t)
		h.c.Close()
		require.Regexp(t, `event=eez.composer.emission.historical_chunk .*to=4`, lines.String())
	})
}

// TestComposerKeepsAPartialBatchItCannotRead: a partial batch whose rebuilt
// block cannot be read waits for the next call.
func TestComposerKeepsAPartialBatchItCannotRead(t *testing.T) {
	h := newHarness(t, newTestChain(t, 8), 8, &triggers{landed: map[common.Hash]bool{}})
	h.recover(poolOn(), nil)
	h.begin(Posted[*Held]{Height: 9, Post: common.Hash{0xf}, Terminal: &types.Header{}, Txs: []*Held{held(addr(0xa), 0, Outbound, 1)}})
	h.c.ledger.MarkSettledPartial(9, common.Hash{0xf})
	h.cursor.Store(9)
	h.c.RecoverFailed(t.Context())
	r, _ := h.resolution(9)
	require.Equal(t, SettledPartial, r)
	require.Empty(t, h.composer.disposed)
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
	lines := captureLogs(&h.c.logger)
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
	lines := captureLogs(&h.c.logger)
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
	lines := captureLogs(&h.c.logger)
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
