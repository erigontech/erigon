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

package follower_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/deriver/derivertest"
	"github.com/erigontech/erigon/eez/follower"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/l1/recording"
	"github.com/erigontech/erigon/eez/networks"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/protocol/da"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/types"
)

var (
	alice = common.HexToAddress("0xa11ce")
	bob   = common.HexToAddress("0xb0b")
)

var testConfig = follower.Config{
	Poll:          5 * time.Millisecond,
	FinalityEvery: 1,
	ReorgDepth:    l1.DefaultReorgDepth,
	Retry:         5 * time.Millisecond,
	MaxRetry:      20 * time.Millisecond,
	BootAttempts:  3,
}

// countingChain counts the blocks derivation builds, and fails building
// block failAt once with failErr, when set.
type countingChain struct {
	deriver.Chain
	mu      sync.Mutex
	built   int
	failAt  uint64
	failErr error
}

func (c *countingChain) Extend(ctx context.Context, parent *types.Header, in deriver.HeaderInputs, txs []types.Transaction, safe, finalized common.Hash) (*types.BlockWithReceipts, error) {
	c.mu.Lock()
	if c.failErr != nil && parent.Number.Uint64()+1 == c.failAt {
		err := c.failErr
		c.failErr = nil
		c.mu.Unlock()
		return nil, err
	}
	c.built++
	c.mu.Unlock()
	return c.Chain.Extend(ctx, parent, in, txs, safe, finalized)
}

// failOnce makes the next build of block n fail with err.
func (c *countingChain) failOnce(n uint64, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failAt, c.failErr = n, err
}

func (c *countingChain) Built() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.built
}

type node struct {
	m        *execmoduletester.ExecModuleTester
	chain    *countingChain
	follower *follower.Follower
	dir      string
	// logs holds the follower's log lines in logfmt, debug level included.
	logs *syncBuffer
}

func newNode(t *testing.T, reader l1.ChainReader) *node {
	t.Helper()
	m, chain := derivertest.NewL2(t)
	n := &node{m: m, dir: t.TempDir()}
	return n.restart(t, reader, chain)
}

// restart returns a node with a fresh follower on chain, the checkpoint
// directory kept, its configuration changed by opts.
func (n *node) restart(t *testing.T, reader l1.ChainReader, chain deriver.Chain, opts ...func(*follower.Config)) *node {
	t.Helper()
	cfg := testConfig
	cfg.Dir = n.dir
	for _, o := range opts {
		o(&cfg)
	}
	logs := &syncBuffer{}
	logger := log.New()
	logger.SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StreamHandler(logs, log.LogfmtFormat())))
	counting := &countingChain{Chain: chain}
	f, err := follower.New(reader, counting, derivertest.Config(), cfg, logger)
	require.NoError(t, err)
	return &node{m: n.m, chain: counting, follower: f, dir: n.dir, logs: logs}
}

// requireBlocks waits for the node's chain to hold want.
func (n *node) requireBlocks(t *testing.T, want ...*types.Block) {
	t.Helper()
	require.Eventually(t, func() bool {
		for _, b := range want {
			h, ok, err := n.chain.CanonicalHash(context.Background(), b.NumberU64())
			if err != nil || !ok || h != b.Hash() {
				return false
			}
		}
		return true
	}, 10*time.Second, 5*time.Millisecond)
}

// run runs the node's follower until the test ends, which waits for it to
// stop.
func (n *node) run(t *testing.T) (cancel func(), done <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	errc, stopped := make(chan error, 1), make(chan struct{})
	go func() {
		defer close(stopped)
		errc <- n.follower.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-stopped
	})
	return cancel, errc
}

func transfers(c *derivertest.Composer, n int) [][]byte {
	txs := make([][]byte, n)
	for i := range txs {
		txs[i] = c.Transfer(bob, uint64(i+1))
	}
	return txs
}

// TestFollow boots from the registry's deploy block, follows new
// settlements and L1 finality, and stops with its context. A restart keeps
// the finalized block while L1 finality is below the checkpoint.
func TestFollow(t *testing.T) {
	c := derivertest.NewComposer(t)
	first := c.Compose(nil,
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: transfers(c, 2)},
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{}},
	)
	l1First := c.Post(derivertest.Posting{Batch: first}).Header.Number

	n := newNode(t, c.L1)
	require.NoError(t, n.follower.Boot(t.Context()))
	n.requireBlocks(t, first.Blocks...)
	status := n.follower.Status()
	require.Equal(t, l1First, status.L1Scanned)
	require.Equal(t, uint64(2), status.Cursor)
	require.Equal(t, uint64(2), status.Safe)
	require.Equal(t, l1First, status.Last.L1Block)

	cancel, done := n.run(t)
	second := c.Compose([]da.Action{{
		SourceRollupID: protocol.MainnetRollupID, TargetRollupID: 1, SourceAddress: bob, TargetAddress: alice,
		Data: []byte{}, Success: true, ReturnData: []byte{},
	}}, derivertest.Block{Coinbase: bob, Extra: []byte{}, Txs: [][]byte{c.Transfer(alice, 1)}})
	c.Post(derivertest.Posting{Batch: second})
	n.requireBlocks(t, second.Blocks...)

	require.NoError(t, c.L1.Finalize(l1First))
	require.Eventually(t, func() bool {
		fc, err := n.m.ExecModule.GetForkChoice(context.Background())
		return err == nil && fc.FinalizedHash == first.Blocks[1].Hash() && fc.SafeHash == second.Blocks[0].Hash()
	}, 10*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool {
		s := n.follower.Status()
		return s.Finalized == 2 && s.Safe == 3 && s.L1Finalized == l1First
	}, 10*time.Second, 5*time.Millisecond)
	r, ok := n.follower.Deriver().Settlement(3)
	require.True(t, ok)
	require.Equal(t, l1First+1, r.L1Block)

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)

	again := n.restart(t, c.L1, n.chain.Chain)
	require.NoError(t, again.follower.Boot(t.Context()))
	s := again.follower.Status()
	require.Equal(t, uint64(2), s.Finalized)
	require.Equal(t, uint64(3), s.Safe)
	fc, err := n.m.ExecModule.GetForkChoice(t.Context())
	require.NoError(t, err)
	require.Equal(t, first.Blocks[1].Hash(), fc.FinalizedHash)
}

// failingForkChoice fails every fork choice with err.
type failingForkChoice struct {
	deriver.Chain
	err error
}

func (c failingForkChoice) ForkChoice(context.Context, common.Hash, common.Hash, common.Hash) error {
	return c.err
}

// TestBootUnexecutedGenesis boots on a node that wrote genesis without
// executing it, as before its first stage loop: the settled blocks derive on
// genesis state.
func TestBootUnexecutedGenesis(t *testing.T) {
	c := derivertest.NewComposer(t)
	first := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: transfers(c, 2)})
	c.Post(derivertest.Posting{Batch: first})

	_, chain := derivertest.NewL2Of(t, networks.Devnet, execmoduletester.WithUnexecutedGenesis())
	// The genesis allocates the history contract with nonce 1.
	historyNonce := func() uint64 {
		n, err := chain.Nonce(t.Context(), 0, params.HistoryStorageAddress.Value())
		require.NoError(t, err)
		return n
	}
	require.Zero(t, historyNonce(), "no genesis state before boot")
	errForkChoice := errors.New("fork choice failed")
	stuck, err := follower.New(c.L1, failingForkChoice{chain, errForkChoice}, derivertest.Config(), testConfig, log.New())
	require.NoError(t, err)
	require.ErrorIs(t, stuck.Boot(t.Context()), errForkChoice, "boot stops at a genesis it cannot execute")
	f, err := follower.New(c.L1, chain, derivertest.Config(), testConfig, log.New())
	require.NoError(t, err)
	require.NoError(t, f.Boot(t.Context()))
	require.Equal(t, uint64(1), historyNonce())
	h, ok, err := chain.CanonicalHash(t.Context(), 1)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, first.Blocks[0].Hash(), h)
}

// observing reports the follower's status on every log query.
type observing struct {
	l1.ChainReader
	follower *follower.Follower
	mu       sync.Mutex
	seen     map[uint64]follower.Status
}

func (o *observing) Logs(ctx context.Context, from, to uint64, address common.Address, topics [][]common.Hash) ([]*types.Log, error) {
	if f := o.follower; f != nil {
		o.mu.Lock()
		o.seen[from] = f.Status()
		o.mu.Unlock()
	}
	return o.ChainReader.Logs(ctx, from, to, address, topics)
}

// TestStatusDuringCatchUp checks that the status and L1 finality follow
// each scanned range of a catch-up, not only its end. Until the scan
// reaches L1's finalized block, the latest settled block stays unfinalized.
func TestStatusDuringCatchUp(t *testing.T) {
	c := derivertest.NewComposer(t)
	first := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: transfers(c, 1)})
	c.Post(derivertest.Posting{Batch: first})
	second := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: transfers(c, 1)})
	l1Second := c.Post(derivertest.Posting{Batch: second}).Header.Number
	third := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: transfers(c, 1)})
	l1Third := c.Post(derivertest.Posting{Batch: third}).Header.Number
	require.NoError(t, c.L1.Finalize(l1Third))

	reader := &observing{ChainReader: c.L1, seen: map[uint64]follower.Status{}}
	_, chain := derivertest.NewL2(t)
	cfg := testConfig
	cfg.Dir = t.TempDir()
	cfg.LogChunk = 1
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	f, err := follower.New(reader, chain, derivertest.Config(), cfg, logger)
	require.NoError(t, err)
	reader.follower = f
	require.NoError(t, f.Boot(t.Context()))

	for i, want := range []struct{ l1, cursor, finalized uint64 }{{l1Second, 1, 0}, {l1Third, 2, 1}} {
		during, ok := reader.seen[want.l1]
		require.True(t, ok, i)
		require.Equal(t, want.l1-1, during.L1Scanned, i)
		require.Equal(t, want.cursor, during.Cursor, i)
		require.Equal(t, l1Third, during.L1Finalized, i)
		require.Equal(t, want.finalized, during.Finalized, i)
	}
	require.Equal(t, l1Third, f.Status().L1Scanned)
	require.Equal(t, uint64(3), f.Status().Cursor)
	require.Equal(t, uint64(3), f.Status().Finalized)

	// One range holding every batch: the status follows each L1 block.
	_, l2 := derivertest.NewL2(t)
	watched := &observingChain{Chain: l2}
	cfg = testConfig
	cfg.Dir = t.TempDir()
	f, err = follower.New(c.L1, watched, derivertest.Config(), cfg, logger)
	require.NoError(t, err)
	watched.follower = f
	require.NoError(t, f.Boot(t.Context()))
	require.GreaterOrEqual(t, len(watched.seen), 3)
	during := watched.seen[len(watched.seen)-1]
	require.Equal(t, uint64(2), during.Cursor)
	require.Less(t, during.L1Scanned, l1Second-1)
	require.Equal(t, uint64(3), f.Status().Cursor)
}

// TestCatchUpResumesAcrossRanges: a catch-up that scans a partly applied
// batch and the batch resuming its Sync block in separate ranges, both in
// finalized L1 blocks, rewrites that block.
func TestCatchUpResumesAcrossRanges(t *testing.T) {
	c := derivertest.NewComposer(t)
	inbound := func(to common.Address, value uint64) da.Action {
		return da.Action{
			SourceRollupID: protocol.MainnetRollupID, TargetRollupID: 1, SourceAddress: common.HexToAddress("0x11"), TargetAddress: to,
			Value: *uint256.NewInt(value), Data: []byte{}, Success: true, ReturnData: []byte{},
		}
	}
	rival := c.Compose([]da.Action{inbound(alice, 7), inbound(bob, 8)},
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 1)}},
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 2)}},
	)
	c.Post(derivertest.Posting{Batch: rival, Applied: []int{0, 1}})
	resumed := c.Resume(rival, 2, derivertest.Block{Coinbase: bob, Extra: []byte("resumed"), Txs: [][]byte{c.Transfer(alice, 9)}})
	l1Resumed := c.Post(derivertest.Posting{Batch: resumed, Applied: []int{2}}).Header.Number
	require.NoError(t, c.L1.Finalize(l1Resumed))

	_, chain := derivertest.NewL2(t)
	cfg := testConfig
	cfg.Dir = t.TempDir()
	cfg.LogChunk = 1
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	f, err := follower.New(c.L1, chain, derivertest.Config(), cfg, logger)
	require.NoError(t, err)
	require.NoError(t, f.Boot(t.Context()))
	derivertest.RequireChain(t, chain, rival.Blocks[0], resumed.Syncs[2])
	require.Equal(t, uint64(2), f.Status().Finalized)
	fin, err := chain.Finalized(t.Context())
	require.NoError(t, err)
	require.Equal(t, resumed.Syncs[2].Hash(), fin)
}

// observingChain records the follower's status on every block it builds.
type observingChain struct {
	deriver.Chain
	follower *follower.Follower
	seen     []follower.Status
}

func (o *observingChain) Extend(ctx context.Context, parent *types.Header, in deriver.HeaderInputs, txs []types.Transaction, safe, finalized common.Hash) (*types.BlockWithReceipts, error) {
	if o.follower != nil {
		o.seen = append(o.seen, o.follower.Status())
	}
	return o.Chain.Extend(ctx, parent, in, txs, safe, finalized)
}

// tampered composes a block whose settlement the DA payload contradicts.
func tampered(c *derivertest.Composer) *derivertest.Batch {
	b := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 9)}})
	b.Payload.Span.Beneficiaries[0] = bob
	b.Batch.CallData = da.Encode((&da.Payload{RollupID: 1, Operations: b.Payload.Span.Encode()}).Messages()...)
	return b
}

// TestHaltOnDivergence is T-DRV-5 on canonical L1: a settled block the
// follower derives otherwise halts it.
func TestHaltOnDivergence(t *testing.T) {
	c := derivertest.NewComposer(t)
	first := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: transfers(c, 1)})
	c.Post(derivertest.Posting{Batch: first})

	n := newNode(t, c.L1)
	_, done := n.run(t)
	n.requireBlocks(t, first.Blocks...)
	c.Post(derivertest.Posting{Batch: tampered(c)})

	select {
	case err := <-done:
		require.ErrorIs(t, err, deriver.ErrDiverged)
	case <-time.After(10 * time.Second):
		t.Fatal("follower did not halt")
	}
	require.Regexp(t, `lvl=crit msg="\[eez\] local chain diverged from L1" event=eez.deriver.state.diverged_post err=`, n.logs.String())

	// A boot that meets the divergence halts too.
	again := n.restart(t, c.L1, n.chain.Chain)
	require.ErrorIs(t, again.follower.Boot(t.Context()), deriver.ErrDiverged)
}

// TestHaltOnUnsupportedPost: a settlement the follower cannot verify, here
// one binding an L1 block other than its own, halts it rather than retrying.
func TestHaltOnUnsupportedPost(t *testing.T) {
	c := derivertest.NewComposer(t)
	n := newNode(t, c.L1)
	_, done := n.run(t)
	b := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: transfers(c, 1)})
	b.Batch.BlockNumber = 5
	c.Post(derivertest.Posting{Batch: b})

	select {
	case err := <-done:
		require.ErrorIs(t, err, l1.ErrUnsupported)
	case <-time.After(10 * time.Second):
		t.Fatal("follower did not halt")
	}
}

// staleLogs serves logs and transactions from a stale copy of the chain
// once, as a lagging L1 node behind a load balancer would, and headers from
// the live chain.
type staleLogs struct {
	*recording.MemoryChain
	stale *recording.MemoryChain
	mu    sync.Mutex
	used  bool
}

func (r *staleLogs) source(to uint64, topics [][]common.Hash) *recording.MemoryChain {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.used || len(topics) != 1 || len(topics[0]) != 4 {
		return r.MemoryChain
	}
	if head, _ := r.stale.Head(context.Background()); head == nil || to < head.Number {
		return r.MemoryChain
	}
	r.used = true
	return r.stale
}

func (r *staleLogs) Logs(ctx context.Context, from, to uint64, address common.Address, topics [][]common.Hash) ([]*types.Log, error) {
	return r.source(to, topics).Logs(ctx, from, to, address, topics)
}

func (r *staleLogs) TransactionByBlockHashAndIndex(ctx context.Context, hash common.Hash, index uint64) (types.Transaction, error) {
	if tx, err := r.stale.TransactionByBlockHashAndIndex(ctx, hash, index); err == nil {
		return tx, nil
	}
	return r.MemoryChain.TransactionByBlockHashAndIndex(ctx, hash, index)
}

// snapshot copies the canonical blocks of c.
func snapshot(t *testing.T, c *recording.MemoryChain) *recording.MemoryChain {
	t.Helper()
	blocks := c.Canonical()
	for _, b := range blocks {
		b.Recorded = true
	}
	id, err := c.ChainID(context.Background())
	require.NoError(t, err)
	cp, err := recording.NewMemoryChain(id, blocks[0])
	require.NoError(t, err)
	for _, b := range blocks[1:] {
		require.NoError(t, cp.Append(b))
	}
	return cp
}

// TestRetryOnReorgedDivergence is T-DRV-5 on reorged L1: a divergence whose
// L1 block is no longer canonical is retried, and the replacement derived.
func TestRetryOnReorgedDivergence(t *testing.T) {
	c := derivertest.NewComposer(t)
	first := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: transfers(c, 1)})
	l1First := c.Post(derivertest.Posting{Batch: first}).Header.Number
	c.Post(derivertest.Posting{Batch: tampered(c)})
	stale := snapshot(t, c.L1)

	c.ReorgL1(l1First)
	c.Rewind(first.Blocks[0].Header())
	replacement := c.Compose(nil, derivertest.Block{Coinbase: bob, Extra: []byte{}, Txs: [][]byte{c.Transfer(alice, 2)}})
	c.Post(derivertest.Posting{Batch: replacement})

	reader := &staleLogs{MemoryChain: c.L1, stale: stale}
	n := newNode(t, reader)
	require.NoError(t, n.follower.Boot(t.Context()))
	require.True(t, reader.used, "the stale logs were read")
	n.requireBlocks(t, append(first.Blocks, replacement.Blocks...)...)
	require.Contains(t, n.logs.String(), `lvl=warn msg="[eez] divergence on a reorged L1 block, rewinding"`)
	require.NotContains(t, n.logs.String(), "lvl=crit")
}

// TestResume is T-DRV-4 on restart: a usable checkpoint resumes derivation
// where it stopped; an unusable one falls back to the newest settlement the
// local chain holds.
func TestResume(t *testing.T) {
	c := derivertest.NewComposer(t)
	var all []*types.Block
	for range 2 {
		b := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: transfers(c, 1)})
		c.Post(derivertest.Posting{Batch: b})
		all = append(all, b.Blocks...)
	}
	n := newNode(t, c.L1)
	require.NoError(t, n.follower.Boot(t.Context()))
	n.requireBlocks(t, all...)
	require.Equal(t, 2, n.chain.Built())
	cp, err := deriver.LoadCheckpoint(n.dir)
	require.NoError(t, err)
	require.NotNil(t, cp)

	t.Run("checkpoint", func(t *testing.T) {
		again := n.restart(t, c.L1, n.chain.Chain)
		require.NoError(t, again.follower.Boot(t.Context()))
		require.Zero(t, again.chain.Built())
		last, _ := again.follower.Deriver().Last()
		require.Equal(t, cp.TxHash, last.TxHash)
		require.Equal(t, uint64(2), again.follower.Deriver().Safe())
	})
	t.Run("resume point", func(t *testing.T) {
		stale := *cp
		stale.L1BlockHash = common.Hash{1}
		require.NoError(t, stale.Save(n.dir))
		again := n.restart(t, c.L1, n.chain.Chain)
		require.NoError(t, again.follower.Boot(t.Context()))
		require.Zero(t, again.chain.Built())
		last, _ := again.follower.Deriver().Last()
		require.Equal(t, cp.TxHash, last.TxHash)
		require.Equal(t, uint64(2), again.follower.Deriver().Cursor())
	})
	t.Run("malformed checkpoint", func(t *testing.T) {
		require.NoError(t, os.WriteFile(filepath.Join(n.dir, deriver.CheckpointFile), []byte("garbage"), 0o644))
		again := n.restart(t, c.L1, n.chain.Chain)
		require.NoError(t, again.follower.Boot(t.Context()))
		require.Zero(t, again.chain.Built())
		require.Equal(t, uint64(2), again.follower.Deriver().Cursor())
	})
}

// TestReorgDropsResumePoint: an L1 reorg that drops the settlement a
// restart resumed after seeds derivation again, keeping the finalized block.
func TestReorgDropsResumePoint(t *testing.T) {
	c := derivertest.NewComposer(t)
	first := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: transfers(c, 1)})
	l1First := c.Post(derivertest.Posting{Batch: first}).Header.Number
	second := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 2)}})
	c.Post(derivertest.Posting{Batch: second})
	n := newNode(t, c.L1)
	require.NoError(t, n.follower.Boot(t.Context()))
	n.requireBlocks(t, append(first.Blocks, second.Blocks...)...)
	require.NoError(t, n.follower.Handle(t.Context(), l1.Finalized{Head: l1.Header{Number: l1First}}))
	require.Equal(t, uint64(1), n.follower.Status().Finalized)

	again := n.restart(t, c.L1, n.chain.Chain)
	require.NoError(t, again.follower.Boot(t.Context()))
	require.Equal(t, uint64(1), again.follower.Status().Finalized)

	c.ReorgL1(l1First)
	c.Rewind(first.Blocks[0].Header())
	replacement := c.Compose(nil, derivertest.Block{Coinbase: bob, Extra: []byte{}, Txs: [][]byte{c.Transfer(alice, 2)}})
	head := c.Post(derivertest.Posting{Batch: replacement}).Header
	require.NoError(t, again.follower.Handle(t.Context(), l1.Reorg{Ancestor: l1.Header{Number: l1First}}))
	require.NoError(t, again.follower.Handle(t.Context(), l1.NewHead{Head: head}))
	again.requireBlocks(t, append(first.Blocks, replacement.Blocks...)...)
	s := again.follower.Status()
	require.Equal(t, uint64(2), s.Safe)
	require.Equal(t, uint64(1), s.Finalized)
	require.Contains(t, again.logs.String(), `msg="[eez] L1 reorg dropped the resume point, resuming again"`)
	require.Contains(t, again.logs.String(), `msg="[eez] resuming from local settled block"`)
}

// TestOnHeadAfterBoot: the L1 head boot caught up to reaches OnHead once
// derivation has caught up, without waiting for a newer one.
func TestOnHeadAfterBoot(t *testing.T) {
	c := derivertest.NewComposer(t)
	first := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: transfers(c, 1)})
	l1Head := c.Post(derivertest.Posting{Batch: first}).Header

	type seen struct {
		head    l1.Header
		derived bool
		cursor  uint64
	}
	heads := make(chan seen, 1)
	var f *follower.Follower
	cfg := testConfig
	cfg.OnHead = func(h l1.Header, derived bool) {
		select {
		case heads <- seen{head: h, derived: derived, cursor: f.Status().Cursor}:
		default:
		}
	}
	_, chain := derivertest.NewL2(t)
	var err error
	f, err = follower.New(c.L1, chain, derivertest.Config(), cfg, log.New())
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = f.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	select {
	case s := <-heads:
		require.Equal(t, l1Head, s.head)
		require.True(t, s.derived)
		require.Equal(t, uint64(1), s.cursor)
	case <-time.After(10 * time.Second):
		t.Fatal("no L1 head after boot")
	}
}

// TestOnHeadBelowDerivation: a head is not derived while the L1 blocks between
// derivation and it are not.
func TestOnHeadBelowDerivation(t *testing.T) {
	c := derivertest.NewComposer(t)
	type seen struct {
		number  uint64
		derived bool
	}
	var heads []seen
	cfg := testConfig
	cfg.OnHead = func(h l1.Header, derived bool) { heads = append(heads, seen{h.Number, derived}) }
	_, chain := derivertest.NewL2(t)
	f, err := follower.New(c.L1, chain, derivertest.Config(), cfg, log.New())
	require.NoError(t, err)
	require.NoError(t, f.Boot(t.Context()))
	boot, err := c.L1.Head(t.Context())
	require.NoError(t, err)
	head := *boot
	extend := func() {
		next := l1.Header{Number: head.Number + 1, Hash: common.Hash{0xa1, byte(head.Number)}, ParentHash: head.Hash, Time: head.Time + 12}
		require.NoError(t, c.L1.Append(&recording.Block{Header: next}))
		head = next
	}
	extend()
	require.NoError(t, f.Handle(t.Context(), l1.NewHead{Head: head}))
	extend()
	extend()
	require.NoError(t, f.Handle(t.Context(), l1.NewHead{Head: head}))
	extend()
	require.NoError(t, f.Handle(t.Context(), l1.NewHead{Head: head}))
	require.Equal(t, []seen{{boot.Number + 1, true}, {boot.Number + 3, false}, {boot.Number + 4, true}}, heads)
}

// TestWrongL1 refuses an L1 source on another chain.
func TestWrongL1(t *testing.T) {
	other, err := recording.NewMemoryChain(1, &recording.Block{Header: l1.Header{Number: 12, Hash: common.Hash{1}}})
	require.NoError(t, err)
	n := newNode(t, other)
	require.ErrorIs(t, n.follower.Boot(t.Context()), follower.ErrL1ChainID)
}

// downReader fails every read until fails reads have failed, as an L1 node
// that is not up yet.
type downReader struct {
	l1.ChainReader
	mu    sync.Mutex
	fails int
}

func (r *downReader) ChainID(ctx context.Context) (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fails > 0 {
		r.fails--
		return 0, errors.New("connection refused")
	}
	return r.ChainReader.ChainID(ctx)
}

// TestBootRetries: boot outlasts an unreachable L1 unless BootAttempts
// bounds it.
func TestBootRetries(t *testing.T) {
	c := derivertest.NewComposer(t)
	first := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: transfers(c, 1)})
	c.Post(derivertest.Posting{Batch: first})

	n := newNode(t, &downReader{ChainReader: c.L1, fails: testConfig.BootAttempts})
	require.ErrorContains(t, n.follower.Boot(t.Context()), "connection refused")

	_, chain := derivertest.NewL2(t)
	cfg := testConfig
	cfg.Dir, cfg.BootAttempts = t.TempDir(), 0
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	f, err := follower.New(&downReader{ChainReader: c.L1, fails: 10}, chain, derivertest.Config(), cfg, logger)
	require.NoError(t, err)
	require.NoError(t, f.Boot(t.Context()))
	require.Equal(t, uint64(1), f.Status().Cursor)
}

// TestService runs the follower as a node service over a recording of L1,
// and stops it with the node.
func TestService(t *testing.T) {
	c := derivertest.NewComposer(t)
	first := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: transfers(c, 2)})
	c.Post(derivertest.Posting{Batch: first})
	dir := t.TempDir()
	require.NoError(t, recording.Write(dir, c.L1))
	rec, err := recording.Load(dir)
	require.NoError(t, err)

	n := newNode(t, rec)
	halted := make(chan error, 1)
	s := follower.NewService(n.follower, func(err error) { halted <- err })
	require.NoError(t, s.Start())
	n.requireBlocks(t, first.Blocks...)
	require.NoError(t, s.Stop())
	require.NoError(t, s.Err())
	require.Empty(t, halted)

	// A follower that halts reports why.
	c.Post(derivertest.Posting{Batch: tampered(c)})
	require.NoError(t, recording.Write(dir, c.L1))
	rec, err = recording.Load(dir)
	require.NoError(t, err)
	again := n.restart(t, rec, n.chain.Chain)
	s = follower.NewService(again.follower, func(err error) { halted <- err })
	require.NoError(t, s.Start())
	select {
	case err := <-halted:
		require.ErrorIs(t, err, deriver.ErrDiverged)
	case <-time.After(10 * time.Second):
		t.Fatal("follower did not halt")
	}
	require.NoError(t, s.Stop())
	require.ErrorIs(t, s.Err(), deriver.ErrDiverged)
}

// syncBuffer is a log sink the test reads while the follower writes.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestMetricsAndEvents checks the follower's metrics and that its log
// lines carry the reference client's event names.
func TestMetricsAndEvents(t *testing.T) {
	c := derivertest.NewComposer(t)
	first := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: transfers(c, 1)})
	l1First := c.Post(derivertest.Posting{Batch: first}).Header.Number
	second := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 2)}})
	c.Post(derivertest.Posting{Batch: second})

	var out syncBuffer
	logger := log.New()
	logger.SetHandler(log.LvlFilterHandler(log.LvlDebug, log.StreamHandler(&out, log.LogfmtFormat())))
	_, chain := derivertest.NewL2(t)
	cfg := testConfig
	cfg.Dir = t.TempDir()
	cfg.Progress = time.Nanosecond
	f, err := follower.New(c.L1, chain, derivertest.Config(), cfg, logger)
	require.NoError(t, err)
	// Counters are process-wide: other tests move them too.
	counter := func(name string) uint64 { return metrics.GetOrCreateCounter(name).GetValueUint64() }
	derived, reorgs, divergences := counter("eez_l2_blocks_derived_total"), counter("eez_l1_reorgs_total"), counter("eez_divergences_total")
	require.NoError(t, f.Boot(t.Context()))
	require.Equal(t, uint64(2), metrics.GetOrCreateGauge("eez_l2_cursor").GetValueUint64())
	require.Equal(t, l1First+1, metrics.GetOrCreateGauge("eez_l1_scanned").GetValueUint64())
	require.Equal(t, derived+2, counter("eez_l2_blocks_derived_total"))

	require.NoError(t, f.Handle(t.Context(), l1.Reorg{Ancestor: l1.Header{Number: l1First}}))
	require.Equal(t, reorgs+1, counter("eez_l1_reorgs_total"))
	for _, event := range []string{
		"eez.deriver.safe.advanced",
		"eez.l1_watcher.reorg.detected",
		"eez.deriver.l1.reorg.retreated",
	} {
		require.Contains(t, out.String(), "event="+event)
	}
	require.NotContains(t, out.String(), "event=eez.deriver.state.diverged_post")
	require.Regexp(t, `msg="\[eez\] following" l1Scanned=\d+ l1Head=\d+ l1Finalized=\d+ safe=2 finalized=\d+ batches=[1-9]\d* blocks=[1-9]\d*`, out.String())
	require.Regexp(t, `msg="\[eez\] batch derived" event=eez.deriver.batch.derived l1Block=\d+ tx=[0-9a-f]{6}…[0-9a-f]{6} from=1 to=\d+ settled=\d+ resumed=false`, out.String())

	c.Post(derivertest.Posting{Batch: tampered(c)})
	_, done := (&node{follower: f}).run(t)
	select {
	case err := <-done:
		require.ErrorIs(t, err, deriver.ErrDiverged)
	case <-time.After(10 * time.Second):
		t.Fatal("follower did not halt")
	}
	require.Contains(t, out.String(), "event=eez.deriver.state.diverged_post")
	require.Equal(t, divergences+1, counter("eez_divergences_total"))
}
