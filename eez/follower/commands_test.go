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
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/deriver/derivertest"
	"github.com/erigontech/erigon/eez/follower"
	"github.com/erigontech/erigon/eez/protocol/da"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/txnprovider"
)

// once provides its transactions to the first request only.
type once struct {
	mu  sync.Mutex
	txs []types.Transaction
}

func (o *once) ProvideTxns(context.Context, ...txnprovider.ProvideOption) ([]types.Transaction, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	txs := o.txs
	o.txs = nil
	return txs, nil
}

// cancelling ends its caller's context at its first request, while Run
// builds.
type cancelling struct {
	cancel context.CancelFunc
}

func (c cancelling) ProvideTxns(context.Context, ...txnprovider.ProvideOption) ([]types.Transaction, error) {
	c.cancel()
	return nil, nil
}

// provide returns a provider of the transactions encoded, their senders
// recovered as a pool's are.
func provide(t *testing.T, encoded ...[]byte) *once {
	t.Helper()
	txs, err := deriver.DecodeTxs(encoded)
	require.NoError(t, err)
	signer := types.LatestSignerForChainID(derivertest.Config().ChainID)
	for _, tx := range txs {
		sender, err := signer.Sender(tx)
		require.NoError(t, err)
		tx.SetSender(sender)
	}
	return &once{txs: txs}
}

// inputs are the inputs of the block after parent with beneficiary alice.
func inputs(parent *types.Header) deriver.HeaderInputs {
	l2 := derivertest.Config().L2.(*config.L2Config)
	return deriver.DeriveInputs(l2, parent, &da.Span{Beneficiaries: []common.Address{alice}, ExtraData: [][]byte{{}}}, 0)
}

// TestCommands: Run performs the commands of the chain's other writers. A
// produced block survives its settlement, the head moves back no lower than
// safe and only below a canonical block, and a command on a moved head fails
// (T-SEQ-5, head rollback). The status reports the sequencer as the source
// of the heads they set.
func TestCommands(t *testing.T) {
	c := derivertest.NewComposer(t)
	n := newNode(t, c.L1)
	n.run(t)
	ctx := t.Context()
	head := func() *types.Header {
		h, err := n.chain.Head(ctx)
		require.NoError(t, err)
		return h
	}

	tx := c.Transfer(bob, 1)
	genesis := head()
	// The hook runs on the parent, and its function takes the block.
	var hookHead, committed common.Hash
	b1, err := n.follower.Produce(ctx, inputs(genesis), provide(t, tx), func() func(*types.Header) {
		hookHead = head().Hash()
		return func(h *types.Header) { committed = h.Hash() }
	})
	require.NoError(t, err)
	require.Equal(t, genesis.Hash(), hookHead)
	require.Equal(t, b1.Block.Hash(), committed)
	require.Len(t, b1.Block.Transactions(), 1)
	require.Equal(t, alice, b1.Block.Coinbase())
	require.Equal(t, b1.Block.Hash(), head().Hash())
	require.Equal(t, follower.HeadSequencer, n.follower.Status().HeadSource)

	_, err = n.follower.Produce(ctx, inputs(genesis), provide(t), func() func(*types.Header) {
		t.Error("the hook ran on a moved head")
		return nil
	})
	require.ErrorIs(t, err, follower.ErrStaleParent)

	// The settlement of the produced block keeps it.
	settled := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{tx}})
	require.Equal(t, b1.Block.Hash(), settled.Blocks[0].Hash())
	c.Post(derivertest.Posting{Batch: settled})
	require.Eventually(t, func() bool { return n.follower.Status().Safe == 1 }, 10*time.Second, 5*time.Millisecond)
	require.Zero(t, n.chain.Built(), "derivation rebuilt a produced block")
	require.Equal(t, follower.HeadSequencer, n.follower.Status().HeadSource, "the settlement moved no head")

	b2, err := n.follower.Produce(ctx, inputs(b1.Block.Header()), provide(t), nil)
	require.NoError(t, err)
	b3, err := n.follower.Produce(ctx, inputs(b2.Block.Header()), provide(t), nil)
	require.NoError(t, err)

	require.NoError(t, n.follower.HeadTo(ctx, b2.Block.Hash()))
	require.Equal(t, b2.Block.Hash(), head().Hash())
	require.Equal(t, follower.HeadSequencer, n.follower.Status().HeadSource)
	_, ok, err := n.chain.CanonicalHash(ctx, 3)
	require.NoError(t, err)
	require.False(t, ok, "block 3 left the canonical chain")
	require.ErrorIs(t, n.follower.HeadTo(ctx, b3.Block.Hash()), follower.ErrNotCanonical)

	require.ErrorIs(t, n.follower.HeadTo(ctx, genesis.Hash()), follower.ErrBelowSafe)
	require.Equal(t, b2.Block.Hash(), head().Hash())

	require.ErrorIs(t, n.follower.Insert(ctx, []*types.Block{b2.Block}, nil), follower.ErrStaleParent)
	require.NoError(t, n.follower.Insert(ctx, []*types.Block{b3.Block}, nil))
	require.Equal(t, b3.Block.Hash(), head().Hash())
	require.Equal(t, follower.HeadSequencer, n.follower.Status().HeadSource)
	fc, err := n.m.ExecModule.GetForkChoice(ctx)
	require.NoError(t, err)
	require.Equal(t, b1.Block.Hash(), fc.SafeHash)

	parent, err := n.follower.HeadBefore(ctx, b3.Block.Header())
	require.NoError(t, err)
	require.Equal(t, b2.Block.Hash(), parent.Hash())
	require.Equal(t, b2.Block.Hash(), head().Hash())
	// Block 3 replaced at its height is not moved below.
	rival, err := n.follower.Produce(ctx, inputs(b2.Block.Header()), provide(t, c.Transfer(bob, 2)), nil)
	require.NoError(t, err)
	_, err = n.follower.HeadBefore(ctx, b3.Block.Header())
	require.ErrorIs(t, err, follower.ErrNotCanonical)
	_, err = n.follower.HeadBefore(ctx, b1.Block.Header())
	require.ErrorIs(t, err, follower.ErrBelowSafe)
	require.Equal(t, rival.Block.Hash(), head().Hash())
}

// TestProduceOutlivesItsCaller: a caller whose context ends after Run took
// its block gets the block, which is the head; leaving earlier it would miss
// the head move.
func TestProduceOutlivesItsCaller(t *testing.T) {
	c := derivertest.NewComposer(t)
	n := newNode(t, c.L1)
	n.run(t)
	genesis, err := n.chain.Head(t.Context())
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	built, err := n.follower.Produce(ctx, inputs(genesis), cancelling{cancel}, nil)
	require.NoError(t, err)
	head, err := n.chain.Head(t.Context())
	require.NoError(t, err)
	require.Equal(t, head.Hash(), built.Block.Hash())
	require.Equal(t, uint64(1), head.Number.Uint64())
}

var errReported = errors.New("fork choice reported failed")

// misreporting reports fork choices failed: while armed after applying them,
// while refusing without.
type misreporting struct {
	deriver.Chain
	armed, refusing atomic.Bool
}

func (c *misreporting) ForkChoice(ctx context.Context, head, safe, finalized common.Hash) error {
	if c.refusing.Load() {
		return errReported
	}
	if err := c.Chain.ForkChoice(ctx, head, safe, finalized); err != nil || !c.armed.Load() {
		return err
	}
	return errReported
}

// TestOnL2Head: once boot has ended, Run hands OnL2Head the head boot ended
// at, then each head a writer moves to, once: the commands', and the one a
// failed write leaves. Heads boot moves through, fork choices that move only
// safe and a refused fork choice's target are not handed. The status reports
// the source of each head handed.
func TestOnL2Head(t *testing.T) {
	c := derivertest.NewComposer(t)
	settled := c.Compose(nil,
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{}},
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{}},
	)
	c.Post(derivertest.Posting{Batch: settled})
	var mu sync.Mutex
	var handed []common.Hash
	_, exec := derivertest.NewL2(t)
	chain := &misreporting{Chain: exec}
	n := (&node{dir: t.TempDir()}).restart(t, c.L1, chain, func(cfg *follower.Config) {
		cfg.OnL2Head = func(h common.Hash) {
			mu.Lock()
			handed = append(handed, h)
			mu.Unlock()
		}
	})
	var want []common.Hash
	requireHanded := func(heads ...common.Hash) {
		t.Helper()
		want = append(want, heads...)
		require.Eventually(t, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return slices.Equal(want, handed)
		}, 10*time.Second, 5*time.Millisecond, "want %x", want)
	}
	n.run(t)
	ctx := t.Context()
	requireHanded(settled.Blocks[1].Hash())
	require.Equal(t, follower.HeadDerivation, n.follower.Status().HeadSource)

	b3, err := n.follower.Produce(ctx, inputs(settled.Blocks[1].Header()), provide(t), nil)
	require.NoError(t, err)
	requireHanded(b3.Block.Hash())
	require.Equal(t, follower.HeadSequencer, n.follower.Status().HeadSource)
	third := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{}})
	require.Equal(t, b3.Block.Hash(), third.Blocks[0].Hash())
	c.Post(derivertest.Posting{Batch: third})
	require.Eventually(t, func() bool { return n.follower.Status().Safe == 3 }, 10*time.Second, 5*time.Millisecond)

	b4, err := n.follower.Produce(ctx, inputs(b3.Block.Header()), provide(t), nil)
	require.NoError(t, err)
	requireHanded(b4.Block.Hash())
	chain.armed.Store(true)
	require.ErrorIs(t, n.follower.HeadTo(ctx, b3.Block.Hash()), errReported)
	chain.armed.Store(false)
	requireHanded(b3.Block.Hash())
	require.NoError(t, n.follower.Insert(ctx, []*types.Block{b4.Block}, nil))
	requireHanded(b4.Block.Hash())
	chain.refusing.Store(true)
	require.ErrorIs(t, n.follower.HeadTo(ctx, b3.Block.Hash()), errReported)
	chain.refusing.Store(false)
	b5, err := n.follower.Produce(ctx, inputs(b4.Block.Header()), provide(t), nil)
	require.NoError(t, err)
	requireHanded(b5.Block.Hash())
	_, err = n.follower.HeadBefore(ctx, b5.Block.Header())
	require.NoError(t, err)
	requireHanded(b4.Block.Hash())
}

// TestImport: Import executes a block on the head without making it the
// head, its view reading the executed block; Insert then makes it the head.
// A block execution refuses, or one off the head, fails.
func TestImport(t *testing.T) {
	c := derivertest.NewComposer(t)
	n := newNode(t, c.L1)
	n.run(t)
	ctx := t.Context()
	genesis, err := n.chain.Head(ctx)
	require.NoError(t, err)
	txs := provide(t, c.Transfer(bob, 1)).txs
	built, err := n.follower.Assemble(ctx, inputs(genesis), txs)
	require.NoError(t, err)
	b1 := built.Block

	bad := types.CopyHeader(b1.Header())
	bad.Root = common.Hash{0xba, 0xd}
	err = n.follower.Import(ctx, b1.WithSeal(bad), func(kv.TemporalTx, kv.TemporalGetter) error { return nil })
	require.ErrorIs(t, err, deriver.ErrRejected)

	var viewed bool
	require.NoError(t, n.follower.Import(ctx, b1, func(blockTx kv.TemporalTx, _ kv.TemporalGetter) error {
		h, err := rawdb.ReadHeaderByHash(blockTx, b1.Hash())
		viewed = err == nil && h != nil
		return err
	}))
	require.True(t, viewed, "the view reads the executed block")
	head, err := n.chain.Head(ctx)
	require.NoError(t, err)
	require.Equal(t, genesis.Hash(), head.Hash(), "not the head")

	require.NoError(t, n.follower.Insert(ctx, []*types.Block{b1}, nil))
	head, err = n.chain.Head(ctx)
	require.NoError(t, err)
	require.Equal(t, b1.Hash(), head.Hash())
	err = n.follower.Import(ctx, b1, func(kv.TemporalTx, kv.TemporalGetter) error { return nil })
	require.ErrorIs(t, err, follower.ErrStaleParent)
}

// stuckAssembly assembles nothing until its context ends.
type stuckAssembly struct{ deriver.Chain }

func (stuckAssembly) Assemble(ctx context.Context, _ deriver.HeaderInputs, _ []types.Transaction) (*types.BlockWithReceipts, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestAssembleEndsAtItsCallersDeadline: an assembly ends at its caller's
// deadline, though the follower runs it.
func TestAssembleEndsAtItsCallersDeadline(t *testing.T) {
	c := derivertest.NewComposer(t)
	_, exec := derivertest.NewL2(t)
	n := (&node{dir: t.TempDir()}).restart(t, c.L1, stuckAssembly{exec})
	n.run(t)
	genesis, err := exec.Head(t.Context())
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := n.follower.Assemble(ctx, inputs(genesis), nil)
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(3 * time.Second):
		t.Fatal("the assembly outlived its caller's deadline")
	}
}

// stuckImport imports nothing until its context ends.
type stuckImport struct{ deriver.Chain }

func (stuckImport) Import(ctx context.Context, _ *types.Block, _ execmodule.BlockStateView) error {
	<-ctx.Done()
	return ctx.Err()
}

// TestImportEndsAtItsCallersDeadline: an import ends at its caller's
// deadline, though the follower runs it.
func TestImportEndsAtItsCallersDeadline(t *testing.T) {
	c := derivertest.NewComposer(t)
	_, exec := derivertest.NewL2(t)
	n := (&node{dir: t.TempDir()}).restart(t, c.L1, stuckImport{exec})
	n.run(t)
	genesis, err := exec.Head(t.Context())
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- n.follower.Import(ctx, types.NewBlockWithHeader(&types.Header{ParentHash: genesis.Hash()}, nil), nil)
	}()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(3 * time.Second):
		t.Fatal("the import outlived its caller's deadline")
	}
}

// TestAssemble: Assemble builds on the head a block of exactly the
// transactions it is given, in order, without committing it; Insert
// commits it.
func TestAssemble(t *testing.T) {
	c := derivertest.NewComposer(t)
	n := newNode(t, c.L1)
	n.run(t)
	ctx := t.Context()
	genesis, err := n.chain.Head(ctx)
	require.NoError(t, err)
	txs := provide(t, c.Transfer(bob, 1), c.Transfer(bob, 2)).txs
	built, err := n.follower.Assemble(ctx, inputs(genesis), txs)
	require.NoError(t, err)
	b1 := built.Block
	require.Len(t, built.Receipts, 2)
	got := b1.Transactions()
	require.Len(t, got, 2)
	require.Equal(t, txs[0].Hash(), got[0].Hash())
	require.Equal(t, txs[1].Hash(), got[1].Hash())
	head, err := n.chain.Head(ctx)
	require.NoError(t, err)
	require.Equal(t, genesis.Hash(), head.Hash(), "not committed")

	require.NoError(t, n.follower.Insert(ctx, []*types.Block{b1}, nil))
	head, err = n.chain.Head(ctx)
	require.NoError(t, err)
	require.Equal(t, b1.Hash(), head.Hash())
	_, err = n.follower.Assemble(ctx, inputs(genesis), nil)
	require.ErrorIs(t, err, follower.ErrStaleParent)
	// A transaction the block cannot take fails the block.
	_, err = n.follower.Assemble(ctx, inputs(b1.Header()), txs[:1])
	require.Error(t, err)
}

// TestPropose: Propose builds on the head a block of the transactions that
// fit, without committing it, and refuses a parent that is not the head.
func TestPropose(t *testing.T) {
	c := derivertest.NewComposer(t)
	n := newNode(t, c.L1)
	n.run(t)
	ctx := t.Context()
	genesis, err := n.chain.Head(ctx)
	require.NoError(t, err)
	txs := provide(t, c.Transfer(bob, 1), c.Transfer(bob, 2))
	want := []common.Hash{txs.txs[0].Hash(), txs.txs[1].Hash()}
	in := inputs(genesis)
	built, err := n.follower.Propose(ctx, in, txs)
	require.NoError(t, err)
	var got []common.Hash
	for _, tx := range built.Block.Transactions() {
		got = append(got, tx.Hash())
	}
	require.Equal(t, want, got)
	require.True(t, in.Matches(built.Block.Header()))
	head, err := n.chain.Head(ctx)
	require.NoError(t, err)
	require.Equal(t, genesis.Hash(), head.Hash(), "not committed")

	require.NoError(t, n.follower.Insert(ctx, []*types.Block{built.Block}, nil))
	_, err = n.follower.Propose(ctx, inputs(genesis), provide(t))
	require.ErrorIs(t, err, follower.ErrStaleParent)
}
