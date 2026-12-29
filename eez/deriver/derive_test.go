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

package deriver_test

import (
	"context"
	"math/big"
	"slices"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez/deriver"
	"github.com/erigontech/erigon/eez/deriver/derivertest"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/eez/networks"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/eez/protocol/da"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

var (
	alice = common.HexToAddress("0xa11ce")
	bob   = common.HexToAddress("0xb0b")
)

// countingChain counts the blocks derivation builds.
type countingChain struct {
	deriver.Chain
	built int
}

func (c *countingChain) Extend(ctx context.Context, parent *types.Header, in deriver.HeaderInputs, txs []types.Transaction, safe, finalized common.Hash) (*types.BlockWithReceipts, error) {
	c.built++
	return c.Chain.Extend(ctx, parent, in, txs, safe, finalized)
}

type follower struct {
	m       *execmoduletester.ExecModuleTester
	chain   *countingChain
	deriver *deriver.Deriver
	dir     string
}

func newFollower(t *testing.T) *follower {
	t.Helper()
	m, chain := derivertest.NewL2(t)
	f := followerOn(t, chain)
	f.m = m
	return f
}

// requireForkChoice checks the follower's head, safe and finalized blocks.
func (f *follower) requireForkChoice(t *testing.T, head, safe, finalized common.Hash) {
	t.Helper()
	fc, err := f.m.ExecModule.GetForkChoice(t.Context())
	require.NoError(t, err)
	require.Equal(t, execmodule.ForkChoiceState{HeadHash: head, SafeHash: safe, FinalizedHash: finalized}, fc)
}

// followerOf returns a follower deriving onto the chain c built.
func followerOf(t *testing.T, c *derivertest.Composer) *follower {
	t.Helper()
	f := followerOn(t, c.Chain)
	f.m = c.L2
	return f
}

// followerOn returns a follower deriving onto chain, an L2 at any height.
func followerOn(t *testing.T, chain deriver.Chain) *follower {
	t.Helper()
	counting := &countingChain{Chain: chain}
	dir := t.TempDir()
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	d, err := deriver.New(counting, derivertest.Config(), dir, nil, nil, logger)
	require.NoError(t, err)
	return &follower{chain: counting, deriver: d, dir: dir}
}

// TestDeriveAnchorBatches is T-DRV-1 end to end: batches of user
// transactions derive to the composer's blocks, in fresh execution.
func TestDeriveAnchorBatches(t *testing.T) {
	c := derivertest.NewComposer(t)
	first := c.Compose(nil,
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 1), c.Transfer(bob, 2)}},
		derivertest.Block{Coinbase: alice, Extra: []byte("eez"), Txs: [][]byte{}},
		derivertest.Block{Coinbase: bob, Extra: []byte("eez"), Txs: [][]byte{c.Transfer(alice, 3)}},
	)
	c.Post(derivertest.Posting{Batch: first})
	second := c.Compose(nil,
		derivertest.Block{Coinbase: bob, Extra: []byte{}, Txs: [][]byte{c.Transfer(alice, 4)}},
		derivertest.Block{Coinbase: bob, Extra: []byte{}, Txs: [][]byte{}},
	)
	c.Post(derivertest.Posting{Batch: second})

	f := newFollower(t)
	batches := c.Scan()
	require.Len(t, batches, 2)
	require.NoError(t, f.deriver.Reconcile(t.Context(), batches))
	derivertest.RequireChain(t, f.chain, append(first.Blocks, second.Blocks...)...)
	require.Equal(t, uint64(5), f.deriver.Cursor())

	cp, err := deriver.LoadCheckpoint(f.dir)
	require.NoError(t, err)
	require.Equal(t, deriver.Checkpoint{L1Block: batches[1].L1Block, L1BlockHash: batches[1].L1BlockHash, TxHash: batches[1].TxHash, L2Cursor: 5, L2BlockHash: second.Blocks[1].Hash()}, *cp)

	// A batch derived already is not derived again.
	require.NoError(t, f.deriver.Reconcile(t.Context(), batches))
	require.Equal(t, uint64(5), f.deriver.Cursor())
}

// inbound delivers value wei from an L1 account to to.
func inbound(to common.Address, value uint64) da.Action {
	return da.Action{
		SourceRollupID: protocol.MainnetRollupID,
		TargetRollupID: 1,
		SourceAddress:  common.HexToAddress("0x11"),
		TargetAddress:  to,
		Value:          *uint256.NewInt(value),
		Data:           []byte{},
		Success:        true,
		ReturnData:     []byte{},
	}
}

// outbound calls to on L1 from from.
func outbound(from, to common.Address) da.Action {
	return da.Action{
		SourceRollupID: 1,
		TargetRollupID: protocol.MainnetRollupID,
		SourceAddress:  from,
		TargetAddress:  to,
		Data:           []byte{},
		Success:        true,
		ReturnData:     []byte{},
	}
}

// TestDeriveSyncBlock derives a Sync block with system transactions, in
// full and settled in part.
func TestDeriveSyncBlock(t *testing.T) {
	c := derivertest.NewComposer(t)
	b := c.Compose([]da.Action{inbound(alice, 7), inbound(bob, 8)},
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 1)}},
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 2)}},
	)
	sync := b.Blocks[1]
	require.Equal(t, protocol.NativeTxType, sync.Transactions()[0].Type())
	require.Len(t, sync.Transactions(), 3)

	t.Run("full", func(t *testing.T) {
		c.Post(derivertest.Posting{Batch: b})
		f := newFollower(t)
		require.NoError(t, f.deriver.Reconcile(t.Context(), c.Scan()))
		derivertest.RequireChain(t, f.chain, b.Blocks...)
		require.Equal(t, uint64(2), f.deriver.Cursor())
		receipts, err := f.chain.Receipts(t.Context(), sync)
		require.NoError(t, err)
		for i, r := range receipts {
			require.Equal(t, types.ReceiptStatusSuccessful, r.Status, "transaction %d", i)
		}
		nonce, err := f.chain.Nonce(t.Context(), 2, protocol.NativeSystemAddress)
		require.NoError(t, err)
		require.Zero(t, nonce, "native transactions leave the system address's nonce")
	})
	t.Run("partial", func(t *testing.T) {
		c := derivertest.NewComposer(t)
		b := c.Compose([]da.Action{inbound(alice, 7), inbound(bob, 8)},
			derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 1)}},
			derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 2)}},
		)
		c.Post(derivertest.Posting{Batch: b, Applied: []int{0, 1}})
		f := newFollower(t)
		require.NoError(t, f.deriver.Reconcile(t.Context(), c.Scan()))
		derivertest.RequireChain(t, f.chain, b.Blocks[0], b.Syncs[1])
		require.Len(t, b.Syncs[1].Transactions(), 2, "the second delivery did not run")
	})
}

// TestDeriveOutboundGate refuses an outbound entry no L2 call made, alone or
// with a sibling call in its bracket.
func TestDeriveOutboundGate(t *testing.T) {
	for name, bracket := range map[string][]da.Action{
		"one call":      {outbound(derivertest.UserAddress(), bob)},
		"sibling calls": {outbound(derivertest.UserAddress(), bob), outbound(derivertest.UserAddress(), alice)},
	} {
		t.Run(name, func(t *testing.T) {
			c := derivertest.NewComposer(t)
			b := c.ComposeBrackets([][]da.Action{bracket},
				derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 1)}},
			)
			c.Post(derivertest.Posting{Batch: b})
			f := newFollower(t)
			err := f.deriver.Reconcile(t.Context(), c.Scan())
			require.ErrorIs(t, err, deriver.ErrDiverged)
			require.ErrorContains(t, err, deriver.ErrOutboundUnauthorized.Error())
			var div *deriver.DivergenceError
			require.ErrorAs(t, err, &div)
			require.Equal(t, uint64(1), div.L2Block)
			require.Zero(t, f.deriver.Cursor())
		})
	}
}

// TestDeriveDivergence halts on a settled block the payload does not
// reproduce.
func TestDeriveDivergence(t *testing.T) {
	c := derivertest.NewComposer(t)
	b := c.Compose(nil,
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 1)}},
	)
	// The DA payload names another beneficiary than the settled block has.
	b.Payload.Span.Beneficiaries[0] = bob
	b.Batch.CallData = da.Encode((&da.Payload{RollupID: 1, Operations: b.Payload.Span.Encode()}).Messages()...)
	c.Post(derivertest.Posting{Batch: b})

	f := newFollower(t)
	err := f.deriver.Reconcile(context.Background(), c.Scan())
	var div *deriver.DivergenceError
	require.ErrorAs(t, err, &div)
	require.Equal(t, uint64(1), div.L2Block)
	require.Zero(t, f.deriver.Cursor())
}

// TestRederive is a no-op on a chain that holds the settled blocks.
func TestRederive(t *testing.T) {
	c := derivertest.NewComposer(t)
	first := c.Compose(nil,
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 1)}},
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{}},
	)
	c.Post(derivertest.Posting{Batch: first})
	second := c.Compose([]da.Action{inbound(alice, 7)},
		derivertest.Block{Coinbase: bob, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 2)}},
	)
	c.Post(derivertest.Posting{Batch: second})
	batches := c.Scan()

	f := newFollower(t)
	require.NoError(t, f.deriver.Reconcile(t.Context(), batches))
	require.Equal(t, 3, f.chain.built)

	again := followerOn(t, f.chain.Chain)
	require.NoError(t, again.deriver.Reconcile(t.Context(), batches))
	require.Zero(t, again.chain.built)
	require.Equal(t, uint64(3), again.deriver.Cursor())

	composer := followerOn(t, c.Chain)
	require.NoError(t, composer.deriver.Reconcile(t.Context(), batches))
	require.Zero(t, composer.chain.built)
	derivertest.RequireChain(t, composer.chain, append(first.Blocks, second.Blocks...)...)
}

// TestSuffixReplay rebuilds a range from its first differing block on.
func TestSuffixReplay(t *testing.T) {
	compose := func(c *derivertest.Composer, second common.Address) *derivertest.Batch {
		return c.Compose(nil,
			derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 1)}},
			derivertest.Block{Coinbase: second, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 2)}},
			derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 3)}},
		)
	}
	settled := derivertest.NewComposer(t)
	b := compose(settled, alice)
	settled.Post(derivertest.Posting{Batch: b})

	// The local chain has the settled blocks' transactions, but its second
	// block another beneficiary.
	local := derivertest.NewComposer(t)
	stale := compose(local, bob)
	require.Equal(t, b.Blocks[0].Hash(), stale.Blocks[0].Hash())

	f := followerOn(t, local.Chain)
	require.NoError(t, f.deriver.Reconcile(t.Context(), settled.Scan()))
	require.Equal(t, 2, f.chain.built, "the block that matches is kept, the ones from the differing block on are rebuilt")
	derivertest.RequireChain(t, f.chain, b.Blocks...)
	require.Equal(t, uint64(3), f.deriver.Cursor())
}

// TestRivalReplacesTheLocalTail: a settlement posted by another composer,
// differing from the local chain inside its range, moves the head to its
// terminal; the local blocks above it leave the canonical chain.
func TestRivalReplacesTheLocalTail(t *testing.T) {
	compose := func(c *derivertest.Composer, second common.Address, n int) *derivertest.Batch {
		blocks := make([]derivertest.Block, n)
		for i := range blocks {
			blocks[i] = derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, uint64(i+1))}}
		}
		blocks[1].Coinbase = second
		return c.Compose(nil, blocks...)
	}
	rival := derivertest.NewComposer(t)
	settled := compose(rival, alice, 3)
	rival.Post(derivertest.Posting{Batch: settled})

	local := derivertest.NewComposer(t)
	tail := compose(local, bob, 5)
	f := followerOf(t, local)
	fc, err := f.m.ExecModule.GetForkChoice(t.Context())
	require.NoError(t, err)
	require.Equal(t, tail.Blocks[4].Hash(), fc.HeadHash)
	require.NoError(t, f.deriver.Reconcile(t.Context(), rival.Scan()))
	derivertest.RequireChain(t, f.chain, settled.Blocks...)
	fc, err = f.m.ExecModule.GetForkChoice(t.Context())
	require.NoError(t, err)
	require.Equal(t, settled.Blocks[2].Hash(), fc.HeadHash)
	for _, b := range tail.Blocks[3:] {
		got, err := f.chain.BlockByNumber(t.Context(), b.NumberU64())
		require.NoError(t, err)
		require.False(t, got != nil && got.Hash() == b.Hash(), "block %d still canonical", b.NumberU64())
	}
}

// TestDroppedSyncBlockRefusesItsCrossChainTxs: a local Sync block a rival
// settlement drops leaves its cross-chain user transaction refused for
// deriver.RefusedBlocks blocks above the highest height dropped.
func TestDroppedSyncBlockRefusesItsCrossChainTxs(t *testing.T) {
	rival := derivertest.NewComposer(t)
	settled := rival.Compose(nil,
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{rival.Transfer(bob, 1)}},
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{rival.Transfer(bob, 2)}},
	)
	rival.Post(derivertest.Posting{Batch: settled})
	local := derivertest.NewComposer(t)
	tail := local.Compose([]da.Action{outbound(derivertest.UserAddress(), bob)},
		derivertest.Block{Coinbase: bob, Extra: []byte{}, Txs: [][]byte{local.Transfer(bob, 1)}},
		derivertest.Block{Coinbase: bob, Extra: []byte{}, Txs: [][]byte{local.Transfer(bob, 2)}},
	)
	sync := tail.Blocks[len(tail.Blocks)-1]
	cross := deriver.CrossChainUserTxs(sync.Transactions())
	require.Len(t, cross, 1)
	f := followerOn(t, local.Chain)
	f.m = local.L2
	require.NoError(t, f.deriver.Reconcile(t.Context(), rival.Scan()))
	derivertest.RequireChain(t, f.chain, settled.Blocks...)
	refused := local.Chain.Refusals()
	last := sync.NumberU64()
	require.True(t, refused.Refuses(cross[0], last+deriver.RefusedBlocks-1))
	require.False(t, refused.Refuses(cross[0], last+deriver.RefusedBlocks))
}

// TestDroppedCrossChainTxStaysOutOfThePool: the pool, told of an unwind
// before the fork choice returns, takes back the plain transactions of the
// blocks dropped and not the cross-chain ones.
func TestDroppedCrossChainTxStaysOutOfThePool(t *testing.T) {
	c := derivertest.NewComposer(t)
	transfer := c.Transfer(bob, 1)
	tail := c.Compose([]da.Action{outbound(derivertest.UserAddress(), bob)},
		derivertest.Block{Coinbase: bob, Extra: []byte{}, Txs: [][]byte{transfer}},
		derivertest.Block{Coinbase: bob, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 2)}},
	)
	cross := deriver.CrossChainUserTxs(tail.Blocks[1].Transactions())
	require.Len(t, cross, 1)
	plain, err := types.DecodeTransaction(transfer)
	require.NoError(t, err)

	m, chain := derivertest.NewL2Of(t, networks.Devnet, execmoduletester.WithTxPool())
	m.TxPool.SetRefuses(chain.Refusals().Refused)
	require.Eventually(t, m.TxPool.Started, 10*time.Second, time.Millisecond)
	ctx := t.Context()
	require.NoError(t, chain.Insert(ctx, tail.Blocks))
	require.NoError(t, chain.ForkChoice(ctx, tail.Blocks[1].Hash(), common.Hash{}, common.Hash{}))
	require.NoError(t, chain.ForkChoice(ctx, m.Genesis.Hash(), common.Hash{}, common.Hash{}))
	known := func(hash common.Hash) bool { return m.TxPool.KnownTxnReason(hash[:]) == txpoolcfg.AlreadyKnown }
	require.Eventually(t, func() bool { return known(plain.Hash()) }, 10*time.Second, time.Millisecond)
	require.False(t, known(cross[0]))
}

// TestHigherBranchDropsCrossChainTxs: a fork choice of a block above the
// head, on another branch, refuses the cross-chain transactions it drops, one
// block at a time or at once.
func TestHigherBranchDropsCrossChainTxs(t *testing.T) {
	empty := derivertest.Block{Coinbase: bob, Extra: []byte{}, Txs: [][]byte{}}
	for name, first := range map[string]int{"one block at a time": 1, "at once": 3} {
		t.Run(name, func(t *testing.T) {
			local, rival := derivertest.NewComposer(t), derivertest.NewComposer(t)
			tail := local.Compose([]da.Action{outbound(derivertest.UserAddress(), bob)},
				derivertest.Block{Coinbase: bob, Extra: []byte{}, Txs: [][]byte{local.Transfer(bob, 1)}},
				derivertest.Block{Coinbase: bob, Extra: []byte{}, Txs: [][]byte{local.Transfer(bob, 2)}},
			)
			cross := deriver.CrossChainUserTxs(tail.Blocks[1].Transactions())
			require.Len(t, cross, 1)
			branch := rival.Compose(nil, derivertest.Block{Coinbase: bob, Extra: []byte{}, Txs: [][]byte{rival.Transfer(bob, 1)}}, empty, empty, empty).Blocks
			require.Equal(t, tail.Blocks[0].Hash(), branch[0].Hash())

			ctx := t.Context()
			require.NoError(t, local.Chain.Insert(ctx, branch[1:]))
			for _, b := range branch[first:] {
				require.NoError(t, local.Chain.ForkChoice(ctx, b.Hash(), common.Hash{}, common.Hash{}))
			}
			require.True(t, local.Chain.Refusals().Refused(cross[0]))
		})
	}
}

// TestRefusalWindowClosesWithTheHead: the fork choices that move the head
// past a dropped cross-chain transaction's window end its refusal, though no
// block was built to ask.
func TestRefusalWindowClosesWithTheHead(t *testing.T) {
	transfers := func(c *derivertest.Composer, coinbase common.Address, from, n int) []derivertest.Block {
		blocks := make([]derivertest.Block, n)
		for i := range blocks {
			blocks[i] = derivertest.Block{Coinbase: coinbase, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, uint64(from+i))}}
		}
		return blocks
	}
	rival := derivertest.NewComposer(t)
	settled := rival.Compose(nil, transfers(rival, alice, 1, 2)...)
	rival.Post(derivertest.Posting{Batch: settled})
	local := derivertest.NewComposer(t)
	tail := local.Compose([]da.Action{outbound(derivertest.UserAddress(), bob)}, transfers(local, bob, 1, 2)...)
	sync := tail.Blocks[len(tail.Blocks)-1]
	cross := deriver.CrossChainUserTxs(sync.Transactions())
	require.Len(t, cross, 1)
	f := followerOn(t, local.Chain)
	f.m = local.L2
	require.NoError(t, f.deriver.Reconcile(t.Context(), rival.Scan()))
	refused := local.Chain.Refusals()
	require.True(t, refused.Refused(cross[0]))

	end := sync.NumberU64() + deriver.RefusedBlocks
	rest := rival.Compose(nil, transfers(rival, alice, 3, int(end)-len(settled.Blocks))...)
	rival.Post(derivertest.Posting{Batch: rest})
	require.NoError(t, f.deriver.Reconcile(t.Context(), rival.Scan()))
	head, err := local.Chain.Head(t.Context())
	require.NoError(t, err)
	require.Equal(t, end, head.Number.Uint64())
	require.False(t, refused.Refused(cross[0]), "the head closed the window")
}

// TestShorterWindowLandsFirst: a follower holding a longer window's blocks
// settles a shorter window from the same block, which L1 applied first and
// so reverted the longer one, then follows the next settlement off the
// block left unsettled.
func TestShorterWindowLandsFirst(t *testing.T) {
	block := func(c *derivertest.Composer, value uint64) derivertest.Block {
		return derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, value)}}
	}
	rival, local := derivertest.NewComposer(t), derivertest.NewComposer(t)
	short := rival.Compose(nil, block(rival, 1), block(rival, 2))
	rival.Post(derivertest.Posting{Batch: short})
	long := local.Compose([]da.Action{inbound(alice, 7)}, block(local, 1), block(local, 2), block(local, 3))
	require.Equal(t, short.Blocks[1].Hash(), long.Blocks[1].Hash())

	f := followerOf(t, local)
	require.NoError(t, f.deriver.Reconcile(t.Context(), rival.Scan()))
	require.Zero(t, f.chain.built, "the shorter window's blocks are local")
	require.Equal(t, uint64(2), f.deriver.Safe())

	// Block 3 again, without the delivery.
	next := rival.Compose(nil, block(rival, 3))
	rival.Post(derivertest.Posting{Batch: next})
	require.NoError(t, f.deriver.Reconcile(t.Context(), rival.Scan()))
	derivertest.RequireChain(t, f.chain, slices.Concat(short.Blocks, next.Blocks)...)
	require.Equal(t, 1, f.chain.built)
	f.requireForkChoice(t, next.Blocks[0].Hash(), next.Blocks[0].Hash(), f.m.Genesis.Hash())
}

// TestOutboundGateOnLocalBlocks checks the outbound gate on a Sync block
// the local chain already holds.
func TestOutboundGateOnLocalBlocks(t *testing.T) {
	c := derivertest.NewComposer(t)
	b := c.Compose([]da.Action{outbound(derivertest.UserAddress(), bob)},
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 1)}},
	)
	c.Post(derivertest.Posting{Batch: b})
	f := followerOn(t, c.Chain)
	err := f.deriver.Reconcile(t.Context(), c.Scan())
	require.ErrorIs(t, err, deriver.ErrDiverged)
	require.ErrorContains(t, err, deriver.ErrOutboundUnauthorized.Error())
	require.Zero(t, f.chain.built)
}

// TestResumedBatch is T-DRV-2 for a batch resumed mid-chain: its effects
// are appended to the Sync block of the rival batch L1 applied first in the
// same L1 block.
func TestResumedBatch(t *testing.T) {
	c := derivertest.NewComposer(t)
	rival := c.Compose([]da.Action{inbound(alice, 7), inbound(bob, 8)},
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 1)}},
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 2)}},
	)
	resumed := c.Resume(rival, 2, derivertest.Block{Coinbase: bob, Extra: []byte("resumed"), Txs: [][]byte{c.Transfer(alice, 9)}})
	c.Post(derivertest.Posting{Batch: rival, Applied: []int{0, 1}}, derivertest.Posting{Batch: resumed, Applied: []int{2}})
	batches := c.Scan()
	require.Len(t, batches, 2)
	require.True(t, batches[1].Settlement.Resumed())

	sync := resumed.Syncs[2].Transactions()
	require.Len(t, sync, 4)
	for i, tx := range rival.Syncs[1].Transactions() {
		require.Equal(t, tx.Hash(), sync[i].Hash(), "the rival's block content stays in place")
	}
	require.Equal(t, protocol.NativeTxType, sync[2].Type())

	perBatch := newFollower(t)
	require.NoError(t, perBatch.deriver.Reconcile(t.Context(), batches[:1]))
	perBatch.requireForkChoice(t, rival.Syncs[1].Hash(), rival.Syncs[1].Hash(), perBatch.m.Genesis.Hash())
	// The rewrite moves safe off the block it replaces, then onto the new one.
	require.NoError(t, perBatch.deriver.Reconcile(t.Context(), batches[1:]))
	// Both posts are in one L1 block, which a follower reads in one call.
	perL1Block := newFollower(t)
	require.NoError(t, perL1Block.deriver.Reconcile(t.Context(), batches))
	for name, f := range map[string]*follower{"per batch": perBatch, "per L1 block": perL1Block} {
		t.Run(name, func(t *testing.T) {
			derivertest.RequireChain(t, f.chain, rival.Blocks[0], resumed.Syncs[2])
			require.Equal(t, uint64(2), f.deriver.Cursor())
			require.Equal(t, 3, f.chain.built, "two blocks for the rival, one rewrite")
			f.requireForkChoice(t, resumed.Syncs[2].Hash(), resumed.Syncs[2].Hash(), f.m.Genesis.Hash())
		})
	}

	// Re-deriving from scratch rewrites the Sync block again, to the same
	// end.
	again := followerOn(t, perBatch.chain.Chain)
	require.NoError(t, again.deriver.Reconcile(t.Context(), batches))
	derivertest.RequireChain(t, again.chain, rival.Blocks[0], resumed.Syncs[2])
	require.Equal(t, 2, again.chain.built)
}

// TestResumedRoundTrip: a batch posted again with two entries appended that
// move the root away and back has its stale entries skipped and settles the
// appended ones alone, resumed at the Sync block it leaves as it is, whether
// that block carries a transaction or none. Derived one L1 block at a time,
// whether or not L1 finalized the first post before the second is read, it
// rebuilds nothing, and the next batch follows it.
func TestResumedRoundTrip(t *testing.T) {
	t.Run("sync block with a transaction", func(t *testing.T) { testResumedRoundTrip(t, true) })
	t.Run("empty sync block", func(t *testing.T) { testResumedRoundTrip(t, false) })
}

func testResumedRoundTrip(t *testing.T, syncTx bool) {
	c := derivertest.NewComposer(t)
	first := derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 1)}}
	syncBlock := derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{}}
	if syncTx {
		syncBlock.Txs = [][]byte{c.Transfer(bob, 2)}
	}
	b := c.Compose(nil, first, syncBlock)
	c.Post(derivertest.Posting{Batch: b})
	hop := func(from, to common.Hash) protocol.ExecutionEntry {
		return protocol.ExecutionEntry{RollupUpdates: []protocol.RollupUpdate{{RollupID: 1, EtherDelta: new(big.Int), CurrentRoot: from, NewRoot: to}}}
	}
	sync, away := b.Syncs[0].Hash(), common.Hash{0xa7}
	reposted := *b.Batch
	reposted.Entries = append(slices.Clone(b.Batch.Entries), hop(sync, away), hop(away, sync))
	reposted.ImmediateEntryCount = big.NewInt(int64(len(reposted.Entries)))
	c.Post(derivertest.Posting{Batch: &derivertest.Batch{Batch: &reposted, Syncs: []*types.Block{b.Syncs[0], nil, b.Syncs[0]}}, Applied: []int{1, 2}})
	batches := c.Scan()
	require.Len(t, batches, 2)
	require.True(t, batches[1].Settlement.Resumed())

	live := newFollower(t)
	for i := range batches {
		require.NoError(t, live.deriver.Reconcile(t.Context(), batches[i:i+1]))
	}
	finalized := newFollower(t)
	require.NoError(t, finalized.deriver.Reconcile(t.Context(), batches[:1]))
	require.NoError(t, finalized.deriver.OnFinalized(t.Context(), batches[0].L1Block))
	require.NoError(t, finalized.deriver.Reconcile(t.Context(), batches[1:]))

	next := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 3)}})
	c.Post(derivertest.Posting{Batch: next})
	all := c.Scan()
	for _, run := range []struct {
		name      string
		f         *follower
		finalized common.Hash
	}{
		{"live", live, live.m.Genesis.Hash()},
		{"first post finalized", finalized, b.Blocks[0].Hash()},
	} {
		t.Run(run.name, func(t *testing.T) {
			f := run.f
			require.Equal(t, 2, f.chain.built, "the resumed batch rebuilds nothing")
			last, ok := f.deriver.Last()
			require.True(t, ok)
			require.Equal(t, batches[1].TxHash, last.TxHash)
			require.Equal(t, uint64(2), last.LastL2Block)

			require.NoError(t, f.deriver.Reconcile(t.Context(), all[2:]))
			derivertest.RequireChain(t, f.chain, slices.Concat(b.Blocks, next.Blocks)...)
			require.Equal(t, 3, f.chain.built)
			f.requireForkChoice(t, next.Blocks[0].Hash(), next.Blocks[0].Hash(), run.finalized)
		})
	}
}

// resumable posts a batch applying two of its three entries and, in the
// next L1 block, the batch resuming it, and returns them as scanned.
func resumable(t *testing.T, c *derivertest.Composer) (resumed *derivertest.Batch, batches []l1.ScannedBatch) {
	t.Helper()
	rival := c.Compose([]da.Action{inbound(alice, 7), inbound(bob, 8)},
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 1)}},
	)
	c.Post(derivertest.Posting{Batch: rival, Applied: []int{0, 1}})
	resumed = c.Resume(rival, 2, derivertest.Block{Coinbase: bob, Extra: []byte{}, Txs: [][]byte{}})
	c.Post(derivertest.Posting{Batch: resumed, Applied: []int{2}})
	batches = c.Scan()
	require.Len(t, batches, 2)
	return resumed, batches
}

// TestResumedBatchAfterFinality: L1 finalizing a settlement leaves its last
// block unfinalized, so a batch resuming it rewrites that block.
func TestResumedBatchAfterFinality(t *testing.T) {
	c := derivertest.NewComposer(t)
	resumed, batches := resumable(t, c)
	f := newFollower(t)
	require.NoError(t, f.deriver.Reconcile(t.Context(), batches[:1]))
	require.NoError(t, f.deriver.OnFinalized(t.Context(), batches[0].L1Block))
	require.Zero(t, f.deriver.Finalized())
	require.NoError(t, f.deriver.Reconcile(t.Context(), batches[1:]))
	derivertest.RequireChain(t, f.chain, resumed.Syncs[2])
}

// TestResumedBatchBelowFinalized refuses to rewrite a block the local chain
// finalized, as one holds it that finalized the latest settled block.
func TestResumedBatchBelowFinalized(t *testing.T) {
	c := derivertest.NewComposer(t)
	_, batches := resumable(t, c)
	f := newFollower(t)
	require.NoError(t, f.deriver.Reconcile(t.Context(), batches[:1]))
	r, ok := f.deriver.Last()
	require.True(t, ok)
	sync, ok, err := f.chain.CanonicalHash(t.Context(), r.LastL2Block)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, f.chain.ForkChoice(t.Context(), sync, sync, sync))

	g := followerOn(t, f.chain.Chain)
	require.NoError(t, g.deriver.Seed(t.Context(), r))
	require.Equal(t, uint64(1), g.deriver.Finalized())
	err = g.deriver.Reconcile(t.Context(), batches[1:])
	require.ErrorIs(t, err, deriver.ErrDiverged)
	require.ErrorContains(t, err, "finalized")
}

// TestSafeAndFinalized is T-DRV-4: safe follows the settled blocks,
// finalized the parents of what finalized L1 blocks settled, and an L1
// reorg takes the head and safe block back to what the surviving
// settlements settled.
func TestSafeAndFinalized(t *testing.T) {
	ctx := t.Context()
	c := derivertest.NewComposer(t)
	first := c.Compose(nil,
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 1)}},
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{}},
	)
	l1First := c.Post(derivertest.Posting{Batch: first}).Header.Number
	second := c.Compose(nil, derivertest.Block{Coinbase: bob, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 2)}})
	c.Post(derivertest.Posting{Batch: second})

	f := newFollower(t)
	genesis := f.m.Genesis.Hash()
	require.NoError(t, f.deriver.Reconcile(ctx, c.Scan()))
	require.Equal(t, uint64(3), f.deriver.Safe())
	f.requireForkChoice(t, second.Blocks[0].Hash(), second.Blocks[0].Hash(), genesis)

	// Finality of the first L1 block finalizes the parent of what it
	// settled: a later batch may resume that settlement.
	require.NoError(t, f.deriver.OnFinalized(ctx, l1First-1))
	require.Zero(t, f.deriver.Finalized())
	require.NoError(t, f.deriver.OnFinalized(ctx, l1First))
	require.Equal(t, uint64(1), f.deriver.Finalized())
	f.requireForkChoice(t, second.Blocks[0].Hash(), second.Blocks[0].Hash(), first.Blocks[0].Hash())

	// L1 drops the second block: its settlement goes, and the head with it.
	c.ReorgL1(l1First)
	require.NoError(t, f.deriver.OnReorg(ctx, l1First))
	require.Equal(t, uint64(2), f.deriver.Cursor())
	require.Equal(t, uint64(2), f.deriver.Safe())
	f.requireForkChoice(t, first.Blocks[1].Hash(), first.Blocks[1].Hash(), first.Blocks[0].Hash())
	cp, err := deriver.LoadCheckpoint(f.dir)
	require.NoError(t, err)
	require.Equal(t, l1First, cp.L1Block)

	// The new branch settles another block 3.
	c.Rewind(first.Blocks[1].Header())
	replacement := c.Compose(nil, derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(alice, 5)}})
	require.NotEqual(t, second.Blocks[0].Hash(), replacement.Blocks[0].Hash())
	c.Post(derivertest.Posting{Batch: replacement})
	require.NoError(t, f.deriver.Reconcile(ctx, c.Scan()))
	derivertest.RequireChain(t, f.chain, replacement.Blocks...)
	f.requireForkChoice(t, replacement.Blocks[0].Hash(), replacement.Blocks[0].Hash(), first.Blocks[0].Hash())

	// A reorg that drops a finalized settlement is refused.
	require.ErrorIs(t, f.deriver.OnReorg(ctx, l1First-1), deriver.ErrFinalizedReorged)
}

// TestSpanNativeKeepsItsGas: a type-0x45 transaction the DA carries with
// gas other than its position's is not rebound to it: the batch diverges
// and the block is not built.
func TestSpanNativeKeepsItsGas(t *testing.T) {
	c := derivertest.NewComposer(t)
	b := c.Compose(nil,
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{c.Transfer(bob, 1)}},
		derivertest.Block{Coinbase: alice, Extra: []byte{}, Txs: [][]byte{}},
	)
	raw, err := (&protocol.NativeTx{
		ChainID: c.L2.ChainConfig.ChainID.Uint64(), SourceHash: common.Hash{0x99}, GasLimit: 100_000,
		To: protocol.EEZL2Address, Input: protocol.ExecuteIncomingCrossChainCallSelector[:],
	}).MarshalBinary()
	require.NoError(t, err)
	span := b.Payload.Span
	span.Transactions[0] = raw
	b.Batch.CallData = da.Encode((&da.Payload{RollupID: b.Batch.RollupIDsWithProofSystems[0].RollupID, Operations: span.Encode()}).Messages()...)
	c.Post(derivertest.Posting{Batch: b})
	f := newFollower(t)
	err = f.deriver.Reconcile(t.Context(), c.Scan())
	require.ErrorIs(t, err, deriver.ErrDiverged)
	require.ErrorContains(t, err, "gas limit differs from its position: 100000")
	block, err := f.chain.BlockByNumber(t.Context(), 1)
	require.NoError(t, err)
	require.Nil(t, block)
}
