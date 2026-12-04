package execmodule_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"errors"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/builder"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/types"
)

// noopAssembler stands in for the DAG driver so AssembleBlock/GetAssembledBlock take the boundary path; the
// test drives pre-execution and the seal itself.
type noopAssembler struct{}

func (noopAssembler) NewPayloadAttrs(context.Context, *builder.Parameters) error   { return nil }
func (noopAssembler) AssembleBlock(context.Context, *builder.Parameters) error     { return nil }
func (noopAssembler) GetAssembledBlock(context.Context, *builder.Parameters) error { return nil }

type orphanHarness struct {
	t      *testing.T
	ctx    context.Context
	m      *execmoduletester.ExecModuleTester
	sender common.Address
	signTo func(nonce uint64, to common.Address) []byte
}

func newOrphanHarness(t *testing.T) *orphanHarness {
	privKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	return newOrphanHarnessFor(t, privKey)
}

func newOrphanHarnessFor(t *testing.T, privKey *ecdsa.PrivateKey, opts ...execmoduletester.Option) *orphanHarness {
	sender := crypto.PubkeyToAddress(privKey.PublicKey)
	cfg := *chain.AllProtocolChanges
	cfg.AmsterdamTime = nil
	genesis := &types.Genesis{
		Config: &cfg,
		Alloc:  types.GenesisAlloc{sender: {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil)}},
	}
	m := execmoduletester.New(t, append([]execmoduletester.Option{execmoduletester.WithGenesisSpec(genesis), execmoduletester.WithKey(privKey)}, opts...)...)
	m.ExecModule.SetBlockAssembler(noopAssembler{})
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	return &orphanHarness{t: t, ctx: t.Context(), m: m, sender: sender, signTo: func(nonce uint64, to common.Address) []byte {
		tx, serr := types.SignTx(
			types.NewTransaction(nonce, to, uint256.NewInt(1), 50_000, uint256.NewInt(m.Genesis.BaseFee().Uint64()), nil),
			*signer, privKey)
		require.NoError(t, serr)
		var buf bytes.Buffer
		require.NoError(t, tx.MarshalBinary(&buf))
		return buf.Bytes()
	}}
}

func (h *orphanHarness) attrs(parent *types.Header, timestamp uint64) (*builder.Parameters, execmodule.FlashblockInputs) {
	var beaconRoot common.Hash
	params := &builder.Parameters{
		ParentHash:            parent.Hash(),
		Timestamp:             timestamp,
		Withdrawals:           []*types.Withdrawal{},
		ParentBeaconBlockRoot: &beaconRoot,
	}
	return params, execmodule.FlashblockInputs{
		Parent:                parent.Hash(),
		Number:                parent.Number.Uint64() + 1,
		GasLimit:              parent.GasLimit,
		BaseFee:               *misc.CalcBaseFee(h.m.ChainConfig, parent),
		Timestamp:             timestamp,
		ParentBeaconBlockRoot: beaconRoot,
		Withdrawals:           params.Withdrawals,
	}
}

func (h *orphanHarness) preExec(in execmodule.FlashblockInputs, nonces ...uint64) {
	h.t.Helper()
	h.preExecTo(in, h.sender, nonces...)
}

func (h *orphanHarness) preExecTo(in execmodule.FlashblockInputs, to common.Address, nonces ...uint64) {
	h.t.Helper()
	rlps := make([][]byte, 0, len(nonces))
	for _, n := range nonces {
		rlps = append(rlps, h.signTo(n, to))
	}
	_, _, vr, err := h.m.ExecModule.PreExecuteFlashblock(h.ctx, in, rlps)
	require.NoError(h.t, err, "pre-exec block %d", in.Number)
	require.Equal(h.t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, "pre-exec block %d: %s", in.Number, vr.ValidationError)
}

func (h *orphanHarness) seal(params *builder.Parameters, wantTxs int) *types.Header {
	h.t.Helper()
	return h.sealBlock(params, wantTxs).Header()
}

func (h *orphanHarness) sealBlock(params *builder.Parameters, wantTxs int) *types.Block {
	h.t.Helper()
	br, err := h.m.ExecModule.SealBlock(h.ctx, params, false)
	require.NoError(h.t, err)
	require.NotNil(h.t, br)
	require.Len(h.t, br.Block.Transactions(), wantTxs)
	return br.Block
}

func (h *orphanHarness) adopt(hdr *types.Header) {
	h.t.Helper()
	h.adoptBlock(types.NewBlockWithHeader(hdr, nil))
}

func (h *orphanHarness) adoptBlock(block *types.Block) {
	h.t.Helper()
	hdr := block.Header()
	vr, err := validateChain(h.ctx, h.m.ExecModule, block)
	require.NoError(h.t, err)
	require.Equal(h.t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, "newPayload block %d: %s", hdr.Number.Uint64(), vr.ValidationError)
	ur, err := forkChoiceTo(h.ctx, h.m.ExecModule, hdr)
	require.NoError(h.t, err)
	require.Equal(h.t, execmodule.ExecutionStatusSuccess, ur.Status, "fork choice block %d", hdr.Number.Uint64())
}

func (h *orphanHarness) getPayload(id uint64) *types.Header {
	h.t.Helper()
	for i := 0; i < 600; i++ {
		got, err := h.m.ExecModule.GetAssembledBlock(h.ctx, id)
		require.NoError(h.t, err)
		if !got.Busy {
			if got.Block == nil {
				return nil
			}
			return got.Block.Block.Header()
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.t.Fatalf("GetAssembledBlock(%d) stayed busy", id)
	return nil
}

// The consensus layer passed over a block this node sealed — it was late for its slot — and asks for that height
// again on the same parent, for a later slot. The sealed block is an orphan: its state must not survive into the
// block that replaces it. Before, the re-opened block merged into the orphan's state ("can't merge backwards")
// on every round, so the height could never be produced again and the chain stopped (live38, block 4).
func TestOrphanedSealedBlockIsReplacedWhenItsHeightReopens(t *testing.T) {
	h := newOrphanHarness(t)
	head, err := h.m.ExecModule.CurrentHeader(h.ctx)
	require.NoError(t, err)

	late, lateIn := h.attrs(head, head.Time+1)
	h.preExec(lateIn, 0, 1)
	orphan := h.seal(late, 2)
	// The successor opens on it straight away, as the driver does after every seal.
	_, nextIn := h.attrs(orphan, orphan.Time+1)
	h.preExec(nextIn, 2)

	again, againIn := h.attrs(head, head.Time+3)
	h.preExec(againIn, 0, 1)
	replaced := h.seal(again, 2)
	require.NotEqual(t, orphan.Hash(), replaced.Hash())
	require.Equal(t, again.Timestamp, replaced.Time, "the height is sealed under the slot that asked for it")
	h.adopt(replaced)

	after, afterIn := h.attrs(replaced, replaced.Time+1)
	h.preExec(afterIn, 2)
	h.adopt(h.seal(after, 1))
}

// The same, arriving through the consensus layer's assemble: the re-anchor must drop the orphan, and the
// payload it asks for must never be answered with the orphan it passed over.
func TestAssembleOnAnEarlierParentOrphansTheSealedBlock(t *testing.T) {
	h := newOrphanHarness(t)
	head, err := h.m.ExecModule.CurrentHeader(h.ctx)
	require.NoError(t, err)

	late, lateIn := h.attrs(head, head.Time+1)
	_, err = h.m.ExecModule.AssembleBlock(h.ctx, late)
	require.NoError(t, err)
	h.preExec(lateIn, 0, 1)
	orphan := h.seal(late, 2)
	_, nextIn := h.attrs(orphan, orphan.Time+1)
	h.preExec(nextIn, 2)

	again, againIn := h.attrs(head, head.Time+3)
	ab, err := h.m.ExecModule.AssembleBlock(h.ctx, again)
	require.NoError(t, err)
	require.Nil(t, h.getPayload(ab.PayloadID), "the orphan is not served for a slot it was not built for")

	h.preExec(againIn, 0, 1)
	h.seal(again, 2)
	got := h.getPayload(ab.PayloadID)
	require.NotNil(t, got, "the re-sealed block is served for the slot")
	require.Equal(t, again.Timestamp, got.Time)
	h.adopt(got)
}

// A seal that completes AFTER the consensus layer has already asked for the height again, same parent, later
// slot: the block it stores was built for the slot that passed. It must not be served for the new one, and the
// height must re-open cleanly.
func TestSealLandingAfterTheNextAssembleIsNotServed(t *testing.T) {
	h := newOrphanHarness(t)
	head, err := h.m.ExecModule.CurrentHeader(h.ctx)
	require.NoError(t, err)

	late, lateIn := h.attrs(head, head.Time+1)
	_, err = h.m.ExecModule.AssembleBlock(h.ctx, late)
	require.NoError(t, err)
	h.preExec(lateIn, 0, 1)

	again, againIn := h.attrs(head, head.Time+3)
	ab, err := h.m.ExecModule.AssembleBlock(h.ctx, again)
	require.NoError(t, err)
	h.seal(late, 2)
	require.Nil(t, h.getPayload(ab.PayloadID), "a block sealed for the previous slot is not served for this one")

	h.preExec(againIn, 0, 1)
	h.seal(again, 2)
	got := h.getPayload(ab.PayloadID)
	require.NotNil(t, got)
	require.Equal(t, again.Timestamp, got.Time)
	h.adopt(got)
}

// Another builder's block replaces one this node sealed at the same height, and the chain goes on from it: the
// sealed block's state and transaction numbering must not survive into the replacement or the blocks after it.
func TestAnotherBuildersBlockReplacesTheOneThisNodeSealed(t *testing.T) {
	for _, tc := range []struct {
		name         string
		opts         []execmoduletester.Option
		ownWasHead   bool
		openedBefore bool
	}{
		{"txn ids allocated", nil, false, false},
		{"txn ids follow the parent", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent()}, false, false},
		{"own block was head, txn ids allocated", nil, true, false},
		{"own block was head, txn ids follow the parent", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent()}, true, false},
		{"successor opened before it became head", nil, true, true},
		{"successor opened before it became head, txn ids follow the parent", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent()}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			a := newOrphanHarnessFor(t, key, tc.opts...)
			b := newOrphanHarnessFor(t, key, tc.opts...)
			genesis, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)
			sharedParams, sharedIn := a.attrs(genesis, genesis.Time+2)
			a.preExec(sharedIn, 0)
			shared := a.sealBlock(sharedParams, 1)
			a.adopt(shared.Header())
			require.NoError(t, insertValidateAndUfc1By1(b.ctx, b.m.ExecModule, []*types.Block{shared}))
			head := shared.Header()

			own, ownIn := a.attrs(head, head.Time+2)
			a.preExec(ownIn, 1, 2)
			a.preExecTo(ownIn, common.Address{0xfe}, 3)
			orphan := a.seal(own, 3)
			_, nextIn := a.attrs(orphan, orphan.Time+2)
			if tc.openedBefore {
				a.preExec(nextIn, 4)
			}
			if tc.ownWasHead {
				a.adopt(orphan)
			}
			if !tc.openedBefore {
				a.preExec(nextIn, 4)
			}

			empty, _ := b.attrs(head, head.Time+4)
			replacement := b.sealBlock(empty, 0)
			b.adopt(replacement.Header())
			after, afterIn := b.attrs(replacement.Header(), replacement.Time()+2)
			b.preExec(afterIn, 1)
			next := b.sealBlock(after, 1)
			b.adopt(next.Header())

			_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{replacement, next})
			require.NoError(t, err)
			a.adoptBlock(replacement)
			a.adoptBlock(next)
			got, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)
			require.Equal(t, next.Hash(), got.Hash())
		})
	}
}

// The node re-opened a height it had sealed, and the chain then adopts the block it orphaned, as another builder
// built the same block from the same stream.
func TestTheChainAdoptsTheBlockThisNodeOrphaned(t *testing.T) {
	for _, tc := range []struct {
		name             string
		opts             []execmoduletester.Option
		successorOpen    bool
		replacementAdopt bool
	}{
		{"txn ids allocated", nil, false, false},
		{"txn ids follow the parent", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent()}, false, false},
		{"successor open, txn ids allocated", nil, true, false},
		{"successor open, txn ids follow the parent", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent()}, true, false},
		{"replacement was head, txn ids allocated", nil, true, true},
		{"replacement was head, txn ids follow the parent", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent()}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			h := newOrphanHarnessFor(t, key, tc.opts...)
			head, err := h.m.ExecModule.CurrentHeader(h.ctx)
			require.NoError(t, err)

			late, lateIn := h.attrs(head, head.Time+1)
			_, err = h.m.ExecModule.AssembleBlock(h.ctx, late)
			require.NoError(t, err)
			h.preExec(lateIn, 0, 1)
			orphan := h.sealBlock(late, 2)
			if tc.successorOpen {
				_, nextIn := h.attrs(orphan.Header(), orphan.Time()+1)
				h.preExec(nextIn, 2)
			}

			again, againIn := h.attrs(head, head.Time+3)
			_, err = h.m.ExecModule.AssembleBlock(h.ctx, again)
			require.NoError(t, err)
			h.preExec(againIn)
			replacement := h.seal(again, 0)
			if tc.replacementAdopt {
				h.adopt(replacement)
			}

			_, err = insertBlocks(h.ctx, h.m.ExecModule, []*types.Block{orphan})
			require.NoError(t, err)
			h.adoptBlock(orphan)
			after, afterIn := h.attrs(orphan.Header(), orphan.Time()+1)
			h.preExec(afterIn, 2)
			h.adopt(h.seal(after, 1))
			got, err := h.m.ExecModule.CurrentHeader(h.ctx)
			require.NoError(t, err)
			require.Equal(t, uint64(2), got.Number.Uint64())
		})
	}
}

// The chain's newPayload for the block this node sealed lands before the node re-opens the height, and its fork
// choice for that block after.
func TestABlockValidatedBeforeItWasOrphanedStillBecomesTheHead(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []execmoduletester.Option
	}{
		{"txn ids allocated", nil},
		{"txn ids follow the parent", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			h := newOrphanHarnessFor(t, key, tc.opts...)
			head, err := h.m.ExecModule.CurrentHeader(h.ctx)
			require.NoError(t, err)

			late, lateIn := h.attrs(head, head.Time+1)
			_, err = h.m.ExecModule.AssembleBlock(h.ctx, late)
			require.NoError(t, err)
			h.preExec(lateIn, 0, 1)
			sealed := h.sealBlock(late, 2)
			_, nextIn := h.attrs(sealed.Header(), sealed.Time()+1)
			h.preExec(nextIn, 2)

			_, err = insertBlocks(h.ctx, h.m.ExecModule, []*types.Block{sealed})
			require.NoError(t, err)
			vr, err := validateChain(h.ctx, h.m.ExecModule, sealed)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)

			again, againIn := h.attrs(head, head.Time+3)
			_, err = h.m.ExecModule.AssembleBlock(h.ctx, again)
			require.NoError(t, err)
			h.preExec(againIn)
			h.seal(again, 0)

			ur, err := forkChoiceTo(h.ctx, h.m.ExecModule, sealed.Header())
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, ur.Status)
			after, afterIn := h.attrs(sealed.Header(), sealed.Time()+1)
			h.preExec(afterIn, 2)
			h.adopt(h.seal(after, 1))
		})
	}
}

// Another builder's block arrives while this node is still building the same height on the same parent: the
// newPayload waits for the local build only up to its bound, then executes the block it was given.
func TestAnotherBuildersBlockIsImportedWithoutWaitingForThisNodesBuild(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []execmoduletester.Option
	}{
		{"txn ids allocated", nil},
		{"txn ids follow the parent", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent()}},
		{"parallel execution", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent(), execmoduletester.WithExecWorkerCount(4)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			const bound = 200 * time.Millisecond
			a := newOrphanHarnessFor(t, key, append(tc.opts, execmoduletester.WithPreExecSealWait(bound))...)
			b := newOrphanHarnessFor(t, key, tc.opts...)
			head, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)

			_, ownIn := a.attrs(head, head.Time+2)
			a.preExec(ownIn, 0, 1)

			theirs, theirsIn := b.attrs(head, head.Time+2)
			b.preExec(theirsIn, 0)
			block := b.sealBlock(theirs, 1)
			b.adopt(block.Header())

			_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{block})
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(a.ctx, 20*bound)
			defer cancel()
			start := time.Now()
			vr, err := a.m.ExecModule.ValidateChain(ctx, block)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, "newPayload after %s: %s", time.Since(start), vr.ValidationError)
			ur, err := forkChoiceTo(a.ctx, a.m.ExecModule, block.Header())
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, ur.Status)

			after, afterIn := a.attrs(block.Header(), block.Time()+2)
			a.preExec(afterIn, 1)
			a.adopt(a.seal(after, 1))
			got, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)
			require.Equal(t, uint64(2), got.Number.Uint64())
		})
	}
}

// Three builders' blocks at one height: this node sealed its own, validated a second, and the chain chooses a third
// whose newPayload never completed, so the fork choice executes it from the parent's state.
func TestTheChainChoosesAThirdSiblingThisNodeNeverValidated(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []execmoduletester.Option
	}{
		{"txn ids allocated", nil},
		{"txn ids follow the parent", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			a := newOrphanHarnessFor(t, key, tc.opts...)
			b := newOrphanHarnessFor(t, key, tc.opts...)
			c := newOrphanHarnessFor(t, key, tc.opts...)
			head, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)

			own, ownIn := a.attrs(head, head.Time+2)
			a.preExec(ownIn, 0, 1)
			sealed := a.seal(own, 2)
			_, nextIn := a.attrs(sealed, sealed.Time+2)
			a.preExec(nextIn, 2)

			second, secondIn := b.attrs(head, head.Time+4)
			b.preExecTo(secondIn, common.Address{0xbb}, 0)
			validated := b.sealBlock(second, 1)
			_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{validated})
			require.NoError(t, err)
			vr, err := validateChain(a.ctx, a.m.ExecModule, validated)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)

			third, thirdIn := c.attrs(head, head.Time+6)
			c.preExecTo(thirdIn, common.Address{0xcc}, 0)
			chosen := c.sealBlock(third, 1)
			_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{chosen})
			require.NoError(t, err)
			ur, err := forkChoiceTo(a.ctx, a.m.ExecModule, chosen.Header())
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, ur.Status, ur.ValidationError)

			after, afterIn := a.attrs(chosen.Header(), chosen.Time()+2)
			a.preExec(afterIn, 1)
			a.adopt(a.seal(after, 1))
		})
	}
}

// The chain chooses another builder's block at the height this node sealed and opened the next on, without a
// newPayload for it completing first.
func TestTheChainChoosesASiblingThisNodeNeverValidatedOverItsOwnSealedBlock(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []execmoduletester.Option
	}{
		{"txn ids allocated", nil},
		{"txn ids follow the parent", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			a := newOrphanHarnessFor(t, key, tc.opts...)
			c := newOrphanHarnessFor(t, key, tc.opts...)
			head, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)

			own, ownIn := a.attrs(head, head.Time+2)
			a.preExec(ownIn, 0, 1)
			sealed := a.seal(own, 2)
			_, nextIn := a.attrs(sealed, sealed.Time+2)
			a.preExec(nextIn, 2)

			third, thirdIn := c.attrs(head, head.Time+6)
			c.preExecTo(thirdIn, common.Address{0xcc}, 0)
			chosen := c.sealBlock(third, 1)
			_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{chosen})
			require.NoError(t, err)
			ur, err := forkChoiceTo(a.ctx, a.m.ExecModule, chosen.Header())
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, ur.Status, ur.ValidationError)

			after, afterIn := a.attrs(chosen.Header(), chosen.Time()+2)
			a.preExec(afterIn, 1)
			a.adopt(a.seal(after, 1))
		})
	}
}

// The same over a parent this node sealed and made head, with the foreign block leaving the open block's sender alone:
// the open block's state must not reach the chain.
func TestAnotherBuildersBlockOverThisNodesSealedParentKeepsTheOpenBlockOut(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []execmoduletester.Option
	}{
		{"txn ids allocated", nil},
		{"txn ids follow the parent", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent()}},
		{"parallel execution", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent(), execmoduletester.WithExecWorkerCount(4)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			const bound = 200 * time.Millisecond
			a := newOrphanHarnessFor(t, key, append(tc.opts, execmoduletester.WithPreExecSealWait(bound))...)
			b := newOrphanHarnessFor(t, key, tc.opts...)
			genesis, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)

			firstParams, firstIn := a.attrs(genesis, genesis.Time+2)
			a.preExec(firstIn, 0)
			first := a.sealBlock(firstParams, 1)
			a.adopt(first.Header())
			require.NoError(t, insertValidateAndUfc1By1(b.ctx, b.m.ExecModule, []*types.Block{first}))

			_, ownIn := a.attrs(first.Header(), first.Time()+2)
			a.preExec(ownIn, 1, 2)

			theirs, _ := b.attrs(first.Header(), first.Time()+2)
			block := b.sealBlock(theirs, 0)
			_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{block})
			require.NoError(t, err)
			vr, err := validateChain(a.ctx, a.m.ExecModule, block)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)
			ur, err := forkChoiceTo(a.ctx, a.m.ExecModule, block.Header())
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, ur.Status, ur.ValidationError)

			after, afterIn := a.attrs(block.Header(), block.Time()+2)
			a.preExec(afterIn, 1)
			a.adopt(a.seal(after, 1))
		})
	}
}

// This node seals N and opens N+1 on it before the chain adopts N, keeps building N+1, and then another builder's
// N+1 holding the same sender's next transaction arrives: it validates on N's state, not on this node's N+1.
func TestAnotherBuildersNextBlockValidatesOnTheParentNotOnTheOpenSuccessor(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []execmoduletester.Option
	}{
		{"txn ids allocated", nil},
		{"txn ids follow the parent", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent()}},
		{"parallel execution", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent(), execmoduletester.WithExecWorkerCount(4)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			const bound = 200 * time.Millisecond
			a := newOrphanHarnessFor(t, key, append(tc.opts, execmoduletester.WithPreExecSealWait(bound))...)
			b := newOrphanHarnessFor(t, key, tc.opts...)
			genesis, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)

			firstParams, firstIn := a.attrs(genesis, genesis.Time+2)
			a.preExec(firstIn, 0)
			first := a.sealBlock(firstParams, 1)
			_, ownIn := a.attrs(first.Header(), first.Time()+2)
			a.preExec(ownIn, 1)
			a.adopt(first.Header())
			a.preExec(ownIn, 2, 3)
			require.NoError(t, insertValidateAndUfc1By1(b.ctx, b.m.ExecModule, []*types.Block{first}))

			theirs, theirsIn := b.attrs(first.Header(), first.Time()+4)
			b.preExec(theirsIn, 1)
			block := b.sealBlock(theirs, 1)
			_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{block})
			require.NoError(t, err)
			vr, err := validateChain(a.ctx, a.m.ExecModule, block)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)
			ur, err := forkChoiceTo(a.ctx, a.m.ExecModule, block.Header())
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, ur.Status, ur.ValidationError)

			after, afterIn := a.attrs(block.Header(), block.Time()+2)
			a.preExec(afterIn, 2)
			a.adopt(a.seal(after, 1))
		})
	}
}

// The same while this node's rounds keep running during the validation.
func TestAnotherBuildersNextBlockValidatesWhileThisNodeKeepsBuilding(t *testing.T) {
	for i := range 5 {
		key, err := crypto.GenerateKey()
		require.NoError(t, err)
		a := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent(), execmoduletester.WithExecWorkerCount(4), execmoduletester.WithPreExecSealWait(time.Millisecond))
		b := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent(), execmoduletester.WithExecWorkerCount(4))
		genesis, err := a.m.ExecModule.CurrentHeader(a.ctx)
		require.NoError(t, err)

		firstParams, firstIn := a.attrs(genesis, genesis.Time+2)
		a.preExec(firstIn, 0)
		first := a.sealBlock(firstParams, 1)
		_, ownIn := a.attrs(first.Header(), first.Time()+2)
		a.preExec(ownIn, 1)
		a.adopt(first.Header())
		require.NoError(t, insertValidateAndUfc1By1(b.ctx, b.m.ExecModule, []*types.Block{first}))

		theirs, theirsIn := b.attrs(first.Header(), first.Time()+4)
		b.preExec(theirsIn, 1, 2)
		block := b.sealBlock(theirs, 2)
		_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{block})
		require.NoError(t, err)

		done := make(chan struct{})
		go func() {
			defer close(done)
			for n := uint64(2); n < 40; n++ {
				_, _, _, _ = a.m.ExecModule.PreExecuteFlashblock(a.ctx, ownIn, [][]byte{a.signTo(n, a.sender)})
			}
		}()
		vr, err := validateChain(a.ctx, a.m.ExecModule, block)
		<-done
		require.NoError(t, err)
		require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, "iteration %d: %s", i, vr.ValidationError)
	}
}

// The chain takes another builder's block at the height this node sealed and built on, then asks this node for the
// next block: it is built on the chain's block, so every other node accepts it.
func TestTheNextBlockThisNodeBuildsAfterItsSealedBlockLostIsValidEverywhere(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []execmoduletester.Option
	}{
		{"txn ids allocated", nil},
		{"txn ids follow the parent", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent()}},
		{"parallel execution", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent(), execmoduletester.WithExecWorkerCount(4)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			a := newOrphanHarnessFor(t, key, append(tc.opts, execmoduletester.WithPreExecSealWait(100*time.Millisecond))...)
			b := newOrphanHarnessFor(t, key, tc.opts...)
			head, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)

			ownParams, ownIn := a.attrs(head, head.Time+2)
			a.preExec(ownIn, 0, 1)
			own := a.seal(ownParams, 2)
			_, nextOnOwn := a.attrs(own, own.Time+2)
			a.preExec(nextOnOwn, 2)

			theirsParams, theirsIn := b.attrs(head, head.Time+4)
			b.preExec(theirsIn, 0)
			chosen := b.sealBlock(theirsParams, 1)
			b.adopt(chosen.Header())
			_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{chosen})
			require.NoError(t, err)
			a.adoptBlock(chosen)

			nextParams, nextIn := a.attrs(chosen.Header(), chosen.Time()+2)
			a.preExec(nextIn, 1, 2)
			next := a.sealBlock(nextParams, 2)
			a.adopt(next.Header())

			_, err = insertBlocks(b.ctx, b.m.ExecModule, []*types.Block{next})
			require.NoError(t, err)
			vr, err := validateChain(b.ctx, b.m.ExecModule, next)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)
		})
	}
}

// The same replacement when this node's block was re-opened under corrected attributes before it sealed.
func TestAnotherBuildersBlockReplacesAReopenedBlockThisNodeMadeHead(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []execmoduletester.Option
	}{
		{"txn ids allocated", nil},
		{"txn ids follow the parent", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent()}},
		{"parallel execution", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent(), execmoduletester.WithExecWorkerCount(4)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			a := newOrphanHarnessFor(t, key, tc.opts...)
			b := newOrphanHarnessFor(t, key, tc.opts...)
			head, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)

			_, firstIn := a.attrs(head, head.Time+2)
			a.preExec(firstIn, 0, 1)
			corrected, _ := a.attrs(head, head.Time+4)
			require.NoError(t, a.m.ExecModule.ReconcileAttrs(a.ctx, corrected))
			own := a.seal(corrected, 2)
			a.adopt(own)

			theirs, theirsIn := b.attrs(head, head.Time+6)
			b.preExec(theirsIn, 0)
			replacement := b.sealBlock(theirs, 1)
			b.adopt(replacement.Header())
			after, afterIn := b.attrs(replacement.Header(), replacement.Time()+2)
			b.preExec(afterIn, 1)
			next := b.sealBlock(after, 1)
			b.adopt(next.Header())

			_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{replacement, next})
			require.NoError(t, err)
			a.adoptBlock(replacement)
			a.adoptBlock(next)
		})
	}
}

// This node sealed and made head several blocks in a row, opening each successor at its seal, and the chain then
// replaces the last of them: unwinding it removes its writes, so the chain's next block validates.
func TestTheLastOfSeveralBlocksThisNodeMadeHeadIsReplaced(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []execmoduletester.Option
	}{
		{"txn ids allocated", nil},
		{"txn ids follow the parent", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent()}},
		{"parallel execution", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent(), execmoduletester.WithExecWorkerCount(4)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			a := newOrphanHarnessFor(t, key, tc.opts...)
			b := newOrphanHarnessFor(t, key, tc.opts...)
			parent, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)

			params, in := a.attrs(parent, parent.Time+2)
			a.preExec(in, 0)
			var own []*types.Block
			for n := uint64(1); n <= 3; n++ {
				block := a.sealBlock(params, 1)
				own = append(own, block)
				params, in = a.attrs(block.Header(), block.Time()+2)
				a.preExec(in, n)
				a.adopt(block.Header())
			}
			require.NoError(t, insertValidateAndUfc1By1(b.ctx, b.m.ExecModule, own[:2]))

			replacedParams, replacedIn := b.attrs(own[1].Header(), own[1].Time()+4)
			b.preExecTo(replacedIn, common.Address{0xee}, 2)
			replacement := b.sealBlock(replacedParams, 1)
			b.adopt(replacement.Header())
			nextParams, nextIn := b.attrs(replacement.Header(), replacement.Time()+2)
			b.preExecTo(nextIn, common.Address{0xee}, 3)
			next := b.sealBlock(nextParams, 1)
			b.adopt(next.Header())

			_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{replacement, next})
			require.NoError(t, err)
			a.adoptBlock(replacement)
			a.adoptBlock(next)
		})
	}
}

// This node's open block is still at a height the chain has filled with another builder's block, and the chain asks
// it for the next block with nothing new to add: the seal is the next block on the chain's block, empty.
func TestASealOnTheChainsBlockAboveAStaleOpenBlockIsTheNextBlock(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []execmoduletester.Option
	}{
		{"txn ids allocated", nil},
		{"txn ids follow the parent", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			a := newOrphanHarnessFor(t, key, tc.opts...)
			b := newOrphanHarnessFor(t, key, tc.opts...)
			head, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)

			_, staleIn := a.attrs(head, head.Time+2)
			a.preExec(staleIn, 0, 1)

			theirs, theirsIn := b.attrs(head, head.Time+2)
			b.preExec(theirsIn, 0, 1)
			chosen := b.sealBlock(theirs, 2)
			b.adopt(chosen.Header())
			_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{chosen})
			require.NoError(t, err)
			a.adoptBlock(chosen)

			next, _ := a.attrs(chosen.Header(), chosen.Time()+2)
			sealed := a.sealBlock(next, 0)
			require.Equal(t, uint64(2), sealed.NumberU64())
			require.Equal(t, chosen.Hash(), sealed.ParentHash())
			require.Zero(t, sealed.GasUsed())

			_, err = insertBlocks(b.ctx, b.m.ExecModule, []*types.Block{sealed})
			require.NoError(t, err)
			vr, err := validateChain(b.ctx, b.m.ExecModule, sealed)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)
		})
	}
}

// The same with nothing open when the chain asks: the block opens on the chain's block, not on this node's lost one.
func TestASealOnTheChainsBlockWithNothingOpenBuildsOnTheChainsBlock(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	a := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent())
	b := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent())
	head, err := a.m.ExecModule.CurrentHeader(a.ctx)
	require.NoError(t, err)

	ownParams, ownIn := a.attrs(head, head.Time+2)
	a.preExec(ownIn, 0, 1)
	a.seal(ownParams, 2)

	theirs, theirsIn := b.attrs(head, head.Time+4)
	b.preExec(theirsIn, 0)
	chosen := b.sealBlock(theirs, 1)
	b.adopt(chosen.Header())
	_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{chosen})
	require.NoError(t, err)
	a.adoptBlock(chosen)

	next, _ := a.attrs(chosen.Header(), chosen.Time()+2)
	sealed := a.sealBlock(next, 0)
	require.Equal(t, uint64(2), sealed.NumberU64())
	require.Equal(t, chosen.Hash(), sealed.ParentHash())

	_, err = insertBlocks(b.ctx, b.m.ExecModule, []*types.Block{sealed})
	require.NoError(t, err)
	vr, err := validateChain(b.ctx, b.m.ExecModule, sealed)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)
}

// This node opens the next block on the chain's block while that block's fork choice may still be committing: the block
// opened carries only its own gas and receipts, not the parent's it executed to reach it.
func TestABlockOpenedOnAValidatedParentCarriesOnlyItsOwnGas(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	a := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent())
	b := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent())
	head, err := a.m.ExecModule.CurrentHeader(a.ctx)
	require.NoError(t, err)

	firstParams, firstIn := a.attrs(head, head.Time+2)
	a.preExec(firstIn, 0)
	first := a.sealBlock(firstParams, 1)
	a.adopt(first.Header())
	require.NoError(t, insertValidateAndUfc1By1(b.ctx, b.m.ExecModule, []*types.Block{first}))

	secondParams, secondIn := b.attrs(first.Header(), first.Time()+2)
	b.preExec(secondIn, 1, 2, 3)
	second := b.sealBlock(secondParams, 3)
	b.adopt(second.Header())
	_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{second})
	require.NoError(t, err)
	vr, err := validateChain(a.ctx, a.m.ExecModule, second)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)
	ur, err := a.m.ExecModule.UpdateForkChoice(a.ctx, second.Hash(), common.Hash{}, common.Hash{})
	require.NoError(t, err)
	t.Logf("fork choice to block 2: status=%v inProgress=%v", ur.Status, ur.UpdateInProgress)

	thirdParams, thirdIn := a.attrs(second.Header(), second.Time()+2)
	a.preExec(thirdIn)
	third := a.sealBlock(thirdParams, 0)
	require.Equal(t, second.Hash(), third.ParentHash())
	require.Zero(t, third.GasUsed(), "an empty block uses no gas")

	_, err = insertBlocks(b.ctx, b.m.ExecModule, []*types.Block{third})
	require.NoError(t, err)
	vr, err = validateChain(b.ctx, b.m.ExecModule, third)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)
}

// This node's sealed block lost with nothing open above it: the transactions of the next block are judged against the
// chain's block it executes on, so those the lost block held are still valid.
func TestARoundOnTheChainsBlockIsJudgedAgainstThatBlock(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []execmoduletester.Option
	}{
		{"txn ids allocated", nil},
		{"txn ids follow the parent", []execmoduletester.Option{execmoduletester.WithTxnIDsFollowParent()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			a := newOrphanHarnessFor(t, key, tc.opts...)
			b := newOrphanHarnessFor(t, key, tc.opts...)
			head, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)

			ownParams, ownIn := a.attrs(head, head.Time+2)
			a.preExec(ownIn, 0, 1)
			a.adopt(a.seal(ownParams, 2))

			theirs, theirsIn := b.attrs(head, head.Time+4)
			b.preExec(theirsIn)
			chosen := b.sealBlock(theirs, 0)
			b.adopt(chosen.Header())
			_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{chosen})
			require.NoError(t, err)
			a.adoptBlock(chosen)

			next, nextIn := a.attrs(chosen.Header(), chosen.Time()+2)
			a.preExec(nextIn, 0, 1, 2)
			sealed := a.sealBlock(next, 3)
			_, err = insertBlocks(b.ctx, b.m.ExecModule, []*types.Block{sealed})
			require.NoError(t, err)
			vr, err := validateChain(b.ctx, b.m.ExecModule, sealed)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)
		})
	}
}

// A pre-exec round is executing into the open block when the consensus layer moves to another parent: the state the
// round writes to is dropped only once the round is done.
func TestMovingToAnotherParentWaitsForARunningRound(t *testing.T) {
	for name, move := range map[string]func(*orphanHarness, *builder.Parameters) error{
		"assemble": func(h *orphanHarness, params *builder.Parameters) error {
			_, err := h.m.ExecModule.AssembleBlock(h.ctx, params)
			return err
		},
		"seal": func(h *orphanHarness, params *builder.Parameters) error {
			_, err := h.m.ExecModule.SealBlock(h.ctx, params, false)
			return err
		},
		"seal for a later slot": func(h *orphanHarness, params *builder.Parameters) error {
			params.Timestamp += 2
			_, err := h.m.ExecModule.SealBlock(h.ctx, params, false)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newOrphanHarness(t)
			head, err := h.m.ExecModule.CurrentHeader(h.ctx)
			require.NoError(t, err)
			firstParams, firstIn := h.attrs(head, head.Time+2)
			h.preExec(firstIn, 0)
			first := h.seal(firstParams, 1)
			h.adopt(first)
			_, openIn := h.attrs(first, first.Time+2)
			h.preExec(openIn, 1)

			params, _ := h.attrs(head, head.Time+4)
			if name == "seal for a later slot" {
				params, _ = h.attrs(first, first.Time+2)
			}
			release := h.m.ExecModule.HoldRoundLockForTest()
			done := make(chan error, 1)
			go func() { done <- move(h, params) }()
			time.Sleep(100 * time.Millisecond)
			_, number, live := h.m.ExecModule.ActivePreExecForTest()
			release()
			if err := <-done; err != nil {
				require.ErrorIs(t, err, execmodule.ErrParentStateNotHeld)
			}
			require.True(t, live && number == 2, "the open block's state outlives the round writing to it")
		})
	}
}

// This node's sealed block lost, its next block is open on the chain's block, and the slot moves on before it seals: the
// block is opened again on the chain's block.
func TestABlockReopenedForALaterSlotStaysOnTheChainsBlock(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	a := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent())
	b := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent())
	head, err := a.m.ExecModule.CurrentHeader(a.ctx)
	require.NoError(t, err)

	ownParams, ownIn := a.attrs(head, head.Time+2)
	a.preExec(ownIn, 0, 1)
	a.adopt(a.seal(ownParams, 2))

	theirs, theirsIn := b.attrs(head, head.Time+4)
	b.preExec(theirsIn)
	chosen := b.sealBlock(theirs, 0)
	b.adopt(chosen.Header())
	_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{chosen})
	require.NoError(t, err)
	a.adoptBlock(chosen)

	_, nextIn := a.attrs(chosen.Header(), chosen.Time()+2)
	a.preExec(nextIn, 0, 1, 2)
	later, _ := a.attrs(chosen.Header(), chosen.Time()+4)
	sealed := a.sealBlock(later, 3)
	require.Equal(t, chosen.Hash(), sealed.ParentHash())
	_, err = insertBlocks(b.ctx, b.m.ExecModule, []*types.Block{sealed})
	require.NoError(t, err)
	vr, err := validateChain(b.ctx, b.m.ExecModule, sealed)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)
}

// The fork choice jumps past the block validated last: the stages execute from the head, whatever this node sealed or
// validated above it.
func TestTheForkChoiceJumpsPastTheValidatedBlock(t *testing.T) {
	for _, tc := range []struct {
		name      string
		opts      []execmoduletester.Option
		ownSealed bool
		validated bool
		rounds    bool
		again     bool
	}{
		{"nothing above the head", nil, false, false, false, false},
		{"own block sealed above the head", nil, true, false, false, false},
		{"next block validated", nil, false, true, false, false},
		{"own block sealed and next block validated", nil, true, true, false, false},
		{"own block sealed and next block validated, parallel", []execmoduletester.Option{execmoduletester.WithExecWorkerCount(4)}, true, true, false, false},
		{"head chosen again after the validation", nil, false, true, false, true},
		{"rounds on the validated block", nil, false, true, true, false},
		{"rounds on the validated block, head chosen again", nil, true, true, true, true},
		{"the same, parallel", []execmoduletester.Option{execmoduletester.WithExecWorkerCount(4)}, true, true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			opts := append(tc.opts, execmoduletester.WithTxnIDsFollowParent())
			a := newOrphanHarnessFor(t, key, append(opts, execmoduletester.WithPreExecSealWait(50*time.Millisecond))...)
			b := newOrphanHarnessFor(t, key, opts...)
			parent, err := b.m.ExecModule.CurrentHeader(b.ctx)
			require.NoError(t, err)
			var chainBlocks []*types.Block
			nonce := uint64(0)
			for _, txs := range []int{3, 0, 2, 1} {
				params, in := b.attrs(parent, parent.Time+4)
				var nonces []uint64
				for range txs {
					nonces = append(nonces, nonce)
					nonce++
				}
				b.preExec(in, nonces...)
				block := b.sealBlock(params, txs)
				b.adopt(block.Header())
				chainBlocks = append(chainBlocks, block)
				parent = block.Header()
			}

			genesis, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)
			_, ownIn := a.attrs(genesis, genesis.Time+2)
			a.preExec(ownIn, 0, 1)
			_, err = insertBlocks(a.ctx, a.m.ExecModule, chainBlocks[:1])
			require.NoError(t, err)
			a.adoptBlock(chainBlocks[0])
			if tc.ownSealed {
				own, _ := a.attrs(chainBlocks[0].Header(), chainBlocks[0].Time()+2)
				a.seal(own, 0)
			}
			_, err = insertBlocks(a.ctx, a.m.ExecModule, chainBlocks[1:])
			require.NoError(t, err)
			if tc.validated {
				vr, verr := validateChain(a.ctx, a.m.ExecModule, chainBlocks[1])
				require.NoError(t, verr)
				require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)
			}
			if tc.rounds {
				_, onValidated := a.attrs(chainBlocks[1].Header(), chainBlocks[1].Time()+2)
				for range 5 {
					_, _, vr, rerr := a.m.ExecModule.PreExecuteFlashblock(a.ctx, onValidated, [][]byte{a.signTo(3, a.sender)})
					t.Logf("round on the validated block: %v %v", vr.ValidationStatus, rerr)
				}
			}
			if tc.again {
				ur, ferr := forkChoiceTo(a.ctx, a.m.ExecModule, chainBlocks[0].Header())
				require.NoError(t, ferr)
				require.Equal(t, execmodule.ExecutionStatusSuccess, ur.Status, ur.ValidationError)
				ask, _ := a.attrs(chainBlocks[0].Header(), chainBlocks[0].Time()+2)
				_, err = a.m.ExecModule.AssembleBlock(a.ctx, ask)
				require.NoError(t, err)
			}
			ur, err := forkChoiceTo(a.ctx, a.m.ExecModule, chainBlocks[3].Header())
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, ur.Status, ur.ValidationError)
			got, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)
			require.Equal(t, chainBlocks[3].Hash(), got.Hash())
		})
	}
}

// This node's own block is head; the chain's block at that height and the next are validated and the fork choice names
// only the second. The state it merges is the chain's, so the stages execute the blocks after it.
func TestAForkChoiceOverTwoValidatedBlocksReplacesThisNodesHead(t *testing.T) {
	for _, tc := range []struct {
		name    string
		opts    []execmoduletester.Option
		openOwn bool
		ownTxs  int
	}{
		{"own block held transactions", nil, false, 2},
		{"own block was empty", nil, false, 0},
		{"own block held transactions, next open on it", nil, true, 2},
		{"own block was empty, next open on it", nil, true, 0},
		{"next open on it, parallel", []execmoduletester.Option{execmoduletester.WithExecWorkerCount(4)}, true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			opts := append(tc.opts, execmoduletester.WithTxnIDsFollowParent())
			a := newOrphanHarnessFor(t, key, append(opts, execmoduletester.WithPreExecSealWait(50*time.Millisecond))...)
			b := newOrphanHarnessFor(t, key, opts...)
			parent, err := b.m.ExecModule.CurrentHeader(b.ctx)
			require.NoError(t, err)
			genesis := parent
			var chainBlocks []*types.Block
			nonce := uint64(0)
			for _, txs := range []int{0, 1, 3, 0, 2, 1} {
				params, in := b.attrs(parent, parent.Time+4)
				var nonces []uint64
				for range txs {
					nonces = append(nonces, nonce)
					nonce++
				}
				b.preExec(in, nonces...)
				block := b.sealBlock(params, txs)
				b.adopt(block.Header())
				chainBlocks = append(chainBlocks, block)
				parent = block.Header()
			}

			ownParams, ownIn := a.attrs(genesis, genesis.Time+2)
			var ownNonces []uint64
			for n := range tc.ownTxs {
				ownNonces = append(ownNonces, uint64(n))
			}
			a.preExec(ownIn, ownNonces...)
			own := a.seal(ownParams, tc.ownTxs)
			a.adopt(own)
			if tc.openOwn {
				_, nextIn := a.attrs(own, own.Time+2)
				a.preExec(nextIn, uint64(tc.ownTxs))
			}
			validate := func(block *types.Block) {
				t.Helper()
				_, ierr := insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{block})
				require.NoError(t, ierr)
				vr, verr := validateChain(a.ctx, a.m.ExecModule, block)
				require.NoError(t, verr)
				require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)
			}
			choose := func(block *types.Block) {
				t.Helper()
				ur, ferr := forkChoiceTo(a.ctx, a.m.ExecModule, block.Header())
				require.NoError(t, ferr)
				require.Equal(t, execmodule.ExecutionStatusSuccess, ur.Status, ur.ValidationError)
			}
			validate(chainBlocks[0])
			validate(chainBlocks[1])
			choose(chainBlocks[1])
			validate(chainBlocks[2])
			choose(chainBlocks[2])
			sealedOwn, _ := a.attrs(chainBlocks[2].Header(), chainBlocks[2].Time()+2)
			a.seal(sealedOwn, 0)
			validate(chainBlocks[3])
			_, err = insertBlocks(a.ctx, a.m.ExecModule, chainBlocks[4:])
			require.NoError(t, err)
			choose(chainBlocks[5])
		})
	}
}

// The round filter reads nonces through a block's state while others read through the same block: its short transaction
// must not become theirs.
func TestTheRoundFilterLeavesTheBlocksOverlayOnItsOwnTransaction(t *testing.T) {
	h := newOrphanHarness(t)
	head, err := h.m.ExecModule.CurrentHeader(h.ctx)
	require.NoError(t, err)
	_, in := h.attrs(head, head.Time+2)
	h.preExec(in, 0)
	require.NoError(t, h.m.ExecModule.ReadOpenOverlayAfterFilterForTest(h.ctx, in.Number, in.Parent, common.Address{0x77}))
}

// This node seals a height twice and makes the second its head; the chain keeps the first, this node builds the next
// block on it, and one fork choice names that next block. The state is then the chain's: the replaced head's writes are
// gone and the first block's are there.
func TestAForkChoiceToThisNodesBlockOnItsOrphanReplacesTheHead(t *testing.T) {
	for _, tc := range []struct {
		name    string
		opts    []execmoduletester.Option
		txs     int
		headTxs int
	}{
		{"empty blocks", nil, 0, 0},
		{"blocks with transactions", nil, 2, 0},
		{"blocks with transactions, parallel", []execmoduletester.Option{execmoduletester.WithExecWorkerCount(4)}, 2, 0},
		{"replacing a head that wrote state", nil, 2, 1},
		{"replacing a head that wrote state, parallel", []execmoduletester.Option{execmoduletester.WithExecWorkerCount(4)}, 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			opts := append(tc.opts, execmoduletester.WithTxnIDsFollowParent())
			a := newOrphanHarnessFor(t, key, append(opts, execmoduletester.WithPreExecSealWait(50*time.Millisecond))...)
			b := newOrphanHarnessFor(t, key, opts...)
			head, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)
			nonces := func(from, n int) (out []uint64) {
				for i := range n {
					out = append(out, uint64(from+i))
				}
				return out
			}

			headWrote := common.Address{0xee}
			kept, keptIn := a.attrs(head, head.Time+2)
			a.preExec(keptIn, nonces(0, tc.txs)...)
			first := a.sealBlock(kept, tc.txs)
			nextParams, nextIn := a.attrs(first.Header(), first.Time()+4)
			a.preExec(nextIn, nonces(tc.txs, tc.txs)...)
			next := a.sealBlock(nextParams, tc.txs)
			again, againIn := a.attrs(head, head.Time+4)
			_, err = a.m.ExecModule.AssembleBlock(a.ctx, again)
			require.NoError(t, err)
			a.preExecTo(againIn, headWrote, nonces(0, tc.headTxs)...)
			a.adopt(a.seal(again, tc.headTxs))

			_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{first})
			require.NoError(t, err)
			vr, err := validateChain(a.ctx, a.m.ExecModule, first)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)
			a.adoptBlock(next)

			require.NoError(t, insertValidateAndUfc1By1(b.ctx, b.m.ExecModule, []*types.Block{first, next}))
			parent := next.Header()
			nonce := 2 * tc.txs
			var chainBlocks []*types.Block
			for range 4 {
				params, in := b.attrs(parent, parent.Time+2)
				b.preExecTo(in, headWrote, nonces(nonce, tc.txs)...)
				block := b.sealBlock(params, tc.txs)
				b.adopt(block.Header())
				chainBlocks = append(chainBlocks, block)
				parent = block.Header()
				nonce += tc.txs
			}
			_, err = insertBlocks(a.ctx, a.m.ExecModule, chainBlocks)
			require.NoError(t, err)
			a.adoptBlock(chainBlocks[0])
			a.adoptBlock(chainBlocks[1])
			ur, err := forkChoiceTo(a.ctx, a.m.ExecModule, chainBlocks[3].Header())
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, ur.Status, ur.ValidationError)
		})
	}
}

// This node's sealed block is validated, which lends its state to validation, and the fork choice executes another
// branch through the stages: the state stays the frontier's to release.
func TestAForkChoiceThroughTheStagesLeavesTheLentBlockToTheFrontier(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	a := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent())
	b := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent())
	parent, err := b.m.ExecModule.CurrentHeader(b.ctx)
	require.NoError(t, err)
	ownParams, ownIn := a.attrs(parent, parent.Time+2)
	var chainBlocks []*types.Block
	for n := range uint64(3) {
		params, in := b.attrs(parent, parent.Time+4)
		b.preExec(in, n)
		block := b.sealBlock(params, 1)
		b.adopt(block.Header())
		chainBlocks = append(chainBlocks, block)
		parent = block.Header()
	}

	a.preExec(ownIn, 0, 1)
	own := a.sealBlock(ownParams, 2)
	_, err = insertBlocks(a.ctx, a.m.ExecModule, chainBlocks)
	require.NoError(t, err)
	vr, err := validateChain(a.ctx, a.m.ExecModule, own)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)
	ur, err := forkChoiceTo(a.ctx, a.m.ExecModule, chainBlocks[1].Header())
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, ur.Status, ur.ValidationError)
	hash, number, live := a.m.ExecModule.ActivePreExecForTest()
	require.True(t, number != 1 || live, "block %d %x is listed with its state closed", number, hash)
	a.adoptBlock(chainBlocks[2])
}

// A round whose parent is neither pre-executed here nor the state the database holds has no state to run on: the
// database is past the parent, or its commit has not landed.
func TestARoundWhoseParentIsNotTheDatabasesHeadIsRefused(t *testing.T) {
	h := newOrphanHarness(t)
	genesis, err := h.m.ExecModule.CurrentHeader(h.ctx)
	require.NoError(t, err)
	params, in := h.attrs(genesis, genesis.Time+2)
	h.preExec(in, 0)
	h.adopt(h.seal(params, 1))

	_, below := h.attrs(genesis, genesis.Time+4)
	_, _, _, err = h.m.ExecModule.PreExecuteFlashblock(h.ctx, below, [][]byte{h.signTo(1, h.sender)})
	require.ErrorIs(t, err, execmodule.ErrParentStateNotHeld)
	_, _, _, err = h.m.ExecModule.PreExecuteFlashblock(h.ctx, below, nil)
	require.ErrorIs(t, err, execmodule.ErrParentStateNotHeld, "an empty open has no state either")
}

// A committed block's newPayload has nothing to execute, so it is answered while a pre-exec round is running.
func TestANewPayloadOfACommittedBlockDoesNotWaitForARound(t *testing.T) {
	h := newOrphanHarness(t)
	head, err := h.m.ExecModule.CurrentHeader(h.ctx)
	require.NoError(t, err)
	params, in := h.attrs(head, head.Time+2)
	h.preExec(in, 0)
	block := h.sealBlock(params, 1)
	h.adopt(block.Header())

	release := h.m.ExecModule.HoldForkValidatorLockForTest()
	defer release()
	answered := make(chan error, 1)
	go func() {
		_, err := h.m.ExecModule.ValidateChain(h.ctx, block)
		answered <- err
	}()
	select {
	case err := <-answered:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("newPayload waited for the round")
	}
}

// The chain moves from this node's block to its replacement and back: the next builder's block on it executes on its state.
func TestAnotherBuildersBlockOnABlockTheChainReturnedToIsValid(t *testing.T) {
	for _, tc := range []struct {
		name    string
		opts    []execmoduletester.Option
		headTxs int
	}{
		{"empty replacement", nil, 0},
		{"replacement with a transaction", nil, 1},
		{"empty replacement, parallel", []execmoduletester.Option{execmoduletester.WithExecWorkerCount(4)}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			opts := append(tc.opts, execmoduletester.WithTxnIDsFollowParent())
			a := newOrphanHarnessFor(t, key, opts...)
			b := newOrphanHarnessFor(t, key, opts...)
			head, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)

			kept, keptIn := a.attrs(head, head.Time+2)
			a.preExec(keptIn, 0, 1)
			first := a.sealBlock(kept, 2)
			again, againIn := a.attrs(head, head.Time+4)
			_, err = a.m.ExecModule.AssembleBlock(a.ctx, again)
			require.NoError(t, err)
			a.preExecTo(againIn, common.Address{0xee}, []uint64{0}[:tc.headTxs]...)
			replacement := a.sealBlock(again, tc.headTxs)
			a.adoptBlock(first)
			a.adoptBlock(replacement)
			a.adoptBlock(first)

			require.NoError(t, insertValidateAndUfc1By1(b.ctx, b.m.ExecModule, []*types.Block{first}))
			params, in := b.attrs(first.Header(), first.Time()+4)
			b.preExecTo(in, common.Address{0xee}, 2, 3)
			next := b.sealBlock(params, 2)
			_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{next})
			require.NoError(t, err)
			a.adoptBlock(next)
		})
	}
}

// Another builder's block on this node's orphan arrives while a replacement is the head: the orphan executes under it.
func TestAnotherBuildersBlockOnThisNodesOrphanIsValid(t *testing.T) {
	for _, tc := range []struct {
		name    string
		opts    []execmoduletester.Option
		headTxs int
	}{
		{"empty replacement", nil, 0},
		{"replacement with a transaction", nil, 1},
		{"replacement with a transaction, parallel", []execmoduletester.Option{execmoduletester.WithExecWorkerCount(4)}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			opts := append(tc.opts, execmoduletester.WithTxnIDsFollowParent())
			a := newOrphanHarnessFor(t, key, opts...)
			b := newOrphanHarnessFor(t, key, opts...)
			head, err := a.m.ExecModule.CurrentHeader(a.ctx)
			require.NoError(t, err)

			kept, keptIn := a.attrs(head, head.Time+2)
			a.preExec(keptIn, 0, 1)
			first := a.sealBlock(kept, 2)
			again, againIn := a.attrs(head, head.Time+4)
			_, err = a.m.ExecModule.AssembleBlock(a.ctx, again)
			require.NoError(t, err)
			a.preExecTo(againIn, common.Address{0xee}, []uint64{0}[:tc.headTxs]...)
			a.adoptBlock(a.sealBlock(again, tc.headTxs))

			require.NoError(t, insertValidateAndUfc1By1(b.ctx, b.m.ExecModule, []*types.Block{first}))
			params, in := b.attrs(first.Header(), first.Time()+4)
			b.preExecTo(in, common.Address{0xee}, 2, 3)
			next := b.sealBlock(params, 2)
			_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{first, next})
			require.NoError(t, err)
			vr, err := validateChain(a.ctx, a.m.ExecModule, first)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)
			a.adoptBlock(next)
		})
	}
}

// A sibling shares the txn ids of the block it competes with, and the chain keeps its own block's transactions.
func TestALateSiblingLeavesTheChainsTransactionsInPlace(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	a := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent())
	b := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent())
	c := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent())
	head, err := a.m.ExecModule.CurrentHeader(a.ctx)
	require.NoError(t, err)

	params, in := b.attrs(head, head.Time+2)
	b.preExec(in, 0, 1)
	chosen := b.sealBlock(params, 2)
	b.adoptBlock(chosen)
	nextParams, nextIn := b.attrs(chosen.Header(), chosen.Time()+2)
	b.preExec(nextIn, 2, 3)
	next := b.sealBlock(nextParams, 2)
	params, in = c.attrs(head, head.Time+4)
	c.preExecTo(in, common.Address{0xee}, 0, 1, 2, 3)
	late := c.sealBlock(params, 4)

	require.NoError(t, insertValidateAndUfc1By1(a.ctx, a.m.ExecModule, []*types.Block{chosen}))
	_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{late})
	require.NoError(t, err)
	vr, err := validateChain(a.ctx, a.m.ExecModule, late)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)
	require.NoError(t, insertValidateAndUfc1By1(a.ctx, a.m.ExecModule, []*types.Block{next}))

	for _, want := range []*types.Block{chosen, next} {
		hash, number := want.Hash(), want.NumberU64()
		body, err := a.m.ExecModule.GetBody(a.ctx, &hash, &number)
		require.NoError(t, err)
		require.Equal(t, want.RawBody().Transactions, body.Transactions, "block %d", number)
	}
}

// A live parent reads the rest of its state from the database, which must be at a block of its own chain.
func TestARoundOnALiveParentIsRefusedOverItsSiblingsState(t *testing.T) {
	h := newOrphanHarness(t)
	head, err := h.m.ExecModule.CurrentHeader(h.ctx)
	require.NoError(t, err)
	kept, keptIn := h.attrs(head, head.Time+2)
	h.preExec(keptIn, 0)
	first := h.sealBlock(kept, 1)
	_, nextIn := h.attrs(first.Header(), first.Time()+4)
	h.preExec(nextIn, 1)
	again, againIn := h.attrs(head, head.Time+4)
	_, err = h.m.ExecModule.AssembleBlock(h.ctx, again)
	require.NoError(t, err)
	h.preExecTo(againIn, common.Address{0xee}, 0)
	h.adoptBlock(h.sealBlock(again, 1))

	_, _, _, err = h.m.ExecModule.PreExecuteFlashblock(h.ctx, nextIn, [][]byte{h.signTo(1, h.sender)})
	require.ErrorIs(t, err, execmodule.ErrParentStateNotHeld)
}

// Blocks this node sealed ahead of its head become canonical one by one; none of them is asked to hold the head's safe
// and finalized blocks, which may be above it.
func TestAForkChoiceOverSealedBlocksWithASafeBlockAmongThem(t *testing.T) {
	h := newOrphanHarnessFor(t, mustKey(t, chainFailingKeys[0]), execmoduletester.WithTxnIDsFollowParent())
	parent, err := h.m.ExecModule.CurrentHeader(h.ctx)
	require.NoError(t, err)
	var blocks []*types.Block
	for n := range uint64(4) {
		params, in := h.attrs(parent, parent.Time+2)
		h.preExec(in, n)
		block := h.sealBlock(params, 1)
		blocks = append(blocks, block)
		parent = block.Header()
	}
	for _, block := range blocks {
		vr, err := validateChain(h.ctx, h.m.ExecModule, block)
		require.NoError(t, err)
		require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)
	}

	ur, err := retryBusy(h.ctx, func() (execmodule.ForkChoiceResult, bool, error) {
		r, err := h.m.ExecModule.UpdateForkChoice(h.ctx, blocks[3].Hash(), blocks[2].Hash(), blocks[1].Hash())
		return r, r.Status == execmodule.ExecutionStatusBusy, err
	})
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, ur.Status, ur.ValidationError)
}

// A block this node seals while the fork choice makes an earlier one canonical is not taken for an indexed ancestor.
func TestABlockSealedDuringTheForkChoiceBelowItDoesNotGapTheChain(t *testing.T) {
	var sealNext func()
	key := mustKey(t, chainFailingKeys[0])
	a := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent(),
		execmoduletester.WithStateTransitionObserver(func(_ context.Context, point execmodule.StateTransitionPoint) {
			if point == execmodule.StateTransitionCommitComplete && sealNext != nil {
				seal := sealNext
				sealNext = nil
				seal()
			}
		}))
	b := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent())
	parent, err := a.m.ExecModule.CurrentHeader(a.ctx)
	require.NoError(t, err)
	params, in := a.attrs(parent, parent.Time+2)
	a.preExec(in, 0)
	first := a.sealBlock(params, 1)
	nextParams, nextIn := a.attrs(first.Header(), first.Time()+2)
	a.preExec(nextIn, 1)

	build := func(on *types.Header, nonce uint64) *types.Block {
		params, in := b.attrs(on, on.Time+2)
		b.preExec(in, nonce)
		block := b.sealBlock(params, 1)
		b.adoptBlock(block)
		return block
	}
	require.Equal(t, first.Hash(), build(parent, 0).Hash())
	second := build(first.Header(), 1)
	third := build(second.Header(), 2)
	_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{first, second, third})
	require.NoError(t, err)
	sealNext = func() { _, _ = a.m.ExecModule.SealBlock(a.ctx, nextParams, false) }

	ur, err := forkChoiceTo(a.ctx, a.m.ExecModule, third.Header())
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, ur.Status, ur.ValidationError)
}

// sealsAsked seals the requested block when its payload is waited for, as a driver that began sealing at the request, and
// has no waiter for it after that.
type sealsAsked struct {
	noopAssembler
	h      *orphanHarness
	sealed bool
}

func (s *sealsAsked) GetAssembledBlock(ctx context.Context, params *builder.Parameters) error {
	if s.sealed {
		return errors.New("no waiter")
	}
	_, err := s.h.m.ExecModule.SealBlock(ctx, params, false)
	s.sealed = err == nil
	return err
}

// The head moves to a block that arrived late while a payload is being built on the one before: the payload is served.
func TestAPayloadRequestedBeforeTheHeadMovedIsServed(t *testing.T) {
	key := mustKey(t, chainFailingKeys[0])
	a := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent(), execmoduletester.WithPreExecSealWait(500*time.Millisecond))
	b := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent())
	parent, err := a.m.ExecModule.CurrentHeader(a.ctx)
	require.NoError(t, err)
	params, in := b.attrs(parent, parent.Time+2)
	b.preExecTo(in, common.Address{0xee}, 0)
	late := b.sealBlock(params, 1)

	a.m.ExecModule.SetBlockAssembler(&sealsAsked{h: a})
	ask, askIn := a.attrs(parent, parent.Time+4)
	asked, err := a.m.ExecModule.AssembleBlock(a.ctx, ask)
	require.NoError(t, err)
	a.preExec(askIn, 0)
	_, err = insertBlocks(a.ctx, a.m.ExecModule, []*types.Block{late})
	require.NoError(t, err)
	a.adoptBlock(late)

	got := a.getPayload(asked.PayloadID)
	require.NotNil(t, got, "the payload is served")
	require.Equal(t, parent.Hash(), got.ParentHash)
	require.Equal(t, uint64(21_000), got.GasUsed)
}

// Rounds run while newPayload unwinds to a sibling's parent: the unwind is validation's and leaves the open block alone.
func TestRoundsAreLeftAloneByAValidationsUnwind(t *testing.T) {
	key := mustKey(t, chainFailingKeys[0])
	a := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent(), execmoduletester.WithPreExecSealWait(time.Millisecond))
	b := newOrphanHarnessFor(t, key, execmoduletester.WithTxnIDsFollowParent())
	genesis, err := a.m.ExecModule.CurrentHeader(a.ctx)
	require.NoError(t, err)
	const siblings = 40
	var sib []*types.Block
	for n := range uint64(siblings) {
		params, in := b.attrs(genesis, genesis.Time+4+2*n)
		_, err = b.m.ExecModule.AssembleBlock(b.ctx, params)
		require.NoError(t, err)
		b.preExec(in)
		sib = append(sib, b.sealBlock(params, 0))
	}
	params, in := a.attrs(genesis, genesis.Time+2)
	a.preExec(in, 0)
	a.adoptBlock(a.sealBlock(params, 1))
	head, err := a.m.ExecModule.CurrentHeader(a.ctx)
	require.NoError(t, err)
	_, err = insertBlocks(a.ctx, a.m.ExecModule, sib)
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() {
		for _, block := range sib {
			if vr, err := validateChain(a.ctx, a.m.ExecModule, block); err != nil || vr.ValidationStatus != execmodule.ExecutionStatusSuccess {
				done <- fmt.Errorf("newPayload %x: %v %s %w", block.Hash(), vr.ValidationStatus, vr.ValidationError, err)
				return
			}
		}
		done <- nil
	}()
	next, nextIn := a.attrs(head, head.Time+2)
	nonce := uint64(1)
	for running := true; running; {
		_, _, vr, err := a.m.ExecModule.PreExecuteFlashblock(a.ctx, nextIn, [][]byte{a.signTo(nonce, a.sender)})
		require.NoError(t, err)
		if vr.ValidationStatus == execmodule.ExecutionStatusBusy {
			continue
		}
		require.Equal(t, execmodule.ExecutionStatusSuccess, vr.ValidationStatus, vr.ValidationError)
		nonce++
		select {
		case err := <-done:
			require.NoError(t, err)
			running = false
		default:
		}
	}
	a.sealBlock(next, int(nonce-1))
}
