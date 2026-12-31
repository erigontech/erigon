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

package stagedsync

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/v3/pbt"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/commitmenttest"
	"github.com/erigontech/erigon/internal/commitmenttest/commitmentflags"
)

// TestShouldComputeOnRequest_GenesisFirstBatch is the regression test for
// the batch-mode genesis-commitment bug:
//
// In BatchCommitments mode the calculator only computes on
// commitComputeRequest. The very first batch of an exec3 cycle that runs
// only the genesis block produces lastBlockResult.BlockNum=0. The dedup
// check used to be `lastBlockResult.BlockNum > lastComputedBlock`, which
// for the (very common) initial state lastComputedBlock=0 evaluates to
// `0 > 0 == false`. So the calculator silently skipped computing and
// publishing — leaving the genesis commitment unwritten to sd. The next
// exec3 cycle's SeekCommitment then fell back to stage progress, treated
// blockNum=0 as "no progress" (mirror of bug 2), re-executed genesis,
// and produced a wrong trie root for block 1.
//
// The fix introduces hasComputed so the predicate can distinguish "never
// computed" from "computed block 0".
func TestShouldComputeOnRequest_GenesisFirstBatch(t *testing.T) {
	cc := &commitmentCalculator{
		lastBlockResult:   &blockResult{BlockNum: 0},
		lastComputedBlock: 0,
		hasComputed:       false,
	}
	assert.True(t, cc.shouldComputeOnRequest(),
		"first batch covering only genesis (block 0) MUST compute, "+
			"otherwise the genesis commitment is never written to sd "+
			"and the next exec3 cycle's SeekCommitment will fall back "+
			"to stage progress and re-execute genesis")
}

// TestShouldComputeOnRequest_AlreadyComputedSameBlock verifies the dedup:
// after computing block 0, a subsequent commitComputeRequest with no
// new block boundary should NOT recompute.
func TestShouldComputeOnRequest_AlreadyComputedSameBlock(t *testing.T) {
	cc := &commitmentCalculator{
		lastBlockResult:   &blockResult{BlockNum: 0},
		lastComputedBlock: 0,
		hasComputed:       true,
	}
	assert.False(t, cc.shouldComputeOnRequest(),
		"no new block boundary since last compute — skip and publish empty")
}

// TestShouldComputeOnRequest_AdvancedBlock verifies the normal case:
// a new block arrived since the last compute, recompute.
func TestShouldComputeOnRequest_AdvancedBlock(t *testing.T) {
	cc := &commitmentCalculator{
		lastBlockResult:   &blockResult{BlockNum: 5},
		lastComputedBlock: 3,
		hasComputed:       true,
	}
	assert.True(t, cc.shouldComputeOnRequest(),
		"new block boundary advanced past the last compute — recompute")
}

// TestShouldComputeOnRequest_NoBlockResult verifies that with no
// blockResult yet (the calculator was woken before any block landed),
// we publish the empty result instead of computing against nothing.
func TestShouldComputeOnRequest_NoBlockResult(t *testing.T) {
	cc := &commitmentCalculator{
		lastBlockResult:   nil,
		lastComputedBlock: 0,
		hasComputed:       false,
	}
	assert.False(t, cc.shouldComputeOnRequest(),
		"no blockResult to compute against — publish empty so drainBeforeExit unblocks")
}

// TestShouldComputeOnRequest_BlockZeroAfterAdvance verifies that even if
// some downstream code re-sends a stale block-0 result, the dedup still
// fires because we already advanced past it.
func TestShouldComputeOnRequest_BlockZeroAfterAdvance(t *testing.T) {
	cc := &commitmentCalculator{
		lastBlockResult:   &blockResult{BlockNum: 0},
		lastComputedBlock: 5,
		hasComputed:       true,
	}
	assert.False(t, cc.shouldComputeOnRequest(),
		"stale block 0 result while we've already computed block 5 — skip")
}

func TestAsOfStateReaderDoesNotOwnBranchesByDefault(t *testing.T) {
	require.False(t, (&asOfStateReader{}).OwnsBranches())
}

// TestHandleBlockRequest_EmptyBALFallsToIncremental pins the empty-BAL gate.
// A genuine empty BAL (0xc0) decodes to a non-nil empty slice, so a nil check
// alone selects BAL-driven mode and computes zero changes → parent root →
// spurious wrong-trie-root. Mode selection must gate on len(bal) > 0.
func TestHandleBlockRequest_EmptyBALFallsToIncremental(t *testing.T) {
	defer func(prev bool) { dbg.BALDrivenCommitment = prev }(dbg.BALDrivenCommitment)
	defer func(prev bool) { dbg.IgnoreBAL = prev }(dbg.IgnoreBAL)
	dbg.BALDrivenCommitment = true
	dbg.IgnoreBAL = false

	cc := &commitmentCalculator{
		pending:       map[uint64]*pendingBlock{},
		computedAhead: map[uint64]bool{},
		balRoots:      map[uint64][]byte{},
		// Not the batch's first block and no blockResult seen yet, so the
		// compute-ahead gate is shut — maybeComputeAhead returns before touching
		// the (nil) doms/updates, isolating the mode-selection under test.
		hasFirstBlock:      true,
		firstBlockNum:      100,
		hasSeenBlockResult: false,
	}

	emptyBAL := make(types.BlockAccessList, 0)
	require.NotNil(t, emptyBAL, "empty BAL must be non-nil to exercise the gate")

	cc.handleBlockRequest(context.Background(), &blockRequest{blockNum: 5, bal: emptyBAL})

	pb, ok := cc.pending[5]
	require.True(t, ok, "block request must be recorded")
	assert.Equal(t, calcModeIncremental, pb.mode,
		"an empty (non-nil) BAL declares no changes and must fall to "+
			"incremental mode; computing it ahead would compute the parent root and "+
			"fail an otherwise-valid block with ErrWrongTrieRoot")
}

// One block without a BAL ends compute-ahead for the whole batch: the chain stays
// anchored at the last block that advanced the commitment domain, so every later
// block reads a stale baseline and stays on the incremental path.
func TestContiguityGuard_ChainNeverRecovers(t *testing.T) {
	defer func(prev bool) { dbg.BALDrivenCommitment = prev }(dbg.BALDrivenCommitment)
	defer func(prev bool) { dbg.IgnoreBAL = prev }(dbg.IgnoreBAL)
	dbg.BALDrivenCommitment = true
	dbg.IgnoreBAL = false

	ctx := context.Background()
	cc := &commitmentCalculator{
		signalCtx:     ctx,
		pending:       map[uint64]*pendingBlock{},
		computedAhead: map[uint64]bool{},
		balRoots:      map[uint64][]byte{},
		hasFirstBlock: true,
		firstBlockNum: 5,
		perBlockFrom:  1 << 62,
		// Block 5 computed ahead, block 6 had no BAL and never advanced the domain.
		hasComputed:        true,
		lastComputedBlock:  5,
		hasSeenBlockResult: true,
	}

	for n := uint64(7); n <= 12; n++ {
		cc.lastBlockResultSeen = n - 1 // gate open: only the contiguity guard may reject
		cc.pending[n] = &pendingBlock{
			req:  &blockRequest{blockNum: n, bal: make(types.BlockAccessList, 1)},
			mode: calcModeBALDriven,
		}
		cc.maybeComputeAhead(ctx, n)
		assert.False(t, cc.computedAhead[n], "block %d must not compute ahead across the gap at block 6", n)
	}
	assert.Equal(t, uint64(5), cc.lastComputedBlock, "the chain must stay anchored at block 5")
}

// TestComputeAheadCap_StopsComputeAhead pins the orphan guard: once the shared
// executor context carries a stopCause, the calculator must not compute any
// block ahead past the coalesce block M — otherwise commitment would advance
// past the state exec stops at. The signal is read from the context cause, not
// a shared flag.
func TestComputeAheadCap_StopsComputeAhead(t *testing.T) {
	defer func(prev bool) { dbg.BALDrivenCommitment = prev }(dbg.BALDrivenCommitment)
	dbg.BALDrivenCommitment = true

	signalCtx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	cc := &commitmentCalculator{
		signalCtx: signalCtx,
		pending: map[uint64]*pendingBlock{
			5: {req: &blockRequest{blockNum: 5, bal: make(types.BlockAccessList, 1)}, mode: calcModeBALDriven},
		},
		computedAhead: map[uint64]bool{},
		balRoots:      map[uint64][]byte{},
		hasFirstBlock: true,
		firstBlockNum: 5, // gate open for block 5 without a prior blockResult
	}

	// Coalesce block M=4: block 5 is past M and must not compute ahead.
	cancel(&stopCause{block: 4, kind: stopMoreWork})
	cc.maybeComputeAhead(context.Background(), 5) // must return before computeBlockFromBAL

	assert.False(t, cc.computedAhead[5], "a compute-ahead past the coalesce block M must not run")
}

func TestComputeAheadCap_StopsOperationalWindDown(t *testing.T) {
	defer func(prev bool) { dbg.BALDrivenCommitment = prev }(dbg.BALDrivenCommitment)
	dbg.BALDrivenCommitment = true

	signalCtx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	cause := errors.New("commitment lazy-load failed")
	pe := &parallelExecutor{cancelExecLoop: cancel}
	pe.cancelOperational(4, cause)

	sc, ok := stopCauseOf(signalCtx)
	require.True(t, ok, "operational cancellation must publish its block boundary")
	require.Equal(t, uint64(4), sc.block)
	require.Equal(t, stopOperational, sc.kind)
	require.Same(t, cause, sc.err)

	cc := &commitmentCalculator{
		signalCtx: signalCtx,
		pending: map[uint64]*pendingBlock{
			5: {req: &blockRequest{blockNum: 5, bal: make(types.BlockAccessList, 1)}, mode: calcModeBALDriven},
		},
		computedAhead: map[uint64]bool{},
		balRoots:      map[uint64][]byte{},
		hasFirstBlock: true,
		firstBlockNum: 5,
		perBlockFrom:  100,
	}

	cc.maybeComputeAhead(context.Background(), 5)
	assert.False(t, cc.computedAhead[5], "failure wind-down must not compute ahead past its block")
}

func TestHandOffUpdatesRotatesTwoBuffers(t *testing.T) {
	first := commitment.NewUpdates(commitment.ModeParallel, t.TempDir(), commitment.KeyToHexNibbleHash)
	second := commitment.NewUpdates(commitment.ModeParallel, t.TempDir(), commitment.KeyToHexNibbleHash)
	cc := &commitmentCalculator{updates: first, spare: second}

	touch := func(u *commitment.Updates, addr byte) {
		u.TouchPlainKey(string(bytes.Repeat([]byte{addr}, 20)), nil, u.TouchAccount)
	}

	touch(cc.updates, 1)
	handed := cc.handOffUpdates()
	require.Same(t, first, handed, "the filled buffer must be the one handed off")
	require.NotZero(t, handed.Size(), "the handed-off buffer must keep the updates it will be folded from")
	require.Same(t, second, cc.updates, "the spare must rotate in")
	require.Zero(t, cc.updates.Size(), "the rotated-in buffer must be empty")

	touch(cc.updates, 2)
	handed = cc.handOffUpdates()
	require.Same(t, second, handed)
	require.NotZero(t, handed.Size(), "the handed-off buffer must keep the updates it will be folded from")
	require.Same(t, first, cc.updates, "rotation must reuse the first buffer, not allocate")
	require.Zero(t, cc.updates.Size(), "the reused buffer must be reset before refilling")
}

func foldTestBAL(t *testing.T, cc *commitmentCalculator, target commitTarget, changes types.BlockAccessList) dualCommitmentResult {
	t.Helper()
	req := &blockRequest{blockNum: target.blockNum, blockHash: target.blockHash, firstTxNum: target.lastTxNum, lastTxNum: target.lastTxNum, bal: changes}
	vm := state.NewVersionMap(changes)
	vm.SetBaseTxNum(req.firstTxNum)
	result, flush, err := cc.computeRootFromBAL(t.Context(), req, vm, cc.asOfReader.dr.StateReaderAt(req.firstTxNum), -1, math.MaxUint32, target)
	require.NoError(t, err)
	if flush != nil {
		require.NoError(t, flush())
	}
	return result
}

func nonceBAL(address common.Address, nonce uint64) types.BlockAccessList {
	return types.BlockAccessList{{Address: address, NonceChanges: []*types.NonceChange{{Index: 0, Value: nonce}}}}
}

func TestCommitmentCalculatorDualFold(t *testing.T) {
	for _, shadow := range []kv.Domain{kv.CommitmentDomain, kv.CommitmentBinDomain} {
		t.Run(shadow.String(), func(t *testing.T) {
			db, tx, doms := dualCalculatorTest(t)
			cc, _ := newAheadCalculator(t, doms, db, math.MaxUint64)
			key := commitment.KeyCommitmentState
			if shadow == kv.CommitmentDomain {
				activation := uint64(0)
				cc.chainConfig.BinaryTrieTime = &activation
				key = commitment.KeyCommitmentV3State
			}
			address := common.Address{0x11}
			target := commitTarget{blockNum: 1, blockHash: common.Hash{1}, lastTxNum: 1, blockTime: 1}
			result := foldTestBAL(t, cc, target, nonceBAL(address, 1))
			require.NotEmpty(t, result.canonicalRoot)
			require.NotEmpty(t, result.shadowRoot)
			_, _, ok := doms.GetLatestFromMemory(shadow, key)
			require.True(t, ok)
			stateBlob, _, ok := doms.GetLatestFromMemory(kv.CommitmentBinDomain, commitment.KeyCommitmentState)
			require.True(t, ok)
			require.NoError(t, commitmenttest.ValidateEngineStateBlob(stateBlob))
			single, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithHexCommitmentOnly())
			require.NoError(t, err)
			t.Cleanup(single.Close)
			account := accounts.Account{Nonce: 1, CodeHash: accounts.EmptyCodeHash}
			require.NoError(t, single.DomainPut(kv.AccountsDomain, tx, address[:], accounts.SerialiseV3(&account), 1, nil))
			want, err := single.ComputeCommitment(t.Context(), tx, false, 1, 1, "test", nil)
			require.NoError(t, err)
			if shadow == kv.CommitmentDomain {
				require.Equal(t, want, result.shadowRoot)
			} else {
				require.Equal(t, want, result.canonicalRoot)
			}
			require.NoError(t, doms.Flush(t.Context(), tx))
			assertPBinEngineIdentity(t, tx)
		})
	}
}

func TestCommitmentCalculatorBALComputeAheadDualFold(t *testing.T) {
	testCommitmentCalculatorBALDualFold(t, nil, false)
}

func TestCommitmentCalculatorBALHexOnlySkipsBinaryFeed(t *testing.T) {
	commitmentflags.Restore(t)
	statecfg.ExperimentalBinCommitment = false
	statecfg.ExperimentalHexBinCommitment = false
	statecfg.ExperimentalCommitmentV3 = false
	db, tx, doms := setupStepTest(t)
	cc, _ := newAheadCalculator(t, doms, db, math.MaxUint64)
	require.Nil(t, cc.binFeed)
	key := common.Address{2}
	result := foldTestBAL(t, cc, commitTarget{blockNum: 1, blockHash: common.Hash{2}, lastTxNum: 1}, types.BlockAccessList{{
		Address: key,
		StorageChanges: []types.SlotChanges{
			{Slot: accounts.InternKey(common.Hash{1}), Changes: []*types.StorageChange{{Index: 0, Value: *uint256.NewInt(1)}}},
			{Slot: accounts.InternKey(common.Hash{2}), Changes: []*types.StorageChange{{Index: 0, Value: *uint256.NewInt(2)}}},
			{Slot: accounts.InternKey(common.Hash{3}), Changes: []*types.StorageChange{{Index: 0, Value: *uint256.NewInt(3)}}},
		},
	}})
	require.NotEmpty(t, result.canonicalRoot)
	require.Nil(t, result.shadowRoot)
	require.Nil(t, cc.binFeed)

	reference, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithHexCommitmentOnly())
	require.NoError(t, err)
	t.Cleanup(reference.Close)
	for i := byte(1); i <= 3; i++ {
		slot := common.Hash{i}
		storageKey := append(append([]byte{}, key[:]...), slot[:]...)
		require.NoError(t, reference.DomainPut(kv.StorageDomain, tx, storageKey, []byte{i}, 1, nil))
	}
	want, err := reference.ComputeCommitment(t.Context(), tx, false, 1, 1, "test", nil)
	require.NoError(t, err)
	require.Equal(t, want, result.canonicalRoot)
}

func TestCommitmentCalculatorBALDualFoldWithCode(t *testing.T) {
	testCommitmentCalculatorBALDualFold(t, []byte{0x60, 0x00}, false)
}

func TestCommitmentCalculatorBALDualFoldWithStorage(t *testing.T) {
	testCommitmentCalculatorBALDualFold(t, nil, true)
}

func testCommitmentCalculatorBALDualFold(t *testing.T, code []byte, withStorage bool) {
	t.Helper()
	db, tx, doms := dualCalculatorTest(t)
	cc, _ := newAheadCalculator(t, doms, db, math.MaxUint64)
	key := accounts.InternAddress(common.Address{2})
	keyBytes := key.Value()
	changes := types.AccountChanges{Address: key.Value(), NonceChanges: []*types.NonceChange{{Index: 0, Value: 2}}}
	if code != nil {
		changes.CodeChanges = []*types.CodeChange{{Index: 0, Bytecode: code}}
	}
	storageKey := accounts.InternKey(common.Hash{1})
	if withStorage {
		changes.StorageChanges = []types.SlotChanges{{Slot: storageKey, Changes: []*types.StorageChange{{Index: 0, Value: *uint256.NewInt(7)}}}}
	}
	result := foldTestBAL(t, cc, commitTarget{blockNum: 1, blockHash: common.Hash{2}, lastTxNum: 1}, types.BlockAccessList{changes})
	require.NotEmpty(t, result.shadowRoot)

	reference, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithCommitmentDomain(kv.CommitmentBinDomain), execctx.WithoutCommitmentSeek())
	require.NoError(t, err)
	t.Cleanup(reference.Close)
	account := accounts.Account{Nonce: 2, CodeHash: accounts.InternCodeHash(empty.CodeHash)}
	if code != nil {
		account.CodeHash = accounts.NewCode(code).Hash
		require.NoError(t, reference.DomainPut(kv.CodeDomain, tx, keyBytes[:], code, 1, nil))
	}
	require.NoError(t, reference.DomainPut(kv.AccountsDomain, tx, keyBytes[:], accounts.SerialiseV3(&account), 1, nil))
	if withStorage {
		slot := storageKey.Value()
		composite := append(bytes.Clone(keyBytes[:]), slot[:]...)
		require.NoError(t, reference.DomainPut(kv.StorageDomain, tx, composite, []byte{7}, 1, nil))
	}
	wantBin, err := reference.ComputeCommitment(t.Context(), tx, false, 1, 1, "test", nil)
	require.NoError(t, err)
	require.Equal(t, wantBin, result.shadowRoot)
	hexRoot, err := doms.GetCommitmentCtxForDomain(kv.CommitmentDomain).Trie().RootHash()
	require.NoError(t, err)
	binRoot, err := doms.GetCommitmentCtxForDomain(kv.CommitmentBinDomain).Trie().RootHash()
	require.NoError(t, err)
	require.Equal(t, hexRoot, result.canonicalRoot)
	require.NotEqual(t, hexRoot, binRoot)
	stateBlob, _, ok := doms.GetLatestFromMemory(kv.CommitmentBinDomain, commitment.KeyCommitmentState)
	require.True(t, ok)
	require.NoError(t, commitmenttest.ValidateEngineStateBlob(stateBlob))
}

func TestCommitmentCalculatorComputeDualMainline(t *testing.T) {
	db, tx, doms := dualCalculatorTest(t)
	cc, out := newAheadCalculator(t, doms, db, math.MaxUint64)
	addr := accounts.InternAddress(common.Address{3})
	plainKey := addr.Value()
	account := accounts.Account{Nonce: 3, CodeHash: accounts.InternCodeHash(empty.CodeHash)}
	require.NoError(t, doms.DomainPut(kv.AccountsDomain, tx, plainKey[:], accounts.SerialiseV3(&account), 1, nil))
	cc.handleMessage(t.Context(), recordTx(newRawViewVM(1), 1, common.Hash{3}, 1, &chain.Rules{}, nonceBalanceWrites(addr, 3, uint256.Int{})))
	cc.compute(t.Context(), commitTarget{blockNum: 1, blockHash: common.Hash{3}, lastTxNum: 1}, computeMode{})
	require.Empty(t, out)
	_, _, ok := doms.GetLatestFromMemory(kv.CommitmentBinDomain, commitment.KeyCommitmentState)
	require.True(t, ok)
	hexRoot, err := doms.GetCommitmentCtxForDomain(kv.CommitmentDomain).Trie().RootHash()
	require.NoError(t, err)
	binRoot, err := doms.GetCommitmentCtxForDomain(kv.CommitmentBinDomain).Trie().RootHash()
	require.NoError(t, err)
	require.NotEqual(t, empty.RootHash[:], hexRoot, "the hex arm folded no update")
	require.NotEqual(t, make([]byte, 32), binRoot, "the bin arm folded no update")
	require.NotEqual(t, hexRoot, binRoot)
	stateBlob, _, ok := doms.GetLatestFromMemory(kv.CommitmentBinDomain, commitment.KeyCommitmentState)
	require.True(t, ok)
	require.NoError(t, commitmenttest.ValidateEngineStateBlob(stateBlob))
}

func TestCommitmentCalculatorCanonicalArmFollowsBlockTime(t *testing.T) {
	activation := uint64(10)
	cc := &commitmentCalculator{chainConfig: &chain.Config{BinaryTrieTime: &activation}}

	require.Equal(t, kv.CommitmentDomain, cc.canonicalCommitmentDomain(9))
	require.Equal(t, kv.CommitmentBinDomain, cc.canonicalCommitmentDomain(10))
	require.Equal(t, kv.CommitmentBinDomain, cc.canonicalCommitmentDomain(11))
}

func TestCommitmentCalculatorFrozenShadowAndWrites(t *testing.T) {
	db, tx, doms := dualCalculatorTest(t)
	refs, variant, hash := true, dbstate.TrieVariantHexBin, commitment.PBinHashBlake3
	settings := &dbstate.ErigonDBSettings{
		StepSize:                       16,
		StepsInFrozenFile:              8,
		ReferencesInCommitmentBranches: &refs,
		TrieVariant:                    &variant,
		TrieHash:                       &hash,
	}
	require.NoError(t, dbstate.WriteErigonDBSettings(tx.Debug().Dirs(), settings))
	aggProvider, ok := tx.AggTx().(interface{ Agg() *dbstate.Aggregator })
	require.True(t, ok)
	agg := aggProvider.Agg()
	require.NoError(t, agg.ReloadErigonDBSettings(true))
	require.NoError(t, agg.FreezeDomain(kv.CommitmentDomain, 10))

	cc, _ := newAheadCalculator(t, doms, db, math.MaxUint64)
	err := doms.DomainPut(kv.CommitmentDomain, tx, []byte("branch"), []byte("value"), 11, nil)
	require.ErrorContains(t, err, "frozen at txnum 10")

	activation := uint64(1)
	cc.chainConfig.BinaryTrieTime = &activation
	result := foldTestBAL(t, cc, commitTarget{blockNum: 1, blockHash: common.Hash{1}, lastTxNum: 11, blockTime: 1}, nonceBAL(common.Address{0x12}, 1))
	require.NotEmpty(t, result.canonicalRoot)
	_, _, ok = doms.GetLatestFromMemory(kv.CommitmentDomain, commitment.KeyCommitmentV3State)
	require.False(t, ok)
	_, _, ok = doms.GetLatestFromMemory(kv.CommitmentBinDomain, commitment.KeyCommitmentState)
	require.True(t, ok)

	var changeset [kv.DomainLen][]kv.DomainEntryDiff
	unwinder, ok := tx.AggTx().(interface {
		Unwind(context.Context, kv.RwTx, uint64, *[kv.DomainLen][]kv.DomainEntryDiff) error
	})
	require.True(t, ok)
	err = unwinder.Unwind(t.Context(), tx, 9, &changeset)
	require.ErrorContains(t, err, "would cross frozen domain commitment at txnum 10")
	require.NoError(t, doms.Flush(t.Context(), tx))
	assertPBinEngineIdentity(t, tx)
}

func TestCommitmentCalculatorCanonicalRootMismatch(t *testing.T) {
	target := commitTarget{blockNum: 7, stateRoot: common.Hash{0x01}}

	require.NoError(t, canonicalRootError(target, target.stateRoot[:]))
	require.ErrorIs(t, canonicalRootError(target, []byte{0x02}), ErrWrongTrieRoot)
}

func TestCommitmentCalculatorDualRoleAndShadowFailure(t *testing.T) {
	cc := &commitmentCalculator{}
	pre, err := cc.finishDualFolds(kv.CommitmentDomain, kv.CommitmentBinDomain, []dualFoldResult{
		{domain: kv.CommitmentDomain, root: []byte{0x11}},
		{domain: kv.CommitmentBinDomain, root: []byte{0x22}},
	}, &commitmentFoldArm{})
	require.NoError(t, err)
	require.Equal(t, []byte{0x11}, pre.canonicalRoot)
	require.Equal(t, []byte{0x22}, pre.shadowRoot)

	post, err := cc.finishDualFolds(kv.CommitmentBinDomain, kv.CommitmentDomain, []dualFoldResult{
		{domain: kv.CommitmentBinDomain, root: []byte{0x33}},
		{domain: kv.CommitmentDomain, root: []byte{0x44}},
	}, &commitmentFoldArm{})
	require.NoError(t, err)
	require.Equal(t, []byte{0x33}, post.canonicalRoot)
	require.Equal(t, []byte{0x44}, post.shadowRoot)

	shadowFailure, err := cc.finishDualFolds(kv.CommitmentDomain, kv.CommitmentBinDomain, []dualFoldResult{
		{domain: kv.CommitmentDomain, root: []byte{0x55}},
		{domain: kv.CommitmentBinDomain, err: errors.New("shadow fold")},
	}, &commitmentFoldArm{})
	require.NoError(t, err)
	require.Equal(t, []byte{0x55}, shadowFailure.canonicalRoot)
	require.Nil(t, shadowFailure.shadowRoot)
	require.True(t, cc.domainStopped(kv.CommitmentBinDomain))

	canonicalFailure, err := cc.finishDualFolds(kv.CommitmentDomain, kv.CommitmentBinDomain, []dualFoldResult{
		{domain: kv.CommitmentDomain, err: ErrWrongTrieRoot},
		{domain: kv.CommitmentBinDomain, root: []byte{0x66}},
	}, &commitmentFoldArm{})
	require.ErrorIs(t, err, ErrWrongTrieRoot)
	require.Nil(t, canonicalFailure.canonicalRoot)
}

func TestDualFoldDiscardsShadowWritesWhenCanonicalFails(t *testing.T) {
	for _, tc := range []struct {
		shadow           kv.Domain
		canonicalRootKey []byte
		shadowStateKey   []byte
		blockTime        uint64
	}{
		{shadow: kv.CommitmentBinDomain, canonicalRootKey: []byte{0x40, 0}, shadowStateKey: commitment.KeyCommitmentState, blockTime: 1},
		{shadow: kv.CommitmentDomain, canonicalRootKey: pbt.GlobalRootKey(), shadowStateKey: commitment.KeyCommitmentV3State, blockTime: 10},
	} {
		t.Run(tc.shadow.String(), func(t *testing.T) {
			db, tx, doms := dualCalculatorTest(t)
			cc, _ := newAheadCalculator(t, doms, db, math.MaxUint64)
			activation := uint64(10)
			cc.chainConfig.BinaryTrieTime = &activation
			require.NoError(t, doms.DomainPut(otherCommitmentDomain(tc.shadow), tx, tc.canonicalRootKey, []byte{0xff}, 1, nil))
			changes := nonceBAL(common.Address{0x11}, 1)
			vm := state.NewVersionMap(changes)
			vm.SetBaseTxNum(1)
			req := &blockRequest{blockNum: 1, blockHash: common.Hash{1}, firstTxNum: 1, lastTxNum: 1, bal: changes}
			target := commitTarget{blockNum: 1, blockHash: common.Hash{1}, lastTxNum: 1, blockTime: tc.blockTime}
			_, _, err := cc.computeRootFromBAL(t.Context(), req, vm, cc.asOfReader.dr.StateReaderAt(1), -1, math.MaxUint32, target)
			require.Error(t, err)
			_, _, ok := doms.GetLatestFromMemory(tc.shadow, tc.shadowStateKey)
			require.False(t, ok, "the shadow fold wrote before the canonical fold was accepted")
		})
	}
}

func TestStoppedBinaryShadowIsReportedOnce(t *testing.T) {
	db, _, doms := dualCalculatorTest(t)
	cc, _ := newAheadCalculator(t, doms, db, math.MaxUint64)
	rec := &levelRecorder{}
	cc.logger = log.New()
	cc.logger.SetHandler(rec)
	_, err := cc.finishDualFolds(kv.CommitmentDomain, kv.CommitmentBinDomain, []dualFoldResult{
		{domain: kv.CommitmentDomain, root: []byte{1}},
		{domain: kv.CommitmentBinDomain, err: errors.New("fold failed")},
	}, &commitmentFoldArm{})
	require.NoError(t, err)
	for block := uint64(1); block <= 3; block++ {
		target := commitTarget{blockNum: block, blockHash: common.Hash{byte(block)}, lastTxNum: block}
		foldTestBAL(t, cc, target, nonceBAL(common.Address{byte(block)}, 1))
	}
	reports := 0
	for _, record := range rec.records {
		if slices.Contains(record.Ctx, any(binaryShadowStoppedRemedy)) {
			reports++
		}
	}
	require.Equal(t, 1, reports)
}

func TestResumedPartialBlockPublishesTheShadowRoot(t *testing.T) {
	db, tx, doms := dualCalculatorTest(t)
	cc, out := newAheadCalculator(t, doms, db, math.MaxUint64)
	address := [20]byte{0x11}
	balance := *uint256.NewInt(1000)
	account := accounts.Account{Nonce: 1, Balance: balance, CodeHash: accounts.EmptyCodeHash}
	require.NoError(t, doms.DomainPut(kv.AccountsDomain, tx, address[:], accounts.SerialiseV3(&account), 5, nil))
	vm := newRawViewVM(1)
	cc.handleMessage(t.Context(), recordTx(vm, 1, common.Hash{1}, 5, &chain.Rules{}, nonceBalanceWrites(accounts.InternAddress(address), 1, balance)))
	cc.handleMessage(t.Context(), &blockResult{BlockNum: 1, BlockHash: common.Hash{1}, lastTxNum: 5, isPartial: true})
	require.Len(t, out, 1)
	result := <-out
	require.NoError(t, result.err)
	require.NotEmpty(t, result.rootHash)
	require.NotEmpty(t, result.shadowRoot)
}
