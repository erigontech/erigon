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

package jsonrpc

import (
	"fmt"
	"math/big"
	"os"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// TestSetHead_E2E_ForwardExecAcrossStepBoundary — the G3.15 forward-exec
// case the other mode-B scenarios leave unasserted.
//
// An unwind to a mid-step target leaves the step's tail to be re-derived.
// Re-execution then resumes as one batch, so the first commitment fold is
// deferred; when a step boundary falls inside that batch the fold is forced
// onto the step's last txNum and carries the whole accumulated range rather
// than one block's touches. The root must be the same either way, so the
// re-executed chain must come back to the original head.
//
// Changesets are deliberately NOT truncated here: scenarios 3a/3b skip this
// assertion because TruncateChangeSetsBelow raises CanUnwindToBlockNum past
// the target and UpdateForkChoice then answers ReorgTooDeep.
func TestSetHead_E2E_ForwardExecAcrossStepBoundary(t *testing.T) {
	runSetHeadStepBoundaryE2E(t, false)
}

// The same fold, with the target inside file coverage so the boundary-step
// emit lowers the visible frontier instead of raising it. That is the geometry
// a mode C or D unwind actually produces, and the lowering is announced to the
// fill-enabled StateCache rather than asserted against.
func TestSetHead_E2E_ForwardExecAcrossStepBoundary_TargetInsideFiledTerritory(t *testing.T) {
	runSetHeadStepBoundaryE2E(t, true)
}

func runSetHeadStepBoundaryE2E(t *testing.T, targetInsideFiles bool) {
	f := newStepBoundaryFixture(t)
	candidates := f.midStepTargets(t, targetInsideFiles)
	// Inside filed territory the interesting target is the HIGHEST one that
	// still lowers the frontier: the shallowest such unwind, and the one
	// production reaches. Walking up from the lowest would pick the deepest.
	target := candidates[0]
	if targetInsideFiles {
		target = candidates[len(candidates)-1]
	}
	f.unwindAndReExecute(t, target)
}

// A step carved into a CHAIN of partial v4 files by successive unwind
// generations: each unwind truncates the straddler the previous generation's
// forward exec left behind, so the step ends up covered by several files
// instead of one. The boundary fold then reads values across that chain.
func TestSetHead_E2E_TwoUnwindGenerationsInOneStep(t *testing.T) {
	// The chain only survives a merge window: at age 0 the first generation's
	// tiles compose into the step-aligned file before the second unwind runs,
	// leaving nothing to chain onto. The launchers run with 6.
	oldAge := dbg.MergeMinAgeSteps
	dbg.MergeMinAgeSteps = 6
	t.Cleanup(func() { dbg.MergeMinAgeSteps = oldAge })

	f := newStepBoundaryFixture(t)
	first, second := f.twoTargetsInOneStep(t)
	stepStart := (first.lastTxNum / f.stepSize) * f.stepSize

	// Ascending order is what chains the files: unwinding to the deeper target
	// second would replace the shallower generation's file instead.
	f.unwindAndReExecute(t, first)
	require.NoError(t, f.m.WaitForStateRetirement(f.m.Ctx),
		"the step's remainder must be filed before the second unwind, or there is no straddler to chain onto")
	f.m.RescanAdminUnwindInventory(t)

	f.unwindAndReExecute(t, second)

	require.True(t, f.hasV4AccountsFileAbove(t, stepStart),
		"no chained v4 file inside the step, so this test says nothing about the stacked geometry")
}

type stepBoundaryFixture struct {
	m        *execmoduletester.ExecModuleTester
	pack     *blockgen.ChainPack
	head     uint64
	stepSize uint64
}

type midStepTarget struct {
	block     uint64
	lastTxNum uint64
	boundary  uint64
}

func newStepBoundaryFixture(t *testing.T) *stepBoundaryFixture {
	const stepSize uint64 = 8

	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	addr := crypto.PubkeyToAddress(key.PublicKey)
	gspec := &types.Genesis{
		Config:   chain.TestChainBerlinConfig,
		Alloc:    types.GenesisAlloc{addr: {Balance: big.NewInt(common.Ether)}},
		GasLimit: 10_000_000,
	}
	m := execmoduletester.New(
		t,
		execmoduletester.WithGenesisSpec(gspec),
		execmoduletester.WithKey(key),
		execmoduletester.WithStepSize(stepSize),
		execmoduletester.WithAdminUnwindWired(),
	)
	ctx := m.Ctx
	require.NotNil(t, m.AdminUnwindProvider)

	signer := types.LatestSignerForChainID(nil)
	to := common.Address{0x42}
	pack, err := blockgen.GenerateChain(m.ChainConfig, m.Genesis, m.Engine, m.DB, 48, func(i int, b *blockgen.BlockGen) {
		tx, err := types.SignTx(
			types.NewTransaction(uint64(i), to, uint256.NewInt(1_000_000), 21_000, new(uint256.Int), nil),
			*signer, key,
		)
		require.NoError(t, err)
		b.AddTx(tx)
	})
	require.NoError(t, err)

	// Finalisation must trail the head or no state files are built, and
	// without files the unwind emits no mid-step boundary file at all.
	fcuOptSeq := make([][]execmoduletester.UFCOpt, len(pack.Headers))
	for i := range pack.Headers {
		if i < 4 {
			fcuOptSeq[i] = []execmoduletester.UFCOpt{}
			continue
		}
		h := pack.Headers[i-4].Hash()
		fcuOptSeq[i] = []execmoduletester.UFCOpt{
			execmoduletester.WithSafeHash(h),
			execmoduletester.WithFinalisedHash(h),
		}
	}
	require.NoError(t, m.InsertValidateAndUfc1By1(ctx, pack.Blocks,
		execmoduletester.WithFcuOptSeq(fcuOptSeq),
		execmoduletester.WithWaitForBlockRetirement(),
		execmoduletester.WithWaitForStateFiles(),
	))
	head := canonicalHead(t, m)
	require.Equal(t, uint64(48), head)
	m.RescanAdminUnwindInventory(t)

	return &stepBoundaryFixture{m: m, pack: pack, head: head, stepSize: stepSize}
}

func (f *stepBoundaryFixture) filesEnd(t *testing.T) uint64 {
	agg := f.m.DB.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
	end := agg.EndTxNumMinimax()
	require.NotZero(t, end, "fixture must build state files or there is no boundary file to emit")
	return end
}

// midStepTargets lists, ascending, the mid-step blocks whose next step boundary
// still sits at or below head, so the re-executed batch spans it and the
// deferred first fold is forced onto the step's last txNum. insideFiles picks
// which side of the files' end the target sits on, which decides whether the
// boundary-step emit raises the visible frontier or lowers it.
func (f *stepBoundaryFixture) midStepTargets(t *testing.T, insideFiles bool) []midStepTarget {
	filesEnd := f.filesEnd(t)
	ctx := f.m.Ctx
	roTx, err := f.m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	headTxNum, err := rawdbv3.TxNums.Max(ctx, roTx, f.head)
	require.NoError(t, err)

	var out []midStepTarget
	for b := uint64(1); b < f.head; b++ {
		lastTxNum, err := rawdbv3.TxNums.Max(ctx, roTx, b)
		require.NoError(t, err)
		if (lastTxNum+1)%f.stepSize == 0 {
			continue // aligned cut: scenario 3a already covers it
		}
		if insideFiles != (lastTxNum <= filesEnd) {
			continue
		}
		boundary := ((lastTxNum / f.stepSize) + 1) * f.stepSize
		if boundary > headTxNum {
			continue
		}
		out = append(out, midStepTarget{block: b, lastTxNum: lastTxNum, boundary: boundary})
	}
	require.NotEmpty(t, out,
		"fixture must offer a mid-step target with a boundary above it (insideFiles=%v)", insideFiles)
	t.Logf("filesEnd=%d stepSize=%d head=%d headTxNum=%d candidates=%d", filesEnd, f.stepSize, f.head, headTxNum, len(out))
	return out
}

// twoTargetsInOneStep picks two mid-step targets sharing a step, from the
// highest such step: the shallowest pair, and the one production reaches.
func (f *stepBoundaryFixture) twoTargetsInOneStep(t *testing.T) (midStepTarget, midStepTarget) {
	byBoundary := map[uint64][]midStepTarget{}
	for _, c := range f.midStepTargets(t, true) {
		byBoundary[c.boundary] = append(byBoundary[c.boundary], c)
	}
	boundaries := make([]uint64, 0, len(byBoundary))
	for b := range byBoundary {
		boundaries = append(boundaries, b)
	}
	slices.Sort(boundaries)
	slices.Reverse(boundaries)
	for _, b := range boundaries {
		g := byBoundary[b]
		if len(g) < 2 {
			continue
		}
		first, second := g[len(g)-2], g[len(g)-1]
		t.Logf("two generations in step ending txNum=%d: blocks %d(txNum=%d) then %d(txNum=%d)",
			b, first.block, first.lastTxNum, second.block, second.lastTxNum)
		return first, second
	}
	t.Fatal("fixture offers no step holding two mid-step targets inside filed territory")
	return midStepTarget{}, midStepTarget{}
}

func (f *stepBoundaryFixture) unwindAndReExecute(t *testing.T, target midStepTarget) {
	m := f.m
	ctx := m.Ctx
	t.Logf("unwind to block=%d lastTxNum=%d boundary txNum=%d filesEnd=%d",
		target.block, target.lastTxNum, target.boundary, f.filesEnd(t))

	// Production reached the boundary-step regen because changesets were gone
	// for the range ("no unwindable block found from changesets"), so the
	// shallow DB-only path was unavailable. Without this the unwind emits no
	// boundary file at all and the step stays wholly DB-backed.
	m.TruncateChangeSetsBelow(t, target.block+2)

	api := newSetHeadE2EAPI(t, m)
	roTx, err := m.DB.BeginRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	originalHeadHash, err := rawdb.ReadCanonicalHash(roTx, f.head)
	require.NoError(t, err)
	require.NotEqual(t, common.Hash{}, originalHeadHash)
	targetHash, err := rawdb.ReadCanonicalHash(roTx, target.block)
	require.NoError(t, err)
	require.NotEqual(t, common.Hash{}, targetHash)
	roTx.Rollback()

	require.NoError(t, api.SetHead(ctx, hexutil.Uint64(target.block), nil, nil),
		"SetHead to a mid-step target must succeed")

	roTx, err = m.DB.BeginRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	require.Equal(t, targetHash, rawdb.ReadHeadHeaderHash(roTx))
	latest, err := rpchelper.GetLatestBlockNumber(roTx)
	require.NoError(t, err)
	require.Equal(t, target.block, latest)
	roTx.Rollback()

	// The deep path deletes block data above the target, so re-supply the
	// payloads the way a CL would before driving the fork choice.
	status, err := m.InsertBlocks(ctx, f.pack.Blocks[target.block:f.head])
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, status, "re-inserting the unwound blocks must succeed")

	// Re-execute target.block+1..head as one batch, crossing the boundary.
	result, err := m.ExecModule.UpdateForkChoice(ctx, originalHeadHash, originalHeadHash, originalHeadHash)
	require.NoError(t, err, "re-execution across a step boundary must not error")
	t.Logf("UpdateForkChoice status=%v validationError=%q latestValid=%x", result.Status, result.ValidationError, result.LatestValidHash)
	require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status,
		"a block in %d..%d failed to re-execute after a mid-step unwind spanning step boundary txNum %d",
		target.block+1, f.head, target.boundary)

	roTx, err = m.DB.BeginRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	restored, err := rpchelper.GetLatestBlockNumber(roTx)
	require.NoError(t, err)
	require.Equal(t, f.head, restored, "chain must be restored to the original head")
	restoredHash, err := rawdb.ReadCanonicalHash(roTx, f.head)
	require.NoError(t, err)
	require.Equal(t, originalHeadHash, restoredHash,
		"re-executed head hash must match the original - a mismatch means the boundary fold produced a different root")
	roTx.Rollback()
}

// hasV4AccountsFileAbove reports whether a v4 accounts .kv starts above
// stepStart - the signature of a file chained onto an earlier generation's
// rather than one replacing it.
func (f *stepBoundaryFixture) hasV4AccountsFileAbove(t *testing.T, stepStart uint64) bool {
	agg := f.m.DB.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
	entries, err := os.ReadDir(agg.Dirs().SnapDomain)
	require.NoError(t, err)
	found := false
	for _, e := range entries {
		var from, to uint64
		if _, err := fmt.Sscanf(e.Name(), "v4.0-accounts.%d-%d.kv", &from, &to); err != nil {
			continue
		}
		t.Logf("v4 accounts file %s (from=%d stepStart=%d)", e.Name(), from, stepStart)
		if from > stepStart {
			found = true
		}
	}
	return found
}

// A block below an unwind target must keep reporting its own transactions.
// Nothing on the unwind path validates what a body read hands back, so the
// only way to catch a displaced read is to ask the node what a block contains
// and compare it with what the block contains. Two unwinds, because the first
// is what moves the txNum anchor away from the txNum space and the second is
// what acts on the difference.
func TestSetHead_E2E_BlocksKeepTheirOwnTransactionsAcrossTwoUnwinds(t *testing.T) {
	oldAge := dbg.MergeMinAgeSteps
	dbg.MergeMinAgeSteps = 6
	t.Cleanup(func() { dbg.MergeMinAgeSteps = oldAge })

	f := newStepBoundaryFixture(t)
	first, second := f.twoTargetsInOneStep(t)

	f.unwindAndReExecute(t, first)
	require.NoError(t, f.m.WaitForStateRetirement(f.m.Ctx))
	f.m.RescanAdminUnwindInventory(t)
	f.unwindAndReExecute(t, second)

	ethAPI := NewEthAPI(newBaseApiForTest(f.m), f.m.DB, nil, nil, nil,
		&rpccfg.EthApiConfig{GasCap: 5_000_000}, log.New())

	for n := uint64(1); n <= f.head; n++ {
		want := f.pack.Blocks[n-1]
		require.Equal(t, n, want.NumberU64(), "fixture indexing")

		got, err := ethAPI.GetBlockByNumber(f.m.Ctx, rpc.BlockNumber(n), true)
		require.NoError(t, err, "eth_getBlockByNumber(%d)", n)
		require.NotNil(t, got, "eth_getBlockByNumber(%d) returned no block", n)

		raw, ok := got.Transactions.([]*ethapi.RPCTransaction)
		require.True(t, ok, "block %d: transactions field shape %T", n, got.Transactions)
		require.Len(t, raw, want.Transactions().Len(),
			"block %d reported %d transactions, it has %d", n, len(raw), want.Transactions().Len())

		for i, rpcTxn := range raw {
			require.Equal(t, want.Transactions()[i].Hash(), rpcTxn.Hash,
				"block %d txn %d is another block's transaction", n, i)
		}
	}
}
