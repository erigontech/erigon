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
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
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

	// The target is mid-step, and a step boundary falls above it and at or
	// below head, so the re-executed batch spans it and the deferred first
	// fold is forced onto the step's last txNum. targetInsideFiles picks which
	// side of the files' end the target sits on, which decides whether the
	// boundary-step emit raises the visible frontier or lowers it.
	agg := m.DB.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
	filesEnd := agg.EndTxNumMinimax()
	require.NotZero(t, filesEnd, "fixture must build state files or there is no boundary file to emit")

	var targetBlock, boundary uint64
	{
		roTx, err := m.DB.BeginTemporalRo(ctx)
		require.NoError(t, err)
		defer roTx.Rollback()
		headTxNum, err := rawdbv3.TxNums.Max(ctx, roTx, head)
		require.NoError(t, err)
		// Inside filed territory the interesting target is the HIGHEST one that
		// still lowers the frontier: the shallowest such unwind, and the one
		// production reaches. Walking up from 1 would pick the deepest instead.
		for i := uint64(1); i < head; i++ {
			b := i
			if targetInsideFiles {
				b = head - i
			}
			lastTxNum, err := rawdbv3.TxNums.Max(ctx, roTx, b)
			require.NoError(t, err)
			if (lastTxNum+1)%stepSize == 0 {
				continue // aligned cut: scenario 3a already covers it
			}
			if targetInsideFiles != (lastTxNum <= filesEnd) {
				continue
			}
			nextBoundary := ((lastTxNum / stepSize) + 1) * stepSize
			if nextBoundary <= headTxNum {
				targetBlock, boundary = b, nextBoundary
				break
			}
		}
		roTx.Rollback()
		require.NotZero(t, targetBlock,
			"fixture must offer a mid-step target with a boundary above it (targetInsideFiles=%v)", targetInsideFiles)
	}
	t.Logf("target=%d boundary txNum=%d filesEnd=%d stepSize=%d head=%d", targetBlock, boundary, filesEnd, stepSize, head)

	// Production reached the boundary-step regen because changesets were gone
	// for the range ("no unwindable block found from changesets"), so the
	// shallow DB-only path was unavailable. Without this the unwind emits no
	// boundary file at all and the step stays wholly DB-backed.
	m.TruncateChangeSetsBelow(t, targetBlock+2)

	api := newSetHeadE2EAPI(t, m)
	roTx, err := m.DB.BeginRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	originalHeadHash, err := rawdb.ReadCanonicalHash(roTx, head)
	require.NoError(t, err)
	require.NotEqual(t, common.Hash{}, originalHeadHash)
	targetHash, err := rawdb.ReadCanonicalHash(roTx, targetBlock)
	require.NoError(t, err)
	require.NotEqual(t, common.Hash{}, targetHash)
	roTx.Rollback()

	require.NoError(t, api.SetHead(ctx, hexutil.Uint64(targetBlock), nil),
		"SetHead to a mid-step target must succeed")

	roTx, err = m.DB.BeginRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	require.Equal(t, targetHash, rawdb.ReadHeadHeaderHash(roTx))
	latest, err := rpchelper.GetLatestBlockNumber(roTx)
	require.NoError(t, err)
	require.Equal(t, targetBlock, latest)
	roTx.Rollback()

	// The deep path deletes block data above the target, so re-supply the
	// payloads the way a CL would before driving the fork choice.
	status, err := m.InsertBlocks(ctx, pack.Blocks[targetBlock:head])
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, status, "re-inserting the unwound blocks must succeed")

	// Re-execute targetBlock+1..head as one batch, crossing the boundary.
	result, err := m.ExecModule.UpdateForkChoice(ctx, originalHeadHash, originalHeadHash, originalHeadHash)
	require.NoError(t, err, "re-execution across a step boundary must not error")
	t.Logf("UpdateForkChoice status=%v validationError=%q latestValid=%x", result.Status, result.ValidationError, result.LatestValidHash)
	require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status,
		"a block in targetBlock+1..head failed to re-execute after a mid-step unwind spanning step boundary txNum %d", boundary)

	roTx, err = m.DB.BeginRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()
	restored, err := rpchelper.GetLatestBlockNumber(roTx)
	require.NoError(t, err)
	require.Equal(t, head, restored, "chain must be restored to the original head")
	restoredHash, err := rawdb.ReadCanonicalHash(roTx, head)
	require.NoError(t, err)
	require.Equal(t, originalHeadHash, restoredHash,
		"re-executed head hash must match the original — a mismatch means the boundary fold produced a different root")
}
