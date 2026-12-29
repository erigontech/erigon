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

package execmodule

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
)

// TestHaltOnInitialSyncFailure pins the decision for a failed one-shot initial
// sync: a real pipeline failure halts the process, while routine shutdown and
// post-sync errors keep it up.
func TestHaltOnInitialSyncFailure(t *testing.T) {
	t.Parallel()

	operational := fmt.Errorf("[Execution] %w",
		errors.New("parallel exec finished with 1 scheduled block(s) that never reached apply-loop validation"))
	verdict := fmt.Errorf("[Execution] %w", fmt.Errorf("%w: gas mismatch, block=12", rules.ErrInvalidBlock))

	require.True(t, haltOnInitialSyncFailure(operational),
		"a real failure must halt regardless of its class — the node would otherwise stay up but never sync")
	require.True(t, haltOnInitialSyncFailure(verdict))
	require.False(t, haltOnInitialSyncFailure(nil))
	require.False(t, haltOnInitialSyncFailure(fmt.Errorf("[Execution] %w", context.Canceled)),
		"shutdown must not halt the node")
	stopped := fmt.Errorf("[Senders] %w", common.ErrStopped)
	require.False(t, haltOnInitialSyncFailure(stopped),
		"ETL shutdown must not halt the node")
	grpcCanceled := status.Error(codes.Canceled, context.Canceled.Error())
	require.False(t, haltOnInitialSyncFailure(grpcCanceled),
		"remote downloader cancellation must not halt the node")
	require.False(t, haltOnInitialSyncFailure(fmt.Errorf("[Snapshots] %w", grpcCanceled)))
	require.False(t, haltOnInitialSyncFailure(errors.Join(context.Canceled, stopped, grpcCanceled)),
		"joined shutdown signals must not halt the node")
	require.True(t, haltOnInitialSyncFailure(errors.Join(stopped, grpcCanceled, operational)),
		"a real failure must not be hidden by a shutdown signal")
	publicationErr := &initialSyncPublicationError{err: errors.New("notification dispatch failed")}
	require.False(t, haltOnInitialSyncFailure(publicationErr),
		"an error after initial sync completed must not halt the node")
	require.False(t, haltOnInitialSyncFailure(fmt.Errorf("[Execution] %w", dbstate.ErrFilesUnreadable)),
		"files the node indexes itself must not halt it — the build is what lifts this")
	require.True(t, haltOnInitialSyncFailure(fmt.Errorf("[Execution] %w", dbstate.ErrFilesDBGap)),
		"a range in neither files nor DB is a datadir fault no build repairs")
}

type startupBlockReader struct {
	*freezeblocks.BlockReader
	frozen uint64
}

func (r startupBlockReader) FrozenBlocks() uint64                { return r.frozen }
func (r startupBlockReader) FrozenBlocksInView(kv.Getter) uint64 { return r.frozen }

func TestProcessFrozenBlocksReturnsRejectionForAcceptedBlock(t *testing.T) {
	accepted := &types.Header{Number: *uint256.NewInt(1)}
	bad := &stagedsync.RejectedBlockError{Number: 1, Hash: accepted.Hash(), Err: rules.ErrInvalidBlock}
	pe, hook, _ := newPinTestExecutor(t, func(_ bool, _ *stagedsync.StageState, _ stagedsync.Unwinder, sd *execctx.SharedDomains, _ kv.TemporalRwTx, _ log.Logger) error {
		if sd == nil {
			return nil
		}
		return bad
	})
	pe.blockReader = startupBlockReader{BlockReader: freezeblocks.NewBlockReader(nil)}
	require.NoError(t, pe.db.Update(t.Context(), func(tx kv.RwTx) error {
		require.NoError(t, rawdb.WriteHeader(tx, accepted))
		rawdb.WriteForkchoiceHead(tx, accepted.Hash())
		return rawdb.WriteCanonicalHash(tx, accepted.Hash(), 1)
	}))

	err := pe.ProcessFrozenBlocks(t.Context(), hook, false)
	require.ErrorIs(t, err, bad)
	require.ErrorContains(t, err, string(stages.Snapshots))
}

func TestStartupRecoveryDiscardsOnlyUnacceptedMutableBlocks(t *testing.T) {
	child := func(parent *types.Header, timestamp uint64) *types.Header {
		return &types.Header{Number: *uint256.NewInt(parent.Number.Uint64() + 1), ParentHash: parent.Hash(), Time: timestamp}
	}
	genesis := &types.Header{}
	checkpoint := child(genesis, 1)
	next := child(checkpoint, 2)
	tip := child(next, 3)
	side := child(checkpoint, 4)
	sideTip := child(side, 5)
	overlappingTip := child(next, 5)
	for _, tc := range []struct {
		name            string
		accepted        common.Hash
		finalized       common.Hash
		rejected        *types.Header
		headHeader      common.Hash
		headersThrough  uint64
		frozenThrough   uint64
		executedThrough uint64
		wantDiscard     bool
	}{
		{
			name: "accepted_other_branch", accepted: sideTip.Hash(), rejected: tip,
			frozenThrough: 1, executedThrough: 1, wantDiscard: true,
		},
		{
			name: "accepted_parent_in_suffix", accepted: overlappingTip.Hash(), rejected: tip,
			frozenThrough: 1, executedThrough: 1, wantDiscard: false,
		},
		{
			name: "frozen_block_in_suffix", accepted: checkpoint.Hash(), rejected: tip,
			frozenThrough: 2, executedThrough: 1, wantDiscard: false,
		},
		{
			name: "rejected_checkpoint", accepted: checkpoint.Hash(), rejected: checkpoint,
			frozenThrough: 0, executedThrough: 1, wantDiscard: false,
		},
		{
			name: "rejected_other_hash", accepted: checkpoint.Hash(), rejected: sideTip,
			frozenThrough: 0, executedThrough: 1, wantDiscard: false,
		},
		{
			name: "execution_ahead_of_finish", accepted: genesis.Hash(), rejected: tip,
			frozenThrough: 0, executedThrough: 2, wantDiscard: false,
		},
		{
			name: "first_forkchoice_at_header_tip", rejected: tip,
			headHeader: tip.Hash(), headersThrough: tip.Number.Uint64(), executedThrough: 1, wantDiscard: true,
		},
		{
			name: "header_head_below_rejection", rejected: tip,
			headHeader: next.Hash(), headersThrough: next.Number.Uint64(), executedThrough: 1, wantDiscard: false,
		},
		{
			name: "noncanonical_header_head", rejected: tip,
			headHeader: sideTip.Hash(), headersThrough: tip.Number.Uint64(), executedThrough: 1, wantDiscard: false,
		},
		{
			name: "missing_header_head", rejected: tip,
			headersThrough: tip.Number.Uint64() + 1, executedThrough: 1, wantDiscard: false,
		},
		{
			name: "finalized_without_accepted_head", finalized: tip.Hash(), rejected: tip,
			headHeader: tip.Hash(), headersThrough: tip.Number.Uint64(), executedThrough: 1, wantDiscard: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
			pe := PipelineExecutor{db: db, blockReader: startupBlockReader{freezeblocks.NewBlockReader(nil), tc.frozenThrough}}
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				for _, header := range []*types.Header{genesis, checkpoint, next, tip, side, sideTip, overlappingTip} {
					require.NoError(t, rawdb.WriteHeader(tx, header))
				}
				for _, header := range []*types.Header{genesis, checkpoint, next, tip} {
					require.NoError(t, rawdb.WriteCanonicalHash(tx, header.Hash(), header.Number.Uint64()))
				}
				if tc.accepted != (common.Hash{}) {
					rawdb.WriteForkchoiceHead(tx, tc.accepted)
				}
				if tc.finalized != (common.Hash{}) {
					rawdb.WriteForkchoiceFinalized(tx, tc.finalized)
				}
				if tc.headHeader != (common.Hash{}) {
					require.NoError(t, rawdb.WriteHeadHeaderHash(tx, tc.headHeader))
				}
				require.NoError(t, stages.SaveStageProgress(tx, stages.Headers, tc.headersThrough))
				require.NoError(t, stages.SaveStageProgress(tx, stages.Execution, tc.executedThrough))
				return stages.SaveStageProgress(tx, stages.Finish, checkpoint.Number.Uint64())
			}))
			head, err := pe.discardRejectedCanonicalTail(t.Context(), tc.rejected.Number.Uint64(), tc.rejected.Hash())
			require.NoError(t, err)
			wantTip := tip.Hash()
			if tc.wantDiscard {
				require.Equal(t, &canonicalEntry{hash: checkpoint.Hash(), number: checkpoint.Number.Uint64()}, head)
				wantTip = common.Hash{}
			} else {
				require.Nil(t, head)
			}
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				canonical, err := rawdb.ReadCanonicalHash(tx, tip.Number.Uint64())
				require.NoError(t, err)
				require.Equal(t, wantTip, canonical)
				require.Equal(t, tc.accepted, rawdb.ReadForkchoiceHead(tx))
				require.Equal(t, tc.finalized, rawdb.ReadForkchoiceFinalized(tx))
				return nil
			}))
		})
	}
}
