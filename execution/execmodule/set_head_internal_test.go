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
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
)

type commitErrorDB struct {
	kv.TemporalRwDB
	err error
}

func (db commitErrorDB) BeginTemporalRw(ctx context.Context) (kv.TemporalRwTx, error) {
	tx, err := db.TemporalRwDB.BeginTemporalRw(ctx) //nolint:gocritic // The caller owns the returned transaction.
	if err != nil {
		return nil, err
	}
	return commitErrorTx{tx, db.err}, nil
}

type commitErrorTx struct {
	kv.TemporalRwTx
	err error
}

func (tx commitErrorTx) Commit() error { return tx.err }

type setHeadBlockReader struct {
	dbservices.FullBlockReader
	frozen uint64
}

func (r setHeadBlockReader) FrozenBlocks() uint64 { return r.frozen }

func (setHeadBlockReader) CanonicalHash(_ context.Context, tx kv.Getter, number uint64) (common.Hash, bool, error) {
	hash, err := rawdb.ReadCanonicalHash(tx, number)
	return hash, hash != (common.Hash{}), err
}

func TestSetHeadFailedCommitPreservesPendingNotifications(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	logger := log.New()
	target := &types.Header{Number: *uint256.NewInt(1)}
	head := &types.Header{Number: *uint256.NewInt(2), ParentHash: target.Hash()}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for _, header := range []*types.Header{target, head} {
			require.NoError(t, rawdb.WriteHeader(tx, header))
			require.NoError(t, rawdb.WriteCanonicalHash(tx, header.Hash(), header.Number.Uint64()))
		}
		rawdb.WriteHeadBlockHash(tx, head.Hash())
		rawdb.WriteForkchoiceHead(tx, head.Hash())
		return stages.SaveStageProgress(tx, stages.Headers, head.Number.Uint64())
	}))
	accum := NewAccumulation()
	accum.Accumulator.StartChange(head, nil, false)
	want := accum.Accumulator.Changes()[0].ToProto()
	sync := stagedsync.New(ethconfig.Sync{}, []*stagedsync.Stage{{
		ID: stages.Headers,
		Unwind: func(u *stagedsync.UnwindState, _ *stagedsync.StageState, _ *execctx.SharedDomains, tx kv.TemporalRwTx, _ log.Logger) error {
			accum.Accumulator.StartChange(target, nil, true)
			return u.Done(tx)
		},
	}}, []stages.SyncStage{stages.Headers}, nil, logger, stages.ModeApplyingBlocks)
	commitErr := errors.New("commit failed")
	module := &ExecModule{
		db:               commitErrorDB{db, commitErr},
		blockReader:      setHeadBlockReader{},
		semaphore:        semaphore.NewWeighted(1),
		pipelineExecutor: &PipelineExecutor{sync: sync},
		accum:            accum,
		logger:           logger,
	}

	require.ErrorIs(t, module.SetHead(t.Context(), target.Number.Uint64()), commitErr)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		require.Equal(t, head.Hash(), rawdb.ReadHeadBlockHash(tx))
		return nil
	}))
	require.Len(t, accum.Accumulator.Changes(), 1, "only changes committed before SetHead may remain pending")
	require.Equal(t, want, accum.Accumulator.Changes()[0].ToProto())
}

func TestSetHeadClearsSafeAndFinalizedAboveTarget(t *testing.T) {
	const target = 2
	for _, tc := range []struct {
		name                    string
		head, safe, finalized   uint64
		wantSafe, wantFinalized uint64 // 0: the marker is cleared
	}{
		{"both above", 4, 4, 3, 0, 0},
		{"only safe above", 4, 3, 2, 0, 2},
		{"both at or below", 4, 2, 1, 2, 1},
		{"retry at the current head", target, 4, 3, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
			logger := log.New()
			var hashes [5]common.Hash // hashes[0] stays zero: a cleared marker
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				for n := uint64(1); n <= 4; n++ {
					header := &types.Header{Number: *uint256.NewInt(n), ParentHash: hashes[n-1]}
					hashes[n] = header.Hash()
					require.NoError(t, rawdb.WriteHeader(tx, header))
					require.NoError(t, rawdb.WriteCanonicalHash(tx, hashes[n], n))
				}
				rawdb.WriteHeadBlockHash(tx, hashes[tc.head])
				rawdb.WriteForkchoiceHead(tx, hashes[tc.head])
				rawdb.WriteForkchoiceSafe(tx, hashes[tc.safe])
				rawdb.WriteForkchoiceFinalized(tx, hashes[tc.finalized])
				return stages.SaveStageProgress(tx, stages.Headers, tc.head)
			}))
			sync := stagedsync.New(ethconfig.Sync{}, []*stagedsync.Stage{{
				ID: stages.Headers,
				Unwind: func(u *stagedsync.UnwindState, _ *stagedsync.StageState, _ *execctx.SharedDomains, tx kv.TemporalRwTx, _ log.Logger) error {
					return u.Done(tx)
				},
			}}, []stages.SyncStage{stages.Headers}, nil, logger, stages.ModeApplyingBlocks)
			module := &ExecModule{
				db:               db,
				blockReader:      setHeadBlockReader{},
				semaphore:        semaphore.NewWeighted(1),
				pipelineExecutor: &PipelineExecutor{sync: sync},
				logger:           logger,
			}

			require.NoError(t, module.SetHead(t.Context(), target))
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				require.Equal(t, hashes[tc.wantSafe], rawdb.ReadForkchoiceSafe(tx))
				require.Equal(t, hashes[tc.wantFinalized], rawdb.ReadForkchoiceFinalized(tx))
				return nil
			}))
		})
	}
}

func writeSetHeadChain(t *testing.T, db kv.RwDB, head uint64) []common.Hash {
	hashes := make([]common.Hash, head+1)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for n := uint64(1); n <= head; n++ {
			header := &types.Header{Number: *uint256.NewInt(n), ParentHash: hashes[n-1]}
			hashes[n] = header.Hash()
			require.NoError(t, rawdb.WriteHeader(tx, header))
			require.NoError(t, rawdb.WriteCanonicalHash(tx, hashes[n], n))
		}
		rawdb.WriteHeadBlockHash(tx, hashes[head])
		rawdb.WriteForkchoiceHead(tx, hashes[head])
		return stages.SaveStageProgress(tx, stages.Headers, head)
	}))
	return hashes
}

func newSetHeadTestModule(db kv.TemporalRwDB, frozen uint64) *ExecModule {
	logger := log.New()
	sync := stagedsync.New(ethconfig.Sync{}, []*stagedsync.Stage{{
		ID: stages.Headers,
		Unwind: func(u *stagedsync.UnwindState, _ *stagedsync.StageState, _ *execctx.SharedDomains, tx kv.TemporalRwTx, _ log.Logger) error {
			return u.Done(tx)
		},
	}}, []stages.SyncStage{stages.Headers}, nil, logger, stages.ModeApplyingBlocks)
	return &ExecModule{
		db:               db,
		blockReader:      setHeadBlockReader{frozen: frozen},
		semaphore:        semaphore.NewWeighted(1),
		pipelineExecutor: &PipelineExecutor{sync: sync},
		logger:           logger,
	}
}

// Block files are immutable: SetHead must not rewind the canonical chain below them.
func TestSetHeadRefusesTargetBelowFrozenBlocks(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	hashes := writeSetHeadChain(t, db, 4)
	module := newSetHeadTestModule(db, 3)

	module.blockRetire = setHeadBlockRetire{suspend: func(ctx context.Context) (func(), error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	require.ErrorContains(t, module.SetHead(ctx, 2), "are in files", "a target in files must fail without waiting for the running retire")
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		require.Equal(t, hashes[4], rawdb.ReadHeadBlockHash(tx))
		canonical, err := rawdb.ReadCanonicalHash(tx, 3)
		require.Equal(t, hashes[3], canonical)
		return err
	}))
}

type setHeadBlockRetire struct {
	dbservices.BlockRetire
	suspend func(context.Context) (func(), error)
}

func (r setHeadBlockRetire) SuspendRetire(ctx context.Context) (func(), error) { return r.suspend(ctx) }

func TestSetHeadSuspendsBlockRetireAcrossCommit(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	hashes := writeSetHeadChain(t, db, 4)
	module := newSetHeadTestModule(db, 0)
	var headAtSuspend, headAtResume common.Hash
	readHead := func() (head common.Hash) {
		require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
			head = rawdb.ReadHeadBlockHash(tx)
			return nil
		}))
		return head
	}
	module.blockRetire = setHeadBlockRetire{suspend: func(context.Context) (func(), error) {
		headAtSuspend = readHead()
		return func() { headAtResume = readHead() }, nil
	}}

	require.NoError(t, module.SetHead(t.Context(), 2))
	require.Equal(t, hashes[4], headAtSuspend, "the retire must be suspended before the rewind")
	require.Equal(t, hashes[2], headAtResume, "the retire must resume only after the commit")
}

func TestSetHeadWaitsForRetireOutsideExecSemaphore(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	writeSetHeadChain(t, db, 4)
	module := newSetHeadTestModule(db, 0)
	var semaphoreFree bool
	module.blockRetire = setHeadBlockRetire{suspend: func(context.Context) (func(), error) {
		if semaphoreFree = module.semaphore.TryAcquire(1); semaphoreFree {
			module.semaphore.Release(1)
		}
		return func() {}, nil
	}}

	require.NoError(t, module.SetHead(t.Context(), 2))
	require.True(t, semaphoreFree, "forkchoice updates must not get Busy while SetHead waits for a retire")
}

func TestSetHeadRefusesTargetFrozenDuringRetireWait(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	hashes := writeSetHeadChain(t, db, 4)
	module := newSetHeadTestModule(db, 0)
	module.blockRetire = setHeadBlockRetire{suspend: func(context.Context) (func(), error) {
		module.blockReader = setHeadBlockReader{frozen: 3}
		return func() {}, nil
	}}

	require.ErrorContains(t, module.SetHead(t.Context(), 2), "are in files")
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		require.Equal(t, hashes[4], rawdb.ReadHeadBlockHash(tx))
		return nil
	}))
}
