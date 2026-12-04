// Copyright 2024 The Erigon Authors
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
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/node/ethconfig"
)

func TestNewKeepsMissingUnwindStagesAsNil(t *testing.T) {
	headerStage := &Stage{ID: stages.Headers}
	state := New(
		ethconfig.Defaults.Sync,
		[]*Stage{headerStage},
		UnwindOrder{stages.Bodies, stages.Headers},
		nil,
		log.New(),
		stages.ModeApplyingBlocks,
	)

	require.Equal(t, []*Stage{nil, headerStage}, state.unwindOrder)
}

func TestNewKeepsMissingPruneStagesAsNil(t *testing.T) {
	headerStage := &Stage{ID: stages.Headers}
	state := New(
		ethconfig.Defaults.Sync,
		[]*Stage{headerStage},
		nil,
		PruneOrder{stages.Bodies, stages.Headers},
		log.New(),
		stages.ModeApplyingBlocks,
	)

	require.Equal(t, []*Stage{nil, headerStage}, state.pruningOrder)
}

func TestStagesSuccess(t *testing.T) {
	flow := make([]stages.SyncStage, 0)
	s := []*Stage{
		{
			ID:          stages.Headers,
			Description: "Downloading headers",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Headers)
				return nil
			},
		},
		{
			ID:          stages.Bodies,
			Description: "Downloading block bodiess",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Bodies)
				return nil
			},
		},
		{
			ID:          stages.Senders,
			Description: "Recovering senders from txn signatures",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Senders)
				return nil
			},
		},
	}
	state := New(ethconfig.Defaults.Sync, s, nil, nil, log.New(), stages.ModeApplyingBlocks)
	_, tx := temporaltest.NewTestTx(t)
	_, err := state.Run(nil, tx, true /* initialCycle */, false)
	require.NoError(t, err)

	expectedFlow := []stages.SyncStage{
		stages.Headers, stages.Bodies, stages.Senders,
	}
	assert.Equal(t, expectedFlow, flow)
}

func TestDisabledStages(t *testing.T) {
	flow := make([]stages.SyncStage, 0)
	s := []*Stage{
		{
			ID:          stages.Headers,
			Description: "Downloading headers",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Headers)
				return nil
			},
		},
		{
			ID:          stages.Bodies,
			Description: "Downloading block bodiess",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Bodies)
				return nil
			},
			Disabled: true,
		},
		{
			ID:          stages.Senders,
			Description: "Recovering senders from txn signatures",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Senders)
				return nil
			},
		},
	}
	state := New(ethconfig.Defaults.Sync, s, nil, nil, log.New(), stages.ModeApplyingBlocks)
	_, tx := temporaltest.NewTestTx(t)
	_, err := state.Run(nil, tx, true /* initialCycle */, false)
	require.NoError(t, err)

	expectedFlow := []stages.SyncStage{
		stages.Headers, stages.Senders,
	}
	assert.Equal(t, expectedFlow, flow)
}

func TestErroredStage(t *testing.T) {
	flow := make([]stages.SyncStage, 0)
	expectedErr := errors.New("test error")
	s := []*Stage{
		{
			ID:          stages.Headers,
			Description: "Downloading headers",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Headers)
				return nil
			},
		},
		{
			ID:          stages.Bodies,
			Description: "Downloading block bodiess",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Bodies)
				return expectedErr
			},
		},
		{
			ID:          stages.Senders,
			Description: "Recovering senders from txn signatures",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Senders)
				return nil
			},
		},
	}
	state := New(ethconfig.Defaults.Sync, s, []stages.SyncStage{s[2].ID, s[1].ID, s[0].ID}, nil, log.New(), stages.ModeApplyingBlocks)
	_, tx := temporaltest.NewTestTx(t)
	_, err := state.Run(nil, tx, true /* initialCycle */, false)
	assert.Equal(t, fmt.Errorf("[2/3 Bodies] %w", expectedErr), err)

	expectedFlow := []stages.SyncStage{
		stages.Headers, stages.Bodies,
	}
	assert.Equal(t, expectedFlow, flow)
}

func TestRunStartsAtFirstStageAfterPruneError(t *testing.T) {
	pruneErr := errors.New("prune failed")
	var flow []stages.SyncStage
	forward := func(_ bool, s *StageState, _ Unwinder, _ *execctx.SharedDomains, _ kv.TemporalRwTx, _ log.Logger) error {
		flow = append(flow, s.ID)
		return nil
	}
	state := New(ethconfig.Defaults.Sync, []*Stage{
		{ID: stages.Headers, Forward: forward},
		{
			ID:      stages.Bodies,
			Forward: forward,
			Prune: func(context.Context, *PruneState, kv.RwTx, time.Duration, log.Logger) error {
				return pruneErr
			},
		},
	}, nil, PruneOrder{stages.Bodies}, log.New(), stages.ModeApplyingBlocks)
	_, tx := temporaltest.NewTestTx(t)
	require.ErrorIs(t, state.RunPrune(t.Context(), tx, false, 0, 0), pruneErr)

	_, err := state.Run(nil, tx, false, false)
	require.NoError(t, err)
	require.Equal(t, []stages.SyncStage{stages.Headers, stages.Bodies}, flow)
}

// Rolling back the transaction restores stage progress in the database. The caller
// reuses the same Sync, even after recovering a stage panic, so the next run must
// start at the first forward stage without replaying the failed unwind.
func TestFailedRunUnwindDoesNotLeakIntoNextRun(t *testing.T) {
	const (
		startHeight   uint64 = 3
		firstTarget   uint64 = 2
		failingTarget uint64 = 1
	)
	run := func(s *Sync, tx kv.TemporalRwTx) error {
		_, err := s.Run(nil, tx, false, false)
		return err
	}
	runNoInterrupt := func(s *Sync, tx kv.TemporalRwTx) error {
		_, err := s.RunNoInterrupt(nil, tx)
		return err
	}
	runUnwind := func(s *Sync, tx kv.TemporalRwTx) error { return s.RunUnwind(nil, tx) }
	for _, tc := range []struct {
		name        string
		run, resume func(*Sync, kv.TemporalRwTx) error
		fromForward bool
	}{
		{"RunUnwind", runUnwind, runNoInterrupt, false},
		{"Run", run, run, false},
		{"RunNoInterrupt", runNoInterrupt, run, false},
		{"Run/from_forward", run, run, true},
		{"RunNoInterrupt/from_forward", runNoInterrupt, runNoInterrupt, true},
	} {
		for _, failure := range []string{"error", "panic"} {
			t.Run(tc.name+"/"+failure, func(t *testing.T) {
				panics := failure == "panic"
				unwindErr := errors.New("unwind failed")
				reason := BadBlock(common.Hash{1}, errors.New("invalid block"))
				var flow []stages.SyncStage
				forward := func(_ bool, s *StageState, u Unwinder, _ *execctx.SharedDomains, tx kv.TemporalRwTx, _ log.Logger) error {
					flow = append(flow, s.ID)
					if s.ID == stages.Bodies && s.BlockNumber == firstTarget {
						return u.UnwindTo(failingTarget, reason, tx)
					}
					return nil
				}
				unwind := func(u *UnwindState, s *StageState, _ *execctx.SharedDomains, tx kv.TemporalRwTx, _ log.Logger) error {
					assert.False(t, s.CurrentSyncCycle.IsInitialCycle, "stage cycle")
					assert.False(t, u.CurrentSyncCycle.IsInitialCycle, "unwind cycle")
					flow = append(flow, unwindOf(u.ID))
					if u.ID == stages.Senders || u.UnwindPoint == firstTarget {
						return u.Done(tx)
					}
					sendersProgress, err := stages.GetStageProgress(tx, stages.Senders)
					require.NoError(t, err)
					require.Equal(t, failingTarget, sendersProgress, "Senders must reach the target before Bodies fails")
					if panics {
						panic(unwindErr)
					}
					return unwindErr
				}
				unwindOrder := UnwindOrder{stages.Senders, stages.Bodies}
				state := New(ethconfig.Defaults.Sync, []*Stage{
					{ID: stages.Headers, Forward: forward},
					{ID: stages.Bodies, Forward: forward, Unwind: unwind},
					{ID: stages.Senders, Forward: forward, Unwind: unwind},
				}, unwindOrder, nil, log.New(), stages.ModeApplyingBlocks)
				db, setup := temporaltest.NewTestTx(t)
				for _, id := range unwindOrder {
					require.NoError(t, stages.SaveStageProgress(setup, id, startHeight))
				}
				require.NoError(t, setup.Commit())

				if tc.fromForward {
					// A regular unwind lets forward stages request another unwind in the same transaction.
					require.NoError(t, state.UnwindTo(firstTarget, StagedUnwind, nil))
				} else {
					require.NoError(t, state.UnwindTo(failingTarget, reason, nil))
				}
				attempt := func(tx kv.TemporalRwTx) error { return tc.run(state, tx) }
				if panics {
					require.PanicsWithValue(t, unwindErr, func() { _ = db.UpdateTemporal(t.Context(), attempt) })
				} else {
					require.ErrorIs(t, db.UpdateTemporal(t.Context(), attempt), unwindErr)
				}
				require.False(t, state.HasUnwindPoint())
				require.Empty(t, state.UnwindReason())
				require.Nil(t, state.PrevUnwindPoint(), "no unwind from the rolled-back transaction should be reported")
				require.Zero(t, state.currentStage)

				want := []stages.SyncStage{unwindOf(stages.Senders), unwindOf(stages.Bodies)}
				if tc.fromForward {
					want = append(want, stages.Headers, stages.Bodies, unwindOf(stages.Senders), unwindOf(stages.Bodies))
				}
				require.Equal(t, want, flow)
				flow = nil
				require.NoError(t, db.UpdateTemporal(t.Context(), func(tx kv.TemporalRwTx) error {
					for _, id := range unwindOrder {
						progress, err := stages.GetStageProgress(tx, id)
						require.NoError(t, err)
						require.Equalf(t, startHeight, progress, "%s progress after rollback", id)
					}
					return tc.resume(state, tx)
				}))
				require.Equal(t, []stages.SyncStage{stages.Headers, stages.Bodies, stages.Senders}, flow)
			})
		}
	}
}

// A forward stage can request an unwind for a bad block. Completing the unwind clears
// the request, so both loops must preserve the original error. Run returns it before
// Headers can wait for more work from the consensus client. RunNoInterrupt resumes
// the forward stages and returns the same error when the cycle ends.
func TestSuccessfulUnwindReturnsBadBlock(t *testing.T) {
	run := func(s *Sync, tx kv.TemporalRwTx) (bool, error) { return s.Run(nil, tx, false, false) }
	runNoInterrupt := func(s *Sync, tx kv.TemporalRwTx) (bool, error) { return s.RunNoInterrupt(nil, tx) }
	throughUnwind := []stages.SyncStage{stages.Headers, stages.Bodies, unwindOf(stages.Bodies), unwindOf(stages.Headers)}
	for _, tc := range []struct {
		name string
		run  func(*Sync, kv.TemporalRwTx) (bool, error)
		want []stages.SyncStage
	}{
		{"Run", run, throughUnwind},
		{"RunNoInterrupt", runNoInterrupt, append(throughUnwind, stages.Headers, stages.Bodies)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const unwindPoint = 100
			badBlock := errors.New("bad block")
			var flow []stages.SyncStage
			forward := func(_ bool, s *StageState, u Unwinder, _ *execctx.SharedDomains, tx kv.TemporalRwTx, _ log.Logger) error {
				flow = append(flow, s.ID)
				if s.ID == stages.Bodies && s.BlockNumber > unwindPoint {
					return u.UnwindTo(unwindPoint, BadBlock(common.Hash{1}, badBlock), tx)
				}
				return nil
			}
			unwind := func(u *UnwindState, _ *StageState, _ *execctx.SharedDomains, tx kv.TemporalRwTx, _ log.Logger) error {
				flow = append(flow, unwindOf(u.ID))
				return u.Done(tx)
			}
			pipeline := []*Stage{
				{ID: stages.Headers, Forward: forward, Unwind: unwind},
				{ID: stages.Bodies, Forward: forward, Unwind: unwind},
			}
			state := New(ethconfig.Defaults.Sync, pipeline, UnwindOrder{stages.Bodies, stages.Headers}, nil, log.New(), stages.ModeApplyingBlocks)
			_, tx := temporaltest.NewTestTx(t)
			for _, stage := range pipeline {
				require.NoError(t, stages.SaveStageProgress(tx, stage.ID, unwindPoint+1))
			}

			_, err := tc.run(state, tx)
			require.ErrorIs(t, err, badBlock)
			require.Equal(t, tc.want, flow)
			require.False(t, state.HasUnwindPoint())
		})
	}
}

func TestUnwindSomeStagesBehindUnwindPoint(t *testing.T) {
	flow := make([]stages.SyncStage, 0)
	unwound := false
	s := []*Stage{
		{
			ID:          stages.Headers,
			Description: "Downloading headers",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Headers)
				if s.BlockNumber == 0 {
					return s.Update(tx, 2000)
				}
				return nil
			},
			Unwind: func(u *UnwindState, s *StageState, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, unwindOf(stages.Headers))
				return u.Done(tx)
			},
		},
		{
			ID:          stages.Bodies,
			Description: "Downloading block bodiess",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Bodies)
				if s.BlockNumber == 0 {
					return s.Update(tx, 1000)
				}
				return nil
			},
			Unwind: func(u *UnwindState, s *StageState, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, unwindOf(stages.Bodies))
				return u.Done(tx)
			},
		},
		{
			ID:          stages.Senders,
			Description: "Recovering senders from txn signatures",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				if s.BlockNumber == 0 {
					if err := s.Update(tx, 1700); err != nil {
						return err
					}
				}
				flow = append(flow, stages.Senders)
				if !unwound {
					unwound = true
					_ = u.UnwindTo(1500, UnwindReason{}, tx)
					return nil
				}
				return nil
			},
			Unwind: func(u *UnwindState, s *StageState, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, unwindOf(stages.Senders))
				return u.Done(tx)
			},
		},
	}
	state := New(ethconfig.Defaults.Sync, s, []stages.SyncStage{s[2].ID, s[1].ID, s[0].ID}, nil, log.New(), stages.ModeApplyingBlocks)
	_, tx := temporaltest.NewTestTx(t)
	_, err := state.Run(nil, tx, true /* initialCycle */, false)
	require.NoError(t, err)

	expectedFlow := []stages.SyncStage{
		stages.Headers, stages.Bodies, stages.Senders,
		// stages.Bodies is skipped because it is behind
		unwindOf(stages.Senders), unwindOf(stages.Headers),
		stages.Headers, stages.Bodies, stages.Senders,
	}
	assert.Equal(t, expectedFlow, flow)

	stageState, err := state.StageState(stages.Headers, tx, false, false)
	require.NoError(t, err)
	assert.Equal(t, 1500, int(stageState.BlockNumber))

	stageState, err = state.StageState(stages.Bodies, tx, false, false)
	require.NoError(t, err)
	assert.Equal(t, 1000, int(stageState.BlockNumber))

	stageState, err = state.StageState(stages.Senders, tx, false, false)
	require.NoError(t, err)
	assert.Equal(t, 1500, int(stageState.BlockNumber))
}

func TestUnwind(t *testing.T) {
	flow := make([]stages.SyncStage, 0)
	unwound := false
	s := []*Stage{
		{
			ID:          stages.Headers,
			Description: "Downloading headers",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Headers)
				if s.BlockNumber == 0 {
					return s.Update(tx, 2000)
				}
				return nil
			},
			Unwind: func(u *UnwindState, s *StageState, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				assert.True(t, s.CurrentSyncCycle.IsInitialCycle, "stage cycle")
				assert.True(t, u.CurrentSyncCycle.IsInitialCycle, "unwind cycle")
				flow = append(flow, unwindOf(stages.Headers))
				return u.Done(tx)
			},
		},
		{
			ID:          stages.Bodies,
			Description: "Downloading block bodiess",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Bodies)
				if s.BlockNumber == 0 {
					return s.Update(tx, 2000)
				}
				return nil
			},
			Unwind: func(u *UnwindState, s *StageState, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, unwindOf(stages.Bodies))
				return u.Done(tx)
			},
		},
		{
			ID:          stages.Senders,
			Description: "Recovering senders from txn signatures",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Senders)
				if !unwound {
					unwound = true
					_ = u.UnwindTo(500, UnwindReason{}, tx)
					return s.Update(tx, 3000)
				}
				return nil
			},
			Unwind: func(u *UnwindState, s *StageState, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, unwindOf(stages.Senders))
				return u.Done(tx)
			},
		},
	}
	state := New(ethconfig.Defaults.Sync, s, []stages.SyncStage{s[2].ID, s[1].ID, s[0].ID}, nil, log.New(), stages.ModeApplyingBlocks)
	_, tx := temporaltest.NewTestTx(t)
	_, err := state.Run(nil, tx, true /* initialCycle */, false)
	require.NoError(t, err)

	expectedFlow := []stages.SyncStage{
		stages.Headers, stages.Bodies, stages.Senders,
		unwindOf(stages.Senders), unwindOf(stages.Bodies), unwindOf(stages.Headers),
		stages.Headers, stages.Bodies, stages.Senders,
	}

	assert.Equal(t, expectedFlow, flow)

	stageState, err := state.StageState(stages.Headers, tx, false, false)
	require.NoError(t, err)
	assert.Equal(t, 500, int(stageState.BlockNumber))

	stageState, err = state.StageState(stages.Bodies, tx, false, false)
	require.NoError(t, err)
	assert.Equal(t, 500, int(stageState.BlockNumber))

	stageState, err = state.StageState(stages.Senders, tx, false, false)
	require.NoError(t, err)
	assert.Equal(t, 500, int(stageState.BlockNumber))

	// check that at unwind disabled stage not appear
	flow = flow[:0]
	state.unwindOrder = []*Stage{s[2], s[1], s[0]}
	unwindPoint := uint64(100)
	require.NoError(t, state.UnwindTo(unwindPoint, UnwindReason{}, tx))
	_, err = state.Run(nil, tx, true /* initialCycle */, false)
	require.NoError(t, err)
	require.NoError(t, state.RunUnwind(nil, tx))
	require.Equal(t, &unwindPoint, state.PrevUnwindPoint(), "a call with no pending unwind preserves the completed point")

	expectedFlow = []stages.SyncStage{
		unwindOf(stages.Senders), unwindOf(stages.Bodies), unwindOf(stages.Headers),
		stages.Headers, stages.Bodies, stages.Senders,
	}

	assert.Equal(t, expectedFlow, flow)
}

func TestUnwindEmptyUnwinder(t *testing.T) {
	flow := make([]stages.SyncStage, 0)
	unwound := false
	s := []*Stage{
		{
			ID:          stages.Headers,
			Description: "Downloading headers",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Headers)
				if s.BlockNumber == 0 {
					return s.Update(tx, 2000)
				}
				return nil
			},
			Unwind: func(u *UnwindState, s *StageState, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, unwindOf(stages.Headers))
				return u.Done(tx)
			},
		},
		{
			ID:          stages.Bodies,
			Description: "Downloading block bodiess",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Bodies)
				if s.BlockNumber == 0 {
					return s.Update(tx, 2000)
				}
				return nil
			},
		},
		{
			ID:          stages.Senders,
			Description: "Recovering senders from txn signatures",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Senders)
				if !unwound {
					unwound = true
					_ = u.UnwindTo(500, UnwindReason{}, tx)
					return s.Update(tx, 3000)
				}
				return nil
			},
			Unwind: func(u *UnwindState, s *StageState, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, unwindOf(stages.Senders))
				return u.Done(tx)
			},
		},
	}
	state := New(ethconfig.Defaults.Sync, s, []stages.SyncStage{s[2].ID, s[1].ID, s[0].ID}, nil, log.New(), stages.ModeApplyingBlocks)
	_, tx := temporaltest.NewTestTx(t)
	_, err := state.Run(nil, tx, true /* initialCycle */, false)
	require.NoError(t, err)

	expectedFlow := []stages.SyncStage{
		stages.Headers, stages.Bodies, stages.Senders,
		unwindOf(stages.Senders), unwindOf(stages.Headers),
		stages.Headers, stages.Bodies, stages.Senders,
	}

	assert.Equal(t, expectedFlow, flow)

	stageState, err := state.StageState(stages.Headers, tx, false, false)
	require.NoError(t, err)
	assert.Equal(t, 500, int(stageState.BlockNumber))

	stageState, err = state.StageState(stages.Bodies, tx, false, false)
	require.NoError(t, err)
	assert.Equal(t, 2000, int(stageState.BlockNumber))

	stageState, err = state.StageState(stages.Senders, tx, false, false)
	require.NoError(t, err)
	assert.Equal(t, 500, int(stageState.BlockNumber))
}

func TestSyncDoTwice(t *testing.T) {
	flow := make([]stages.SyncStage, 0)

	s := []*Stage{
		{
			ID:          stages.Headers,
			Description: "Downloading headers",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Headers)
				return s.Update(tx, s.BlockNumber+100)
			},
		},
		{
			ID:          stages.Bodies,
			Description: "Downloading block bodiess",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Bodies)
				return s.Update(tx, s.BlockNumber+200)
			},
		},
		{
			ID:          stages.Senders,
			Description: "Recovering senders from txn signatures",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Senders)
				return s.Update(tx, s.BlockNumber+300)
			},
		},
	}

	state := New(ethconfig.Defaults.Sync, s, nil, nil, log.New(), stages.ModeApplyingBlocks)
	_, tx := temporaltest.NewTestTx(t)
	_, err := state.Run(nil, tx, true /* initialCycle */, false)
	require.NoError(t, err)

	state = New(ethconfig.Defaults.Sync, s, nil, nil, log.New(), stages.ModeApplyingBlocks)
	_, err = state.Run(nil, tx, true /* initialCycle */, false)
	require.NoError(t, err)

	expectedFlow := []stages.SyncStage{
		stages.Headers, stages.Bodies, stages.Senders,
		stages.Headers, stages.Bodies, stages.Senders,
	}
	assert.Equal(t, expectedFlow, flow)

	stageState, err := state.StageState(stages.Headers, tx, false, false)
	require.NoError(t, err)
	assert.Equal(t, 200, int(stageState.BlockNumber))

	stageState, err = state.StageState(stages.Bodies, tx, false, false)
	require.NoError(t, err)
	assert.Equal(t, 400, int(stageState.BlockNumber))

	stageState, err = state.StageState(stages.Senders, tx, false, false)
	require.NoError(t, err)
	assert.Equal(t, 600, int(stageState.BlockNumber))
}

func TestStateSyncInterruptRestart(t *testing.T) {
	flow := make([]stages.SyncStage, 0)
	expectedErr := errors.New("interrupt")
	s := []*Stage{
		{
			ID:          stages.Headers,
			Description: "Downloading headers",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Headers)
				return nil
			},
		},
		{
			ID:          stages.Bodies,
			Description: "Downloading block bodiess",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Bodies)
				return expectedErr
			},
		},
		{
			ID:          stages.Senders,
			Description: "Recovering senders from txn signatures",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Senders)
				return nil
			},
		},
	}

	state := New(ethconfig.Defaults.Sync, s, nil, nil, log.New(), stages.ModeApplyingBlocks)
	_, tx := temporaltest.NewTestTx(t)
	_, err := state.Run(nil, tx, true /* initialCycle */, false)
	assert.Equal(t, fmt.Errorf("[2/3 Bodies] %w", expectedErr), err)

	expectedErr = nil

	state = New(ethconfig.Defaults.Sync, s, nil, nil, log.New(), stages.ModeApplyingBlocks)
	_, err = state.Run(nil, tx, true /* initialCycle */, false)
	require.NoError(t, err)

	expectedFlow := []stages.SyncStage{
		stages.Headers, stages.Bodies, stages.Headers, stages.Bodies, stages.Senders,
	}
	assert.Equal(t, expectedFlow, flow)
}

func TestSyncInterruptLongUnwind(t *testing.T) {
	flow := make([]stages.SyncStage, 0)
	unwound := false
	interrupted := false
	errInterrupted := errors.New("interrupted")

	s := []*Stage{
		{
			ID:          stages.Headers,
			Description: "Downloading headers",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Headers)
				if s.BlockNumber == 0 {
					return s.Update(tx, 2000)
				}
				return nil
			},
			Unwind: func(u *UnwindState, s *StageState, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, unwindOf(stages.Headers))
				return u.Done(tx)
			},
		},
		{
			ID:          stages.Bodies,
			Description: "Downloading block bodiess",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Bodies)
				if s.BlockNumber == 0 {
					return s.Update(tx, 2000)
				}
				return nil
			},
			Unwind: func(u *UnwindState, s *StageState, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, unwindOf(stages.Bodies))
				return u.Done(tx)
			},
		},
		{
			ID:          stages.Senders,
			Description: "Recovering senders from txn signatures",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, stages.Senders)
				if !unwound {
					unwound = true
					_ = u.UnwindTo(500, UnwindReason{}, tx)
					return s.Update(tx, 3000)
				}
				return nil
			},
			Unwind: func(u *UnwindState, s *StageState, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				flow = append(flow, unwindOf(stages.Senders))
				if !interrupted {
					interrupted = true
					return errInterrupted
				}
				assert.Equal(t, 500, int(u.UnwindPoint))
				return u.Done(tx)
			},
		},
	}
	state := New(ethconfig.Defaults.Sync, s, []stages.SyncStage{s[2].ID, s[1].ID, s[0].ID}, nil, log.New(), stages.ModeApplyingBlocks)
	_, tx := temporaltest.NewTestTx(t)
	_, err := state.Run(nil, tx, true /* initialCycle */, false)
	assert.ErrorIs(t, err, errInterrupted)

	// The caller can retry the interrupted unwind by requesting the same target.
	require.NoError(t, state.UnwindTo(500, StagedUnwind, tx))
	_, err = state.Run(nil, tx, true /* initialCycle */, false)
	require.NoError(t, err)

	expectedFlow := []stages.SyncStage{
		stages.Headers, stages.Bodies, stages.Senders,
		unwindOf(stages.Senders), // interrupt here
		unwindOf(stages.Senders), unwindOf(stages.Bodies), unwindOf(stages.Headers),
		stages.Headers, stages.Bodies, stages.Senders,
	}

	assert.Equal(t, expectedFlow, flow)

	stageState, err := state.StageState(stages.Headers, tx, false, false)
	require.NoError(t, err)
	assert.Equal(t, 500, int(stageState.BlockNumber))

	stageState, err = state.StageState(stages.Bodies, tx, false, false)
	require.NoError(t, err)
	assert.Equal(t, 500, int(stageState.BlockNumber))

	stageState, err = state.StageState(stages.Senders, tx, false, false)
	require.NoError(t, err)
	assert.Equal(t, 500, int(stageState.BlockNumber))
}

func unwindOf(s stages.SyncStage) stages.SyncStage {
	return stages.SyncStage(append([]byte(s), 0xF0))
}

func TestLastMoreStage_EmptyWhenNoStageExhausts(t *testing.T) {
	s := []*Stage{
		{
			ID:          stages.Headers,
			Description: "H",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				return nil
			},
		},
	}
	state := New(ethconfig.Defaults.Sync, s, nil, nil, log.New(), stages.ModeApplyingBlocks)
	_, tx := temporaltest.NewTestTx(t)
	more, err := state.Run(nil, tx, true, false)
	require.NoError(t, err)
	assert.False(t, more)
	assert.Equal(t, stages.SyncStage(""), state.LastMoreStage())
}

func TestLastMoreStage_RecordsExhaustingStage(t *testing.T) {
	s := []*Stage{
		{
			ID:          stages.Headers,
			Description: "H",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				return nil
			},
		},
		{
			ID:          stages.Bodies,
			Description: "B",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				return &ErrLoopExhausted{From: 0, To: 10, Reason: "test"}
			},
		},
		{
			ID:          stages.Senders,
			Description: "S",
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				return nil
			},
		},
	}
	state := New(ethconfig.Defaults.Sync, s, nil, nil, log.New(), stages.ModeApplyingBlocks)
	_, tx := temporaltest.NewTestTx(t)
	more, err := state.Run(nil, tx, true, false)
	require.NoError(t, err)
	assert.True(t, more)
	assert.Equal(t, stages.Bodies, state.LastMoreStage())
}

func TestLastMoreStage_LatestWinsWhenMultipleExhaust(t *testing.T) {
	s := []*Stage{
		{
			ID: stages.Headers,
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				return &ErrLoopExhausted{Reason: "headers"}
			},
		},
		{
			ID: stages.Bodies,
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				return nil
			},
		},
		{
			ID: stages.Senders,
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				return &ErrLoopExhausted{Reason: "senders"}
			},
		},
	}
	state := New(ethconfig.Defaults.Sync, s, nil, nil, log.New(), stages.ModeApplyingBlocks)
	_, tx := temporaltest.NewTestTx(t)
	_, err := state.Run(nil, tx, true, false)
	require.NoError(t, err)
	assert.Equal(t, stages.Senders, state.LastMoreStage(), "later stage should win when multiple return ErrLoopExhausted")
}

// When exec3_parallel emits errors.Join(ErrLoopExhausted, ErrInvalidBlock)
// on a mid-batch abort, runStage must propagate the invalid-block instead
// of returning hasMore=true. Otherwise the chain-tip RunLoop retries on the
// same SharedDomains and a fresh tx reads stale sd.mem writes.
func TestRunStage_InvalidBlockUnmasksExhausted(t *testing.T) {
	joined := errors.Join(&ErrLoopExhausted{From: 0, To: 10, Reason: "test"}, rules.ErrInvalidBlock)
	s := []*Stage{
		{
			ID: stages.Headers,
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				return joined
			},
		},
	}
	state := New(ethconfig.Defaults.Sync, s, nil, nil, log.New(), stages.ModeApplyingBlocks)
	_, tx := temporaltest.NewTestTx(t)
	more, err := state.Run(nil, tx, true, false)
	assert.False(t, more, "hasMore must be false when invalid-block is present, even if exhausted is also present")
	require.Error(t, err)
	assert.True(t, errors.Is(err, rules.ErrInvalidBlock), "invalid-block must propagate: %v", err)
}

func TestLastMoreStage_ResetsAcrossRuns(t *testing.T) {
	exhaust := true
	s := []*Stage{
		{
			ID: stages.Headers,
			Forward: func(badBlockUnwind bool, s *StageState, u Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, logger log.Logger) error {
				if exhaust {
					return &ErrLoopExhausted{Reason: "first-run-only"}
				}
				return nil
			},
		},
	}
	state := New(ethconfig.Defaults.Sync, s, nil, nil, log.New(), stages.ModeApplyingBlocks)
	_, tx := temporaltest.NewTestTx(t)

	_, err := state.Run(nil, tx, true, false)
	require.NoError(t, err)
	assert.Equal(t, stages.Headers, state.LastMoreStage())

	exhaust = false
	_, err = state.Run(nil, tx, true, false)
	require.NoError(t, err)
	assert.Equal(t, stages.SyncStage(""), state.LastMoreStage(), "second Run without exhaust must reset the field")
}
