package stagedsync

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/node/ethconfig"
)

var forkValidationLevels = []struct {
	mode stages.Mode
	want log.Lvl
}{{stages.ModeForkValidation, log.LvlTrace}, {stages.ModeApplyingBlocks, log.LvlDebug}}

func TestUnwindToLogIsTraceDuringForkValidation(t *testing.T) {
	for _, tc := range forkValidationLevels {
		rec := &levelRecorder{}
		logger := log.New()
		logger.SetHandler(rec)
		s := New(ethconfig.Defaults.Sync, nil, nil, nil, logger, tc.mode)

		require.NoError(t, s.UnwindTo(100, StagedUnwind, nil))

		require.Equal(t, []log.Lvl{tc.want}, rec.levelsOf("UnwindTo"), "mode=%v", tc.mode)
	}
}

func TestUnwindToCapturesNoStackWhenItsLevelIsFiltered(t *testing.T) {
	logger := log.New()
	logger.SetHandler(log.LvlFilterHandler(log.LvlDebug, log.DiscardHandler()))
	s := New(ethconfig.Defaults.Sync, nil, nil, nil, logger, stages.ModeForkValidation)

	allocs := testing.AllocsPerRun(10, func() { _ = s.UnwindTo(100, StagedUnwind, nil) })
	require.LessOrEqual(t, allocs, 1.0)
}

func TestStageDoneLogIsTraceDuringForkValidation(t *testing.T) {
	for _, tc := range forkValidationLevels {
		rec := &levelRecorder{}
		logger := log.New()
		logger.SetHandler(rec)
		s := New(ethconfig.Defaults.Sync, []*Stage{{ID: stages.Headers}}, nil, nil, logger, tc.mode)

		s.logRunStageDone(&StageState{ID: stages.Headers}, time.Now())

		require.Equal(t, []log.Lvl{tc.want}, rec.levelsOf("] DONE"), "mode=%v", tc.mode)
	}
}

func TestBranchPrefetchLogIsTraceDuringForkValidation(t *testing.T) {
	for _, tc := range forkValidationLevels {
		rec := &levelRecorder{}
		logger := log.New()
		logger.SetHandler(rec)
		cc := &commitmentCalculator{logger: logger, done: make(chan struct{}), branchPrefetch: newPrefetchRecords(), isForkValidation: tc.mode == stages.ModeForkValidation}

		cc.Stop()

		require.Equal(t, []log.Lvl{tc.want}, rec.levelsOf("commitment branch prefetch"), "mode=%v", tc.mode)
	}
}
