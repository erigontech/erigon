package stagedsync

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/state"
)

func TestProgressLogCompleteBuildsNoFieldsWhenInfoIsFiltered(t *testing.T) {
	logger := log.New()
	logger.SetHandler(log.LvlFilterHandler(log.LvlWarn, log.DiscardHandler()))
	p := NewProgress(0, 0, 0, "test", logger)
	rs := state.NewStateV3(nil, false, logger)
	pe := &parallelExecutor{}

	allocs := testing.AllocsPerRun(10, func() { p.LogComplete(rs, pe, 0) })
	require.Zero(t, allocs)
}

func TestProgressLogCompleteIsDebugDuringForkValidation(t *testing.T) {
	for _, tc := range []struct {
		isForkValidation bool
		want             log.Lvl
	}{{true, log.LvlDebug}, {false, log.LvlInfo}} {
		rec := &levelRecorder{}
		logger := log.New()
		logger.SetHandler(rec)
		p := NewProgress(0, 0, 0, "test", logger)
		pe := &parallelExecutor{txExecutor: txExecutor{isForkValidation: tc.isForkValidation}}

		p.LogComplete(state.NewStateV3(nil, false, logger), pe, 0)

		require.Equal(t, []log.Lvl{tc.want}, rec.levels, "isForkValidation=%v", tc.isForkValidation)
	}
}
