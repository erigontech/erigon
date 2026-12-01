package stagedsync

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/node/ethconfig"
)

type msgRecorder struct{ records []*log.Record }

func (h *msgRecorder) Log(r *log.Record) error               { h.records = append(h.records, r); return nil }
func (h *msgRecorder) Enabled(context.Context, log.Lvl) bool { return true }

func (h *msgRecorder) levelsOf(msg string) []log.Lvl {
	var lvls []log.Lvl
	for _, r := range h.records {
		if strings.Contains(r.Msg, msg) {
			lvls = append(lvls, r.Lvl)
		}
	}
	return lvls
}

var forkValidationLevels = []struct {
	mode stages.Mode
	want log.Lvl
}{{stages.ModeForkValidation, log.LvlTrace}, {stages.ModeApplyingBlocks, log.LvlDebug}}

func TestUnwindToLogIsTraceDuringForkValidation(t *testing.T) {
	for _, tc := range forkValidationLevels {
		rec := &msgRecorder{}
		logger := log.New()
		logger.SetHandler(rec)
		s := New(ethconfig.Defaults.Sync, nil, nil, nil, logger, tc.mode)

		require.NoError(t, s.UnwindTo(100, StagedUnwind, nil))

		require.Equal(t, []log.Lvl{tc.want}, rec.levelsOf("UnwindTo"), "mode=%v", tc.mode)
	}
}

func TestStageDoneLogIsTraceDuringForkValidation(t *testing.T) {
	for _, tc := range forkValidationLevels {
		rec := &msgRecorder{}
		logger := log.New()
		logger.SetHandler(rec)
		stage := &Stage{
			ID: stages.Headers,
			Forward: func(bool, *StageState, Unwinder, *execctx.SharedDomains, kv.TemporalRwTx, log.Logger) error {
				return nil
			},
		}
		s := New(ethconfig.Defaults.Sync, []*Stage{stage}, nil, nil, logger, tc.mode)
		_, tx := temporaltest.NewTestTx(t)

		_, err := s.Run(nil, tx, false, false)
		require.NoError(t, err)

		require.Equal(t, []log.Lvl{tc.want}, rec.levelsOf("] DONE"), "mode=%v", tc.mode)
	}
}

func TestExecLogLvlIsTraceDuringForkValidation(t *testing.T) {
	for _, lvl := range []log.Lvl{log.LvlInfo, log.LvlDebug} {
		require.Equal(t, log.LvlTrace, execLogLvl(true, lvl), "lvl=%v", lvl)
		require.Equal(t, lvl, execLogLvl(false, lvl), "lvl=%v", lvl)
	}
}
