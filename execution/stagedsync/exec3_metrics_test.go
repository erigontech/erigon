package stagedsync

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/kvmetrics"
	"github.com/erigontech/erigon/execution/cache"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/exec"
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

func TestProgressLogCompleteIsTraceDuringForkValidation(t *testing.T) {
	for _, tc := range []struct {
		isForkValidation bool
		want             log.Lvl
	}{{true, log.LvlTrace}, {false, log.LvlInfo}} {
		rec := &levelRecorder{}
		logger := log.New()
		logger.SetHandler(rec)
		p := NewProgress(0, 0, 0, "test", logger)
		pe := &parallelExecutor{txExecutor: txExecutor{isForkValidation: tc.isForkValidation}}

		p.LogComplete(state.NewStateV3(nil, false, logger), pe, 0)

		require.Equal(t, []log.Lvl{tc.want}, rec.levelsOf(""), "isForkValidation=%v", tc.isForkValidation)
	}
}

func TestProgressLogLeavesOutZeroDiagnostics(t *testing.T) {
	rec := &levelRecorder{}
	logger := log.New()
	logger.SetHandler(rec)
	p := NewProgress(0, 0, 0, "test", logger)
	extra := []any{"abort", "0", "tdur", time.Duration(0), "rd", "0,a=0,s=0,c=0", "invalid", "13", "buf", "0B/0B"}

	p.log("executed", " parallel", &txExecutor{}, nil, time.Second, 0, 0, 0, 0, 0, 0, 0, extra)

	require.Len(t, rec.records, 1)
	var keys []any
	for i := 0; i < len(rec.records[0].Ctx); i += 2 {
		keys = append(keys, rec.records[0].Ctx[i])
	}
	require.Equal(t, []any{"blk", "blks", "blk/s", "txs", "tx/s", "gas/s", "invalid", "buf", "alloc", "sys", "isForkValidation", "isApplyingBlocks"}, keys)
}

func TestCacheStatsLogIsTraceDuringForkValidation(t *testing.T) {
	_, tx := temporaltest.NewTestTx(t)
	quiet := log.New()
	quiet.SetHandler(log.LvlFilterHandler(log.LvlWarn, log.DiscardHandler()))
	defer log.Root().SetHandler(log.Root().GetHandler())
	for _, tc := range []struct {
		isForkValidation bool
		want             log.Lvl
	}{{true, log.LvlTrace}, {false, log.LvlDebug}} {
		t.Run(fmt.Sprint("isForkValidation=", tc.isForkValidation), func(t *testing.T) {
			rec := &levelRecorder{}
			log.Root().SetHandler(rec)
			doms, err := execctx.NewSharedDomains(t.Context(), tx, quiet)
			require.NoError(t, err)
			defer doms.Close()
			sc := cache.NewDefaultStateCache()
			t.Cleanup(sc.Close)
			doms.BindStateCache(sc)
			pe := &parallelExecutor{txExecutor: txExecutor{
				rs: state.NewStateV3Buffered(state.NewStateV3(doms, false, quiet)), doms: doms, logger: quiet,
				progress: NewProgress(0, 0, 0, "test", quiet), isForkValidation: tc.isForkValidation,
				taskExecMetrics: exec.NewWorkerMetrics(), blockExecMetrics: newBlockExecMetrics(),
			}}

			pe.LogExecution()

			require.Equal(t, []log.Lvl{tc.want, tc.want, tc.want}, rec.levelsOf(" stats"))
		})
	}
}

func newProgressTestExecutor(t *testing.T) *parallelExecutor {
	t.Helper()
	disableExecGaugeReset()
	_, tx := temporaltest.NewTestTx(t)
	quiet := log.New()
	quiet.SetHandler(log.DiscardHandler())
	doms, err := execctx.NewSharedDomains(t.Context(), tx, quiet)
	require.NoError(t, err)
	t.Cleanup(doms.Close)
	return &parallelExecutor{txExecutor: txExecutor{
		rs: state.NewStateV3Buffered(state.NewStateV3(doms, false, quiet)), doms: doms, logger: quiet,
		progress:        NewProgress(5, 100, 0, "test", quiet),
		taskExecMetrics: exec.NewWorkerMetrics(), blockExecMetrics: newBlockExecMetrics(),
	}}
}

func TestProgressCountsTransactionsAcrossBlockBoundaries(t *testing.T) {
	pe := newProgressTestExecutor(t)
	pe.lastExecutedBlockNum.Store(5)
	pe.lastExecutedTxNum.Store(200)
	pe.progress.blockApplied(99)
	pe.LogExecution()
	pe.lastExecutedTxNum.Store(260)
	pe.LogExecution()
	require.Equal(t, 99.0, mxExecTxnPerBlock.GetValue())
	pe.lastExecutedBlockNum.Store(6)
	pe.lastExecutedTxNum.Store(300)
	pe.progress.blockApplied(98)
	pe.LogExecution()
	require.Equal(t, 98.0, mxExecTxnPerBlock.GetValue())

	pe.progress.blockApplied(0)
	pe.progress.FlushExecution(&pe.txExecutor)
	require.Zero(t, mxExecTxnPerBlock.GetValue())
}

func TestProgressCountsEachRunOnceAcrossTicks(t *testing.T) {
	pe := newProgressTestExecutor(t)
	pe.progress.blockApplied(100)
	pe.progress.blockApplied(200)
	pe.lastExecutedBlockNum.Store(6)
	pe.lastExecutedTxNum.Store(403)
	flush := func() { pe.progress.FlushExecution(&pe.txExecutor) }

	for _, tick := range []struct {
		publish       func()
		kept, aborted int64
	}{
		{pe.LogExecution, 3, 1},
		{pe.LogExecution, 1, 2},
		{flush, 2, 5},
		{flush, 0, 0},
	} {
		execs, repeats, aborts := sumExecMetric(mxExecsTotal), sumExecMetric(mxRepeatsTotal), sumExecMetric(mxDiscardsTotal, "abort")
		pe.keptRuns.Add(tick.kept)
		pe.reruns[rerunAbort].Add(tick.aborted)
		tick.publish()
		require.Equal(t, 150.0, mxExecTxnPerBlock.GetValue())
		require.Equal(t, float64(tick.kept+tick.aborted), sumExecMetric(mxExecsTotal)-execs)
		require.Equal(t, float64(tick.aborted), sumExecMetric(mxRepeatsTotal)-repeats)
		require.Equal(t, float64(tick.aborted), sumExecMetric(mxDiscardsTotal, "abort")-aborts)
	}
}

func disableExecGaugeReset() {
	execResetTask.Lock()
	defer execResetTask.Unlock()
	if execResetTask.Timer == nil {
		execResetTask.Timer = time.NewTimer(resetDelay)
	}
	execResetTask.gauges = nil
}

func TestUpdateExecDomainMetricsUsesCanonicalCommitmentDomain(t *testing.T) {
	_, tx, doms := dualCalculatorTest(t)
	logger := log.New()
	pe := &parallelExecutor{txExecutor: txExecutor{doms: doms}}
	progress := NewProgress(0, 0, 0, "test", logger)
	rs := state.NewStateV3(doms, false, logger)
	metrics := doms.Metrics()
	metrics.Domains[kv.CommitmentDomain] = &kvmetrics.DomainIOMetrics{DbReadCount: 1}
	metrics.Domains[kv.CommitmentBinDomain] = &kvmetrics.DomainIOMetrics{DbReadCount: 2}

	progress.LogCommitments(rs, pe, 0, commitment.CommitProgress{}, canonicalCommitmentDomain(tx))
	require.Equal(t, int64(1), progress.prevDomainMetrics.Domains[kv.CommitmentDomain].DbReadCount)
	require.NotContains(t, progress.prevDomainMetrics.Domains, kv.CommitmentBinDomain)

	tx.AggTx().(interface{ SetCanonicalCommitmentDomain(kv.Domain) }).SetCanonicalCommitmentDomain(kv.CommitmentBinDomain)
	progress.LogCommitments(rs, pe, 0, commitment.CommitProgress{}, canonicalCommitmentDomain(tx))
	require.Contains(t, progress.prevDomainMetrics.Domains, kv.CommitmentBinDomain)
	require.Equal(t, int64(2), progress.prevDomainMetrics.Domains[kv.CommitmentBinDomain].DbReadCount)
}
