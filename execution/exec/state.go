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

package exec

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/consensuschain"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/execctx/execctxapi"
	"github.com/erigontech/erigon/db/state/kvmetrics"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

type WorkerMetrics struct {
	Active              activeCount
	GasUsed             activeCount
	Duration            activeDuration
	ReadCount           atomic.Int64
	ReadDuration        activeDuration
	AccountReadCount    atomic.Int64
	AccountReadDuration activeDuration
	StorageReadCount    atomic.Int64
	StorageReadDuration activeDuration
	CodeReadCount       atomic.Int64
	CodeReadDuration    activeDuration
	WriteDuration       activeDuration
}

func NewWorkerMetrics() *WorkerMetrics {
	return &WorkerMetrics{
		Active:              activeCount{Ema: metrics.NewEmaWithBeta[int64](0, 1, 0.2)},
		GasUsed:             activeCount{Ema: metrics.NewEma[int64](0, 0.3)},
		Duration:            activeDuration{Ema: metrics.NewEma[time.Duration](0, 0.3)},
		ReadDuration:        activeDuration{Ema: metrics.NewEma[time.Duration](0, 0.3)},
		AccountReadDuration: activeDuration{Ema: metrics.NewEma[time.Duration](0, 0.3)},
		StorageReadDuration: activeDuration{Ema: metrics.NewEma[time.Duration](0, 0.3)},
		CodeReadDuration:    activeDuration{Ema: metrics.NewEma[time.Duration](0, 0.3)},
		WriteDuration:       activeDuration{Ema: metrics.NewEma[time.Duration](0, 0.3)},
	}
}

type activeDuration struct {
	atomic.Int64
	Ema *metrics.EMA[time.Duration]
}

func (d *activeDuration) Add(i time.Duration) {
	d.Int64.Add(int64(i))
	d.Ema.Update(i)
}

type activeCount struct {
	atomic.Int64
	Total atomic.Int64
	Ema   *metrics.EMA[int64]
}

func (c *activeCount) Add(i int64) {
	c.Int64.Add(i)
	if i > 0 {
		c.Total.Add(i)
	}
	c.Ema.Update(c.Load())
}

type WorkerContext struct {
	lock    *sync.RWMutex
	logger  log.Logger
	chainDb kv.TemporalRoDB
	// chainTx is the overlay-aware read view (the dispatch goroutine's roTx
	// wrapped with the SharedDomains BlockOverlay if one is active). The context
	// only borrows the tx; the dispatch goroutine owns its lifetime and rolls it
	// back on exit.
	chainTx     kv.TemporalTx
	background  bool
	blockReader dbservices.FullBlockReader
	rs          *state.StateV3Buffered
	stateReader state.StateReader
	historyMode bool // if true - stateReader is HistoryReaderV3, otherwise it's state reader
	// prevBlockReg, when non-nil, keeps the IBS reading its committed base through a
	// per-task PrevBlockReader; SetReader re-wraps so switching reader (e.g. into
	// history mode and back) does not drop the prior-blocks overlay.
	prevBlockReg *state.PrevBlockList
	chainConfig  *chain.Config

	ctx        context.Context
	stopCancel func() bool
	engine     rules.Engine
	genesis    *types.Genesis
	chain      rules.ChainReader

	evm *vm.EVM
	// tsRead holds the last run's per-tx read metrics, captured before the pooled
	// per-run state is released so RunTxTask's deferred metrics can still read them.
	tsRead tsReadCounters

	dirs datadir.Dirs

	metrics *WorkerMetrics
	// per-worker, single-owner domain read-metrics accumulator.
	readMetrics *kvmetrics.DomainMetrics
	// collectorAcc keeps this worker's reads for the process-level collector until
	// a non-blocking TrySend hands them off; Close flushes the rest.
	collectorAcc *kvmetrics.DomainMetrics
	codeBuf      []byte

	// execute runs a task's state transition. It defaults to runTransition (the real
	// transition); the executor's Block-STM scheduler-simulation tests replace it with
	// a synthetic one (controlled reads/writes and timing) via SetExecuteOverride.
	execute func(txTask *TxTask, evm *vm.EVM, ts *state.TransactionState) *TxResult

	// idle hands work to the goroutine that ran this worker's previous loop.
	idle chan func()
}

// workerIdleTimeout is how long a worker's goroutine waits for the next run before it exits.
const workerIdleTimeout = time.Minute

// Go runs f on the goroutine that ran this worker's previous f, if it is idle.
// That goroutine keeps the stack it grew, so deep EVM call chains do not pay
// for stack growth again on every block.
func (rw *WorkerContext) Go(wg *sync.WaitGroup, f func()) {
	wg.Add(1)
	run := func() {
		defer wg.Done()
		f()
	}
	select {
	case rw.idle <- run:
		return
	default:
	}
	go func() {
		timer := time.NewTimer(workerIdleTimeout)
		defer timer.Stop()
		for {
			run()
			timer.Reset(workerIdleTimeout)
			select {
			case run = <-rw.idle:
			case <-timer.C:
				return
			}
		}
	}()
}

// runTransition is the default executer: it runs the task's real state transition.
func (rw *WorkerContext) runTransition(txTask *TxTask, evm *vm.EVM, ts *state.TransactionState) *TxResult {
	return txTask.Execute(evm, rw.engine, rw.genesis, ts, rw.chainConfig, rw.chain, rw.dirs)
}

// SetExecuteOverride replaces the worker's executer with a synthetic transition, for
// the executor's scheduler-simulation tests.
func (rw *WorkerContext) SetExecuteOverride(fn func(txTask *TxTask, evm *vm.EVM, ts *state.TransactionState) *TxResult) {
	rw.execute = fn
}

// runWithDepCancel runs the task's transition with read-dependency cancellation wired
// for the parallel path: a read of an in-flight write cancels the EVM mid-run (the run
// is re-executed anyway, so recordDep cancels it), and the EVM is reset afterwards —
// even on a recovered panic — so the cancellation does not leak to the worker's next
// task, which may run without a Reset. PostApplyMessage deferral and the Dep verdict
// are carried inside TxTask.Execute.
func (rw *WorkerContext) runWithDepCancel(txTask *TxTask, ts *state.TransactionState) *TxResult {
	if txTask.BlockState != nil {
		ts.SetCancel(rw.evm.Cancel)
		defer func() {
			ts.SetCancel(nil)
			rw.evm.Reset(rw.evm.TxContext, rw.evm.TransactionState())
		}()
	}
	return rw.execute(txTask, rw.evm, ts)
}

// tsReadCounters snapshots a per-run state's read metrics at the end of a run, before
// the pooled state is released.
type tsReadCounters struct {
	readDuration, accountDuration, storageDuration, codeDuration time.Duration
	readCount, accountCount, storageCount, codeCount             int64
}

func readCountersOf(ts *state.TransactionState) tsReadCounters {
	return tsReadCounters{
		readDuration:    ts.ReadDuration(),
		accountDuration: ts.AccountReadDuration(),
		storageDuration: ts.StorageReadDuration(),
		codeDuration:    ts.CodeReadDuration(),
		readCount:       ts.ReadCount(),
		accountCount:    ts.AccountReadCount(),
		storageCount:    ts.StorageReadCount(),
		codeCount:       ts.CodeReadCount(),
	}
}

// installWorkerGetHash points the EVM's BLOCKHASH lookup at the worker's own
// chainTx, avoiding sharing the executeBlocks goroutine's roTx across workers.
// chainTx is overlay-aware, so headers staged in the BlockOverlay are visible.
func (rw *WorkerContext) installWorkerGetHash(txTask *TxTask) {
	header := txTask.BlockHeader()
	if header == nil {
		return
	}
	br := rw.blockReader
	ctx := rw.ctx
	rw.evm.Context.GetHash = protocol.GetHashFn(header, func(hash common.Hash, number uint64) (*types.Header, error) {
		return br.Header(ctx, rw.chainTx, hash, number)
	})
}

func NewWorkerContext(ctx context.Context, background bool, metrics *WorkerMetrics, chainDb kv.TemporalRoDB, blockReader dbservices.FullBlockReader, chainConfig *chain.Config, genesis *types.Genesis, engine rules.Engine, dirs datadir.Dirs, logger log.Logger) *WorkerContext {
	w := &WorkerContext{
		lock:    &sync.RWMutex{},
		chainDb: chainDb,

		logger: logger,

		background:  background,
		blockReader: blockReader,

		chainConfig: chainConfig,
		genesis:     genesis,
		engine:      engine,

		evm: vm.NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, nil, chainConfig, vm.Config{}),

		dirs:         dirs,
		metrics:      metrics,
		readMetrics:  kvmetrics.NewDomainMetrics(),
		collectorAcc: kvmetrics.NewDomainMetrics(),
		idle:         make(chan func()),
	}
	w.execute = w.runTransition
	w.watchCtx(ctx)
	return w
}

func (rw *WorkerContext) watchCtx(ctx context.Context) {
	rw.ctx = ctx
	// Bound to this run's EVM: Park replaces it, so a late cancel cannot reach the next run.
	rw.stopCancel = context.AfterFunc(ctx, rw.evm.Cancel)
}

// Rebind prepares a parked worker for an executor run under ctx.
func (rw *WorkerContext) Rebind(ctx context.Context, metrics *WorkerMetrics) {
	rw.lock.Lock()
	defer rw.lock.Unlock()
	rw.metrics = metrics
	rw.watchCtx(ctx)
}

// Park drops what an executor run bound to the worker.
func (rw *WorkerContext) Park() {
	rw.lock.Lock()
	defer rw.lock.Unlock()
	if rw.stopCancel != nil {
		rw.stopCancel()
		rw.stopCancel = nil
	}
	_ = rw.bindTx(nil)
	rw.flushCollector()
	// A new worker's EVM: no tracer, contexts or call-output buffers of the run.
	rw.evm = vm.NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, nil, rw.chainConfig, vm.Config{})
	rw.rs, rw.stateReader, rw.historyMode, rw.prevBlockReg, rw.chain = nil, nil, false, nil, nil
	rw.ctx, rw.metrics = nil, nil
}

func (rw *WorkerContext) ResetState(rs *state.StateV3Buffered, chainTx kv.TemporalTx, stateReader state.StateReader) error {
	rw.lock.Lock()
	defer rw.lock.Unlock()

	rw.rs = rs

	if stateReader != nil {
		rw.SetReader(stateReader)
	} else {
		// bindTx points the reader's getter at chainTx (nil until a dispatch
		// goroutine binds its roTx).
		rw.SetReader(state.NewReaderV3(nil))
	}

	return rw.bindTx(chainTx)
}

// Close releases the worker's state and tx. Idempotent. Only call it once no
// task runs on the worker.
func (rw *WorkerContext) Close() {
	rw.lock.Lock()
	defer rw.lock.Unlock()
	if rw.stopCancel != nil {
		rw.stopCancel()
		rw.stopCancel = nil
	}
	_ = rw.bindTx(nil)
	rw.flushCollector()
}

func (rw *WorkerContext) flushCollector() {
	if dbg.KVReadLevelledMetrics && rw.rs != nil {
		if c := rw.rs.Domains().Collector(); c != nil {
			c.Send(kvmetrics.SourceExec, rw.collectorAcc)
			rw.collectorAcc = kvmetrics.NewDomainMetrics()
		}
	}
}

func (rw *WorkerContext) getter(tx kv.TemporalTx) execctxapi.StateGetter {
	return rw.rs.Domains().AsStateGetter(tx, execctxapi.StateGetterOptions{}.WithMetrics(rw.readMetrics).WithCodeBuf(&rw.codeBuf))
}

func (rw *WorkerContext) ResetTx(chainTx kv.TemporalTx) error {
	rw.lock.Lock()
	defer rw.lock.Unlock()
	return rw.bindTx(chainTx)
}

func (rw *WorkerContext) resetTxNum(txNum uint64) {
	type resettable interface {
		SetTxNum(txNum uint64)
	}

	if resettable, ok := rw.stateReader.(resettable); ok {
		resettable.SetTxNum(txNum)
	}
}

// bindTx points this worker's reader and chain reader at chainTx,
// overlay-wrapped so block metadata staged in the SharedDomains BlockOverlay is
// visible. A nil tx detaches (teardown); the reader keeps its type and is
// re-pointed on the next bind.
func (rw *WorkerContext) bindTx(chainTx kv.TemporalTx) error {
	if chainTx == nil {
		rw.chainTx = nil
		return nil
	}

	if rw.rs != nil {
		if sd := rw.rs.Domains(); sd != nil {
			if overlay := sd.BlockOverlay(); overlay != nil {
				chainTx = overlay.NewReadView(chainTx)
			}
		}
	}
	rw.chainTx = chainTx

	type latest interface{ SetGetter(execctxapi.StateGetter) }
	type historic interface{ SetTx(kv.TemporalTx) }
	switch typedReader := rw.stateReader.(type) {
	case latest:
		typedReader.SetGetter(rw.getter(chainTx))
	case historic:
		typedReader.SetTx(chainTx)
	default:
		if rw.stateReader != nil {
			return fmt.Errorf("can't set tx for reader: %T", rw.stateReader)
		}
	}

	rw.chain = consensuschain.NewReader(rw.chainConfig, chainTx, rw.blockReader, rw.logger)
	return nil
}

func (rw *WorkerContext) RunTxTask(txTask *TxTask) (result *TxResult) {
	rw.lock.Lock()
	defer rw.lock.Unlock()

	if rw.metrics != nil && dbg.KVReadLevelledMetrics {
		rw.metrics.Active.Add(1)
		start := time.Now()
		defer func() {
			rw.metrics.Duration.Add(time.Since(start))
			if rw.tsRead.readDuration > 0 {
				rw.metrics.ReadDuration.Add(rw.tsRead.readDuration)
				rw.metrics.ReadCount.Add(rw.tsRead.readCount)
				rw.metrics.AccountReadDuration.Add(rw.tsRead.accountDuration)
				rw.metrics.AccountReadCount.Add(rw.tsRead.accountCount)
				rw.metrics.StorageReadDuration.Add(rw.tsRead.storageDuration)
				rw.metrics.StorageReadCount.Add(rw.tsRead.storageCount)
				rw.metrics.CodeReadDuration.Add(rw.tsRead.codeDuration)
				rw.metrics.CodeReadCount.Add(rw.tsRead.codeCount)
			}
			if result != nil {
				// EIP-8037: per-tx max(regular, state) overestimates vs the true block gas
				// (max of sums, not sum of maxes), but is a safe upper bound for metrics.
				rw.metrics.GasUsed.Add(int64(max(result.ExecutionResult.BlockExecutionGasUsed, result.ExecutionResult.BlockStateGasUsed)))
			}
			rw.metrics.Active.Add(-1)
		}()
	}

	result = rw.RunTxTaskNoLock(txTask)
	return result
}

// PublishReadMetrics folds this worker's accumulated reads into the per-batch
// sd.metrics that the slow-block emitter samples, then resets. The per-read
// increments stay lock-free (single-owner readMetrics); only this boundary
// merge takes sd.metrics' lock, and it runs off the critical path (after a run,
// on worker release). No-op unless levelled read metrics are enabled.
func (rw *WorkerContext) PublishReadMetrics() {
	if !dbg.KVReadLevelledMetrics || rw.rs == nil {
		return
	}
	doms := rw.rs.Domains()
	doms.MergeExecMetrics(rw.readMetrics)
	rw.collectorAcc.Merge(rw.readMetrics)
	rw.readMetrics.Reset()
	if c := doms.Collector(); c != nil && c.TrySend(kvmetrics.SourceExec, rw.collectorAcc) {
		rw.collectorAcc = kvmetrics.NewDomainMetrics()
	}
}

// Needed to set history reader when need to offset few txs from block beginning and does not break processing,
// like compute gas used for block and then to set state reader to continue processing on latest data.
func (rw *WorkerContext) SetReader(reader state.StateReader) {
	rw.stateReader = reader
	type latest interface {
		SetGetter(execctxapi.StateGetter)
	}

	type historic interface {
		SetTx(kv.TemporalTx)
	}

	switch typedReader := rw.stateReader.(type) {
	case latest:
		typedReader.SetGetter(rw.getter(rw.chainTx))
	case historic:
		typedReader.SetTx(rw.chainTx)
	}

	switch reader.(type) {
	case *state.HistoryReaderV3:
		rw.historyMode = true
	default:
		rw.historyMode = false
	}
}

// EnablePrevBlockReads makes the worker's IBS read its committed base through a
// per-task reader over the finished-but-not-yet-committed prior blocks. The raw
// reader stays as rw.stateReader (the getter plumbing keeps targeting it) and the
// per-task reader wraps it by reference. Call once after ResetState; per task the
// block is set via ts.StateReader().(*PrevBlockReader).SetBlock.
func (rw *WorkerContext) EnablePrevBlockReads(reg *state.PrevBlockList) {
	rw.lock.Lock()
	defer rw.lock.Unlock()
	rw.prevBlockReg = reg
}

// newRunState builds the committed-base reader for this worker and acquires a pooled
// per-run state over it, bound to the task's block store; release with state.ReleaseExec.
func (rw *WorkerContext) newRunState(txTask *TxTask) *state.TransactionState {
	reader := rw.stateReader
	if rw.prevBlockReg != nil {
		reader = state.NewPrevBlockReader(rw.stateReader, rw.prevBlockReg)
	}
	return state.AcquireExec(reader, txTask.BlockState, txTask.Version().BlockNum, txTask.Version().TxIndex)
}

func (rw *WorkerContext) RunTxTaskNoLock(txTask *TxTask) *TxResult {
	task := txTask
	if task.IsHistoric() && !rw.historyMode {
		// in case if we cancelled execution and commitment happened in the middle of the block, we have to process block
		// from the beginning until committed txNum and only then disable history mode.
		// Needed to correctly evaluate spent gas and other things.
		// Chain sd.mem → chainTx so historic-mode reads see prior-tx writes
		// from the current batch.
		rw.SetReader(state.NewHistoryReaderV3WithSharedDomains(rw.chainTx, rw.rs.Domains(), task.Version().TxNum))
	} else if !task.IsHistoric() && (rw.stateReader == nil || rw.historyMode) {
		rw.SetReader(state.NewReaderV3(rw.getter(rw.chainTx)))
	}

	if rw.background && rw.chainTx == nil {
		return &TxResult{
			TxTask:      task,
			Err:         fmt.Errorf("worker run without a bound roTx: the dispatch goroutine must bind a roTx before RunTxTask"),
			Operational: true,
		}
	}

	txIndex := task.Version().TxIndex

	rw.resetTxNum(task.Version().TxNum)

	// The per-run state is pooled and released after the run. result.TxIn escapes its
	// read set, so the release hands those maps over (Reset rebinds fresh) rather than
	// reusing them; the read metrics are captured before the release clears them.
	ts := rw.newRunState(txTask)
	defer func() {
		rw.tsRead = readCountersOf(ts)
		state.ReleaseExec(ts)
	}()

	if err := txTask.Reset(rw.evm, ts); err != nil {
		return &TxResult{
			TxTask: task,
			Err:    err,
			Dep:    state.UnknownDep,
		}
	}
	// Task reset may clear EVM cancellation, so check the worker context afterward.
	if err := rw.ctx.Err(); err != nil {
		return &TxResult{TxTask: task, Err: err, Operational: true}
	}

	if rw.background && rw.chainTx != nil && rw.blockReader != nil {
		rw.installWorkerGetHash(txTask)
	}

	execStart := time.Now()
	result := rw.runWithDepCancel(txTask, ts)
	execDuration := time.Since(execStart)
	// The EVM can return a nil error after cancellation; reject that result.
	if err := rw.ctx.Err(); err != nil {
		return &TxResult{TxTask: task, Err: err, Operational: true}
	}

	if result.TxTask == nil {
		result.TxTask = task
	}
	result.Duration = execDuration

	if txIndex != -1 && !task.IsBlockEnd() {
		result.TraceFroms, result.TraceTos = rw.evm.TakeTraceAddresses()
	}

	return result
}
