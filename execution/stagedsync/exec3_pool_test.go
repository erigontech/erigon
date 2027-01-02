package stagedsync

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/diagnostics/metrics"
	"github.com/erigontech/erigon/execution/blockreplay"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

const poolTestTxs = 64

func loadPoolFixture(t *testing.T) *blockreplay.Fixture {
	t.Helper()
	fx, err := blockreplay.Load("../blockreplay/testdata/block-25604144.gob")
	require.NoError(t, err)
	return fx
}

const counterTxGas = 26010

var counterAddr = common.HexToAddress("0x00000000000000000000000000000000000000d3")

// counterChainFixture rewrites the committed mainnet block into n calls from
// distinct senders to a contract that increments storage slot 0, so every tx
// reads the value its predecessor writes. Each call costs counterTxGas.
func counterChainFixture(t *testing.T, n int) *blockreplay.Fixture {
	t.Helper()
	fx := loadPoolFixture(t)
	orig, err := fx.Block()
	require.NoError(t, err)
	header := orig.HeaderNoCopy()
	template := fx.Accounts[fx.Senders[0]]
	to := counterAddr
	code := []byte{0x5f, 0x54, 0x60, 0x01, 0x01, 0x5f, 0x55, 0x00}
	contract := template
	contract.Nonce = 1
	contract.CodeHash = crypto.Keccak256Hash(code)
	fx.Accounts[to] = contract
	fx.Code[to] = code
	fx.Storage[to] = map[[32]byte][32]byte{{}: uint256.NewInt(1).Bytes32()}
	gasPrice := new(uint256.Int).Mul(header.BaseFee, uint256.NewInt(2))

	txs := make([]types.Transaction, n)
	receipts := make([]*types.Receipt, n)
	senders := make([][20]byte, n)
	for i := range txs {
		sender := common.BigToAddress(uint256.NewInt(uint64(0x5e0000 + i)).ToBig())
		senders[i] = sender
		acct := template
		acct.Nonce = 0
		acct.Balance = uint256.NewInt(1_000_000_000_000_000_000).Bytes32()
		fx.Accounts[sender] = acct
		tx := &types.LegacyTx{
			CommonTx: types.CommonTx{To: &to, GasLimit: 50000, V: *uint256.NewInt(27), R: *uint256.NewInt(1), S: *uint256.NewInt(1)},
			GasPrice: *gasPrice,
		}
		tx.SetSender(accounts.InternAddress(sender))
		txs[i] = tx
		receipts[i] = &types.Receipt{Status: types.ReceiptStatusSuccessful, CumulativeGasUsed: uint64(i+1) * counterTxGas}
	}
	h := types.CopyHeader(header)
	h.GasUsed = uint64(n) * counterTxGas
	zero := uint64(0)
	h.BlobGasUsed = &zero
	block := types.NewBlock(h, txs, nil, receipts, orig.Withdrawals(), nil)

	var buf bytes.Buffer
	require.NoError(t, block.EncodeRLP(&buf))
	fx.BlockRLP = buf.Bytes()
	fx.Senders = senders
	fx.Outputs = nil
	return fx
}

func runPoolReplay(t *testing.T, ctx context.Context, fx *blockreplay.Fixture, workers string, check func(*state.ReaderV3)) error {
	t.Helper()
	t.Setenv("EPHEMERAL_WORKERS", workers)
	r, closeFn := setupEphemeralReplay(t, fx)
	defer closeFn()
	r.ctx = ctx
	tx, doms, _ := r.newDomains(t, fx)
	defer tx.Rollback()
	defer doms.Close()
	if err := r.exec(tx, doms); err != nil {
		return err
	}
	if check != nil {
		check(state.NewReaderV3(doms.AsGetter(tx)))
	}
	return nil
}

type poolCounts struct {
	opens   atomic.Int64
	mu      sync.Mutex
	maxRuns int
}

func (c *poolCounts) runs() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.maxRuns
}

func countPool(t *testing.T) *poolCounts {
	t.Helper()
	c := &poolCounts{}
	poolOnRoTxOpen = func() { c.opens.Add(1) }
	poolOnRun = func(_, runs int) {
		c.mu.Lock()
		c.maxRuns = max(c.maxRuns, runs)
		c.mu.Unlock()
	}
	t.Cleanup(func() { poolOnRoTxOpen, poolOnRun = nil, nil })
	return c
}

func TestPoolReadTxsBoundedByWorkers(t *testing.T) {
	const workers = 4
	fx := loadPoolFixture(t)
	b, err := fx.Block()
	require.NoError(t, err)
	require.Greater(t, len(b.Transactions()), 10*workers)

	c := countPool(t)
	require.NoError(t, runPoolReplay(t, context.Background(), fx, "4", nil))
	opens := c.opens.Load()
	require.Positive(t, opens, "no pool worker opened a read tx: the run measured nothing")
	require.LessOrEqual(t, opens, int64(workers+1), "pool opened more read txs than it has workers (%d txs in the block)", len(b.Transactions()))
}

// The serial pool has one worker: it opens one read tx, and one more after ReopenReadTxs.
func TestPoolWorkerReopensReadTxAfterReopenReadTxs(t *testing.T) {
	fx := loadPoolFixture(t)
	t.Setenv("EPHEMERAL_WORKERS", "1")
	r, closeFn := setupEphemeralReplay(t, fx)
	t.Cleanup(closeFn)
	r.ctx = t.Context()
	tx, doms, _ := r.newDomains(t, fx)
	t.Cleanup(tx.Rollback)
	t.Cleanup(doms.Close)
	c := countPool(t)
	poolOnRoTxOpen = func() {
		if c.opens.Add(1) == 1 {
			doms.ReopenReadTxs()
		}
	}
	require.NoError(t, r.exec(tx, doms))
	require.Equal(t, int64(2), c.opens.Load(), "the worker did not reopen its read tx after ReopenReadTxs")
}

// A task's first poolNamedReruns re-runs wait for their named writer; every later re-run
// waits for the predecessor to commit and so reads committed state: a tx runs at most
// poolNamedReruns+2 times, however long the dependent chain. A re-run that never waits for
// the predecessor scales with the chain towards the incarnation limit (tasks+8) and fails the block.
func TestPoolDependencyChainRunsBoundedByNamedReruns(t *testing.T) {
	fx := counterChainFixture(t, poolTestTxs)
	for _, workers := range []string{"4", "16"} {
		c := countPool(t)
		require.NoError(t, runPoolReplay(t, context.Background(), fx, workers, func(r *state.ReaderV3) {
			counter, _, err := r.ReadAccountStorage(accounts.InternAddress(counterAddr), accounts.InternKey(common.Hash{}))
			require.NoError(t, err)
			require.Equal(t, uint64(poolTestTxs+1), counter.Uint64(), "the chain lost an increment with %s workers", workers)
		}))
		require.Positive(t, c.opens.Load(), "no pool worker ran: the run measured nothing")
		require.LessOrEqual(t, c.runs(), poolNamedReruns+2, "a tx in a %d-call chain ran more than %d times with %s workers", poolTestTxs, poolNamedReruns+2, workers)
	}
}

func sumExecMetric(cv *metrics.CounterVec, labels ...string) float64 {
	var total float64
	for _, mode := range []string{"newpayload", "applyingblocks", "other"} {
		total += cv.WithLabelValues(append([]string{mode}, labels...)...).GetValue()
	}
	return total
}

func TestExecBlockGaugesCountAReplayedBlockOnce(t *testing.T) {
	disableExecGaugeReset()
	fx := counterChainFixture(t, poolTestTxs)
	for _, workers := range []string{"1", "4"} {
		t.Run(workers, func(t *testing.T) {
			blocks := mxExecBlocks.GetValue()

			require.NoError(t, runPoolReplay(t, context.Background(), fx, workers, nil))

			require.Equal(t, 1.0, mxExecBlocks.GetValue()-blocks)
			require.Equal(t, float64(poolTestTxs), mxExecTxnPerBlock.GetValue())
		})
	}
}

func TestExecBlockGaugeSkipsARejectedBlock(t *testing.T) {
	disableExecGaugeReset()
	fx := counterChainFixture(t, poolTestTxs)
	sender := fx.Accounts[fx.Senders[0]]
	sender.Nonce = 1
	fx.Accounts[fx.Senders[0]] = sender
	blocks := mxExecBlocks.GetValue()

	require.ErrorIs(t, runPoolReplay(t, context.Background(), fx, "4", nil), rules.ErrInvalidBlock)

	require.Equal(t, blocks, mxExecBlocks.GetValue())
}

// The first tx runs only after the last one has started. A worker starts the last tx only after an
// earlier one finished, so a later tx has read the counter before the first tx writes it, and must re-run.
func TestPoolRepeatMetricsCountInPoolReruns(t *testing.T) {
	var runs, reruns atomic.Int64
	lastStarted := make(chan struct{})
	poolOnRun = func(tx, run int) {
		runs.Add(1)
		if run > 1 {
			reruns.Add(1)
		}
		switch {
		case tx == poolTestTxs-1 && run == 1:
			close(lastStarted)
		case tx == 0 && run == 1:
			select {
			case <-lastStarted:
			case <-time.After(time.Minute):
				t.Error("the last tx did not start while the first tx waited")
			}
		}
	}
	t.Cleanup(func() { poolOnRun = nil })
	execsBefore, repeatsBefore := sumExecMetric(mxExecsTotal), sumExecMetric(mxRepeatsTotal)
	abortsBefore := sumExecMetric(mxDiscardsTotal, "abort")

	require.NoError(t, runPoolReplay(t, context.Background(), counterChainFixture(t, poolTestTxs), "16", nil))

	require.Equal(t, float64(runs.Load()), sumExecMetric(mxExecsTotal)-execsBefore, "exec_execs_total must count every run")
	require.Equal(t, float64(reruns.Load()), sumExecMetric(mxRepeatsTotal)-repeatsBefore, "exec_repeats_total must count every in-pool re-run")

	aborts := sumExecMetric(mxDiscardsTotal, "abort") - abortsBefore
	t.Logf("runs=%d reruns=%d aborts=%v", runs.Load(), reruns.Load(), aborts)
	require.Positive(t, reruns.Load(), "the counter chain must re-run")
	require.Positive(t, aborts, "the counter chain must abort on an unfinished write")
}

func TestPoolReexecSignalRequeuesParkedTask(t *testing.T) {
	pe := &parallelExecutor{}
	pe.doms = &execctx.SharedDomains{}
	pe.workersCtx = t.Context()
	pe.pool = newTaskPool(pe, nil)
	be := newBlockExec(1, common.Hash{}, new(protocol.GasPool).AddGas(1), nil, discardConsumers(1), false, nil)
	be.pool = pe.pool
	pt := &poolTask{be: be, tv: &exec.TxTask{BlockContext: &exec.BlockContext{}, Index: 0}, next: psReexec, parked: true}
	be.poolTasks = []*poolTask{pt}

	be.signalSelfLoopReexec(0, -1)
	require.False(t, pt.parked, "the re-exec signal left the task parked")
	require.Equal(t, 1, pe.pool.queue.Len(), "the re-exec signal did not queue the task on the pool")
	require.Same(t, pt, pe.pool.pop())
	require.Equal(t, int64(1), pe.reruns[rerunInvalid].Load(), "a requeued parked task counts one apply-loop rejection")

	be.signalSelfLoopReexec(0, -1)
	require.True(t, pt.pending, "a signal for a running task must latch")
	require.Equal(t, 0, pe.pool.queue.Len(), "a signal for a running task queued it a second time")

	pt.fin = true
	pt.pending = false
	be.signalSelfLoopReexec(0, -1)
	require.False(t, pt.pending, "a finalized task must ignore the signal")
	require.Equal(t, 0, pe.pool.queue.Len())
}

func TestPoolShutdownMidBlockDoesNotHang(t *testing.T) {
	fx := loadPoolFixture(t)
	t.Setenv("EPHEMERAL_WORKERS", "4")
	r, closeFn := setupEphemeralReplay(t, fx)
	t.Cleanup(closeFn)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	r.ctx = ctx
	tx, doms, _ := r.newDomains(t, fx)
	t.Cleanup(tx.Rollback)
	t.Cleanup(doms.Close)
	c := countPool(t)
	poolOnRoTxOpen = func() {
		c.opens.Add(1)
		cancel()
	}
	done := make(chan error, 1)
	go func() { done <- r.exec(tx, doms) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("ExecV3 did not return within 30s after workersCtx was cancelled mid-block")
	}
	require.Positive(t, c.opens.Load(), "no pool worker ran before the cancel: the run measured nothing")
}

func newPoolUnit(t *testing.T, tasks int) (*parallelExecutor, *blockExecutor) {
	t.Helper()
	pe := &parallelExecutor{}
	pe.doms = &execctx.SharedDomains{}
	pe.workersCtx = t.Context()
	pe.results = make(chan *exec.TxResult, 8)
	pe.pool = newTaskPool(pe, nil)
	be := newBlockExec(1, common.Hash{}, new(protocol.GasPool).AddGas(1), nil, discardConsumers(1), false, nil)
	be.pool = pe.pool
	be.committedFrontier.Store(-1)
	be.poolTasks = make([]*poolTask, tasks)
	be.runInc = make([]atomic.Int64, tasks)
	be.noDeferredCredits = make([]atomic.Bool, tasks)
	for i := range tasks {
		be.tasks = append(be.tasks, &exec.TxTask{BlockContext: &exec.BlockContext{}, TxIndex: i, Index: i})
	}
	return pe, be
}

func newPoolUnitTask(be *blockExecutor, i int) *poolTask {
	tv := *be.tasks[i]
	tv.BlockContext = &exec.BlockContext{Header: &types.Header{Number: *uint256.NewInt(1)}}
	tv.TxIndex = i
	pt := &poolTask{be: be, tv: &tv}
	be.poolTasks[i] = pt
	return pt
}

func requireOperational(t *testing.T, pe *parallelExecutor, msg string) *exec.TxResult {
	t.Helper()
	select {
	case r := <-pe.results:
		require.True(t, r.Operational, "result is not operational: %v", r.Err)
		require.ErrorContains(t, r.Err, msg)
		return r
	default:
		require.FailNow(t, "no operational result was sent", "want an error containing %q", msg)
		return nil
	}
}

func TestPoolStepConsumesSignalLatchedBeforePark(t *testing.T) {
	for _, pending := range []bool{true, false} {
		pe, be := newPoolUnit(t, 3)
		pt := newPoolUnitTask(be, 2)
		pt.next = psRecheck
		pt.result = &exec.TxResult{}
		if pending {
			be.signalSelfLoopReexec(2, 1)
		}

		pt.step(pe.pool, nil)

		require.Len(t, pe.results, 1, "the validated result was not sent")
		if pending {
			require.False(t, pt.parked, "a task parked although a re-exec signal arrived before it parked")
			require.False(t, pt.pending, "the latched signal was not consumed")
			require.Equal(t, []*poolTask{pt}, be.wakeAt[1], "a re-exec signal re-runs the task after its predecessor commits")
			require.Empty(t, be.wakeValidated, "a predecessor wait is not a named-writer wait")
		} else {
			require.True(t, pt.parked, "a task with no signal must park")
			require.Empty(t, be.wakeAt)
			require.Empty(t, be.wakeValidated)
		}
		wantInvalid := int64(0)
		if pending {
			wantInvalid = 1
		}
		require.Equal(t, wantInvalid, pe.reruns[rerunInvalid].Load(), "a re-exec signal counts one apply-loop rejection")
	}
}

func TestPoolSignalWaitsForPredecessorCommit(t *testing.T) {
	pe, be := newPoolUnit(t, 3)
	pt := newPoolUnitTask(be, 2)
	pt.next = psReexec
	pt.parked = true

	be.signalSelfLoopReexec(2, 1)
	require.Equal(t, 0, pe.pool.queue.Len(), "a re-exec signal queued the task before its predecessor committed")
	require.Equal(t, []*poolTask{pt}, be.wakeAt[1])

	be.committedFrontier.Store(1)
	be.signalCommitted(1)
	require.Equal(t, 1, pe.pool.queue.Len(), "the predecessor's commit did not queue the task")
}

func TestPoolIncarnationLimitIsOperational(t *testing.T) {
	pe, be := newPoolUnit(t, 3)
	pt := newPoolUnitTask(be, 1)
	limit := len(be.tasks) + 8
	pt.tv.Incarnation = state.Incarnation(limit - 1)

	require.True(t, pt.bumpInc(pe.pool), "incarnation %d is within the limit %d", limit, limit)
	require.Empty(t, pe.results)

	require.False(t, pt.bumpInc(pe.pool), "incarnation %d is past the limit %d", limit+1, limit)
	requireOperational(t, pe, "exceeded the self-loop incarnation limit")
}

func TestPoolRerunAfterWaitsForPredecessorAfterNamedReruns(t *testing.T) {
	for _, tc := range []struct {
		reruns, target int
		named          bool
	}{{0, 0, true}, {poolNamedReruns - 1, 0, true}, {poolNamedReruns, 1, false}} {
		_, be := newPoolUnit(t, 3)
		pt := newPoolUnitTask(be, 2)
		pt.reruns = tc.reruns

		require.False(t, pt.rerunAfter(0), "the task must wait, not re-run in place")
		waiters := be.wakeAt
		if tc.named {
			waiters = be.wakeValidated
		}
		require.Equal(t, []*poolTask{pt}, waiters[tc.target], "after %d named re-runs", tc.reruns)
		require.Equal(t, psReexec, pt.next)
	}
}

// A named re-run waits for its writer to validate, not for every lower task to commit: waiting on
// the in-order commit frontier runs the readers of independent writers one after another.
func TestPoolNamedRerunWakesWhenWriterValidates(t *testing.T) {
	pe, be := newPoolUnit(t, 4)
	pt := newPoolUnitTask(be, 3)

	require.False(t, pt.rerunAfter(1), "the task must wait for its writer")
	require.Equal(t, 0, pe.pool.queue.Len())

	be.signalValidated(1)
	require.Equal(t, 1, pe.pool.queue.Len(), "the writer validated but the frontier-behind reader stayed parked")
	require.Same(t, pt, pe.pool.pop())

	pt2 := newPoolUnitTask(be, 2)
	require.False(t, pt2.rerunAfter(1), "a dependency that survives the writer's validation waits for its commit")

	be.signalSelfLoopReexec(1, 0)
	pt3 := newPoolUnitTask(be, 3)
	require.False(t, pt3.rerunAfter(1), "a writer queued to re-execute is no longer validated")
}

type failingRoDB struct {
	kv.TemporalRwDB
	err error
}

func (d failingRoDB) BeginTemporalRo(context.Context) (kv.TemporalTx, error) { return nil, d.err }

func TestPoolRoTxOpenFailureIsOperational(t *testing.T) {
	pe, be := newPoolUnit(t, 3)
	boom := errors.New("read tx limit")
	pe.cfg.db = failingRoDB{err: boom}
	pt := newPoolUnitTask(be, 1)

	require.False(t, pt.run(pe.pool, &poolWorker{}))
	r := requireOperational(t, pe, "open roTx")
	require.ErrorIs(t, r.Err, boom)
}

func TestPoolStepPanicIsOperational(t *testing.T) {
	pe, be := newPoolUnit(t, 3)
	pt := newPoolUnitTask(be, 1)
	pt.next = psRun

	pt.step(pe.pool, &poolWorker{tx: &accountReadsTx{}})
	requireOperational(t, pe, "self-loop worker panic (block 1 tx 1): self-loop: tx 1 run at incarnation 0 <= last-run 0")
}

func TestPoolBALSeededBlockMatchesUnseeded(t *testing.T) {
	prevAssert := dbg.AssertEnabled
	dbg.AssertEnabled = true
	t.Cleanup(func() { dbg.AssertEnabled = prevAssert })
	fx := loadPoolFixture(t)
	require.NotNil(t, fx.Outputs)
	t.Setenv("EPHEMERAL_WORKERS", "4")
	r, closeFn := setupEphemeralReplay(t, fx)
	t.Cleanup(closeFn)
	var captured types.BlockAccessList
	r.cfg.vmConfig.Tracer = &tracing.Hooks{
		OnBlockAccessList: func(_ uint64, bal types.BlockAccessList) { captured = bal },
	}

	derive := func(seed types.BlockAccessList) types.BlockAccessList {
		captured = nil
		tx, doms, ws := r.newDomains(t, fx)
		defer tx.Rollback()
		defer doms.Close()
		require.NoError(t, r.execSeeded(tx, doms, seed))
		require.NoError(t, r.verify(tx, doms, ws, fx.Outputs))
		require.ErrorContains(t, r.verify(tx, doms, ws, &blockreplay.Outputs{}), "write-set has extra writes")
		require.NotNil(t, captured, "no BAL derived")
		return captured
	}
	unseeded := derive(nil)
	seeded := derive(unseeded)
	require.Equal(t, unseeded.Hash(), seeded.Hash(), "executing against a seeded versionMap changed the derived BAL")
}

func TestPoolSettleWaitsForReadTargetUnlessBAL(t *testing.T) {
	for _, hasBAL := range []bool{false, true} {
		pe, be := newPoolUnit(t, 3)
		be.blockState.HasBAL = hasBAL
		pt := newPoolUnitTask(be, 2)

		require.False(t, pt.settle(pe.pool, &exec.TxResult{}, 0, -1))

		if hasBAL {
			require.Len(t, pe.results, 1, "a BAL block must send the validated result at once, without a second validation")
			require.True(t, pt.parked)
			require.Empty(t, be.wakeAt)
		} else {
			require.Equal(t, psRecheck, pt.next)
			require.Empty(t, pe.results)
			require.Equal(t, []*poolTask{pt}, be.wakeAt[0], "a non-BAL block must wait for the read target to commit")
		}
	}
}

func TestPoolAfterRunReusesVerdictOnlyWhenTargetCommitted(t *testing.T) {
	for _, frontier := range []int64{0, -1} {
		pe, be := newPoolUnit(t, 3)
		be.committedFrontier.Store(frontier)
		addr := accounts.InternAddress(common.HexToAddress("0xaa"))
		key := accounts.InternKey(common.HexToHash("0x01"))
		writer := state.Version{TxIndex: 0}
		writes := newWS().stor(addr, key, writer, *uint256.NewInt(7)).build()
		be.blockState.FlushWrites(writes, false)
		be.blockState.MarkWritesValidated(writes, nil)
		pt := newPoolUnitTask(be, 2)
		pt.tv.Incarnation = 1
		res := &exec.TxResult{Dep: -1, TxOut: &state.WriteSet{}}
		res.TxIn.SetHeader(addr, state.StoragePath, key, state.ReadHeader{Source: state.MapRead, Version: writer})

		require.False(t, pt.afterRun(pe.pool, res, false), "the worker must not take another step")

		if frontier == 0 {
			require.Len(t, pe.results, 1, "a read target committed before the scan must not be rechecked")
			require.Empty(t, be.wakeAt)
		} else {
			require.Empty(t, pe.results)
			require.Equal(t, psRecheck, pt.next)
			require.Equal(t, []*poolTask{pt}, be.wakeAt[0], "an uncommitted read target must be rechecked after its commit")
		}
	}
}

// A run's code read from storage aliases the worker's read tx, which ensureTx may reopen before the exec loop reads
// the result: the worker hands the result off with the code hash only.
func TestPoolResultKeepsNoStorageCodeBytes(t *testing.T) {
	pe, be := newPoolUnit(t, 4)
	pt := newPoolUnitTask(be, 3)
	pt.tv.Incarnation = 1
	addr := accounts.InternAddress(common.Address{19: 1})
	code := accounts.NewCode([]byte{0x60, 0x00})
	res := &exec.TxResult{Dep: 1}
	res.TxIn.SetCode(addr, state.VersionedRead[accounts.Code]{ReadHeader: state.ReadHeader{Source: state.StorageRead}, Val: code})

	require.False(t, pt.afterRun(pe.pool, res, false))
	got, ok := res.TxIn.GetCode(addr)
	require.True(t, ok)
	require.Nil(t, got.Val.Bytes)
	require.Equal(t, code.Hash, got.Val.Hash)
}

// A run that recorded a read dependency is void whatever it returned: a cancelled frame tx returns an error, and its
// re-run must still wait for the named writer, not for the whole lower prefix.
func TestPoolDependencyVerdictWinsOverTheRunError(t *testing.T) {
	pe, be := newPoolUnit(t, 4)
	pt := newPoolUnitTask(be, 3)
	pt.tv.Incarnation = 1
	res := &exec.TxResult{Err: errors.New("frame execution cancelled"), Dep: 1}

	require.False(t, pt.afterRun(pe.pool, res, false), "the task must wait for its writer")
	require.Equal(t, []*poolTask{pt}, be.wakeValidated[be.taskIndexOf(1)])
	require.Empty(t, be.wakeAt, "a dependency verdict is not a predecessor wait")
}

// A fee recipient's cells stay provisional after its writer validates, so a re-run named on that
// writer waits for the writer's commit instead of re-reading the same provisional cell.
func TestNamedRerunWaitsForAFeeRecipientCellToSettle(t *testing.T) {
	_, be := newPoolUnit(t, 4)
	pt := newPoolUnitTask(be, 3)
	feeRecipient := accounts.ZeroAddress
	writer := state.Version{TxIndex: 1}
	balance := *uint256.NewInt(7)

	be.blockState.WriteBalance(feeRecipient, writer, balance, false)
	writes := &state.WriteSet{}
	writes.SetBalance(feeRecipient, &state.VersionedWrite[uint256.Int]{
		WriteHeader: state.WriteHeader{Address: feeRecipient, Path: state.BalancePath, Version: writer},
		Val:         balance,
	})
	be.blockState.MarkWritesValidated(writes, func(addr accounts.Address) bool { return addr == feeRecipient })
	be.signalValidated(1)
	_, read, _ := be.blockState.ReadBalance(feeRecipient, 3)
	require.Equal(t, state.MVReadResultDependency, read.Status())
	require.Equal(t, 1, read.DepIdx())
	require.False(t, pt.rerunAfter(read.DepIdx()), "validation did not settle the fee recipient cell, so the reader must wait")
	be.signalCommitted(0)
	require.Zero(t, be.pool.queue.Len(), "the reader waits for its writer, not for an earlier commit")
	be.signalCommitted(1)
	require.Same(t, pt, be.pool.pop())
}

func TestPoolLatchedSignalKeepsHighestNamedTarget(t *testing.T) {
	for _, capped := range []bool{false, true} {
		pe, be := newPoolUnit(t, 4)
		pt := newPoolUnitTask(be, 3)
		pt.next = psRecheck
		pt.result = &exec.TxResult{}
		if capped {
			pt.reruns = poolNamedReruns
		}
		be.signalSelfLoopReexec(3, 1)
		be.signalSelfLoopReexec(3, 0)

		pt.step(pe.pool, nil)

		require.False(t, pt.pending, "the latched signal was not consumed")
		if capped {
			require.Equal(t, []*poolTask{pt}, be.wakeAt[2], "past the named-rerun limit the re-run waits for tx-1")
		} else {
			require.Equal(t, []*poolTask{pt}, be.wakeAt[1], "a latched re-run waits for the highest named writer")
		}
	}
}

func TestPoolSenderTouchRetriesBeforePredecessorCommit(t *testing.T) {
	a := accounts.InternAddress(common.HexToAddress("0xa1"))
	b := accounts.InternAddress(common.HexToAddress("0xb1"))
	d := newDepsTest(t, valueTransfers([]accounts.Address{a, b}, []accounts.Address{b, a}))
	pt := d.be.poolTasks[d.tx(1)]
	require.NotNil(t, pt)
	require.True(t, pt.tv.ChargesSenderAtValidation(0))
	require.Less(t, d.be.frontier(), d.tx(0))
	result := &exec.TxResult{Dep: -1, TxOut: &state.WriteSet{}}
	result.TxIn.SetNonce(b, state.VersionedRead[uint64]{})

	require.True(t, pt.afterRun(d.pe.pool, result, false))
	require.Equal(t, psReexec, pt.next)
	require.Equal(t, 1, pt.reruns)
	require.Empty(t, d.be.wakeAt)
	require.True(t, pt.bumpInc(d.pe.pool))
	require.False(t, pt.tv.ChargesSenderAtValidation(int(pt.tv.Incarnation)))

	result.Err = errors.New("nonce too high")
	require.False(t, pt.afterRun(d.pe.pool, result, false))
	require.Equal(t, []*poolTask{pt}, d.be.wakeAt[d.tx(0)])
}

func TestPoolSenderErrorWaitsForPredecessorCommit(t *testing.T) {
	a := accounts.InternAddress(common.HexToAddress("0xa1"))
	b := accounts.InternAddress(common.HexToAddress("0xb1"))
	d := newDepsTest(t, valueTransfers([]accounts.Address{a, a}, []accounts.Address{b, b}))
	pt := d.be.poolTasks[d.tx(1)]
	require.NotNil(t, pt)
	require.True(t, pt.tv.ChargesSenderAtValidation(0))
	result := &exec.TxResult{Dep: -1, Err: errors.New("nonce too high")}

	require.False(t, pt.afterRun(d.pe.pool, result, false))
	require.Equal(t, []*poolTask{pt}, d.be.wakeAt[d.tx(0)])
}
