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

package stagedsync

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/blockreplay"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

func heavyTestSender(i int) common.Address {
	var a common.Address
	a[0] = 0x20
	binary.BigEndian.PutUint32(a[16:], uint32(i+1))
	return a
}

func makeHeavyTestTx(i int, gasLimit uint64, to common.Address) *types.LegacyTx {
	tx := &types.LegacyTx{
		CommonTx: types.CommonTx{To: &to, GasLimit: gasLimit},
		GasPrice: *uint256.NewInt(1),
	}
	tx.SetSender(accounts.InternAddress(heavyTestSender(i)))
	return tx
}

func makeHeavyTestBlock(numTx int, gasLimits map[int]uint64, to common.Address) types.Transactions {
	txs := make(types.Transactions, numTx)
	for i := range numTx {
		gl := uint64(100_000)
		if g, ok := gasLimits[i]; ok {
			gl = g
		}
		txs[i] = makeHeavyTestTx(i, gl, to)
	}
	return txs
}

func submitAndReadBlock(execCtx context.Context, pe *parallelExecutor, req *execRequest, applyResults <-chan applyResult) *blockResult {
	select {
	case pe.execRequests <- req:
	case <-execCtx.Done():
	}
	for ar := range applyResults {
		if br, ok := ar.(*blockResult); ok {
			return br
		}
	}
	return nil
}

func setupHeavyScheduleTest(t *testing.T, txs types.Transactions, workers int, blockGasLimit uint64) (*parallelExecutor, *blockExecutor, kv.TemporalTx) {
	t.Helper()
	return setupHeavyScheduleTestAt(t, txs, workers, blockGasLimit, 0, 0)
}

func setupHeavyScheduleTestAt(t *testing.T, txs types.Transactions, workers int, blockGasLimit uint64, firstTxNum, initialTxNum uint64) (*parallelExecutor, *blockExecutor, kv.TemporalTx) {
	t.Helper()
	chainSpec, _ := chainspec.ChainSpecByName(networkname.Mainnet)
	db := newResumeTestDB(t)
	pe, roTx := newResumeTestExec(t, db, chainSpec.Config)
	pe.workerCount = workers

	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: blockGasLimit}
	bc := &exec.BlockContext{
		Header:          header,
		EvmBlockContext: evmtypes.BlockContext{BlockNumber: 1},
		Config:          chainSpec.Config,
		Txs:             txs,
	}
	req := &execRequest{
		blockNum:     1,
		blockContext: bc,
		gasPool:      new(protocol.GasPool).AddGas(header.GasLimit),
		firstTxNum:   firstTxNum,
		initialTxNum: initialTxNum,
		consumers:    discardConsumers(len(txs) + 16),
	}
	require.NoError(t, pe.processRequest(req, roTx))
	return pe, pe.blockExecutors[1], roTx
}

func nonNilTaskIndexes(tasks []*poolTask, first int) []int {
	var admitted []int
	for taskIdx, task := range tasks {
		if task != nil && taskIdx >= first {
			admitted = append(admitted, taskIdx)
		}
	}
	return admitted
}

func TestScheduleExecutionDispatchesLateHeavyTxPastWindow(t *testing.T) {
	contract := common.HexToAddress("0xc000000000000000000000000000000000000002")
	txs := makeHeavyTestBlock(250, map[int]uint64{
		10: 15_000_000, 150: 3_500_000, 160: 4_000_000, 170: 10_000_000,
		190: 5_000_000, 210: 12_000_000, 220: 8_000_000, 240: 4_500_000,
	}, contract)
	pe, be, _ := setupHeavyScheduleTest(t, txs, 16, 100_000_000)

	want := make([]int, 128, 132)
	for i := range want {
		want[i] = i
	}
	want = append(want, 171, 191, 211, 221)
	require.Equal(t, want, nonNilTaskIndexes(be.poolTasks, 0))
	for i, task := range be.poolTasks {
		require.Equal(t, task != nil, be.execTasks.checkInProgress(i))
		require.Equal(t, task == nil, be.execTasks.checkPending(i))
	}
	early := be.poolTasks[211]
	be.signalCommitted(211 - dispatchWindow(pe.workerCount))
	be.scheduleExecution(pe)
	require.Same(t, early, be.poolTasks[211])
	require.NotNil(t, be.poolTasks[210])
}

func TestScheduleExecutionResumesWithOffsetAndStableHeavyTies(t *testing.T) {
	contract := common.HexToAddress("0xc000000000000000000000000000000000000004")
	txs := makeHeavyTestBlock(250, map[int]uint64{
		160: 10_000_000, 170: 10_000_000, 180: 10_000_000, 190: 10_000_000, 200: 10_000_000,
	}, contract)
	_, be, _ := setupHeavyScheduleTestAt(t, txs, 16, 100_000_000, 100, 120)

	require.Equal(t, 20, be.tasks[0].TxIndex)
	require.Equal(t, []int{140, 150, 160, 170}, nonNilTaskIndexes(be.poolTasks, be.dispatchLimit(16)+1))
}

func TestScheduleExecutionEarlyHeavyBudgetCapAndFrameExclusion(t *testing.T) {
	contract := common.HexToAddress("0xc000000000000000000000000000000000000006")

	t.Run("floor_boundary", func(t *testing.T) {
		txs := makeHeavyTestBlock(250, map[int]uint64{180: 3_500_000, 181: 4_000_000}, contract)
		_, be, _ := setupHeavyScheduleTest(t, txs, 16, 30_000_000)
		require.Nil(t, be.poolTasks[181], "3.5 Mgas tx below 4 Mgas floor must stay pending")
		require.NotNil(t, be.poolTasks[182], "4 Mgas tx at exact floor must dispatch early")
	})

	t.Run("gas_budget_and_over_block_limit", func(t *testing.T) {
		txs := makeHeavyTestBlock(250, map[int]uint64{
			150: 30_000_000, 170: 12_000_000, 190: 10_000_000, 210: 8_000_000, 230: 5_000_000,
		}, contract)
		_, be, _ := setupHeavyScheduleTest(t, txs, 16, 27_000_000)

		require.Equal(t, []int{171, 191}, nonNilTaskIndexes(be.poolTasks, be.dispatchLimit(16)+1))
	})

	t.Run("frame_tx_excluded", func(t *testing.T) {
		txs := makeHeavyTestBlock(250, map[int]uint64{180: 6_000_000}, contract)
		txs[160] = &types.FrameTransaction{
			SenderAddress: heavyTestSender(160),
			Frames:        []types.Frame{{Limits: mdgas.MdGas{Execution: 10_000_000}}},
		}
		txs[161] = &types.FrameTransaction{
			SenderAddress: heavyTestSender(161),
			Frames:        []types.Frame{{Limits: mdgas.MdGas{Execution: math.MaxUint64, State: 1}}},
		}
		_, be, _ := setupHeavyScheduleTest(t, txs, 16, 30_000_000)

		require.Equal(t, []int{181}, nonNilTaskIndexes(be.poolTasks, be.dispatchLimit(16)+1))
	})

	t.Run("worker_capacity_cap", func(t *testing.T) {
		gasLimits := map[int]uint64{
			150: 10_000_000, 160: 9_000_000, 170: 8_000_000, 180: 7_000_000, 190: 6_000_000,
		}
		ordered := []int{151, 161, 171, 181}
		for _, tc := range []struct{ workers, n int }{
			{1, 0}, {2, 0}, {3, 0}, {4, 1}, {7, 1}, {8, 2}, {12, 3}, {16, 4}, {20, 4}, {32, 4},
		} {
			t.Run(fmt.Sprintf("workers=%d", tc.workers), func(t *testing.T) {
				txs := makeHeavyTestBlock(250, gasLimits, contract)
				_, be, _ := setupHeavyScheduleTest(t, txs, tc.workers, 100_000_000)
				require.ElementsMatch(t, ordered[:tc.n], nonNilTaskIndexes(be.poolTasks, be.dispatchLimit(tc.workers)+1))
			})
		}
	})
}

func TestScheduleExecutionRespectsDependencyOnLateHeavyTx(t *testing.T) {
	contract := common.HexToAddress("0xc000000000000000000000000000000000000003")
	txs := makeHeavyTestBlock(250, map[int]uint64{210: 10_000_000}, contract)
	txs[50].(*types.LegacyTx).Value = *uint256.NewInt(1)
	txs[210].(*types.LegacyTx).Value = *uint256.NewInt(1)

	pe, be, roTx := setupHeavyScheduleTest(t, txs, 16, 100_000_000)

	require.True(t, be.execTasks.isBlocked(211))
	require.Nil(t, be.poolTasks[211])

	resTask := *be.tasks[51]
	res := &exec.TxResult{
		TxTask:          &resTask,
		TxIn:            state.ReadSet{},
		TxOut:           &state.WriteSet{},
		ExecutionResult: evmtypes.ExecutionResult{ReceiptGasUsed: 100_000},
	}
	blockRes, err := be.nextResult(context.Background(), pe, res, roTx)
	require.NoError(t, err)
	require.Nil(t, blockRes)

	require.False(t, be.execTasks.isBlocked(211))
	require.NotNil(t, be.poolTasks[211])
	require.True(t, be.execTasks.checkInProgress(211))
}

func TestParallelLateHeavyTxStartsEarlyAndHandlesConflict(t *testing.T) {
	const numTx = 250
	const earlyIdx = 10
	const lateIdx = 210

	fx := counterChainFixture(t, numTx, func(_ *blockreplay.Fixture, h *types.Header, txs []types.Transaction) {
		h.GasLimit = 30_000_000
		txs[earlyIdx].(*types.LegacyTx).GasLimit = 10_000_000
		txs[lateIdx].(*types.LegacyTx).GasLimit = 10_000_000
	})

	lateStarted := make(chan struct{})
	var lateOnce sync.Once
	var earlySawLate atomic.Bool
	var lateRuns atomic.Int64

	poolOnRun = func(tx, run int) {
		if tx == lateIdx {
			lateRuns.Add(1)
			lateOnce.Do(func() { close(lateStarted) })
		}
		if tx == earlyIdx && run == 1 {
			select {
			case <-lateStarted:
				earlySawLate.Store(true)
			case <-time.After(2 * time.Second):
			}
		}
	}
	t.Cleanup(func() { poolOnRun = nil })

	err := runPoolReplay(t, t.Context(), fx, "16", func(r *state.ReaderV3) {
		counter, _, rerr := r.ReadAccountStorage(accounts.InternAddress(counterAddr), accounts.InternKey(common.Hash{}))
		require.NoError(t, rerr)
		require.Equal(t, uint64(numTx+1), counter.Uint64())
	})
	require.NoError(t, err)
	require.True(t, earlySawLate.Load(), "late heavy tx must start while early heavy tx is running")
	require.GreaterOrEqual(t, lateRuns.Load(), int64(2), "late heavy tx must re-run after earlier counter writes")
}

func newHeavyTestDB(t testing.TB, contractRaw common.Address, numTx int) kv.TemporalRwDB {
	t.Helper()
	db := newExecTestDB(t)

	seedResumeTestDB(t, db, func(putter kv.TemporalPutDel) error {
		cAcc := accounts.NewAccount()
		cAcc.Balance = *uint256.NewInt(1_000_000_000_000)
		cAcc.CodeHash = accounts.InternCodeHash(common.Hash{1})
		if err := putter.DomainPut(kv.AccountsDomain, contractRaw[:], accounts.SerialiseV3(&cAcc), 0, nil); err != nil {
			return err
		}
		sAcc := accounts.NewAccount()
		sAcc.Balance = *uint256.NewInt(1_000_000_000_000)
		enc := accounts.SerialiseV3(&sAcc)
		for i := range numTx {
			s := heavyTestSender(i)
			if err := putter.DomainPut(kv.AccountsDomain, s[:], enc, 0, nil); err != nil {
				return err
			}
		}
		return nil
	})
	return db
}

func runHeavyBlock(t testing.TB, db kv.TemporalRwDB, cfg *chain.Config, txs types.Transactions, workers int, override func(*parallelExecutor, *exec.TxTask, *state.TransactionState) *exec.TxResult) *blockResult {
	t.Helper()
	ctx := t.Context()
	roTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()

	discardLog := log.New()
	discardLog.SetHandler(log.DiscardHandler())
	domains, err := execctx.NewSharedDomains(ctx, roTx, discardLog)
	require.NoError(t, err)
	defer domains.Close()

	pe := newSimExecutor(cfg, db, domains, discardLog)
	pe.workerCount = workers
	pe.prevBlocks = state.NewPrevBlockList()
	applyResults := make(chan applyResult, len(txs)+16)
	pe.consumers = newResultStream()
	pe.consumers.register("applyResults", applyResults)

	execCtx, executorCancel, err := pe.run(ctx)
	require.NoError(t, err)
	defer executorCancel(nil)

	for _, w := range pe.execWorkers {
		w.SetExecuteOverride(func(task *exec.TxTask, _ *vm.EVM, ts *state.TransactionState) *exec.TxResult {
			return override(pe, task, ts)
		})
	}

	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 100_000_000}
	bc := &exec.BlockContext{
		Header:          header,
		EvmBlockContext: evmtypes.BlockContext{BlockNumber: 1},
		Txs:             txs,
		Config:          cfg,
		Engine:          pe.cfg.engine,
		Logger:          discardLog,
	}
	req := &execRequest{
		blockNum:     1,
		blockContext: bc,
		gasPool:      new(protocol.GasPool).AddGas(header.GasLimit),
		firstTxNum:   0,
		initialTxNum: 0,
		consumers:    pe.consumers,
	}
	b, bench := t.(*testing.B)
	if bench {
		b.StartTimer()
	}
	blkRes := submitAndReadBlock(execCtx, pe, req, applyResults)
	if bench {
		b.StopTimer()
	}
	pe.cancelExecLoop(nil)
	require.NoError(t, pe.wait())
	require.NotNil(t, blkRes)
	require.NoError(t, blkRes.Err)
	return blkRes
}

func TestParallelEarlyHeavyRetryHeldUntilOrdinaryWindow(t *testing.T) {
	contractRaw := common.HexToAddress("0xc000000000000000000000000000000000000007")
	contractAddr := accounts.InternAddress(contractRaw)
	earlyDoneKey := accounts.InternKey(common.HexToHash("0x1111"))
	conflictKey := accounts.InternKey(common.HexToHash("0x2222"))
	resultKey := accounts.InternKey(common.HexToHash("0x3333"))

	const (
		numTx       = 250
		workers     = 8
		earlyIdx    = 10
		conflictIdx = 40
		gateIdx     = 100
		lateIdx     = 210
	)
	lateTaskIdx := lateIdx + 1
	minWindowFrontier := lateTaskIdx - dispatchWindow(workers)

	lateRun1Read := make(chan struct{})
	lateRun2Started := make(chan struct{})
	var run1Once, run2Once sync.Once
	var earlySawLateRun1 atomic.Bool
	var gateSawLateRun2 atomic.Bool
	var mu sync.Mutex
	var lateStartFrontiers []int

	override := func(pe *parallelExecutor, txTask *exec.TxTask, ts *state.TransactionState) *exec.TxResult {
		txIdx := txTask.TxIndex
		if txIdx < 0 || txTask.IsBlockEnd() {
			return &exec.TxResult{Dep: ts.DepTxIndex()}
		}
		switch txIdx {
		case earlyIdx:
			select {
			case <-lateRun1Read:
				earlySawLateRun1.Store(true)
			case <-time.After(2 * time.Second):
			}
			_ = ts.SetState(contractAddr, earlyDoneKey, *uint256.NewInt(1))
		case conflictIdx:
			v, _ := ts.GetState(contractAddr, earlyDoneKey)
			if dep := ts.DepTxIndex(); dep >= 0 {
				return &exec.TxResult{Dep: dep}
			}
			if v.Uint64() == 1 {
				_ = ts.SetState(contractAddr, conflictKey, *uint256.NewInt(42))
			}
		case gateIdx:
			pe.RLock()
			be := pe.blockExecutors[txTask.BlockNumber()]
			pe.RUnlock()
			deadline := time.NewTimer(2 * time.Second)
			tick := time.NewTicker(time.Millisecond)
		waitHold:
			for {
				be.wakeMu.Lock()
				parkedAtWindow := len(be.wakeAt[minWindowFrontier]) > 0
				be.wakeMu.Unlock()
				if parkedAtWindow {
					break
				}
				select {
				case <-lateRun2Started:
					gateSawLateRun2.Store(true)
					break waitHold
				case <-deadline.C:
					break waitHold
				case <-tick.C:
				}
			}
			tick.Stop()
			deadline.Stop()
		case lateIdx:
			pe.RLock()
			be := pe.blockExecutors[txTask.BlockNumber()]
			pe.RUnlock()
			f := be.frontier()
			mu.Lock()
			lateStartFrontiers = append(lateStartFrontiers, f)
			n := len(lateStartFrontiers)
			mu.Unlock()
			v, _ := ts.GetState(contractAddr, conflictKey)
			if dep := ts.DepTxIndex(); dep >= 0 {
				return &exec.TxResult{Dep: dep}
			}
			if n == 1 {
				run1Once.Do(func() { close(lateRun1Read) })
			} else {
				run2Once.Do(func() { close(lateRun2Started) })
			}
			_ = ts.SetState(contractAddr, resultKey, v)
		default:
			var h common.Hash
			binary.BigEndian.PutUint32(h[0:4], uint32(txIdx+1))
			_, _ = ts.GetState(contractAddr, accounts.InternKey(h))
		}
		txOut, werr := ts.FinalizedWrites(txTask.Rules())
		if werr != nil {
			return &exec.TxResult{Err: werr, Dep: ts.DepTxIndex()}
		}
		return &exec.TxResult{
			TxIn:  ts.Reads(),
			TxOut: txOut,
			Dep:   ts.DepTxIndex(),
			ExecutionResult: evmtypes.ExecutionResult{
				ReceiptGasUsed:        100_000,
				BlockExecutionGasUsed: 100_000,
			},
		}
	}

	db := newHeavyTestDB(t, contractRaw, numTx)
	chainSpec, _ := chainspec.ChainSpecByName(networkname.Mainnet)
	txs := makeHeavyTestBlock(numTx, map[int]uint64{earlyIdx: 10_000_000, lateIdx: 10_000_000}, contractRaw)
	blkRes := runHeavyBlock(t, db, chainSpec.Config, txs, workers, override)

	require.True(t, earlySawLateRun1.Load(), "first run of late heavy tx must start outside ordinary window")
	require.GreaterOrEqual(t, len(lateStartFrontiers), 2, "late heavy tx must retry after conflict writer commits")
	require.Less(t, lateStartFrontiers[0], minWindowFrontier, "first run should begin before ordinary window frontier %d", minWindowFrontier)
	for i := 1; i < len(lateStartFrontiers); i++ {
		require.GreaterOrEqual(t, lateStartFrontiers[i], minWindowFrontier, "retry %d started at frontier %d before ordinary window %d", i+1, lateStartFrontiers[i], minWindowFrontier)
	}
	require.False(t, gateSawLateRun2.Load(), "retry must stay held while frontier is below ordinary window")

	finalWrites := blkRes.TxIO.WriteSet(lateIdx)
	require.NotNil(t, finalWrites)
	vw, ok := finalWrites.GetStorage(contractAddr, resultKey)
	require.True(t, ok)
	require.Equal(t, uint64(42), vw.Val.Uint64())
}

func runRealInvalidBlock(t *testing.T, fx *blockreplay.Fixture, workers int) (*blockResult, []*poolTask) {
	t.Helper()
	r, closeFn := setupEphemeralReplay(t, fx)
	defer closeFn()
	tx, doms, _ := r.newDomains(t, fx)
	defer tx.Rollback()
	defer doms.Close()

	rs := state.NewStateV3Buffered(state.NewStateV3(doms, false, r.logger))
	pe := &parallelExecutor{
		txExecutor: txExecutor{
			cfg:              r.cfg,
			rs:               rs,
			doms:             doms,
			logger:           r.logger,
			isApplyingBlocks: true,
		},
		workerCount: workers,
	}
	pe.prevBlocks = state.NewPrevBlockList()
	pe.maxBlockNum = r.num
	applyResults := make(chan applyResult, len(r.block.Transactions())+16)
	pe.consumers = newResultStream()
	pe.consumers.register("applyResults", applyResults)

	execCtx, executorCancel, err := pe.run(r.ctx)
	require.NoError(t, err)
	defer executorCancel(nil)

	header := r.block.HeaderNoCopy()
	evmBlockCtx := protocol.NewEVMBlockContext(header, protocol.GetHashFn(header, func(_ common.Hash, number uint64) (*types.Header, error) {
		if r.parent != nil && number == r.parent.Number.Uint64() {
			return r.parent, nil
		}
		return nil, nil
	}), r.cfg.engine, r.cfg.author, r.cfg.chainConfig)
	blockCtx := &exec.BlockContext{
		Header:          header,
		Uncles:          r.block.Uncles(),
		Txs:             r.block.Transactions(),
		EvmBlockContext: evmBlockCtx,
		Withdrawals:     r.block.Withdrawals(),
		Config:          r.cfg.chainConfig,
		Engine:          r.cfg.engine,
		Logger:          r.logger,
	}

	req := &execRequest{
		blockNum:     r.num,
		blockHash:    r.block.Hash(),
		gasPool:      protocol.NewGasPool(r.block.GasLimit(), r.cfg.chainConfig.GetMaxBlobGasPerBlock(r.block.Time())),
		blockContext: blockCtx,
		firstTxNum:   r.inputTxNum,
		initialTxNum: r.rng.initialTxNum,
		consumers:    pe.consumers,
	}
	blkRes := submitAndReadBlock(execCtx, pe, req, applyResults)
	pe.cancelExecLoop(nil)
	require.NoError(t, pe.wait())
	be := pe.blockExecutors[r.num]
	require.NotNil(t, be)
	return blkRes, be.poolTasks
}

func TestInvalidBlockEarlyHeavyBoundedByCapAndBudget(t *testing.T) {
	for _, cfg := range []struct {
		rule          string
		workers       int
		numTx         int
		blockGasLimit uint64
		farGas        map[int]uint64
		wantFar       []int
	}{
		{"cap_only_w4", 4, 96, 16_000_000, map[int]uint64{64: 5_000_000, 65: 5_000_000, 66: 5_000_000}, []int{65}},
		{"budget_only_w16", 16, 200, 15_000_000, map[int]uint64{160: 7_000_000, 161: 6_000_000, 162: 5_000_000, 163: 5_000_000}, []int{161, 162}},
		{"over_limit_w16", 16, 200, 15_000_000, map[int]uint64{160: 20_000_000, 161: 6_000_000}, []int{162}},
	} {
		for _, cause := range []struct {
			name, wantErr string
			failTx        int
		}{
			{"gas_overflow", "gas limit reached", 20},
			{"wrong_nonce", "nonce too high", 0},
			{"insufficient_funds", "insufficient funds", 0},
		} {
			name := fmt.Sprintf("%s/%s", cfg.rule, cause.name)
			t.Run(name, func(t *testing.T) {
				fx := counterChainFixture(t, cfg.numTx, func(fx *blockreplay.Fixture, h *types.Header, txs []types.Transaction) {
					h.GasLimit = cfg.blockGasLimit
					for idx, gl := range cfg.farGas {
						txs[idx].(*types.LegacyTx).GasLimit = gl
					}
					switch cause.name {
					case "gas_overflow":
						txs[20].(*types.LegacyTx).GasLimit = h.GasLimit
					case "wrong_nonce":
						txs[0].(*types.LegacyTx).Nonce = 1
					case "insufficient_funds":
						acct := fx.Accounts[fx.Senders[0]]
						acct.Balance = [32]byte{}
						fx.Accounts[fx.Senders[0]] = acct
					}
				})

				blkRes, dispatched := runRealInvalidBlock(t, fx, cfg.workers)
				require.NotNil(t, blkRes)
				require.False(t, blkRes.Operational, "rejection must be a block-validity verdict, not operational")
				require.ErrorIs(t, blkRes.Err, rules.ErrInvalidBlock)
				require.ErrorContains(t, blkRes.Err, cause.wantErr)

				farThreshold := cause.failTx + dispatchWindow(cfg.workers)
				require.Equal(t, cfg.wantFar, nonNilTaskIndexes(dispatched, farThreshold+1))
			})
		}
	}
}
