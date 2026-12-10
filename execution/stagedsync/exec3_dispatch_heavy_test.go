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
	"bytes"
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
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/blockreplay"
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

func makeHeavyTestBlock(numTx int, gasLimits map[int]uint64, to common.Address) types.Transactions {
	txs := make(types.Transactions, numTx)
	for i := range numTx {
		gl := uint64(100_000)
		if g, ok := gasLimits[i]; ok {
			gl = g
		}
		dst := to
		tx := &types.LegacyTx{
			CommonTx: types.CommonTx{
				Nonce:    0,
				To:       &dst,
				Value:    *uint256.NewInt(0),
				GasLimit: gl,
			},
			GasPrice: *uint256.NewInt(1),
		}
		tx.SetSender(accounts.InternAddress(heavyTestSender(i)))
		txs[i] = tx
	}
	return txs
}

func setupHeavyScheduleTestWithGasLimit(t *testing.T, txs types.Transactions, workers int, blockGasLimit uint64) (*parallelExecutor, *blockExecutor, kv.TemporalTx) {
	t.Helper()
	chainSpec, _ := chainspec.ChainSpecByName(networkname.Mainnet)
	db := newResumeTestDB(t)
	pe, roTx := newResumeTestExec(t, db, chainSpec.Config)
	pe.workerCount = workers
	workersCtx, cancel := context.WithCancel(context.Background())
	cancel()
	pe.workersCtx = workersCtx
	pe.pool = newTaskPool(pe, nil)
	t.Cleanup(pe.runWG.Wait)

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
		firstTxNum:   0,
		initialTxNum: 0,
		consumers:    discardConsumers(len(txs) + 16),
	}
	require.NoError(t, pe.processRequest(req, roTx))
	return pe, pe.blockExecutors[1], roTx
}

func TestScheduleExecutionDispatchesLateHeavyTxPastWindow(t *testing.T) {
	contract := common.HexToAddress("0xc000000000000000000000000000000000000002")
	gasLimits := map[int]uint64{
		10:  15_000_000,
		150: 3_500_000,
		160: 4_000_000,
		170: 10_000_000,
		190: 5_000_000,
		210: 12_000_000,
		220: 8_000_000,
		240: 4_500_000,
	}
	txs := makeHeavyTestBlock(250, gasLimits, contract)
	_, be, _ := setupHeavyScheduleTestWithGasLimit(t, txs, 16, 100_000_000)

	for i := 0; i <= 127; i++ {
		require.True(t, be.selfLoopDispatched[i], "window task %d should be dispatched", i)
	}
	require.False(t, be.selfLoopDispatched[141], "ordinary late tx should stay behind window")
	require.False(t, be.selfLoopDispatched[151], "late tx below 4 Mgas floor should stay pending")

	for _, txIdx := range []int{210, 170, 220, 190} {
		taskIdx := txIdx + 1
		require.True(t, be.selfLoopDispatched[taskIdx], "top-4 late heavy tx %d (task %d) should dispatch past window", txIdx, taskIdx)
		require.True(t, be.execTasks.checkInProgress(taskIdx))
		require.False(t, be.execTasks.checkPending(taskIdx))
	}
	for _, txIdx := range []int{240, 160} {
		taskIdx := txIdx + 1
		require.False(t, be.selfLoopDispatched[taskIdx], "late heavy tx %d beyond cap should stay pending", txIdx)
		require.True(t, be.execTasks.checkPending(taskIdx))
	}
}

func TestScheduleExecutionEarlyHeavyBudgetCapAndFrameExclusion(t *testing.T) {
	contract := common.HexToAddress("0xc000000000000000000000000000000000000006")

	t.Run("below_4m_floor", func(t *testing.T) {
		txs := makeHeavyTestBlock(250, map[int]uint64{180: 3_500_000}, contract)
		_, be, _ := setupHeavyScheduleTestWithGasLimit(t, txs, 16, 30_000_000)
		require.False(t, be.selfLoopDispatched[181], "3.5 Mgas tx below 4 Mgas floor must stay pending")
	})

	t.Run("exact_4m_floor", func(t *testing.T) {
		txs := makeHeavyTestBlock(250, map[int]uint64{180: 4_000_000}, contract)
		_, be, _ := setupHeavyScheduleTestWithGasLimit(t, txs, 16, 30_000_000)
		require.True(t, be.selfLoopDispatched[181], "4 Mgas tx at exact floor must dispatch early")
	})

	t.Run("gas_budget_and_over_block_limit", func(t *testing.T) {
		gasLimits := map[int]uint64{
			150: 30_000_000,
			170: 12_000_000,
			190: 10_000_000,
			210: 8_000_000,
			230: 5_000_000,
		}
		txs := makeHeavyTestBlock(250, gasLimits, contract)
		_, be, _ := setupHeavyScheduleTestWithGasLimit(t, txs, 16, 25_000_000)

		require.False(t, be.selfLoopDispatched[151], "tx exceeding block gas limit must never be selected")
		require.True(t, be.selfLoopDispatched[171], "12M tx fits within 25M budget")
		require.True(t, be.selfLoopDispatched[191], "10M tx fits within remaining 13M budget")
		require.False(t, be.selfLoopDispatched[211], "8M tx would exceed 25M budget")
		require.False(t, be.selfLoopDispatched[231], "lower ranked tx must not bypass budget stop")
	})

	t.Run("frame_tx_excluded", func(t *testing.T) {
		txs := makeHeavyTestBlock(250, map[int]uint64{180: 6_000_000}, contract)
		frameTx := &types.FrameTransaction{
			SenderAddress: heavyTestSender(160),
			Frames: []types.Frame{
				{Limits: mdgas.MdGas{Execution: 10_000_000}},
			},
		}
		overflowFrameTx := &types.FrameTransaction{
			SenderAddress: heavyTestSender(161),
			Frames: []types.Frame{
				{Limits: mdgas.MdGas{Execution: math.MaxUint64, State: 1}},
			},
		}
		txs[160] = frameTx
		txs[161] = overflowFrameTx
		_, be, _ := setupHeavyScheduleTestWithGasLimit(t, txs, 16, 30_000_000)

		require.False(t, be.selfLoopDispatched[161], "frame tx must be excluded from early bypass")
		require.False(t, be.selfLoopDispatched[162], "overflow frame tx must be excluded from early bypass")
		require.True(t, be.selfLoopDispatched[181], "eligible non-frame heavy tx should dispatch")
	})

	t.Run("worker_capacity_cap", func(t *testing.T) {
		gasLimits := map[int]uint64{
			150: 10_000_000,
			160: 9_000_000,
			170: 8_000_000,
			180: 7_000_000,
			190: 6_000_000,
		}
		for _, tc := range []struct {
			workers int
			want    int
		}{
			{workers: 1, want: 0},
			{workers: 2, want: 0},
			{workers: 3, want: 0},
			{workers: 4, want: 1},
			{workers: 7, want: 1},
			{workers: 8, want: 2},
			{workers: 12, want: 3},
			{workers: 16, want: 4},
			{workers: 20, want: 4},
			{workers: 32, want: 4},
		} {
			t.Run(fmt.Sprintf("workers=%d", tc.workers), func(t *testing.T) {
				txs := makeHeavyTestBlock(250, gasLimits, contract)
				_, be, _ := setupHeavyScheduleTestWithGasLimit(t, txs, tc.workers, 100_000_000)
				limit := be.dispatchLimit(tc.workers)
				dispatchedFar := 0
				for i := limit + 1; i < len(be.tasks); i++ {
					if be.selfLoopDispatched[i] {
						dispatchedFar++
					}
				}
				require.Equal(t, tc.want, dispatchedFar)
			})
		}
	})
}

func TestScheduleExecutionRespectsDependencyOnLateHeavyTx(t *testing.T) {
	contract := common.HexToAddress("0xc000000000000000000000000000000000000003")
	gasLimits := map[int]uint64{
		210: 10_000_000,
	}
	txs := makeHeavyTestBlock(250, gasLimits, contract)
	tx50 := txs[50].(*types.LegacyTx)
	tx50.Value = *uint256.NewInt(1)
	tx210 := txs[210].(*types.LegacyTx)
	tx210.Value = *uint256.NewInt(1)

	pe, be, roTx := setupHeavyScheduleTestWithGasLimit(t, txs, 16, 100_000_000)

	require.True(t, be.execTasks.isBlocked(211))
	require.False(t, be.selfLoopDispatched[211])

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
	require.True(t, be.selfLoopDispatched[211])
	require.True(t, be.execTasks.checkInProgress(211))
}

func rewriteFixtureBlock(t *testing.T, fx *blockreplay.Fixture, mutate func(h *types.Header, txs []types.Transaction)) {
	t.Helper()
	blk, err := fx.Block()
	require.NoError(t, err)
	h := types.CopyHeader(blk.HeaderNoCopy())
	txs := make([]types.Transaction, len(blk.Transactions()))
	copy(txs, blk.Transactions())
	mutate(h, txs)
	receipts := make([]*types.Receipt, len(txs))
	for i := range receipts {
		receipts[i] = &types.Receipt{Status: types.ReceiptStatusSuccessful, CumulativeGasUsed: uint64(i+1) * counterTxGas}
	}
	rebuilt := types.NewBlock(h, txs, nil, receipts, blk.Withdrawals(), nil)
	var buf bytes.Buffer
	require.NoError(t, rebuilt.EncodeRLP(&buf))
	fx.BlockRLP = buf.Bytes()
}

func TestParallelLateHeavyTxStartsEarlyAndHandlesConflict(t *testing.T) {
	const numTx = 250
	const earlyIdx = 10
	const lateIdx = 210

	fx := counterChainFixture(t, numTx)
	rewriteFixtureBlock(t, fx, func(h *types.Header, txs []types.Transaction) {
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

func TestParallelEarlyHeavyRetryHeldUntilOrdinaryWindow(t *testing.T) {
	ctx := t.Context()
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs, temporaltest.WithStepSize(16))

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

	roTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()

	discardLog := log.New()
	discardLog.SetHandler(log.DiscardHandler())
	domains, err := execctx.NewSharedDomains(ctx, roTx, discardLog)
	require.NoError(t, err)
	defer domains.Close()

	chainSpec, _ := chainspec.ChainSpecByName(networkname.Mainnet)
	pe := newSimExecutor(chainSpec.Config, db, domains, discardLog)
	pe.workerCount = workers
	pe.prevBlocks = state.NewPrevBlockList()
	applyResults := make(chan applyResult, numTx+16)
	pe.consumers = newResultStream()
	pe.consumers.register("applyResults", applyResults)

	execCtx, executorCancel, err := pe.run(ctx)
	require.NoError(t, err)
	defer executorCancel(nil)

	lateRun1Read := make(chan struct{})
	lateRun2Started := make(chan struct{})
	var run1Once, run2Once sync.Once
	var earlySawLateRun1 atomic.Bool
	var gateSawLateRun2 atomic.Bool
	var mu sync.Mutex
	var lateStartFrontiers []int

	override := func(txTask *exec.TxTask, _ *vm.EVM, ts *state.TransactionState) *exec.TxResult {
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
	for _, w := range pe.execWorkers {
		w.SetExecuteOverride(override)
	}

	txs := makeHeavyTestBlock(numTx, map[int]uint64{earlyIdx: 10_000_000, lateIdx: 10_000_000}, contractRaw)
	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 100_000_000}
	bc := &exec.BlockContext{
		Header:          header,
		EvmBlockContext: evmtypes.BlockContext{BlockNumber: 1},
		Txs:             txs,
		Config:          chainSpec.Config,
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
	select {
	case pe.execRequests <- req:
	case <-execCtx.Done():
	}

	var blkRes *blockResult
	for ar := range applyResults {
		if br, ok := ar.(*blockResult); ok {
			blkRes = br
			break
		}
	}
	if pe.cancelExecLoop != nil {
		pe.cancelExecLoop(nil)
	}
	require.NoError(t, pe.wait())
	require.NotNil(t, blkRes)
	require.NoError(t, blkRes.Err)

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

func runRealInvalidBlock(t *testing.T, fx *blockreplay.Fixture, workers int) (*blockResult, map[int]bool) {
	t.Helper()
	t.Setenv("EPHEMERAL_WORKERS", fmt.Sprintf("%d", workers))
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
	select {
	case pe.execRequests <- req:
	case <-execCtx.Done():
	}

	var blkRes *blockResult
	for ar := range applyResults {
		if br, ok := ar.(*blockResult); ok {
			blkRes = br
			break
		}
	}
	if pe.cancelExecLoop != nil {
		pe.cancelExecLoop(nil)
	}
	require.NoError(t, pe.wait())
	be := pe.blockExecutors[r.num]
	require.NotNil(t, be)
	return blkRes, be.selfLoopDispatched
}

func TestInvalidBlockEarlyHeavyBoundedByCapAndBudget(t *testing.T) {
	for _, cfg := range []struct {
		rule          string
		workers       int
		numTx         int
		blockGasLimit uint64
		farGas        map[int]uint64
		wantCap       int
		wantRequired  []int
	}{
		{
			rule:          "cap_only_w4",
			workers:       4,
			numTx:         96,
			blockGasLimit: 16_000_000,
			farGas: map[int]uint64{
				64: 5_000_000,
				65: 5_000_000,
				66: 5_000_000,
			},
			wantCap: 1,
		},
		{
			rule:          "budget_only_w16",
			workers:       16,
			numTx:         200,
			blockGasLimit: 15_000_000,
			farGas: map[int]uint64{
				160: 7_000_000,
				161: 6_000_000,
				162: 5_000_000,
				163: 5_000_000,
			},
			wantCap: 4,
		},
		{
			rule:          "over_limit_w16",
			workers:       16,
			numTx:         200,
			blockGasLimit: 15_000_000,
			farGas: map[int]uint64{
				160: 20_000_000,
				161: 6_000_000,
			},
			wantCap:      4,
			wantRequired: []int{161},
		},
	} {
		for _, cause := range []struct {
			name    string
			failTx  int
			wantErr string
			breakFn func(fx *blockreplay.Fixture, h *types.Header, txs []types.Transaction)
		}{
			{
				name:    "gas_overflow",
				failTx:  20,
				wantErr: "gas limit reached",
				breakFn: func(_ *blockreplay.Fixture, h *types.Header, txs []types.Transaction) {
					txs[20].(*types.LegacyTx).GasLimit = h.GasLimit
				},
			},
			{
				name:    "wrong_nonce",
				failTx:  0,
				wantErr: "nonce too high",
				breakFn: func(_ *blockreplay.Fixture, _ *types.Header, txs []types.Transaction) {
					txs[0].(*types.LegacyTx).Nonce = 1
				},
			},
			{
				name:    "insufficient_funds",
				failTx:  0,
				wantErr: "insufficient funds",
				breakFn: func(fx *blockreplay.Fixture, _ *types.Header, _ []types.Transaction) {
					acct := fx.Accounts[fx.Senders[0]]
					acct.Balance = [32]byte{}
					fx.Accounts[fx.Senders[0]] = acct
				},
			},
		} {
			name := fmt.Sprintf("%s/%s", cfg.rule, cause.name)
			t.Run(name, func(t *testing.T) {
				fx := counterChainFixture(t, cfg.numTx)
				rewriteFixtureBlock(t, fx, func(h *types.Header, txs []types.Transaction) {
					h.GasLimit = cfg.blockGasLimit
					for idx, gl := range cfg.farGas {
						txs[idx].(*types.LegacyTx).GasLimit = gl
					}
					cause.breakFn(fx, h, txs)
				})

				blkRes, dispatched := runRealInvalidBlock(t, fx, cfg.workers)
				require.NotNil(t, blkRes)
				require.False(t, blkRes.Operational, "rejection must be a block-validity verdict, not operational")
				require.ErrorIs(t, blkRes.Err, rules.ErrInvalidBlock)
				require.ErrorContains(t, blkRes.Err, cause.wantErr)

				farThreshold := cause.failTx + dispatchWindow(cfg.workers)
				farAdmitted := map[int]struct{}{}
				for taskIdx, ok := range dispatched {
					if !ok {
						continue
					}
					txIdx := taskIdx - 1
					if txIdx >= farThreshold {
						farAdmitted[txIdx] = struct{}{}
					}
				}

				var gasSum uint64
				for txIdx := range farAdmitted {
					gl, ok := cfg.farGas[txIdx]
					require.True(t, ok, "unexpected far tx %d admitted on invalid block", txIdx)
					require.LessOrEqual(t, gl, cfg.blockGasLimit, "far tx %d exceeds block gas limit", txIdx)
					gasSum += gl
				}
				require.LessOrEqual(t, len(farAdmitted), cfg.wantCap, "far tasks admitted exceeded worker capacity cap")
				require.LessOrEqual(t, gasSum, cfg.blockGasLimit, "far tasks gas sum exceeded block gas limit budget")
				for _, reqTx := range cfg.wantRequired {
					require.Contains(t, farAdmitted, reqTx, "eligible far tx %d must not be blocked by an over-limit candidate", reqTx)
				}
			})
		}
	}
}
