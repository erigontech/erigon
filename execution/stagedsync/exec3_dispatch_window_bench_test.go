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
	"crypto/sha256"
	"encoding/binary"
	"runtime"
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
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

type dispatchBenchSpec struct {
	numTx            int
	earlyHeavy       int
	lateHeavy        int
	heavyReads       int
	heavyGasLimit    uint64
	smallGasLimit    uint64
	readLatency      time.Duration
	conflictWriter   int
	cacheWarmsOnRead bool
	mixedTxTypes     bool
	denseOrdinary    bool
	workers          int
}

func benchSenderAddr(i int) common.Address {
	var a common.Address
	a[0] = 0x10
	binary.BigEndian.PutUint32(a[16:], uint32(i+1))
	return a
}

func benchStorageKey(txIdx, slotIdx int) accounts.StorageKey {
	var h common.Hash
	binary.BigEndian.PutUint32(h[0:4], uint32(txIdx+1))
	binary.BigEndian.PutUint32(h[4:8], uint32(slotIdx+1))
	return accounts.InternKey(h)
}

func makeBenchTx(i int, gl uint64, val uint64, to common.Address, mixed bool, chainID uint256.Int, frameData []byte) types.Transaction {
	sender := benchSenderAddr(i)
	if mixed {
		switch i % 10 {
		case 1:
			dst := to
			return &types.FrameTransaction{
				ChainID:       chainID,
				SenderAddress: sender,
				Fees: types.FrameFees{
					TipCap: *uint256.NewInt(1),
					MaxFee: *uint256.NewInt(1),
				},
				Frames: []types.Frame{
					{
						Target: &dst,
						Limits: mdgas.MdGas{Execution: gl},
						Data:   frameData,
					},
				},
			}
		case 2, 4, 6, 8:
			dst := to
			tx := &types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{
					Nonce:    0,
					To:       &dst,
					Value:    *uint256.NewInt(val),
					GasLimit: gl,
				},
				ChainID: chainID,
				TipCap:  *uint256.NewInt(1),
				FeeCap:  *uint256.NewInt(1),
			}
			tx.SetSender(accounts.InternAddress(sender))
			return tx
		}
	}
	dst := to
	tx := &types.LegacyTx{
		CommonTx: types.CommonTx{
			Nonce:    0,
			To:       &dst,
			Value:    *uint256.NewInt(val),
			GasLimit: gl,
		},
		GasPrice: *uint256.NewInt(1),
	}
	tx.SetSender(accounts.InternAddress(sender))
	return tx
}

func runDispatchWindowBench(b *testing.B, spec dispatchBenchSpec) {
	ctx := b.Context()
	dirs := datadir.New(b.TempDir())
	db := temporaltest.NewTestDB(b, dirs, temporaltest.WithStepSize(16))

	contractRaw := common.HexToAddress("0xc000000000000000000000000000000000000001")
	contractAddr := accounts.InternAddress(contractRaw)
	earlyDoneKey := accounts.InternKey(common.HexToHash("0xfeedface"))
	conflictKey := accounts.InternKey(common.HexToHash("0xdeadbeef"))

	err := db.UpdateTemporal(ctx, func(rwTx kv.TemporalRwTx) error {
		domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
		if err != nil {
			return err
		}
		defer domains.Close()
		domains.SetDisableInlineTouchKey(true)
		putter := domains.AsPutDel(rwTx)

		cAcc := accounts.NewAccount()
		cAcc.Balance = *uint256.NewInt(1_000_000_000_000)
		cAcc.CodeHash = accounts.InternCodeHash(common.Hash{1})
		if err := putter.DomainPut(kv.AccountsDomain, contractRaw[:], accounts.SerialiseV3(&cAcc), 0, nil); err != nil {
			return err
		}

		sAcc := accounts.NewAccount()
		sAcc.Balance = *uint256.NewInt(1_000_000_000_000)
		encodedSender := accounts.SerialiseV3(&sAcc)
		for i := range spec.numTx {
			sender := benchSenderAddr(i)
			if err := putter.DomainPut(kv.AccountsDomain, sender[:], encodedSender, 0, nil); err != nil {
				return err
			}
		}
		return domains.Flush(ctx, rwTx)
	})
	require.NoError(b, err)

	var cfg *chain.Config
	if spec.mixedTxTypes {
		cfg = chain.AllProtocolChanges.Copy()
		cfg.BogotaTime = common.NewUint64(0)
	} else {
		chainSpec, _ := chainspec.ChainSpecByName(networkname.Mainnet)
		cfg = chainSpec.Config
	}
	chainID := *cfg.ChainID
	frameData := make([]byte, 1024)
	for i := range frameData {
		frameData[i] = byte(i%251 + 1)
	}
	txs := make(types.Transactions, spec.numTx)
	for i := range spec.numTx {
		gl := spec.smallGasLimit
		if i == spec.earlyHeavy || i == spec.lateHeavy {
			gl = spec.heavyGasLimit
		}
		txs[i] = makeBenchTx(i, gl, 0, contractRaw, spec.mixedTxTypes && i != spec.earlyHeavy && i != spec.lateHeavy && i != spec.conflictWriter, chainID, frameData)
	}

	header := &types.Header{
		Number:   *uint256.NewInt(1),
		GasLimit: 100_000_000,
	}

	var totalLateStartNs int64
	var totalLateFullLoops int64
	var totalLateLoopNs int64
	var totalOutsideLoops int64
	var totalOrdinaryNs int64
	var measuredRuns int64

	discardLog := log.New()
	discardLog.SetHandler(log.DiscardHandler())

	runOnce := func() {
		b.StopTimer()
		roTx, err := db.BeginTemporalRo(ctx)
		require.NoError(b, err)
		defer roTx.Rollback()

		domains, err := execctx.NewSharedDomains(ctx, roTx, discardLog)
		require.NoError(b, err)
		defer domains.Close()

		pe := newSimExecutor(cfg, db, domains, discardLog)
		pe.workerCount = spec.workers
		pe.prevBlocks = state.NewPrevBlockList()
		applyResults := make(chan applyResult, spec.numTx+16)
		pe.consumers = newResultStream()
		pe.consumers.register("applyResults", applyResults)

		execCtx, executorCancel, err := pe.run(ctx)
		require.NoError(b, err)
		defer executorCancel(nil)

		var blockStart atomic.Pointer[time.Time]
		var lateStartNs atomic.Int64
		lateStartNs.Store(-1)
		var lateFullLoops atomic.Int64
		var lateLoopNs atomic.Int64
		var outsideLoops atomic.Int64
		var ordinaryNs atomic.Int64
		warmEarly := make([]atomic.Bool, max(1, spec.heavyReads))
		warmLate := make([]atomic.Bool, max(1, spec.heavyReads))

		override := func(txTask *exec.TxTask, _ *vm.EVM, ts *state.TransactionState) *exec.TxResult {
			txIdx := txTask.TxIndex
			if txIdx < 0 || txTask.IsBlockEnd() {
				return &exec.TxResult{Dep: ts.DepTxIndex()}
			}
			isEarly := txIdx == spec.earlyHeavy
			isLate := txIdx == spec.lateHeavy
			if isLate && lateStartNs.Load() < 0 {
				if start := blockStart.Load(); start != nil {
					lateStartNs.CompareAndSwap(-1, time.Since(*start).Nanoseconds())
				}
			}

			if isEarly || isLate {
				if isLate && spec.conflictWriter >= 0 {
					if _, err := ts.GetState(contractAddr, conflictKey); err != nil {
						return &exec.TxResult{Err: err, Dep: ts.DepTxIndex()}
					}
					if dep := ts.DepTxIndex(); dep >= 0 {
						return &exec.TxResult{Dep: dep}
					}
				}
				warm := warmEarly
				if isLate {
					warm = warmLate
				}
				outside := false
				if isLate {
					pe.RLock()
					be := pe.blockExecutors[txTask.BlockNumber()]
					pe.RUnlock()
					outside = be != nil && txTask.Index > be.dispatchLimit(pe.workerCount)
				}
				loopStart := time.Now()
				for k := range spec.heavyReads {
					if _, err := ts.GetState(contractAddr, benchStorageKey(txIdx, k)); err != nil {
						return &exec.TxResult{Err: err, Dep: ts.DepTxIndex()}
					}
					if spec.readLatency > 0 {
						if !spec.cacheWarmsOnRead || !warm[k].Swap(true) {
							time.Sleep(spec.readLatency)
						}
					}
				}
				if isLate {
					lateFullLoops.Add(1)
					lateLoopNs.Add(time.Since(loopStart).Nanoseconds())
					if outside {
						outsideLoops.Add(1)
					}
				}
				if err := ts.SetState(contractAddr, benchStorageKey(txIdx, 0), *uint256.NewInt(uint64(txIdx + 1))); err != nil {
					return &exec.TxResult{Err: err, Dep: ts.DepTxIndex()}
				}
				if isEarly && spec.conflictWriter >= 0 {
					if err := ts.SetState(contractAddr, earlyDoneKey, *uint256.NewInt(1)); err != nil {
						return &exec.TxResult{Err: err, Dep: ts.DepTxIndex()}
					}
				}
			} else {
				if spec.denseOrdinary {
					ordStart := time.Now()
					var data [8192]byte
					binary.LittleEndian.PutUint64(data[:], uint64(txIdx))
					for range 1280 {
						h := sha256.Sum256(data[:])
						copy(data[:], h[:])
					}
					runtime.KeepAlive(data)
					ordinaryNs.Add(time.Since(ordStart).Nanoseconds())
				}
				if _, err := ts.GetState(contractAddr, benchStorageKey(txIdx, 0)); err != nil {
					return &exec.TxResult{Err: err, Dep: ts.DepTxIndex()}
				}
				if err := ts.SetState(contractAddr, benchStorageKey(txIdx, 0), *uint256.NewInt(uint64(txIdx + 1))); err != nil {
					return &exec.TxResult{Err: err, Dep: ts.DepTxIndex()}
				}
				if txIdx == spec.conflictWriter {
					v, err := ts.GetState(contractAddr, earlyDoneKey)
					if err != nil {
						return &exec.TxResult{Err: err, Dep: ts.DepTxIndex()}
					}
					if dep := ts.DepTxIndex(); dep >= 0 {
						return &exec.TxResult{Dep: dep}
					}
					if v.Uint64() == 1 {
						if err := ts.SetState(contractAddr, conflictKey, *uint256.NewInt(42)); err != nil {
							return &exec.TxResult{Err: err, Dep: ts.DepTxIndex()}
						}
					}
				}
			}

			txOut, err := ts.FinalizedWrites(txTask.Rules())
			if err != nil {
				return &exec.TxResult{Err: err, Dep: ts.DepTxIndex()}
			}
			gasUsed := spec.smallGasLimit
			if isEarly || isLate {
				gasUsed = spec.heavyGasLimit / 2
			}
			return &exec.TxResult{
				TxIn:  ts.Reads(),
				TxOut: txOut,
				Dep:   ts.DepTxIndex(),
				ExecutionResult: evmtypes.ExecutionResult{
					ReceiptGasUsed:        gasUsed,
					BlockExecutionGasUsed: gasUsed,
				},
			}
		}
		for _, w := range pe.execWorkers {
			w.SetExecuteOverride(override)
		}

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

		b.StartTimer()
		now := time.Now()
		blockStart.Store(&now)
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
		b.StopTimer()

		if pe.cancelExecLoop != nil {
			pe.cancelExecLoop(nil)
		}
		waitErr := pe.wait()
		require.NoError(b, waitErr)
		require.NotNil(b, blkRes)
		require.NoError(b, blkRes.Err)

		if spec.lateHeavy >= 0 {
			if ls := lateStartNs.Load(); ls >= 0 {
				totalLateStartNs += ls
			}
			totalLateFullLoops += lateFullLoops.Load()
			totalLateLoopNs += lateLoopNs.Load()
			totalOutsideLoops += outsideLoops.Load()
			totalOrdinaryNs += ordinaryNs.Load()
			measuredRuns++
		}
	}

	b.ResetTimer()
	for range b.N {
		runOnce()
	}

	if measuredRuns > 0 {
		b.ReportMetric(float64(totalLateStartNs)/float64(measuredRuns)/1e6, "late_start_ms")
		b.ReportMetric(float64(totalLateFullLoops)/float64(measuredRuns), "late_full_loops")
		b.ReportMetric(float64(totalLateLoopNs)/float64(measuredRuns)/1e6, "late_loop_ms")
		b.ReportMetric(float64(totalOutsideLoops)/float64(measuredRuns), "late_outside_full_loops")
		if spec.denseOrdinary {
			b.ReportMetric(float64(totalOrdinaryNs)/float64(measuredRuns)/1e6, "ordinary_worker_ms")
		}
	}
}

func BenchmarkDispatchWindow(b *testing.B) {
	cases := []struct {
		name string
		spec dispatchBenchSpec
	}{
		{
			name: "HeavyPair250Warm",
			spec: dispatchBenchSpec{
				numTx: 250, earlyHeavy: 10, lateHeavy: 210,
				heavyReads: 4000, heavyGasLimit: 10_000_000, smallGasLimit: 100_000,
				readLatency: 0, conflictWriter: -1, workers: 16,
			},
		},
		{
			name: "HeavyPair250SleepCold",
			spec: dispatchBenchSpec{
				numTx: 250, earlyHeavy: 10, lateHeavy: 210,
				heavyReads: 200, heavyGasLimit: 10_000_000, smallGasLimit: 100_000,
				readLatency: 100 * time.Microsecond, conflictWriter: -1, cacheWarmsOnRead: true, workers: 16,
			},
		},
		{
			name: "HeavyPair450Warm",
			spec: dispatchBenchSpec{
				numTx: 450, earlyHeavy: 10, lateHeavy: 350,
				heavyReads: 4000, heavyGasLimit: 10_000_000, smallGasLimit: 100_000,
				readLatency: 0, conflictWriter: -1, workers: 16,
			},
		},
		{
			name: "HeavyPair450SleepCold",
			spec: dispatchBenchSpec{
				numTx: 450, earlyHeavy: 10, lateHeavy: 350,
				heavyReads: 200, heavyGasLimit: 10_000_000, smallGasLimit: 100_000,
				readLatency: 100 * time.Microsecond, conflictWriter: -1, cacheWarmsOnRead: true, workers: 16,
			},
		},
		{
			name: "HeavyPair250ConflictSleepCached",
			spec: dispatchBenchSpec{
				numTx: 250, earlyHeavy: 10, lateHeavy: 210,
				heavyReads: 200, heavyGasLimit: 10_000_000, smallGasLimit: 100_000,
				readLatency: 100 * time.Microsecond, conflictWriter: 80, cacheWarmsOnRead: true, workers: 16,
			},
		},
		{
			name: "HeavyPair250ConflictSleepUncached",
			spec: dispatchBenchSpec{
				numTx: 250, earlyHeavy: 10, lateHeavy: 210,
				heavyReads: 200, heavyGasLimit: 10_000_000, smallGasLimit: 100_000,
				readLatency: 100 * time.Microsecond, conflictWriter: 80, cacheWarmsOnRead: false, workers: 16,
			},
		},
		{
			name: "HeavyPair450ConflictSleepCached",
			spec: dispatchBenchSpec{
				numTx: 450, earlyHeavy: 10, lateHeavy: 350,
				heavyReads: 200, heavyGasLimit: 10_000_000, smallGasLimit: 100_000,
				readLatency: 100 * time.Microsecond, conflictWriter: 80, cacheWarmsOnRead: true, workers: 16,
			},
		},
		{
			name: "OrdinaryMixed250",
			spec: dispatchBenchSpec{
				numTx: 250, earlyHeavy: -1, lateHeavy: -1,
				smallGasLimit: 100_000, conflictWriter: -1, mixedTxTypes: true, workers: 16,
			},
		},
		{
			name: "OrdinaryMixed2000",
			spec: dispatchBenchSpec{
				numTx: 2000, earlyHeavy: -1, lateHeavy: -1,
				smallGasLimit: 21_000, conflictWriter: -1, mixedTxTypes: true, workers: 16,
			},
		},
		{
			name: "DenseIndepW4",
			spec: dispatchBenchSpec{
				numTx: 250, earlyHeavy: 10, lateHeavy: 210,
				heavyReads: 200, heavyGasLimit: 10_000_000, smallGasLimit: 100_000,
				readLatency: 100 * time.Microsecond, conflictWriter: -1, denseOrdinary: true, workers: 4,
			},
		},
		{
			name: "DenseIndepW8",
			spec: dispatchBenchSpec{
				numTx: 250, earlyHeavy: 10, lateHeavy: 210,
				heavyReads: 200, heavyGasLimit: 10_000_000, smallGasLimit: 100_000,
				readLatency: 100 * time.Microsecond, conflictWriter: -1, denseOrdinary: true, workers: 8,
			},
		},
		{
			name: "DenseIndepW16",
			spec: dispatchBenchSpec{
				numTx: 250, earlyHeavy: 10, lateHeavy: 210,
				heavyReads: 200, heavyGasLimit: 10_000_000, smallGasLimit: 100_000,
				readLatency: 100 * time.Microsecond, conflictWriter: -1, denseOrdinary: true, workers: 16,
			},
		},
		{
			name: "DenseConflictUncachedW4",
			spec: dispatchBenchSpec{
				numTx: 250, earlyHeavy: 10, lateHeavy: 210,
				heavyReads: 200, heavyGasLimit: 10_000_000, smallGasLimit: 100_000,
				readLatency: 100 * time.Microsecond, conflictWriter: 80, denseOrdinary: true, workers: 4,
			},
		},
		{
			name: "DenseConflictUncachedW8",
			spec: dispatchBenchSpec{
				numTx: 250, earlyHeavy: 10, lateHeavy: 210,
				heavyReads: 200, heavyGasLimit: 10_000_000, smallGasLimit: 100_000,
				readLatency: 100 * time.Microsecond, conflictWriter: 80, denseOrdinary: true, workers: 8,
			},
		},
		{
			name: "DenseConflictUncachedW16",
			spec: dispatchBenchSpec{
				numTx: 250, earlyHeavy: 10, lateHeavy: 210,
				heavyReads: 200, heavyGasLimit: 10_000_000, smallGasLimit: 100_000,
				readLatency: 100 * time.Microsecond, conflictWriter: 80, denseOrdinary: true, workers: 16,
			},
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			runDispatchWindowBench(b, tc.spec)
		})
	}
}

func BenchmarkScheduleInitScan2000(b *testing.B) {
	const numTx = 2000
	cfg := chain.AllProtocolChanges.Copy()
	cfg.BogotaTime = common.NewUint64(0)
	chainID := *cfg.ChainID
	contractRaw := common.HexToAddress("0xc000000000000000000000000000000000000001")
	frameData := make([]byte, 1024)
	for i := range frameData {
		frameData[i] = byte(i%251 + 1)
	}
	txs := make(types.Transactions, numTx)
	for i := range numTx {
		txs[i] = makeBenchTx(i, 21_000, 0, contractRaw, true, chainID, frameData)
	}
	bc := &exec.BlockContext{
		Header: &types.Header{Number: *uint256.NewInt(1), GasLimit: 100_000_000},
		Config: cfg,
		Txs:    txs,
	}
	tasks := make([]*exec.TxTask, numTx+2)
	for i := range tasks {
		tasks[i] = bc.NewTask(uint64(i), i-1)
		tasks[i].Index = i
	}
	pe := &parallelExecutor{workerCount: 16}
	be := &blockExecutor{tasks: tasks}
	be.committedFrontier.Store(-1)

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		be.poolTasks = nil
		be.scheduleExecution(pe)
	}
}
