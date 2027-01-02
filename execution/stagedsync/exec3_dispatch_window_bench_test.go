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
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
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

func benchStorageKey(txIdx, slotIdx int) accounts.StorageKey {
	var h common.Hash
	binary.BigEndian.PutUint32(h[0:4], uint32(txIdx+1))
	binary.BigEndian.PutUint32(h[4:8], uint32(slotIdx+1))
	return accounts.InternKey(h)
}

func makeBenchTx(i int, gl uint64, to common.Address, mixed bool, chainID uint256.Int, frameData []byte) types.Transaction {
	if mixed {
		sender := heavyTestSender(i)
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
					To:       &dst,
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
	return makeHeavyTestTx(i, gl, to)
}

func dispatchBenchBlock(spec dispatchBenchSpec, to common.Address) (*chain.Config, types.Transactions) {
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
		txs[i] = makeBenchTx(i, gl, to, spec.mixedTxTypes && i != spec.earlyHeavy && i != spec.lateHeavy && i != spec.conflictWriter, chainID, frameData)
	}
	return cfg, txs
}

func runDispatchWindowBench(b *testing.B, spec dispatchBenchSpec) {
	contractRaw := common.HexToAddress("0xc000000000000000000000000000000000000001")
	contractAddr := accounts.InternAddress(contractRaw)
	earlyDoneKey := accounts.InternKey(common.HexToHash("0xfeedface"))
	conflictKey := accounts.InternKey(common.HexToHash("0xdeadbeef"))

	db := newHeavyTestDB(b, contractRaw, spec.numTx)
	cfg, txs := dispatchBenchBlock(spec, contractRaw)

	b.StopTimer()
	b.ResetTimer()
	for range b.N {
		var earlyWarmed, lateWarmed int

		override := func(_ *parallelExecutor, txTask *exec.TxTask, ts *state.TransactionState) *exec.TxResult {
			txIdx := txTask.TxIndex
			if txIdx < 0 || txTask.IsBlockEnd() {
				return &exec.TxResult{Dep: ts.DepTxIndex()}
			}
			isEarly := txIdx == spec.earlyHeavy
			isLate := txIdx == spec.lateHeavy

			if isEarly || isLate {
				if isLate && spec.conflictWriter >= 0 {
					if _, err := ts.GetState(contractAddr, conflictKey); err != nil {
						return &exec.TxResult{Err: err, Dep: ts.DepTxIndex()}
					}
					if dep := ts.DepTxIndex(); dep >= 0 {
						return &exec.TxResult{Dep: dep}
					}
				}
				warmed := &earlyWarmed
				if isLate {
					warmed = &lateWarmed
				}
				for k := range spec.heavyReads {
					if _, err := ts.GetState(contractAddr, benchStorageKey(txIdx, k)); err != nil {
						return &exec.TxResult{Err: err, Dep: ts.DepTxIndex()}
					}
					if spec.readLatency > 0 {
						if !spec.cacheWarmsOnRead {
							time.Sleep(spec.readLatency)
						} else if k >= *warmed {
							*warmed = k + 1
							time.Sleep(spec.readLatency)
						}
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
					var data [8192]byte
					binary.LittleEndian.PutUint64(data[:], uint64(txIdx))
					for range 1280 {
						h := sha256.Sum256(data[:])
						copy(data[:], h[:])
					}
					runtime.KeepAlive(data)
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
		runHeavyBlock(b, db, cfg, txs, spec.workers, override)
	}
}

func BenchmarkDispatchWindow(b *testing.B) {
	run := func(name string, spec dispatchBenchSpec) {
		b.Run(name, func(b *testing.B) {
			runDispatchWindowBench(b, spec)
		})
	}
	for _, pair := range []struct{ size, late int }{{250, 210}, {450, 350}} {
		name := fmt.Sprintf("HeavyPair%d", pair.size)
		spec := dispatchBenchSpec{
			numTx: pair.size, earlyHeavy: 10, lateHeavy: pair.late,
			heavyReads: 4000, heavyGasLimit: 10_000_000, smallGasLimit: 100_000,
			conflictWriter: -1, workers: 16,
		}
		run(name+"Warm", spec)
		spec.heavyReads = 200
		spec.readLatency = 100 * time.Microsecond
		spec.cacheWarmsOnRead = true
		run(name+"SleepCold", spec)
		spec.conflictWriter = 80
		run(name+"ConflictSleepCached", spec)
		if pair.size == 250 {
			spec.cacheWarmsOnRead = false
			run(name+"ConflictSleepUncached", spec)
		}
	}

	run("OrdinaryMixed250", dispatchBenchSpec{
		numTx: 250, earlyHeavy: -1, lateHeavy: -1,
		smallGasLimit: 100_000, conflictWriter: -1, mixedTxTypes: true, workers: 16,
	})
	run("OrdinaryMixed2000", ordinaryMixed2000Spec)

	for _, workers := range []int{4, 8, 16} {
		spec := dispatchBenchSpec{
			numTx: 250, earlyHeavy: 10, lateHeavy: 210,
			heavyReads: 200, heavyGasLimit: 10_000_000, smallGasLimit: 100_000,
			readLatency: 100 * time.Microsecond, denseOrdinary: true,
			conflictWriter: -1, workers: workers,
		}
		run(fmt.Sprintf("DenseIndepW%d", workers), spec)
		spec.conflictWriter = 80
		run(fmt.Sprintf("DenseConflictUncachedW%d", workers), spec)
	}
}

var ordinaryMixed2000Spec = dispatchBenchSpec{
	numTx: 2000, earlyHeavy: -1, lateHeavy: -1,
	smallGasLimit: 21_000, conflictWriter: -1, mixedTxTypes: true, workers: 16,
}

func BenchmarkScheduleInitScan2000(b *testing.B) {
	contractRaw := common.HexToAddress("0xc000000000000000000000000000000000000001")
	cfg, txs := dispatchBenchBlock(ordinaryMixed2000Spec, contractRaw)
	bc := &exec.BlockContext{
		Header: &types.Header{Number: *uint256.NewInt(1), GasLimit: 100_000_000},
		Config: cfg,
		Txs:    txs,
	}
	tasks := make([]*exec.TxTask, len(txs)+2)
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
