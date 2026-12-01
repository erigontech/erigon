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

	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/estimate"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/consensuschain"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/calltracer"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/rpc/transactions"
)

type HistoricalTraceWorker struct {
	consumer TraceConsumer
	in       *QueueWithRetry
	out      *ResultsQueue

	stateReader *state.HistoryReaderV3
	ibs         *state.IntraBlockState
	evm         *vm.EVM

	chainTx     kv.TemporalTx
	background  bool
	ctx         context.Context
	stateWriter state.StateWriter
	chain       rules.ChainReader
	logger      log.Logger

	execArgs *ExecArgs

	taskGasPool *protocol.GasPool

	vmCfg *vm.Config
}

type TraceConsumer interface {
	// Reduce receiving results of execution. They are sorted and have no gaps.
	Reduce(br *BlockResult, task *TxResult, tx kv.TemporalTx) error
}

type TraceConsumerFunc func(br *BlockResult, task *TxResult, tx kv.TemporalTx) error

func (f TraceConsumerFunc) Reduce(br *BlockResult, task *TxResult, tx kv.TemporalTx) error {
	return f(br, task, tx)
}

func NewHistoricalTraceWorker(
	ctx context.Context,
	consumer TraceConsumer,
	in *QueueWithRetry,
	out *ResultsQueue,
	background bool,
	execArgs *ExecArgs,
	logger log.Logger,
) *HistoricalTraceWorker {
	ie := &HistoricalTraceWorker{
		consumer: consumer,
		in:       in,
		out:      out,

		logger:   logger,
		ctx:      ctx,
		execArgs: execArgs,

		background:  background,
		stateReader: state.NewHistoryReaderV3(nil, 0),

		taskGasPool: new(protocol.GasPool),
		vmCfg:       &vm.Config{},
	}
	ie.evm = vm.NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, nil, execArgs.ChainConfig, *ie.vmCfg)
	ie.ibs = state.New(ie.stateReader)
	return ie
}

func (rw *HistoricalTraceWorker) LogStats() {}

func (rw *HistoricalTraceWorker) Run() (err error) {
	defer func() { // convert panic to err - because it's background workers
		if rec := recover(); rec != nil {
			err = fmt.Errorf("HistoricalTraceWorker panic: %s, %s", rec, dbg.Stack())
		}
	}()
	defer rw.LogStats()
	defer rw.ibs.Close()
	for txTask, ok := rw.in.Next(rw.ctx); ok; txTask, ok = rw.in.Next(rw.ctx) {
		result := rw.RunTxTask(txTask.(*TxTask))
		if err := rw.out.Add(rw.ctx, result); err != nil {
			return err
		}
	}
	return nil
}

func (rw *HistoricalTraceWorker) RunTxTask(txTask *TxTask) *TxResult {
	result := TxResult{
		Task: txTask,
	}

	if rw.background && rw.chainTx == nil {
		var err error
		if rw.chainTx, err = rw.execArgs.ChainDB.BeginTemporalRo(rw.ctx); err != nil {
			result.Err = err
			return &result
		}
		rw.stateReader.SetTx(rw.chainTx)
		rw.chain = consensuschain.NewReader(rw.execArgs.ChainConfig, rw.chainTx, rw.execArgs.BlockReader, rw.logger)
	}
	result.Err = nil
	rw.stateReader.SetTxNum(txTask.TxNum)
	rw.stateWriter = state.NewNoopWriter()
	rw.vmCfg.Tracer = nil

	rw.ibs.Reset()
	transactions.VersionedCallState(rw.ibs)
	ibs, cc := rw.ibs, rw.execArgs.ChainConfig

	ibs.SetTrace(txTask.Trace)
	rw.stateReader.SetTrace(txTask.Trace, "")

	rules := txTask.Rules()
	header := txTask.Header

	var hooks *tracing.Hooks
	if tracer := txTask.Tracer; tracer != nil {
		hooks = tracer.Tracer().Hooks
		ibs.SetHooks(hooks)
	}

	var err error

	switch {
	case txTask.TxIndex == -1:
		if txTask.BlockNumber() == 0 {
			// Genesis block
			var genesisIbs *state.IntraBlockState
			_, genesisIbs, err = genesiswrite.GenesisToBlock(rw.execArgs.Genesis)
			if err != nil {
				panic(fmt.Errorf("GenesisToBlock: %w", err))
			}
			// This state replaces rw.ibs for the genesis task only, so it needs its
			// own close; rw.ibs stays owned by the worker.
			defer genesisIbs.Close()
			ibs = genesisIbs
			// For Genesis, rules should be empty, so that empty accounts can be included
			rules = &chain.Rules{} //nolint
			break
		}

		getHash := protocol.GetHashFnFromChain(header, rw.chain)
		// Block initialisation
		// fmt.Printf("txNum=%d, blockNum=%d, initialisation of the block\n", txTask.TxNum, txTask.BlockNum)
		syscall := func(contract accounts.Address, data []byte, ibs *state.IntraBlockState, header *types.Header, constCall bool) ([]byte, error) {
			ret, err := protocol.SysCallContract(contract, data, cc, ibs, header, rw.execArgs.Engine, constCall /* constCall */, *rw.vmCfg, getHash)
			return ret, err
		}
		result.Err = rw.execArgs.Engine.Initialize(cc, rw.chain, header, ibs, syscall, rw.logger, hooks)
		if result.Err == nil {
			result.Err = ibs.StateReadError()
		}
		if result.Err == nil {
			ibs.EndTransaction()
		}
	case txTask.IsBlockEnd():
		if txTask.BlockNumber() == 0 {
			break
		}
		result.TraceTos = map[accounts.Address]struct{}{}
		result.TraceTos[accounts.InternAddress(header.Coinbase)] = struct{}{}
		for _, uncle := range txTask.Uncles {
			result.TraceTos[accounts.InternAddress(uncle.Coinbase)] = struct{}{}
		}
	default:
		tracer := calltracer.NewCallTracer(nil)
		result.Err = func() error {
			rw.taskGasPool.Reset(txTask.InclusionGas(), txTask.Tx().GetBlobGas())
			rw.vmCfg.Tracer = tracer.Tracer().Hooks
			ibs.SetTxContext(txTask.BlockNumber(), txTask.TxIndex)
			txn := txTask.Tx()

			msg, err := txTask.TxMessage()
			if err != nil {
				return err
			}
			txContext := protocol.NewEVMTxContext(msg)
			rw.evm.ResetBetweenBlocks(txTask.EvmBlockContext, txContext, ibs, *rw.vmCfg, rules)
			if hooks != nil && hooks.OnTxStart != nil {
				hooks.OnTxStart(rw.evm.GetVMContext(), txn, msg.From())
			}

			// MA applytx
			applyRes, err := protocol.ApplyMessage(rw.evm, msg, rw.taskGasPool, true /* refunds */, false /* gasBailout */, rw.execArgs.Engine)
			if err == nil {
				err = protocol.PostProcessTx(rw.execArgs.Engine, rw.execArgs.ChainConfig, ibs, txTask.Txs, txTask.TxIndex)
			}
			if err != nil {
				return err
			} else {
				result.ExecutionResult = *applyRes
				// End the tx, clearing the journal for the next one.
				ibs.EndTransaction()

				result.Logs = ibs.GetRawLogs(txTask.TxIndex)
				result.TraceFroms = tracer.Froms()
				result.TraceTos = tracer.Tos()
			}
			return nil
		}()
	}
	rw.vmCfg.Tracer = nil
	return &result
}

func (rw *HistoricalTraceWorker) ResetTx(chainTx kv.TemporalTx) {
	if rw.background && rw.chainTx != nil {
		rw.chainTx.Rollback()
		rw.chainTx = nil
	}
	if chainTx != nil {
		rw.chainTx = chainTx
		rw.stateReader.SetTx(rw.chainTx)
		//rw.stateWriter.SetTx(rw.chainTx)
		rw.chain = consensuschain.NewReader(rw.execArgs.ChainConfig, rw.chainTx, rw.execArgs.BlockReader, rw.logger)
	}
}

// immutable (aka. global) params required for block execution. can instantiate once at app-start
type ExecArgs struct {
	ChainDB     kv.TemporalRoDB
	Genesis     *types.Genesis
	BlockReader dbservices.FullBlockReader
	Engine      rules.Engine
	Dirs        datadir.Dirs
	ChainConfig *chain.Config
	Workers     int
}

func NewHistoricalTraceWorkers(consumer TraceConsumer, cfg *ExecArgs, ctx context.Context, toTxNum uint64, in *QueueWithRetry, workerCount int, outputTxNum *atomic.Uint64, logger log.Logger) *errgroup.Group {
	g, ctx := errgroup.WithContext(ctx)

	// can afford big limits - because historical execution doesn't need conflicts-resolution
	resultChannelLimit := workerCount * 128
	heapLimit := workerCount * 128
	out := NewResultsQueue(resultChannelLimit, heapLimit) // mapGroup owns (and closing) it

	g.Go(func() (err error) {
		defer func() {
			if rec := recover(); rec != nil {
				err = fmt.Errorf("'map worker' paniced: %s, %s", rec, dbg.Stack())
				logger.Error("map worker panic", "error", err)
			}
		}()
		defer func() {
			out.Close()
		}()
		return doHistoryMap(ctx, consumer, cfg, in, workerCount, out, logger)
	})
	g.Go(func() (err error) {
		defer func() {
			if rec := recover(); rec != nil {
				err = fmt.Errorf("'reduce worker' paniced: %s, %s", rec, dbg.Stack())
				logger.Error("reduce worker panic", "error", err)
			}
		}()
		return doHistoryReduce(ctx, consumer, cfg, toTxNum, outputTxNum, out, logger)
	})
	return g
}

func doHistoryReduce(ctx context.Context, consumer TraceConsumer, cfg *ExecArgs, toTxNum uint64, outputTxNum *atomic.Uint64, out *ResultsQueue, logger log.Logger) error {
	tx, err := cfg.ChainDB.BeginTemporalRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Re-runs a result that took other gas than its block left.
	replay := NewHistoricalTraceWorker(ctx, consumer, nil, nil, false, cfg, logger)
	replay.ResetTx(tx)
	defer replay.ibs.Close()
	resultProcessor := historicalResultProcessor{replay: replay}

	for outputTxNum.Load() <= toTxNum {
		closed, err := out.AwaitDrain(ctx, 10*time.Millisecond)
		if err != nil {
			return err
		}

		if closed {
			if outputTxNum.Load() <= toTxNum {
				logger.Warn("not all txnums proceeded", "toTxNum", toTxNum, "outputTxNum", outputTxNum.Load())
				return fmt.Errorf("not all txnums proceeded: toTxNum=%d, outputTxNum=%d", toTxNum, outputTxNum.Load())
			}
			return nil
		}

		processedTxNum, _, err := resultProcessor.processResults(consumer, cfg, out, outputTxNum.Load(), tx, true, logger)
		if err != nil {
			return fmt.Errorf("processResultQueueHistorical: %w", err)
		}
		if processedTxNum > 0 {
			outputTxNum.Store(processedTxNum)
		}
	}

	return nil
}

func doHistoryMap(ctx context.Context, consumer TraceConsumer, cfg *ExecArgs, in *QueueWithRetry, workerCount int, out *ResultsQueue, logger log.Logger) error {
	workers := make([]*HistoricalTraceWorker, workerCount)
	mapGroup, ctx := errgroup.WithContext(ctx)
	// we all errors in background workers (except ctx.Cancel), because applyLoop will detect this error anyway.
	// and in applyLoop all errors are critical
	for i := range workerCount {
		workers[i] = NewHistoricalTraceWorker(ctx, consumer, in, out, true, cfg, logger)
		mapGroup.Go(func() error {
			return workers[i].Run()
		})
	}
	defer func() {
		_ = mapGroup.Wait()
		for _, w := range workers {
			w.ResetTx(nil)
		}
	}()
	return mapGroup.Wait()
}

type historicalResultProcessor struct {
	blockResult BlockResult
	blockGas    protocol.GasUsed // gas the block counts so far, which from Amsterdam is not its receipts'
	replay      *HistoricalTraceWorker
}

func (p *historicalResultProcessor) processResults(consumer TraceConsumer, cfg *ExecArgs, rws *ResultsQueue, outputTxNumIn uint64, tx kv.TemporalTx, forceStopAtBlockEnd bool, logger log.Logger) (outputTxNum uint64, stopedAtBlockEnd bool, err error) {
	rwsIt := rws.Iter()

	outputTxNum = outputTxNumIn
	for rwsIt.Has(outputTxNum) {
		result := rwsIt.PopNext()
		txTask := result.Task.(*TxTask)
		outputTxNum++

		hooks := result.TracingHooks()
		if result.Err != nil {
			hooks.EmitTxEnd(nil, result.ExecutionResult.TxnGasUsage, result.Err)
			return outputTxNum, false, fmt.Errorf("bn=%d, tn=%d: %w", result.BlockNumber(), result.Version().TxNum, result.Err)
		}

		var prev *types.Receipt
		if txTask.TxIndex > 0 {
			prev = p.blockResult.Receipts[txTask.TxIndex-1]
		} else { //nolint:staticcheck
			// TODO get the previous reciept from the DB
		}

		if txTask.TxIndex >= 0 && !txTask.IsBlockEnd() {
			limit := txTask.BlockGasLimit()
			left := protocol.NewBlockGasPool(limit-min(limit, p.blockGas.BlockExecution), limit-min(limit, p.blockGas.BlockState), 0)
			stale, err := txTask.BindBlockGas(left)
			if err != nil {
				return outputTxNum, false, fmt.Errorf("bn=%d, tn=%d: %w", result.BlockNumber(), result.Version().TxNum, err)
			}
			if stale {
				if result = p.replay.RunTxTask(txTask); result.Err != nil {
					hooks.EmitTxEnd(nil, result.ExecutionResult.TxnGasUsage, result.Err)
					return outputTxNum, false, fmt.Errorf("bn=%d, tn=%d: %w", result.BlockNumber(), result.Version().TxNum, result.Err)
				}
			}
			p.blockGas.AddResult(&result.ExecutionResult)
		}

		receipt, err := result.CreateNextReceipt(prev)
		if err != nil {
			hooks.EmitTxEnd(receipt, result.ExecutionResult.TxnGasUsage, err)
			return outputTxNum, false, fmt.Errorf("bn=%d, tn=%d: %w", result.BlockNumber(), result.Version().TxNum, err)
		}
		hooks.EmitTxEnd(receipt, result.ExecutionResult.TxnGasUsage, nil)

		if receipt != nil {
			p.blockResult.Receipts = append(p.blockResult.Receipts, receipt)
		}

		if result.IsBlockEnd() {
			if result.BlockNumber() > 0 {
				var stateErr error
				func() {
					chainReader := consensuschain.NewReader(cfg.ChainConfig, tx, cfg.BlockReader, logger)
					// End of block transaction in a block
					reader := state.NewHistoryReaderV3(tx, outputTxNum)
					ibs := state.New(reader)
					defer ibs.Close()
					ibs.SetNoConflictDetection()
					ibs.SetTxContext(txTask.BlockNumber(), txTask.TxIndex)
					getHash := protocol.GetHashFnFromChain(txTask.Header, chainReader)
					syscall := func(contract accounts.Address, data []byte) ([]byte, error) {
						return protocol.SysCallContract(contract, data, cfg.ChainConfig, ibs, txTask.Header, cfg.Engine, false /* constCall */, vm.Config{}, getHash)
					}

					_, err := cfg.Engine.Finalize(cfg.ChainConfig, types.CopyHeader(txTask.Header), ibs, txTask.Uncles, p.blockResult.Receipts, txTask.Withdrawals, chainReader, syscall, true /* skipReceiptsEval */, logger)
					if stateErr = ibs.StateReadError(); stateErr != nil {
						return
					}
					if err != nil {
						result.Err = err
						return
					}
					result.Logs = append(result.Logs, ibs.GetRawLogs(txTask.TxIndex)...)
				}()
				if stateErr != nil {
					return outputTxNum, false, fmt.Errorf("bn=%d, tn=%d: %w", result.BlockNumber(), result.Version().TxNum, stateErr)
				}
			}

			p.blockResult.Complete = true
		}

		if err := consumer.Reduce(&p.blockResult, result, tx); err != nil {
			return outputTxNum, false, err
		}

		if result.IsBlockEnd() {
			p.blockResult = BlockResult{}
			p.blockGas = protocol.GasUsed{}
			stopedAtBlockEnd = true
			if forceStopAtBlockEnd {
				break
			}
		}
	}
	return
}

func CustomTraceMapReduce(ctx context.Context, fromBlock, toBlock uint64, consumer TraceConsumer, tx kv.TemporalTx, cfg *ExecArgs, logger log.Logger) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("'CustomTraceMapReduce' paniced: %s, %s", rec, dbg.Stack())
			log.Warn("[StageCustomTrace]", "err", err)
		}
	}()

	br := cfg.BlockReader
	chainConfig := cfg.ChainConfig

	txNumsReader := cfg.BlockReader.TxnumReader()

	fromTxNum, err := txNumsReader.Min(ctx, tx, fromBlock)
	if err != nil {
		return err
	}
	if toBlock > 0 {
		toBlock-- // [fromBlock,toBlock)
	}
	toTxNum, err := txNumsReader.Max(ctx, tx, toBlock)
	if err != nil {
		return err
	}

	// "Map-Reduce on history" is conflict-free - means we don't need "Retry" feature.
	// But still can use this data-type as simple queue.
	in := NewQueueWithRetry(10_000)
	defer in.Close()

	WorkerCount := estimate.AlmostAllCPUs()
	if cfg.Workers > 0 {
		WorkerCount = cfg.Workers
	}

	{
		fromStep, toStep, err := BlkRangeToSteps(ctx, tx, fromBlock, toBlock, txNumsReader)
		if err != nil {
			return err
		}
		log.Info("[custom_trace] batch start", "blocks", fmt.Sprintf("%s-%s", common.PrettyExact(fromBlock), common.PrettyExact(toBlock)), "steps", fmt.Sprintf("%.2f-%.2f", fromStep, toStep), "workers", cfg.Workers)
	}

	getHeaderFunc := func(hash common.Hash, number uint64) (h *types.Header, err error) {
		if tx != nil && WorkerCount == 1 {
			h, err = cfg.BlockReader.Header(ctx, tx, hash, number)
		} else {
			if viewErr := cfg.ChainDB.View(ctx, func(tx kv.Tx) error {
				h, err = cfg.BlockReader.Header(ctx, tx, hash, number)
				return nil
			}); viewErr != nil {
				return nil, viewErr
			}

			if err != nil {
				return nil, err
			}
		}
		return h, err
	}

	outTxNum := &atomic.Uint64{}
	outTxNum.Store(fromTxNum)

	ctx, cancleCtx := context.WithCancel(ctx)
	workers := NewHistoricalTraceWorkers(consumer, cfg, ctx, toTxNum, in, WorkerCount, outTxNum, logger)
	defer func() { _ = workers.Wait() }()

	workersExited := &atomic.Bool{}
	go func() {
		if err := workers.Wait(); err != nil {
			cancleCtx()
		}
		workersExited.Store(true)
	}()

	// snapshots are often stored on chaper drives. don't expect low-read-latency and manually read-ahead.
	// can't use OS-level ReadAhead - because Data >> RAM
	// it also warmsup state a bit - by touching senders/coninbase accounts and code
	readAhead, clean := BlocksReadAhead(ctx, 2, cfg.ChainDB, cfg.Engine, cfg.BlockReader)
	defer clean()

	inputTxNum := fromTxNum
	for blockNum := fromBlock; blockNum <= toBlock && !workersExited.Load(); blockNum++ {
		select {
		case readAhead <- blockNum:
		default:
		}

		var b *types.Block
		b, err = BlockWithSenders(ctx, nil, tx, br, blockNum)
		if err != nil {
			return err
		}
		if b == nil {
			// TODO: panic here and see that overall process deadlock
			return fmt.Errorf("nil block %d", blockNum)
		}
		txs := b.Transactions()
		header := b.HeaderNoCopy()
		f := protocol.GetHashFn(header, getHeaderFunc)
		getHashFnMute := &sync.Mutex{}
		getHashFn := func(n uint64) (common.Hash, error) {
			getHashFnMute.Lock()
			defer getHashFnMute.Unlock()
			return f(n)
		}
		blockContext := protocol.NewEVMBlockContext(header, getHashFn, cfg.Engine, accounts.NilAddress /* author */, chainConfig)
		for txIndex := -1; txIndex <= len(txs); txIndex++ {
			// Do not oversend, wait for the result heap to go under certain size
			txTask := &TxTask{
				Header:          header,
				Uncles:          b.Uncles(),
				Txs:             txs,
				TxNum:           inputTxNum,
				TxIndex:         txIndex,
				EvmBlockContext: blockContext,
				Withdrawals:     b.Withdrawals(),
				Config:          cfg.ChainConfig,
				// use history reader instead of state reader to catch up to the tx where we left off
				HistoryExecution: true,
				// Trace:            true,
			}

			in.Add(ctx, txTask)
			inputTxNum++
		}

		// run heavy computation in current goroutine - because it's not a bottleneck
		// it will speed up `processResultQueueHistorical` goroutine
		for _, t := range b.Transactions() {
			t.Hash()
		}
	}
	in.Close() // no more work. no retries in map-reduce. means can close here.

	if err := workers.Wait(); err != nil {
		return fmt.Errorf("WorkersPool: %w", err)
	}

	return nil
}

func BlockWithSenders(ctx context.Context, db kv.RoDB, tx kv.Tx, blockReader dbservices.BlockReader, blockNum uint64) (b *types.Block, err error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	if tx == nil {
		tx, err = db.BeginRo(context.Background())
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()
	}
	b, err = blockReader.BlockByNumber(context.Background(), tx, blockNum)
	if err != nil {
		return nil, err
	}
	if b == nil {
		return nil, nil
	}
	return b, err
}

func BlkRangeToSteps(ctx context.Context, tx kv.TemporalTx, fromBlock, toBlock uint64, txNumsReader rawdbv3.TxNumsReader) (float64, float64, error) {
	fromTxNum, err := txNumsReader.Min(ctx, tx, fromBlock)
	if err != nil {
		return 0, 0, err
	}
	toTxNum, err := txNumsReader.Max(ctx, tx, toBlock)
	if err != nil {
		return 0, 0, err
	}

	stepSize := tx.Debug().StepSize()
	return float64(fromTxNum) / float64(stepSize), float64(toTxNum) / float64(stepSize), nil
}
