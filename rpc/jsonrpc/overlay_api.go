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

package jsonrpc

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/RoaringBitmap/roaring/v2/roaring64"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/common/u256"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/rpc/transactions"
)

type OverlayAPI interface {
	GetLogs(ctx context.Context, crit filters.FilterCriteria, stateOverride *ethapi.StateOverrides, rules *chain.Rules) ([]*types.Log, error)
	CallConstructor(ctx context.Context, address common.Address, code hexutil.Bytes) (*CreationCode, error)
}

// OverlayAPIImpl is implementation of the OverlayAPIImpl interface based on remote Db access
type OverlayAPIImpl struct {
	*BaseAPI
	db                        kv.TemporalRoDB
	GasCap                    uint64
	OverlayGetLogsTimeout     time.Duration
	OverlayReplayBlockTimeout time.Duration
	OtsAPI                    OtterscanAPI
}

type CreationCode struct {
	Code *hexutil.Bytes `json:"code"`
}

type blockReplayTask struct {
	idx         int
	BlockNumber int64
}

type blockReplayResult struct {
	BlockNumber int64        `json:"block_number"`
	Logs        []*types.Log `json:"logs,omitempty"`
	Error       string       `json:"error,omitempty"`
}

// NewOverlayAPI returns OverlayAPIImpl instance
func NewOverlayAPI(base *BaseAPI, db kv.TemporalRoDB, cfg *rpccfg.OverlayApiConfig, otsApi OtterscanAPI) *OverlayAPIImpl {
	return &OverlayAPIImpl{
		BaseAPI:                   base,
		db:                        db,
		GasCap:                    cfg.GasCap,
		OverlayGetLogsTimeout:     cfg.OverlayGetLogsTimeout,
		OverlayReplayBlockTimeout: cfg.OverlayReplayBlockTimeout,
		OtsAPI:                    otsApi,
	}
}

func checkTransactionGasCap(txn types.Transaction, gasCap uint64) error {
	// Ordinary transactions are bounded by their full gas limit on every fork.
	limits, err := protocol.TransactionGasLimits(txn, false /* isAmsterdam */)
	if err != nil {
		return &rpc.InvalidParamsError{Message: "invalid transaction gas limits: " + err.Error()}
	}
	// For frame transactions, apply the cap independently to execution and state
	// gas, matching block inclusion.
	if gasLimit := max(limits.Execution, limits.State); gasCap != 0 && gasLimit > gasCap {
		return clientLimitExceededError(fmt.Sprintf("transaction gas limit %d exceeds the RPC gas cap %d", gasLimit, gasCap))
	}
	return nil
}

func (api *OverlayAPIImpl) applyGasBudget(msg *types.Message) {
	// Frame execution reads its signed budgets from the transaction envelope,
	// so changing the message allowance leaves those budgets unchanged.
	msg.ChangeGas(api.GasCap, api.GasCap)
	// The RPC budget may exceed the transaction gas-limit ceilings.
	msg.SetCheckGas(false)
	msg.SetSkipExecutionGasCap(true)
}

func (api *OverlayAPIImpl) CallConstructor(ctx context.Context, address common.Address, code hexutil.Bytes) (*CreationCode, error) {
	defer func(start time.Time) { log.Trace("CallConstructor finished", "runtime", time.Since(start)) }(time.Now())

	var originalCreate2InitCode *vm.Create2InitCode
	// The lookup opens its own tx, so it comes before this one (see kv.WithRequestAcquire).
	lookupCtx := context.WithValue(ctx, create2InputHookKey{}, func(input []byte) {
		originalCreate2InitCode = vm.NewCreate2InitCode(input)
	})
	creationData, err := api.OtsAPI.GetContractCreator(lookupCtx, address)
	if err != nil {
		return nil, err
	}
	if creationData == nil {
		return nil, fmt.Errorf("no contract at %x", address)
	}

	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, err
	}

	blockNum, txNum, ok, err := api.txnLookup(ctx, tx, creationData.Tx)
	if err != nil {
		return nil, err
	}

	if !ok {
		return nil, errors.New("contract construction txn not found")
	}

	err = api.BaseAPI.checkPruneBlocks(ctx, tx, blockNum)
	if err != nil {
		return nil, err
	}

	block, err := api.blockByNumberWithSenders(ctx, tx, blockNum)
	if err != nil {
		return nil, err
	}

	if block == nil {
		return nil, fmt.Errorf("block not found: %d", blockNum)
	}

	transactionIndex, err := api.txnIndexInBlock(ctx, tx, blockNum, txNum)
	if err != nil {
		return nil, err
	}
	txns := block.Transactions()
	if transactionIndex >= len(txns) || txns[transactionIndex].Hash() != creationData.Tx {
		return nil, fmt.Errorf("could not find txn hash")
	}
	if err := api.checkPruneTransactionHistoryAtIndex(ctx, tx, blockNum, uint64(transactionIndex)); err != nil {
		return nil, err
	}

	creationTx := txns[transactionIndex]
	// Signed frame budgets cannot be clamped like an ordinary message's gas limit.
	if creationTx.Type() == types.FrameTxType {
		if err := checkTransactionGasCap(creationTx, api.GasCap); err != nil {
			return nil, err
		}
	}

	err = rpchelper.CheckBlockExecuted(tx, blockNum)
	if err != nil {
		return nil, err
	}

	// The history at the creation transaction already holds the effects of the earlier ones.
	stateReader, err := rpchelper.CreateHistoryStateReaderAtTxNum(ctx, tx, blockNum, txNum, api._txNumReader)
	if err != nil {
		return nil, err
	}

	header := block.HeaderNoCopy()
	if header == nil {
		return nil, fmt.Errorf("block %d(%x) not found", blockNum, block.Hash())
	}

	blockCtx := transactions.NewEVMBlockContext(ctx, api.engine(), header, tx, api.viewReader(), chainConfig)
	signer := types.MakeSigner(chainConfig, blockNum, block.Time())
	rules := blockCtx.Rules(chainConfig)

	gp := new(protocol.GasPool).AddGas(math.MaxUint64).AddBlobGas(math.MaxUint64)
	cur := state.AcquireExec(stateReader, nil, blockNum, transactionIndex)
	defer state.ReleasePooled(cur)

	msg, err := creationTx.AsMessage(*signer, block.BaseFee(), rules)
	if err != nil {
		return nil, err
	}

	contractAddr := types.CreateAddress(msg.From().Value(), msg.Nonce())
	if creationTx.IsContractDeploy() && contractAddr == address {
		// Intrinsic gas is charged on the message data before the EVM applies the initcode override.
		msg.SetData(code)
	}
	if creationTx.Type() != types.FrameTxType {
		// The gas bailout skips the sender's upfront fee, which the constructor can observe, so charge
		// it before the RPC allowance replaces the gas limit. Frame transactions pay their own fees.
		gasFee, blobFee, err := protocol.UpfrontFees(msg, blockCtx.BlobBaseFee)
		if err != nil {
			return nil, err
		}
		if err := cur.SubBalance(msg.From(), u256.Add(gasFee, blobFee), tracing.BalanceDecreaseGasBuy); err != nil {
			return nil, err
		}
	}
	api.applyGasBudget(msg)
	txCtx := protocol.NewEVMTxContext(msg)
	ct := OverlayCreateTracer{contractAddress: accounts.InternAddress(address), statedb: cur}
	evm := vm.NewEVM(blockCtx, txCtx, cur, chainConfig, vm.Config{
		Tracer: ct.TracingHooks(),
		OverrideInitCode: func(target accounts.Address) ([]byte, bool) {
			return code, target == ct.contractAddress
		},
		OriginalCreate2InitCode: originalCreate2InitCode,
		OnInitCodeOverrideError: ct.onInitCodeOverrideError,
	})

	// The message is never finalized.
	cur.SetNoOrigins()
	_, err = protocol.ApplyMessage(evm, msg, gp, true /* refunds */, true /* gasBailout */, api.engine())
	if err != nil {
		return nil, cmp.Or(ct.err, err)
	}
	// A later rollback can undo a successful deployment. Read the surviving code
	// from state, checking SELFDESTRUCT first because deletion happens at finalization.
	selfdestructed, err := cur.HasSelfdestructed(ct.contractAddress)
	if err != nil {
		return nil, err
	}
	if selfdestructed {
		return nil, ct.err
	}
	runtimeCode, err := cur.GetCode(ct.contractAddress)
	if err != nil {
		return nil, err
	}
	if len(runtimeCode) > 0 {
		c := hexutil.Bytes(runtimeCode)
		return &CreationCode{Code: &c}, nil
	}
	return nil, ct.err
}

func (api *OverlayAPIImpl) GetLogs(ctx context.Context, crit filters.FilterCriteria, stateOverride *ethapi.StateOverrides, _ *chain.Rules) ([]*types.Log, error) {
	if err := crit.ValidateTopicPositions(); err != nil {
		return nil, err
	}
	if err := checkLogQueryLimit(crit, api.logQueryLimit); err != nil {
		return nil, err
	}
	timeout := api.OverlayGetLogsTimeout
	var cancel context.CancelFunc
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, timeout)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
	defer cancel()

	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, err
	}

	defer func(start time.Time) { log.Trace("Executing overlay_getLogs finished", "runtime", time.Since(start)) }(time.Now())

	begin, end, err := getBeginEnd(ctx, tx, api, crit)
	if err != nil {
		return nil, err
	}

	// Re-executes with overridden code, so stored receipts cannot answer for it.
	err = api.BaseAPI.checkBlockHistoryRangeAvailable(ctx, tx, begin, end)
	if err != nil {
		return nil, err
	}

	if api.blockRangeLimit != 0 && (end-begin) > uint64(api.blockRangeLimit) {
		return nil, &rpc.InvalidParamsError{Message: fmt.Sprintf("%s: %d", errExceedBlockRange, api.blockRangeLimit)}
	}

	_, endHash, _, err := rpchelper.GetBlockNumber(ctx, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(end)), tx, api.viewReader())
	if err != nil {
		return nil, err
	}

	numBlocks := end - begin + 1
	var (
		results = make([]*blockReplayResult, numBlocks)
		pend    sync.WaitGroup
	)

	workerTxs, err := beginReplayReadTxs(ctx, api.db, min(runtime.NumCPU(), int(numBlocks)))
	if errors.Is(err, errNoReplayReadTx) {
		workerTxs, err = []kv.TemporalTx{tx}, nil // only the worker reads it from here on
	}
	if err != nil {
		return nil, err
	}
	// Each worker replays in a view of its own. A block keeps its hash only while the blocks below it keep
	// theirs, so the hash of the last block tells whether a view has the whole range.
	for _, workerTx := range workerTxs {
		if err := stillCanonical(workerTx, end, endHash); err != nil {
			for _, tx := range workerTxs {
				tx.Rollback()
			}
			return nil, err
		}
	}
	jobs := make(chan *blockReplayTask, len(workerTxs))
	for _, tx := range workerTxs {
		pend.Go(func() {
			defer tx.Rollback()
			for task := range jobs {
				blockNumber := task.BlockNumber
				if err := ctx.Err(); err != nil {
					results[task.idx] = &blockReplayResult{BlockNumber: task.BlockNumber, Error: err.Error()}
					continue
				}

				// try to recompute the state
				stateReader, err := rpchelper.CreateHistoryStateReader(ctx, tx, uint64(blockNumber), 0, api._txNumReader)
				if err != nil {
					results[task.idx] = &blockReplayResult{BlockNumber: task.BlockNumber, Error: err.Error()}
					continue
				}
				statedb := state.NewVersionedBlock(stateReader)
				func() {
					defer statedb.Close()
					blockLogs, err := api.replayBlock(ctx, uint64(blockNumber), statedb, chainConfig, tx, stateOverride)
					if err != nil {
						results[task.idx] = &blockReplayResult{BlockNumber: task.BlockNumber, Error: err.Error()}
						return
					}
					log.Debug("[GetLogs]", "len(blockLogs)", len(blockLogs))
					logs := filterLogs(blockLogs, crit.Addresses, crit.Topics)
					log.Debug("[GetLogs]", "len(logs)", len(logs))

					results[task.idx] = &blockReplayResult{BlockNumber: task.BlockNumber, Logs: logs}
				}()
			}
		})
	}

	hasOverrides := false
	allBlocks := roaring64.New()
	//TODO: use E3 iterators
	//for overlayAddress := range *stateOverride {
	//	hasOverrides = true
	//	fromB, err := bitmapdb.Get64(tx, kv.CallFromIndex, overlayAddress.Bytes(), begin, end+1)
	//	if err != nil {
	//		log.Error(err.Error())
	//		return nil, err
	//	}
	//
	//	toB, err := bitmapdb.Get64(tx, kv.CallToIndex, overlayAddress.Bytes(), begin, end+1)
	//	if err != nil {
	//		log.Error(err.Error())
	//		return nil, err
	//	}
	//
	//	allBlocks.Or(fromB)
	//	allBlocks.Or(toB)
	//}

	var failed error
	idx := 0
blockLoop:
	for blockNumber := begin; blockNumber <= end; blockNumber++ {
		if hasOverrides && !allBlocks.Contains(blockNumber) {
			log.Debug("skipping untouched blocked", "blockNumber", blockNumber)
			continue
		}

		// Send the trace task over for execution
		task := &blockReplayTask{idx: idx, BlockNumber: int64(blockNumber)}
		select {
		case <-ctx.Done():
			failed = ctx.Err()
			break blockLoop
		case jobs <- task:
		}
		idx++
	}
	close(jobs)
	pend.Wait()

	// If execution failed in between, abort
	if failed != nil {
		log.Error("[GetLogs]", "failed", failed)
		return nil, failed
	}

	logs := []*types.Log{}
	size := logsSize{limit: api.getLogsMaxBytes}
	for idx := range results {
		res := results[idx]
		if res == nil {
			continue
		}
		if res.Error != "" {
			return nil, fmt.Errorf("block %d: %s", res.BlockNumber, res.Error)
		}
		if err := size.add(res.Logs); err != nil {
			return nil, err
		}
		for _, l := range res.Logs {
			if api.getLogsMaxResults != 0 && len(logs) >= api.getLogsMaxResults {
				return nil, &rpc.InvalidParamsError{Message: fmt.Sprintf("%s: %d", errExceedLogResults, api.getLogsMaxResults)}
			}
			logs = append(logs, l)
		}
	}
	return logs, nil
}

func filterLogs(logs types.Logs, addresses []common.Address, topics [][]common.Hash) []*types.Log {
	return logs.Filter(addresses, topics, 0)
}

func (api *OverlayAPIImpl) replayBlock(ctx context.Context, blockNum uint64, statedb *state.TransactionState, chainConfig *chain.Config, tx kv.TemporalTx, stateOverride *ethapi.StateOverrides) ([]*types.Log, error) {
	log.Debug("[replayBlock] begin", "block", blockNum)
	var (
		hash               common.Hash
		replayTransactions types.Transactions
		evm                *vm.EVM
		blockCtx           evmtypes.BlockContext
		txCtx              evmtypes.TxContext
		overrideBlockHash  map[uint64]common.Hash
	)

	blockLogs := []*types.Log{}
	overrideBlockHash = make(map[uint64]common.Hash)

	blockNumber := rpc.BlockNumber(blockNum)
	blockNum, hash, _, err := rpchelper.GetBlockNumber(ctx, rpc.BlockNumberOrHash{BlockNumber: &blockNumber}, tx, api.viewReader())
	if err != nil {
		return nil, err
	}

	block, err := api.blockWithSenders(ctx, tx, hash, blockNum)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, fmt.Errorf("block %d(%x) not found", blockNum, hash)
	}

	replayTransactions = block.Transactions()
	log.Debug("[replayBlock] replayTx", "length", len(replayTransactions))

	header := block.HeaderNoCopy()

	timeout := api.OverlayReplayBlockTimeout
	ctx, storeEVM, cleanup := setupEVMTimeout(ctx, timeout)
	defer cleanup()

	getHash := transactions.MakeBlockHashProvider(ctx, tx, api.viewReader(), overrideBlockHash)

	blockCtx = protocol.NewEVMBlockContext(header, getHash, api.engine(), accounts.NilAddress, chainConfig)

	signer := types.MakeSigner(chainConfig, blockNum, blockCtx.Time)
	rules := blockCtx.Rules(chainConfig)

	// Each transaction runs in a fresh per-transaction state over the one shared block
	// store; FinalizeCallTx publishes its writes there so the next transaction reads them.
	firstTxIndex := statedb.TxnIndex()
	bs, reader := statedb.BlockState(), statedb.StateReader()

	// State overrides are a property of the base view: they apply through a reader every
	// transaction reads, not as a synthetic transaction in the version map.
	hasStateOverrides := stateOverride != nil && len(*stateOverride) > 0
	var precompiles vm.PrecompiledContracts
	if hasStateOverrides {
		if precompiles, err = stateOverride.ActivePrecompiles(rules); err != nil {
			return nil, err
		}
		if reader, err = ethapi.NewOverrideReader(reader, stateOverride); err != nil {
			return nil, err
		}
	}

	// Frames can read balances affected by earlier fees, so any frame
	// transaction requires original gas budgets and normal fee accounting
	// for the whole block.
	relaxedReplay := hasStateOverrides && !slices.ContainsFunc(replayTransactions, func(txn types.Transaction) bool {
		return txn.Type() == types.FrameTxType
	})
	// Overrides may increase aggregate gas use, so the block gas pool is unrestricted.
	gp := new(protocol.GasPool).AddGas(math.MaxUint64).AddBlobGas(math.MaxUint64)

	// try to replay all transactions in this block
	for idx, txn := range replayTransactions {
		log.Debug("[replayBlock] replaying transaction", "idx", idx, "transactionHash", txn.Hash())

		msg, err := txn.AsMessage(*signer, block.BaseFee(), rules)
		if err != nil {
			log.Error(err.Error())
			return nil, err
		}

		if relaxedReplay {
			api.applyGasBudget(msg)
			// Unlimited per-transaction allowances must not exhaust the block pool.
			gp.Reset(math.MaxUint64, math.MaxUint64)
		}
		txLogs, err := func() (types.Logs, error) {
			cur := state.AcquireExec(reader, bs, blockNum, firstTxIndex+idx)
			defer state.ReleasePooled(cur)
			// Each tx's logs take their block-wide index from the running block count the
			// finished transactions left in the shared store.
			firstLogIndex := bs.Receipts().LogIndex()
			txCtx = protocol.NewEVMTxContext(msg)
			evm = vm.NewEVM(blockCtx, txCtx, cur, chainConfig, vm.Config{})
			evm.SetPrecompiles(precompiles)
			storeEVM(evm)

			if _, err := protocol.ApplyMessage(evm, msg, gp, true /* refunds */, relaxedReplay /* gasBailout */, api.engine()); err != nil {
				return nil, err
			}
			if err := ethapi.FinalizeCallTx(cur, rules); err != nil {
				return nil, err
			}
			if evm.Cancelled() {
				return nil, fmt.Errorf("execution aborted (timeout = %v)", timeout)
			}

			// Execution has already removed reverted logs. Collect the surviving logs
			// independently of transaction status, as receipt construction does.
			txLogs := cur.GetLogs(cur.TxnIndex(), txn.Hash(), blockNum, header.Hash())
			txLogs.Reindex(firstLogIndex)
			return txLogs, nil
		}()
		if err != nil {
			log.Error(err.Error())
			return nil, err
		}
		for _, l := range txLogs {
			l.TxIndex = hexutil.Uint(idx)
		}
		log.Debug("[replayBlock]", "len(txLogs)", len(txLogs), "transactionHash", txn.Hash())
		blockLogs = append(blockLogs, txLogs...)
	}
	return blockLogs, nil
}

func getBeginEnd(ctx context.Context, tx kv.Tx, api *OverlayAPIImpl, crit filters.FilterCriteria) (uint64, uint64, error) {
	begin, end, _, err := api.resolveLogsRange(ctx, tx, crit, false)
	if err != nil {
		return 0, 0, err
	}

	if end < begin {
		return 0, 0, &rpc.InvalidParamsError{Message: fmt.Sprintf("end (%d) < begin (%d)", end, begin)}
	}
	if end > roaring.MaxUint32 {
		// Open-ended ranges use the forkchoice head visible to the caller's transaction.
		latest, err := rpchelper.GetLatestBlockNumber(tx)
		if err != nil {
			return 0, 0, err
		}
		if begin > latest {
			return 0, 0, fmt.Errorf("begin (%d) > latest (%d)", begin, latest)
		}
		end = latest
	}
	return begin, end, nil
}
