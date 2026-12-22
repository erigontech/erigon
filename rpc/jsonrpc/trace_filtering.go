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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"time"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/consensuschain"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	protocolrules "github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/node/shards"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/rpc/transactions"
)

const (
	rewardTraceType      = "reward"
	rewardTypeBlock      = "block"
	rewardTypeUncle      = "uncle"
	rewardTypeWithdrawal = "withdrawal"
)

type withdrawalBalanceDiff struct {
	address common.Address
	prev    uint256.Int
	amount  uint256.Int
	existed bool
}

// Transaction implements trace_transaction
func (api *TraceAPIImpl) Transaction(ctx context.Context, txHash common.Hash, traceConfig *config.TraceConfig) (_ ParityTraces, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	tx, err := api.kv.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockNumber, txNum, ok, err := api.txnLookup(ctx, tx, txHash)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}

	err = api.BaseAPI.checkBlockHistoryAvailable(ctx, tx, blockNumber)
	if err != nil {
		return nil, err
	}

	header, err := api.canonicalHeaderByNumber(ctx, tx, blockNumber)
	if err != nil {
		return nil, err
	}
	if header == nil {
		return nil, nil
	}

	txIndex, err := api.txnIndexInBlock(ctx, tx, blockNumber, txNum)
	if err != nil {
		return nil, err
	}

	bn := hexutil.Uint64(blockNumber)
	hash := header.Hash()
	// Returns an array of trace arrays, one trace array for each transaction
	trace, err := api.callTransaction(ctx, tx, header, []string{TraceTypeTrace}, txIndex, traceConfig)
	if err != nil {
		return nil, err
	}

	out := make([]ParityTrace, 0, len(trace.Trace))
	blockno := uint64(bn)
	for _, pt := range trace.Trace {
		pt.BlockHash = &hash
		pt.BlockNumber = &blockno
		pt.TransactionHash = trace.TransactionHash
		txpos := uint64(txIndex)
		pt.TransactionPosition = &txpos
		out = append(out, *pt)
	}

	return out, err
}

// Get implements trace_get
func (api *TraceAPIImpl) Get(ctx context.Context, txHash common.Hash, traceAddress []hexutil.Uint64, traceConfig *config.TraceConfig) (*ParityTrace, error) {
	traces, err := api.Transaction(ctx, txHash, traceConfig)
	if err != nil {
		return nil, err
	}

	path := common.SliceMap(traceAddress, func(level hexutil.Uint64) int { return int(level) })
	for i := range traces {
		if slices.Equal(traces[i].TraceAddress, path) {
			return &traces[i], nil
		}
	}
	return nil, nil
}

func rewardKindToString(kind protocolrules.RewardKind) string {
	switch kind {
	case protocolrules.RewardAuthor:
		return rewardTypeBlock
	case protocolrules.RewardEmptyStep:
		return "emptyStep"
	case protocolrules.RewardExternal:
		return "external"
	case protocolrules.RewardUncle:
		return rewardTypeUncle
	default:
		return "unknown"
	}
}

func newRewardTrace(blockHash common.Hash, blockNum uint64, author common.Address, rewardType string, amount uint256.Int) ParityTrace {
	var tr ParityTrace
	rewardAction := &RewardTraceAction{}
	rewardAction.Author = author
	rewardAction.RewardType = rewardType
	rewardAction.Value = hexutil.U256(amount)
	bh := blockHash
	tr.Action = rewardAction
	tr.BlockHash = &bh
	tr.BlockNumber = new(uint64)
	*tr.BlockNumber = blockNum
	tr.Type = rewardTraceType
	tr.TraceAddress = []int{}
	return tr
}

// Block implements trace_block
func (api *TraceAPIImpl) Block(ctx context.Context, blockNr rpc.BlockNumber, traceConfig *config.TraceConfig) (_ ParityTraces, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	if err := rejectPendingNumber(blockNr); err != nil {
		return nil, err
	}
	tx, err := api.kv.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	blockNum, hash, _, err := rpchelper.GetBlockNumber(ctx, rpc.BlockNumberOrHashWithNumber(blockNr), tx, api._blockReader)
	if err != nil {
		return nil, unknownBlockAsResourceNotFound(err)
	}
	if blockNum == 0 {
		return []ParityTrace{}, nil
	}
	bn := hexutil.Uint64(blockNum)

	// if we've pruned this history away for this block then just return early
	// to save any red herring errors
	err = api.BaseAPI.checkBlockHistoryAvailable(ctx, tx, blockNum)
	if err != nil {
		return nil, err
	}

	// Extract transactions from block
	block, bErr := api.blockWithSenders(ctx, tx, hash, blockNum)
	if bErr != nil {
		return nil, bErr
	}
	if block == nil {
		return nil, fmt.Errorf("could not find block %d", uint64(bn))
	}

	cfg, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, err
	}
	// Rewards are those of the canonical block: overridden header fields would break the uncle
	// distances, the PoW/PoS choice and the trace_filter address index.
	var rewards []protocolrules.Reward
	traces, wdiffs, err := api.callBlock(ctx, tx, block, []string{TraceTypeTrace}, cfg, traceConfig,
		func(syscall protocolrules.SystemCall) error {
			var err error
			rewards, err = api.engine().CalculateRewards(cfg, block.Header(), block.Uncles(), syscall)
			return err
		})
	if err != nil {
		return nil, err
	}

	out := make([]ParityTrace, 0, len(traces))
	for txno, trace := range traces {
		txpos := uint64(txno)
		for _, pt := range trace.Trace {
			pt.BlockHash = &hash
			pt.BlockNumber = &blockNum
			pt.TransactionHash = trace.TransactionHash
			pt.TransactionPosition = &txpos
			out = append(out, *pt)
		}
	}

	blockHash := block.Hash()
	blockNum = block.NumberU64()
	for _, r := range rewards {
		out = append(out, newRewardTrace(blockHash, blockNum, r.Beneficiary.Value(), rewardKindToString(r.Kind), r.Amount))
	}

	if traceConfig.IncludeWithdrawalsEnabled() {
		for _, wd := range wdiffs {
			out = append(out, newRewardTrace(blockHash, blockNum, wd.address, rewardTypeWithdrawal, wd.amount))
		}
	}

	return out, err
}

func traceFilterBitmapsV3(tx kv.TemporalTx, req TraceFilterRequest, from, to uint64) (fromAddresses, toAddresses map[common.Address]struct{}, allBlocks stream.U64, err error) {
	fromAddresses = make(map[common.Address]struct{}, len(req.FromAddress))
	toAddresses = make(map[common.Address]struct{}, len(req.ToAddress))
	var fromClause, toClause []kv.IndexKey

	for _, addr := range req.FromAddress {
		if addr != nil {
			fromClause = append(fromClause, kv.IndexKey{Idx: kv.TracesFromIdx, Key: addr[:]})
			fromAddresses[*addr] = struct{}{}
		}
	}

	for _, addr := range req.ToAddress {
		if addr != nil {
			toClause = append(toClause, kv.IndexKey{Idx: kv.TracesToIdx, Key: addr[:]})
			toAddresses[*addr] = struct{}{}
		}
	}

	// Special case - if no addresses specified, take all traces
	if len(req.FromAddress) == 0 && len(req.ToAddress) == 0 {
		return fromAddresses, toAddresses, stream.Range[uint64](from, to), nil
	}

	var clauses [][]kv.IndexKey
	switch {
	case req.Mode != TraceFilterModeUnion && len(fromClause) > 0 && len(toClause) > 0:
		clauses = [][]kv.IndexKey{fromClause, toClause}
	case len(fromClause)+len(toClause) > 0:
		clauses = [][]kv.IndexKey{append(fromClause, toClause...)}
	default:
		return fromAddresses, toAddresses, stream.EmptyU64, nil
	}
	allBlocks, err = tx.IndexJoin(kv.IndexQuery{Clauses: clauses, FromTs: int(from), ToTs: int(to), Asc: order.Asc})
	if err != nil {
		return nil, nil, nil, err
	}
	return fromAddresses, toAddresses, allBlocks, nil
}

// Filter implements trace_filter
// NOTE: We do not store full traces - we just store index for each address
// Pull blocks which have txs with matching address
func (api *TraceAPIImpl) Filter(ctx context.Context, req TraceFilterRequest, traceConfig *config.TraceConfig, stream *jsonstream.Stream) (err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	if req.BlockHash != nil && (req.FromBlock != nil || req.ToBlock != nil) {
		return &rpc.CustomError{Message: errBlockHashWithRange, Code: rpc.ErrCodeInvalidParams}
	}
	if req.FromBlock != nil {
		if err := rejectPendingNumber(*req.FromBlock); err != nil {
			return err
		}
	}
	if req.ToBlock != nil {
		if err := rejectPendingNumber(*req.ToBlock); err != nil {
			return err
		}
	}
	dbtx, err1 := api.kv.BeginTemporalRo(ctx)
	if err1 != nil {
		return fmt.Errorf("traceFilter cannot open tx: %w", err1)
	}
	defer dbtx.Rollback()

	// Omitted bounds default to the latest executed block, as in eth_getLogs.
	latest, err := rpchelper.GetLatestExecutedBlockNumber(dbtx)
	if err != nil {
		return err
	}
	fromBlock, toBlock := latest, latest
	if req.BlockHash != nil {
		if fromBlock, err = api.resolveFilterBlockHash(ctx, dbtx, *req.BlockHash); err != nil {
			return err
		}
		toBlock = fromBlock
	}
	if req.FromBlock != nil {
		if fromBlock, err = api.resolveFilterBound(ctx, dbtx, *req.FromBlock, latest); err != nil {
			return err
		}
	}
	if req.ToBlock != nil {
		if toBlock, err = api.resolveFilterBound(ctx, dbtx, *req.ToBlock, latest); err != nil {
			return err
		}
	}
	if fromBlock > toBlock {
		return &rpc.CustomError{Message: fmt.Sprintf("%s: fromBlock %d is greater than toBlock %d", errInvalidBlockRange, fromBlock, toBlock), Code: rpc.ErrCodeInvalidParams}
	}

	// if we've pruned this history away for this block then just return early
	// to save any red herring errors

	err = api.BaseAPI.checkBlockHistoryRangeAvailable(ctx, dbtx, fromBlock, toBlock)
	if err != nil {
		return err
	}

	if err := overrideBlockContext(traceConfig, &evmtypes.BlockContext{}); err != nil {
		return err
	}
	oeConfig, err := parseOeTracerConfig(traceConfig)
	if err != nil {
		return err
	}

	return api.filterV3(ctx, dbtx, fromBlock, toBlock, req, stream, traceConfig, oeConfig)
}

// resolveFilterBound resolves an explicit trace_filter bound. A bound past the
// latest executed block is invalid params, as in eth_getLogs, rather than an
// empty or clamped result: the txnum index silently clamps a target past
// execution to the last available txnum.
func (api *TraceAPIImpl) resolveFilterBound(ctx context.Context, tx kv.Tx, bound rpc.BlockNumber, latest uint64) (uint64, error) {
	if bound >= 0 && uint64(bound) > latest {
		return 0, errBlockRangeIntoFuture
	}
	blockNum, err := api.resolveCommittedBlockNumber(ctx, tx, rpc.BlockNumberOrHashWithNumber(bound))
	if err != nil {
		return 0, unknownBlockAsResourceNotFound(err)
	}
	if blockNum > latest {
		return 0, errBlockRangeIntoFuture
	}
	return blockNum, nil
}

// resolveFilterBlockHash resolves the block a blockHash filter selects, as
// eth_getLogs does: only a canonical block of tx, so that a side-chain hash is
// never answered with the canonical block at its height. The block must also
// be executed, so that an empty result always belongs to the requested block.
// An unknown, noncanonical or unexecuted block is not found (-32001); a body
// below the prune boundary keeps the pruned-history error.
func (api *TraceAPIImpl) resolveFilterBlockHash(ctx context.Context, tx kv.Tx, hash common.Hash) (uint64, error) {
	blockNum, err := api.resolveLogsBlockHash(ctx, tx, hash)
	if err == nil {
		err = rpchelper.CheckBlockExecuted(tx, blockNum)
	}
	var notExecuted *rpchelper.BlockNotExecutedError
	if errors.Is(err, errBlockHashNotFound) || errors.As(err, &notExecuted) {
		return 0, &rpc.ResourceNotFoundError{Message: err.Error()}
	}
	return blockNum, err
}

func unknownBlockAsResourceNotFound(err error) error {
	if errors.As(err, &rpc.BlockNotFoundErr{}) || errors.As(err, &rpchelper.NonCanonicalHashError{}) {
		return &rpc.ResourceNotFoundError{Message: err.Error()}
	}
	return err
}

// callBlockError maps a block selector failure of trace_call and trace_callMany.
// A hash selects a non-canonical block unless requireCanonical is set, but its
// state is not kept, so the block is known and its state unavailable.
func callBlockError(err error, block rpc.BlockNumberOrHash) error {
	if !block.RequireCanonical && errors.As(err, &rpchelper.NonCanonicalHashError{}) {
		return &rpc.CustomError{Code: 4444, Message: err.Error()}
	}
	return unknownBlockAsResourceNotFound(err)
}

func (api *TraceAPIImpl) filterV3(ctx context.Context, dbtx kv.TemporalTx, fromBlock, toBlock uint64, req TraceFilterRequest, stream *jsonstream.Stream, traceConfig *config.TraceConfig, oeConfig OeTracerConfig) error {
	var fromTxNum, toTxNum uint64
	var err error

	if api.blockRangeLimit != 0 && (toBlock-fromBlock) > uint64(api.blockRangeLimit) {
		return &rpc.InvalidParamsError{Message: fmt.Sprintf("%s: %d", errExceedBlockRange, api.blockRangeLimit)}
	}

	if fromBlock > 0 {
		fromTxNum, err = api._txNumReader.Min(ctx, dbtx, fromBlock)
		if err != nil {
			return err
		}
	}
	toTxNum, err = api._txNumReader.Max(ctx, dbtx, toBlock) // toBlock is an inclusive bound
	if err != nil {
		return err
	}
	toTxNum++ //+1 because internally Erigon using semantic [from, to), but some RPC have different semantic
	fromAddresses, toAddresses, allTxs, err := traceFilterBitmapsV3(dbtx, req, fromTxNum, toTxNum)
	if err != nil {
		return err
	}
	it := rawdbv3.TxNums2BlockNums(ctx, dbtx, api._txNumReader, allTxs, order.Asc)
	defer it.Close()

	chainConfig, err := api.chainConfig(ctx, dbtx)
	if err != nil {
		return err
	}
	engine := api.engine()

	// Execute all transactions in picked blocks

	count := uint64(^uint(0)) // this just makes it easier to use below
	if req.Count != nil {
		count = *req.Count
	}
	if count == 0 {
		stream.WriteEmptyArray()
		return nil
	}
	after := uint64(0) // this just makes it easier to use below
	if req.After != nil {
		after = *req.After
	}
	vmConfig := vm.Config{}
	nSeen := uint64(0)
	nExported := uint64(0)
	// The result array opens on the first exported trace so that an error
	// before it yields an error-only response instead of "result" plus "error".
	first := true
	// exportTrace returns done=true once count traces were exported: the array
	// is sealed and the scan must stop, so a later failure in traces the client
	// never asked for cannot invalidate a complete response.
	exportTrace := func(tr *ParityTrace) (done bool, err error) {
		nSeen++
		if nSeen <= after {
			return false, nil
		}
		if err := tr.checkKinds(); err != nil {
			return false, err
		}
		if first {
			stream.WriteArrayStart()
			first = false
		}
		tr.marshalFastJSONTo(stream)
		if err := stream.Flush(); err != nil { // Client can use result of 1 tx-trace
			return false, err
		}
		nExported++
		if nExported == count {
			stream.WriteArrayEnd()
			return true, nil
		}
		return false, nil
	}
	includeAll := len(fromAddresses) == 0 && len(toAddresses) == 0

	var lastBlockHash common.Hash
	var lastHeader *types.Header
	var lastSigner *types.Signer
	var lastRules *chain.Rules
	var lastBaseFee uint256.Int

	isPos := false

	traceFilterTxn := func(blockNum, txNum uint64, txIndex int, txn types.Transaction, msg *types.Message) (*TraceCallResult, error) {
		traceResult := &TraceCallResult{Trace: []*ParityTrace{}}
		var ot OeTracer
		ot.config = oeConfig
		ot.compat = api.compatibility
		ot.r = traceResult
		ot.traceAddr = []int{}
		vmConfig.Tracer = ot.Tracer().Hooks

		blockCtx := transactions.NewEVMBlockContext(engine, lastHeader, true /* requireCanonical */, dbtx, api._blockReader, chainConfig)
		if err := overrideBlockContext(traceConfig, &blockCtx); err != nil {
			return nil, err
		}
		ts := state.NewVersionedCall(state.NewHistoryReaderV3(dbtx, txNum)).WithTxContext(blockNum, txIndex)
		defer ts.Close()

		evmTxCtx := protocol.NewEVMTxContext(msg)
		evm := vm.NewEVM(blockCtx, evmTxCtx, ts, chainConfig, vmConfig)

		gp, err := replayGasPool(dbtx, lastHeader, lastRules, msg, txIndex, txNum)
		if err != nil {
			return nil, err
		}
		ts.SetHooks(ot.Tracer().Hooks)

		if ot.Tracer() != nil && ot.Tracer().Hooks.OnTxStart != nil {
			ot.Tracer().OnTxStart(evm.GetVMContext(), txn, msg.From())
		}

		var timer *time.Timer
		if api.evmCallTimeout > 0 {
			timer = time.AfterFunc(api.evmCallTimeout, evm.Cancel)
		}
		execResult, execErr := protocol.ApplyMessage(evm, msg, gp, true /* refunds */, false /* gasBailout */, engine)
		if timer != nil {
			timer.Stop()
		}

		if timer != nil && evm.Cancelled() {
			timeoutErr := fmt.Errorf("execution aborted (timeout = %v)", api.evmCallTimeout)
			if ot.Tracer() != nil {
				ot.Tracer().EmitTxEnd(nil, mdgas.TxnGasUsage{}, timeoutErr)
			}
			return nil, timeoutErr
		}
		if execErr != nil {
			if ot.Tracer() != nil {
				ot.Tracer().EmitTxEnd(nil, mdgas.TxnGasUsage{}, execErr)
			}
			return nil, execErr
		}
		if ot.Tracer() != nil && ot.Tracer().Hooks.HasTxEndHook() {
			ot.Tracer().EmitTxEnd(execResult.ReceiptForTracing(), execResult.TxnGasUsage, nil)
		}
		traceResult.Output = bytes.Clone(execResult.ReturnData)
		if err := ethapi.FinalizeCallTx(ts, evm.ChainRules()); err != nil {
			return nil, err
		}
		return traceResult, nil
	}

	for it.HasNext() {
		if err := ctx.Err(); err != nil {
			return err
		}
		txNum, blockNum, txIndex, isFnalTxn, _, blockNumChanged, err := it.Next()
		if err != nil {
			return err
		}

		if blockNumChanged {
			if lastHeader, err = api._blockReader.HeaderByNumber(ctx, dbtx, blockNum); err != nil {
				return err
			}
			if lastHeader == nil {
				return fmt.Errorf("header not found: %d", blockNum)
			}

			if !isPos && chainConfig.TerminalTotalDifficulty != nil {
				header := lastHeader
				isPos = header.Difficulty.IsZero() || header.Difficulty.Cmp(chainConfig.TerminalTotalDifficulty) >= 0
			}

			lastBlockHash = lastHeader.Hash()
			blockCtx := transactions.NewEVMBlockContext(engine, lastHeader, true /* requireCanonical */, dbtx, api._blockReader, chainConfig)
			if err := overrideBlockContext(traceConfig, &blockCtx); err != nil {
				return err
			}
			lastSigner = types.MakeSigner(chainConfig, blockCtx.BlockNumber, blockCtx.Time)
			lastRules = blockCtx.Rules(chainConfig)
			lastBaseFee = blockCtx.BaseFee
		}
		if isFnalTxn {
			// TODO(yperbasis) proper rewards for Gnosis

			// if we are in POS
			// we don't check for uncles or block rewards
			if isPos {
				continue
			}
			// the genesis block is not mined, so it pays no rewards
			if blockNum == 0 {
				continue
			}

			body, _, err := api._blockReader.Body(ctx, dbtx, lastBlockHash, blockNum)
			if err != nil {
				return err
			}
			// Block reward section, handle specially
			minerReward, uncleRewards := ethash.AccumulateRewards(chainConfig, lastHeader, body.Uncles)
			if _, ok := toAddresses[lastHeader.Coinbase]; ok || includeAll {
				tr := newRewardTrace(lastBlockHash, blockNum, lastHeader.Coinbase, rewardTypeBlock, minerReward)
				done, err := exportTrace(&tr)
				if err != nil {
					return err
				}
				if done {
					return nil
				}
			}
			for i, uncle := range body.Uncles {
				if _, ok := toAddresses[uncle.Coinbase]; ok || includeAll {
					if i < len(uncleRewards) {
						tr := newRewardTrace(lastBlockHash, blockNum, uncle.Coinbase, rewardTypeUncle, uncleRewards[i])
						done, err := exportTrace(&tr)
						if err != nil {
							return err
						}
						if done {
							return nil
						}
					}
				}
			}
			continue
		}
		if txIndex == -1 { // is system tx
			continue
		}
		txIndexU64 := uint64(txIndex)
		//fmt.Printf("txNum=%d, blockNum=%d, txIndex=%d\n", txNum, blockNum, txIndex)
		txn, ok, err := api._txnReader.TxnByIdxInBlock(ctx, dbtx, blockNum, txIndex)
		if err != nil {
			return err
		}
		if !ok {
			continue // guess block doesn't have transactions
		}
		txHash := txn.Hash()
		if err := checkOverriddenSigner(traceConfig, lastSigner, txn); err != nil {
			return err
		}
		msg, err := txn.AsMessage(*lastSigner, &lastBaseFee, lastRules)
		if err != nil {
			return err
		}

		traceResult, err := traceFilterTxn(blockNum, txNum, txIndex, txn, msg)
		if err != nil {
			return err
		}
		isIntersectionMode := req.Mode != TraceFilterModeUnion
		for _, pt := range traceResult.Trace {
			if includeAll || filterTrace(pt, fromAddresses, toAddresses, isIntersectionMode) {
				pt.BlockHash = &lastBlockHash
				pt.BlockNumber = &blockNum
				pt.TransactionHash = &txHash
				pt.TransactionPosition = &txIndexU64
				done, err := exportTrace(pt)
				if err != nil {
					return err
				}
				if done {
					return nil
				}
			}
		}
	}
	if first {
		stream.WriteEmptyArray()
	} else {
		stream.WriteArrayEnd()
	}
	return nil
}

func filterTrace(pt *ParityTrace, fromAddresses map[common.Address]struct{}, toAddresses map[common.Address]struct{}, isIntersectionMode bool) bool {
	f, t := false, false
	switch action := pt.Action.(type) {
	case *CallTraceAction:
		_, f = fromAddresses[action.From]
		_, t = toAddresses[action.To]
	case *CreateTraceAction:
		_, f = fromAddresses[action.From]

		if res, ok := pt.Result.(*CreateTraceResult); ok {
			if res.Address != nil {
				_, t = toAddresses[*res.Address]
			}
		}
	case *SuicideTraceAction:
		_, f = fromAddresses[action.Address]
		_, t = toAddresses[action.RefundAddress]
	}

	if isIntersectionMode {
		return (len(fromAddresses) == 0 || f) && (len(toAddresses) == 0 || t)
	} else {
		return f || t
	}
}

func (api *TraceAPIImpl) callBlock(
	ctx context.Context,
	dbtx kv.TemporalTx,
	block *types.Block,
	traceTypes []string,
	cfg *chain.Config,
	traceConfig *config.TraceConfig,
	// withSyscall, when non-nil, runs against the block's state before it is
	// closed. Callers needing a SystemCall must use it: the state does not
	// outlive this call.
	withSyscall func(protocolrules.SystemCall) error,
) ([]*TraceCallResult, []withdrawalBalanceDiff, error) {
	blockNumber := block.NumberU64()
	pNo := blockNumber
	if pNo > 0 {
		pNo -= 1
	}

	header := block.Header()
	engine := api.engine()
	blockCtx := transactions.NewEVMBlockContext(engine, header, true /* requireCanonical */, dbtx, api._blockReader, cfg)
	if err := overrideBlockContext(traceConfig, &blockCtx); err != nil {
		return nil, nil, err
	}
	rules := blockCtx.Rules(cfg)
	signer := types.MakeSigner(cfg, blockCtx.BlockNumber, blockCtx.Time)
	txs := block.Transactions()

	callParams := make([]TraceCallParam, 0, len(txs))

	err := rpchelper.CheckBlockExecuted(dbtx, blockNumber)
	if err != nil {
		return nil, nil, err
	}

	stateReader, err := rpchelper.CreateUncachedStateReaderFromBlockNumber(ctx, dbtx, pNo, false, 0, api._txNumReader)
	if err != nil {
		return nil, nil, err
	}
	stateCache, err := api.blockStartStateCache(dbtx, block.HeaderNoCopy(), cfg, rules, stateReader)
	if err != nil {
		return nil, nil, err
	}
	cachedReader := state.NewCachedReader(stateReader, stateCache)
	cachedWriter := state.NewCachedWriter(state.NewNoopWriter(), stateCache)

	msgs := make([]*types.Message, len(txs))
	for i, txn := range txs {
		txnHash := txn.Hash()
		msg, err := txn.AsMessage(*signer, &blockCtx.BaseFee, rules)
		if err != nil {
			return nil, nil, fmt.Errorf("convert txn into msg: %w", err)
		}

		callParams = append(callParams, TraceCallParam{
			txHash:     &txnHash,
			traceTypes: traceTypes,
		})

		msgs[i] = msg
	}

	// Use parallel execution when replaying historical blocks without stateDiff or vmTrace:
	// each tx can read its own pre-state independently from the temporal DB,
	// so workers never share mutable state and need no conflict detection.
	// vmTrace is excluded because the parallel path does not initialise
	// traceResult.VmTrace.
	// Parallel leaves ts at InitializeBlockExecution only; block-end system
	// calls (AuRa rewards) rebuild post-tx state from history below.
	hasStateDiff := false
	hasVmTrace := false
	for _, t := range traceTypes {
		switch t {
		case TraceTypeStateDiff:
			hasStateDiff = true
		case TraceTypeVmTrace:
			hasVmTrace = true
		}
		if hasStateDiff && hasVmTrace {
			break
		}
	}
	hsr, isHistoricalStateReader := stateReader.(state.HistoricalStateReader)
	var baseTxNum uint64
	if isHistoricalStateReader {
		baseTxNum = hsr.GetTxNum()
	}

	var traces []*TraceCallResult
	cmErr := errNoReplayReadTx
	usedParallel := false
	// Parallel workers read canonical history. BlockOverrides only reshape the
	// EVM context, so a reward syscall that depends on overridden tx writes
	// (for example TIMESTAMP) would see the wrong storage. Stay sequential when
	// a reward callback and block overrides are both present.
	hasBlockOverrides := traceConfig != nil && traceConfig.BlockOverrides != nil
	canParallel := isHistoricalStateReader && !hasStateDiff && !hasVmTrace && len(txs) > 1 && !api.remoteBlocks
	// When BlockOverrides reshape tx execution, keep the history reader pinned
	// at baseTxNum. Advancing it would let a cache miss pull canonical writes
	// that the overridden replay never made; ts already carries the simulated
	// post-state for the reward syscall.
	freezeHistoryForOverrides := withSyscall != nil && hasBlockOverrides
	if canParallel && !freezeHistoryForOverrides {
		traces, cmErr = api.doCallBlockParallel(ctx, dbtx, baseTxNum, txs, msgs, callParams, header, traceConfig)
		usedParallel = cmErr == nil
	}
	bs := state.NewBlockState(nil)
	if errors.Is(cmErr, errNoReplayReadTx) {
		traces, _, cmErr = api.doCallBlock(ctx, dbtx, stateReader, stateCache, cachedWriter, cachedReader, bs, txs, msgs, callParams,
			header, true /* requireCanonical */, true /* blockReplay */, !freezeHistoryForOverrides, false /* noBaseFee */, traceConfig, nil /* overrides */)
	}

	if cmErr != nil {
		return nil, nil, cmErr
	}
	// Withdrawals and the block-end system calls see every tx.
	endState := state.AcquireExec(cachedReader, bs, block.NumberU64(), len(txs))
	defer state.ReleasePooled(endState)

	// Collect balance diffs for beacon chain withdrawals; prev is read only when stateDiff is requested.
	wdiffs := make([]withdrawalBalanceDiff, 0, len(block.Withdrawals()))
	for _, w := range block.Withdrawals() {
		var prev uint256.Int
		var existed bool
		if hasStateDiff {
			addr := accounts.InternAddress(w.Address)
			var err error
			prev, err = endState.GetBalance(addr)
			if err != nil {
				return nil, nil, err
			}
			existed, err = endState.Exist(addr)
			if err != nil {
				return nil, nil, err
			}
		}
		var amountWei uint256.Int
		amountWei.Mul(uint256.NewInt(uint64(w.Amount)), uint256.NewInt(common.GWei))
		wdiffs = append(wdiffs, withdrawalBalanceDiff{
			address: w.Address,
			prev:    prev,
			amount:  amountWei,
			existed: existed,
		})
	}

	blockCtx.GetHash = protocol.GetHashFn(header, func(hash common.Hash, number uint64) (*types.Header, error) {
		return api._blockReader.Header(ctx, dbtx, hash, number)
	})
	// Parallel path: reward/finalize may need post-tx history. Allocate that
	// IBS only on the first syscall. Ethash and post-Merge CalculateRewards
	// often never call syscall, so eager allocation would be wasted on every
	// mainnet trace_block (issue #26963).
	syscallIbs := endState
	var parallelRewardIbs *state.TransactionState
	syscall := func(contract accounts.Address, data []byte) ([]byte, error) {
		ibsForCall := syscallIbs
		if usedParallel {
			if parallelRewardIbs == nil {
				// History at baseTxNum+len(txs) is the block-end txNum: after all
				// user txs, before the reward call's own writes.
				parallelRewardIbs = state.NewVersionedCall(state.NewHistoryReaderV3(dbtx, baseTxNum+uint64(len(txs)))).WithTxContext(block.NumberU64(), len(txs))
			}
			ibsForCall = parallelRewardIbs
		}
		return protocol.SysCallContractWithBlockContext(contract, data, cfg, ibsForCall, blockCtx, false /* constCall */, vm.Config{})
	}

	if withSyscall != nil {
		// Register cleanup before the callback: AuRa's reward helper can panic
		// after the first syscall (for example while decoding return data). A
		// defer placed after withSyscall would never run in that case.
		defer func() {
			if parallelRewardIbs != nil {
				parallelRewardIbs.Close()
			}
		}()
		err := withSyscall(syscall)
		if err != nil {
			return nil, nil, err
		}
		checkIbs := syscallIbs
		if parallelRewardIbs != nil {
			checkIbs = parallelRewardIbs
		}
		if err := checkIbs.StateReadError(); err != nil {
			return nil, nil, err
		}
	}
	return traces, wdiffs, nil
}

// doCallBlockParallel traces all transactions in a block concurrently, each on the
// history state before it.
//
// Preconditions (checked by the caller):
//   - stateReader is a HistoricalStateReader (historical block, not latest)
//   - no stateDiff is requested (stateDiff needs per-tx cloneCache isolation)
func (api *TraceAPIImpl) doCallBlockParallel(
	ctx context.Context,
	dbtx kv.TemporalTx,
	baseTxNum uint64,
	txns []types.Transaction,
	msgs []*types.Message,
	callParams []TraceCallParam,
	header *types.Header,
	traceConfig *config.TraceConfig,
) ([]*TraceCallResult, error) {
	chainConfig, err := api.chainConfig(ctx, dbtx)
	if err != nil {
		return nil, err
	}
	engine := api.engine()

	var cancel context.CancelFunc
	if api.evmCallTimeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, api.evmCallTimeout)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
	defer cancel()

	results := make([]*TraceCallResult, len(txns))

	replay, err := replayTxnsParallel(ctx, api.kv, dbtx, header.Number.Uint64(), baseTxNum, len(txns), replayWorkerCount(runtime.GOMAXPROCS(0), len(txns)), len(txns), func(_ context.Context, workerTx kv.TemporalTx) (func(int) error, error) {
		// blockCtx captures workerTx in its GetHash closure, so it cannot
		// be shared across workers (each needs its own copy).
		blockCtx := transactions.NewEVMBlockContext(engine, header, true /* requireCanonical */, workerTx, api._blockReader, chainConfig)
		if err := overrideBlockContext(traceConfig, &blockCtx); err != nil {
			return nil, err
		}
		chainRules := blockCtx.Rules(chainConfig)
		oeConfig, err := parseOeTracerConfig(traceConfig)
		if err != nil {
			return nil, err
		}

		return func(txIndex int) error {
			msg := msgs[txIndex]
			workerTs := state.NewVersionedCall(state.NewHistoryReaderV3(workerTx, baseTxNum+uint64(txIndex))).WithTxContext(blockCtx.BlockNumber, txIndex)
			defer workerTs.Close()

			traceResult := &TraceCallResult{Trace: []*ParityTrace{}, TransactionHash: callParams[txIndex].txHash}

			var ot OeTracer
			ot.config = oeConfig
			ot.compat = api.compatibility
			ot.r = traceResult
			// TraceTypeTrace is always active here; initialise traceAddr unconditionally.
			ot.traceAddr = []int{}

			tracer := ot.Tracer()
			vmConfig := vm.Config{Tracer: tracer.Hooks}

			workerTs.SetHooks(tracer.Hooks)

			txCtx := protocol.NewEVMTxContext(msg)
			evm := vm.NewEVM(blockCtx, txCtx, workerTs, chainConfig, vmConfig)
			gp, err := replayGasPool(workerTx, header, chainRules, msg, txIndex, baseTxNum+uint64(txIndex))
			if err != nil {
				return err
			}

			if tracer.Hooks.OnTxStart != nil {
				tracer.Hooks.OnTxStart(evm.GetVMContext(), txns[txIndex], msg.From())
			}

			execResult, execErr := protocol.ApplyMessage(evm, msg, gp, true /* refunds */, false /* gasBailout */, engine)
			if execErr != nil {
				tracer.Hooks.EmitTxEnd(nil, mdgas.TxnGasUsage{}, execErr)
				return fmt.Errorf("txIndex %d: %w", txIndex, execErr)
			}

			if tracer.Hooks.HasTxEndHook() {
				tracer.Hooks.EmitTxEnd(execResult.ReceiptForTracing(), execResult.TxnGasUsage, nil)
			}

			if err := ethapi.FinalizeCallTx(workerTs, chainRules); err != nil {
				return err
			}

			traceResult.Output = bytes.Clone(execResult.ReturnData)
			results[txIndex] = traceResult
			return nil
		}, nil
	})
	if err != nil {
		return nil, err
	}
	if err := replay.Wait(); err != nil {
		return nil, err
	}
	return results, nil
}

func (api *TraceAPIImpl) callTransaction(
	ctx context.Context,
	dbtx kv.TemporalTx,
	header *types.Header,
	traceTypes []string,
	txIndex int,
	traceConfig *config.TraceConfig,
) (*TraceCallResult, error) {
	blockNumber := header.Number.Uint64()
	pNo := blockNumber
	if pNo > 0 {
		pNo -= 1
	}

	engine := api.engine()
	txn, ok, err := api._txnReader.TxnByIdxInBlock(ctx, dbtx, blockNumber, txIndex)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("transaction not found at block %d, index %d", blockNumber, txIndex)
	}

	if err := rpchelper.CheckBlockExecuted(dbtx, blockNumber); err != nil {
		return nil, err
	}

	// History holds the block's opening system calls; re-running them would
	// cache what they read at block start, stale once doCall moves to txIndex.
	stateReader, err := rpchelper.CreateUncachedStateReaderFromBlockNumber(ctx, dbtx, pNo, false, 0, api._txNumReader)
	if err != nil {
		return nil, err
	}
	stateCache := shards.NewStateCache(
		32, 0, /* no limit */
	) // this cache living only during current RPC call, but required to store state writes

	// The engine's per-transaction rule reads the transaction's neighbours.
	var blockTxs types.Transactions
	if _, ok := engine.(protocolrules.TxPostProcessor); ok {
		block, err := api.blockWithSenders(ctx, dbtx, header.Hash(), blockNumber)
		if err != nil {
			return nil, err
		}
		if block == nil {
			return nil, fmt.Errorf("block %d not found", blockNumber)
		}
		blockTxs = block.Transactions()
	}

	txnHash := txn.Hash()
	callParam := TraceCallParam{
		txHash:     &txnHash,
		traceTypes: traceTypes,
	}

	return api.doCall(ctx, dbtx, stateReader, stateCache, state.NewCachedWriter(state.NewNoopWriter(), stateCache), txn, blockTxs, callParam,
		header, true /* requireCanonical */, txIndex, traceConfig)
}

// replayGasPool returns the gas pool of msg, the transaction at txIndex and txNum
// of header's block, replayed without the transactions before it: a message
// taking its gas from the block gets what the receipt domain says they left.
// From Amsterdam it does not hold what a block counts, and the messages taking
// gas from the block there encode all they get.
func replayGasPool(tx kv.TemporalTx, header *types.Header, rules *chain.Rules, msg *types.Message, txIndex int, txNum uint64) (*protocol.GasPool, error) {
	gas := msg.Gas()
	if protocol.TakesGasFromBlock(msg) && !rules.IsAmsterdam {
		var gasBefore uint64
		// Before the first transaction the receipt domain still holds the previous block's gas.
		if txIndex > 0 {
			var ok bool
			var err error
			if gasBefore, _, ok, err = rawtemporaldb.ReceiptGasAsOf(tx, txNum, txIndex); err != nil {
				return nil, err
			}
			if !ok {
				return nil, fmt.Errorf("block %d: no receipt for the gas used before tx %d", header.Number.Uint64(), txIndex)
			}
		}
		gas = header.GasLimit - min(header.GasLimit, gasBefore)
	}
	return new(protocol.GasPool).AddGas(gas).AddBlobGas(msg.BlobGas()), nil
}

// blockStartStateCache runs the block-start system calls of header on reader, before tx 0 as block execution
// runs them, and returns the cache that holds their writes. The cache lives for one RPC call.
func (api *BaseAPI) blockStartStateCache(dbtx kv.TemporalTx, header *types.Header, cfg *chain.Config, rules *chain.Rules, reader state.StateReader) (*shards.StateCache, error) {
	stateCache := shards.NewStateCache(32, 0 /* no limit */)
	engine, ok := api.engine().(protocolrules.Engine)
	if !ok {
		return nil, errors.New("engine is not rules.Engine")
	}
	logger := log.New("component", "trace_filtering")
	startState := state.AcquireExec(state.NewCachedReader(reader, stateCache), nil, header.Number.Uint64(), -1)
	defer state.ReleasePooled(startState)
	if err := protocol.InitializeBlockExecution(engine, consensuschain.NewReader(cfg, dbtx, api._blockReader, logger), header, cfg, startState, logger, nil); err != nil {
		return nil, err
	}
	if err := ethapi.FinalizeCallTxTo(startState, rules, state.NewCachedWriter(state.NewNoopWriter(), stateCache)); err != nil {
		return nil, err
	}
	return stateCache, nil
}

// TraceFilterRequest represents the arguments for trace_filter. As in
// eth_getLogs, range bounds are block numbers or tags, and BlockHash instead
// selects a single block by hash.
type TraceFilterRequest struct {
	BlockHash   *common.Hash      `json:"blockHash"`
	FromBlock   *rpc.BlockNumber  `json:"fromBlock"`
	ToBlock     *rpc.BlockNumber  `json:"toBlock"`
	FromAddress []*common.Address `json:"fromAddress"`
	ToAddress   []*common.Address `json:"toAddress"`
	Mode        TraceFilterMode   `json:"mode,omitempty"`
	After       *uint64           `json:"after"`
	Count       *uint64           `json:"count"`
}

// UnmarshalJSON rejects unknown fields, so a misspelled filter member fails
// instead of silently widening the match.
func (r *TraceFilterRequest) UnmarshalJSON(data []byte) error {
	type plain TraceFilterRequest
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	return dec.Decode((*plain)(r))
}

type TraceFilterMode string

const (
	// TraceFilterModeUnion matches either populated address list.
	TraceFilterModeUnion = "union"
	// TraceFilterModeIntersection is the default and matches every populated address list.
	TraceFilterModeIntersection = "intersection"
)

func (m *TraceFilterMode) UnmarshalJSON(data []byte) error {
	// An explicit null is the same as an omitted mode: the default, intersection.
	if string(data) == "null" {
		return nil
	}
	var mode string
	if err := json.Unmarshal(data, &mode); err != nil {
		return err
	}
	switch mode {
	case TraceFilterModeUnion, TraceFilterModeIntersection:
		*m = TraceFilterMode(mode)
		return nil
	default:
		return fmt.Errorf("invalid trace filter mode %q: want union or intersection", mode)
	}
}
