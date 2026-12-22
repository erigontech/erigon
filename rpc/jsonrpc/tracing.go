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
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/consensuschain"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/misc"
	protocolrules "github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state"
	tracersConfig "github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/jsonstream/ethjson"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/rpc/transactions"
)

// errPendingNotSupported prevents committed tracing from silently substituting
// the latest executed block for pending. Committed tracing has no pending block,
// so pending is an invalid parameter.
var errPendingNotSupported = &rpc.InvalidParamsError{Message: "tracing on top of pending is not supported"}

func rejectPendingNumber(blockNr rpc.BlockNumber) error {
	if blockNr == rpc.PendingBlockNumber {
		return errPendingNotSupported
	}
	return nil
}

func rejectPending(blockNrOrHash rpc.BlockNumberOrHash) error {
	if blockNrOrHash.IsPending() {
		return errPendingNotSupported
	}
	return nil
}

// TraceBlockByNumber implements debug_traceBlockByNumber. Returns Geth style block traces.
func (api *DebugAPIImpl) TraceBlockByNumber(ctx context.Context, blockNum rpc.BlockNumber, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) error {
	return wrapPrunedHistory(api.traceBlock(ctx, rpc.BlockNumberOrHashWithNumber(blockNum), config, stream))
}

// TraceBlockByHash implements debug_traceBlockByHash. Returns Geth style block traces.
func (api *DebugAPIImpl) TraceBlockByHash(ctx context.Context, hash common.Hash, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) error {
	return wrapPrunedHistory(api.traceBlock(ctx, rpc.BlockNumberOrHashWithHash(hash, true), config, stream))
}

func (api *DebugAPIImpl) traceBlock(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) error {
	if err := rejectPending(blockNrOrHash); err != nil {
		return err
	}
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	blockNumber, hash, _, err := rpchelper.ResolveExecutedBlock(ctx, true, blockNrOrHash, tx, api._blockReader)
	if err != nil {
		return err
	}

	if (blockNrOrHash.BlockHash == nil && hash == common.Hash{}) {
		return fmt.Errorf("block #%d not found", *blockNrOrHash.BlockNumber)
	}

	if blockNumber == 0 {
		return fmt.Errorf("genesis is not traceable")
	}

	// if we've pruned this history away for this block then just return early
	// to save any red herring errors
	err = api.BaseAPI.checkBlockHistoryAvailable(ctx, tx, blockNumber)
	if err != nil {
		return err
	}
	return api.traceStoredBlock(ctx, tx, hash, blockNumber, config, stream)
}

// traceStoredBlock traces the executed canonical block hash, read with its senders, on the history of its own
// transactions, which must be kept.
func (api *DebugAPIImpl) traceStoredBlock(ctx context.Context, tx kv.TemporalTx, hash common.Hash, blockNumber uint64, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) error {
	block, err := api.blockWithSenders(ctx, tx, hash, blockNumber)
	if err != nil {
		return err
	}
	if block == nil {
		return fmt.Errorf("invalid arguments; block with hash %x not found", hash)
	}
	return api.traceBlockTxns(ctx, tx, block, 0, config, stream)
}

// TraceBlock implements debug_traceBlock. It traces an RLP-encoded block on the state at the end of its parent,
// which must be a canonical, executed block whose state history is kept. The block itself need not be known; one
// that is stored and canonical is traced as debug_traceBlockByHash traces it.
func (api *DebugAPIImpl) TraceBlock(ctx context.Context, encodedBlock hexutil.Bytes, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) (err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	block := new(types.Block)
	if err := rlp.DecodeBytes(encodedBlock, block); err != nil {
		return fmt.Errorf("could not decode block: %w", err)
	}
	header := block.HeaderNoCopy()
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	parentNum, parentHash, parentIsLatest, err := rpchelper.ResolveExecutedBlock(ctx, true, rpc.BlockNumberOrHashWithHash(block.ParentHash(), true), tx, api._blockReader)
	if err != nil {
		return err
	}
	// The header of the canonical block passed the chain's own checks, so once the block is executed, and while
	// its history is kept, it is traced as debug_traceBlockByHash traces it. The hash covers the header only, so
	// the transactions must be the header's as well.
	canonicalHash, _, err := api._blockReader.CanonicalHash(ctx, tx, parentNum+1)
	if err != nil {
		return err
	}
	if canonicalHash == block.Hash() && !parentIsLatest && types.DeriveSha(block.Transactions()) == header.TxHash {
		err := api.checkBlockHistoryAvailable(ctx, tx, parentNum+1)
		if err == nil {
			return api.traceStoredBlock(ctx, tx, canonicalHash, parentNum+1, config, stream)
		}
		if !errors.Is(err, state.ErrPruned) {
			return err
		}
	}
	if err := api.checkPruneState(ctx, tx, parentNum); err != nil {
		return err
	}
	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return err
	}
	// AuRa stores the genesis epoch when block 1 starts, and here the header is the caller's.
	if parentNum == 0 && chainConfig.Aura != nil {
		return &rpc.InvalidParamsError{Message: "block 1 of an AuRa chain is traceable only as the stored canonical block"}
	}
	// From the merge on, and on a proof-of-stake or terminal parent, the header must pass the proof-of-stake header
	// rules on its parent, as in newPayload; before it the proof-of-work header rules except the clock, difficulty
	// and seal, and the parent-relative gas limit where an AuRa contract sets it. The parent's total difficulty
	// decides the terminal block only while it is kept: nodes prune it. A header with difficulty 0 starts the block
	// as proof-of-stake, so on a proof-of-work parent it must reach the terminal total difficulty.
	parent, err := api._blockReader.Header(ctx, tx, parentHash, parentNum)
	if err != nil {
		return err
	}
	if parent == nil {
		return fmt.Errorf("parent header %d not found", parentNum)
	}
	chainReader := consensuschain.NewReader(chainConfig, tx, api._blockReader, nil)
	terminal, tdErr := merge.IsTTDReached(chainReader, parentHash, parentNum)
	postMerge := parent.Difficulty.IsZero() || terminal || chainConfig.IsPostMerge(parentNum+1, header.Time)
	if postMerge || header.Difficulty.IsZero() {
		if err = merge.VerifyHeaderWithParent(chainConfig, header, parent); err == nil && !postMerge {
			err = cmp.Or(tdErr, errors.New("terminal total difficulty not reached"))
		}
	} else if err = ethash.VerifyHeaderBasics(chainReader, header, parent, false); err == nil && (chainConfig.Aura == nil || len(chainConfig.Aura.BlockGasLimitContractTransitions) == 0) {
		err = misc.VerifyParentGasLimit(chainConfig, parent, header)
	}
	if err != nil {
		return &rpc.InvalidParamsError{Message: err.Error()}
	}
	// The gas limit bounds neither the transactions that cannot run nor what a tracer writes for each step, so
	// the timeout bounds the request and the size of the answer.
	ctx, cancel := context.WithTimeout(ctx, api.evmCallTimeout)
	defer cancel()
	err = api.traceBlockTxns(ctx, tx, block, -1, config, stream)
	// Also when only the last transaction's entry failed on the deadline.
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("execution aborted (timeout = %v)", api.evmCallTimeout)
	}
	return err
}

// traceBlockTxns streams the traces of the block's transactions. stateTxIndex 0 reads the state after the
// stored block's initial system transaction from history; -1 starts at the end of the parent and runs the
// block's system calls here, for a block traced on its parent.
func (api *DebugAPIImpl) traceBlockTxns(ctx context.Context, tx kv.TemporalTx, block *types.Block, stateTxIndex int, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) error {
	if config == nil {
		config = &tracersConfig.TraceConfig{}
	}

	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return err
	}
	engine := api.engine()

	ts, blockCtx, stateReader, rules, signer, err := transactions.ComputeBlockContext(ctx, engine, block.HeaderNoCopy(), chainConfig, api._blockReader, nil, api._txNumReader, tx, stateTxIndex)
	if err != nil {
		return err
	}
	defer ts.Close()
	// Parallel replay reads each transaction's state from history, which only the stored block has.
	// A transaction traced alone gets neither the gas its block left it nor its post-processing.
	_, postProcesses := engine.(protocolrules.TxPostProcessor)
	if hsr, ok := stateReader.(state.HistoricalStateReader); ok && stateTxIndex == 0 && canTraceTxnsInParallel(config) && !api.remoteBlocks && !postProcesses {
		if workers := debugTraceBlockWorkers(block.Transactions().Len()); workers > 1 {
			err := api.traceBlockParallel(ctx, tx, block, hsr.GetTxNum(), config, chainConfig, rules, signer, stream, workers)
			if !errors.Is(err, errNoReplayReadTx) {
				return err
			}
		}
	}
	var precompiles vm.PrecompiledContracts
	if config.BlockOverrides != nil {
		if err := config.BlockOverrides.Override(&blockCtx); err != nil {
			return err
		}
	}

	txns := block.Transactions()
	firstTxIndex := ts.TxnIndex()
	bs, reader := ts.BlockState(), ts.StateReader()
	// A block traced on its parent runs its block-start system calls into a cache under the state overrides, as
	// history holds them under the overrides for a stored block, and its transactions share its gas limit, as
	// in block execution.
	var gp *protocol.GasPool
	if stateTxIndex < 0 {
		blockRules := blockCtx.Rules(chainConfig)
		// Before Amsterdam a transaction traced without refunds is charged its whole gas limit, so those of a
		// valid block would not fit the gas limit they share.
		if config.NoRefunds != nil && *config.NoRefunds && !blockRules.IsAmsterdam {
			return &rpc.InvalidParamsError{Message: "NoRefunds is not supported before Amsterdam for a block traced on its parent"}
		}
		// Each transaction of a valid block uses at least this much of the block gas limit, as newPayload checks.
		if minTxBlockGas := mdgas.MinTxBlockGas(blockRules.IsLondon, blockRules.IsPrague, blockRules.IsAmsterdam); uint64(len(txns)) > block.GasLimit()/minTxBlockGas {
			return &rpc.InvalidParamsError{Message: fmt.Sprintf("%v: %d transactions use at least %d gas each", protocol.ErrGasLimitReached, len(txns), minTxBlockGas)}
		}
		stateCache, err := api.blockStartStateCache(tx, block.HeaderNoCopy(), chainConfig, rules, reader)
		if err != nil {
			return err
		}
		reader = state.NewCachedReader(reader, stateCache)
		gp = protocol.NewGasPool(block.GasLimit(), chainConfig.GetMaxBlobGasPerBlock(blockCtx.Time))
	}

	// State overrides are a property of the base view: they apply through a reader every
	// transaction reads, and precompile moves apply to the EVM's precompile set. Neither
	// enters the version map as a synthetic transaction.
	if config.StateOverrides != nil {
		rules = blockCtx.Rules(chainConfig)
		if precompiles, err = config.StateOverrides.ActivePrecompiles(rules); err != nil {
			return err
		}
		if reader, err = ethapi.NewOverrideReader(reader, config.StateOverrides); err != nil {
			return err
		}
	}

	stream.WriteArrayStart()
	var gasUsed protocol.GasUsed
	for txnIndex := range txns {
		if err := ctx.Err(); err != nil {
			return err
		}
		var txnErr error
		if err := func() error {
			cur := state.AcquireExec(reader, bs, blockCtx.BlockNumber, firstTxIndex+txnIndex)
			defer state.ReleasePooled(cur)
			cur.SetNoConflictDetection()
			api.shareCodeByHash(cur)
			var usage mdgas.TxnGasUsage
			gasLeft := block.GasLimit() - min(block.GasLimit(), gasUsed.BlockGasUsed())
			usage, txnErr = api.writeTxnTrace(ctx, stream, block, txnIndex, cur, blockCtx, rules, signer, &gasLeft,
				protocol.TxPostProcess(engine, chainConfig, cur, txns, txnIndex), config, chainConfig, precompiles, gp)
			gasUsed.BlockExecution += usage.BlockExecutionGasUsed
			gasUsed.BlockState += usage.BlockStateGasUsed
			// Trace output can fail after execution. Finalize even then so the next
			// transaction starts with its own storage originals, journal and refunds.
			if err := ethapi.FinalizeCallTx(cur, rules); err != nil {
				return err
			}
			// A transaction stopped at its timeout leaves its state changes partial, so the rest are not traced.
			if errors.Is(txnErr, transactions.ErrTraceTimeout) || ctx.Err() != nil {
				return txnErr
			}
			return nil
		}(); err != nil {
			return err
		}

		if err := stream.Flush(); err != nil { // Client can use result of 1 tx-trace
			return err
		}
		// A transaction that does not fit in the gas or blob gas left makes the block invalid, so the rest are
		// not traced.
		if errors.Is(txnErr, protocol.ErrGasLimitReached) || errors.Is(txnErr, protocol.ErrBlobGasLimitReached) {
			break
		}
	}

	if stateTxIndex == 0 { // a supplied header's gas used is not checked
		assertTracedBlockGas(block, config, &gasUsed)
	}
	stream.WriteArrayEnd()
	return nil
}

// writeTxnTrace writes the {txHash, result} object of the txn at txnIndex and returns its gas.
// A transaction's error is answered inside its own object and returned. Without gp, a message that
// takes its gas from the block runs with blockGasLeft, when set.
func (api *DebugAPIImpl) writeTxnTrace(ctx context.Context, s *jsonstream.Stream, block *types.Block, txnIndex int, ts *state.TransactionState,
	blockCtx evmtypes.BlockContext, rules *chain.Rules, signer *types.Signer, blockGasLeft *uint64, postProcess func() error,
	config *tracersConfig.TraceConfig, chainConfig *chain.Config, precompiles vm.PrecompiledContracts, gp *protocol.GasPool,
) (mdgas.TxnGasUsage, error) {
	var usage mdgas.TxnGasUsage
	txn := block.Transactions()[txnIndex]
	txnHash := txn.Hash()
	s.WriteObjectStart()
	ethjson.Data(s, "txHash", txnHash[:])
	err := rpc.WriteFieldOrRewind(s, "result", func(s *jsonstream.Stream) error {
		msg, err := txn.AsMessage(*signer, block.BaseFee(), rules)
		if err != nil {
			return fmt.Errorf("convert transaction %s to message: %w", txnHash, err)
		}
		txCtx := evmtypes.TxContext{
			TxHash:     txnHash,
			Origin:     msg.From(),
			GasPrice:   *msg.GasPrice(),
			BlobHashes: msg.BlobHashes(),
		}
		usage, err = transactions.TraceTx(ctx, api.engine(), txn, msg, blockCtx, txCtx, &block.HeaderNoCopy().Number, block.Hash(), txnIndex, ts, postProcess,
			config, chainConfig, s, api.evmCallTimeout, precompiles, transactions.BlockGasPool(gp, msg, blockGasLeft))
		return err
	})
	if err != nil {
		s.Field("error").WriteString(err.Error())
	}
	s.WriteObjectEnd()
	return usage, err
}

// canTraceTxnsInParallel reports whether config lets every txn be traced on the canonical
// history state before it: the options that change the state one txn leaves to the next
// need a replay on one state.
func canTraceTxnsInParallel(config *tracersConfig.TraceConfig) bool {
	return config.Tracer != nil && config.StateOverrides == nil && config.BlockOverrides == nil &&
		(config.NoRefunds == nil || !*config.NoRefunds)
}

func assertTracedBlockGas(block *types.Block, config *tracersConfig.TraceConfig, gasUsed *protocol.GasUsed) {
	if !dbg.AssertEnabled || (config.NoRefunds != nil && *config.NoRefunds) {
		return
	}
	if blockGasUsed := gasUsed.BlockGasUsed(); block.GasUsed() != blockGasUsed {
		panic(fmt.Errorf("assert: block.GasUsed() %d != gasUsed %d. blockNum=%d", block.GasUsed(), blockGasUsed, block.NumberU64()))
	}
}

// TraceTransaction implements debug_traceTransaction. Returns Geth style transaction traces.
func (api *DebugAPIImpl) TraceTransaction(ctx context.Context, hash common.Hash, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) (err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return err
	}
	// Retrieve the transaction and assemble its EVM context
	blockNum, txNum, ok, err := api.txnLookup(ctx, tx, hash)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("transaction not found")
	}

	if blockNum == 0 {
		return fmt.Errorf("genesis is not traceable")
	}

	err = api.BaseAPI.checkPruneBlocks(ctx, tx, blockNum)
	if err != nil {
		return err
	}

	block, err := api.blockByNumberWithSenders(ctx, tx, blockNum)
	if err != nil {
		return err
	}
	if block == nil {
		stream.WriteNil()
		return nil
	}

	txnIndex, err := api.txnIndexInBlock(ctx, tx, blockNum, txNum)
	if err != nil {
		return err
	}
	if txnIndex >= block.Transactions().Len() {
		return fmt.Errorf("transaction %#x not found", hash)
	}
	if err := api.checkPruneTransactionHistoryAtIndex(ctx, tx, blockNum, uint64(txnIndex)); err != nil {
		return err
	}
	engine := api.engine()

	ts, blockCtx, reader, rules, signer, err := transactions.ComputeBlockContext(ctx, engine, block.HeaderNoCopy(), chainConfig, api._blockReader, nil, api._txNumReader, tx, txnIndex)
	if err != nil {
		return err
	}
	defer ts.Close()

	var precompiles vm.PrecompiledContracts
	if config != nil {
		if config.BlockOverrides != nil {
			if err := config.BlockOverrides.Override(&blockCtx); err != nil {
				return err
			}
		}
		// State overrides are a property of the base view the transaction reads through;
		// only precompile moves change the EVM's precompile set.
		if config.StateOverrides != nil {
			rules = blockCtx.Rules(chainConfig)
			if precompiles, err = config.StateOverrides.ActivePrecompiles(rules); err != nil {
				return err
			}
			if reader, err = ethapi.NewOverrideReader(reader, config.StateOverrides); err != nil {
				return err
			}
		}
	}

	cur := state.AcquireExec(reader, ts.BlockState(), blockCtx.BlockNumber, txnIndex)
	defer state.ReleasePooled(cur)
	cur.SetNoConflictDetection()
	api.shareCodeByHash(cur)

	// The state is built from history at txnIndex, so the earlier transactions of
	// the block never ran and the log count they left has to be handed in, on the
	// block context, for this transaction's logs to take their block-wide index.
	firstLogIndex, err := rawtemporaldb.FirstLogIndex(tx, txNum, txnIndex)
	if err != nil {
		return err
	}
	cur.BlockState().ResumeBlockLogIndexAt(firstLogIndex)

	msg, txCtx, err := transactions.ComputeTxContext(cur, rules, signer, block, txnIndex)
	if err != nil {
		return err
	}
	txCtx.TxHash = hash

	// The earlier transactions of the block never ran here either: for a message
	// taking its gas from the block, the gas they used comes from the receipt
	// domain. From Amsterdam it does not hold what a block counts, and the
	// messages taking gas from the block there encode all they get.
	var gasBefore uint64
	if txnIndex > 0 && !rules.IsAmsterdam && protocol.TakesGasFromBlock(msg) {
		var ok bool
		if gasBefore, _, ok, err = rawtemporaldb.ReceiptGasAsOf(tx, txNum, txnIndex); err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("block %d: no receipt for the gas used before tx %d", blockNum, txnIndex)
		}
	}
	// The message is never finalized.
	cur.SetNoOrigins()
	// Trace the transaction and return
	_, err = transactions.TraceTx(ctx, engine, block.Transactions()[txnIndex], msg, blockCtx, txCtx, &block.HeaderNoCopy().Number, block.Hash(), txnIndex, cur,
		protocol.TxPostProcess(engine, chainConfig, cur, block.Transactions(), txnIndex), config, chainConfig, stream, api.evmCallTimeout, precompiles,
		transactions.BlockGasPool(nil, msg, common.NewUint64(block.GasLimit()-min(block.GasLimit(), gasBefore))))
	return err
}

type traceCallState struct {
	header *types.Header
	reader state.StateReader
}

// Resolve and validate again if setup renews the remote view. Only setup may be
// retried: tracing writes to the response stream and cannot be safely replayed.
func prepareTraceCallState[I int | hexutil.Uint](ctx context.Context, api *DebugAPIImpl, tx kv.TemporalTx, block rpc.BlockNumberOrHash, txIndex *I) (traceCallState, error) {
	return readWithStableTxView(ctx, tx, func() (traceCallState, error) {
		var result traceCallState
		blockNumber, hash, isLatest, err := rpchelper.ResolveExecutedBlock(ctx, true, block, tx, canonicalViewReader{api._blockReader})
		if err != nil {
			if _, ok := errors.AsType[*rpchelper.BlockNotExecutedError](err); ok {
				return result, err
			}
			return result, fmt.Errorf("get block number: %w", err)
		}
		var minTxNum uint64
		var index int
		if txIndex != nil {
			minTxNum, index, err = checkTxIndexInBlock(ctx, api.BaseAPI, tx, blockNumber, *txIndex)
			if err != nil {
				return result, err
			}
		}
		postState := txIndex == nil || index == -1
		if postState {
			err = api.checkPruneState(ctx, tx, blockNumber)
		} else {
			err = api.checkPruneTransactionHistoryAtIndex(ctx, tx, blockNumber, uint64(index))
		}
		if err != nil {
			return result, err
		}
		if postState {
			result.reader, err = rpchelper.CreateUncachedStateReaderFromBlockNumber(ctx, tx, blockNumber, isLatest, -1, api._txNumReader)
		} else {
			// User transaction zero reads just after the initial system transaction.
			txNum := minTxNum + uint64(index) + 1
			result.reader, err = rpchelper.CreateHistoryStateReaderAtTxNum(ctx, tx, blockNumber, txNum, api._txNumReader)
		}
		if err != nil {
			return result, fmt.Errorf("create state reader: %w", err)
		}
		result.header, err = api.headerByHashAndNumber(ctx, tx, hash, blockNumber)
		if err != nil {
			return result, fmt.Errorf("could not fetch header %d(%x): %w", blockNumber, hash, err)
		}
		if result.header == nil {
			return result, fmt.Errorf("block %d(%x) not found", blockNumber, hash)
		}
		return result, nil
	})
}

// DebugTraceCallConfig is the debug_traceCall config. Decoding rejects block
// override keys that are not defined; encoding/json alone ignores them.
type DebugTraceCallConfig tracersConfig.TraceConfig

func (c *DebugTraceCallConfig) UnmarshalJSON(input []byte) error {
	dec := struct {
		*tracersConfig.TraceConfig
		BlockOverrides *checkedBlockOverrides
	}{TraceConfig: (*tracersConfig.TraceConfig)(c), BlockOverrides: (*checkedBlockOverrides)(c.BlockOverrides)}
	if err := json.Unmarshal(input, &dec); err != nil {
		return err
	}
	c.BlockOverrides = (*ethapi.BlockOverrides)(dec.BlockOverrides)
	return nil
}

type checkedBlockOverrides ethapi.BlockOverrides

func (o *checkedBlockOverrides) UnmarshalJSON(input []byte) error {
	if err := checkOverrideKeys(input, reflect.TypeFor[ethapi.BlockOverrides](), "block override"); err != nil {
		return err
	}
	return json.Unmarshal(input, (*ethapi.BlockOverrides)(o))
}

// TraceCall implements debug_traceCall. Returns Geth style call traces.
func (api *DebugAPIImpl) TraceCall(ctx context.Context, args ethapi.CallArgs, requestedBlock *rpc.BlockNumberOrHash, callConfig *DebugTraceCallConfig, stream *jsonstream.Stream) (err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	config := (*tracersConfig.TraceConfig)(callConfig)
	blockNrOrHash := blockOrLatest(requestedBlock)
	if err := rejectPending(blockNrOrHash); err != nil {
		return err
	}
	dbtx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return fmt.Errorf("create ro transaction: %w", err)
	}
	defer dbtx.Rollback()

	chainConfig, err := api.chainConfig(ctx, dbtx)
	if err != nil {
		return fmt.Errorf("read chain config: %w", err)
	}
	if err := ethapi.CheckChainID(args.ChainID, chainConfig.ChainID); err != nil {
		return err
	}
	engine := api.engine()

	var txIndex *hexutil.Uint
	if config != nil {
		txIndex = config.TxIndex
	}
	prepared, err := prepareTraceCallState(ctx, api, dbtx, blockNrOrHash, txIndex)
	if err != nil {
		return err
	}
	header := prepared.header
	reader := prepared.reader

	baseFee := overrideBaseFee(config, header.BaseFee)

	msg, err := args.ToMessage(api.GasCap, baseFee)
	if err != nil {
		return fmt.Errorf("convert args to msg: %w", err)
	}
	msg.SetSkipExecutionGasCap(true)
	transaction, err := args.ToTransaction(api.GasCap, baseFee)
	if err != nil {
		return fmt.Errorf("convert args to msg: %w", err)
	}

	var precompiles vm.PrecompiledContracts

	getHash := transactions.MakeBlockHashProvider(ctx, dbtx, canonicalViewReader{api._blockReader}, nil)
	blockCtx := protocol.NewEVMBlockContext(header, getHash, engine, accounts.NilAddress, chainConfig)
	if config != nil {
		if config.BlockOverrides != nil {
			if err := config.BlockOverrides.Override(&blockCtx); err != nil {
				return err
			}
			if config.BlockOverrides.Difficulty != nil && (header.Difficulty.IsZero() || chainConfig.IsPostMerge(blockCtx.BlockNumber, blockCtx.Time)) {
				return &rpc.InvalidParamsError{Message: `block override "difficulty" is not allowed after the merge`}
			}
		}

		// State overrides are a property of the base view the call reads through;
		// only precompile moves change the EVM's precompile set.
		if config.StateOverrides != nil {
			rules := blockCtx.Rules(chainConfig)
			if precompiles, err = config.StateOverrides.ActivePrecompiles(rules); err != nil {
				return err
			}
			if reader, err = ethapi.NewOverrideReader(reader, config.StateOverrides); err != nil {
				return err
			}
		}
	}

	ts := state.NewVersionedCall(reader)
	defer ts.Close()

	args.ZeroUnpricedBlobBaseFee(&blockCtx)
	txCtx := protocol.NewEVMTxContext(msg)
	// The message is never finalized.
	ts.SetNoOrigins()
	// Trace the transaction and return
	_, err = transactions.TraceTx(ctx, engine, transaction, msg, blockCtx, txCtx, nil, common.Hash{}, 0, ts, nil, config, chainConfig, stream, api.evmCallTimeout, precompiles, nil)
	return err
}

// TraceCallMany implements debug_traceCallMany and returns Geth-style call traces.
// A transaction index of -1 selects post-block state, including the final system transaction.
func (api *DebugAPIImpl) TraceCallMany(ctx context.Context, bundles []Bundle, simulateContext StateContext, config *tracersConfig.TraceConfig, stream *jsonstream.Stream) (err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	if err := requireBlockSelector(simulateContext.BlockNumber); err != nil {
		return err
	}
	if err := rejectPending(simulateContext.BlockNumber); err != nil {
		return err
	}
	var (
		blockCtx          evmtypes.BlockContext
		txCtx             evmtypes.TxContext
		overrideBlockHash map[uint64]common.Hash
	)

	if config == nil {
		config = &tracersConfig.TraceConfig{}
	}

	overrideBlockHash = make(map[uint64]common.Hash)
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return err
	}
	if err := validateBundles(bundles, chainConfig.ChainID); err != nil {
		return err
	}

	defer func(start time.Time) { log.Trace("Tracing CallMany finished", "runtime", time.Since(start)) }(time.Now())

	prepared, err := prepareTraceCallState(ctx, api, tx, simulateContext.BlockNumber, simulateContext.TransactionIndex)
	if err != nil {
		return err
	}
	header := prepared.header
	// State overrides are the request's pre-block base state, read through a reader every
	// bundle call sees; each call runs in a fresh per-transaction state over one shared store.
	reader := prepared.reader
	if config.StateOverrides != nil {
		if reader, err = ethapi.NewOverrideReader(reader, config.StateOverrides); err != nil {
			return err
		}
	}
	bs := state.NewBlockState(nil)

	getHash := transactions.MakeBlockHashProvider(ctx, tx, canonicalViewReader{api._blockReader}, overrideBlockHash)

	blockCtx = protocol.NewEVMBlockContext(header, getHash, api.engine(), accounts.NilAddress /* author */, chainConfig)
	// Apply global block overrides as the baseline for all bundles.
	// Use OverrideBlockContext (not Override) so that BlockHash overrides are also merged
	// into overrideBlockHash and honoured by the getHash closure above.
	if err := config.BlockOverrides.OverrideBlockContext(&blockCtx, overrideBlockHash); err != nil {
		return err
	}
	rules := blockCtx.Rules(chainConfig)
	if _, err := config.StateOverrides.ActivePrecompiles(rules); err != nil {
		return err
	}

	// Every transaction of the request gets the next index, so each sees the ones before it.
	txIndex := 0
	for i, bundle := range bundles {
		// first change block context
		if err := bundle.BlockOverride.OverrideBlockContext(&blockCtx, overrideBlockHash); err != nil {
			return err
		}
		precompiles, err := config.StateOverrides.ActivePrecompiles(blockCtx.Rules(chainConfig))
		if err != nil {
			return err
		}
		if i == 0 {
			stream.WriteArrayStart()
		}
		stream.WriteArrayStart()
		// A bundle is a block of its own, so its logs number from zero. Only the
		// logs are reset: the overrides and state changes have to survive.
		bs.ResetBlockLogs()
		for txnIndex := range bundle.Transactions {
			txn := &bundle.Transactions[txnIndex]
			msg, err := txn.ToMessage(api.GasCap, &blockCtx.BaseFee)
			if err != nil {
				return err
			}
			msg.SetSkipExecutionGasCap(true)
			transaction, err := txn.ToTransaction(api.GasCap, &blockCtx.BaseFee)
			if err != nil {
				return err
			}
			txCtx = protocol.NewEVMTxContext(msg)
			cur := state.AcquireExec(reader, bs, blockCtx.BlockNumber, txIndex)
			cur.SetNoConflictDetection()
			txIndex++
			txBlockCtx := blockCtx
			txn.ZeroUnpricedBlobBaseFee(&txBlockCtx)
			_, err = transactions.TraceTx(ctx, api.engine(), transaction, msg, txBlockCtx, txCtx, nil, common.Hash{}, txnIndex, cur, nil, config, chainConfig, stream, api.evmCallTimeout, precompiles, nil)
			if err != nil {
				state.ReleasePooled(cur)
				return err
			}
			if err := ethapi.FinalizeCallTx(cur, rules); err != nil {
				state.ReleasePooled(cur)
				return err
			}
			state.ReleasePooled(cur)
		}
		stream.WriteArrayEnd()

		blockCtx.BlockNumber++
		blockCtx.Time++
	}
	stream.WriteArrayEnd()
	return nil
}
