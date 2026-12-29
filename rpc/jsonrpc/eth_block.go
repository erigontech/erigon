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
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/rpc/transactions"
)

func (api *APIImpl) CallBundle(ctx context.Context, txHashes []common.Hash, stateBlockNumberOrHash rpc.BlockNumberOrHash, timeoutMilliSecondsPtr *int64) (_ map[string]any, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, err
	}
	engine := api.engine()

	if len(txHashes) == 0 {
		return nil, nil
	}

	var txs types.Transactions

	for _, txHash := range txHashes {
		blockNumber, txNum, ok, err := api.txnLookup(ctx, tx, txHash)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, nil
		}

		err = api.BaseAPI.checkPruneBlocks(ctx, tx, blockNumber)
		if err != nil {
			return nil, err
		}

		txnIndex, err := api.txnIndexInBlock(ctx, tx, blockNumber, txNum)
		if err != nil {
			return nil, err
		}
		txn, ok, err := api._txnReader.TxnByIdxInBlock(ctx, tx, blockNumber, txnIndex)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, nil // not error, see https://github.com/erigontech/erigon/issues/1645
		}
		txs = append(txs, txn)
	}
	defer func(start time.Time) { log.Trace("Executing EVM call finished", "runtime", time.Since(start)) }(time.Now())

	stateBlockNumber, hash, latest, err := rpchelper.GetCanonicalBlockNumber(ctx, stateBlockNumberOrHash, tx, api._blockReader)
	if err != nil {
		return nil, err
	}
	if err := api.BaseAPI.checkPruneState(ctx, tx, stateBlockNumber); err != nil {
		return nil, err
	}
	var stateReader state.StateReader
	if latest {
		cacheView, err := api.stateCache.View(ctx, tx)
		if err != nil {
			return nil, err
		}
		stateReader = rpchelper.CreateLatestCachedStateReader(cacheView, tx)
	} else {
		stateReader, err = rpchelper.CreateHistoryStateReader(ctx, tx, stateBlockNumber+1, -1, api._txNumReader)
		if err != nil {
			return nil, err
		}
	}
	parent, err := api.headerByHashAndNumber(ctx, tx, hash, stateBlockNumber)
	if err != nil {
		return nil, err
	}
	if parent == nil {
		return nil, fmt.Errorf("block %d(%x) not found", stateBlockNumber, hash)
	}

	blockNumber := stateBlockNumber + 1

	timestamp := parent.Time + chainConfig.SecondsPerSlot()

	coinbase := parent.Coinbase
	header := &types.Header{
		ParentHash: parent.Hash(),
		GasLimit:   parent.GasLimit,
		Time:       timestamp,
		Difficulty: parent.Difficulty,
		Coinbase:   coinbase,
	}
	header.Number.SetUint64(blockNumber)
	if chainConfig.IsLondon(blockNumber) {
		header.BaseFee = misc.CalcBaseFee(chainConfig, parent)
	}

	signer := types.MakeSigner(chainConfig, blockNumber, timestamp)
	blockCtx := transactions.NewEVMBlockContext(ctx, engine, header, tx, api.viewReader(), chainConfig)
	rules := blockCtx.Rules(chainConfig)

	timeoutMilliSeconds := int64(5000)
	if timeoutMilliSecondsPtr != nil {
		timeoutMilliSeconds = *timeoutMilliSecondsPtr
	}
	timeout := capEVMTimeout(api.evmCallTimeout, timeoutMilliSeconds)

	_, storeEVM, cleanup := setupEVMTimeout(ctx, timeout)
	defer cleanup()

	// Setup the gas pool (also for unmetered requests)
	// and apply the message.
	gp := new(protocol.GasPool).AddGas(math.MaxUint64).AddBlobGas(math.MaxUint64)

	bundleHash := crypto.NewKeccakState()
	defer crypto.ReturnToPool(bundleHash)

	results := make([]map[string]any, 0, len(txs))
	// Each call runs in a fresh per-transaction state over the one shared block store,
	// not a single reused state re-pointed across the bundle; FinalizeCallTx publishes
	// its writes there so the next call reads them.
	bs := state.NewBlockState(nil)
	runTx := func(i int, txn types.Transaction) (*evmtypes.ExecutionResult, error) {
		cur := state.AcquireExec(stateReader, bs, blockCtx.BlockNumber, i)
		defer state.ReleasePooled(cur)
		cur.SetNoConflictDetection()
		msg, err := txn.AsMessage(*signer, header.BaseFee, rules)
		if err != nil {
			return nil, err
		}
		msg.SetCheckNonce(false)
		msg.SetCheckGas(false)
		evm := vm.NewEVM(blockCtx, protocol.NewEVMTxContext(msg), cur, chainConfig, vm.Config{})
		storeEVM(evm)
		result, err := protocol.ApplyMessage(evm, msg, gp, true /* refunds */, false /* gasBailout */, engine)
		if err != nil {
			return nil, err
		}
		if evm.Cancelled() {
			return nil, fmt.Errorf("execution aborted (timeout = %v)", timeout)
		}
		return result, ethapi.FinalizeCallTx(cur, rules)
	}
	for i, txn := range txs {
		result, err := runTx(i, txn)
		if err != nil {
			return nil, err
		}

		txHash := txn.Hash()
		jsonResult := map[string]any{
			"txHash":  txHash.String(),
			"gasUsed": result.ReceiptGasUsed,
		}
		bundleHash.Write(txHash[:])
		if result.Err != nil {
			jsonResult["error"] = result.Err.Error()
		} else {
			jsonResult["value"] = common.BytesToHash(result.Return())
		}

		results = append(results, jsonResult)
	}

	ret := map[string]any{}
	ret["results"] = results
	ret["bundleHash"] = hexutil.Encode(bundleHash.Sum(nil))
	return ret, nil
}

// GetBlockByNumber implements eth_getBlockByNumber. Returns information about a block given the block's number.
// Per the specification, the result is null for a safe or finalized tag that cannot be resolved to a block.
func (api *APIImpl) GetBlockByNumber(ctx context.Context, number rpc.BlockNumber, fullTx bool) (_ *ethapi.RPCBlock, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var b *types.Block
	if number == rpc.PendingBlockNumber {
		b, err = api.blockByNumber(ctx, number, tx)
		if err != nil {
			return nil, err
		}
	} else {
		blockNum, hash, latest, err := rpchelper.GetBlockNumber(ctx, rpc.BlockNumberOrHashWithNumber(number), tx, api._blockReader)
		if err != nil {
			if errors.As(err, &rpc.BlockNotFoundErr{}) {
				return nil, nil // not error, see https://github.com/erigontech/erigon/issues/1645
			}
			return nil, err
		}
		if err := api.BaseAPI.checkPruneBlocks(ctx, tx, blockNum); err != nil {
			return nil, err
		}
		if head := api.cachedHeadBlock(fullTx, hash); head != nil {
			return head, nil
		}
		if latest || number == rpc.LatestBlockNumber {
			head, err := api.fillHeadBlock(ctx, hash, blockNum, fullTx)
			if head != nil || err != nil {
				return head, err
			}
		}
		if !fullTx {
			return api.marshalBlockTxnHashes(ctx, tx, hash, blockNum)
		}
		b, err = api.readBlock(ctx, tx, hash, blockNum, true)
		if err != nil {
			if errors.As(err, &rpc.BlockNotFoundErr{}) {
				return nil, nil // not error, see https://github.com/erigontech/erigon/issues/1645
			}
			return nil, err
		}
	}
	if b == nil {
		return nil, nil // not error, see https://github.com/erigontech/erigon/issues/1645
	}
	response, err := api.marshalBlock(ctx, tx, b, fullTx, number != rpc.PendingBlockNumber)
	if err != nil {
		return nil, err
	}
	if number == rpc.PendingBlockNumber {
		response.MarkPending()
	}
	return response, nil
}

// marshalBlockTxnHashes is the response without full transactions for the block with this hash
// and number, or nil when there is no such block.
func (api *BaseAPI) marshalBlockTxnHashes(ctx context.Context, tx kv.Tx, hash common.Hash, number uint64) (*ethapi.RPCBlock, error) {
	b, err := api.readBlockTxnHashes(ctx, tx, hash, number)
	if err != nil {
		return nil, err
	}
	if b == nil {
		return nil, nil // not error, see https://github.com/erigontech/erigon/issues/1645
	}
	return ethapi.RPCMarshalBlockTxnHashes(b.block, b.txnHashes, b.size), nil
}

// fillHeadBlock builds and caches the head block once for all the concurrent queries that miss it.
// It returns nil when the block is not found or cannot be cached.
func (api *APIImpl) fillHeadBlock(ctx context.Context, hash common.Hash, blockNum uint64, fullTx bool) (*ethapi.RPCBlock, error) {
	return sharedFill(ctx, &api.headBlockFill, headBlockFillKey(hash, fullTx), func(ctx context.Context) (*ethapi.RPCBlock, error) {
		if head := api.cachedHeadBlock(fullTx, hash); head != nil {
			return head, nil
		}
		tx, err := api.beginFillTx(ctx)
		if tx == nil || err != nil {
			return nil, err
		}
		defer tx.Rollback()
		var response *ethapi.RPCBlock
		if fullTx {
			b, err := api.readBlock(ctx, tx, hash, blockNum, true)
			if err != nil || b == nil || hasFrameTxn(b) {
				return nil, err
			}
			if response, err = api.marshalBlock(ctx, tx, b, true, true); err != nil {
				return nil, err
			}
		} else if response, err = api.marshalBlockTxnHashes(ctx, tx, hash, blockNum); err != nil || response == nil {
			return nil, err
		}
		if err := response.PreEncode(); err != nil {
			return nil, err
		}
		publishHeadBlock(api.headBlockCache(fullTx), response)
		return response, nil
	})
}

func headBlockFillKey(hash common.Hash, fullTx bool) string {
	return fmt.Sprintf("%x-%t", hash, fullTx)
}

func hasFrameTxn(b *types.Block) bool {
	return slices.ContainsFunc(b.Transactions(), func(txn types.Transaction) bool {
		return txn.Type() == types.FrameTxType
	})
}

// publishHeadBlock caches head unless a newer block is already cached: a query whose transaction
// still sees an older head must not replace it.
func publishHeadBlock(cache *atomic.Pointer[ethapi.RPCBlock], head *ethapi.RPCBlock) {
	for {
		prev := cache.Load()
		if prev != nil && prev.Number.Uint64() > head.Number.Uint64() {
			return
		}
		if cache.CompareAndSwap(prev, head) {
			return
		}
	}
}

// headBlockCache holds the head block as eth_getBlockByNumber and eth_getBlockByHash return it,
// already encoded: clients polling the head repeat the same query until the next block. It is
// matched by hash, as the result for a block hash never changes, and is filled only by queries by
// number that resolve to the head, so blocks below the head do not replace it. Full blocks with
// frame transactions are not cached: their gas prices depend on whether the block is canonical and
// executed.
func (api *APIImpl) headBlockCache(fullTx bool) *atomic.Pointer[ethapi.RPCBlock] {
	if fullTx {
		return &api.headBlockFull
	}
	return &api.headBlockHashes
}

func (api *APIImpl) cachedHeadBlock(fullTx bool, hash common.Hash) *ethapi.RPCBlock {
	if head := api.headBlockCache(fullTx).Load(); head != nil && *head.Hash == hash {
		return head
	}
	return nil
}

func (api *BaseAPI) marshalBlock(ctx context.Context, tx kv.TemporalTx, block *types.Block, fullTx, useReceipts bool) (*ethapi.RPCBlock, error) {
	if fullTx {
		for i, txn := range block.Transactions() {
			if txn.Type() != types.FrameTxType {
				continue
			}
			blobFee, err := api.frameBlobBaseFee(ctx, tx, block.HeaderNoCopy(), block.Transactions()[i:]...)
			if err != nil {
				return nil, err
			}
			var receipts types.Receipts
			if useReceipts {
				receipts, err = api.canonicalReceiptsGasUsed(ctx, tx, block)
				if err != nil {
					return nil, err
				}
			}
			return ethapi.RPCMarshalBlockWithFramePrices(block, true, true, blobFee, receipts), nil
		}
	}
	return ethapi.RPCMarshalBlock(block, true, fullTx), nil
}

// GetHeaderByNumber implements eth_getHeaderByNumber. Returns a block's header given a block
// number. Per ethereum/execution-apis#877, the result is null for an unknown block, for the
// pending tag, and for a safe or finalized tag that cannot be resolved to a block.
func (api *APIImpl) GetHeaderByNumber(ctx context.Context, blockNumber rpc.BlockNumber) (*ethapi.RPCHeader, error) {
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	header, err := api.headerByNumber(ctx, blockNumber, tx)
	if err != nil {
		if errors.As(err, &rpc.BlockNotFoundErr{}) {
			return nil, nil
		}
		return nil, err
	}
	if header == nil {
		return nil, nil
	}
	return ethapi.RPCMarshalHeader(header, header.Hash()), nil
}

// GetHeaderByHash implements eth_getHeaderByHash. Returns a block's header given a block's hash,
// or null if the block is unknown.
func (api *APIImpl) GetHeaderByHash(ctx context.Context, hash common.Hash) (*ethapi.RPCHeader, error) {
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	header, err := api.headerByHash(ctx, hash, tx)
	if err != nil {
		return nil, err
	}
	if header == nil {
		return nil, nil
	}
	return ethapi.RPCMarshalHeader(header, header.Hash()), nil
}

// GetBlockByHash implements eth_getBlockByHash. Returns information about a block given the block's hash.
func (api *APIImpl) GetBlockByHash(ctx context.Context, numberOrHash rpc.BlockNumberOrHash, fullTx bool) (_ *ethapi.RPCBlock, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	if numberOrHash.BlockHash == nil {
		// some web3.js based apps (like ethstats client) for some reason call
		// eth_getBlockByHash with a block number as a parameter
		// so no matter how weird that is, we would love to support that.
		if numberOrHash.BlockNumber == nil {
			return nil, nil // not error, see https://github.com/erigontech/erigon/issues/1645
		}
		return api.GetBlockByNumber(ctx, *numberOrHash.BlockNumber, fullTx)
	}

	hash := *numberOrHash.BlockHash
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockNumber, _, _, err := rpchelper.GetBlockNumber(ctx, numberOrHash, tx, api._blockReader)
	if err != nil {
		if isUnresolvedBlock(err) {
			return nil, nil
		}
		return nil, err
	}

	err = api.BaseAPI.checkPruneBlocks(ctx, tx, blockNumber)
	if err != nil {
		return nil, err
	}
	if head := api.cachedHeadBlock(fullTx, hash); head != nil {
		return head, nil
	}
	if !fullTx {
		return api.marshalBlockTxnHashes(ctx, tx, hash, blockNumber)
	}

	block, err := api.readBlockByHash(ctx, tx, hash, true)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, nil // not error, see https://github.com/erigontech/erigon/issues/1645
	}
	number := block.NumberU64()

	response, err := api.marshalBlock(ctx, tx, block, fullTx, true)
	if err != nil {
		return nil, err
	}
	if int64(number) == rpc.PendingBlockNumber.Int64() {
		response.MarkPending()
	}

	return response, nil
}

// GetBlockAccessList returns the block access list for a given block (EIP-7928).
func (api *APIImpl) GetBlockAccessList(ctx context.Context, numberOrHash rpc.BlockNumberOrHash) ([]*ethapi.RPCAccountAccess, error) {
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	data, err := api.blockAccessListBytes(ctx, tx, numberOrHash)
	if errors.Is(err, errBlockAccessListNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	bal, err := types.DecodeBlockAccessListBytes(data)
	if err != nil {
		return nil, err
	}
	return ethapi.MarshalBlockAccessList(bal), nil
}

var errBlockAccessListNotFound = errors.New("block access list not found")

func blockAccessListResourceNotFoundError() *rpc.CustomError {
	return &rpc.CustomError{Code: -32001, Message: "Resource not found"}
}

func blockAccessListPrunedHistoryError() *rpc.CustomError {
	return &rpc.CustomError{Code: 4444, Message: "Pruned history unavailable"}
}

func (api *BaseAPI) blockAccessListBytes(ctx context.Context, tx kv.TemporalTx, numberOrHash rpc.BlockNumberOrHash) ([]byte, error) {
	if numberOrHash.IsPending() {
		return nil, errBlockAccessListNotFound
	}
	blockNum, blockHash, _, err := rpchelper.GetBlockNumber(ctx, numberOrHash, tx, api._blockReader)
	if err != nil {
		if errors.As(err, &rpc.BlockNotFoundErr{}) {
			return nil, errBlockAccessListNotFound
		}
		return nil, err
	}
	header, err := api._blockReader.Header(ctx, tx, blockHash, blockNum)
	if err != nil {
		return nil, err
	}
	if header == nil {
		return nil, errBlockAccessListNotFound
	}
	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, err
	}
	if !chainConfig.IsAmsterdam(header.Time) {
		return nil, blockAccessListResourceNotFoundError()
	}
	data, err := rawdb.ReadBlockAccessListBytes(tx, blockHash, blockNum)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		// The regenerator replays the canonical history, so it can rebuild only a canonical block's list.
		canonicalHash, ok, hashErr := api._blockReader.CanonicalHash(ctx, tx, blockNum)
		if hashErr != nil {
			return nil, hashErr
		}
		if !ok || canonicalHash != blockHash {
			return nil, errBlockAccessListNotFound
		}
		data, err = api.balRegenerator.GetBlockAccessListBytes(ctx, chainConfig, tx, blockHash, blockNum, nil)
		if errors.Is(err, state.ErrPruned) {
			return nil, blockAccessListPrunedHistoryError()
		}
		if err != nil {
			return nil, err
		}
	}
	if len(data) == 0 {
		return nil, blockAccessListPrunedHistoryError()
	}
	return data, nil
}

// GetBlockTransactionCountByNumber implements eth_getBlockTransactionCountByNumber. Returns the number of transactions in a block given the block's block number.
func (api *APIImpl) GetBlockTransactionCountByNumber(ctx context.Context, blockNr rpc.BlockNumber) (*hexutil.Uint, error) {
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	if blockNr == rpc.PendingBlockNumber {
		b, err := api.blockByNumber(ctx, blockNr, tx)
		if err != nil {
			return nil, err
		}
		if b == nil {
			// No pending block available: return 0x0
			n := hexutil.Uint(0)
			return &n, nil
		}
		n := hexutil.Uint(len(b.Transactions()))
		return &n, nil
	}

	blockNum, blockHash, _, err := rpchelper.GetBlockNumber(ctx, rpc.BlockNumberOrHashWithNumber(blockNr), tx, api._blockReader)
	if err != nil {
		if errors.As(err, &rpc.BlockNotFoundErr{}) {
			return nil, nil // not error, see https://github.com/erigontech/erigon/issues/1645
		}
		return nil, err
	}

	latestBlockNumber, err := rpchelper.GetLatestBlockNumber(tx)
	if err != nil {
		return nil, err
	}
	if blockNum > latestBlockNumber {
		// (Compatibility) Every other node just returns `null` for when the block does not exist.
		return nil, nil
	}

	body, txCount, err := api._blockReader.Body(ctx, tx, blockHash, blockNum)
	if err != nil {
		return nil, err
	}
	if body == nil {
		return nil, nil
	}

	numOfTx := hexutil.Uint(txCount)

	return &numOfTx, nil
}

// isUnresolvedBlock reports whether err only means that the hash names no stored
// block, or no canonical one when the lookup requires it.
func isUnresolvedBlock(err error) bool {
	return errors.As(err, &rpc.BlockNotFoundErr{}) || errors.As(err, &rpchelper.NonCanonicalHashError{})
}

// GetBlockTransactionCountByHash implements eth_getBlockTransactionCountByHash. Returns the number of transactions in a block given the block's block hash.
func (api *APIImpl) GetBlockTransactionCountByHash(ctx context.Context, blockHash common.Hash) (*hexutil.Uint, error) {
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockNum, _, _, err := rpchelper.GetBlockNumber(ctx, rpc.BlockNumberOrHash{BlockHash: &blockHash}, tx, api._blockReader)
	if err != nil {
		if isUnresolvedBlock(err) {
			return nil, nil
		}
		return nil, err
	}

	body, txCount, err := api._blockReader.Body(ctx, tx, blockHash, blockNum)
	if err != nil {
		return nil, err
	}
	if body == nil {
		return nil, nil
	}

	numOfTx := hexutil.Uint(txCount)

	return &numOfTx, nil
}

func (api *APIImpl) blockByNumber(ctx context.Context, blockNumber rpc.BlockNumber, tx kv.Tx) (*types.Block, error) {
	if blockNumber != rpc.PendingBlockNumber {
		return api.blockByNumberWithSenders(ctx, api.filters.WithOverlay(tx), blockNumber.Uint64())
	}

	if block := api.pendingBlock(); block != nil {
		return block, nil
	}

	block, err := api.ethBackend.PendingBlock(ctx)
	if err != nil {
		return nil, err
	}
	if block != nil {
		return block, nil
	}

	// No pending block available: return nil
	return nil, nil
}
