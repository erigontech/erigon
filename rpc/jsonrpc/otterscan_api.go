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
	"encoding/json"
	"errors"
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/types/ethutils"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/rpc/transactions"
)

// API_LEVEL Must be incremented every time new additions are made
const API_LEVEL = 8

type TransactionsWithReceipts struct {
	Txs       []*ethapi.RPCTransaction `json:"txs"`
	Receipts  []ReceiptWithTimestamp   `json:"receipts"`
	FirstPage bool                     `json:"firstPage"`
	LastPage  bool                     `json:"lastPage"`
}

// ReceiptWithTimestamp is a receipt with the timestamp of its block.
type ReceiptWithTimestamp struct {
	*ethutils.RPCReceipt
	Timestamp uint64 `json:"timestamp"`
}

// MarshalFastJSONTo shadows the promoted RPCReceipt method, which would drop Timestamp.
func (r ReceiptWithTimestamp) MarshalFastJSONTo(s *jsonstream.Stream) error {
	return writeReflected(s, r)
}

// writeReflected writes v with encoding/json.
func writeReflected(s *jsonstream.Stream, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	s.WriteRawBytes(b)
	return nil
}

type OtterscanAPI interface {
	GetApiLevel() uint8
	GetInternalOperations(ctx context.Context, hash common.Hash) ([]*InternalOperation, error)
	SearchTransactionsBefore(ctx context.Context, addr common.Address, blockNum uint64, pageSize uint16) (*TransactionsWithReceipts, error)
	SearchTransactionsAfter(ctx context.Context, addr common.Address, blockNum uint64, pageSize uint16) (*TransactionsWithReceipts, error)
	GetBlockDetails(ctx context.Context, number rpc.BlockNumber) (map[string]any, error)
	GetBlockDetailsByHash(ctx context.Context, hash common.Hash) (map[string]any, error)
	GetBlockTransactions(ctx context.Context, number rpc.BlockNumber, pageNumber uint8, pageSize uint8) (map[string]any, error)
	HasCode(ctx context.Context, address common.Address, blockNrOrHash rpc.BlockNumberOrHash) (bool, error)
	TraceTransaction(ctx context.Context, hash common.Hash) ([]*TraceEntry, error)
	GetTransactionError(ctx context.Context, hash common.Hash) (hexutil.Bytes, error)
	GetTransactionBySenderAndNonce(ctx context.Context, addr common.Address, nonce uint64) (*common.Hash, error)
	GetContractCreator(ctx context.Context, addr common.Address) (*ContractCreatorData, error)
}

type OtterscanAPIImpl struct {
	*BaseAPI
	db          kv.TemporalRoDB
	maxPageSize uint64
}

func NewOtterscanAPI(base *BaseAPI, db kv.TemporalRoDB, maxPageSize uint64) *OtterscanAPIImpl {
	return &OtterscanAPIImpl{
		BaseAPI:     base,
		db:          db,
		maxPageSize: maxPageSize,
	}
}

func (api *OtterscanAPIImpl) GetApiLevel() uint8 {
	return API_LEVEL
}

// TODO: dedup from eth_txs.go#GetTransactionByHash
func (api *OtterscanAPIImpl) getTransactionByHash(ctx context.Context, tx kv.Tx, hash common.Hash) (types.Transaction, *types.Block, common.Hash, uint64, uint64, error) {
	// https://www.quicknode.com/docs/ethereum/eth_getTransactionByHash
	blockNum, txNum, ok, err := api.txnLookup(ctx, tx, hash)
	if err != nil {
		return nil, nil, common.Hash{}, 0, 0, err
	}
	if !ok {
		return nil, nil, common.Hash{}, 0, 0, nil
	}

	err = api.BaseAPI.checkPruneBlocks(ctx, tx, blockNum)
	if err != nil {
		return nil, nil, common.Hash{}, 0, 0, err
	}

	block, err := api.blockByNumberWithSenders(ctx, tx, blockNum)
	if err != nil {
		return nil, nil, common.Hash{}, 0, 0, err
	}
	if block == nil {
		return nil, nil, common.Hash{}, 0, 0, fmt.Errorf("block not found: %d", blockNum)
	}
	blockHash := block.Hash()
	transactions := block.Transactions()
	if txnIndex, err := api.txnIndexInBlock(ctx, tx, blockNum, txNum); err == nil && txnIndex < len(transactions) && transactions[txnIndex].Hash() == hash {
		return transactions[txnIndex], block, blockHash, blockNum, uint64(txnIndex), nil
	}
	for i, transaction := range transactions {
		if transaction.Hash() == hash {
			return transaction, block, blockHash, blockNum, uint64(i), nil
		}
	}

	// Add GasPrice for the DynamicFeeTransaction
	// var baseFee *big.Int
	// if chainConfig.IsLondon(blockNum) && blockHash != (common.Hash{}) {
	// 	baseFee = block.BaseFee()
	// }

	return nil, nil, common.Hash{}, 0, 0, nil
}

func (api *OtterscanAPIImpl) runTracer(ctx context.Context, tx kv.TemporalTx, hash common.Hash, tracer *tracers.Tracer) (*evmtypes.ExecutionResult, error) {
	view := currentTxView(tx)
	txn, block, _, _, txIndex, err := api.getTransactionByHash(ctx, tx, hash)
	if err != nil {
		return nil, err
	}
	if txn == nil {
		return nil, fmt.Errorf("transaction %#x not found", hash)
	}
	if err := api.checkPruneTransactionHistoryAtIndex(ctx, tx, block.NumberU64(), txIndex); err != nil {
		return nil, err
	}

	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, err
	}
	engine := api.engine()

	ts, blockCtx, _, rules, signer, err := transactions.ComputeBlockContext(ctx, engine, block.HeaderNoCopy(), chainConfig, api.viewReader(), nil, api._txNumReader, tx, int(txIndex))
	if err != nil {
		return nil, err
	}
	defer ts.Close()
	ts.SetNoConflictDetection()
	api.shareCodeByHash(ts)

	msg, txCtx, err := transactions.ComputeTxContext(ts, rules, signer, block, int(txIndex))
	if err != nil {
		return nil, err
	}
	if err := api.requireCanonicalInView(ctx, tx, view, block.NumberU64(), block.Hash()); err != nil {
		return nil, err
	}

	if tracer != nil {
		ts.SetHooks(tracer.Hooks)
	}
	var vmConfig vm.Config
	if tracer == nil {
		vmConfig = vm.Config{}
	} else {
		vmConfig = vm.Config{Tracer: tracer.Hooks}
	}
	vmenv := vm.NewEVM(blockCtx, txCtx, ts, chainConfig, vmConfig)

	if tracer != nil && tracer.Hooks.OnTxStart != nil {
		tracer.Hooks.OnTxStart(vmenv.GetVMContext(), txn, msg.From())
	}
	result, err := transactions.ApplyCallMessage(vmenv, msg, engine)
	if err != nil {
		if tracer != nil {
			tracer.Hooks.EmitTxEnd(nil, mdgas.TxnGasUsage{}, err)
		}
		return nil, fmt.Errorf("tracing failed: %w", err)
	}

	if tracer != nil && tracer.Hooks.HasTxEndHook() {
		tracer.Hooks.EmitTxEnd(result.ReceiptForTracing(), result.TxnGasUsage, nil)
	}
	return result, nil
}

func (api *OtterscanAPIImpl) GetInternalOperations(ctx context.Context, hash common.Hash) (_ []*InternalOperation, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	tracer := NewOperationsTracer(ctx)
	if _, err := api.runTracer(ctx, tx, hash, tracer.Tracer()); err != nil {
		return nil, err
	}

	return tracer.Results, nil
}

// Search transactions that touch a certain address.
//
// It searches back a certain block (excluding); the results are sorted descending.
//
// The pageSize indicates how many txs may be returned. If there are less txs than pageSize,
// they are just returned. But it may return a little more than pageSize if there are more txs
// than the necessary to fill pageSize in the last found block, i.e., let's say you want pageSize == 25,
// you already found 24 txs, the next block contains 4 matches, then this function will return 28 txs.
func (api *OtterscanAPIImpl) SearchTransactionsBefore(ctx context.Context, addr common.Address, blockNum uint64, pageSize uint16) (_ *TransactionsWithReceipts, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	if uint64(pageSize) > api.maxPageSize {
		return nil, fmt.Errorf("max allowed page size: %v", api.maxPageSize)
	}

	dbtx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer dbtx.Rollback()

	// blockNum 0 is the sentinel for the newest page, not a request to read genesis;
	// the blocks the scan lands on are gated as it reaches them.
	if blockNum != 0 {
		err = api.BaseAPI.checkBlockHistoryAvailable(ctx, dbtx, blockNum)
		if err != nil {
			return nil, err
		}
	}

	return api.searchTransactionsBeforeV3(dbtx, ctx, addr, blockNum, pageSize)
}

// Search transactions that touch a certain address.
//
// It searches forward a certain block (excluding); the results are sorted descending.
//
// The pageSize indicates how many txs may be returned. If there are less txs than pageSize,
// they are just returned. But it may return a little more than pageSize if there are more txs
// than the necessary to fill pageSize in the last found block, i.e., let's say you want pageSize == 25,
// you already found 24 txs, the next block contains 4 matches, then this function will return 28 txs.
func (api *OtterscanAPIImpl) SearchTransactionsAfter(ctx context.Context, addr common.Address, blockNum uint64, pageSize uint16) (_ *TransactionsWithReceipts, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	if uint64(pageSize) > api.maxPageSize {
		return nil, fmt.Errorf("max allowed page size: %v", api.maxPageSize)
	}
	if blockNum == MaxBlockNum {
		return &TransactionsWithReceipts{
			Txs:       []*ethapi.RPCTransaction{},
			Receipts:  []ReceiptWithTimestamp{},
			FirstPage: true,
		}, nil
	}

	dbtx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer dbtx.Rollback()

	// The cursor block is excluded; zero instead requests the oldest page.
	if blockNum != 0 {
		err = api.BaseAPI.checkBlockHistoryAvailable(ctx, dbtx, blockNum+1)
		if err != nil {
			return nil, err
		}
	}
	return api.searchTransactionsAfterV3(dbtx, ctx, addr, blockNum, pageSize)
}

func delegateGetBlockByNumber(b *types.Block, number rpc.BlockNumber, inclTx bool) (*ethapi.RPCBlock, error) {
	response := ethapi.RPCMarshalBlock(b, inclTx, inclTx)
	if !inclTx {
		response.Transactions = nil // workaround for https://github.com/erigontech/erigon/issues/4989#issuecomment-1218415666
	}
	txCount := uint64(b.Transactions().Len())
	response.TransactionCount = &txCount

	if number == rpc.PendingBlockNumber {
		response.MarkPending()
	}

	// Explicitly drop unwanted fields
	response.LogsBloom = nil
	return response, nil
}

// TODO: temporary workaround due to API breakage from watch_the_burn
type internalIssuance struct {
	BlockReward string `json:"blockReward,omitempty"`
	UncleReward string `json:"uncleReward,omitempty"`
	Issuance    string `json:"issuance,omitempty"`
}

func delegateIssuance(block *types.Block, chainConfig *chain.Config, engine rules.EngineReader) (internalIssuance, error) {
	// TODO: aura seems to be already broken in the original version of this RPC method
	rewards, err := engine.CalculateRewards(chainConfig, block.HeaderNoCopy(), block.Uncles(), func(contract accounts.Address, data []byte) ([]byte, error) {
		return nil, nil
	})
	if err != nil {
		return internalIssuance{}, err
	}

	blockReward := uint256.NewInt(0)
	uncleReward := uint256.NewInt(0)
	for _, r := range rewards {
		if r.Kind == rules.RewardAuthor {
			blockReward.Add(blockReward, &r.Amount)
		}
		if r.Kind == rules.RewardUncle {
			uncleReward.Add(uncleReward, &r.Amount)
		}
	}

	var ret internalIssuance
	ret.BlockReward = blockReward.Hex()
	ret.UncleReward = uncleReward.Hex()

	blockReward.Add(blockReward, uncleReward)
	ret.Issuance = blockReward.Hex()
	return ret, nil
}

func delegateBlockFees(block *types.Block, chainConfig *chain.Config, receipts types.Receipts) (uint256.Int, error) {
	var totalFees, blobBaseFee uint256.Int
	baseFee := block.BaseFee()
	if !chainConfig.IsLondon(block.NumberU64()) {
		baseFee = nil
	}
	if excess := block.HeaderNoCopy().ExcessBlobGas; excess != nil {
		var err error
		blobBaseFee, err = misc.GetBlobGasPrice(chainConfig, *excess, block.Time())
		if err != nil {
			return totalFees, err
		}
	}
	for _, receipt := range receipts {
		txn := block.Transactions()[receipt.TransactionIndex]
		fee, err := ethutils.GasFeePaid(txn, receipt.GasUsed, baseFee, &blobBaseFee)
		if err != nil {
			return totalFees, err
		}
		totalFees.Add(&totalFees, &fee)
	}

	return totalFees, nil
}

// getBlock resolves and reads on the view tx exposes; the caller selects it
// once and uses the same one for everything it derives from the block.
func (api *OtterscanAPIImpl) getBlock(ctx context.Context, number rpc.BlockNumber, tx kv.TemporalTx, txnHashes bool) (*types.Block, error) {
	if number == rpc.PendingBlockNumber {
		return api.pendingBlock(), nil
	}

	n, hash, _, err := rpchelper.GetBlockNumber(ctx, rpc.BlockNumberOrHashWithNumber(number), tx, api._blockReader)
	if err != nil {
		if errors.As(err, &rpc.BlockNotFoundErr{}) {
			return nil, nil // not error, see also other cases https://github.com/erigontech/erigon/issues/1645
		}
		return nil, err
	}
	if err := api.checkBlockReceiptsAvailable(ctx, tx, n); err != nil {
		return nil, err
	}
	return api.readBlock(ctx, tx, hash, n, txnHashes)
}

func (api *OtterscanAPIImpl) GetBlockTransactions(ctx context.Context, number rpc.BlockNumber, pageNumber uint8, pageSize uint8) (_ map[string]any, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	b, err := api.getBlock(ctx, number, tx, true)
	if err != nil {
		return nil, err
	}
	if b == nil {
		return nil, nil
	}

	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, err
	}

	getBlockRes, err := delegateGetBlockByNumber(b, number, false)
	if err != nil {
		return nil, err
	}

	receipts, err := api.getReceipts(ctx, tx, b)
	if err != nil {
		return nil, err
	}

	// Crop page
	pageEnd := b.Transactions().Len() - int(pageNumber)*int(pageSize)
	pageStart := pageEnd - int(pageSize)
	if pageEnd < 0 {
		pageEnd = 0
	}
	if pageStart < 0 {
		pageStart = 0
	}

	if pageEnd > len(receipts) {
		return nil, fmt.Errorf("receipts count mismatch: got %d, need %d", len(receipts), pageEnd)
	}

	blobFee, err := api.frameBlobBaseFee(ctx, tx, b.HeaderNoCopy(), b.Transactions()[pageStart:pageEnd]...)
	if err != nil {
		return nil, err
	}
	blockHash, baseFee := b.Hash(), b.BaseFee()
	txs := make([]*ethapi.RPCTransaction, 0, pageEnd-pageStart)
	result := make([]*ethutils.RPCReceipt, 0, pageEnd-pageStart)
	for _, receipt := range receipts[pageStart:pageEnd] {
		txn := b.Transactions()[receipt.TransactionIndex]

		rpcTx := ethapi.NewRPCTransaction(txn, blockHash, b.Time(), b.NumberU64(), uint64(receipt.TransactionIndex), baseFee, blobFee, receipt.GasUsed)
		if len(rpcTx.Input) >= 4 {
			rpcTx.Input = rpcTx.Input[:4]
		}
		txs = append(txs, rpcTx)

		result = append(result, ethutils.MarshalReceiptWithoutLogs(receipt, txn, chainConfig, b.HeaderNoCopy()))
	}

	response := map[string]any{}
	getBlockRes.Transactions = txs
	response["fullblock"] = getBlockRes
	response["receipts"] = result
	return response, nil
}
