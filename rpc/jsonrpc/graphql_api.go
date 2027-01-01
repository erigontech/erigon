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
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/types/ethutils"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/rpc"
	ethapi "github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/rpc/transactions"
	"google.golang.org/protobuf/types/known/emptypb"
)

type GraphQLCallResult struct {
	Data    hexutil.Bytes
	GasUsed uint64
	Status  uint64
}

// GraphQLBlock is a block with the source that the GraphQL resolver encodes on request.
// It marshals as the RPCBlock.
type GraphQLBlock struct {
	*ethapi.RPCBlock
	Header            *types.Header `json:"-"`
	Block             *types.Block  `json:"-"`
	NextBaseFeePerGas *hexutil.U256 `json:"-"`
}

func NewGraphQLOmmer(header *types.Header) *GraphQLBlock {
	return &GraphQLBlock{
		RPCBlock: ethapi.RPCMarshalBlock(types.NewBlockWithHeader(header, nil), false, false),
		Header:   header,
	}
}

// GraphQLReceipt is a receipt with the transaction fields the GraphQL resolver reads.
type GraphQLReceipt struct {
	*ethutils.RPCReceipt
	Nonce                uint64           `json:"nonce"`
	Value                *uint256.Int     `json:"value"`
	Data                 []byte           `json:"data"`
	Gas                  uint64           `json:"gas"`
	MaxFeePerGas         *uint256.Int     `json:"maxFeePerGas,omitempty"`
	MaxPriorityFeePerGas *uint256.Int     `json:"maxPriorityFeePerGas,omitempty"`
	MaxFeePerBlobGas     *hexutil.U256    `json:"maxFeePerBlobGas,omitempty"`
	AccessList           types.AccessList `json:"accessList"`
	V                    *hexutil.U256    `json:"v"`
	R                    *hexutil.U256    `json:"r"`
	S                    *hexutil.U256    `json:"s"`

	Transaction  types.Transaction `json:"-"`
	Receipt      *types.Receipt    `json:"-"`
	EffectiveTip *hexutil.U256     `json:"-"`
}

// MarshalFastJSONTo shadows the promoted RPCReceipt method, which would drop the transaction fields.
func (r GraphQLReceipt) MarshalFastJSONTo(s *jsonstream.Stream) error {
	return writeReflected(s, r)
}

func NewGraphQLReceipt(receipt *types.Receipt, txn types.Transaction, chainConfig *chain.Config, header *types.Header) *GraphQLReceipt {
	v, r, s := txn.RawSignatureValues()
	transaction := &GraphQLReceipt{
		RPCReceipt: ethutils.MarshalReceipt(receipt, txn, chainConfig, header, true),
		Nonce:      txn.GetNonce(),
		Value:      txn.GetValue(),
		Data:       txn.GetData(),
		Gas:        txn.GetGasLimit(),
		AccessList: txn.GetAccessList(),
		V:          (*hexutil.U256)(v),
		R:          (*hexutil.U256)(r),
		S:          (*hexutil.U256)(s),

		Transaction: txn,
		Receipt:     receipt,
	}
	if receipt.Logs == nil {
		transaction.Logs = nil
	}
	// On an error the tip stays unset; MarshalReceipt derives the gas price from the same tip and logs it.
	if tip, err := ethutils.ReceiptGasTip(txn, receipt.GasUsed, header.BaseFee, (*uint256.Int)(transaction.BlobGasPrice)); err == nil {
		transaction.EffectiveTip = (*hexutil.U256)(&tip)
	}
	// Exclusion, as in ethapi.NewRPCTransaction: a type registered outside this
	// package is fee-capped too.
	if txType := txn.Type(); txType != types.LegacyTxType && txType != types.AccessListTxType {
		transaction.MaxPriorityFeePerGas = txn.GetTipCap()
		if txType != types.FrameTxType {
			transaction.MaxFeePerGas = txn.GetFeeCap()
		}
	}
	txn = txn.Unwrap()
	if blobTx, ok := txn.(*types.BlobTx); ok {
		transaction.MaxFeePerBlobGas = (*hexutil.U256)(new(uint256.Int).Set(&blobTx.MaxFeePerBlobGas))
	}
	return transaction
}

type GraphQLSyncState struct {
	StartingBlock hexutil.Uint64 `json:"startingBlock"`
	CurrentBlock  hexutil.Uint64 `json:"currentBlock"`
	HighestBlock  hexutil.Uint64 `json:"highestBlock"`
}

type GraphQLAPI interface {
	GetBlockDetails(ctx context.Context, number rpc.BlockNumber, withTxs *bool) (map[string]any, error)
	GetBlockDetailsByHash(ctx context.Context, hash common.Hash, withTxs *bool) (map[string]any, error)
	GetLatestBlockNumber(ctx context.Context) (uint64, error)
	GetChainID(ctx context.Context) (*uint256.Int, error)
	GetAccountInfo(ctx context.Context, address common.Address, blockNrOrHash rpc.BlockNumberOrHash) (balance string, nonce uint64, code string, err error)
	GetAccountStorage(ctx context.Context, address common.Address, slot string, blockNrOrHash rpc.BlockNumberOrHash) (string, error)
	GetBlockNumberForTx(ctx context.Context, hash common.Hash) (blockNum uint64, ok bool, err error)
	SendRawTransaction(ctx context.Context, data hexutil.Bytes) (common.Hash, error)
	Call(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash, args ethapi.CallArgs) (*GraphQLCallResult, error)
	EstimateGas(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash, args ethapi.CallArgs) (uint64, error)
	GasPrice(ctx context.Context) (string, error)
	MaxPriorityFeePerGas(ctx context.Context) (string, error)
	GetLogs(ctx context.Context, crit filters.FilterCriteria) (types.Logs, error)
	Syncing(ctx context.Context) (*GraphQLSyncState, error)
	GetPendingTransactions(ctx context.Context) ([]types.Transaction, error)
	GetPoolTransaction(ctx context.Context, hash common.Hash) (txn types.Transaction, ok bool, err error)
}

type GraphQLAPIImpl struct {
	*BaseAPI
	db              kv.TemporalRoDB
	eth             EthAPI
	txPool          txpoolproto.TxpoolClient
	gasCap          uint64
	returnDataLimit int
}

func NewGraphQLAPI(base *BaseAPI, db kv.TemporalRoDB, eth EthAPI, txPool txpoolproto.TxpoolClient, cfg *rpccfg.GraphQLApiConfig) *GraphQLAPIImpl {
	return &GraphQLAPIImpl{
		BaseAPI:         base,
		db:              db,
		eth:             eth,
		txPool:          txPool,
		gasCap:          cfg.GasCap,
		returnDataLimit: cfg.ReturnDataLimit,
	}
}

func (api *GraphQLAPIImpl) GetLatestBlockNumber(ctx context.Context) (uint64, error) {
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	return rpchelper.GetLatestBlockNumber(tx)
}

func (api *GraphQLAPIImpl) GetBlockNumberForTx(ctx context.Context, hash common.Hash) (uint64, bool, error) {
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return 0, false, err
	}
	defer tx.Rollback()

	blockNum, _, ok, err := api.txnLookup(ctx, tx, hash)
	return blockNum, ok, err
}

func (api *GraphQLAPIImpl) GetChainID(ctx context.Context) (*uint256.Int, error) {
	if cc, ok := api.tryChainConfig(); ok {
		return cc.ChainID, nil
	}
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	response, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, err
	}

	return response.ChainID, nil
}

// GetBlockDetails answers with the transactions unless withTxs says otherwise, which the
// GraphQL resolver sets from the query's selection.
func (api *GraphQLAPIImpl) GetBlockDetails(ctx context.Context, blockNumber rpc.BlockNumber, withTxs *bool) (map[string]any, error) {
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	block, _, err := api.getBlockWithSenders(ctx, blockNumber, tx)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, nil
	}

	getBlockRes, err := api.delegateGetBlockByNumber(block, blockNumber, false)
	if err != nil {
		return nil, err
	}

	return api.buildBlockDetailsResponse(ctx, tx, block, getBlockRes, withTxs == nil || *withTxs)
}

func (api *GraphQLAPIImpl) GetBlockDetailsByHash(ctx context.Context, hash common.Hash, withTxs *bool) (map[string]any, error) {
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockNrOrHash := rpc.BlockNumberOrHashWithHash(hash, false)
	blockHeight, blockHash, _, err := rpchelper.GetBlockNumber(ctx, blockNrOrHash, tx, api._blockReader)
	if err != nil {
		return nil, err
	}

	if err := api.checkBlockReceiptsAvailable(ctx, tx, blockHeight); err != nil {
		return nil, err
	}

	block, err := api.blockWithSenders(ctx, tx, blockHash, blockHeight)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, nil
	}

	getBlockRes, err := api.delegateGetBlockByNumber(block, rpc.BlockNumber(blockHeight), false)
	if err != nil {
		return nil, err
	}

	return api.buildBlockDetailsResponse(ctx, tx, block, getBlockRes, withTxs == nil || *withTxs)
}

func (api *GraphQLAPIImpl) buildBlockDetailsResponse(ctx context.Context, tx kv.TemporalTx, block *types.Block, getBlockRes *ethapi.RPCBlock, withTxs bool) (map[string]any, error) {
	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, err
	}
	response := map[string]any{}
	if withTxs {
		receipts, err := api.getReceipts(ctx, tx, block)
		if err != nil {
			return nil, err
		}
		result := make([]*GraphQLReceipt, 0, len(receipts))
		for _, receipt := range receipts {
			txn := block.Transactions()[receipt.TransactionIndex]
			result = append(result, NewGraphQLReceipt(receipt, txn, chainConfig, block.HeaderNoCopy()))
		}
		response["receipts"] = result
	}

	td, err := rawdb.ReadTd(tx, block.Hash(), block.NumberU64())
	if err != nil {
		return nil, err
	}
	if td != nil {
		getBlockRes.TotalDifficulty = (*hexutil.U256)(td)
	} else {
		getBlockRes.TotalDifficulty = new(hexutil.U256)
	}

	response["block"] = &GraphQLBlock{
		RPCBlock: getBlockRes, Header: block.HeaderNoCopy(), Block: block,
		NextBaseFeePerGas: nextBaseFee(chainConfig, block.HeaderNoCopy()),
	}

	ommers := make([]*GraphQLBlock, 0, len(block.Uncles()))
	for _, header := range block.Uncles() {
		ommer := NewGraphQLOmmer(header)
		// The database may not have the ommer itself, but its parent is an ancestor of the block.
		parentTd, err := rawdb.ReadTd(tx, header.ParentHash, header.Number.Uint64()-1)
		if err != nil {
			return nil, err
		}
		ommer.TotalDifficulty = new(hexutil.U256)
		if parentTd != nil {
			ommer.TotalDifficulty = (*hexutil.U256)(parentTd.Add(parentTd, &header.Difficulty))
		}
		ommer.NextBaseFeePerGas = nextBaseFee(chainConfig, header)
		ommers = append(ommers, ommer)
	}
	response["ommers"] = ommers

	response["withdrawals"] = marshalWithdrawals(block.Withdrawals())

	return response, nil
}

// GraphQLWithdrawal is a withdrawal as the graphql_ block responses render it.
// Its validator index keeps the `validator` key the GraphQL schema asks for,
// not the `validatorIndex` of eth_getBlockByNumber.
type GraphQLWithdrawal struct {
	Index     hexutil.Uint64 `json:"index"`
	Validator hexutil.Uint64 `json:"validator"`
	Address   common.Address `json:"address"`
	Amount    hexutil.Uint64 `json:"amount"`
}

func marshalWithdrawals(withdrawals types.Withdrawals) []GraphQLWithdrawal {
	out := make([]GraphQLWithdrawal, 0, len(withdrawals))
	for _, withdrawal := range withdrawals {
		out = append(out, GraphQLWithdrawal(*withdrawal))
	}
	return out
}

// getBlockWithSenders resolves and reads on the view tx exposes; the caller selects it
// once and uses the same one for everything it derives from the block.
func (api *GraphQLAPIImpl) getBlockWithSenders(ctx context.Context, number rpc.BlockNumber, tx kv.TemporalTx) (*types.Block, []common.Address, error) {
	if number == rpc.PendingBlockNumber {
		return api.pendingBlock(), nil, nil
	}

	blockHeight, blockHash, _, err := rpchelper.GetBlockNumber(ctx, rpc.BlockNumberOrHashWithNumber(number), tx, api._blockReader)
	if err != nil {
		return nil, nil, err
	}

	// Gate here rather than in the caller: a pruned body reads back as nil, which
	// the caller reports as "not found" before any gate downstream could fire.
	if err := api.checkBlockReceiptsAvailable(ctx, tx, blockHeight); err != nil {
		return nil, nil, err
	}

	block, err := api.blockWithSenders(ctx, tx, blockHash, blockHeight)
	if err != nil {
		return nil, nil, err
	}
	if block == nil {
		return nil, nil, nil
	}
	return block, block.Body().SendersFromTxs(), nil
}

// zeroStorageHash is the zero-value storage slot result: 32 zero bytes hex-encoded.
const zeroStorageHash = "0x0000000000000000000000000000000000000000000000000000000000000000"

// GetAccountInfo returns the balance (hex), nonce, and bytecode for an account at the given block.
func (api *GraphQLAPIImpl) GetAccountInfo(ctx context.Context, address common.Address, blockNrOrHash rpc.BlockNumberOrHash) (balance string, nonce uint64, code string, err error) {
	tx, reader, err := api.stateReaderAt(ctx, api.db, blockNrOrHash)
	if err != nil {
		return "", 0, "", err
	}
	defer tx.Rollback()

	addr := accounts.InternAddress(address)
	acc, err := reader.ReadAccountData(addr)
	if err != nil {
		return "", 0, "", err
	}
	if acc == nil {
		return "0x0", 0, "0x", nil
	}

	balStr := acc.Balance.Hex()
	codeStr := "0x"
	if !acc.IsEmptyCodeHash() {
		codeBytes, err := reader.ReadAccountCode(addr)
		if err != nil {
			return "", 0, "", err
		}
		if codeBytes != nil {
			codeStr = hexutil.Encode(codeBytes)
		}
	}

	return balStr, acc.Nonce, codeStr, nil
}

// GetAccountStorage returns the value of the given storage slot for an account at the given block.
func (api *GraphQLAPIImpl) GetAccountStorage(ctx context.Context, address common.Address, slot string, blockNrOrHash rpc.BlockNumberOrHash) (string, error) {
	slotBytes, decErr := hexutil.FromHexWithValidation(slot)
	if decErr != nil {
		return zeroStorageHash, &rpc.InvalidParamsError{Message: "unable to decode storage slot: " + hexutil.ErrHexStringInvalid.Error()}
	}
	if len(slotBytes) > 32 {
		return zeroStorageHash, &rpc.InvalidParamsError{Message: hexutil.ErrTooBigHexString.Error()}
	}

	tx, reader, err := api.stateReaderAt(ctx, api.db, blockNrOrHash)
	if err != nil {
		return zeroStorageHash, err
	}
	defer tx.Rollback()

	addr := accounts.InternAddress(address)
	acc, err := reader.ReadAccountData(addr)
	if acc == nil || err != nil {
		return zeroStorageHash, err
	}

	location := accounts.InternKey(common.BytesToHash(slotBytes))
	res, _, err := reader.ReadAccountStorage(addr, location)
	if err != nil {
		return zeroStorageHash, err
	}
	return hexutil.Encode(res.PaddedBytes(32)), nil
}

func (api *GraphQLAPIImpl) delegateGetBlockByNumber(b *types.Block, number rpc.BlockNumber, inclTx bool) (*ethapi.RPCBlock, error) {
	response := ethapi.RPCMarshalBlock(b, inclTx, inclTx)
	if !inclTx {
		response.Transactions = nil // workaround for https://github.com/erigontech/erigon/issues/4989#issuecomment-1218415666
	}
	txCount := uint64(b.Transactions().Len())
	response.TransactionCount = &txCount

	if number == rpc.PendingBlockNumber {
		response.MarkPending()
	}

	return response, nil
}

func (api *GraphQLAPIImpl) SendRawTransaction(ctx context.Context, encodedTx hexutil.Bytes) (common.Hash, error) {
	return api.eth.SendRawTransaction(ctx, encodedTx)
}

func (api *GraphQLAPIImpl) Call(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash, args ethapi.CallArgs) (*GraphQLCallResult, error) {
	if err := rejectPendingState(blockNrOrHash); err != nil {
		return nil, err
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

	header, isLatest, err := api.canonicalHeaderByNumberOrHash(ctx, tx, blockNrOrHash)
	if err != nil {
		return nil, err
	}
	if header == nil {
		return nil, fmt.Errorf("header not found")
	}

	if err := api.checkPruneState(ctx, tx, header.Number.Uint64()); err != nil {
		return nil, err
	}

	stateReader, err := rpchelper.CreateStateReaderFromBlockNumber(ctx, tx, header.Number.Uint64(), isLatest, -1, api.stateCache, api._txNumReader)
	if err != nil {
		return nil, err
	}

	result, release, err := transactions.DoCall(ctx, api.engine(), args, tx, header, nil, nil, api.gasCap, chainConfig, stateReader, api.viewReader(), api.evmCallTimeout)
	if err != nil {
		return nil, err
	}
	defer release()

	if api.returnDataLimit > 0 && len(result.ReturnData) > api.returnDataLimit {
		return nil, fmt.Errorf("call returned result on length %d exceeding --rpc.returndata.limit %d", len(result.ReturnData), api.returnDataLimit)
	}

	if result.Failed() {
		return &GraphQLCallResult{Data: result.Revert(), GasUsed: result.ReceiptGasUsed, Status: 0}, nil
	}

	return &GraphQLCallResult{Data: result.Return(), GasUsed: result.ReceiptGasUsed, Status: 1}, nil
}

func (api *GraphQLAPIImpl) EstimateGas(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash, args ethapi.CallArgs) (uint64, error) {
	gas, err := api.eth.EstimateGas(ctx, &args, &blockNrOrHash, nil, nil)
	if err != nil {
		return 0, err
	}
	return uint64(gas), nil
}

func (api *GraphQLAPIImpl) GasPrice(ctx context.Context) (string, error) {
	price, err := api.eth.GasPrice(ctx)
	if err != nil {
		return "", err
	}
	if price == nil {
		return "0x0", nil
	}
	return price.String(), nil
}

func (api *GraphQLAPIImpl) MaxPriorityFeePerGas(ctx context.Context) (string, error) {
	tip, err := api.eth.MaxPriorityFeePerGas(ctx)
	if err != nil {
		return "", err
	}
	return tip.String(), nil
}

// Syncing returns nil when the node is not syncing.
func (api *GraphQLAPIImpl) Syncing(ctx context.Context) (*GraphQLSyncState, error) {
	status, err := api.eth.Syncing(ctx)
	if err != nil {
		return nil, err
	}
	progress, ok := status.(map[string]any)
	if !ok {
		return nil, nil
	}
	return &GraphQLSyncState{
		StartingBlock: progress["startingBlock"].(hexutil.Uint64),
		CurrentBlock:  progress["currentBlock"].(hexutil.Uint64),
		HighestBlock:  progress["highestBlock"].(hexutil.Uint64),
	}, nil
}

func (api *GraphQLAPIImpl) GetLogs(ctx context.Context, crit filters.FilterCriteria) (types.Logs, error) {
	res, err := api.eth.GetLogs(ctx, crit)
	if err != nil {
		return nil, err
	}
	return res.Logs, nil
}

func (api *GraphQLAPIImpl) GetPendingTransactions(ctx context.Context) ([]types.Transaction, error) {
	if api.txPool == nil {
		return nil, nil
	}
	reply, err := api.txPool.Pending(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, err
	}
	result := make([]types.Transaction, 0, len(reply.Txs))
	for _, txInfo := range reply.Txs {
		txn, decErr := types.DecodeWrappedTransaction(txInfo.RlpTx)
		if decErr != nil {
			return nil, fmt.Errorf("decoding pending transaction: %w", decErr)
		}
		sender, err := poolTxnSender(txInfo.Sender)
		if err != nil {
			return nil, fmt.Errorf("pending transaction %x: %w", txn.Hash(), err)
		}
		txn.SetSender(accounts.InternAddress(sender))
		result = append(result, txn)
	}
	return result, nil
}

// GetPoolTransaction returns ok=false when the pool does not hold the transaction or is not available.
func (api *GraphQLAPIImpl) GetPoolTransaction(ctx context.Context, hash common.Hash) (types.Transaction, bool, error) {
	raw, err := poolRawTransaction(ctx, api.txPool, hash)
	if err != nil || raw == nil {
		return nil, false, err
	}
	txn, err := types.DecodeWrappedTransaction(raw)
	if err != nil {
		return nil, false, fmt.Errorf("decoding pool transaction %x: %w", hash, err)
	}
	return txn, true, nil
}
