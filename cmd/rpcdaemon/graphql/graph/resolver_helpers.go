package graph

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/99designs/gqlgen/graphql"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/cmd/rpcdaemon/graphql/graph/model"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
	ethapi "github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonrpc"
)

// resolveAccount reads the state of address at the given block, or at the canonical block number override.
func (r *Resolver) resolveAccount(ctx context.Context, address string, blockNum uint64, blockHash string, override *uint64) (*model.Account, error) {
	if override != nil {
		if *override > math.MaxInt64 {
			return nil, fmt.Errorf("invalid block number: %d", *override)
		}
		blockNum, blockHash = *override, ""
	}
	res := model.NewAccountAtBlock(blockNum, blockHash)
	res.Address = strings.ToLower(address)
	// The address is known without the state, which an orphaned block does not have.
	if !graphql.AnyFieldRequested(ctx, "balance", "transactionCount", "code") {
		return res, nil
	}
	var err error
	res.Balance, res.TransactionCount, res.Code, err = r.GraphQLAPI.GetAccountInfo(ctx, common.HexToAddress(address), res.StateBlock())
	if err != nil {
		return nil, err
	}
	return res, nil
}

func encodeRLP(v any) (string, error) {
	encoded, err := rlp.EncodeToBytes(v)
	if err != nil {
		return "", err
	}
	return hexutil.Encode(encoded), nil
}

func ptr[T any](v T) *T { return &v }

func blockTxsRequested(ctx context.Context) bool {
	return graphql.AnyFieldRequested(ctx, "transactions", "transactionAt")
}

func (r *queryResolver) block(ctx context.Context, number *string, hash *string, withTxs bool) (*model.Block, error) {
	if number != nil && hash != nil {
		return nil, &rpc.InvalidParamsError{Message: "Invalid params"}
	}

	if hash != nil {
		var blockHash common.Hash
		if err := blockHash.UnmarshalText([]byte(*hash)); err != nil {
			return nil, fmt.Errorf("invalid block hash %q: %w", *hash, err)
		}
		res, err := r.GraphQLAPI.GetBlockDetailsByHash(ctx, blockHash, &withTxs)
		if err != nil {
			return nil, err
		}
		if res == nil {
			return nil, nil
		}
		return r.buildBlock(res, withTxs)
	}

	blockNumber := rpc.LatestBlockNumber
	if number != nil {
		bNum, err := strconv.ParseUint(*number, 10, 64)
		if err != nil {
			bNum, err = hexutil.DecodeUint64(*number)
		}
		if err != nil || bNum > math.MaxInt64 {
			return nil, fmt.Errorf("invalid block number: %s", *number)
		}
		blockNumber = rpc.BlockNumber(bNum)
	}
	res, err := r.GraphQLAPI.GetBlockDetails(ctx, blockNumber, &withTxs)
	if err != nil {
		return nil, err
	}
	if res == nil {
		return nil, nil
	}
	return r.buildBlock(res, withTxs)
}

// buildBlockHeader fills only the fields that a header has, which is all that is known of an ommer.
func buildBlockHeader(blk *jsonrpc.GraphQLBlock) *model.Block {
	block := &model.Block{SourceHeader: blk.Header, SourceBlock: blk.Block}
	hexU256 := func(v *hexutil.U256) string {
		if v == nil {
			return ""
		}
		return v.String()
	}

	block.Difficulty = hexU256(blk.Difficulty)
	block.TotalDifficulty = hexU256(blk.TotalDifficulty)
	block.ExtraData = blk.ExtraData.String()
	block.GasLimit = uint64(blk.GasLimit)
	block.GasUsed = uint64(blk.GasUsed)
	block.Miner = &model.Account{}
	// A pending block has no hash, miner or nonce yet; MarkPending nils them.
	if blk.Hash != nil {
		block.Hash = blk.Hash.Hex()
	}
	if blk.Miner != nil {
		block.Miner.Address = hexutil.Encode(blk.Miner[:])
	}
	if blk.Nonce != nil {
		block.Nonce = hexutil.Encode(blk.Nonce[:])
	}
	block.MixHash = blk.MixHash.Hex()
	block.Number = (*uint256.Int)(blk.Number).Uint64()
	block.Miner.BlockNum = block.Number
	block.Miner.BlockHash = block.Hash
	block.Parent = &model.Block{Hash: blk.ParentHash.Hex()}
	block.ReceiptsRoot = blk.ReceiptsRoot.Hex()
	block.StateRoot = blk.StateRoot.Hex()
	block.Timestamp = hexutil.Uint64(blk.Timestamp).String()
	block.TransactionsRoot = blk.TransactionsRoot.Hex()
	block.OmmerHash = blk.Sha3Uncles.Hex()
	if blk.LogsBloom != nil {
		block.LogsBloom = hexutil.Encode(blk.LogsBloom[:])
	}
	if blk.BaseFeePerGas != nil {
		block.BaseFeePerGas = ptr(blk.BaseFeePerGas.String())
	}
	if blk.NextBaseFeePerGas != nil {
		block.NextBaseFeePerGas = ptr(blk.NextBaseFeePerGas.String())
	}
	if blk.WithdrawalsRoot != nil {
		block.WithdrawalsRoot = ptr(blk.WithdrawalsRoot.Hex())
	}
	if blk.BlobGasUsed != nil {
		block.BlobGasUsed = ptr(uint64(*blk.BlobGasUsed))
	}
	if blk.ExcessBlobGas != nil {
		block.ExcessBlobGas = ptr(uint64(*blk.ExcessBlobGas))
	}
	return block
}

func (r *queryResolver) buildBlock(res map[string]any, withTxs bool) (*model.Block, error) {
	absBlk := res["block"]
	if absBlk == nil {
		return &model.Block{}, nil
	}

	blk, ok := absBlk.(*jsonrpc.GraphQLBlock)
	if !ok {
		return nil, fmt.Errorf("unexpected block type %T", absBlk)
	}

	block := buildBlockHeader(blk)
	if blk.TransactionCount != nil {
		block.TransactionCount = ptr(*blk.TransactionCount)
	}

	block.Ommers = make([]*model.Block, 0, len(blk.Uncles))
	if len(blk.Uncles) > 0 {
		ommers, ok := res["ommers"].([]*jsonrpc.GraphQLBlock)
		if !ok {
			return nil, fmt.Errorf("unexpected ommers type %T", res["ommers"])
		}
		for _, ommer := range ommers {
			block.Ommers = append(block.Ommers, buildBlockHeader(ommer))
		}
	}
	ommerCount := uint64(len(block.Ommers))
	block.OmmerCount = &ommerCount

	if withTxs {
		rcp, ok := res["receipts"].([]*jsonrpc.GraphQLReceipt)
		if !ok {
			return nil, fmt.Errorf("unexpected receipts type %T", res["receipts"])
		}
		block.Transactions = make([]*model.Transaction, 0, len(rcp))
		for _, transReceipt := range rcp {
			block.Transactions = append(block.Transactions, r.buildTransaction(block, transReceipt))
		}
	}

	if block.WithdrawalsRoot != nil {
		withdrawals, ok := res["withdrawals"].([]jsonrpc.GraphQLWithdrawal)
		if !ok {
			return nil, fmt.Errorf("unexpected withdrawals type %T", res["withdrawals"])
		}
		block.Withdrawals = make([]*model.Withdrawal, 0, len(withdrawals))
		for _, withdrawal := range withdrawals {
			block.Withdrawals = append(block.Withdrawals, &model.Withdrawal{
				Index:     uint64(withdrawal.Index),
				Validator: uint64(withdrawal.Validator),
				Address:   hexutil.Encode(withdrawal.Address[:]),
				Amount:    withdrawal.Amount.String(),
			})
		}
	}

	return block, nil
}

func (r *queryResolver) buildTransaction(block *model.Block, receipt *jsonrpc.GraphQLReceipt) *model.Transaction {
	trans := &model.Transaction{
		Block:             block,
		CumulativeGasUsed: ptr(uint64(receipt.CumulativeGasUsed)),
		Gas:               receipt.Gas,
		InputData:         hexutil.Encode(receipt.Data),
		GasUsed:           ptr(uint64(receipt.GasUsed)),
		Hash:              receipt.TransactionHash.String(),
		Index:             ptr(uint64(receipt.TransactionIndex)),
		Nonce:             hexutil.EncodeUint64(receipt.Nonce),
		Type:              ptr(uint64(receipt.Type)),
		Value:             receipt.Value.Hex(),
		V:                 receipt.V.String(),
		R:                 receipt.R.String(),
		S:                 receipt.S.String(),
		SourceTransaction: receipt.Transaction,
		SourceReceipt:     receipt.Receipt,
	}
	if receipt.EffectiveGasPrice != nil {
		trans.EffectiveGasPrice = ptr(receipt.EffectiveGasPrice.String())
		trans.GasPrice = *trans.EffectiveGasPrice
	}
	if receipt.EffectiveTip != nil {
		trans.EffectiveTip = ptr(receipt.EffectiveTip.String())
	}
	if receipt.MaxFeePerGas != nil {
		trans.MaxFeePerGas = ptr(receipt.MaxFeePerGas.Hex())
	}
	if receipt.MaxPriorityFeePerGas != nil {
		trans.MaxPriorityFeePerGas = ptr(receipt.MaxPriorityFeePerGas.Hex())
	}
	if receipt.MaxFeePerBlobGas != nil {
		trans.MaxFeePerBlobGas = ptr(receipt.MaxFeePerBlobGas.String())
	}
	if receipt.BlobGasUsed != nil {
		trans.BlobGasUsed = ptr(uint64(*receipt.BlobGasUsed))
	}
	if receipt.BlobGasPrice != nil {
		trans.BlobGasPrice = ptr(receipt.BlobGasPrice.String())
	}
	if receipt.Status != nil {
		trans.Status = ptr(uint64(*receipt.Status))
	}

	trans.Logs = make([]*model.Log, 0, len(receipt.Logs))
	for _, rlog := range receipt.Logs {
		tlog := model.Log{
			Index: uint64(rlog.Index),
			Data:  hexutil.Encode(rlog.Data),
		}
		tlog.Transaction = trans
		tlog.Account = model.NewAccountAtBlock(block.Number, block.Hash)
		tlog.Account.Address = hexutil.Encode(rlog.Address[:])
		tlog.Topics = make([]string, 0, len(rlog.Topics))
		for _, rtopic := range rlog.Topics {
			tlog.Topics = append(tlog.Topics, rtopic.String())
		}
		trans.Logs = append(trans.Logs, &tlog)
	}

	trans.From = model.NewAccountAtBlock(block.Number, block.Hash)
	if receipt.From != nil {
		trans.From.Address = hexutil.Encode(receipt.From[:])
	}

	if receipt.To != nil {
		trans.To = model.NewAccountAtBlock(block.Number, block.Hash)
		trans.To.Address = hexutil.Encode(receipt.To[:])
	}

	if receipt.ContractAddress != nil {
		trans.CreatedContract = model.NewAccountAtBlock(block.Number, block.Hash)
		trans.CreatedContract.Address = hexutil.Encode(receipt.ContractAddress[:])
	}

	// By type, as in ethapi.NewRPCTransaction: an empty list of a typed transaction decodes to nil.
	if receipt.Type != types.LegacyTxType && receipt.Type != types.FrameTxType {
		trans.AccessList = accessListToModel(receipt.AccessList)
	}

	return trans
}

// buildPendingTransaction leaves the block and receipt fields nil: a pooled transaction has neither.
func buildPendingTransaction(txn types.Transaction) *model.Transaction {
	rpcTxn := ethapi.NewRPCTransaction(txn, common.Hash{}, 0, 0, 0, nil, nil, 0)
	v, r, s := txn.RawSignatureValues()
	latest := rpc.LatestBlockNumber
	trans := &model.Transaction{
		Hash:      rpcTxn.Hash.Hex(),
		Nonce:     rpcTxn.Nonce.String(),
		From:      model.NewAccountAtBlock(uint64(latest), ""),
		Value:     rpcTxn.Value.String(),
		GasPrice:  rpcTxn.GasPrice.String(),
		Gas:       uint64(rpcTxn.Gas),
		InputData: rpcTxn.Input.String(),
		V:         v.Hex(),
		R:         r.Hex(),
		S:         s.Hex(),
		Type:      ptr(uint64(rpcTxn.Type)),
		// The blobs are not part of raw.
		SourceTransaction: txn.Unwrap(),
	}
	if rpcTxn.Accesses != nil {
		trans.AccessList = accessListToModel(rpcTxn.Accesses)
	}
	trans.From.Address = hexutil.Encode(rpcTxn.From[:])
	if rpcTxn.To != nil {
		trans.To = model.NewAccountAtBlock(uint64(latest), "")
		trans.To.Address = hexutil.Encode(rpcTxn.To[:])
	}
	if rpcTxn.MaxFeePerGas != nil {
		trans.MaxFeePerGas = ptr(rpcTxn.MaxFeePerGas.String())
	}
	if rpcTxn.MaxPriorityFeePerGas != nil {
		trans.MaxPriorityFeePerGas = ptr(rpcTxn.MaxPriorityFeePerGas.String())
	}
	if rpcTxn.MaxFeePerBlobGas != nil {
		trans.MaxFeePerBlobGas = ptr(rpcTxn.MaxFeePerBlobGas.String())
	}
	return trans
}

func accessListToModel(accessList types.AccessList) []*model.AccessTuple {
	result := make([]*model.AccessTuple, len(accessList))
	for i, entry := range accessList {
		keys := make([]string, len(entry.StorageKeys))
		for j, k := range entry.StorageKeys {
			keys[j] = k.Hex()
		}
		result[i] = &model.AccessTuple{
			Address:     hexutil.Encode(entry.Address[:]),
			StorageKeys: keys,
		}
	}
	return result
}

func addressesFromModel(addrs []string) ([]common.Address, error) {
	result := make([]common.Address, 0, len(addrs))
	for _, a := range addrs {
		if !common.IsHexAddress(a) {
			return nil, fmt.Errorf("invalid address: %s", a)
		}
		result = append(result, common.HexToAddress(a))
	}
	return result, nil
}

func topicsFromModel(topicSets [][]string) ([][]common.Hash, error) {
	result := make([][]common.Hash, len(topicSets))
	for i, set := range topicSets {
		result[i] = make([]common.Hash, 0, len(set))
		for _, t := range set {
			var topic common.Hash
			if err := topic.UnmarshalText([]byte(t)); err != nil {
				return nil, fmt.Errorf("invalid topic %q: %w", t, err)
			}
			result[i] = append(result[i], topic)
		}
	}
	return result, nil
}

func logTransactionFieldsRequested(ctx context.Context) bool {
	if !graphql.HasOperationContext(ctx) || graphql.GetFieldContext(ctx) == nil {
		return false
	}
	opCtx := graphql.GetOperationContext(ctx)
	for _, field := range graphql.CollectFieldsCtx(ctx, nil) {
		if field.Name != "transaction" {
			continue
		}
		for _, sub := range graphql.CollectFields(opCtx, field.Selections, nil) {
			if sub.Name != "hash" && sub.Name != "__typename" {
				return true
			}
		}
	}
	return false
}

// attachLogTransactions replaces the hash-only transaction stubs of logs with full transactions, loading each block once.
func (r *Resolver) attachLogTransactions(ctx context.Context, logs []*model.Log, known *model.Block) error {
	if len(logs) == 0 || !logTransactionFieldsRequested(ctx) {
		return nil
	}
	byBlock := make(map[string]map[string]*model.Transaction)
	index := func(block *model.Block) map[string]*model.Transaction {
		txns := make(map[string]*model.Transaction, len(block.Transactions))
		for _, txn := range block.Transactions {
			txns[txn.Hash] = txn
		}
		return txns
	}
	if known != nil && len(known.Transactions) > 0 {
		byBlock[known.Hash] = index(known)
	}
	for _, l := range logs {
		stub := l.Transaction
		if stub == nil || stub.Block == nil {
			continue
		}
		txns, ok := byBlock[stub.Block.Hash]
		if !ok {
			blockHash := stub.Block.Hash
			block, err := (&queryResolver{r}).block(ctx, nil, &blockHash, true)
			if err != nil {
				return err
			}
			if block == nil {
				return fmt.Errorf("block %s not found", blockHash)
			}
			txns = index(block)
			byBlock[blockHash] = txns
		}
		txn, ok := txns[stub.Hash]
		if !ok {
			return fmt.Errorf("transaction %s not found in block %s", stub.Hash, stub.Block.Hash)
		}
		l.Transaction = txn
	}
	return nil
}

func rpcLogsToModel(logs types.Logs) []*model.Log {
	result := make([]*model.Log, 0, len(logs))
	for _, l := range logs {
		ml := &model.Log{
			Index: uint64(l.Index),
			Data:  hexutil.Encode(l.Data),
		}
		ml.Account = model.NewAccountAtBlock(uint64(l.BlockNumber), l.BlockHash.Hex())
		ml.Account.Address = hexutil.Encode(l.Address[:])
		ml.Topics = make([]string, len(l.Topics))
		for i, t := range l.Topics {
			ml.Topics[i] = t.Hex()
		}
		ml.Transaction = &model.Transaction{
			Hash: l.TxHash.Hex(),
			Block: &model.Block{
				Number: uint64(l.BlockNumber),
				Hash:   l.BlockHash.Hex(),
			},
		}
		result = append(result, ml)
	}
	return result
}

func decodeOptionalAddress(s *string, fieldName string) (*common.Address, error) {
	if s == nil {
		return nil, nil
	}
	if !common.IsHexAddress(*s) {
		return nil, fmt.Errorf("invalid %s address: %s", fieldName, *s)
	}
	addr := common.HexToAddress(*s)
	return &addr, nil
}

func decodeOptionalU256(s *string, fieldName string) (*hexutil.U256, error) {
	if s == nil {
		return nil, nil
	}
	var (
		u   uint256.Int
		err error
	)
	if hexutil.Has0xPrefix(*s) {
		u, err = hexutil.DecodeU256(*s)
	} else {
		err = u.SetFromDecimal(*s)
	}
	if err != nil {
		return nil, fmt.Errorf("invalid %s %q: %w", fieldName, *s, err)
	}
	return (*hexutil.U256)(&u), nil
}

func callDataToArgs(data model.CallData) (ethapi.CallArgs, error) {
	var (
		args ethapi.CallArgs
		err  error
	)
	if args.From, err = decodeOptionalAddress(data.From, "from"); err != nil {
		return args, err
	}
	if args.To, err = decodeOptionalAddress(data.To, "to"); err != nil {
		return args, err
	}
	if data.Gas != nil {
		gas := hexutil.Uint64(*data.Gas)
		args.Gas = &gas
	}
	if args.GasPrice, err = decodeOptionalU256(data.GasPrice, "gasPrice"); err != nil {
		return args, err
	}
	if args.MaxFeePerGas, err = decodeOptionalU256(data.MaxFeePerGas, "maxFeePerGas"); err != nil {
		return args, err
	}
	if args.MaxPriorityFeePerGas, err = decodeOptionalU256(data.MaxPriorityFeePerGas, "maxPriorityFeePerGas"); err != nil {
		return args, err
	}
	if args.Value, err = decodeOptionalU256(data.Value, "value"); err != nil {
		return args, err
	}
	if data.Data != nil {
		b, err := hexutil.Decode(*data.Data)
		if err != nil {
			return args, fmt.Errorf("invalid data: %w", err)
		}
		input := hexutil.Bytes(b)
		args.Input = &input
	}
	return args, nil
}
