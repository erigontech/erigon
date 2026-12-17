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

package ethutils

import (
	"encoding/json"
	"slices"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/u256"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/node/gointerfaces/typesproto"
)

//go:generate go run github.com/erigontech/erigon/cmd/tools/jsongen -type RPCReceipt

// RPCReceipt is the RPC form of a receipt.
type RPCReceipt struct {
	Payer             *common.Address     `json:"payer,omitempty" ethjson:"data"`
	FrameReceipts     types.FrameReceipts `json:"frameReceipts,omitempty" ethjson:"objects"`
	BlockHash         common.Hash         `json:"blockHash" ethjson:"data"`
	BlockNumber       hexutil.Uint64      `json:"blockNumber" ethjson:"quantity"`
	TransactionHash   common.Hash         `json:"transactionHash" ethjson:"data"`
	TransactionIndex  hexutil.Uint64      `json:"transactionIndex" ethjson:"quantity"`
	From              *common.Address     `json:"from" ethjson:"data"`
	To                *common.Address     `json:"to" ethjson:"data"`
	Type              hexutil.Uint        `json:"type" ethjson:"quantity"`
	GasUsed           hexutil.Uint64      `json:"gasUsed" ethjson:"quantity"`
	CumulativeGasUsed hexutil.Uint64      `json:"cumulativeGasUsed" ethjson:"quantity"`
	ContractAddress   *common.Address     `json:"contractAddress" ethjson:"data"`
	Logs              types.Logs          `json:"logs" ethjson:"objects"`
	LogsBloom         *types.Bloom        `json:"logsBloom" ethjson:"data"`
	EffectiveGasPrice *hexutil.U256       `json:"effectiveGasPrice" ethjson:"quantity"`

	Status       *hexutil.Uint64 `json:"status,omitempty" ethjson:"quantity"`
	Root         hexutil.Bytes   `json:"root,omitempty" ethjson:"data"`
	BlobGasPrice *hexutil.U256   `json:"blobGasPrice,omitempty" ethjson:"quantity"`
	BlobGasUsed  *hexutil.Uint64 `json:"blobGasUsed,omitempty" ethjson:"quantity"`
}

// logsWithTimestamp returns the receipt's logs, and its frame receipts that share them, each log
// carrying timestamp. Logs already stamped with it are returned as they are; otherwise all are
// copied, so the cached receipt is never changed.
func logsWithTimestamp(receipt *types.Receipt, timestamp hexutil.Uint64) (types.Logs, []types.FrameReceipt) {
	if receipt.Logs == nil {
		return types.Logs{}, receipt.FrameReceipts
	}
	if !slices.ContainsFunc(receipt.Logs, func(l *types.Log) bool { return l.BlockTimestamp == nil || *l.BlockTimestamp != timestamp }) {
		return receipt.Logs, receipt.FrameReceipts
	}
	copies := make([]struct {
		log       types.Log
		timestamp hexutil.Uint64
	}, len(receipt.Logs))
	logs := make(types.Logs, len(receipt.Logs))
	for i, log := range receipt.Logs {
		copies[i].log = *log
		copies[i].timestamp = timestamp
		copies[i].log.BlockTimestamp = &copies[i].timestamp
		logs[i] = &copies[i].log
	}
	frames := receipt.FrameReceipts
	if len(frames) > 0 {
		rendered := types.Receipt{FrameReceipts: slices.Clone(frames)}
		rendered.SetLogs(logs)
		frames = rendered.FrameReceipts
	}
	return logs, frames
}

func MarshalReceipt(
	receipt *types.Receipt,
	txn types.Transaction,
	chainConfig *chain.Config,
	header *types.Header,
	signed bool,
) *RPCReceipt {
	logs, frames := logsWithTimestamp(receipt, hexutil.Uint64(header.Time))
	result := marshalReceipt(receipt, txn, chainConfig, header, signed, frames)
	result.Logs, result.LogsBloom = logs, receipt.LogsBloom()
	return result
}

// MarshalReceiptWithoutLogs renders a signed receipt without its logs and bloom.
func MarshalReceiptWithoutLogs(receipt *types.Receipt, txn types.Transaction, chainConfig *chain.Config, header *types.Header) *RPCReceipt {
	frames := receipt.FrameReceipts
	if len(frames) > 0 {
		_, frames = logsWithTimestamp(receipt, hexutil.Uint64(header.Time))
	}
	return marshalReceipt(receipt, txn, chainConfig, header, true, frames)
}

func marshalReceipt(receipt *types.Receipt, txn types.Transaction, chainConfig *chain.Config, header *types.Header, signed bool, frames []types.FrameReceipt) *RPCReceipt {
	var from *common.Address
	if signed {
		sender, ok := txn.GetSender()
		if !ok || sender.IsZero() {
			var chainID *uint256.Int
			switch t := txn.(type) {
			case *types.LegacyTx:
				if t.Protected() {
					chainID, _ = types.DeriveChainId(&t.V)
				}
			default:
				chainID = txn.GetChainID()
			}
			sender, _ = txn.Sender(*types.LatestSignerForChainID(chainID))
		}
		address := sender.Value()
		from = &address
	}

	result := &RPCReceipt{
		Payer:             receipt.Payer,
		FrameReceipts:     frames,
		BlockHash:         receipt.BlockHash,
		BlockNumber:       hexutil.Uint64(receipt.BlockNumber.Uint64()),
		TransactionHash:   receipt.TxHash,
		TransactionIndex:  hexutil.Uint64(receipt.TransactionIndex),
		From:              from,
		To:                txn.GetTo(),
		Type:              hexutil.Uint(txn.Type()),
		GasUsed:           hexutil.Uint64(receipt.GasUsed),
		CumulativeGasUsed: hexutil.Uint64(receipt.CumulativeGasUsed),
	}

	// Assign status if postState is empty.
	if len(receipt.PostState) == 0 {
		status := hexutil.Uint64(receipt.Status)
		result.Status = &status
	} else {
		result.Root = receipt.PostState
	}

	// If the ContractAddress is 20 0x0 bytes, assume it is not a contract creation
	if receipt.ContractAddress != (common.Address{}) {
		contractAddress := receipt.ContractAddress
		result.ContractAddress = &contractAddress
	}

	// Set derived blob related fields
	numBlobs := len(txn.GetBlobHashes())
	if numBlobs > 0 {
		if header.ExcessBlobGas == nil {
			log.Warn("excess blob gas not set when trying to marshal blob tx")
		} else {
			blobGasPrice, err := misc.GetBlobGasPrice(chainConfig, *header.ExcessBlobGas, header.Time)
			if err != nil {
				log.Error(err.Error())
			}
			blobGasUsed := hexutil.Uint64(misc.GetBlobGasUsed(numBlobs))
			result.BlobGasPrice = (*hexutil.U256)(&blobGasPrice)
			result.BlobGasUsed = &blobGasUsed
		}
	}

	baseFee := header.BaseFee
	if !chainConfig.IsLondon(header.Number.Uint64()) {
		baseFee = nil
	}
	blobFee := new(uint256.Int)
	if result.BlobGasPrice != nil {
		blobFee.Set((*uint256.Int)(result.BlobGasPrice))
	}
	price := ReceiptGasPrice(txn, baseFee, blobFee)
	result.EffectiveGasPrice = (*hexutil.U256)(price)

	return result
}

// RPCLogFromProto is the log a subscription delivers, the same object eth_getLogs returns. The
// address and both hashes must be set, as every backend sets them.
func RPCLogFromProto(l *remoteproto.SubscribeLogsReply) *types.Log {
	at := hexutil.Uint64(l.BlockTimestamp)
	lg := &types.Log{
		Address:        gointerfaces.ConvertH160toAddress(l.Address),
		Topics:         make([]common.Hash, len(l.Topics)),
		Data:           l.Data,
		BlockNumber:    hexutil.Uint64(l.BlockNumber),
		TxHash:         gointerfaces.ConvertH256ToHash(l.TransactionHash),
		TxIndex:        hexutil.Uint(l.TransactionIndex),
		BlockHash:      gointerfaces.ConvertH256ToHash(l.BlockHash),
		Index:          hexutil.Uint(l.LogIndex),
		Removed:        l.Removed,
		BlockTimestamp: &at,
	}
	for i, topic := range l.Topics {
		lg.Topics[i] = gointerfaces.ConvertH256ToHash(topic)
	}
	return lg
}

func MarshalSubscribeReceipt(protoReceipt *remoteproto.SubscribeReceiptsReply) *RPCReceipt {
	txHash := common.Hash(gointerfaces.ConvertH256ToHash(protoReceipt.TransactionHash))
	status := hexutil.Uint64(protoReceipt.Status)
	result := &RPCReceipt{
		BlockHash:         common.Hash(gointerfaces.ConvertH256ToHash(protoReceipt.BlockHash)),
		BlockNumber:       hexutil.Uint64(protoReceipt.BlockNumber),
		TransactionHash:   txHash,
		TransactionIndex:  hexutil.Uint64(protoReceipt.TransactionIndex),
		From:              addressOrNil(protoReceipt.From),
		To:                addressOrNil(protoReceipt.To),
		Type:              hexutil.Uint(protoReceipt.Type),
		GasUsed:           hexutil.Uint64(protoReceipt.GasUsed),
		CumulativeGasUsed: hexutil.Uint64(protoReceipt.CumulativeGasUsed),
		ContractAddress:   addressOrNil(protoReceipt.ContractAddress),
		Status:            &status,
	}
	if n := len(protoReceipt.LogsBloom); n == types.BloomByteLength {
		bloom := types.BytesToBloom(protoReceipt.LogsBloom)
		result.LogsBloom = &bloom
	} else if n != 0 {
		log.Warn("[rpc] subscribed receipt has a malformed logs bloom", "len", n, "txHash", txHash)
	}

	logs := make(types.Logs, len(protoReceipt.Logs))
	for i, protoLog := range protoReceipt.Logs {
		logs[i] = RPCLogFromProto(protoLog)
	}
	result.Logs = logs
	result.Payer = addressOrNil(protoReceipt.Payer)
	for _, frame := range protoReceipt.FrameReceipts {
		frameLogs := make(types.Logs, len(frame.Logs))
		for i, l := range frame.Logs {
			frameLogs[i] = RPCLogFromProto(l)
		}
		result.FrameReceipts = append(result.FrameReceipts, types.FrameReceipt{Status: frame.Status, GasUsed: mdgas.MdGas{Execution: frame.ExecutionGasUsed, State: frame.StateGasUsed}, Logs: frameLogs})
	}

	// A backend that does not send the effective gas price yet leaves the base fee as the
	// closest approximation it carries.
	if protoReceipt.EffectiveGasPrice != nil {
		result.EffectiveGasPrice = (*hexutil.U256)(gointerfaces.ConvertH256ToUint256Int(protoReceipt.EffectiveGasPrice))
	} else if protoReceipt.BaseFee != nil {
		result.EffectiveGasPrice = (*hexutil.U256)(gointerfaces.ConvertH256ToUint256Int(protoReceipt.BaseFee))
	}
	if protoReceipt.BlobGasUsed > 0 {
		blobGasUsed := hexutil.Uint64(protoReceipt.BlobGasUsed)
		result.BlobGasUsed = &blobGasUsed
	}
	if protoReceipt.BlobGasPrice != nil {
		result.BlobGasPrice = (*hexutil.U256)(gointerfaces.ConvertH256ToUint256Int(protoReceipt.BlobGasPrice))
	}
	return result
}

func addressOrNil(h160 *typesproto.H160) *common.Address {
	if h160 == nil {
		return nil
	}
	addr := common.Address(gointerfaces.ConvertH160toAddress(h160))
	return &addr
}

func LogReceipts(level log.Lvl, msg string, receipts types.Receipts, txns types.Transactions, cc *chain.Config, header *types.Header, logger log.Logger) {
	if len(receipts) == 0 {
		// no-op, can happen if vmConfig.NoReceipts=true or vmConfig.StatelessExec=true
		logger.Log(level, msg, "block", header.Number.Uint64(), "receipts", "")
		return
	}

	// note we do not return errors from this func since this is a debug-only
	// informative feature that is best-effort and should not interfere with execution
	if len(receipts) != len(txns) {
		logger.Error("receipts and txns sizes differ", "receiptsLen", receipts.Len(), "txnsLen", txns.Len())
		return
	}

	marshalled := make([]*RPCReceipt, 0, len(receipts))
	for i, receipt := range receipts {
		txn := txns[i]
		marshalled = append(marshalled, MarshalReceipt(receipt, txn, cc, header, true))
	}

	result, err := json.Marshal(marshalled)
	if err != nil {
		logger.Error("marshalling error when logging receipts", "err", err)
		return
	}
	logger.Log(level, msg, "block", header.Number.Uint64(), "receipts", string(result))
}

// GasFeePaid returns the total non-blob gas fee in wei, including the proposer tip.
// For frames, the EVM's GASPRICE uses the declared gas limit. Settlement uses
// actual gas usage to determine how much of the budget is left for the tip.
func GasFeePaid(txn types.Transaction, gasUsed uint64, baseFee, blobBaseFee *uint256.Int) (uint256.Int, error) {
	if frame, ok := txn.Unwrap().(*types.FrameTransaction); ok {
		fee, _, err := settledFrameGasFees(frame, gasUsed, baseFee, blobBaseFee)
		return fee, err
	}
	return u256.Mul(u256.U64(gasUsed), nonFrameGasPrice(txn, baseFee)), nil
}

// GasTipPaid is the proposer payment after settlement, excluding all base fees.
func GasTipPaid(txn types.Transaction, gasUsed uint64, baseFee, blobBaseFee *uint256.Int) (uint256.Int, error) {
	if frame, ok := txn.Unwrap().(*types.FrameTransaction); ok {
		_, tip, err := settledFrameGasFees(frame, gasUsed, baseFee, blobBaseFee)
		return tip, err
	}
	return u256.Mul(u256.U64(gasUsed), txn.GetEffectiveGasTip(baseFee)), nil
}

func settledFrameGasFees(frame *types.FrameTransaction, gasUsed uint64, baseFee, blobBaseFee *uint256.Int) (fee, tip uint256.Int, err error) {
	if baseFee == nil {
		baseFee = new(uint256.Int)
	}
	if blobBaseFee == nil {
		blobBaseFee = new(uint256.Int)
	}
	budget, err := frame.Fees.Budget(frame.GetGasLimit(), frame.GetBlobGas(), baseFee, blobBaseFee)
	if err != nil {
		return fee, tip, err
	}
	fee, tip = budget.Settle(gasUsed, baseFee, &frame.Fees.TipCap)
	return fee, tip, nil
}

// ReceiptGasTip returns the settled proposer tip in wei per gas, rounded down.
func ReceiptGasTip(txn types.Transaction, gasUsed uint64, baseFee, blobBaseFee *uint256.Int) (uint256.Int, error) {
	frame, ok := txn.Unwrap().(*types.FrameTransaction)
	if !ok {
		return txn.GetEffectiveGasTip(baseFee), nil
	}
	if baseFee == nil {
		baseFee = new(uint256.Int)
	}
	if blobBaseFee == nil {
		blobBaseFee = new(uint256.Int)
	}
	_, blobCost, err := frame.Fees.RequiredCost(frame.GetGasLimit(), frame.GetBlobGas(), baseFee, blobBaseFee)
	if err != nil || gasUsed == 0 {
		return uint256.Int{}, err
	}
	// When MaxFee exceeds the amount collected at approval, that amount already
	// covers the full tip cap at the gas limit and at any lower gas usage.
	var perGas uint256.Int
	perGas.Sub(&frame.Fees.MaxFee, &blobCost)
	perGas.Div(&perGas, uint256.NewInt(gasUsed))
	if _, underflow := perGas.SubOverflow(&perGas, baseFee); underflow {
		return uint256.Int{}, types.ErrFrameFeeBudget
	}
	return u256.Min(perGas, frame.Fees.TipCap), nil
}

func nonFrameGasPrice(txn types.Transaction, baseFee *uint256.Int) uint256.Int {
	if baseFee == nil {
		return *txn.GetTipCap()
	}
	return u256.Add(*baseFee, txn.GetEffectiveGasTip(baseFee))
}

// ReceiptGasPrice returns the effective price in wei per gas. For frames, this
// is the EIP-8141 GASPRICE the EVM exposes: the base fee plus the priority fee
// reserved at the declared gas limit, divided by that limit and rounded down. It
// does not depend on gas used, so multiplying it by gas used can differ from
// the settled total returned by [GasFeePaid].
func ReceiptGasPrice(txn types.Transaction, baseFee, blobBaseFee *uint256.Int) *uint256.Int {
	frame, ok := txn.Unwrap().(*types.FrameTransaction)
	if !ok {
		price := nonFrameGasPrice(txn, baseFee)
		return &price
	}
	if baseFee == nil {
		baseFee = new(uint256.Int)
	}
	if blobBaseFee == nil {
		blobBaseFee = new(uint256.Int)
	}
	budget, err := frame.Fees.Budget(frame.GetGasLimit(), frame.GetBlobGas(), baseFee, blobBaseFee)
	if err != nil {
		log.Warn("cannot derive receipt gas price", "txHash", txn.Hash(), "err", err)
		return new(uint256.Int)
	}
	return &budget.GasPrice
}
