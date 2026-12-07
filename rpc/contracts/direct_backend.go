// Copyright 2025 The Erigon Authors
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

package contracts

import (
	"bytes"
	"context"
	"fmt"
	"math/big"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/event"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/abi/bind"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/jsonrpc"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

var _ bind.ContractBackend = DirectBackend{}

type DirectBackend struct {
	api jsonrpc.EthAPI
}

func NewDirectBackend(api jsonrpc.EthAPI) DirectBackend {
	return DirectBackend{
		api: api,
	}
}

func (b DirectBackend) CodeAt(ctx context.Context, account common.Address, blockNum *uint256.Int) ([]byte, error) {
	blockNrOrHash := BlockNumArg(blockNum)
	return streamedBytes(func(s *jsonstream.Stream) error { return b.api.GetCode(ctx, account, &blockNrOrHash, s) })
}

func (b DirectBackend) CallContract(ctx context.Context, callMsg bind.CallMsg, blockNum *uint256.Int) ([]byte, error) {
	blockNumberOrHash := BlockNumArg(blockNum)
	blockNumberOrHashRef := &blockNumberOrHash

	return streamedBytes(func(s *jsonstream.Stream) error {
		return b.api.Call(ctx, CallArgsFromCallMsg(callMsg), blockNumberOrHashRef, nil, nil, s)
	})
}

func (b DirectBackend) PendingCodeAt(ctx context.Context, account common.Address) ([]byte, error) {
	blockNrOrHash := PendingBlockNumArg()
	return streamedBytes(func(s *jsonstream.Stream) error { return b.api.GetCode(ctx, account, &blockNrOrHash, s) })
}

// streamedBytes decodes the hex value a streamed eth method writes.
func streamedBytes(write func(*jsonstream.Stream) error) ([]byte, error) {
	var buf bytes.Buffer
	s := jsonstream.New(&buf)
	if err := write(s); err != nil {
		return nil, err
	}
	if err := s.Flush(); err != nil {
		return nil, err
	}
	var b hexutil.Bytes
	err := b.UnmarshalJSON(buf.Bytes())
	return b, err
}

func (b DirectBackend) PendingNonceAt(ctx context.Context, account common.Address) (uint64, error) {
	blockNrOrHash := PendingBlockNumArg()
	count, err := b.api.GetTransactionCount(ctx, account, &blockNrOrHash)
	if err != nil {
		return 0, err
	}

	return uint64(*count), nil
}

func (b DirectBackend) NonceAt(ctx context.Context, account common.Address, blockNumber *big.Int) (uint64, error) {
	var blockRef rpc.BlockReference
	if blockNumber == nil {
		blockRef = rpc.LatestBlock
	} else {
		blockRef = rpc.BlockNumber(blockNumber.Int64()).AsBlockReference()
	}

	blockNrOrHash := rpc.BlockNumberOrHash(blockRef)
	count, err := b.api.GetTransactionCount(ctx, account, &blockNrOrHash)
	if err != nil {
		return 0, err
	}

	return uint64(*count), nil
}

func (b DirectBackend) SuggestGasPrice(ctx context.Context) (*big.Int, error) {
	price, err := b.api.GasPrice(ctx)
	if err != nil {
		return nil, err
	}

	return price.ToInt(), nil
}

func (b DirectBackend) EstimateGas(ctx context.Context, call bind.CallMsg) (uint64, error) {
	callArgs := CallArgsFromCallMsg(call)
	gas, err := b.api.EstimateGas(ctx, &callArgs, nil, nil, nil)
	if err != nil {
		return 0, err
	}

	return gas.Uint64(), nil
}

func (b DirectBackend) SendTransaction(ctx context.Context, txn types.Transaction) error {
	var buf bytes.Buffer
	err := txn.MarshalBinary(&buf)
	if err != nil {
		return err
	}

	_, err = b.api.SendRawTransaction(ctx, buf.Bytes())
	return err
}

func (b DirectBackend) FilterLogs(ctx context.Context, query bind.FilterQuery) ([]types.Log, error) {
	found, err := b.api.GetLogs(ctx, filters.FilterCriteria(query))
	if err != nil {
		return nil, err
	}
	rpcLogs := found.Logs

	res := make([]types.Log, len(rpcLogs))

	for i, log := range rpcLogs {
		res[i] = *log
	}

	return res, nil
}

func (b DirectBackend) SubscribeFilterLogs(ctx context.Context, query bind.FilterQuery, ch chan<- types.Log) (event.Subscription, error) {
	resc, closec := make(chan any), make(chan any)
	ctx = rpc.ContextWithNotifier(ctx, rpc.NewLocalNotifier("eth", resc, closec))
	_, err := b.api.Logs(ctx, filters.FilterCriteria(query))
	if err != nil {
		return nil, err
	}

	sub := event.NewSubscription(func(quit <-chan struct{}) error {
		for {
			select {
			case <-quit:
				close(closec)
				return nil
			case res := <-resc:
				log, ok := res.(*types.Log)
				if !ok {
					return fmt.Errorf("unexpected type %T in SubscribeFilterLogs", res)
				}

				ch <- *log
			}
		}
	})

	return sub, nil
}

func BlockNumArg(blockNum *uint256.Int) rpc.BlockNumberOrHash {
	var blockRef rpc.BlockReference
	if blockNum == nil {
		blockRef = rpc.LatestBlock
	} else {
		blockRef = rpc.AsBlockReference(blockNum)
	}

	return rpc.BlockNumberOrHash(blockRef)
}

func PendingBlockNumArg() rpc.BlockNumberOrHash {
	return rpc.BlockNumberOrHash(rpc.PendingBlock)
}

func CallArgsFromCallMsg(callMsg bind.CallMsg) ethapi.CallArgs {
	var emptyAddress common.Address
	var from *common.Address
	if callMsg.From != emptyAddress {
		from = &callMsg.From
	}

	var gas *hexutil.Uint64
	if callMsg.Gas != 0 {
		gas = (*hexutil.Uint64)(&callMsg.Gas)
	}

	gasPrice := (*hexutil.U256)(callMsg.GasPrice)
	feeCap := (*hexutil.U256)(callMsg.FeeCap)
	maxFeePerBlobGas := (*hexutil.U256)(callMsg.MaxFeePerBlobGas)
	value := (*hexutil.U256)(callMsg.Value)

	var data *hexutil.Bytes
	if callMsg.Data != nil {
		b := hexutil.Bytes(callMsg.Data)
		data = &b
	}

	var accessList *types.AccessList
	if callMsg.AccessList != nil {
		accessList = &callMsg.AccessList
	}

	return ethapi.CallArgs{
		From:             from,
		To:               callMsg.To,
		Gas:              gas,
		GasPrice:         gasPrice,
		MaxFeePerGas:     feeCap,
		MaxFeePerBlobGas: maxFeePerBlobGas,
		Value:            value,
		Data:             data,
		AccessList:       accessList,
	}
}
