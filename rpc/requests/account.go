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

package requests

import (
	"context"
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
)

type DebugAccountAt struct {
	CommonResponse
	Result AccountResult `json:"result"`
}

// AccountResult is the result struct for GetProof
type AccountResult struct {
	Address      common.Address  `json:"address"`
	AccountProof []string        `json:"accountProof"`
	Balance      *hexutil.U256   `json:"balance"`
	CodeHash     common.Hash     `json:"codeHash"`
	Code         hexutil.Bytes   `json:"code"`
	Nonce        hexutil.Uint64  `json:"nonce"`
	StorageHash  common.Hash     `json:"storageHash"`
	StorageProof []StorageResult `json:"storageProof"`
}

type StorageResult struct {
	Key   string        `json:"key"`
	Value *hexutil.U256 `json:"value"`
	Proof []string      `json:"proof"`
}

func (reqGen *requestGenerator) GetCode(address common.Address, blockRef rpc.BlockReference) (hexutil.Bytes, error) {
	var result hexutil.Bytes

	if err := reqGen.rpcCall(context.Background(), &result, Methods.ETHGetCode, address, blockRef); err != nil {
		return nil, err
	}

	return result, nil
}

func (reqGen *requestGenerator) GetBalance(address common.Address, blockRef rpc.BlockReference) (*uint256.Int, error) {
	var result hexutil.U256

	if err := reqGen.rpcCall(context.Background(), &result, Methods.ETHGetBalance, address, blockRef); err != nil {
		return nil, err
	}

	return (*uint256.Int)(&result), nil
}

func (reqGen *requestGenerator) GetProof(ctx context.Context, address common.Address, storageKeys []common.Hash, blockRef rpc.BlockReference) (*accounts.AccProofResult, error) {
	keys := make([]hexutil.Bytes, len(storageKeys))
	for i := range storageKeys {
		keys[i] = storageKeys[i][:]
	}
	var result accounts.AccProofResult
	if err := reqGen.rpcCall(ctx, &result, Methods.ETHGetProof, address, keys, blockRef); err != nil {
		return nil, err
	}
	return &result, nil
}

func (reqGen *requestGenerator) GetTransactionCount(address common.Address, blockRef rpc.BlockReference) (*uint256.Int, error) {
	var result hexutil.U256

	if err := reqGen.rpcCall(context.Background(), &result, Methods.ETHGetTransactionCount, address, blockRef); err != nil {
		return nil, err
	}

	return (*uint256.Int)(&result), nil
}

func (reqGen *requestGenerator) DebugAccountAt(blockHash common.Hash, txIndex uint64, account common.Address) (*AccountResult, error) {
	var b DebugAccountAt

	method, body := reqGen.debugAccountAt(blockHash, txIndex, account)
	if res := reqGen.rpcCallJSON(method, body, &b); res.Err != nil {
		return nil, fmt.Errorf("failed to get account: %w", res.Err)
	}

	if b.Error != nil {
		return nil, fmt.Errorf("failed to get account: rpc failed: %w", error(b.Error))
	}

	return &b.Result, nil
}

func (reqGen *requestGenerator) debugAccountAt(blockHash common.Hash, txIndex uint64, account common.Address) (RPCMethod, string) {
	const template = `{"jsonrpc":"2.0","method":%q,"params":["0x%x",%d, "0x%x"],"id":%d}`
	return Methods.DebugAccountAt, fmt.Sprintf(template, Methods.DebugAccountAt, blockHash, txIndex, account, reqGen.reqID)
}
