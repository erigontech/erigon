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

	"google.golang.org/grpc"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// maxGetStorageSlots caps the total number of storage slots allowed across
// all addresses in a single eth_getStorageValues request.
const maxGetStorageSlots = 1024

// stateReaderAt resolves the selector and builds its state reader on one
// overlay-aware transaction, so the block a request resolves and the state it
// reads back cannot come from different overlay generations.
// The caller must defer tx.Rollback() on the returned tx.
func (api *BaseAPI) stateReaderAt(ctx context.Context, db kv.TemporalRoDB, blockNrOrHash rpc.BlockNumberOrHash) (kv.TemporalTx, state.StateReader, error) {
	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, db)
	if err != nil {
		return nil, nil, err
	}
	ok := false
	defer kv.RollbackUnless(&ok, tx)

	blockNumber, _, latest, err := rpchelper.ResolveExecutedBlock(ctx, true, blockNrOrHash, tx, api._blockReader)
	if err != nil {
		return nil, nil, err
	}

	// The latest executed block is read from the current domains, never from history.
	if !latest {
		if err := api.checkPruneState(ctx, tx, blockNumber); err != nil {
			return nil, nil, err
		}
	}

	reader, err := rpchelper.CreateStateReaderFromBlockNumber(ctx, tx, blockNumber, latest, -1, api.stateCache, api._txNumReader)
	if err != nil {
		return nil, nil, err
	}
	ok = true
	return tx, reader, nil
}

// GetBalance implements eth_getBalance. Returns the balance of an account for a given address.
func (api *APIImpl) GetBalance(ctx context.Context, address common.Address, blockNrOrHashArg *rpc.BlockNumberOrHash) (*hexutil.U256, error) {
	blockNrOrHash := blockOrLatest(blockNrOrHashArg)
	tx, reader, err := api.stateReaderAt(ctx, api.db, blockNrOrHash)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	acc, err := reader.ReadAccountByPlainAddr(address)
	if err != nil {
		return nil, fmt.Errorf("cant get a balance for account %x: %w", address.String(), err)
	}
	if acc == nil {
		// Special case - non-existent account is assumed to have zero balance
		return new(hexutil.U256), nil
	}

	return (*hexutil.U256)(&acc.Balance), nil
}

// GetTransactionCount implements eth_getTransactionCount. Returns the number of transactions sent from an address (the nonce).
func (api *APIImpl) GetTransactionCount(ctx context.Context, address common.Address, blockNrOrHashArg *rpc.BlockNumberOrHash) (*hexutil.Uint64, error) {
	blockNrOrHash := blockOrLatest(blockNrOrHashArg)
	if blockNrOrHash.IsPending() {
		reply, err := api.txPool.Nonce(ctx, &txpoolproto.NonceRequest{
			Address: gointerfaces.ConvertAddressToH160(address),
		}, &grpc.EmptyCallOption{})
		if err != nil {
			return nil, err
		}
		if reply.Found {
			reply.Nonce++
			return (*hexutil.Uint64)(&reply.Nonce), nil
		}
		// txpool doesn't know about this address yet: fall through to DB lookup
	}
	tx, reader, err := api.stateReaderAt(ctx, api.db, blockNrOrHash)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	nonce := hexutil.Uint64(0)
	acc, err := reader.ReadAccountByPlainAddr(address)
	if acc == nil || err != nil {
		return &nonce, err
	}
	return (*hexutil.Uint64)(&acc.Nonce), err
}

// GetCode implements eth_getCode. Returns the byte code at a given address (if it's a smart contract).
func (api *APIImpl) GetCode(ctx context.Context, address common.Address, blockNrOrHashArg *rpc.BlockNumberOrHash, stream *jsonstream.Stream) error {
	return api.code(ctx, address, blockNrOrHashArg, stream.WriteHex)
}

// CodeBytes is eth_getCode for Go callers: it returns a copy of the code.
func CodeBytes(api *APIImpl, ctx context.Context, address common.Address, blockNrOrHash *rpc.BlockNumberOrHash) (code []byte, err error) {
	err = api.code(ctx, address, blockNrOrHash, func(b []byte) { code = bytes.Clone(b) })
	return code, err
}

// code passes the code to use before the read tx ends: it may reference tx-scoped mmap memory.
func (api *APIImpl) code(ctx context.Context, address common.Address, blockNrOrHashArg *rpc.BlockNumberOrHash, use func([]byte)) error {
	blockNrOrHash := blockOrLatest(blockNrOrHashArg)
	tx, reader, err := api.stateReaderAt(ctx, api.db, blockNrOrHash)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	addr := accounts.InternAddress(address)
	acc, err := reader.ReadAccountData(addr)
	if err != nil {
		return err
	}
	if acc == nil || acc.IsEmptyCodeHash() {
		use(nil)
		return nil
	}
	res, err := reader.ReadAccountCode(addr)
	if err != nil {
		return err
	}
	use(res)
	return nil
}

// GetStorageValues implements eth_getStorageValues. Returns the values of multiple
// storage slots for multiple accounts in a single request.
func (api *APIImpl) GetStorageValues(ctx context.Context, requests map[common.Address][]StorageKey, blockNrOrHashArg *rpc.BlockNumberOrHash) (StorageValues, error) {
	blockNrOrHash := blockOrLatest(blockNrOrHashArg)
	var totalSlots int

	for _, keys := range requests {
		totalSlots += len(keys)
		if totalSlots > maxGetStorageSlots {
			return nil, clientLimitExceededError(fmt.Sprintf("too many slots (max %d)", maxGetStorageSlots))
		}
	}
	if totalSlots == 0 {
		return nil, &rpc.InvalidParamsError{Message: "empty request"}
	}

	tx, reader, err := api.stateReaderAt(ctx, api.db, blockNrOrHash)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	result := make(map[common.Address][]hexutil.Bytes, len(requests))
	for addr, keys := range requests {
		vals := make([]hexutil.Bytes, len(keys))
		address := accounts.InternAddress(addr)
		for i, key := range keys {
			slot, err := decodeStorageKey(string(key))
			if err != nil {
				return nil, err
			}
			res, _, err := reader.ReadAccountStorage(address, accounts.InternKey(slot))
			if err != nil {
				return nil, err
			}

			vals[i] = res.PaddedBytes(32)
		}
		result[addr] = vals
	}

	return result, nil
}

// StorageKey is an eth_getStorageValues key: a JSON string, checked as a hex slot by decodeStorageKey.
type StorageKey string

// UnmarshalJSON rejects null and every other non-string, which would otherwise read as slot zero.
func (k *StorageKey) UnmarshalJSON(input []byte) error {
	if len(input) == 0 || input[0] != '"' {
		return errors.New("storage key must be a hex string")
	}
	var s string
	if err := json.Unmarshal(input, &s); err != nil {
		return err
	}
	*k = StorageKey(s)
	return nil
}

// decodeStorageKey parses a storage slot of at most 32 bytes, left-padded to a full word.
func decodeStorageKey(key string) (common.Hash, error) {
	keyBytes, err := hexutil.FromHexWithValidation(key)
	if err != nil {
		return common.Hash{}, &rpc.InvalidParamsError{Message: "unable to decode storage key: " + hexutil.ErrHexStringInvalid.Error()}
	}
	if len(keyBytes) > 32 {
		return common.Hash{}, &rpc.InvalidParamsError{Message: hexutil.ErrTooBigHexString.Error()}
	}
	return common.BytesToHash(keyBytes), nil
}

// GetStorageAt implements eth_getStorageAt. Returns the value from a storage position at a given address.
func (api *APIImpl) GetStorageAt(ctx context.Context, address common.Address, index string, blockNrOrHashArg *rpc.BlockNumberOrHash) (common.Hash, error) {
	blockNrOrHash := blockOrLatest(blockNrOrHashArg)
	// Validation for index i.e. storage slot is non-standard: it can be interpreted as QUANTITY (stricter) or as DATA (like Hive tests do).
	// Waiting for a spec, we choose the latter because it's more general, but we check that the length is not greater than 64 hex-digits.
	indexHash, err := decodeStorageKey(index)
	if err != nil {
		return common.Hash{}, err
	}
	tx, reader, err := api.stateReaderAt(ctx, api.db, blockNrOrHash)
	if err != nil {
		return common.Hash{}, err
	}
	defer tx.Rollback()

	exists, err := reader.HasAccount(address)
	if !exists || err != nil {
		return common.Hash{}, err
	}

	location := accounts.InternKey(indexHash)
	res, _, err := reader.ReadAccountStorage(accounts.InternAddress(address), location)
	if err != nil {
		return common.Hash{}, err
	}
	return res.Bytes32(), nil
}

// Exist returns whether an account for a given address exists in the database.
func (api *APIImpl) Exist(ctx context.Context, address common.Address, blockNrOrHash rpc.BlockNumberOrHash) (bool, error) {
	tx, reader, err := api.stateReaderAt(ctx, api.db, blockNrOrHash)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	return reader.HasAccount(address)
}
