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

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment/trie"
	witnesstypes "github.com/erigontech/erigon/execution/commitment/witness"
	"github.com/erigontech/erigon/execution/commitment/witness/opstream"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing/tracers/logger"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/rpc"
	ethapi2 "github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/rpc/transactions"
)

var (
	latestNumOrHash             = rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)
	latestExecutedNumOrHash     = rpc.BlockNumberOrHashWithNumber(rpc.LatestExecutedBlockNumber)
	errPendingStateNotSupported = errors.New("pending state is not supported")
)

func rejectPendingState(blockNrOrHash rpc.BlockNumberOrHash) error {
	if blockNrOrHash.IsPending() {
		return errPendingStateNotSupported
	}
	return nil
}

// requireBlockSelector rejects a block selector that carries neither a number nor a
// hash. Used by the methods whose selector is mandatory, so it has no default to
// fall back on.
func requireBlockSelector(blockNrOrHash rpc.BlockNumberOrHash) error {
	if blockNrOrHash.BlockNumber == nil && blockNrOrHash.BlockHash == nil {
		return &rpc.InvalidParamsError{Message: "block selector must carry a blockNumber or a blockHash"}
	}
	return nil
}

// blockOrLatest resolves an optional block selector, defaulting to the latest block
// when the caller omitted the parameter (nil). Used by the state-reading methods
// whose Block parameter is optional per execution-apis (default 'latest').
func blockOrLatest(blockNrOrHash *rpc.BlockNumberOrHash) rpc.BlockNumberOrHash {
	if blockNrOrHash != nil {
		return *blockNrOrHash
	}
	return latestNumOrHash
}

const (
	// estimateGasErrorRatio is the amount of overestimation eth_estimateGas is
	// allowed to produce in order to speed up calculations.
	estimateGasErrorRatio = 0.015

	// maxGetProofKeys is the maximum number of storage keys allowed in a single eth_getProof request.
	maxGetProofKeys = 1024
)

// Call implements eth_call. Executes a new message call immediately without creating a transaction on the block chain.
func (api *APIImpl) Call(ctx context.Context, args ethapi2.CallArgs, requestedBlock *rpc.BlockNumberOrHash, stateOverrides *ethapi2.StateOverrides, blockOverrides *ethapi2.BlockOverrides, stream *jsonstream.Stream) error {
	return wrapPrunedHistory(api.call(ctx, args, requestedBlock, stateOverrides, blockOverrides, stream.WriteHex))
}

// CallBytes is eth_call for Go callers: it returns a copy of the return data.
func CallBytes(api *APIImpl, ctx context.Context, args ethapi2.CallArgs, blockNrOrHash *rpc.BlockNumberOrHash) (ret []byte, err error) {
	err = api.call(ctx, args, blockNrOrHash, nil, nil, func(b []byte) { ret = bytes.Clone(b) })
	return ret, err
}

// call passes the return data to use before the pooled call state is released.
func (api *APIImpl) call(ctx context.Context, args ethapi2.CallArgs, requestedBlock *rpc.BlockNumberOrHash, stateOverrides *ethapi2.StateOverrides, blockOverrides *ethapi2.BlockOverrides, use func([]byte)) error {
	blockNrOrHash := blockOrLatest(requestedBlock)
	if err := rejectPendingState(blockNrOrHash); err != nil {
		return err
	}

	tx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return err
	}
	if err := ethapi2.CheckChainID(args.ChainID, chainConfig.ChainID); err != nil {
		return err
	}
	engine := api.engine()

	header, isLatest, err := api.canonicalHeaderByNumberOrHash(ctx, tx, blockNrOrHash)
	if err != nil {
		return err
	}
	if header == nil {
		return fmt.Errorf("header not found")
	}

	err = api.BaseAPI.checkPruneState(ctx, tx, header.Number.Uint64())
	if err != nil {
		return err
	}

	stateReader, err := rpchelper.CreateStateReaderFromBlockNumber(ctx, tx, header.Number.Uint64(), isLatest, -1, api.stateCache, api._txNumReader)
	if err != nil {
		return err
	}

	result, release, err := transactions.DoCall(ctx, engine, args, tx, header, stateOverrides, blockOverrides, api.GasCap, chainConfig, stateReader, api.viewReader(), api.evmCallTimeout)
	if err != nil {
		return err
	}
	defer release()

	if len(result.ReturnData) > api.ReturnDataLimit {
		return fmt.Errorf("call returned result on length %d exceeding --rpc.returndata.limit %d", len(result.ReturnData), api.ReturnDataLimit)
	}

	if errors.Is(result.Err, vm.ErrExecutionReverted) {
		return ethapi2.NewRevertError(result)
	}

	if result.Err != nil {
		return result.Err
	}
	use(result.ReturnData)
	return nil
}

// EstimateGas implements eth_estimateGas. Returns an estimate of how much gas is necessary to allow the transaction to complete. The transaction will not be added to the blockchain.
func (api *APIImpl) EstimateGas(ctx context.Context, argsOrNil *ethapi2.CallArgs, blockNrOrHash *rpc.BlockNumberOrHash, stateOverrides *ethapi2.StateOverrides, blockOverrides *ethapi2.BlockOverrides) (_ hexutil.Uint64, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	var args ethapi2.CallArgs
	// if we actually get CallArgs here, we use them
	if argsOrNil != nil {
		args = *argsOrNil
	}

	dbtx, err := api.filters.BeginTemporalRoWithOverlay(ctx, api.db)
	if err != nil {
		return 0, err
	}
	defer dbtx.Rollback()

	// Use latest block by default
	if blockNrOrHash == nil {
		blockNrOrHash = &latestNumOrHash
	}
	// The pending block is a proposal with no executed state behind it, so
	// estimate at the latest executed block instead.
	if blockNrOrHash.IsPending() {
		blockNrOrHash = &latestExecutedNumOrHash
	}

	chainConfig, err := api.chainConfig(ctx, dbtx)
	if err != nil {
		return 0, err
	}
	if err := ethapi2.CheckChainID(args.ChainID, chainConfig.ChainID); err != nil {
		return 0, err
	}
	engine := api.engine()

	header, isLatest, err := api.canonicalHeaderByNumberOrHash(ctx, dbtx, *blockNrOrHash)
	if err != nil {
		return 0, err
	}
	if header == nil {
		return 0, fmt.Errorf("could not find the header %s in cache or db", blockNrOrHash.String())
	}

	// Use overridden header for fork-detection and gas ceiling; keep original for
	// DB lookups (state reader, prune history) which must reference the on-chain block.
	effectiveHeader := blockOverrides.OverrideHeader(header)

	blockNum := header.Number

	err = api.BaseAPI.checkPruneState(ctx, dbtx, blockNum.Uint64())
	if err != nil {
		return 0, err
	}

	stateReader, err := rpchelper.CreateStateReaderFromBlockNumber(ctx, dbtx, blockNum.Uint64(), isLatest, -1, api.stateCache, api._txNumReader)
	if err != nil {
		return 0, err
	}

	// Binary search the gas requirement, as it may be higher than the amount used
	var (
		lo uint64
		hi uint64
	)
	// Use zero address if sender unspecified.
	if args.From == nil {
		args.From = new(common.Address)
	}

	// Determine the highest gas limit can be used during the estimation.
	if args.Gas != nil && uint64(*args.Gas) >= mdgas.MinTxGas(chainConfig.IsAmsterdam(effectiveHeader.Time)) {
		hi = uint64(*args.Gas)
	} else {
		// Retrieve the block to act as the gas ceiling
		hi = effectiveHeader.GasLimit
	}
	if hi > params.MaxTxnGasLimit && chainConfig.IsOsaka(effectiveHeader.Time) && !chainConfig.IsAmsterdam(effectiveHeader.Time) {
		// Cap the maximum gas allowance according to EIP-7825 if Osaka (but not Amsterdam).
		// In Amsterdam (EIP-8037), transactions can provide state gas via a total gas limit > MaxTxnGasLimit.
		hi = params.MaxTxnGasLimit
	}

	var feeCap uint256.Int
	switch {
	case args.GasPrice != nil && (args.MaxFeePerGas != nil || args.MaxPriorityFeePerGas != nil):
		return 0, errors.New("both gasPrice and (maxFeePerGas or maxPriorityFeePerGas) specified")
	case args.GasPrice != nil:
		feeCap = uint256.Int(*args.GasPrice)
	case args.MaxFeePerGas != nil:
		feeCap = uint256.Int(*args.MaxFeePerGas)
	}

	caller, err := transactions.NewReusableCaller(ctx, engine, stateReader, stateOverrides, blockOverrides, effectiveHeader, args, api.GasCap, dbtx, api.viewReader(), chainConfig, api.evmCallTimeout)
	if err != nil {
		return 0, err
	}
	defer caller.Close()

	msg := caller.Message()
	plainTransfer := len(msg.Data()) == 0 && !msg.To().IsNil() && len(msg.Authorizations()) == 0

	var initialState *state.TransactionState
	if !feeCap.IsZero() || plainTransfer {
		initialState, _, err = caller.InitialState()
		if err != nil {
			return 0, err
		}
	}

	// Recap the highest gas limit with account's available balance.
	if !feeCap.IsZero() {
		balance, err := initialState.GetBalance(accounts.InternAddress(*args.From)) // from can't be nil
		if err != nil {
			return 0, err
		}
		available := balance
		if !msg.Value().Lt(&available) {
			return 0, errors.New("insufficient funds for transfer")
		}
		available.Sub(&available, msg.Value())

		if blobGas := msg.BlobGas(); blobGas > 0 && chainConfig.IsCancun(effectiveHeader.Time) {
			blobFee, overflow := new(uint256.Int).MulOverflow(msg.MaxFeePerBlobGas(), uint256.NewInt(blobGas))
			if overflow || !blobFee.Lt(&available) {
				return 0, protocol.ErrInsufficientFunds
			}
			available.Sub(&available, blobFee)
		}

		allowance := new(uint256.Int).Div(&available, &feeCap)

		// If the allowance is larger than maximum uint64, skip checking
		if allowance.IsUint64() && hi > allowance.Uint64() {
			transfer := args.Value
			if transfer == nil {
				transfer = new(hexutil.U256)
			}
			log.Warn("Gas estimation capped by limited funds", "original", hi, "balance", &balance,
				"sent", (*uint256.Int)(transfer), "maxFeePerGas", &feeCap, "fundable", allowance)
			hi = allowance.Uint64()
		}
	}

	// Recap the highest gas allowance with specified gascap.
	if hi > api.GasCap {
		log.Warn("Caller gas above allowance, capping", "requested", hi, "cap", api.GasCap)
		hi = api.GasCap
	}

	if plainTransfer {
		codeSize, err := initialState.GetCodeSize(accounts.InternAddress(*args.To))
		if err != nil {
			return 0, fmt.Errorf("get code size for %x: %w", *args.To, err)
		}
		// A transfer to a codeless recipient has a fixed, gas-independent cost, so a
		// single trial at the ceiling yields the exact estimate: return its actual gas
		// used rather than a hardcoded TxGas. This stays correct across forks,
		// including EIP-2780's re-priced transfers (self=12000, zero-value=15000,
		// account creation adds NEW_ACCOUNT state gas).
		if codeSize == 0 {
			failed, result, err := doCall(ctx, caller, hi, engine)
			if err == nil && !failed {
				return hexutil.Uint64(result.ReceiptGasUsed), nil
			}
		}
	}

	// We first execute the transaction at the highest allowable gas limit, since if this fails we
	// can return error immediately.
	failed, result, err := doCall(ctx, caller, hi, engine)
	if err != nil {
		return 0, err
	}
	if failed {
		if result != nil && !errors.Is(result.Err, vm.ErrOutOfGas) {
			if errors.Is(result.Err, vm.ErrExecutionReverted) {
				return 0, ethapi2.NewRevertError(result)
			}
			return 0, result.Err
		}
		// Otherwise, the specified gas cap is too low
		return 0, fmt.Errorf("gas required exceeds allowance (%d)", hi)
	}

	// above lower-bounds the gas limit required for it to succeed. One exception
	// is those that explicitly check gas remaining in order to execute within a
	// given limit, but we probably don't want to return the lowest possible gas
	// limit for these cases anyway.
	lo = result.ReceiptGasUsed - 1

	// There's a high probability that the transaction will successfully
	// execute using the 'usedGas' from the first execution as the gasLimit.
	// We explicitly check this value and use it as the upper bound for the
	// binary search.
	optimisticGasLimit := (result.MaxGasUsed + params.CallStipend) * 64 / 63
	if optimisticGasLimit < hi {
		failed, _, err := doCall(ctx, caller, optimisticGasLimit, engine)
		if err != nil {
			return 0, err
		}
		if failed {
			lo = optimisticGasLimit
		} else {
			hi = optimisticGasLimit
		}
	}

	// Binary search for the smallest gas limit that allows the tx to execute successfully.
	for lo+1 < hi {
		if float64(hi-lo)/float64(hi) < estimateGasErrorRatio {
			break
		}
		mid := min((hi+lo)/2,
			// Most txs don't need much higher gas limit than their gas used, and most txs don't
			// require near the full block limit of gas, so the selection of where to bisect the
			// range here is skewed to favor the low side.
			lo*2)
		failed, _, err := doCall(ctx, caller, mid, engine)
		// If the error is not nil(consensus error), it means the provided message
		// call or transaction will never be accepted no matter how much gas it is
		// assigned. Return the error directly, don't struggle any more.
		if err != nil {
			return 0, err
		}
		if failed {
			lo = mid
		} else {
			hi = mid
		}
	}
	return hexutil.Uint64(hi), nil
}

// execute is a helper that executes the transaction under a given gas limit and
// returns true if the transaction fails for a reason that might be related to
// not enough gas. A non-nil error means execution failed due to reasons unrelated
// to the gas limit.
func doCall(ctx context.Context, caller *transactions.ReusableCaller, gasLimit uint64, engine rules.EngineReader) (bool, *evmtypes.ExecutionResult, error) {
	result, err := caller.DoCallWithNewGas(ctx, gasLimit, engine)
	if err != nil {
		if errors.Is(err, protocol.ErrIntrinsicGas) {
			return true, nil, nil // Special case, raise gas limit
		}

		if errors.Is(err, protocol.ErrGasLimitTooHigh) {
			return true, nil, nil // Special case, lower gas limit
		}
		return true, nil, err
	}
	failed := result.Failed()
	return failed, result, nil
}

type StorageKeysInfo struct {
	Hash      common.Hash
	KeyLength int
}

func (s StorageKeysInfo) EncodeKey() string {
	if s.KeyLength == 32 {
		return hexutil.Encode(s.Hash[:])
	}
	u := s.Hash.U256()
	return u.Hex()
}

// StorageKeys are the storage keys of an eth_getProof or eth_getStorageValues request. The spec
// allows up to 64 hex digits, so unlike hexutil.Bytes an odd-length key such as 0x1 is accepted
// and read as 0x01, and a key of more than 32 bytes is rejected.
type StorageKeys []hexutil.Bytes

// UnmarshalJSON implements json.Unmarshaler.
func (k *StorageKeys) UnmarshalJSON(input []byte) error {
	var raw []json.RawMessage
	if err := json.Unmarshal(input, &raw); err != nil {
		return err
	}
	keys := make(StorageKeys, len(raw))
	for i, key := range raw {
		// Pad an odd number of digits on the left, so "0x1" reads as "0x01".
		if len(key) >= 4 && key[0] == '"' && hexutil.Has0xPrefix(string(key[1:3])) && len(key)%2 == 1 {
			key = append([]byte(`"0x0`), key[3:]...)
		}
		if err := keys[i].UnmarshalJSON(key); err != nil {
			return err
		}
		// Hash.SetBytes keeps only the trailing 32 bytes, so an over-long key would silently
		// be read as a different slot.
		if len(keys[i]) > length.Hash {
			return fmt.Errorf("storage key too long (max %d bytes, got %d)", length.Hash, len(keys[i]))
		}
	}
	*k = keys
	return nil
}

// GetProof implements eth_getProof; historical blocks are supported as far back as the commitment history allows.
func (api *APIImpl) GetProof(ctx context.Context, address common.Address, storageKeys StorageKeys, blockNrOrHashArg *rpc.BlockNumberOrHash) (*accounts.AccProofResult, error) {
	proof, _, err := api.proofAt(ctx, address, storageKeys, blockNrOrHashArg)
	return proof, err
}

// proofAt builds the proof of eth_getProof and reports whether the account is in the state trie.
func (api *APIImpl) proofAt(ctx context.Context, address common.Address, storageKeys StorageKeys, blockNrOrHashArg *rpc.BlockNumberOrHash) (*accounts.AccProofResult, bool, error) {
	blockNrOrHash := blockOrLatest(blockNrOrHashArg)
	if len(storageKeys) > maxGetProofKeys {
		return nil, false, &rpc.CustomError{
			Message: fmt.Sprintf("too many storage keys requested (max %d, got %d)", maxGetProofKeys, len(storageKeys)),
			Code:    rpc.ErrCodeInvalidParams,
		}
	}
	if err := rejectPendingState(blockNrOrHash); err != nil {
		return nil, false, err
	}

	roTx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, false, err
	}
	defer roTx.Rollback()

	blockNumber, _, isLatest, err := rpchelper.ResolveExecutedBlock(ctx, true, blockNrOrHash, roTx, api._blockReader)
	if err != nil {
		return nil, false, err
	}

	err = api.BaseAPI.checkPruneState(ctx, roTx, blockNumber)
	if err != nil {
		return nil, false, wrapPrunedHistory(err)
	}

	storageKeysConverted := make([]StorageKeysInfo, len(storageKeys))
	for i, s := range storageKeys {
		storageKeysConverted[i].Hash.SetBytes(s)
		storageKeysConverted[i].KeyLength = len(s)
	}
	proof, exists, err := api.getProof(ctx, roTx, address, storageKeysConverted, blockNumber, isLatest, api.logger)
	if err != nil {
		return nil, false, wrapPrunedHistory(err)
	}
	return proof, exists, nil
}

// Account is eth_getAccount's answer.
type Account struct {
	Balance     hexutil.U256   `json:"balance"`
	Nonce       hexutil.Uint64 `json:"nonce"`
	CodeHash    common.Hash    `json:"codeHash"`
	StorageRoot common.Hash    `json:"storageRoot"`
}

// GetAccount implements eth_getAccount. Returns the account at a given address, or nil if it does not exist. The storage
// root is only in the state trie, so it reads the account as eth_getProof does, with the same block limits.
func (api *APIImpl) GetAccount(ctx context.Context, address common.Address, blockNrOrHashArg *rpc.BlockNumberOrHash) (*Account, error) {
	proof, exists, err := api.proofAt(ctx, address, nil, blockNrOrHashArg)
	if err != nil || !exists {
		return nil, err
	}
	return &Account{Balance: *proof.Balance, Nonce: proof.Nonce, CodeHash: proof.CodeHash, StorageRoot: proof.StorageHash}, nil
}

func (api *APIImpl) getProof(ctx context.Context, roTx kv.TemporalTx, address common.Address, storageKeys []StorageKeysInfo, blockNumber uint64, isLatest bool, logger log.Logger) (*accounts.AccProofResult, bool, error) {
	// get the root hash from header to validate proofs along the way
	header, err := api._blockReader.HeaderByNumber(ctx, roTx, blockNumber)
	if err != nil {
		return nil, false, err
	}
	if header == nil {
		return nil, false, fmt.Errorf("header not found for block %d", blockNumber)
	}
	chainConfig, err := api.chainConfig(ctx, roTx)
	if err != nil {
		return nil, false, err
	}
	if chainConfig.IsBinaryTrie(header.Time) {
		return nil, false, execctx.ErrBinCommitmentUnsupported
	}

	if !isLatest {
		roTx = commitmentReconstructionView(roTx)
	}
	domains, err := execctx.NewSharedDomains(ctx, roTx, logger, execctx.WithoutDeferredBranchUpdates(), execctx.WithoutSharedBranchCache(), execctx.WithHexCommitmentOnly())
	if err != nil {
		return nil, false, err
	}
	defer domains.Close()
	sdCtx := domains.GetCommitmentContext()

	if !isLatest {
		commitmentHistory, err := api.commitmentHistoryEnabled(roTx)
		if err != nil {
			return nil, false, err
		}
		if !commitmentHistory {
			return nil, false, fmt.Errorf("%w: an earlier block requires commitment history, which this node does not keep: sync the node with --prune.include-commitment-history", state.ErrPruned)
		}
		// Get first txnum of blockNumber+1 to ensure that correct state root will be restored as of blockNumber has been executed
		lastTxnInBlock, err := api._txNumReader.Min(ctx, roTx, blockNumber+1)
		if err != nil {
			return nil, false, err
		}
		commitmentStartingTxNum, err := roTx.Debug().HistoryStartFrom(kv.CommitmentDomain)
		if err != nil {
			return nil, false, err
		}
		if lastTxnInBlock < commitmentStartingTxNum {
			return nil, false, fmt.Errorf("%w: commitment start: %d, last tx: %d", state.ErrPruned, commitmentStartingTxNum, lastTxnInBlock)
		}

		sdCtx.SetHistoryStateReader(roTx, lastTxnInBlock)
		_, seekBlockNum, err := domains.SeekCommitment(context.Background(), roTx)
		if err != nil {
			return nil, false, err
		}
		if seekBlockNum != blockNumber {
			return nil, false, fmt.Errorf("%w: commitment trie for block %d is at block %d", state.ErrPruned, blockNumber, seekBlockNum)
		}
	}

	sdCtx.TouchKey(kv.AccountsDomain, string(address[:]), nil)
	for _, storageKey := range storageKeys {
		sdCtx.TouchKey(kv.StorageDomain, string(address[:])+string(storageKey.Hash[:]), nil)
	}

	nodes, root, err := sdCtx.WitnessNodesByHash(ctx)
	if err != nil {
		return nil, false, err
	}
	if !bytes.Equal(root, header.Root[:]) {
		return nil, false, fmt.Errorf("witness root %x does not match header root %x", root, header.Root[:])
	}
	// set initial response fields
	proof := &accounts.AccProofResult{
		Address:      address,
		Balance:      new(hexutil.U256),
		Nonce:        hexutil.Uint64(0),
		CodeHash:     common.Hash{},
		StorageHash:  common.Hash{},
		StorageProof: make([]accounts.StorProofResult, len(storageKeys)),
	}

	accountProof, accountRLP, err := witnesstypes.ProofFromNodes(nodes, root, crypto.Keccak256(address[:]))
	if err != nil {
		return nil, false, err
	}
	proof.AccountProof = toHexBytes(accountProof)
	var acc accounts.Account
	if accountRLP != nil {
		if err := acc.DecodeForHashing(accountRLP); err != nil {
			return nil, false, fmt.Errorf("decode account %x from its proof: %w", address, err)
		}
		proof.Balance = (*hexutil.U256)(new(uint256.Int).Set(&acc.Balance))
		proof.Nonce = hexutil.Uint64(acc.Nonce)
		proof.CodeHash = acc.CodeHash.Value()
		proof.StorageHash = acc.Root
	}
	if accountRLP == nil || acc.Root == empty.RootHash {
		for i, storageKey := range storageKeys {
			proof.StorageProof[i] = accounts.StorProofResult{
				Key:   storageKey.EncodeKey(),
				Value: new(hexutil.U256),
				Proof: []hexutil.Bytes{},
			}
		}
		return proof, accountRLP != nil, assertProofVerifies(header.Root, proof)
	}

	// get storage key proofs
	for i, storageKey := range storageKeys {
		// Stop early if the RPC request was canceled while proofs are being built.
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		proof.StorageProof[i].Key = storageKey.EncodeKey()
		storageProof, leaf, err := witnesstypes.ProofFromNodes(nodes, acc.Root[:], crypto.Keccak256(storageKey.Hash[:]))
		if err != nil {
			return nil, false, err
		}
		value := new(uint256.Int)
		if leaf != nil {
			b, _, err := rlp.SplitString(leaf)
			if err != nil {
				return nil, false, fmt.Errorf("decode storage %x of %x from its proof: %w", storageKey.Hash, address, err)
			}
			value.SetBytes(b)
		}
		proof.StorageProof[i].Value = (*hexutil.U256)(value)

		// 0x80 represents RLP encoding of an empty proof slice
		proof.StorageProof[i].Proof = []hexutil.Bytes{[]byte{0x80}}
		if len(storageProof) != 0 {
			proof.StorageProof[i].Proof = toHexBytes(storageProof)
		}
	}
	return proof, true, assertProofVerifies(header.Root, proof)
}

// assertProofVerifies runs only under ERIGON_ASSERT: a serving node relies on the root check.
func assertProofVerifies(stateRoot common.Hash, proof *accounts.AccProofResult) error {
	if !dbg.AssertEnabled {
		return nil
	}
	if err := trie.VerifyAccountProof(stateRoot, proof); err != nil {
		return fmt.Errorf("internal error: failed to verify account proof for generated proof : %w", err)
	}
	for _, storageProof := range proof.StorageProof {
		if err := trie.VerifyStorageProof(proof.StorageHash, storageProof); err != nil {
			return fmt.Errorf("internal error: failed to verify storage proof for key=%x , proof=%+v : %w", storageProof.Key, proof, err)
		}
	}
	return nil
}

func toHexBytes(in [][]byte) []hexutil.Bytes {
	out := make([]hexutil.Bytes, len(in))
	for i, b := range in {
		out[i] = b
	}
	return out
}

func (api *APIImpl) GetWitness(ctx context.Context, blockNrOrHash rpc.BlockNumberOrHash) (hexutil.Bytes, error) {
	witness, err := api.getWitness(ctx, api.db, blockNrOrHash, 0, true, api.logger)
	return witness, wrapPrunedHistory(err)
}

func (api *APIImpl) GetTxWitness(ctx context.Context, blockNr rpc.BlockNumberOrHash, txIndex hexutil.Uint) (hexutil.Bytes, error) {
	witness, err := api.getWitness(ctx, api.db, blockNr, txIndex, false, api.logger)
	return witness, wrapPrunedHistory(err)
}

func (api *BaseAPI) getWitness(ctx context.Context, db kv.TemporalRoDB, blockNrOrHash rpc.BlockNumberOrHash, txIndex hexutil.Uint, fullBlock bool, logger log.Logger) (hexutil.Bytes, error) {
	if err := rejectPendingState(blockNrOrHash); err != nil {
		return nil, err
	}

	tx, err := db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	blockNr, hash, _, err := rpchelper.GetCanonicalBlockNumber(ctx, blockNrOrHash, tx, api._blockReader) // DoCall cannot be executed on non-canonical blocks
	if err != nil {
		return nil, err
	}

	// Witness for genesis block is empty
	if blockNr == 0 {
		return emptyWitnessBytes()
	}

	// A head-capture minimal node keeps no commitment history and cannot build this
	// RLP/uncached witness on demand; report out-of-window for any block rather than a
	// prune-history or hard-gate error, so the caller sees one typed signal.
	if api.witnessCache != nil && api.witnessCache.HeadCapture() {
		return nil, errWitnessOutOfWindow
	}
	if err := rpchelper.CheckBlockExecuted(tx, blockNr); err != nil {
		return nil, err
	}

	if err := api.checkPruneBlocks(ctx, tx, blockNr); err != nil {
		return nil, err
	}
	// Witness generation needs history before the initial system transaction,
	// not only the pre-state of the first user transaction.
	if err := api.checkPruneHistory(ctx, tx, blockNr); err != nil {
		return nil, err
	}

	commitmentHistoryEnabled, _, err := rawdb.ReadDBCommitmentHistoryEnabled(tx)
	if err != nil {
		return nil, err
	}
	if !commitmentHistoryEnabled {
		return nil, fmt.Errorf("%w: eth_getWitness requires commitment history: sync the node with --prune.include-commitment-history", state.ErrPruned)
	}

	block, err := api.blockWithSenders(ctx, tx, hash, blockNr)
	if err != nil {
		return nil, err
	}
	if block == nil {
		return nil, nil
	}

	if !fullBlock && uint64(txIndex) >= uint64(len(block.Transactions())) {
		return nil, fmt.Errorf("transaction index out of bounds: %d", txIndex)
	}

	firstTxNumInBlock, err := api._txNumReader.Min(ctx, tx, blockNr)
	if err != nil {
		return nil, err
	}
	lastTxNumInBlock, err := api._txNumReader.Max(ctx, tx, blockNr)
	if err != nil {
		return nil, err
	}
	endTxNum := lastTxNumInBlock + 1
	parentNum := blockNr - 1

	commitmentStartingTxNum, err := tx.Debug().HistoryStartFrom(kv.CommitmentDomain)
	if err != nil {
		return nil, err
	}
	if firstTxNumInBlock < commitmentStartingTxNum {
		return nil, fmt.Errorf("%w: commitment history pruned: start %d, last tx: %d", state.ErrPruned, commitmentStartingTxNum, firstTxNumInBlock)
	}

	parentHeader, err := api._blockReader.HeaderByNumber(ctx, tx, parentNum)
	if err != nil {
		return nil, err
	}
	if parentHeader == nil {
		return nil, fmt.Errorf("parent header %d not found", parentNum)
	}
	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, fmt.Errorf("error loading chain config: %w", err)
	}
	if chainConfig.IsBinaryTrie(block.Time()) {
		return nil, execctx.ErrBinCommitmentUnsupported
	}
	expectedParentRoot, err := witnessAnchorForBlock(tx, parentHeader, parentNum, witnessTrieMPT, chainConfig)
	if err != nil {
		return nil, err
	}
	expectedPostRoot, err := witnessAnchorForBlock(tx, block.HeaderNoCopy(), blockNr, witnessTrieMPT, chainConfig)
	if err != nil {
		return nil, err
	}
	engine := api.engineForReplay(ctx, tx, chainConfig)
	fullEngine, ok := engine.(rules.Engine)
	if !ok {
		return nil, errors.New("engine is not rules.Engine")
	}

	accessed, accessedBlockHashes, err := api.buildAccessedState(ctx, tx, block, chainConfig, engine, firstTxNumInBlock, witnessModeLegacy, nil)
	if err != nil {
		return nil, err
	}
	if accessed.isEmpty() {
		return emptyWitnessBytes()
	}

	// On AuRa the stateless verifier navigates the system address (system-call msg.sender),
	// so its path must be in the witness.
	// collectAccessedState drops it per EIP-7928 — a witness-content rule for the
	// debug_executionWitness format that does not apply to this op-stream witness.
	accessed.Addresses[common.Address(params.SystemAddress.Value())] = struct{}{}

	if err := addDeletedAccountStorage(tx, firstTxNumInBlock, accessed); err != nil {
		return nil, err
	}

	domains, err := execctx.NewSharedDomains(ctx, tx, logger, execctx.WithoutDeferredBranchUpdates(), execctx.WithoutSharedBranchCache(), execctx.WithHexCommitmentOnly())
	if err != nil {
		return nil, err
	}
	defer domains.Close()
	sdCtx := domains.GetCommitmentContext()

	siblingPaths, err := detectCollapseSiblings(ctx, tx, nil, domains, sdCtx,
		firstTxNumInBlock, endTxNum, blockNr, parentNum,
		expectedPostRoot, accessed, witnessModeLegacy)
	if err != nil {
		return nil, err
	}

	sdCtx.SetHistoryStateReader(tx, firstTxNumInBlock)
	if _, _, err := domains.SeekCommitment(ctx, tx); err != nil {
		return nil, fmt.Errorf("failed to reset commitment for witness: %w", err)
	}

	accessed.touchAll(sdCtx)
	for _, siblingPath := range siblingPaths {
		sdCtx.TouchHashedKey(siblingPath)
	}

	// Serialize the lean (reth-aligned) node set debug_executionWitness emits, not the full
	// fold superset, so the op-stream carries the same data and the stateless verifier isn't
	// fed redundant memoizationOff nodes. leanNodes is the same set, root first, without code
	// attached — the form the node-set self-verifier consumes.
	leanNodes, witnessRoot, err := sdCtx.WitnessNodes(ctx, true /* produceExclusionProofs */)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(witnessRoot, expectedParentRoot[:]) {
		return nil, fmt.Errorf("witness root hash mismatch actual(%x)!=expected(%x)", witnessRoot, expectedParentRoot[:])
	}

	witness, err := opstream.Encode(leanNodes, accessed.CodeReads)
	if err != nil {
		return nil, err
	}

	var witnessBuffer bytes.Buffer
	if _, err = witness.WriteInto(&witnessBuffer); err != nil {
		return nil, err
	}

	if dbg.AssertEnabled {
		// Gate on the serialized op-stream we actually return: decode it back and confirm it
		// rebuilds the parent state root, so an Encode/WriteInto defect that drops or changes a
		// trie node fails here; the pre-serialization witness-root check above cannot see it.
		decodedWitness, err := opstream.NewWitnessFromReader(bytes.NewReader(witnessBuffer.Bytes()), false)
		if err != nil {
			return nil, fmt.Errorf("decode produced witness: %w", err)
		}
		decodedTrie, err := trie.BuildTrieFromWitness(decodedWitness, false)
		if err != nil {
			return nil, fmt.Errorf("rebuild trie from produced witness: %w", err)
		}
		if decodedTrie.Hash() != expectedParentRoot {
			return nil, fmt.Errorf("produced witness root mismatch actual(%x)!=expected(%x)", decodedTrie.Hash(), expectedParentRoot)
		}

		// Self-verify: re-execute the block statelessly from the lean node set (the modern,
		// node-set verifier debug_executionWitness uses) and confirm the resulting state root
		// matches the header. The pre-state root is already gated above, so a post-state
		// mismatch is logged rather than failing the request.
		_, headerByNumber, err := api.collectAccessedHeaders(ctx, tx, parentNum, accessedBlockHashes)
		if err != nil {
			return nil, err
		}
		verifyResult := &ExecutionWitnessResult{
			State:          make([]hexutil.Bytes, len(leanNodes)),
			Codes:          accessed.SortedCodes,
			headerByNumber: headerByNumber,
		}
		for i, node := range leanNodes {
			verifyResult.State[i] = node
		}
		newStateRoot, _, err := execBlockStatelessly(verifyResult, block, chainConfig, fullEngine, expectedPostRoot)
		if err != nil {
			logger.Warn("stateless re-execution failed for witness", "block", blockNr, "err", err)
		} else if newStateRoot != expectedPostRoot {
			logger.Warn("state root mismatch after stateless execution", "actual", newStateRoot, "expected", expectedPostRoot)
		}
	}

	return bytes.Clone(witnessBuffer.Bytes()), nil
}

func addDeletedAccountStorage(tx kv.TemporalTx, firstTxNum uint64, accessed *accessedState) error {
	for delAddr := range accessed.Deleted {
		to, _ := kv.NextSubtree(delAddr[:])
		it, err := tx.RangeAsOf(kv.StorageDomain, delAddr[:], to, firstTxNum, order.Asc, kv.Unlim)
		if err != nil {
			return err
		}
		for it.HasNext() {
			k, v, err := it.Next()
			if err != nil {
				it.Close()
				return err
			}
			if len(v) == 0 {
				continue
			}
			if accessed.Storage[delAddr] == nil {
				accessed.Storage[delAddr] = make(map[common.Hash]struct{})
			}
			accessed.Storage[delAddr][common.BytesToHash(k[len(delAddr):])] = struct{}{}
		}
		it.Close()
	}
	return nil
}

// emptyWitnessBytes serializes an empty op-stream witness, used for genesis and
// empty-touch blocks.
func emptyWitnessBytes() (hexutil.Bytes, error) {
	w := opstream.NewWitness(make([]opstream.WitnessOperator, 0))
	var buf bytes.Buffer
	if _, err := w.WriteInto(&buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// accessListResult returns an optional accesslist
// Its the result of the `eth_createAccessList` RPC call.
// It contains an error if the transaction itself failed.
type accessListResult struct {
	Accesslist *types.AccessList `json:"accessList"`
	Error      string            `json:"error,omitempty"`
	GasUsed    hexutil.Uint64    `json:"gasUsed"`
}

// excludeAuthorities adds the message's EIP-7702 authorities to excl, which the state
// transition pre-warms. Each one costs an ECDSA recovery, so a list that cannot cover
// its intrinsic gas is refused before any of them runs.
func excludeAuthorities(msg *types.Message, chainRules *chain.Rules, excl map[common.Address]struct{}) error {
	if err := checkIntrinsicGas(msg, chainRules); err != nil {
		return err
	}
	auths := msg.Authorizations()
	for i := range auths {
		auth := &auths[i]
		if (!auth.ChainID.IsZero() && auth.ChainID.Cmp(chainRules.ChainID) != 0) || auth.Nonce+1 < auth.Nonce {
			continue
		}
		authority, err := auth.RecoverSigner()
		if err != nil {
			continue
		}
		excl[authority] = struct{}{}
	}
	return nil
}

// checkIntrinsicGas checks a lower bound on intrinsic gas before authority
// recovery. It includes calldata and every authorization. The tracer filters
// the access list before execution prices it, so this check leaves it out.
//
// ToMessage leaves CheckGas false, so these calls skip the EIP-7825 cap on
// declared gas. Execution checks Amsterdam's cap on intrinsic gas separately.
func checkIntrinsicGas(msg *types.Message, chainRules *chain.Rules) error {
	contractCreation := msg.To().IsNil()
	intrinsic, overflow := mdgas.IntrinsicGas(mdgas.IntrinsicGasCalcArgs{
		Data:               msg.Data(),
		AuthorizationsLen:  uint64(len(msg.Authorizations())),
		IsContractCreation: contractCreation,
		IsSelfTransfer:     !contractCreation && msg.To() == msg.From(),
		HasValue:           !msg.Value().IsZero(),
		IsEIP2:             chainRules.IsHomestead,
		IsEIP2028:          chainRules.IsIstanbul,
		IsEIP3860:          chainRules.IsShanghai,
		IsEIP7623:          chainRules.IsPrague,
		IsEIP7976:          chainRules.IsAmsterdam,
		IsEIP7981:          chainRules.IsAmsterdam,
		IsEIP2780:          chainRules.IsAmsterdam,
	})
	if overflow {
		return protocol.ErrGasUintOverflow
	}
	if intrinsic.ExceedsGasLimit(msg.Gas()) {
		return fmt.Errorf("%w: have %d, want %d", protocol.ErrIntrinsicGas, msg.Gas(), intrinsic.RequiredGas())
	}
	return nil
}

// CreateAccessList implements eth_createAccessList. It creates an access list for the given transaction.
// If the accesslist creation fails an error is returned.
// If the transaction itself fails, an vmErr is returned.
func (api *APIImpl) CreateAccessList(ctx context.Context, args ethapi2.CallArgs, blockNrOrHash *rpc.BlockNumberOrHash, stateOverrides *ethapi2.StateOverrides, optimizeGas *bool) (_ *accessListResult, err error) {
	defer func() { err = wrapPrunedHistory(err) }()
	bNrOrHash := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)
	if blockNrOrHash != nil {
		bNrOrHash = *blockNrOrHash
	}
	if err := rejectPendingState(bNrOrHash); err != nil {
		return nil, err
	}
	ctx, storeEVM, stopEVMTimeout := setupEVMTimeout(ctx, api.evmCallTimeout)
	defer stopEVMTimeout()

	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	chainConfig, err := api.chainConfig(ctx, tx)
	if err != nil {
		return nil, err
	}
	if err := ethapi2.CheckChainID(args.ChainID, chainConfig.ChainID); err != nil {
		return nil, err
	}
	engine := api.engine()

	header, latest, err := api.canonicalHeaderByNumberOrHash(ctx, tx, bNrOrHash)
	if err != nil {
		return nil, err
	}
	if header == nil {
		return nil, fmt.Errorf("header not found")
	}
	blockNumber := header.Number.Uint64()

	var stateReader state.StateReader
	if latest {
		cacheView, err := api.stateCache.View(ctx, tx)
		if err != nil {
			return nil, err
		}
		stateReader = rpchelper.CreateLatestCachedStateReader(cacheView, tx)
	} else {

		err = api.BaseAPI.checkPruneState(ctx, tx, blockNumber)
		if err != nil {
			return nil, err
		}

		stateReader, err = rpchelper.CreateHistoryStateReader(ctx, tx, blockNumber+1, -1, api._txNumReader)
		if err != nil {
			return nil, err
		}
	}

	// If the gas amount is not set, extract this as it will depend on access
	// lists and we'll need to reestimate every time
	nogas := args.Gas == nil

	if args.From == nil {
		args.From = &common.Address{}
	}

	// Retrieve the precompiles since they don't need to be added to the access list
	blockCtx := transactions.NewEVMBlockContext(ctx, engine, header, tx, api.viewReader(), chainConfig)
	args.ZeroUnpricedBlobBaseFee(&blockCtx)
	rules := blockCtx.Rules(chainConfig)
	precompiles := vm.ActivePrecompiles(rules)
	excl := make(map[common.Address]struct{})
	// EIP-2929 pre-warms 'from', 'to' and the precompiles. The tracer leaves an excluded address
	// out of the list but still records its storage slots, so it appears only with slots.
	excl[*args.From] = struct{}{}
	if args.To != nil {
		excl[*args.To] = struct{}{}
	}
	for _, pc := range precompiles {
		excl[pc.Value()] = struct{}{}
	}

	// EIP-7702: authority addresses are pre-warmed in state transition, so exclude them from the access list
	if len(args.AuthorizationList) > 0 {
		msg, err := args.ToMessage(api.GasCap, header.BaseFee)
		if err != nil {
			return nil, err
		}
		if err := excludeAuthorities(msg, rules, excl); err != nil {
			return nil, err
		}
	}

	// State, code and balance overrides are read through the base view; only a
	// MovePrecompileTo override changes the EVM's precompile set.
	reader := stateReader
	var activePrecompiles vm.PrecompiledContracts
	if stateOverrides != nil {
		reader, err = ethapi2.NewOverrideReader(stateReader, stateOverrides)
		if err != nil {
			return nil, err
		}
		if activePrecompiles, err = stateOverrides.ActivePrecompiles(rules); err != nil {
			return nil, err
		}
	}

	// Convergence re-runs the whole message, so the state is reset per iteration
	// rather than rebuilt: ResetCall keeps the reader and the read-set maps.
	ts := state.NewPooled(reader)
	defer state.ReleasePooled(ts)

	// EIP-2929 also pre-warms the created contract, whose address the EVM derives from the
	// sender's nonce in the state, not from the request.
	if args.To == nil {
		nonce, err := ts.GetNonce(accounts.InternAddress(*args.From))
		if err != nil {
			return nil, err
		}
		excl[types.CreateAddress(*args.From, nonce)] = struct{}{}
	}

	// Create an initial tracer
	prevTracer := logger.NewAccessListTracer(nil, excl, nil)
	if args.AccessList != nil {
		prevTracer = logger.NewAccessListTracer(*args.AccessList, excl, nil)
	}

	// One convergence iteration: a non-nil result means the access list converged,
	// otherwise the returned tracer seeds the next iteration.
	step := func(prevTracer *logger.AccessListTracer) (*accessListResult, *logger.AccessListTracer, error) {
		transactions.VersionedCallState(ts)

		// The message needs the list; the next tracer is seeded from the maps.
		accessList := prevTracer.AccessList()
		log.Trace("Creating access list", "input", accessList)

		// If no gas amount was specified, each unique access list needs it's own
		// gas calculation. This is quite expensive, but we need to be accurate
		// and it's convered by the sender only anyway.
		if nogas {
			args.Gas = nil
		}
		// Set the accesslist to the last al
		args.AccessList = &accessList

		msg, err := args.ToMessage(api.GasCap, header.BaseFee)
		if err != nil {
			return nil, nil, err
		}

		// Apply the transaction with the access list tracer
		tracer := prevTracer.SeedNew(ts)
		config := vm.Config{Tracer: tracer.Hooks(), NoBaseFee: true}
		txCtx := protocol.NewEVMTxContext(msg)

		evm := vm.NewEVM(vm.ZeroUnpricedBaseFee(blockCtx, txCtx, config), txCtx, ts, chainConfig, config)
		evm.SetPrecompiles(activePrecompiles)
		storeEVM(evm)
		res, err := transactions.ApplyCallMessage(evm, msg, engine)
		if err != nil {
			return nil, nil, err
		}
		if evm.Cancelled() {
			return nil, nil, fmt.Errorf("execution aborted (timeout = %v)", api.evmCallTimeout)
		}
		if !tracer.Equal(prevTracer) {
			return nil, tracer, nil
		}

		var errString string
		if res.Err != nil {
			errString = res.Err.Error()
		}
		result := &accessListResult{Accesslist: &accessList, Error: errString, GasUsed: hexutil.Uint64(res.ReceiptGasUsed)}
		if optimizeGas != nil && *optimizeGas {
			// The coinbase is warm since Shanghai (EIP-3651), and always when excl has it.
			if _, warm := excl[header.Coinbase]; warm || rules.IsShanghai {
				optimizeWarmAddrInAccessList(result, header.Coinbase)
			}
			for addr := range tracer.CreatedContracts() {
				if !tracer.UsedBeforeCreation(addr) {
					optimizeWarmAddrInAccessList(result, addr)
				}
			}
		}
		return result, nil, nil
	}

	for {
		if err := ctx.Err(); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return nil, fmt.Errorf("execution aborted (timeout = %v)", api.evmCallTimeout)
			}
			return nil, err
		}
		result, tracer, err := step(prevTracer)
		if err != nil {
			return nil, err
		}
		if result != nil {
			return result, nil
		}
		prevTracer = tracer
		ts.ResetCall()
	}
}

// some addresses (like sender, recipient, block producer, and created contracts)
// are considered warm already, so we can save by adding these to the access list
// only if we are adding a lot of their respective storage slots as well
func optimizeWarmAddrInAccessList(accessList *accessListResult, addr common.Address) {
	indexToRemove := -1

	for i := 0; i < len(*accessList.Accesslist); i++ {
		entry := (*accessList.Accesslist)[i]
		if entry.Address != addr {
			continue
		}

		// https://eips.ethereum.org/EIPS/eip-2930#charging-less-for-accesses-in-the-access-list
		accessListSavingPerSlot := params.ColdSloadCostEIP2929 - params.WarmStorageReadCostEIP2929 - params.TxAccessListStorageKeyGas

		numSlots := uint64(len(entry.StorageKeys))
		if numSlots*accessListSavingPerSlot <= params.TxAccessListAddressGas {
			indexToRemove = i
		}
	}

	if indexToRemove >= 0 {
		*accessList.Accesslist = removeIndex(*accessList.Accesslist, indexToRemove)
	}
}

func removeIndex(s types.AccessList, index int) types.AccessList {
	return append(s[:index], s[index+1:]...)
}
