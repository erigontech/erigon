// Copyright 2015 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package ethapi

import (
	"bytes"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/holiman/uint256"
	"github.com/valyala/fastjson"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/math"
	"github.com/erigontech/erigon/common/u256"
	"github.com/erigontech/erigon/execution/abi"
	"github.com/erigontech/erigon/execution/tracing/tracers/logger"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/types/ethutils"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/rpc"
)

// CallArgs represents the arguments for a call.
type CallArgs struct {
	From                 *common.Address           `json:"from"`
	To                   *common.Address           `json:"to"`
	Gas                  *hexutil.Uint64           `json:"gas"`
	GasPrice             *hexutil.U256             `json:"gasPrice"`
	MaxPriorityFeePerGas *hexutil.U256             `json:"maxPriorityFeePerGas"`
	MaxFeePerGas         *hexutil.U256             `json:"maxFeePerGas"`
	MaxFeePerBlobGas     *hexutil.U256             `json:"maxFeePerBlobGas"`
	Value                *hexutil.U256             `json:"value"`
	Nonce                *hexutil.Uint64           `json:"nonce"`
	Data                 *hexutil.Bytes            `json:"data"`
	Input                *hexutil.Bytes            `json:"input"`
	AccessList           *types.AccessList         `json:"accessList"`
	ChainID              *hexutil.U256             `json:"chainId,omitempty"`
	BlobVersionedHashes  []common.Hash             `json:"blobVersionedHashes,omitempty"`
	Blobs                []hexutil.Bytes           `json:"blobs"`
	Commitments          []hexutil.Bytes           `json:"commitments"`
	Proofs               []hexutil.Bytes           `json:"proofs"`
	AuthorizationList    []types.JsonAuthorization `json:"authorizationList"`
}

var callArgsParsers fastjson.ParserPool

type callArgs CallArgs

// UnmarshalJSON decodes a call object and rejects one whose data and input disagree.
// Fields are decoded straight from one fastjson parse: encoding/json would scan a large
// calldata string twice, once to validate and once to decode.
func (args *CallArgs) UnmarshalJSON(raw []byte) error {
	// fastjson unescapes strings, while the hexutil types reject escaped text.
	if bytes.IndexByte(raw, '\\') >= 0 {
		return args.unmarshalStd(raw)
	}
	p := callArgsParsers.Get()
	defer callArgsParsers.Put(p)
	v, err := p.ParseBytes(raw)
	if err != nil || v.Type() != fastjson.TypeObject {
		return args.unmarshalStd(raw)
	}
	ok := true
	v.GetObject().Visit(func(key []byte, f *fastjson.Value) {
		ok = ok && args.setField(key, f)
	})
	if !ok {
		return args.unmarshalStd(raw)
	}
	return CheckCallData(args.Data, args.Input)
}

// setField decodes one member as encoding/json would, and reports false where it cannot
// promise the same result: a field without a case here, a key matching a field only case-insensitively,
// or a value encoding/json would reject (so the caller gets encoding/json's error).
func (args *CallArgs) setField(key []byte, f *fastjson.Value) bool {
	switch string(key) {
	case "from":
		return setText(&args.From, f)
	case "to":
		return setText(&args.To, f)
	case "gas":
		return setText(&args.Gas, f)
	case "gasPrice":
		return setText(&args.GasPrice, f)
	case "maxPriorityFeePerGas":
		return setText(&args.MaxPriorityFeePerGas, f)
	case "maxFeePerGas":
		return setText(&args.MaxFeePerGas, f)
	case "maxFeePerBlobGas":
		return setText(&args.MaxFeePerBlobGas, f)
	case "value":
		return setText(&args.Value, f)
	case "nonce":
		return setText(&args.Nonce, f)
	case "data":
		return setText(&args.Data, f)
	case "input":
		return setText(&args.Input, f)
	case "chainId":
		return setText(&args.ChainID, f)
	case "accessList":
		return setAccessList(&args.AccessList, f)
	}
	for _, name := range callArgsJSONNames {
		if bytes.EqualFold(key, []byte(name)) {
			return false
		}
	}
	return true // encoding/json ignores unknown members
}

var callArgsJSONNames = func() (names []string) {
	for f := range reflect.TypeFor[CallArgs]().Fields() {
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		names = append(names, name)
	}
	return names
}()

// setText decodes a JSON string member through T's UnmarshalText; null clears the field.
func setText[T any, PT interface {
	*T
	encoding.TextUnmarshaler
}](dst **T, f *fastjson.Value) bool {
	if f.Type() == fastjson.TypeNull {
		*dst = nil
		return true
	}
	s, err := f.StringBytes()
	if err != nil {
		return false
	}
	v := PT(new(T))
	if v.UnmarshalText(s) != nil {
		return false
	}
	*dst = (*T)(v)
	return true
}

// setAccessList decodes an access list; a repeated "accessList" member goes to encoding/json,
// which reuses the earlier slice.
func setAccessList(dst **types.AccessList, f *fastjson.Value) bool {
	if f.Type() == fastjson.TypeNull {
		*dst = nil
		return true
	}
	arr, err := f.Array()
	if err != nil || *dst != nil {
		return false
	}
	al := make(types.AccessList, len(arr))
	for i, e := range arr {
		if !setAccessTuple(&al[i], e) {
			return false
		}
	}
	*dst = &al
	return true
}

func setAccessTuple(dst *types.AccessTuple, f *fastjson.Value) bool {
	o, err := f.Object()
	if err != nil {
		return false
	}
	ok := true
	o.Visit(func(key []byte, v *fastjson.Value) {
		if !ok {
			return
		}
		switch string(key) {
		case "address":
			s, err := v.StringBytes()
			ok = err == nil && dst.Address.UnmarshalText(s) == nil
		case "storageKeys":
			ok = setStorageKeys(&dst.StorageKeys, v)
		default:
			ok = !bytes.EqualFold(key, []byte("address")) && !bytes.EqualFold(key, []byte("storageKeys"))
		}
	})
	return ok
}

func setStorageKeys(dst *[]common.Hash, f *fastjson.Value) bool {
	if f.Type() == fastjson.TypeNull {
		*dst = nil
		return true
	}
	arr, err := f.Array()
	if err != nil {
		return false
	}
	keys := make([]common.Hash, len(arr))
	for i, e := range arr {
		s, err := e.StringBytes()
		if err != nil || keys[i].UnmarshalText(s) != nil {
			return false
		}
	}
	*dst = keys
	return true
}

// unmarshalStd decodes with encoding/json alone, so malformed input gets its error messages.
func (args *CallArgs) unmarshalStd(raw []byte) error {
	if err := json.Unmarshal(raw, (*callArgs)(args)); err != nil {
		return err
	}
	return CheckCallData(args.Data, args.Input)
}

// CheckCallData rejects a call object whose data and input are both set and differ, as
// invalid params. Either one alone, or both with the same value, gives the call data.
func CheckCallData(data, input *hexutil.Bytes) error {
	if data != nil && input != nil && !bytes.Equal(*data, *input) {
		return &rpc.InvalidParamsError{Message: `both "data" and "input" are set and not equal. Please use "input" to pass transaction call data`}
	}
	return nil
}

// ChainIDMismatch returns an error when a call object's chainId names another chain.
func ChainIDMismatch(have *hexutil.U256, want *uint256.Int) error {
	if have != nil && !(*uint256.Int)(have).Eq(want) {
		return fmt.Errorf("chainId does not match node's (have=%v, want=%v)", (*uint256.Int)(have), want)
	}
	return nil
}

// CheckChainID rejects a call object whose chainId names another chain. Such a call is invalid
// whatever the state, so it is invalid params rather than an execution error.
func CheckChainID(have *hexutil.U256, want *uint256.Int) error {
	if err := ChainIDMismatch(have, want); err != nil {
		return &rpc.InvalidParamsError{Message: err.Error()}
	}
	return nil
}

func (args *CallArgs) FromOrEmpty() accounts.Address {
	return args.from()
}

// from retrieves the transaction sender address.
func (args *CallArgs) from() accounts.Address {
	if args.From == nil {
		return accounts.ZeroAddress
	}
	return accounts.InternAddress(*args.From)
}

// ToMessage converts CallArgs to the Message type used by the core evm
func (args *CallArgs) ToMessage(globalGasCap uint64, baseFee *uint256.Int) (*types.Message, error) {
	// Reject invalid combinations of pre- and post-1559 fee styles
	if args.GasPrice != nil && (args.MaxFeePerGas != nil || args.MaxPriorityFeePerGas != nil) {
		return nil, errors.New("both gasPrice and (maxFeePerGas or maxPriorityFeePerGas) specified")
	}
	// Set sender address or use zero address if none specified.
	addr := args.from()

	// Set default gas & gas price if none were set
	gas := globalGasCap
	if gas == 0 {
		gas = uint64(math.MaxUint64 / 2)
	}
	if args.Gas != nil {
		gas = uint64(*args.Gas)
	}
	if globalGasCap != 0 && globalGasCap < gas {
		log.Warn("Caller gas above allowance, capping", "requested", gas, "cap", globalGasCap)
		gas = globalGasCap
	}

	var (
		gasPrice         *uint256.Int
		gasFeeCap        *uint256.Int
		gasTipCap        *uint256.Int
		maxFeePerBlobGas *uint256.Int
	)
	if baseFee == nil {
		// If there's no basefee, then it must be a non-1559 execution
		gasPrice = new(uint256.Int)
		if args.GasPrice != nil {
			gasPrice.Set((*uint256.Int)(args.GasPrice))
		}
		gasFeeCap, gasTipCap = gasPrice, gasPrice
	} else {
		// A basefee is provided, necessitating 1559-type execution
		if args.GasPrice != nil {
			// User specified the legacy gas field, convert to 1559 gas typing
			gasPrice = new(uint256.Int).Set((*uint256.Int)(args.GasPrice))
			gasFeeCap, gasTipCap = gasPrice, gasPrice
		} else {
			// User specified 1559 gas fields (or none), use those
			gasFeeCap = new(uint256.Int)
			if args.MaxFeePerGas != nil {
				gasFeeCap.Set((*uint256.Int)(args.MaxFeePerGas))
			}
			gasTipCap = new(uint256.Int)
			if args.MaxPriorityFeePerGas != nil {
				gasTipCap.Set((*uint256.Int)(args.MaxPriorityFeePerGas))
			}
			// Backfill the legacy gasPrice for EVM execution, unless we're all zeroes
			gasPrice = new(uint256.Int)
			if !gasFeeCap.IsZero() || !gasTipCap.IsZero() {
				setEffectiveGasPrice(gasPrice, gasTipCap, baseFee, gasFeeCap)
			}
		}
		if args.MaxFeePerBlobGas != nil {
			maxFeePerBlobGas = new(uint256.Int).Set((*uint256.Int)(args.MaxFeePerBlobGas))
		}
	}

	value := new(uint256.Int)
	if args.Value != nil {
		value.Set((*uint256.Int)(args.Value))
	}
	var data []byte
	if args.Input != nil {
		data = *args.Input
	} else if args.Data != nil {
		data = *args.Data
	}
	var accessList types.AccessList
	if args.AccessList != nil {
		accessList = *args.AccessList
	}
	var nonce uint64
	if args.Nonce != nil {
		nonce = args.Nonce.Uint64()
	}

	to := accounts.NilAddress
	if args.To != nil {
		to = accounts.InternAddress(*args.To)
	}

	msg := types.NewMessage(addr, to, nonce, value, gas, gasPrice, gasFeeCap, gasTipCap, data, accessList, false /* checkNonce */, false /* checkTransaction */, false /* checkGas */, false /* isFree */, maxFeePerBlobGas)
	msg.SetDynamicFeeArgs(args.MaxFeePerGas != nil || args.MaxPriorityFeePerGas != nil)

	if args.BlobVersionedHashes != nil {
		msg.SetBlobVersionedHashes(args.BlobVersionedHashes)
	} else if args.MaxFeePerBlobGas != nil {
		return nil, ErrBlobFeeCapWithoutBlobHashes
	}

	if args.AuthorizationList != nil {
		authorizations := make([]types.Authorization, len(args.AuthorizationList))
		for i := range args.AuthorizationList {
			var err error
			authorizations[i], err = args.AuthorizationList[i].ToAuthorization()
			if err != nil {
				return nil, err
			}
		}
		msg.SetAuthorizations(authorizations)
	}

	return msg, nil
}

// ErrBlobFeeCapWithoutBlobHashes rejects a call that sets maxFeePerBlobGas without
// blobVersionedHashes: only a blob transaction carries a blob fee cap, and it carries at
// least one versioned hash.
var ErrBlobFeeCapWithoutBlobHashes = fmt.Errorf("maxFeePerBlobGas requires blobVersionedHashes: %w", types.ErrBlobTxnEmptyBlobs)

// BlobsUnpriced reports whether the caller named blob hashes but put no price on
// them.
func (args *CallArgs) BlobsUnpriced() bool {
	blobFeeCap := (*uint256.Int)(args.MaxFeePerBlobGas)
	return args.BlobVersionedHashes != nil && (blobFeeCap == nil || blobFeeCap.IsZero())
}

// ZeroUnpricedBlobBaseFee drops the block's blob fee when the caller named blob
// hashes but put no price on them, the way BaseFee is dropped for a call with no
// gas price.
func (args *CallArgs) ZeroUnpricedBlobBaseFee(blockCtx *evmtypes.BlockContext) {
	if args.BlobsUnpriced() {
		blockCtx.BlobBaseFee = uint256.Int{}
	}
}

// ToTransaction converts CallArgs to the Transaction type used by the core evm
func (args *CallArgs) ToTransaction(globalGasCap uint64, baseFee *uint256.Int) (types.Transaction, error) {
	var chainID uint256.Int
	if args.ChainID != nil {
		chainID = uint256.Int(*args.ChainID)
	}

	msg, err := args.ToMessage(globalGasCap, baseFee)
	if err != nil {
		return nil, err
	}

	var tx types.Transaction
	switch {
	case args.AuthorizationList != nil:
		al := types.AccessList{}
		if args.AccessList != nil {
			al = *args.AccessList
		}
		authorizations := make([]types.Authorization, 0)
		if args.AuthorizationList != nil {
			authorizations = make([]types.Authorization, len(args.AuthorizationList))
			for i := range args.AuthorizationList {
				authorizations[i], err = args.AuthorizationList[i].ToAuthorization()
				if err != nil {
					return nil, err
				}
			}
		}
		tx = &types.SetCodeTransaction{
			DynamicFeeTransaction: types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{
					Nonce:    msg.Nonce(),
					GasLimit: msg.Gas(),
					To:       args.To,
					Value:    *msg.Value(),
					Data:     msg.Data(),
				},
				ChainID:    chainID,
				FeeCap:     *msg.FeeCap(),
				TipCap:     *msg.TipCap(),
				AccessList: al,
			},
			Authorizations: authorizations,
		}
	case args.BlobVersionedHashes != nil:
		al := types.AccessList{}
		if args.AccessList != nil {
			al = *args.AccessList
		}
		var maxFeePerBlobGas uint256.Int
		if args.MaxFeePerBlobGas != nil {
			maxFeePerBlobGas = uint256.Int(*args.MaxFeePerBlobGas)
		}
		tx = &types.BlobTx{
			DynamicFeeTransaction: types.DynamicFeeTransaction{
				CommonTx: types.CommonTx{
					Nonce:    msg.Nonce(),
					GasLimit: msg.Gas(),
					To:       args.To,
					Value:    *msg.Value(),
					Data:     msg.Data(),
				},
				ChainID:    chainID,
				FeeCap:     *msg.FeeCap(),
				TipCap:     *msg.TipCap(),
				AccessList: al,
			},
			MaxFeePerBlobGas:    maxFeePerBlobGas,
			BlobVersionedHashes: args.BlobVersionedHashes,
		}
	case args.MaxFeePerGas != nil:
		al := types.AccessList{}
		if args.AccessList != nil {
			al = *args.AccessList
		}
		tx = &types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{
				Nonce:    msg.Nonce(),
				GasLimit: msg.Gas(),
				To:       args.To,
				Value:    *msg.Value(),
				Data:     msg.Data(),
			},
			ChainID:    chainID,
			FeeCap:     *msg.FeeCap(),
			TipCap:     *msg.TipCap(),
			AccessList: al,
		}
	// Unlike Geth, an explicit accessList with gasPrice produces type 1 rather than dropping the list.
	case args.AccessList != nil:
		al := types.AccessList{}
		if args.AccessList != nil {
			al = *args.AccessList
		}
		tx = &types.AccessListTx{
			LegacyTx: types.LegacyTx{
				CommonTx: types.CommonTx{
					Nonce:    msg.Nonce(),
					GasLimit: msg.Gas(),
					To:       args.To,
					Value:    *msg.Value(),
					Data:     msg.Data(),
				},
				GasPrice: *msg.GasPrice(),
			},
			ChainID:    chainID,
			AccessList: al,
		}
	default:
		tx = &types.LegacyTx{
			CommonTx: types.CommonTx{
				Nonce:    msg.Nonce(),
				GasLimit: msg.Gas(),
				To:       args.To,
				Value:    *msg.Value(),
				Data:     msg.Data(),
			},
			GasPrice: *msg.GasPrice(),
		}
	}
	return tx, nil
}

// Account indicates the overriding fields of account during the execution of
// a message call.
// Note, state and stateDiff can't be specified at the same time. If state is
// set, message execution will only use the data in the given state. Otherwise
// if statDiff is set, all diff will be applied first and then execute the call
// message.
type Account struct {
	Nonce            *hexutil.Uint64              `json:"nonce"`
	Code             *hexutil.Bytes               `json:"code"`
	Balance          **hexutil.U256               `json:"balance"`
	State            *map[common.Hash]common.Hash `json:"state"`
	StateDiff        *map[common.Hash]common.Hash `json:"stateDiff"`
	MovePrecompileTo *common.Address              `json:"movePrecompileToAddress"`
}

func NewRevertError(result *evmtypes.ExecutionResult) *RevertError {
	reason, errUnpack := abi.UnpackRevert(result.Revert())
	err := errors.New("execution reverted")
	if errUnpack == nil {
		err = fmt.Errorf("execution reverted: %v", reason)
	}
	return &RevertError{
		error:  err,
		reason: hexutil.Encode(result.Revert()),
	}
}

// RevertError is an API error that encompassas an EVM revertal with JSON error
// code and a binary data blob.
type RevertError struct {
	error
	reason string // revert reason hex encoded
}

// ErrorCode returns the JSON error code for a revertal.
// See: https://eips.ethereum.org/EIPS/eip-1474#json-rpc
func (e *RevertError) ErrorCode() int {
	return 3
}

// ErrorData returns the hex encoded revert reason.
func (e *RevertError) ErrorData() any {
	return e.reason
}

// ExecutionResult groups all structured logs emitted by the EVM
// while replaying a transaction in debug mode as well as transaction
// execution status, the amount of gas used and the return value
type ExecutionResult struct {
	Gas         uint64         `json:"gas"`
	Failed      bool           `json:"failed"`
	ReturnValue string         `json:"returnValue"`
	StructLogs  []StructLogRes `json:"structLogs"`
}

// StructLogRes stores a structured log emitted by the EVM while replaying a
// transaction in debug mode
type StructLogRes = logger.StructLogRes

//go:generate go run github.com/erigontech/erigon/cmd/tools/jsongen -type RPCHeader -out gen_rpcheader_json.go

// RPCHeader is the RPC representation of a block header. Quantities, byte slices
// and optional hashes alias the header they were built from, so the caller must
// pass a header nobody will mutate and must not write through the fields.
// Hash, Nonce, Miner and LogsBloom are pointers because some namespaces null them.
type RPCHeader struct {
	Number           *hexutil.U256     `json:"number" ethjson:"quantity"`
	Hash             *common.Hash      `json:"hash" ethjson:"data"`
	ParentHash       common.Hash       `json:"parentHash" ethjson:"data"`
	Nonce            *types.BlockNonce `json:"nonce" ethjson:"data"`
	MixHash          common.Hash       `json:"mixHash" ethjson:"data"`
	Sha3Uncles       common.Hash       `json:"sha3Uncles" ethjson:"data"`
	LogsBloom        *types.Bloom      `json:"logsBloom" ethjson:"data"`
	StateRoot        common.Hash       `json:"stateRoot" ethjson:"data"`
	Miner            *common.Address   `json:"miner" ethjson:"data"`
	Difficulty       *hexutil.U256     `json:"difficulty" ethjson:"quantity"`
	ExtraData        hexutil.Bytes     `json:"extraData" ethjson:"data"`
	GasLimit         hexutil.Uint64    `json:"gasLimit" ethjson:"quantity"`
	GasUsed          hexutil.Uint64    `json:"gasUsed" ethjson:"quantity"`
	Timestamp        hexutil.Uint64    `json:"timestamp" ethjson:"quantity"`
	TransactionsRoot common.Hash       `json:"transactionsRoot" ethjson:"data"`
	ReceiptsRoot     common.Hash       `json:"receiptsRoot" ethjson:"data"`

	BaseFeePerGas         *hexutil.U256   `json:"baseFeePerGas,omitempty" ethjson:"quantity"`
	WithdrawalsRoot       *common.Hash    `json:"withdrawalsRoot,omitempty" ethjson:"data"`
	BlobGasUsed           *hexutil.Uint64 `json:"blobGasUsed,omitempty" ethjson:"quantity"`
	ExcessBlobGas         *hexutil.Uint64 `json:"excessBlobGas,omitempty" ethjson:"quantity"`
	ParentBeaconBlockRoot *common.Hash    `json:"parentBeaconBlockRoot,omitempty" ethjson:"data"`
	RequestsHash          *common.Hash    `json:"requestsHash,omitempty" ethjson:"data"`
	BlockAccessListHash   *common.Hash    `json:"blockAccessListHash,omitempty" ethjson:"data"`
	SlotNumber            *hexutil.Uint64 `json:"slotNumber,omitempty" ethjson:"quantity"`

	// For Gnosis only
	AuraSeal *hexutil.Bytes  `json:"auraSeal,omitempty" ethjson:"data"`
	AuraStep *hexutil.Uint64 `json:"auraStep,omitempty" ethjson:"quantity"`
}

// RPCBlock is the RPC representation of a block. TransactionCount, TotalDifficulty
// and Calls are not part of the eth_ block output and are omitted unless a caller
// sets them.
type RPCBlock struct {
	RPCHeader
	Size         hexutil.Uint64     `json:"size"`
	Transactions any                `json:"transactions,omitempty"`
	Uncles       []common.Hash      `json:"uncles"`
	Withdrawals  *types.Withdrawals `json:"withdrawals,omitempty"`

	TransactionCount *uint64       `json:"transactionCount,omitempty"`
	TotalDifficulty  *hexutil.U256 `json:"totalDifficulty,omitempty"`
	Calls            []CallResult  `json:"calls,omitzero"`

	encoded []byte
}

// CallResult represents the result of a single call in the simulation.
type CallResult struct {
	ReturnData string         `json:"returnData"`
	Logs       types.Logs     `json:"logs"`
	GasUsed    hexutil.Uint64 `json:"gasUsed"`
	MaxUsedGas hexutil.Uint64 `json:"maxUsedGas"`
	Status     hexutil.Uint64 `json:"status"`
	Error      any            `json:"error,omitempty"`
}

// MarkPending nils the fields a pending block does not have yet.
func (b *RPCBlock) MarkPending() {
	b.Hash, b.Nonce, b.Miner = nil, nil, nil
}

// RPCMarshalHeader converts the given header to the RPC output. The hash is passed
// in because types.Block hands out header copies that drop the memoized hash, and
// recomputing it costs an RLP encode plus a keccak per call.
func RPCMarshalHeader(head *types.Header, hash common.Hash) *RPCHeader {
	result := &RPCHeader{}
	marshalHeaderInto(result, head, hash)
	return result
}

func marshalHeaderInto(result *RPCHeader, head *types.Header, hash common.Hash) {
	*result = RPCHeader{
		Number:           (*hexutil.U256)(&head.Number),
		Hash:             &hash,
		ParentHash:       head.ParentHash,
		Nonce:            &head.Nonce,
		MixHash:          head.MixDigest,
		Sha3Uncles:       head.UncleHash,
		LogsBloom:        &head.Bloom,
		StateRoot:        head.Root,
		Miner:            &head.Coinbase,
		Difficulty:       (*hexutil.U256)(&head.Difficulty),
		ExtraData:        head.Extra,
		GasLimit:         hexutil.Uint64(head.GasLimit),
		GasUsed:          hexutil.Uint64(head.GasUsed),
		Timestamp:        hexutil.Uint64(head.Time),
		TransactionsRoot: head.TxHash,
		ReceiptsRoot:     head.ReceiptHash,

		BaseFeePerGas:         (*hexutil.U256)(head.BaseFee),
		WithdrawalsRoot:       head.WithdrawalsHash,
		BlobGasUsed:           (*hexutil.Uint64)(head.BlobGasUsed),
		ExcessBlobGas:         (*hexutil.Uint64)(head.ExcessBlobGas),
		ParentBeaconBlockRoot: head.ParentBeaconBlockRoot,
		RequestsHash:          head.RequestsHash,
		BlockAccessListHash:   head.BlockAccessListHash,
		SlotNumber:            (*hexutil.Uint64)(head.SlotNumber),
	}
	if head.AuRaSeal != nil {
		seal := hexutil.Bytes(head.AuRaSeal)
		result.AuraSeal = &seal
		result.AuraStep = (*hexutil.Uint64)(&head.AuRaStep)
	}
}

// Each mode keeps the element type its populated form has, for callers that type-assert
// Transactions.
var (
	noTxHashes any = []common.Hash{}
	noFullTxs  any = []*RPCTransaction{}
)

// RPCMarshalBlock converts the given block to the RPC output. When inclTx is true the
// result carries the block's transactions, as full objects if fullTx is also true and
// as hashes otherwise.
func RPCMarshalBlock(block *types.Block, inclTx bool, fullTx bool) *RPCBlock {
	return RPCMarshalBlockWithFramePrices(block, inclTx, fullTx, nil, nil)
}

// RPCMarshalBlockWithFramePrices uses the blob base fee and receipt gas usage to
// price frame transactions. When supplied, receipts match the length and order of
// the block's transactions. A frame without a receipt uses the pre-execution
// estimate when the required fees are available.
func RPCMarshalBlockWithFramePrices(block *types.Block, inclTx, fullTx bool, blobBaseFee *uint256.Int, receipts types.Receipts) *RPCBlock {
	// A concrete slice type, not []any: boxing each element would heap-allocate
	// every hash and send the encoder down its reflection path per transaction.
	transactions := noTxHashes
	if fullTx {
		transactions = noFullTxs
	}
	if txs := block.Transactions(); inclTx && len(txs) > 0 {
		if fullTx {
			full := make([]*RPCTransaction, len(txs))
			hash, number, time := block.Hash(), hexutil.U256(*uint256.NewInt(block.NumberU64())), hexutil.Uint64(block.Time())
			indexes := make([]hexutil.Uint64, len(txs))
			baseFee := block.BaseFee()
			for i, txn := range txs {
				indexes[i] = hexutil.Uint64(i)
				var gasUsed uint64
				if receipts != nil && receipts[i] != nil {
					gasUsed = receipts[i].GasUsed
				}
				full[i] = newRPCTransaction(txn, baseFee, blobBaseFee, gasUsed)
				full[i].BlockHash, full[i].BlockNumber, full[i].BlockTimestamp, full[i].TransactionIndex = &hash, &number, &time, &indexes[i]
			}
			transactions = full
		} else {
			hashes := make([]common.Hash, len(txs))
			for i, txn := range txs {
				hashes[i] = txn.Hash()
			}
			transactions = hashes
		}
	}

	return newRPCBlock(block, uint64(block.Size()), transactions)
}

// RPCMarshalBlockTxnHashes is RPCMarshalBlock(block, true, false) for a block read without its
// txns: txnHashes are their hashes and size is the encoded size of the whole block.
func RPCMarshalBlockTxnHashes(block *types.Block, txnHashes []common.Hash, size uint64) *RPCBlock {
	transactions := noTxHashes
	if len(txnHashes) > 0 {
		transactions = txnHashes
	}
	return newRPCBlock(block, size, transactions)
}

func newRPCBlock(block *types.Block, size uint64, transactions any) *RPCBlock {
	uncles := block.Uncles()
	uncleHashes := make([]common.Hash, len(uncles))
	for i, uncle := range uncles {
		uncleHashes[i] = uncle.Hash()
	}

	result := &RPCBlock{
		Size:         hexutil.Uint64(size),
		Transactions: transactions,
		Uncles:       uncleHashes,
	}
	marshalHeaderInto(&result.RPCHeader, block.Header(), block.Hash())
	if w := block.Withdrawals(); w != nil {
		result.Withdrawals = &w
	}
	return result
}

// SignTransactionResult represents a RLP-encoded transaction paired with its JSON form.
type SignTransactionResult struct {
	Raw hexutil.Bytes   `json:"raw"`
	Tx  *RPCTransaction `json:"tx"`
	// Sidecar, when set, adds blobs, commitments and proofs to the tx object.
	Sidecar *types.BlobTxWrapper `json:"-"`
}

func (r SignTransactionResult) MarshalJSON() ([]byte, error) {
	if r.Tx == nil {
		return nil, errors.New("nil transaction")
	}
	type plain struct {
		Raw hexutil.Bytes   `json:"raw"`
		Tx  json.RawMessage `json:"tx"`
	}
	txBytes, err := json.Marshal(r.Tx)
	if err != nil {
		return nil, err
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(txBytes, &m); err != nil {
		return nil, err
	}
	for _, k := range []string{"blockHash", "blockNumber", "blockTimestamp", "transactionIndex", "from"} {
		delete(m, k)
	}
	nullVal := json.RawMessage("null")
	for _, k := range []string{"maxFeePerGas", "maxPriorityFeePerGas"} {
		if _, ok := m[k]; !ok {
			m[k] = nullVal
		}
	}
	// A dynamic-fee transaction that was only filled has no effective gas price yet.
	if r.Tx.MaxFeePerGas != nil {
		m["gasPrice"] = nullVal
	}
	zeroHex := json.RawMessage(`"0x0"`)
	for _, k := range []string{"v", "r", "s"} {
		if v, ok := m[k]; !ok || string(v) == "null" {
			m[k] = zeroHex
		}
	}
	if sc := r.Sidecar; sc != nil {
		blobs := make([]hexutil.Bytes, len(sc.Blobs))
		for i := range sc.Blobs {
			blobs[i] = sc.Blobs[i][:]
		}
		commitments := make([]hexutil.Bytes, len(sc.Commitments))
		for i := range sc.Commitments {
			commitments[i] = sc.Commitments[i][:]
		}
		proofs := make([]hexutil.Bytes, len(sc.Proofs))
		for i := range sc.Proofs {
			proofs[i] = sc.Proofs[i][:]
		}
		if m["blobs"], err = json.Marshal(blobs); err != nil {
			return nil, err
		}
		if m["commitments"], err = json.Marshal(commitments); err != nil {
			return nil, err
		}
		if m["proofs"], err = json.Marshal(proofs); err != nil {
			return nil, err
		}
	}
	stripped, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	return json.Marshal(plain{Raw: r.Raw, Tx: stripped})
}

//go:generate go run github.com/erigontech/erigon/cmd/tools/jsongen -type RPCTransaction -out gen_rpctransaction_json.go

// RPCTransaction represents a transaction that will serialize to the RPC representation of a transaction.
// Numeric fields may alias the source transaction; they are read-only after construction.
type RPCTransaction struct {
	NonceKeys            *types.FrameNonceKeys   `json:"nonceKeys,omitempty" ethjson:"objects"`
	Sender               *common.Address         `json:"sender,omitempty" ethjson:"data"`
	Frames               types.Frames            `json:"frames,omitempty" ethjson:"objects"`
	Signatures           *types.FrameSignatures  `json:"signatures,omitempty" ethjson:"objects"`
	BlockHash            *common.Hash            `json:"blockHash" ethjson:"data"`
	BlockNumber          *hexutil.U256           `json:"blockNumber" ethjson:"quantity"`
	BlockTimestamp       *hexutil.Uint64         `json:"blockTimestamp" ethjson:"quantity"`
	From                 common.Address          `json:"from" ethjson:"data"`
	Gas                  hexutil.Uint64          `json:"gas" ethjson:"quantity"`
	GasPrice             *hexutil.U256           `json:"gasPrice,omitempty" ethjson:"quantity"`
	MaxPriorityFeePerGas *hexutil.U256           `json:"maxPriorityFeePerGas,omitempty" ethjson:"quantity"`
	MaxFeePerGas         *hexutil.U256           `json:"maxFeePerGas,omitempty" ethjson:"quantity"`
	MaxFee               *hexutil.U256           `json:"maxFee,omitempty" ethjson:"quantity"`
	Hash                 common.Hash             `json:"hash" ethjson:"data"`
	Input                hexutil.Bytes           `json:"input" ethjson:"data"`
	Nonce                hexutil.Uint64          `json:"nonce" ethjson:"quantity"`
	To                   *common.Address         `json:"to" ethjson:"data"`
	TransactionIndex     *hexutil.Uint64         `json:"transactionIndex" ethjson:"quantity"`
	Value                *hexutil.U256           `json:"value" ethjson:"quantity"`
	Type                 hexutil.Uint64          `json:"type" ethjson:"quantity"`
	Accesses             types.AccessList        `json:"accessList,omitzero" ethjson:"objects"`
	ChainID              *hexutil.U256           `json:"chainId,omitempty" ethjson:"quantity"`
	MaxFeePerBlobGas     *hexutil.U256           `json:"maxFeePerBlobGas,omitempty" ethjson:"quantity"`
	BlobVersionedHashes  []common.Hash           `json:"blobVersionedHashes,omitempty" ethjson:"datalist"`
	Authorizations       types.AuthorizationList `json:"authorizationList,omitzero" ethjson:"objects"`
	V                    *hexutil.U256           `json:"v" ethjson:"quantity"`
	YParity              *hexutil.U256           `json:"yParity,omitempty" ethjson:"quantity"`
	R                    *hexutil.U256           `json:"r" ethjson:"quantity"`
	S                    *hexutil.U256           `json:"s" ethjson:"quantity"`

	// Keep calculated prices inline to avoid an extra allocation per transaction in a full block.
	computedGasPrice hexutil.U256
}

// NewRPCTransaction returns a transaction that will serialize to the RPC
// representation, with the given location metadata set (if available).
func NewRPCTransaction(txn types.Transaction, blockHash common.Hash, blockTime uint64, blockNumber uint64, index uint64, baseFee, blobBaseFee *uint256.Int, gasUsed uint64) *RPCTransaction {
	result := newRPCTransaction(txn, baseFee, blobBaseFee, gasUsed)
	if blockHash != (common.Hash{}) {
		result.BlockHash = &blockHash
		result.BlockNumber = (*hexutil.U256)(uint256.NewInt(blockNumber))
		result.BlockTimestamp = (*hexutil.Uint64)(&blockTime)
		result.TransactionIndex = (*hexutil.Uint64)(&index)
	}
	return result
}

func newRPCTransaction(txn types.Transaction, baseFee, blobBaseFee *uint256.Int, gasUsed uint64) *RPCTransaction {
	var chainId *uint256.Int
	result := &RPCTransaction{
		Type:  hexutil.Uint64(txn.Type()),
		Gas:   hexutil.Uint64(txn.GetGasLimit()),
		Hash:  txn.Hash(),
		Input: hexutil.Bytes(txn.GetData()),
		Nonce: hexutil.Uint64(txn.GetNonce()),
		To:    txn.GetTo(),
		Value: (*hexutil.U256)(txn.GetValue()),
	}
	txn = txn.Unwrap()
	txType := txn.Type()

	v, r, s := txn.RawSignatureValues()
	// For LegacyTx, v=r=s=0 means an unsigned system/protocol transaction (e.g. EIP-4788);
	// match geth which returns null for these. For typed transactions (EIP-1559, EIP-2930…),
	// v=0 is valid yParity=0 and must serialise as "0x0" — do not suppress it.
	if txType != types.LegacyTxType || !v.IsZero() || !r.IsZero() || !s.IsZero() {
		result.V = (*hexutil.U256)(v)
		result.R = (*hexutil.U256)(r)
		result.S = (*hexutil.U256)(s)
	}

	if txType == types.LegacyTxType {
		if !v.IsZero() { // skip chain id derivation in case of call simulation (where v,r,s are zero)
			var err error
			chainId, err = types.DeriveChainId(v)
			// if a legacy transaction has an EIP-155 chain id, include it explicitly, otherwise chain id is not included
			if err != nil {
				log.Warn("[rpc] chain id derivation", "err", err)
			} else if !chainId.IsZero() {
				result.ChainID = (*hexutil.U256)(chainId)
			}
		}
		result.GasPrice = (*hexutil.U256)(txn.GetTipCap())
	} else {
		chainId = txn.GetChainID()
		result.ChainID = (*hexutil.U256)(chainId)
		result.YParity = (*hexutil.U256)(v)
		result.Accesses = txn.GetAccessList()
		if result.Accesses == nil { // nil leaves the key out, and a typed transaction writes []
			result.Accesses = types.AccessList{}
		}

		if txType == types.AccessListTxType {
			result.GasPrice = (*hexutil.U256)(txn.GetTipCap())
		} else {
			result.setGasPrice(txn, baseFee, blobBaseFee, gasUsed)
			result.MaxPriorityFeePerGas = (*hexutil.U256)(txn.GetTipCap())
			if txType != types.FrameTxType {
				result.MaxFeePerGas = (*hexutil.U256)(txn.GetFeeCap())
			}
		}

		switch txType {
		case types.BlobTxType:
			blobTx := txn.(*types.BlobTx)
			result.MaxFeePerBlobGas = (*hexutil.U256)(&blobTx.MaxFeePerBlobGas)
			result.BlobVersionedHashes = blobTx.BlobVersionedHashes
		case types.FrameTxType:
			frame := txn.(*types.FrameTransaction)
			result.Sender = &frame.SenderAddress
			keys := types.FrameNonceKeys(frame.NonceKeys)
			result.NonceKeys = &keys
			result.Frames = frame.Frames
			signatures := types.FrameSignatures(frame.Signatures)
			if signatures == nil {
				signatures = types.FrameSignatures{}
			}
			result.Signatures = &signatures
			result.MaxFee = (*hexutil.U256)(&frame.Fees.MaxFee)
			result.BlobVersionedHashes = frame.BlobVersionedHashes
			result.Accesses, result.YParity, result.V, result.R, result.S = nil, nil, nil, nil, nil
		case types.SetCodeTxType:
			setCodeTx := txn.(*types.SetCodeTransaction)
			auths := setCodeTx.GetAuthorizations()
			ats := make(types.AuthorizationList, len(auths))
			for i := range auths {
				ats[i] = types.JsonAuthorization{}.FromAuthorization(auths[i])
			}
			result.Authorizations = ats
		}
	}

	if from, ok := txn.GetSender(); ok && !from.IsZero() {
		result.From = from.Value()
	} else {
		// For replay-protected transactions, use the most permissive signer, because we assume
		// that signers are backwards-compatible with old transactions. For non-protected
		// transactions, the homestead signer is used because their ChainId is zero.
		if chainId == nil {
			chainId = new(uint256.Int)
		}
		from, err := txn.Sender(*types.LatestSignerForChainID(chainId))
		if err != nil {
			log.Warn("sender recovery", "err", err)
		} else {
			result.From = from.Value()
		}
	}
	return result
}

// setEffectiveGasPrice sets z to min(tip + baseFee, feeCap) and returns z. A sum
// that overflows 256 bits is above any fee cap, so z becomes the fee cap. z must
// not alias feeCap.
func setEffectiveGasPrice(z, tip, baseFee, feeCap *uint256.Int) *uint256.Int {
	if _, overflow := z.AddOverflow(tip, baseFee); overflow || z.Gt(feeCap) {
		z.Set(feeCap)
	}
	return z
}

// In a block with a base fee, a frame's settled price can exceed its GASPRICE
// estimate. Use receipt gas usage when available. Leave the price unset if the
// budget cannot cover base fees or a blob-carrying frame's blob base fee is unknown.
func (r *RPCTransaction) setGasPrice(txn types.Transaction, baseFee, blobBaseFee *uint256.Int, gasUsed uint64) {
	if baseFee == nil {
		r.GasPrice = (*hexutil.U256)(txn.GetFeeCap())
		return
	}
	if frame, ok := txn.(*types.FrameTransaction); ok {
		r.GasPrice = nil
		if blobBaseFee == nil {
			if frame.GetBlobGas() != 0 {
				return
			}
			blobBaseFee = new(uint256.Int)
		}
		if gasUsed != 0 {
			tip, err := ethutils.ReceiptGasTip(frame, gasUsed, baseFee, blobBaseFee)
			if err != nil {
				return
			}
			r.computedGasPrice = hexutil.U256(u256.Add(*baseFee, tip))
		} else {
			budget, err := frame.Fees.Budget(uint64(r.Gas), frame.GetBlobGas(), baseFee, blobBaseFee)
			if err != nil {
				return
			}
			r.computedGasPrice = hexutil.U256(budget.GasPrice)
		}
	} else {
		setEffectiveGasPrice((*uint256.Int)(&r.computedGasPrice), txn.GetTipCap(), baseFee, txn.GetFeeCap())
	}
	r.GasPrice = &r.computedGasPrice
}
