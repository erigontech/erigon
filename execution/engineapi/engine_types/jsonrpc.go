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

package engine_types

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"strings"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

// ExecutionPayload represents an execution payload (aka block)
type ExecutionPayload struct {
	ParentHash      common.Hash           `json:"parentHash"`
	FeeRecipient    common.Address        `json:"feeRecipient"`
	StateRoot       common.Hash           `json:"stateRoot"`
	ReceiptsRoot    common.Hash           `json:"receiptsRoot"`
	LogsBloom       hexutil.Bytes         `json:"logsBloom"`
	PrevRandao      common.Hash           `json:"prevRandao"`
	BlockNumber     hexutil.Uint64        `json:"blockNumber"`
	GasLimit        hexutil.Uint64        `json:"gasLimit"`
	GasUsed         hexutil.Uint64        `json:"gasUsed"`
	Timestamp       hexutil.Uint64        `json:"timestamp"`
	ExtraData       hexutil.Bytes         `json:"extraData"`
	BaseFeePerGas   *hexutil.U256         `json:"baseFeePerGas"`
	BlockHash       common.Hash           `json:"blockHash"`
	Transactions    []hexutil.Bytes       `json:"transactions"`
	Withdrawals     []*types.Withdrawal   `json:"withdrawals"`
	BlobGasUsed     *hexutil.Uint64       `json:"blobGasUsed"`
	ExcessBlobGas   *hexutil.Uint64       `json:"excessBlobGas"`
	SlotNumber      *hexutil.Uint64       `json:"slotNumber,omitempty"`
	BlockAccessList *hexutil.Bytes        `json:"blockAccessList,omitempty"`
	SSZVersion      clparams.StateVersion `json:"-"`
}

func (p *ExecutionPayload) UnmarshalJSON(input []byte) error {
	rest, hexFields, ok := cutHexFields(input)
	if !ok {
		return p.unmarshalJSON(input, payloadHexFields{})
	}
	return p.unmarshalJSON(rest, hexFields)
}

// payloadHexFields are the payload fields that hold most of its bytes.
type payloadHexFields struct {
	txs []hexutil.Bytes
	bal *hexutil.Bytes
}

// cutHexFields decodes transactions and blockAccessList of the payload object in input, which must be valid JSON, and
// returns input without them. encoding/json/v2 would check each byte of their strings before hexutil checks it again;
// hexutil accepts only hex digits, so it is check enough. ok is false when a field is not in its plain form or may be
// duplicated: encoding/json/v2 then decodes all of input and reports any error.
func cutHexFields(input []byte) (rest []byte, f payloadHexFields, ok bool) {
	ok = true
	var kept [][]byte
	rpc.ForEachJSONField(input, func(key, value []byte) {
		switch {
		case !ok:
		case string(key) == "transactions":
			ok = f.txs == nil
			f.txs = decodeHexList(value, &ok)
		case string(key) == "blockAccessList":
			ok = ok && f.bal == nil
			f.bal = new(hexutil.Bytes)
			ok = ok && f.bal.UnmarshalJSON(value) == nil
		default:
			// An escaped name may spell a field cut here.
			ok = bytes.IndexByte(key, '\\') < 0
			// key and value are subslices of input: their capacities give their offsets.
			kept = append(kept, input[cap(input)-cap(key)-1:cap(input)-cap(value)+len(value)])
		}
	})
	if !ok {
		return nil, payloadHexFields{}, false
	}
	if f.txs == nil && f.bal == nil {
		return input, f, true
	}
	size := len(kept) + 1
	for _, member := range kept {
		size += len(member)
	}
	rest = append(make([]byte, 0, size), '{')
	for i, member := range kept {
		if i > 0 {
			rest = append(rest, ',')
		}
		rest = append(rest, member...)
	}
	return append(rest, '}'), f, true
}

// decodeHexList decodes a JSON array of hex strings; it clears ok when value is anything else.
func decodeHexList(value []byte, ok *bool) []hexutil.Bytes {
	if len(value) == 0 || value[0] != '[' {
		*ok = false
		return nil
	}
	list := []hexutil.Bytes{}
	rpc.ForEachJSONElement(value, func(elem []byte) bool {
		var b hexutil.Bytes
		*ok = *ok && b.UnmarshalJSON(elem) == nil
		list = append(list, b)
		return *ok
	})
	return list
}

func (p *ExecutionPayload) unmarshalJSON(input []byte, hexFields payloadHexFields) error {
	type plain ExecutionPayload
	type withdrawal struct {
		Index     *hexutil.Uint64 `json:"index"`
		Validator *hexutil.Uint64 `json:"validatorIndex"`
		Address   *common.Address `json:"address"`
		Amount    *hexutil.Uint64 `json:"amount"`
	}
	var dec struct {
		plain
		ParentHash   *common.Hash    `json:"parentHash"`
		FeeRecipient *common.Address `json:"feeRecipient"`
		StateRoot    *common.Hash    `json:"stateRoot"`
		ReceiptsRoot *common.Hash    `json:"receiptsRoot"`
		LogsBloom    *hexutil.Bytes  `json:"logsBloom"`
		PrevRandao   *common.Hash    `json:"prevRandao"`
		BlockNumber  *hexutil.Uint64 `json:"blockNumber"`
		GasLimit     *hexutil.Uint64 `json:"gasLimit"`
		GasUsed      *hexutil.Uint64 `json:"gasUsed"`
		Timestamp    *hexutil.Uint64 `json:"timestamp"`
		ExtraData    *hexutil.Bytes  `json:"extraData"`
		BlockHash    *common.Hash    `json:"blockHash"`
		Withdrawals  []*withdrawal   `json:"withdrawals"`
	}
	if err := jsonv2.Unmarshal(input, &dec); err != nil {
		return err
	}
	if hexFields.txs != nil {
		dec.Transactions = hexFields.txs
	}
	if hexFields.bal != nil {
		dec.BlockAccessList = hexFields.bal
	}
	switch {
	case dec.ParentHash == nil:
		return errors.New("missing required field 'parentHash' for ExecutionPayload")
	case dec.FeeRecipient == nil:
		return errors.New("missing required field 'feeRecipient' for ExecutionPayload")
	case dec.StateRoot == nil:
		return errors.New("missing required field 'stateRoot' for ExecutionPayload")
	case dec.ReceiptsRoot == nil:
		return errors.New("missing required field 'receiptsRoot' for ExecutionPayload")
	case dec.LogsBloom == nil:
		return errors.New("missing required field 'logsBloom' for ExecutionPayload")
	case dec.PrevRandao == nil:
		return errors.New("missing required field 'prevRandao' for ExecutionPayload")
	case dec.BlockNumber == nil:
		return errors.New("missing required field 'blockNumber' for ExecutionPayload")
	case dec.GasLimit == nil:
		return errors.New("missing required field 'gasLimit' for ExecutionPayload")
	case dec.GasUsed == nil:
		return errors.New("missing required field 'gasUsed' for ExecutionPayload")
	case dec.Timestamp == nil:
		return errors.New("missing required field 'timestamp' for ExecutionPayload")
	case dec.ExtraData == nil:
		return errors.New("missing required field 'extraData' for ExecutionPayload")
	case dec.BaseFeePerGas == nil:
		return errors.New("missing required field 'baseFeePerGas' for ExecutionPayload")
	case dec.BlockHash == nil:
		return errors.New("missing required field 'blockHash' for ExecutionPayload")
	case dec.Transactions == nil:
		return errors.New("missing required field 'transactions' for ExecutionPayload")
	}
	*p = ExecutionPayload(dec.plain)
	p.ParentHash = *dec.ParentHash
	p.FeeRecipient = *dec.FeeRecipient
	p.StateRoot = *dec.StateRoot
	p.ReceiptsRoot = *dec.ReceiptsRoot
	p.LogsBloom = *dec.LogsBloom
	p.PrevRandao = *dec.PrevRandao
	p.BlockNumber = *dec.BlockNumber
	p.GasLimit = *dec.GasLimit
	p.GasUsed = *dec.GasUsed
	p.Timestamp = *dec.Timestamp
	p.ExtraData = *dec.ExtraData
	p.BlockHash = *dec.BlockHash
	if dec.Withdrawals != nil {
		p.Withdrawals = make([]*types.Withdrawal, len(dec.Withdrawals))
		for i, w := range dec.Withdrawals {
			switch {
			case w == nil:
				continue
			case w.Index == nil:
				return fmt.Errorf("missing required field 'withdrawals[%d].index' for ExecutionPayload", i)
			case w.Validator == nil:
				return fmt.Errorf("missing required field 'withdrawals[%d].validatorIndex' for ExecutionPayload", i)
			case w.Address == nil:
				return fmt.Errorf("missing required field 'withdrawals[%d].address' for ExecutionPayload", i)
			case w.Amount == nil:
				return fmt.Errorf("missing required field 'withdrawals[%d].amount' for ExecutionPayload", i)
			}
			p.Withdrawals[i] = &types.Withdrawal{Index: *w.Index, Validator: *w.Validator, Address: *w.Address, Amount: *w.Amount}
		}
	}
	return nil
}

// ForkChoiceState is the head/safe/finalized triple of engine_forkchoiceUpdated.
type ForkChoiceState struct {
	HeadHash           common.Hash `json:"headBlockHash"`
	SafeBlockHash      common.Hash `json:"safeBlockHash"`
	FinalizedBlockHash common.Hash `json:"finalizedBlockHash"`
}

// UnmarshalJSON requires all three fields: an explicit zero hash is valid, a missing one is not.
func (s *ForkChoiceState) UnmarshalJSON(input []byte) error {
	type forkChoiceState struct {
		HeadHash           *common.Hash `json:"headBlockHash"`
		SafeBlockHash      *common.Hash `json:"safeBlockHash"`
		FinalizedBlockHash *common.Hash `json:"finalizedBlockHash"`
	}
	var dec forkChoiceState
	// encoding/json/v2 matches names exactly and rejects duplicates, so only the exact field name counts as present.
	if err := jsonv2.Unmarshal(input, &dec); err != nil {
		return err
	}
	if dec.HeadHash == nil {
		return errors.New("missing required field 'headBlockHash' for ForkChoiceState")
	}
	if dec.SafeBlockHash == nil {
		return errors.New("missing required field 'safeBlockHash' for ForkChoiceState")
	}
	if dec.FinalizedBlockHash == nil {
		return errors.New("missing required field 'finalizedBlockHash' for ForkChoiceState")
	}
	*s = ForkChoiceState{HeadHash: *dec.HeadHash, SafeBlockHash: *dec.SafeBlockHash, FinalizedBlockHash: *dec.FinalizedBlockHash}
	return nil
}

// PayloadAttributes represent the attributes required to start assembling a payload
type PayloadAttributes struct {
	Timestamp             hexutil.Uint64        `json:"timestamp"`
	PrevRandao            common.Hash           `json:"prevRandao"`
	SuggestedFeeRecipient common.Address        `json:"suggestedFeeRecipient"`
	Withdrawals           []*types.Withdrawal   `json:"withdrawals"`
	ParentBeaconBlockRoot *common.Hash          `json:"parentBeaconBlockRoot"`
	SlotNumber            *hexutil.Uint64       `json:"slotNumber"`
	TargetGasLimit        *hexutil.Uint64       `json:"targetGasLimit"`
	SSZVersion            clparams.StateVersion `json:"-"`
}

//go:generate go run github.com/erigontech/erigon/cmd/tools/jsongen -type BlobsBundle

// BlobsBundle holds the blobs of an execution payload.
// It covers both BlobsBundleV1 (https://github.com/ethereum/execution-apis/blob/main/src/engine/cancun.md#blobsbundlev1)
// and BlobsBundleV2 (https://github.com/ethereum/execution-apis/blob/main/src/engine/osaka.md#blobsbundlev2)
type BlobsBundle struct {
	Commitments []hexutil.Bytes       `json:"commitments" ethjson:"datalist"`
	Proofs      []hexutil.Bytes       `json:"proofs" ethjson:"datalist"`
	Blobs       []hexutil.Bytes       `json:"blobs" ethjson:"datalist"`
	SSZVersion  clparams.StateVersion `json:"-"`
}

// BlobsBundleFromTransactions builds a BlobsBundle by extracting blobs,
// commitments, and proofs from blob transactions in the given list.
func BlobsBundleFromTransactions(txs types.Transactions) (*BlobsBundle, error) {
	bundle := &BlobsBundle{
		Commitments: make([]hexutil.Bytes, 0),
		Proofs:      make([]hexutil.Bytes, 0),
		Blobs:       make([]hexutil.Bytes, 0),
	}
	for i, txn := range txs {
		if txn.Type() != types.BlobTxType && txn.GetBlobGas() == 0 {
			continue
		}
		var blobs types.Blobs
		var commitments types.BlobKzgs
		var proofs types.KZGProofs
		switch tx := txn.(type) {
		case *types.BlobTxWrapper:
			blobs, commitments, proofs = tx.Blobs, tx.Commitments, tx.Proofs
		case *types.FrameTxWrapper:
			blobs, commitments, proofs = tx.Blobs, tx.Commitments, tx.Proofs
		default:
			return nil, fmt.Errorf("missing blob sidecar for tx %d (%T)", i, txn)
		}
		for _, c := range commitments {
			cp := make([]byte, len(c))
			copy(cp, c[:])
			bundle.Commitments = append(bundle.Commitments, cp)
		}
		for _, p := range proofs {
			pp := make([]byte, len(p))
			copy(pp, p[:])
			bundle.Proofs = append(bundle.Proofs, pp)
		}
		//nolint:gocritic // rangeValCopy: iterating over 128KB blob byte array directly
		for _, b := range blobs {
			bp := make([]byte, len(b))
			copy(bp, b[:])
			bundle.Blobs = append(bundle.Blobs, bp)
		}
	}
	return bundle, nil
}

// BlobAndProofV1 holds one item for engine_getBlobsV1
//
//go:generate go run github.com/erigontech/erigon/cmd/tools/jsongen -type BlobAndProofV1
type BlobAndProofV1 struct {
	Blob  hexutil.Bytes `json:"blob" ethjson:"data"`
	Proof hexutil.Bytes `json:"proof" ethjson:"data"`
}

// BlobAndProofV2 holds one item for engine_getBlobsV2/engine_getBlobsV3
//
//go:generate go run github.com/erigontech/erigon/cmd/tools/jsongen -type BlobAndProofV2
type BlobAndProofV2 struct {
	Blob       hexutil.Bytes   `json:"blob" ethjson:"data"`
	CellProofs []hexutil.Bytes `json:"proofs" ethjson:"datalist"`
}

type BlobCellsAndProofsV1 struct {
	BlobCells []*hexutil.Bytes `json:"blob_cells"`
	Proofs    []*hexutil.Bytes `json:"proofs"`
}

//go:generate go run github.com/erigontech/erigon/cmd/tools/jsongen -type ExecutionPayloadBody

type ExecutionPayloadBody struct {
	Transactions []hexutil.Bytes   `json:"transactions" ethjson:"datalist"`
	Withdrawals  types.Withdrawals `json:"withdrawals" ethjson:"objects"`
}

//go:generate go run github.com/erigontech/erigon/cmd/tools/jsongen -type ExecutionPayloadBodyV2

type ExecutionPayloadBodyV2 struct {
	Transactions    []hexutil.Bytes   `json:"transactions" ethjson:"datalist"`
	Withdrawals     types.Withdrawals `json:"withdrawals" ethjson:"objects"`
	BlockAccessList *hexutil.Bytes    `json:"blockAccessList" ethjson:"data"`
}

//go:generate go run github.com/erigontech/erigon/cmd/tools/jsongen -type PayloadStatus

type PayloadStatus struct {
	Status          EngineStatus      `json:"status" ethjson:"string"`
	ValidationError *StringifiedError `json:"validationError" ethjson:"objects"`
	LatestValidHash *common.Hash      `json:"latestValidHash" ethjson:"data"`
	CriticalError   error             `json:"-"`
}

type ForkChoiceUpdatedResponse struct {
	PayloadId     *hexutil.Bytes `json:"payloadId"` // We need to reformat the uint64 so this makes more sense.
	PayloadStatus *PayloadStatus `json:"payloadStatus"`
}

type GetPayloadResponse struct {
	ExecutionPayload      *ExecutionPayload `json:"executionPayload"`
	BlockValue            *hexutil.U256     `json:"blockValue"`
	BlobsBundle           *BlobsBundle      `json:"blobsBundle"`
	ExecutionRequests     []hexutil.Bytes   `json:"executionRequests"`
	ShouldOverrideBuilder bool              `json:"shouldOverrideBuilder"`
}

type ClientVersionV1 struct {
	Code    string `json:"code"`
	Name    string `json:"name"`
	Version string `json:"version"`
	Commit  string `json:"commit"`
}

func (v ClientVersionV1) String() string {
	return fmt.Sprintf("ClientCode: %s, %s-%s-%s", v.Code, v.Name, v.Version, v.Commit)
}

// NewClientVersionV1 builds a ClientVersionV1 from a git commit hash, using its leading
// 4 bytes as required by the standard, or all-zero bytes when the hash is missing or too
// short. See https://github.com/ethereum/execution-apis/blob/main/src/engine/identification.md
func NewClientVersionV1(code, name, versionStr, gitCommit string) ClientVersionV1 {
	commit := strings.TrimPrefix(gitCommit, "0x")
	if len(commit) >= 8 {
		commit = commit[:8]
	} else {
		commit = "00000000"
	}
	return ClientVersionV1{
		Code:    code,
		Name:    name,
		Version: versionStr,
		Commit:  "0x" + commit,
	}
}

// LocalClientVersionV1 returns the ClientVersionV1 describing this node.
func LocalClientVersionV1() ClientVersionV1 {
	return NewClientVersionV1(version.ClientCode, version.ClientName, version.VersionWithCommit(version.GitCommit), version.GitCommit)
}

type StringifiedError struct{ err error }

func NewStringifiedError(err error) *StringifiedError {
	return &StringifiedError{err: err}
}

func NewStringifiedErrorFromString(err string) *StringifiedError {
	return &StringifiedError{err: errors.New(err)}
}

func (e *StringifiedError) MarshalJSON() ([]byte, error) {
	if e.err == nil {
		return json.Marshal(nil)
	}
	return json.Marshal(e.err.Error())
}

func (e *StringifiedError) MarshalFastJSONTo(s *jsonstream.Stream) error {
	b, err := e.MarshalJSON()
	if err != nil {
		return err
	}
	s.WriteRawBytes(b)
	return nil
}

func (e *StringifiedError) UnmarshalJSON(data []byte) error {
	if len(data) == 0 || string(data) == "null" {
		return nil
	}
	var errStr string
	if err := json.Unmarshal(data, &errStr); err != nil {
		return err
	}
	e.err = errors.New(errStr)
	return nil
}

func (e *StringifiedError) Error() error {
	return e.err
}

func ConvertPayloadId(payloadId uint64) *hexutil.Bytes {
	encodedPayloadId := make([]byte, 8)
	binary.BigEndian.PutUint64(encodedPayloadId, payloadId)
	ret := hexutil.Bytes(encodedPayloadId)
	return &ret
}

func DecodePayloadID(payloadID []byte) (uint64, error) {
	if len(payloadID) != 8 {
		return 0, errors.New("invalid payload id: expected 8 bytes")
	}
	return binary.BigEndian.Uint64(payloadID), nil
}
