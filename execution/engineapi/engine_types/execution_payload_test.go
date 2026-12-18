// Copyright 2026 The Erigon Authors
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
	"encoding/json"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/types"
)

var requiredPayloadFields = []string{
	"parentHash", "feeRecipient", "stateRoot", "receiptsRoot", "logsBloom", "prevRandao", "blockNumber",
	"gasLimit", "gasUsed", "timestamp", "extraData", "baseFeePerGas", "blockHash", "transactions",
}

func payloadFields() map[string]any {
	return map[string]any{
		"parentHash":      "0x" + strings.Repeat("01", 32),
		"feeRecipient":    "0x" + strings.Repeat("02", 20),
		"stateRoot":       "0x" + strings.Repeat("03", 32),
		"receiptsRoot":    "0x" + strings.Repeat("04", 32),
		"logsBloom":       "0x" + strings.Repeat("05", 256),
		"prevRandao":      "0x" + strings.Repeat("06", 32),
		"blockNumber":     "0x7",
		"gasLimit":        "0x8",
		"gasUsed":         "0x9",
		"timestamp":       "0xa",
		"extraData":       "0x0b",
		"baseFeePerGas":   "0x10000000000000000",
		"blockHash":       "0x" + strings.Repeat("0d", 32),
		"transactions":    []any{"0x0e", "0x0f10"},
		"withdrawals":     []any{withdrawalFields()},
		"blobGasUsed":     "0x15",
		"excessBlobGas":   "0x16",
		"slotNumber":      "0x17",
		"blockAccessList": "0xc0",
	}
}

func withdrawalFields() map[string]any {
	return map[string]any{"index": "0x11", "validatorIndex": "0x12", "address": "0x" + strings.Repeat("13", 20), "amount": "0x14"}
}

func decodePayload(t *testing.T, fields map[string]any) (*ExecutionPayload, error) {
	t.Helper()
	input, err := json.Marshal(fields)
	require.NoError(t, err)
	payload := new(ExecutionPayload)
	return payload, json.Unmarshal(input, payload)
}

func TestExecutionPayloadUnmarshalJSON(t *testing.T) {
	t.Parallel()

	fields := payloadFields()
	fields["unknown"] = "ignored"
	payload, err := decodePayload(t, fields)
	require.NoError(t, err)

	blobGasUsed, excessBlobGas, slotNumber := hexutil.Uint64(0x15), hexutil.Uint64(0x16), hexutil.Uint64(0x17)
	hash := func(b string) common.Hash { return common.HexToHash(strings.Repeat(b, 32)) }
	require.Equal(t, &ExecutionPayload{
		ParentHash:      hash("01"),
		FeeRecipient:    common.HexToAddress(strings.Repeat("02", 20)),
		StateRoot:       hash("03"),
		ReceiptsRoot:    hash("04"),
		LogsBloom:       hexutil.MustDecode("0x" + strings.Repeat("05", 256)),
		PrevRandao:      hash("06"),
		BlockNumber:     7,
		GasLimit:        8,
		GasUsed:         9,
		Timestamp:       10,
		ExtraData:       hexutil.Bytes{0x0b},
		BaseFeePerGas:   (*hexutil.U256)(new(uint256.Int).Lsh(uint256.NewInt(1), 64)),
		BlockHash:       hash("0d"),
		Transactions:    []hexutil.Bytes{{0x0e}, {0x0f, 0x10}},
		Withdrawals:     []*types.Withdrawal{{Index: 0x11, Validator: 0x12, Address: common.HexToAddress(strings.Repeat("13", 20)), Amount: 0x14}},
		BlobGasUsed:     &blobGasUsed,
		ExcessBlobGas:   &excessBlobGas,
		SlotNumber:      &slotNumber,
		BlockAccessList: &hexutil.Bytes{0xc0},
	}, payload)
}

func TestExecutionPayloadRejectsMissingRequiredFields(t *testing.T) {
	t.Parallel()

	for _, field := range requiredPayloadFields {
		t.Run(field, func(t *testing.T) {
			t.Parallel()

			wantError := "missing required field '" + field + "' for ExecutionPayload"
			fields := payloadFields()
			delete(fields, field)
			_, err := decodePayload(t, fields)
			require.EqualError(t, err, wantError, "omitted")

			fields[field] = nil
			_, err = decodePayload(t, fields)
			require.EqualError(t, err, wantError, "null")

			delete(fields, field)
			fields[field+"s"] = payloadFields()[field]
			_, err = decodePayload(t, fields)
			require.EqualError(t, err, wantError, "misspelled")

			delete(fields, field+"s")
			fields[strings.ToUpper(field[:1])+field[1:]] = payloadFields()[field]
			_, err = decodePayload(t, fields)
			require.EqualError(t, err, wantError, "other case")
		})
	}

	_, err := decodePayload(t, map[string]any{})
	require.ErrorContains(t, err, "missing required field 'parentHash'")
}

func TestExecutionPayloadAcceptsExplicitZeroFields(t *testing.T) {
	t.Parallel()

	zeroHash, zeroAddress := "0x"+strings.Repeat("00", 32), "0x"+strings.Repeat("00", 20)
	payload, err := decodePayload(t, map[string]any{
		"parentHash": zeroHash, "feeRecipient": zeroAddress, "stateRoot": zeroHash, "receiptsRoot": zeroHash,
		"logsBloom": "0x", "prevRandao": zeroHash, "blockNumber": "0x0", "gasLimit": "0x0", "gasUsed": "0x0",
		"timestamp": "0x0", "extraData": "0x", "baseFeePerGas": "0x0", "blockHash": zeroHash, "transactions": []any{},
		"withdrawals": []any{map[string]any{"index": "0x0", "validatorIndex": "0x0", "address": zeroAddress, "amount": "0x0"}},
	})
	require.NoError(t, err)
	require.Equal(t, &ExecutionPayload{
		LogsBloom:     hexutil.Bytes{},
		ExtraData:     hexutil.Bytes{},
		BaseFeePerGas: new(hexutil.U256),
		Transactions:  []hexutil.Bytes{},
		Withdrawals:   []*types.Withdrawal{{}},
	}, payload)
}

// The fork decides whether these fields belong to the payload, so decoding leaves them nil for the server to check.
func TestExecutionPayloadKeepsMissingForkFieldsNil(t *testing.T) {
	t.Parallel()

	for field, isNil := range map[string]func(*ExecutionPayload) bool{
		"withdrawals":     func(p *ExecutionPayload) bool { return p.Withdrawals == nil },
		"blobGasUsed":     func(p *ExecutionPayload) bool { return p.BlobGasUsed == nil },
		"excessBlobGas":   func(p *ExecutionPayload) bool { return p.ExcessBlobGas == nil },
		"slotNumber":      func(p *ExecutionPayload) bool { return p.SlotNumber == nil },
		"blockAccessList": func(p *ExecutionPayload) bool { return p.BlockAccessList == nil },
	} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()

			fields := payloadFields()
			payload, err := decodePayload(t, fields)
			require.NoError(t, err)
			require.False(t, isNil(payload), "present")

			delete(fields, field)
			payload, err = decodePayload(t, fields)
			require.NoError(t, err)
			require.True(t, isNil(payload), "omitted")

			fields[field] = nil
			payload, err = decodePayload(t, fields)
			require.NoError(t, err)
			require.True(t, isNil(payload), "null")
		})
	}
}

func TestExecutionPayloadWithdrawalEntries(t *testing.T) {
	t.Parallel()

	for _, field := range []string{"index", "validatorIndex", "address", "amount"} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()

			wantError := "withdrawal 1: missing required field '" + field + "' for Withdrawal"
			incomplete := withdrawalFields()
			fields := payloadFields()
			fields["withdrawals"] = []any{withdrawalFields(), incomplete}
			delete(incomplete, field)
			_, err := decodePayload(t, fields)
			require.EqualError(t, err, wantError, "omitted")

			incomplete[field] = nil
			_, err = decodePayload(t, fields)
			require.EqualError(t, err, wantError, "null")

			delete(incomplete, field)
			incomplete[strings.ToUpper(field)] = withdrawalFields()[field]
			_, err = decodePayload(t, fields)
			require.EqualError(t, err, wantError, "other case")
		})
	}

	fields := payloadFields()
	fields["withdrawals"] = []any{}
	payload, err := decodePayload(t, fields)
	require.NoError(t, err)
	require.NotNil(t, payload.Withdrawals)
	require.Empty(t, payload.Withdrawals)

	// The server reports a null entry together with its index.
	fields["withdrawals"] = []any{withdrawalFields(), nil}
	payload, err = decodePayload(t, fields)
	require.NoError(t, err)
	require.Len(t, payload.Withdrawals, 2)
	require.NotNil(t, payload.Withdrawals[0])
	require.Nil(t, payload.Withdrawals[1])
}

func TestExecutionPayloadRejectsMalformedValues(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name  string
		field string
		value any
	}{
		{"short hash", "stateRoot", "0x01"},
		{"long address", "feeRecipient", "0x" + strings.Repeat("02", 21)},
		{"empty quantity", "gasUsed", "0x"},
		{"quantity with leading zero", "gasLimit", "0x08"},
		{"number instead of quantity", "timestamp", 10},
		{"quantity above 64 bits", "blockNumber", "0x10000000000000000"},
		{"base fee above 256 bits", "baseFeePerGas", "0x1" + strings.Repeat("0", 64)},
		{"odd-length data", "extraData", "0x1"},
		{"string instead of list", "transactions", "0x"},
		{"null transaction", "transactions", []any{nil}},
		{"malformed withdrawal", "withdrawals", []any{map[string]any{"index": 1}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			fields := payloadFields()
			fields[test.field] = test.value
			_, err := decodePayload(t, fields)
			require.Error(t, err)
			require.NotContains(t, err.Error(), "missing required field")
		})
	}

	encoded, err := json.Marshal(payloadFields())
	require.NoError(t, err)
	duplicate := `{"stateRoot":null,` + string(encoded[1:])
	require.ErrorContains(t, json.Unmarshal([]byte(duplicate), new(ExecutionPayload)), "duplicate")

	require.ErrorContains(t, json.Unmarshal([]byte(`[]`), new(ExecutionPayload)), "cannot unmarshal array")
	require.Error(t, json.Unmarshal([]byte(`{"parentHash":`), new(ExecutionPayload)))
}

// Erigon must accept every payload that it sends itself.
func TestExecutionPayloadJSONRoundTrip(t *testing.T) {
	t.Parallel()

	for version := clparams.BellatrixVersion; version <= clparams.GloasVersion; version++ {
		t.Run(version.String(), func(t *testing.T) {
			t.Parallel()

			empty := NewExecutionPayloadSSZ(version)
			empty.BlobGasUsed, empty.ExcessBlobGas, empty.SlotNumber = new(hexutil.Uint64), new(hexutil.Uint64), new(hexutil.Uint64)
			empty.BlockAccessList = new(hexutil.Bytes)
			encoded, err := empty.EncodeSSZ(nil)
			require.NoError(t, err)
			sent := NewExecutionPayloadSSZ(version)
			require.NoError(t, sent.DecodeSSZ(encoded, int(version)))
			require.Empty(t, sent.Transactions)
			requireAcceptedJSON(t, sent)
		})
	}

	header := &types.Header{Number: *uint256.NewInt(1), BaseFee: uint256.NewInt(1)}
	sent, err := ExecutionPayloadFromBlock(types.NewBlockWithHeader(header, nil))
	require.NoError(t, err)
	require.Nil(t, sent.ExtraData)
	requireAcceptedJSON(t, sent)
}

func requireAcceptedJSON(t *testing.T, sent *ExecutionPayload) {
	t.Helper()
	encoded, err := json.Marshal(sent)
	require.NoError(t, err)
	received := new(ExecutionPayload)
	require.NoError(t, json.Unmarshal(encoded, received))
	reencoded, err := json.Marshal(received)
	require.NoError(t, err)
	require.JSONEq(t, string(encoded), string(reencoded))
}
