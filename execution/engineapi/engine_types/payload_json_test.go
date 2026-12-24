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

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/types"
)

func testPayloadJSON(t testing.TB) string {
	t.Helper()
	zero := hexutil.Uint64(0)
	bal := hexutil.Bytes{0xc0}
	enc, err := json.Marshal(&ExecutionPayload{
		LogsBloom:       make([]byte, 256),
		ExtraData:       []byte{},
		BaseFeePerGas:   (*hexutil.U256)(uint256.NewInt(7)),
		Transactions:    []hexutil.Bytes{{0x01, 0x02}, {0x03}},
		Withdrawals:     []*types.Withdrawal{{Index: 1, Address: common.Address{0x1}}},
		BlobGasUsed:     &zero,
		ExcessBlobGas:   &zero,
		BlockAccessList: &bal,
	})
	require.NoError(t, err)
	return string(enc)
}

// decodeWithoutFastPath decodes as ExecutionPayload.UnmarshalJSON did before it decoded the hex fields itself.
func decodeWithoutFastPath(input string) (*ExecutionPayload, error) {
	var p ExecutionPayload
	return &p, p.unmarshalJSON([]byte(input), payloadHexFields{})
}

func TestExecutionPayloadUnmarshalJSONMatchesSlowPath(t *testing.T) {
	payload := testPayloadJSON(t)
	for name, input := range map[string]string{
		"plain":               payload,
		"spaces":              strings.ReplaceAll(strings.ReplaceAll(payload, `,`, " ,\n "), `:`, " : "),
		"no transactions":     strings.Replace(payload, `"transactions":["0x0102","0x03"]`, `"transactions":null`, 1),
		"empty transactions":  strings.Replace(payload, `"transactions":["0x0102","0x03"]`, `"transactions":[]`, 1),
		"duplicate field":     strings.Replace(payload, `{`, `{"transactions":[],`, 1),
		"escaped field name":  strings.Replace(payload, `"transactions"`, `"\u0074ransactions"`, 1),
		"escaped hex":         strings.Replace(payload, `"0x0102"`, `"0x01\u00302"`, 1),
		"bad hex":             strings.Replace(payload, `"0x0102"`, `"0x01zz"`, 1),
		"odd hex":             strings.Replace(payload, `"0x0102"`, `"0x010"`, 1),
		"number transaction":  strings.Replace(payload, `"0x0102"`, `1`, 1),
		"null transaction":    strings.Replace(payload, `"0x0102"`, `null`, 1),
		"null access list":    strings.Replace(payload, `"blockAccessList":"0xc0"`, `"blockAccessList":null`, 1),
		"bad access list":     strings.Replace(payload, `"blockAccessList":"0xc0"`, `"blockAccessList":"c0"`, 1),
		"access list twice":   strings.Replace(payload, `{`, `{"blockAccessList":"0x01",`, 1),
		"transactions object": strings.Replace(payload, `"transactions":["0x0102","0x03"]`, `"transactions":{}`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			want, wantErr := decodeWithoutFastPath(input)
			// The rpc server calls UnmarshalJSON directly, so jsonv2.Unmarshal's check for duplicate names does not run.
			var got ExecutionPayload
			err := got.UnmarshalJSON([]byte(input))
			if wantErr != nil {
				require.Error(t, err)
				require.Contains(t, err.Error(), wantErr.Error())
				return
			}
			require.NoError(t, err)
			require.Equal(t, want, &got)
		})
	}
}

func TestCutHexFieldsTakesPlainFields(t *testing.T) {
	rest, f := cutHexFields([]byte(testPayloadJSON(t)))
	require.Equal(t, []hexutil.Bytes{{0x01, 0x02}, {0x03}}, f.txs)
	require.Equal(t, hexutil.Bytes{0xc0}, *f.bal)
	require.NotContains(t, string(rest), "transactions")
	require.NotContains(t, string(rest), "blockAccessList")
	require.True(t, json.Valid(rest))
}

// The rpc server hands UnmarshalJSON a subslice of the request, whose capacity runs past the payload.
func TestExecutionPayloadUnmarshalJSONSubslice(t *testing.T) {
	payload := testPayloadJSON(t)
	frame := []byte(`[` + payload + `,{"transactions":["0xff"]}]`)
	want, err := decodeWithoutFastPath(payload)
	require.NoError(t, err)
	var got ExecutionPayload
	require.NoError(t, got.UnmarshalJSON(frame[1:1+len(payload)]))
	require.Equal(t, want, &got)
}

func FuzzExecutionPayloadUnmarshalJSON(f *testing.F) {
	payload := testPayloadJSON(f)
	f.Add(payload)
	f.Add(strings.Replace(payload, `"0x0102"`, `"0x01\u00302"`, 1))
	f.Add(strings.Replace(payload, `{`, `{"transactions":[],`, 1))
	f.Add(strings.Replace(payload, `{`, `{"\u0062lockAccessList":"0x01",`, 1))
	f.Add(strings.Replace(payload, `"blockAccessList":"0xc0"`, `"blockAccessList":null`, 1))
	f.Fuzz(func(t *testing.T, input string) {
		if !json.Valid([]byte(input)) {
			return // UnmarshalJSON is given valid JSON only
		}
		want, wantErr := decodeWithoutFastPath(input)
		var got ExecutionPayload
		err := got.UnmarshalJSON([]byte(input))
		if (err == nil) != (wantErr == nil) {
			t.Fatalf("fast path err %v, slow path err %v", err, wantErr)
		}
		if err == nil {
			require.Equal(t, want, &got)
		}
	})
}
