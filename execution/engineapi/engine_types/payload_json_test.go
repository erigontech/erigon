package engine_types

import (
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/types"
)

func testPayloadJSON(t *testing.T) string {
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
			var got ExecutionPayload
			err := jsonv2.Unmarshal([]byte(input), &got)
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
	rest, f, ok := cutHexFields([]byte(testPayloadJSON(t)))
	require.True(t, ok)
	require.Equal(t, []hexutil.Bytes{{0x01, 0x02}, {0x03}}, f.txs)
	require.Equal(t, hexutil.Bytes{0xc0}, *f.bal)
	require.NotContains(t, string(rest), "transactions")
	require.NotContains(t, string(rest), "blockAccessList")
	require.True(t, json.Valid(rest))
}
