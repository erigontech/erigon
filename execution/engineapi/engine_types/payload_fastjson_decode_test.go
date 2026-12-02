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

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dbg"
)

func decodePayload(t *testing.T, fast bool, input string) (ExecutionPayload, string) {
	t.Helper()
	prev := dbg.IntakeFast
	dbg.IntakeFast = fast
	defer func() { dbg.IntakeFast = prev }()
	var p ExecutionPayload
	err := p.UnmarshalJSON([]byte(input))
	if err != nil {
		return p, err.Error()
	}
	var viaJSON ExecutionPayload
	require.NoError(t, json.Unmarshal([]byte(input), &viaJSON))
	require.Equal(t, p, viaJSON)
	return p, ""
}

func TestExecutionPayloadFastDecodeMatchesGeneric(t *testing.T) {
	const head = `{"parentHash":"0x0100000000000000000000000000000000000000000000000000000000000000","blockNumber":"0x5","gasLimit":"0x1c9c380","baseFeePerGas":"0x7","logsBloom":"0x00","extraData":"0x","withdrawals":[{"index":"0x1","validatorIndex":"0x2","address":"0x0000000000000000000000000000000000000003","amount":"0x4"}]`
	for name, tail := range map[string]string{
		"txs":              `,"transactions":["0x02f8","0x","0xABcdef"],"blockAccessList":"0xc0"}`,
		"txs first":        `}`,
		"no txs":           `,"blockAccessList":null}`,
		"null txs":         `,"transactions":null}`,
		"empty txs":        `,"transactions":[]}`,
		"spaces":           ` , "transactions" : [ "0x01" , "0x0203" ] , "slotNumber" : "0x9" }`,
		"upper prefix":     `,"transactions":["0X0102"]}`,
		"bad hex":          `,"transactions":["0x0g"]}`,
		"odd length":       `,"transactions":["0x012"]}`,
		"no prefix":        `,"transactions":["0102"]}`,
		"empty string":     `,"transactions":[""]}`,
		"non-string tx":    `,"transactions":[1]}`,
		"null tx":          `,"transactions":["0x01",null]}`,
		"txs not array":    `,"transactions":"0x01"}`,
		"case-folded key":  `,"Transactions":["0x01"]}`,
		"escaped key":      `,"transactions":["0x01"]}`,
		"duplicate key":    `,"transactions":["0x01"],"transactions":["0x02"]}`,
		"bad bal":          `,"blockAccessList":"0xz0"}`,
		"bad other field":  `,"blockNumber":"0xzz","transactions":["0x01"]}`,
		"escaped tx value": `,"transactions":["0x01"]}`,
	} {
		t.Run(name, func(t *testing.T) {
			input := head + tail
			if name == "txs first" {
				input = `{"transactions":["0x01"],` + strings.TrimPrefix(head, "{") + tail
			}
			slow, slowErr := decodePayload(t, false, input)
			fast, fastErr := decodePayload(t, true, input)
			require.Equal(t, slowErr, fastErr)
			require.Equal(t, slow, fast)
		})
	}
}

func TestExecutionPayloadFastDecodeKeepsTxsApart(t *testing.T) {
	p, errStr := decodePayload(t, true, `{"transactions":["0x0102","0x0304"]}`)
	require.Empty(t, errStr)
	p.Transactions[0] = append(p.Transactions[0], 0xff)
	require.Equal(t, []byte{3, 4}, []byte(p.Transactions[1]))
}
