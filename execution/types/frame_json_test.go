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

package types

import (
	"bytes"
	"encoding/json"
	"math"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

func TestFrameJSONMatchesMarshal(t *testing.T) {
	t.Parallel()
	target := common.Address{1}
	maxValue := *new(uint256.Int).SetAllOne()
	limits := mdgas.MdGas{Execution: math.MaxUint64, State: math.MaxUint64 - 1}
	timestamp := hexutil.Uint64(42)
	for name, value := range map[string]jsonstream.Marshaler{
		"nil frames":     Frames(nil),
		"empty frames":   Frames{},
		"frames":         Frames{{}, {Mode: FrameSender, Flags: 4, Target: &target, Limits: limits, Value: maxValue, Data: []byte{0, 0xff}}},
		"nil receipts":   FrameReceipts(nil),
		"empty receipts": FrameReceipts{},
		"receipts": FrameReceipts{{}, {Logs: Logs{}}, {
			Status: ReceiptStatusSuccessful, GasUsed: limits,
			Logs: Logs{nil, {
				Address: target, Topics: []common.Hash{{2}}, Data: []byte{0, 0xff},
				BlockNumber: 3, TxHash: common.Hash{4}, TxIndex: 5, BlockHash: common.Hash{6},
				Index: 7, Removed: true, BlockTimestamp: &timestamp,
			}},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			want, err := json.Marshal(value)
			require.NoError(t, err)
			got, err := jsonstream.Marshal(value)
			require.NoError(t, err)
			require.Equal(t, string(want), string(got))
		})
	}
}

func TestFrameJSONFieldNames(t *testing.T) {
	t.Parallel()
	target := common.Address{1}
	frame := Frame{Mode: FrameSender, Target: &target, Limits: mdgas.MdGas{Execution: 100, State: 200}, Value: *uint256.NewInt(3), Data: []byte{4}}
	data, err := json.Marshal(frame)
	require.NoError(t, err)
	require.JSONEq(t, `{"mode":"0x2","flags":"0x0","target":"0x0100000000000000000000000000000000000000","executionGas":"0x64","stateGas":"0xc8","value":"0x3","data":"0x04"}`, string(data))
	var decodedFrame Frame
	require.NoError(t, json.Unmarshal(data, &decodedFrame))
	require.Equal(t, frame, decodedFrame)

	receipt := FrameReceipt{Status: ReceiptStatusSuccessful, GasUsed: mdgas.MdGas{Execution: 100, State: 200}, Logs: Logs{}}
	data, err = json.Marshal(receipt)
	require.NoError(t, err)
	require.JSONEq(t, `{"status":"0x1","gasUsed":"0x12c","executionGasUsed":"0x64","stateGasUsed":"0xc8","logs":[]}`, string(data))
	var decodedReceipt FrameReceipt
	require.NoError(t, json.Unmarshal(data, &decodedReceipt))
	require.Equal(t, receipt, decodedReceipt)
}

func TestFrameJSONRequiresFields(t *testing.T) {
	t.Parallel()
	frame := `{"mode":"0x2","flags":"0x0","target":null,"executionGas":"0x0","stateGas":"0x0","value":"0x0","data":"0x"}`
	for _, field := range []string{"mode", "flags", "executionGas", "stateGas", "value", "data"} {
		t.Run(field, func(t *testing.T) {
			var decoded Frame
			require.Error(t, json.Unmarshal(withoutJSONField(t, frame, field), &decoded))
		})
	}
	t.Run("legacy names", func(t *testing.T) {
		var decoded Frame
		require.Error(t, json.Unmarshal([]byte(`{"mode":"0x2","flags":"0x0","target":null,"gasLimit":"0x64","stateGasLimit":"0x0","value":"0x0","data":"0x"}`), &decoded))
	})
	t.Run("target is optional", func(t *testing.T) {
		var decoded Frame
		require.NoError(t, json.Unmarshal(withoutJSONField(t, frame, "target"), &decoded))
		require.Nil(t, decoded.Target)
	})
}

func TestFrameReceiptJSONRequiresFields(t *testing.T) {
	t.Parallel()
	receipt := `{"status":"0x2","gasUsed":"0x0","executionGasUsed":"0x0","stateGasUsed":"0x0","logs":[]}`
	for _, field := range []string{"status", "gasUsed", "executionGasUsed", "stateGasUsed", "logs"} {
		t.Run(field, func(t *testing.T) {
			var decoded FrameReceipt
			require.Error(t, json.Unmarshal(withoutJSONField(t, receipt, field), &decoded))
		})
	}
}

func TestFrameReceiptJSONRejectsInconsistentGasUsed(t *testing.T) {
	t.Parallel()
	for name, input := range map[string]string{
		"total mismatch":    `{"status":"0x1","gasUsed":"0x12d","executionGasUsed":"0x64","stateGasUsed":"0xc8","logs":[]}`,
		"legacy array":      `{"status":"0x1","gasUsed":["0x64","0xc8"],"logs":[]}`,
		"overflowing total": `{"status":"0x1","gasUsed":"0x0","executionGasUsed":"0xffffffffffffffff","stateGasUsed":"0x1","logs":[]}`,
	} {
		t.Run(name, func(t *testing.T) {
			var receipt FrameReceipt
			require.Error(t, json.Unmarshal([]byte(input), &receipt))
		})
	}
}

func withoutJSONField(t *testing.T, object, field string) []byte {
	t.Helper()
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(object), &fields))
	require.Contains(t, fields, field)
	delete(fields, field)
	out, err := json.Marshal(fields)
	require.NoError(t, err)
	return out
}

func TestFrameJSONStreamsLargeArrays(t *testing.T) {
	t.Parallel()
	frames := make(Frames, 64)
	for i := range frames {
		frames[i].Data = make([]byte, 8192)
	}
	logs := make(Logs, 2048)
	for i := range logs {
		logs[i] = &Log{Data: make([]byte, 256)}
	}
	for name, value := range map[string]jsonstream.Marshaler{
		"frames":   frames,
		"receipts": FrameReceipts{{Status: ReceiptStatusSuccessful, Logs: logs}},
	} {
		t.Run(name, func(t *testing.T) {
			want, err := json.Marshal(value)
			require.NoError(t, err)
			require.Greater(t, len(want), 2*jsonstream.FlushThreshold)
			var out frameJSONWriter
			require.NoError(t, jsonstream.MarshalTo(&out, value))
			require.Equal(t, string(want), out.String())
			require.Less(t, out.largest, 2*jsonstream.FlushThreshold, "large arrays must be written in chunks")
		})
	}
}

type frameJSONWriter struct {
	bytes.Buffer
	largest int
}

func (w *frameJSONWriter) Write(p []byte) (int, error) {
	w.largest = max(w.largest, len(p))
	return w.Buffer.Write(p)
}
