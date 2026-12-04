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

package logger

import (
	"bytes"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

func captureJSONLoggerStep(t *testing.T, cfg *LogConfig, scope *mockOpContext, rData []byte, err error) string {
	t.Helper()
	var buf bytes.Buffer
	l := NewJSONLogger(cfg, &buf)
	l.env = &tracing.VMContext{TransactionState: &mockIBS{}}
	l.OnOpcodeV2(42, byte(vm.SSTORE), mdgas.MdGas{Execution: 1_000_000}, mdgas.MdGasCost{Execution: 2100}, scope, rData, 3, err)
	l.OnExitV2(3, nil, mdgas.MdGasUsage{}, nil, false) // the frame of the step ends, which writes it
	return strings.TrimSuffix(buf.String(), "\n")
}

// The cases pin the shapes an EIP-3155 consumer distinguishes: a fully populated
// step, an errored step whose stack is suppressed, and a step whose stack and
// buffers are empty rather than absent.
func TestJSONLoggerStepEncoding(t *testing.T) {
	t.Parallel()

	full := &mockOpContext{
		memory: []byte{0xde, 0xad, 0xbe, 0xef},
		stack:  []uint256.Int{*uint256.NewInt(0), *uint256.NewInt(0x1234), *uint256.NewInt(1 << 40)},
	}

	assert.Equal(t,
		`{"pc":42,"op":85,"gas":"0xf4240","gasCost":"0x834","memory":"0xdeadbeef","memSize":4,`+
			`"stack":["0x0","0x1234","0x10000000000"],"returnData":"0x0102","depth":3,"refund":0,"opName":"SSTORE"}`,
		captureJSONLoggerStep(t, &LogConfig{EnableMemory: true, EnableReturnData: true}, full, []byte{0x01, 0x02}, nil))

	assert.Equal(t,
		`{"pc":42,"op":85,"gas":"0xf4240","gasCost":"0x0","memory":"0x","memSize":4,"stack":null,`+
			`"returnData":"0x","depth":3,"refund":0,"opName":"SSTORE","error":"out of gas"}`,
		captureJSONLoggerStep(t, &LogConfig{DisableStack: true}, full, nil, errors.New("out of gas")))

	assert.Equal(t,
		`{"pc":42,"op":85,"gas":"0xf4240","gasCost":"0x834","memory":"0x","memSize":0,"stack":[],`+
			`"returnData":"0x","depth":3,"refund":0,"opName":"SSTORE"}`,
		captureJSONLoggerStep(t, &LogConfig{}, &mockOpContext{}, nil, nil))
}

// The JSON logger records a halted step like the RPC logger does: the error and no cost on the
// step's own entry, and the state from before the opcode.
func TestJSONLoggerHaltedStepHasErrorAndNoCost(t *testing.T) {
	for _, tc := range haltedStepCases {
		if tc.limit != 0 {
			continue // the JSON logger has no step limit
		}
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			l := NewJSONLogger(&LogConfig{EnableMemory: true, EnableReturnData: true}, &buf)
			ibs := &mockIBS{}
			l.env = &tracing.VMContext{TransactionState: ibs, Rules: &chain.Rules{}}
			runHaltedStep(l, ibs, tc)
			l.OnExitV2(0, nil, mdgas.MdGasUsage{}, nil, false)

			var steps []map[string]json.RawMessage
			for line := range strings.Lines(buf.String()) {
				var entry map[string]json.RawMessage
				require.NoError(t, json.Unmarshal([]byte(line), &entry), "line: %s", line)
				if _, ok := entry["pc"]; ok {
					steps = append(steps, entry)
				}
			}
			require.Len(t, steps, tc.wantLogs)
			require.JSONEq(t, `"0x3"`, string(steps[0]["gasCost"]))
			require.JSONEq(t, `4`, string(steps[0]["refund"]))
			require.NotContains(t, steps[0], "error")
			step := steps[1]
			require.JSONEq(t, `7`, string(step["refund"]))
			require.JSONEq(t, `["0x5"]`, string(step["stack"]))
			require.JSONEq(t, `"0x`+strings.Repeat("11", 32)+`"`, string(step["memory"]))
			require.JSONEq(t, `"0x22"`, string(step["returnData"]))
			require.JSONEq(t, `50`, string(step["stateGasReservoir"]))
			if want := tc.wantErr(); want != nil {
				require.JSONEq(t, strconv.Quote(want.Error()), string(step["error"]))
				require.JSONEq(t, `"0x0"`, string(step["gasCost"]))
				require.NotContains(t, step, "stateGasCost")
				return
			}
			require.NotContains(t, step, "error")
			require.JSONEq(t, `"0x8"`, string(step["gasCost"]))
			require.JSONEq(t, `20`, string(step["stateGasCost"]))
		})
	}
}

func TestJSONLoggerFrameGasUsage(t *testing.T) {
	var output bytes.Buffer
	logger := NewJSONLogger(nil, &output)
	hooks := logger.Tracer().Hooks
	hooks.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{IsAmsterdam: true}},
		types.NewTransaction(0, accounts.ZeroAddress.Value(), nil, 100_000, nil, nil), accounts.ZeroAddress)
	hooks.EmitExit(0, []byte{0xab}, mdgas.MdGasUsage{Execution: 100, State: -30, StateSpill: 10}, nil, false)
	want := `{"output":"ab","gasUsed":"0x64","stateGasUsed":-30}`
	require.JSONEq(t, want, output.String())
	hooks.EmitTxEnd(&types.Receipt{GasUsed: 37_000},
		mdgas.TxnGasUsage{BlockExecutionGasUsed: 30_000, BlockStateGasUsed: 12_000, GasRefund: 5_000}, nil)
	require.JSONEq(t, want, output.String())
}

func TestJSONLoggerEndCompatibility(t *testing.T) {
	for _, tc := range []struct {
		name         string
		amsterdam    bool
		txn          bool
		stateGasUsed int64
		want         string
	}{
		{name: "pre-Amsterdam", txn: true, want: `{"output":"","gasUsed":"0x64"}`},
		{name: "standalone", amsterdam: true, stateGasUsed: -30, want: `{"output":"","gasUsed":"0x64","stateGasUsed":-30}`},
		{name: "zero frame usage", amsterdam: true, txn: true, want: `{"output":"","gasUsed":"0x64","stateGasUsed":0}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			logger := NewJSONLogger(nil, &output)
			hooks := logger.Tracer().Hooks
			var txn types.Transaction
			if tc.txn {
				txn = types.NewTransaction(0, accounts.ZeroAddress.Value(), nil, 100_000, nil, nil)
			}
			hooks.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{IsAmsterdam: tc.amsterdam}}, txn, accounts.ZeroAddress)
			hooks.EmitExit(0, nil, mdgas.MdGasUsage{Execution: 100, State: tc.stateGasUsed}, nil, false)
			require.JSONEq(t, tc.want, output.String())
		})
	}
}
