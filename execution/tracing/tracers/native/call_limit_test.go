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

package native

import (
	"encoding/json"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

// Call input or output past the limit stops the tracer, and both the nested and the flat tracer return only the error.
func TestCallTracerStopsAtSizeLimit(t *testing.T) {
	big := make([]byte, 1<<20)
	for _, name := range []string{"callTracer", "flatCallTracer"} {
		for _, driver := range []string{"input", "output"} {
			t.Run(name+"/"+driver, func(t *testing.T) {
				input, output := big, []byte(nil)
				if driver == "output" {
					input, output = nil, big
				}
				tracer, err := tracers.New(name, &tracers.Context{}, json.RawMessage("{}"))
				require.NoError(t, err)
				tracer.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{}},
					types.NewTransaction(0, accounts.ZeroAddress.Value(), nil, 100_000, nil, nil), accounts.ZeroAddress)
				tracer.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
				for range maxCallTraceBytes/len(big) + 2 {
					tracer.EmitEnter(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, input, mdgas.MdGas{}, uint256.Int{}, nil)
					tracer.EmitExit(1, output, mdgas.MdGasUsage{}, nil, false)
				}
				tracer.EmitExit(0, nil, mdgas.MdGasUsage{}, nil, false)
				tracer.EmitTxEnd(&types.Receipt{}, mdgas.TxnGasUsage{}, nil)
				res, err := tracer.GetResult()
				require.ErrorIs(t, err, errCallTraceLimit)
				require.Nil(t, res)
			})
		}
	}
}

// Once the limit is passed no further frame is kept, so the kept call data stays within one frame of the limit.
func TestCallTracerBoundsRetainedBytes(t *testing.T) {
	ct, err := newCallTracerObject(json.RawMessage("{}"))
	require.NoError(t, err)
	input := make([]byte, 1<<20)
	ct.OnEnterV2(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	for range maxCallTraceBytes/len(input) + 50 {
		ct.OnEnterV2(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, input, mdgas.MdGas{}, uint256.Int{}, nil)
		ct.OnExitV2(1, nil, mdgas.MdGasUsage{}, nil, false)
	}
	require.NotNil(t, ct.reason.Load())
	require.Greater(t, ct.tracedBytes, maxCallTraceBytes) // it stops just past the limit, not before it
	require.LessOrEqual(t, ct.tracedBytes, maxCallTraceBytes+len(input))
}

// The input is counted after its frame is kept, so a top-level input over the limit still leaves the root frame on the
// call stack the flat tracer reads after every enter.
func TestFlatCallTracerSurvivesRootOverLimit(t *testing.T) {
	tracer, err := tracers.New("flatCallTracer", &tracers.Context{}, json.RawMessage("{}"))
	require.NoError(t, err)
	tracer.OnTxStart(&tracing.VMContext{Rules: &chain.Rules{}},
		types.NewTransaction(0, accounts.ZeroAddress.Value(), nil, 100_000, nil, nil), accounts.ZeroAddress)
	tracer.EmitEnter(0, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, make([]byte, maxCallTraceBytes+1), mdgas.MdGas{}, uint256.Int{}, nil)
	tracer.EmitEnter(1, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	tracer.EmitExit(1, nil, mdgas.MdGasUsage{}, nil, false)
	tracer.EmitExit(0, nil, mdgas.MdGasUsage{}, nil, false)
	tracer.EmitTxEnd(&types.Receipt{}, mdgas.TxnGasUsage{}, nil)
	res, err := tracer.GetResult()
	require.ErrorIs(t, err, errCallTraceLimit)
	require.Nil(t, res)
}

// Frames still open when the tracer stops keep no output.
func TestCallTracerStoppedFramesKeepNoOutput(t *testing.T) {
	ct, err := newCallTracerObject(json.RawMessage("{}"))
	require.NoError(t, err)
	const depth = 8
	for d := range depth {
		ct.OnEnterV2(d, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, nil, mdgas.MdGas{}, uint256.Int{}, nil)
	}
	ct.OnEnterV2(depth, byte(vm.CALL), accounts.ZeroAddress, accounts.ZeroAddress, false, make([]byte, maxCallTraceBytes+1), mdgas.MdGas{}, uint256.Int{}, nil)
	require.NotNil(t, ct.reason.Load())
	kept := ct.tracedBytes
	output := make([]byte, 1<<20)
	for d := depth; d >= 1; d-- {
		ct.OnExitV2(d, output, mdgas.MdGasUsage{}, nil, false)
	}
	require.Equal(t, kept, ct.tracedBytes)
}
