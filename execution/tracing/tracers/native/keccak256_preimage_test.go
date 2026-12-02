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
	"errors"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/runtime"
)

func runKeccakTracer(t *testing.T, tracer *tracers.Tracer, code string, gas uint64) {
	t.Helper()
	cfg := &runtime.Config{ChainConfig: chain.TestChainOsakaConfig, GasLimit: gas, EVMConfig: vm.Config{Tracer: tracer.Hooks}}
	_, _, _ = runtime.Execute(common.FromHex(code), nil, cfg) // some cases fail or revert on purpose
}

func preimagesJSON(t *testing.T, preimages ...[]byte) string {
	t.Helper()
	m := make(map[common.Hash]hexutil.Bytes, len(preimages))
	for _, p := range preimages {
		m[crypto.Keccak256Hash(p)] = p
	}
	b, err := json.Marshal(m)
	require.NoError(t, err)
	return string(b)
}

func TestKeccak256PreimageTracer(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		code string
		gas  uint64
		want [][]byte
	}{
		{"no KECCAK256", "00", 100_000, nil},
		{"empty", "600060002000", 100_000, [][]byte{{}}},
		{"past the end of memory: zero padded", "600160002000", 100_000, [][]byte{{0}}},
		{"one byte", "602a600053600160002000", 100_000, [][]byte{{0x2a}}},
		{"partly past the end of memory", "602a601f536002601f2000", 100_000, [][]byte{{0x2a, 0}}},
		{"repeated hash", "6000600020600060002000", 100_000, [][]byte{{}}},
		{"same range, other bytes", "602a6000536001600020506000600053600160002000", 100_000, [][]byte{{0x2a}, {0}}},
		{"reverted", "602a600053600160002060006000fd", 100_000, [][]byte{{0x2a}}},
		{"out of gas on memory growth", "6001620fffff2000", 100_000, [][]byte{{0}}},
		{"stack underflow", "600020", 100_000, nil},
		{"ends 1 MiB past the end of memory", "621000005f2000", 10_000_000, [][]byte{make([]byte, 1<<20)}},
		{"ends more than 1 MiB past the end of memory", "6001621000012000", 100_000, nil},
		{"offset from 2^63", "600167ffffffffffffffff2000", 100_000, nil},
		{"offset plus size overflows int64", "6740000000000000006740000000000000002000", 100_000, nil},
		{"operands are cut to 64 bits", "60007f01000000000000000000000000000000000000000000000000000000000000002000", 100_000, [][]byte{{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tracer, err := tracers.New("keccak256PreimageTracer", &tracers.Context{}, nil)
			require.NoError(t, err)
			runKeccakTracer(t, tracer, tc.code, tc.gas)
			res, err := tracer.GetResult()
			require.NoError(t, err)
			require.JSONEq(t, preimagesJSON(t, tc.want...), string(res))
		})
	}
}

func TestKeccak256PreimageTracerInMux(t *testing.T) {
	t.Parallel()
	single, err := tracers.New("keccak256PreimageTracer", &tracers.Context{}, nil)
	require.NoError(t, err)
	require.True(t, single.Hooks.WantsOpcode(byte(vm.KECCAK256)))
	require.False(t, single.Hooks.WantsOpcode(byte(vm.MLOAD)))

	tracer, err := tracers.New("muxTracer", &tracers.Context{}, json.RawMessage(`{"keccak256PreimageTracer":{}}`))
	require.NoError(t, err)
	runKeccakTracer(t, tracer, "602a600053600160002060005100", 100_000)
	res, err := tracer.GetResult()
	require.NoError(t, err)
	require.JSONEq(t, `{"keccak256PreimageTracer":`+preimagesJSON(t, []byte{0x2a})+`}`, string(res))
}

func TestKeccak256PreimageTracerStop(t *testing.T) {
	t.Parallel()
	tracer, err := tracers.New("keccak256PreimageTracer", &tracers.Context{}, nil)
	require.NoError(t, err)
	stopped := errors.New("execution timeout")
	tracer.Stop(stopped)
	runKeccakTracer(t, tracer, "602a600053600160002000", 100_000)
	res, err := tracer.GetResult()
	require.ErrorIs(t, err, stopped)
	require.Nil(t, res)

	// After Stop the tracer keeps nothing more, so a stopped trace does no further copying or hashing.
	stoppedTracer := &keccak256PreimageTracer{preimages: make(map[common.Hash]hexutil.Bytes)}
	stoppedTracer.Stop(stopped)
	scope := &fakeOpContext{stack: []uint256.Int{*uint256.NewInt(32), {}}}
	stoppedTracer.OnOpcodeV2(0, byte(vm.KECCAK256), mdgas.MdGas{}, mdgas.MdGasCost{}, scope, nil, 1, nil)
	require.Empty(t, stoppedTracer.preimages)
}

// A child that runs out of gas on KECCAK256(0, size) costs about 700 gas but is recorded with size bytes of zero padding.
// The parent calls itself with 512 gas and size as calldata: first 1 MiB, then one byte less each call.
const childOOGKeccakLoop = "36602657" + "62100000" + "5b" + "80600052" + "6000600060206000600030610200f1" + "50" + "60019003" +
	"80600857" + "00" + "5b600035600020" + "00"

func TestKeccak256PreimageTracerLimit(t *testing.T) {
	t.Parallel()
	tracer, err := tracers.New("keccak256PreimageTracer", &tracers.Context{}, nil)
	require.NoError(t, err)
	runKeccakTracer(t, tracer, childOOGKeccakLoop, 60_000)
	res, err := tracer.GetResult()
	require.ErrorIs(t, err, errPreimageLimit)
	require.Nil(t, res)

	// The same loop with size always 1 MiB: the repeated preimage is kept once and counts once.
	tracer, err = tracers.New("keccak256PreimageTracer", &tracers.Context{}, nil)
	require.NoError(t, err)
	runKeccakTracer(t, tracer, "36602257"+"62100000"+"5b"+"80600052"+"6000600060206000600030610200f1"+"50"+"80600857"+"00"+"5b600035600020"+"00", 60_000)
	res, err = tracer.GetResult()
	require.NoError(t, err)
	require.JSONEq(t, preimagesJSON(t, make([]byte, 1<<20)), string(res))
}
