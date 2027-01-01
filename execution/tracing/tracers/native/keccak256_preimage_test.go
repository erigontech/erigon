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
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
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
		{"pads more than 1 MiB", "621000015f2000", 100_000, nil},
		{"one byte more than 1 MiB past the end of memory", "6001621000012000", 100_000, [][]byte{{0}}},
		{"offset from 2^63", "600167ffffffffffffffff2000", 100_000, nil},
		{"empty at offset 2^63", "5f6780000000000000002000", 100_000, [][]byte{{}}},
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
			require.Equal(t, preimagesJSON(t, tc.want...), string(res))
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
	require.Equal(t, `{"keccak256PreimageTracer":`+preimagesJSON(t, []byte{0x2a})+`}`, string(res))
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
}

// A new preimage counts once as its entry in the result, "0x<hash>":"0x<preimage>" and a comma: 74 bytes and two per
// preimage byte. The zero padding of a failed operation counts on every call.
func TestKeccak256PreimageTracerRecordedBytes(t *testing.T) {
	t.Parallel()
	tracer := &keccak256PreimageTracer{preimages: make(map[common.Hash]hexutil.Bytes)}
	failed := errors.New("out of gas")
	for _, step := range []struct {
		name   string
		size   uint64
		memory []byte
		err    error
		want   int
	}{
		{"new preimage in memory", 4, []byte{1, 2, 3, 4}, nil, 82},
		{"same preimage in memory", 4, []byte{1, 2, 3, 4}, nil, 82},
		{"new padded preimage of a failed operation", 8, nil, failed, 172},
		{"same padded preimage of a failed operation", 8, nil, failed, 180},
		{"new padded preimage of a successful operation", 16, nil, nil, 286},
		{"same padded preimage of a successful operation", 16, nil, nil, 286},
		{"new preimage of a failed operation partly past memory", 8, []byte{1, 2, 3, 4}, failed, 376},
		{"same preimage of a failed operation partly past memory", 8, []byte{1, 2, 3, 4}, failed, 380},
	} {
		scope := &fakeOpContext{stack: []uint256.Int{*uint256.NewInt(step.size), {}}, memory: step.memory}
		tracer.OnOpcodeV2(0, byte(vm.KECCAK256), mdgas.MdGas{}, mdgas.MdGasCost{}, scope, nil, 1, step.err)
		require.Equal(t, step.want, tracer.recordedBytes, step.name)
	}
	// The result is the count less the 12 bytes of repeated padding and the last comma, plus its braces.
	res, err := tracer.GetResult()
	require.NoError(t, err)
	require.Len(t, res, 380-12+len("{}")-len(","))

	// A count of exactly the limit is kept, and the next new preimage stops the tracer. A later stop, such as the request
	// deadline, keeps that reason.
	tracer.recordedBytes = maxTraceBytes - 82
	tracer.OnOpcodeV2(0, byte(vm.KECCAK256), mdgas.MdGas{}, mdgas.MdGasCost{}, &fakeOpContext{stack: []uint256.Int{*uint256.NewInt(4), {}}, memory: []byte{5, 6, 7, 8}}, nil, 1, nil)
	require.Nil(t, tracer.reason.Load())
	tracer.OnOpcodeV2(0, byte(vm.KECCAK256), mdgas.MdGas{}, mdgas.MdGasCost{}, &fakeOpContext{stack: []uint256.Int{*uint256.NewInt(1), {}}, memory: []byte{9}}, nil, 1, nil)
	tracer.Stop(errors.New("execution timeout"))
	_, err = tracer.GetResult()
	require.EqualError(t, err, "trace exceeds the size limit")
}

// An empty input reads no memory, so a failed KECCAK256 records the empty preimage without padding at any offset.
func TestKeccak256PreimageTracerEmptyInputFarPastMemory(t *testing.T) {
	t.Parallel()
	failed := errors.New("out of gas")
	for _, offset := range []uint64{64, 1 << 63, math.MaxUint64} {
		tracer := &keccak256PreimageTracer{preimages: make(map[common.Hash]hexutil.Bytes)}
		scope := &fakeOpContext{stack: []uint256.Int{{}, *uint256.NewInt(offset)}, memory: make([]byte, 32)}
		for range 2 {
			tracer.OnOpcodeV2(0, byte(vm.KECCAK256), mdgas.MdGas{}, mdgas.MdGasCost{}, scope, nil, 1, failed)
			require.Nil(t, tracer.reason.Load(), "offset %d", offset)
			require.Equal(t, preimageEntrySize(nil), tracer.recordedBytes, "offset %d", offset)
		}
	}
}

// A child that runs out of gas on KECCAK256(0, size) costs about 700 gas but is recorded with size bytes of zero padding.
// The parent calls itself with 512 gas and size as calldata: first 1 MiB, then one byte less each call.
const childOOGKeccakLoop = "36602657" + "62100000" + "5b" + "80600052" + "6000600060206000600030610200f1" + "50" + "60019003" +
	"80600857" + "00" + "5b600035600020" + "00"

// childOOGKeccakSameSize is childOOGKeccakLoop with size always 1 MiB, so every child hashes the same padded preimage.
const childOOGKeccakSameSize = "36602257" + "62100000" + "5b" + "80600052" + "6000600060206000600030610200f1" + "50" +
	"80600857" + "00" + "5b600035600020" + "00"

// childOOGKeccakPastMemory is childOOGKeccakSameSize with each child running KECCAK256(1 MiB - 1, 1): one zero byte of
// padding, at an offset 1 MiB past its empty memory.
const childOOGKeccakPastMemory = "36602257" + "62100000" + "5b" + "80600052" + "6000600060206000600030610200f1" + "50" +
	"80600857" + "00" + "5b6001620fffff20" + "00"

// childKeccakSameSize is childOOGKeccakSameSize with size 32 KiB and 20480 gas per child, so every child pays for its
// memory growth and hashes the same padded preimage.
const childKeccakSameSize = "36602157" + "618000" + "5b" + "80600052" + "6000600060206000600030615000f1" + "50" +
	"80600757" + "00" + "5b600035600020" + "00"

// zeroPreimages returns the n zero preimages childOOGKeccakLoop records: 1 MiB, 1 MiB - 1, ... bytes.
func zeroPreimages(n int) [][]byte {
	preimages := make([][]byte, n)
	for i := range preimages {
		preimages[i] = make([]byte, 1<<20-i)
	}
	return preimages
}

func TestKeccak256PreimageTracerLimit(t *testing.T) {
	repeated := make([]byte, 1<<20) // the MSTORE that grows memory leaves 1 in the last byte
	repeated[len(repeated)-1] = 1
	for _, tc := range []struct {
		name    string
		code    string
		gas     uint64
		want    [][]byte
		wantErr error
	}{
		// 32 padded preimages of about 1 MiB hold 32 MiB of data, but their entries count the limit and 1,376 bytes.
		{"distinct padded preimages past the limit", childOOGKeccakLoop, 21_250, nil, errTraceLimit},
		// 31 padded preimages of about 1 MiB, each counted once, give a result of about 62 MiB.
		{"distinct padded preimages under the limit", childOOGKeccakLoop, 20_500, zeroPreimages(31), nil},
		// The padding of a failed operation counts on every call, so the loop reaches the limit too.
		{"same padded preimage repeated", childOOGKeccakSameSize, 60_000, nil, errTraceLimit},
		// Only the zero bytes of the copy count, not the distance to the offset: about 70 calls stay under the limit.
		{"padding at an offset past memory", childOOGKeccakPastMemory, 50_000, [][]byte{{0}}, nil},
		// A successful operation paid for its memory growth, so its padding counts once: about 2,600 calls of 32 KiB.
		{"same padded preimage repeated by successful calls", childKeccakSameSize, 30_000_000, [][]byte{make([]byte, 1<<15)}, nil},
		// Preimages read from memory count once each, since gas pays for hashing bytes already in memory: an MSTORE at
		// 1 MiB - 32 grows memory to 1 MiB, then KECCAK256(0, 1 MiB) runs in a loop until out of gas. Distinct ones still
		// reach the limit, while the same one repeated about 70 times, past the limit if each counted, keeps one preimage.
		{"distinct memory preimages: a counter in the first word", "6001620fffe0525f5b805f52621000005f2050600101600856", 16_000_000, nil, errTraceLimit},
		{"repeated memory preimage", "6001620fffe0525b621000005f2050600756", 16_000_000, [][]byte{repeated}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracer := &keccak256PreimageTracer{preimages: make(map[common.Hash]hexutil.Bytes)}
			runKeccakTracer(t, &tracers.Tracer{Hooks: &tracing.Hooks{OnOpcodeV2: tracer.OnOpcodeV2, OnOpcodeMask: keccak256Opcodes}}, tc.code, tc.gas)
			if tc.wantErr != nil {
				require.NotNil(t, tracer.reason.Load())
				require.ErrorIs(t, *tracer.reason.Load(), tc.wantErr)
				// The stop reason is the answer, so no buffer is sized for the preimages kept before the stop.
				require.Zero(t, testing.AllocsPerRun(100, func() { _, _ = tracer.GetResult() }))
				return
			}
			require.Nil(t, tracer.reason.Load())
			require.Len(t, tracer.preimages, len(tc.want))
			for _, p := range tc.want {
				require.True(t, bytes.Equal(p, tracer.preimages[crypto.Keccak256Hash(p)]), "preimage of %d bytes", len(p))
			}
		})
	}
}
