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

	// After Stop the tracer keeps nothing more, so a stopped trace does no further copying or hashing.
	stoppedTracer := &keccak256PreimageTracer{preimages: make(map[common.Hash]hexutil.Bytes)}
	stoppedTracer.Stop(stopped)
	scope := &fakeOpContext{stack: []uint256.Int{*uint256.NewInt(32), {}}}
	stoppedTracer.OnOpcodeV2(0, byte(vm.KECCAK256), mdgas.MdGas{}, mdgas.MdGasCost{}, scope, nil, 1, nil)
	require.Empty(t, stoppedTracer.preimages)
}

// A new preimage counts once in full, and the zero padding of a failed operation on every call.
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
		{"new preimage in memory", 4, []byte{1, 2, 3, 4}, nil, 4},
		{"same preimage in memory", 4, []byte{1, 2, 3, 4}, nil, 4},
		{"new padded preimage of a failed operation", 8, nil, failed, 12},
		{"same padded preimage of a failed operation", 8, nil, failed, 20},
		{"new padded preimage of a successful operation", 16, nil, nil, 36},
		{"same padded preimage of a successful operation", 16, nil, nil, 36},
		{"new preimage of a failed operation partly past memory", 8, []byte{1, 2, 3, 4}, failed, 44},
		{"same preimage of a failed operation partly past memory", 8, []byte{1, 2, 3, 4}, failed, 48},
	} {
		scope := &fakeOpContext{stack: []uint256.Int{*uint256.NewInt(step.size), {}}, memory: step.memory}
		tracer.OnOpcodeV2(0, byte(vm.KECCAK256), mdgas.MdGas{}, mdgas.MdGasCost{}, scope, nil, 1, step.err)
		require.Equal(t, step.want, tracer.recordedBytes, step.name)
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
	t.Parallel()
	for _, tc := range []struct {
		name    string
		code    string
		gas     uint64
		want    [][]byte
		wantErr bool
	}{
		{"distinct padded preimages past the limit", childOOGKeccakLoop, 60_000, nil, true},
		// About 53 MiB of padded preimages, each counted once, stay under the limit.
		{"distinct padded preimages under the limit", childOOGKeccakLoop, 35_000, zeroPreimages(53), false},
		// The padding of a failed operation counts on every call, so the loop reaches the limit too.
		{"same padded preimage repeated", childOOGKeccakSameSize, 60_000, nil, true},
		// Only the zero bytes of the copy count, not the distance to the offset: about 70 calls stay under the limit.
		{"padding at an offset past memory", childOOGKeccakPastMemory, 50_000, [][]byte{{0}}, false},
		// A successful operation paid for its memory growth, so its padding counts once: about 2,600 calls of 32 KiB.
		{"same padded preimage repeated by successful calls", childKeccakSameSize, 30_000_000, [][]byte{make([]byte, 1<<15)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tracer, err := tracers.New("keccak256PreimageTracer", &tracers.Context{}, nil)
			require.NoError(t, err)
			runKeccakTracer(t, tracer, tc.code, tc.gas)
			res, err := tracer.GetResult()
			if tc.wantErr {
				require.ErrorIs(t, err, errPreimageLimit)
				require.Nil(t, res)
				return
			}
			require.NoError(t, err)
			if want := preimagesJSON(t, tc.want...); want != string(res) { // tens of MB: report the sizes, not the text
				t.Fatalf("result differs: got %d bytes, want %d", len(res), len(want))
			}
		})
	}
}

// Preimages read from memory count once each, since gas pays for hashing bytes already in memory. Distinct ones still
// reach the limit, while the same one repeated about 70 times, past the limit if each counted, keeps one preimage.
func TestKeccak256PreimageTracerMemoryPreimages(t *testing.T) {
	t.Parallel()
	repeated := make([]byte, 1<<20) // the MSTORE that grows memory leaves 1 in the last byte
	repeated[len(repeated)-1] = 1
	for _, tc := range []struct {
		name    string
		code    string // MSTORE at 1 MiB - 32 grows memory to 1 MiB, then KECCAK256(0, 1 MiB) in a loop until out of gas
		want    []byte
		wantErr bool
	}{
		{"distinct: a counter in the first word", "6001620fffe0525f5b805f52621000005f2050600101600856", nil, true},
		{"repeated", "6001620fffe0525b621000005f2050600756", repeated, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tracer, err := tracers.New("keccak256PreimageTracer", &tracers.Context{}, nil)
			require.NoError(t, err)
			runKeccakTracer(t, tracer, tc.code, 16_000_000)
			res, err := tracer.GetResult()
			if tc.wantErr {
				require.ErrorIs(t, err, errPreimageLimit)
				require.Nil(t, res)
				return
			}
			require.NoError(t, err)
			if want := preimagesJSON(t, tc.want); want != string(res) { // megabytes: report the sizes, not the text
				t.Fatalf("result differs: got %d bytes, want %d", len(res), len(want))
			}
		})
	}
}
