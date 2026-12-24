// Copyright 2024 The Erigon Authors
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
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/runtime"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

// mockOpContext implements tracing.OpContext for tests.
type mockOpContext struct {
	memory  []byte
	stack   []uint256.Int
	address accounts.Address
	refund  uint64
}

func (m *mockOpContext) MemoryData() []byte          { return m.memory }
func (m *mockOpContext) StackData() []uint256.Int    { return m.stack }
func (m *mockOpContext) Gas() mdgas.MdGas            { return mdgas.MdGas{} }
func (m *mockOpContext) Caller() accounts.Address    { return m.address }
func (m *mockOpContext) Address() accounts.Address   { return m.address }
func (m *mockOpContext) CallValue() uint256.Int      { return uint256.Int{} }
func (m *mockOpContext) CallInput() []byte           { return nil }
func (m *mockOpContext) Code() []byte                { return nil }
func (m *mockOpContext) CodeHash() accounts.CodeHash { return accounts.CodeHash{} }
func (m *mockOpContext) RefundBeforeOpcode() uint64  { return m.refund }

// mockIBS implements tracing.TransactionState for tests. A test can change the refund counter between steps.
type mockIBS struct {
	refund uint64
}

func (m *mockIBS) GetBalance(accounts.Address) (uint256.Int, error) { return uint256.Int{}, nil }
func (m *mockIBS) GetNonce(accounts.Address) (uint64, error)        { return 0, nil }
func (m *mockIBS) GetCode(accounts.Address) ([]byte, error)         { return nil, nil }
func (m *mockIBS) GetCodeHash(accounts.Address) (accounts.CodeHash, error) {
	return accounts.NilCodeHash, nil
}

func (m *mockIBS) GetState(accounts.Address, accounts.StorageKey) (uint256.Int, error) {
	return uint256.Int{}, nil
}
func (m *mockIBS) Exist(accounts.Address) (bool, error)             { return false, nil }
func (m *mockIBS) HasSelfdestructed(accounts.Address) (bool, error) { return false, nil }
func (m *mockIBS) GetRefund() uint64                                { return m.refund }

// captureOnOpcode runs a single OnOpcodeV2 call and returns the parsed structLog entry.
// It closes the stream the same way ExecuteTraceTx does after execution.
// storageKey/storageVal are pushed onto the stack for SSTORE (top=key, below=val).
func captureOnOpcode(t *testing.T, cfg *LogConfig, memory []byte, storageKey, storageVal *common.Hash) map[string]json.RawMessage {
	return captureOnOpcodeWithReturnData(t, cfg, memory, nil, storageKey, storageVal)
}

func captureOnOpcodeWithReturnData(t *testing.T, cfg *LogConfig, memory []byte, rData []byte, storageKey, storageVal *common.Hash) map[string]json.RawMessage {
	t.Helper()
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	l := NewJsonStreamLogger(cfg, context.Background(), stream)
	l.env = &tracing.VMContext{TransactionState: &mockIBS{}}

	scope := &mockOpContext{memory: memory}

	op := vm.MLOAD
	if storageKey != nil {
		op = vm.SSTORE
		// SSTORE reads stack[top-1]=address, stack[top-2]=value.
		var key, val uint256.Int
		key.SetBytes(storageKey[:])
		val.SetBytes(storageVal[:])
		scope.stack = []uint256.Int{val, key} // bottom=val, top=key
	}

	l.OnOpcodeV2(0, byte(op), mdgas.MdGas{Execution: 100}, mdgas.MdGasCost{Execution: 3}, scope, rData, 1, nil)

	// The EVM ends the root frame, then ExecuteTraceTx closes the stream.
	closeStreamLikeCaller(l, stream)
	stream.Flush()

	// Parse the outer object and extract the first structLog entry.
	var outer struct {
		StructLogs []map[string]json.RawMessage `json:"structLogs"`
	}
	if err := json.Unmarshal(buf.Bytes(), &outer); err != nil {
		t.Fatalf("invalid JSON output: %v\nraw: %s", err, buf.Bytes())
	}
	if len(outer.StructLogs) == 0 {
		t.Fatal("no structLog entry in output")
	}
	return outer.StructLogs[0]
}

// captureOnOpcodes runs n OnOpcodeV2 calls through a single logger and returns every
// structLog entry that made it to the stream. The pc of each step is set to its
// index so callers can assert which steps were kept.
func captureOnOpcodes(t *testing.T, cfg *LogConfig, n int) []map[string]json.RawMessage {
	t.Helper()
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	l := NewJsonStreamLogger(cfg, context.Background(), stream)
	l.env = &tracing.VMContext{TransactionState: &mockIBS{}}

	scope := &mockOpContext{}
	for i := range n {
		l.OnOpcodeV2(uint64(i), byte(vm.MLOAD), mdgas.MdGas{Execution: 100}, mdgas.MdGasCost{Execution: 3}, scope, nil, 1, nil)
	}

	// The EVM ends the root frame, then ExecuteTraceTx closes the stream.
	closeStreamLikeCaller(l, stream)
	stream.Flush()

	var outer struct {
		StructLogs []map[string]json.RawMessage `json:"structLogs"`
	}
	if err := json.Unmarshal(buf.Bytes(), &outer); err != nil {
		t.Fatalf("invalid JSON output: %v\nraw: %s", err, buf.Bytes())
	}
	return outer.StructLogs
}

// TestJsonStreamLogger_Limit verifies that LogConfig.Limit caps the number of
// structLog entries emitted by the opcode logger, as required by the TraceConfig
// `limit` field in execution-apis (src/schemas/opcode-tracer.yaml):
//
//	"Maximum number of opcode steps to capture. Zero means no limit. When the
//	 limit is reached, execution continues but no further StructLog entries are
//	 recorded."
func TestJsonStreamLogger_Limit(t *testing.T) {
	const steps = 5
	tests := []struct {
		name  string
		limit int
		want  int
	}{
		{"limit zero means unlimited", 0, steps},
		{"limit of one keeps a single entry", 1, 1},
		{"limit below step count truncates", 2, 2},
		{"limit equal to step count keeps all", steps, steps},
		{"limit above step count keeps all", steps + 3, steps},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := captureOnOpcodes(t, &LogConfig{Limit: tt.limit}, steps)
			if len(logs) != tt.want {
				t.Fatalf("structLogs count: got %d, want %d", len(logs), tt.want)
			}
			// The limit truncates the tail: the entries kept must be the first
			// ones executed, in order.
			for i, entry := range logs {
				var pc uint64
				if err := json.Unmarshal(entry["pc"], &pc); err != nil {
					t.Fatalf("cannot parse pc of entry %d: %v", i, err)
				}
				if pc != uint64(i) {
					t.Errorf("entry %d: got pc %d, want %d", i, pc, i)
				}
			}
		})
	}
}

// TestJsonStreamLogger_LimitDoesNotCorruptJSON verifies that suppressed steps emit
// nothing at all — in particular no dangling separator that would break the array.
func TestJsonStreamLogger_LimitDoesNotCorruptJSON(t *testing.T) {
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	l := NewJsonStreamLogger(&LogConfig{Limit: 1}, context.Background(), stream)
	l.env = &tracing.VMContext{TransactionState: &mockIBS{}}

	scope := &mockOpContext{}
	for i := range 4 {
		l.OnOpcodeV2(uint64(i), byte(vm.MLOAD), mdgas.MdGas{Execution: 100}, mdgas.MdGasCost{Execution: 3}, scope, nil, 1, nil)
	}
	closeStreamLikeCaller(l, stream)
	stream.Flush()

	if !json.Valid(buf.Bytes()) {
		t.Fatalf("output is not valid JSON: %s", buf.Bytes())
	}
}

// closeStreamLikeCaller ends the root frame, which writes the last step, and then writes the
// tail ExecuteTraceTx appends once execution is over: exactly one array end and one object
// end, whatever the logger emitted.
func closeStreamLikeCaller(l *JsonStreamLogger, stream *jsonstream.Stream) {
	l.OnExitV2(0, nil, mdgas.MdGasUsage{}, nil, false)
	stream.WriteArrayEnd()
	stream.Field("gas")
	stream.Uint(0)
	stream.Field("failed")
	stream.WriteBool(false)
	stream.WriteObjectEnd()
}

func TestJsonStreamLoggerStateGasCost(t *testing.T) {
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	l := NewJsonStreamLogger(&LogConfig{DisableStack: true, DisableStorage: true}, t.Context(), stream)
	l.env = &tracing.VMContext{TransactionState: &mockIBS{}}
	scope := &mockOpContext{}
	l.OnOpcodeV2(0, byte(vm.SSTORE), mdgas.MdGas{Execution: 100}, mdgas.MdGasCost{Execution: 10, State: 30}, scope, nil, 1, nil)
	l.OnOpcodeV2(1, byte(vm.SSTORE), mdgas.MdGas{Execution: 60}, mdgas.MdGasCost{Execution: 10, State: -30}, scope, nil, 1, nil)
	l.OnOpcodeV2(2, byte(vm.STOP), mdgas.MdGas{Execution: 80}, mdgas.MdGasCost{}, scope, nil, 1, nil)
	closeStreamLikeCaller(l, stream)
	require.NoError(t, stream.Flush())
	var result struct {
		StructLogs []map[string]json.RawMessage `json:"structLogs"`
	}
	require.NoError(t, json.Unmarshal(buf.Bytes(), &result))
	require.Len(t, result.StructLogs, 3)
	require.Contains(t, result.StructLogs[0], "stateGasCost")
	require.JSONEq(t, `30`, string(result.StructLogs[0]["stateGasCost"]))
	require.JSONEq(t, `10`, string(result.StructLogs[0]["gasCost"]))
	require.JSONEq(t, `-30`, string(result.StructLogs[1]["stateGasCost"]))
	require.NotContains(t, result.StructLogs[2], "stateGasCost")
}

// The structLogs prologue must be written at most once. OnExitV2 opens it too, for
// traces that captured no step, and the caller closes exactly one object and one
// array however many frames exited.
func TestJsonStreamLogger_PrologueWrittenOnce(t *testing.T) {
	dead, cancel := context.WithCancel(context.Background())
	cancel()

	tests := []struct {
		name    string
		cfg     *LogConfig
		ctx     context.Context
		opcodes int
	}{
		{"a negative limit suppresses every step", &LogConfig{Limit: -1}, context.Background(), 3},
		{"a dead context suppresses every step", &LogConfig{}, dead, 3},
		{"nothing to capture", &LogConfig{}, context.Background(), 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			stream := jsonstream.New(&buf)
			l := NewJsonStreamLogger(tt.cfg, tt.ctx, stream)
			l.env = &tracing.VMContext{TransactionState: &mockIBS{}}

			scope := &mockOpContext{}
			for i := range tt.opcodes {
				l.OnOpcodeV2(uint64(i), byte(vm.MLOAD), mdgas.MdGas{Execution: 100}, mdgas.MdGasCost{Execution: 3}, scope, nil, 1, nil)
			}
			// Two frames exit, as in any trace of a transaction that makes a call.
			l.OnExitV2(1, nil, mdgas.MdGasUsage{}, nil, false)

			closeStreamLikeCaller(l, stream)
			require.NoError(t, stream.Flush())
			require.True(t, json.Valid(buf.Bytes()), "output is not valid JSON: %s", buf.Bytes())
		})
	}
}

// A step recorded after a frame exit must land in the array that exit opened.
// The separator has to follow the steps written, not the prologue: keyed on the
// prologue it would put a comma into an array still empty.
func TestJsonStreamLogger_SeparatorFollowsStepsNotPrologue(t *testing.T) {
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	l := NewJsonStreamLogger(&LogConfig{DisableStack: true, DisableStorage: true}, context.Background(), stream)
	l.env = &tracing.VMContext{TransactionState: &mockIBS{}}

	l.OnExitV2(1, nil, mdgas.MdGasUsage{}, nil, false)
	l.OnOpcodeV2(0, byte(vm.MLOAD), mdgas.MdGas{Execution: 100}, mdgas.MdGasCost{Execution: 3}, &mockOpContext{}, nil, 1, nil)

	closeStreamLikeCaller(l, stream)
	require.NoError(t, stream.Flush())

	var decoded struct {
		StructLogs []map[string]any `json:"structLogs"`
	}
	require.NoError(t, json.Unmarshal(buf.Bytes(), &decoded), "produced %s", buf.Bytes())
	require.Len(t, decoded.StructLogs, 1)
}

// TestJsonStreamLogger_MemoryEncoding verifies that memory words are emitted as
// 0x-prefixed 64-char hex strings and that a partial last word is padded to 32 bytes.
func TestJsonStreamLogger_MemoryEncoding(t *testing.T) {
	zeros64 := "0x" + strings.Repeat("00", 32)
	tests := []struct {
		name   string
		memory []byte
		want   []string
	}{
		{
			name:   "full 32-byte word",
			memory: bytes.Repeat([]byte{0xab}, 32),
			want:   []string{"0x" + strings.Repeat("ab", 32)},
		},
		{
			name:   "partial last word padded to 32 bytes",
			memory: []byte{0xaa, 0xbb},
			want:   []string{"0xaabb" + strings.Repeat("00", 30)},
		},
		{
			name: "two full words",
			memory: func() []byte {
				b := make([]byte, 64)
				b[0] = 0x01
				b[32] = 0x02
				return b
			}(),
			want: []string{
				"0x01" + strings.Repeat("00", 31),
				"0x02" + strings.Repeat("00", 31),
			},
		},
		{
			name: "two full words plus partial third",
			memory: func() []byte {
				b := make([]byte, 65)
				b[64] = 0xff
				return b
			}(),
			want: []string{
				zeros64,
				zeros64,
				"0xff" + strings.Repeat("00", 31),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			obj := captureOnOpcode(t, &LogConfig{EnableMemory: true}, tt.memory, nil, nil)
			raw, ok := obj["memory"]
			if !ok {
				t.Fatal("missing 'memory' field")
			}
			var got []string
			if err := json.Unmarshal(raw, &got); err != nil {
				t.Fatalf("cannot parse memory: %v", err)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("memory word count: got %d, want %d\ngot: %v", len(got), len(tt.want), got)
			}
			for i := range tt.want {
				if got[i] != tt.want[i] {
					t.Errorf("word[%d]: got %s, want %s", i, got[i], tt.want[i])
				}
			}
		})
	}
}

// TestJsonStreamLogger_StorageEncoding verifies that storage keys and values are
// emitted with the 0x prefix.
func TestJsonStreamLogger_StorageEncoding(t *testing.T) {
	key := common.BigToHash(common.Big1)
	val := common.BigToHash(common.Big2)

	obj := captureOnOpcode(t, nil, nil, &key, &val)

	raw, ok := obj["storage"]
	if !ok {
		t.Fatal("missing 'storage' field")
	}
	var storage map[string]string
	if err := json.Unmarshal(raw, &storage); err != nil {
		t.Fatalf("cannot parse storage: %v", err)
	}
	wantKey := "0x0000000000000000000000000000000000000000000000000000000000000001"
	wantVal := "0x0000000000000000000000000000000000000000000000000000000000000002"
	gotVal, found := storage[wantKey]
	if !found {
		t.Fatalf("storage key %s not found; got: %v", wantKey, storage)
	}
	if gotVal != wantVal {
		t.Errorf("storage value: got %s, want %s", gotVal, wantVal)
	}
}

// TestJsonStreamLogger_EnableMemory verifies that the memory field is present when
// EnableMemory is true and absent when false (the default).
func TestJsonStreamLogger_EnableMemory(t *testing.T) {
	mem := bytes.Repeat([]byte{0xab}, 32)

	t.Run("enableMemory=true includes memory field", func(t *testing.T) {
		obj := captureOnOpcode(t, &LogConfig{EnableMemory: true}, mem, nil, nil)
		if _, ok := obj["memory"]; !ok {
			t.Error("expected 'memory' field to be present, but it was absent")
		}
	})

	t.Run("enableMemory=false excludes memory field", func(t *testing.T) {
		obj := captureOnOpcode(t, &LogConfig{EnableMemory: false}, mem, nil, nil)
		if _, ok := obj["memory"]; ok {
			t.Error("expected 'memory' field to be absent, but it was present")
		}
	})

	t.Run("enableMemory=true with empty memory excludes memory field", func(t *testing.T) {
		obj := captureOnOpcode(t, &LogConfig{EnableMemory: true}, nil, nil, nil)
		if _, ok := obj["memory"]; ok {
			t.Error("expected 'memory' field to be absent when memory is empty, but it was present")
		}
	})
}

// TestJsonStreamLogger_EnableReturnData verifies that the returnData field is present
// when EnableReturnData is true and absent when false (the default).
func TestJsonStreamLogger_EnableReturnData(t *testing.T) {
	rData := []byte{0xde, 0xad, 0xbe, 0xef}

	t.Run("enableReturnData=true includes returnData field", func(t *testing.T) {
		obj := captureOnOpcodeWithReturnData(t, &LogConfig{EnableReturnData: true}, nil, rData, nil, nil)
		raw, ok := obj["returnData"]
		if !ok {
			t.Fatal("expected 'returnData' field to be present, but it was absent")
		}
		var got string
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("cannot parse returnData: %v", err)
		}
		if got != "0xdeadbeef" {
			t.Errorf("returnData: got %s, want 0xdeadbeef", got)
		}
	})

	t.Run("enableReturnData=false excludes returnData field", func(t *testing.T) {
		obj := captureOnOpcodeWithReturnData(t, &LogConfig{EnableReturnData: false}, nil, rData, nil, nil)
		if _, ok := obj["returnData"]; ok {
			t.Error("expected 'returnData' field to be absent, but it was present")
		}
	})
}

// TestJsonStreamLogger_StorageEncodingManyKeys covers the separator handling when
// more than one slot is emitted; a single-entry object never writes one.
func TestJsonStreamLogger_StorageEncodingManyKeys(t *testing.T) {
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	l := NewJsonStreamLogger(&LogConfig{}, context.Background(), stream)
	l.env = &tracing.VMContext{TransactionState: &mockIBS{}}

	scope := &mockOpContext{}
	want := map[string]string{}
	for i := range 4 {
		key := common.BigToHash(big.NewInt(int64(i + 1)))
		val := common.BigToHash(big.NewInt(int64(100 + i)))
		scope.stack = []uint256.Int{*new(uint256.Int).SetBytes(val[:]), *new(uint256.Int).SetBytes(key[:])}
		l.OnOpcodeV2(uint64(i), byte(vm.SSTORE), mdgas.MdGas{Execution: 100}, mdgas.MdGasCost{Execution: 3}, scope, nil, 1, nil)
		want["0x"+hex.EncodeToString(key[:])] = "0x" + hex.EncodeToString(val[:])
	}

	// Close the way the production epilogue does: ClosePending would repair an
	// imbalance into valid JSON and hide exactly what this pins.
	closeStreamLikeCaller(l, stream)
	require.NoError(t, stream.Flush())
	require.True(t, json.Valid(buf.Bytes()), "output is not valid JSON: %s", buf.Bytes())

	var out struct {
		StructLogs []struct {
			Storage map[string]string `json:"storage"`
		} `json:"structLogs"`
	}
	require.NoError(t, json.Unmarshal(buf.Bytes(), &out))
	require.NotEmpty(t, out.StructLogs)

	// Storage accumulates, so the last step carries every pair and exercises
	// three separators.
	require.Equal(t, want, out.StructLogs[len(out.StructLogs)-1].Storage)
}

// TestJsonStreamLogger_StorageWithMemory drives both users of hexEncodeBuf in a
// single step, which is what the aliasing in hexWithPrefix depends on.
func TestJsonStreamLogger_StorageWithMemory(t *testing.T) {
	key := common.BigToHash(common.Big1)
	val := common.BigToHash(common.Big2)
	scope := &mockOpContext{
		memory: bytes.Repeat([]byte{0xcd}, 64),
		stack:  []uint256.Int{*new(uint256.Int).SetBytes(val[:]), *new(uint256.Int).SetBytes(key[:])},
	}

	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	l := NewJsonStreamLogger(&LogConfig{EnableMemory: true}, context.Background(), stream)
	l.env = &tracing.VMContext{TransactionState: &mockIBS{}}
	l.OnOpcodeV2(0, byte(vm.SSTORE), mdgas.MdGas{Execution: 100}, mdgas.MdGasCost{Execution: 3}, scope, nil, 1, nil)
	closeStreamLikeCaller(l, stream)
	require.NoError(t, stream.Flush())

	var out struct {
		StructLogs []struct {
			Memory  []string          `json:"memory"`
			Storage map[string]string `json:"storage"`
		} `json:"structLogs"`
	}
	require.NoError(t, json.Unmarshal(buf.Bytes(), &out), "output: %s", buf.Bytes())
	require.Len(t, out.StructLogs, 1)

	word := "0x" + strings.Repeat("cd", 32)
	require.Equal(t, []string{word, word}, out.StructLogs[0].Memory)
	require.Equal(t, map[string]string{
		"0x" + hex.EncodeToString(key[:]): "0x" + hex.EncodeToString(val[:]),
	}, out.StructLogs[0].Storage)
}

// TestJsonStreamLogger_ClosePendingAfterMemory pins that writing memory words keeps
// the stream's auto-close stack balanced: one word spans three stream calls, and
// only the first may consume a pending comma or field.
func TestJsonStreamLogger_ClosePendingAfterMemory(t *testing.T) {
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	l := NewJsonStreamLogger(&LogConfig{EnableMemory: true}, context.Background(), stream)
	l.env = &tracing.VMContext{TransactionState: &mockIBS{}}

	scope := &mockOpContext{memory: bytes.Repeat([]byte{0xab}, 32*4)}
	for i := range 3 {
		l.OnOpcodeV2(uint64(i), byte(vm.MLOAD), mdgas.MdGas{Execution: 100}, mdgas.MdGasCost{Execution: 3}, scope, nil, 1, nil)
	}

	require.NoError(t, stream.ClosePending(0))
	require.NoError(t, stream.Flush())
	require.True(t, json.Valid(buf.Bytes()), "output is not valid JSON: %s", buf.Bytes())
}

// countingWriter discards but records how much a response actually produced,
// and how many separate Write calls it took to deliver it.
type countingWriter struct {
	n      int64
	writes int
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.n += int64(len(p))
	w.writes++
	return len(p), nil
}

// largeTrace drives the logger over enough opcodes to produce a response far
// larger than any buffer, reporting the bytes written, the peak buffer, and
// how many separate writes reached the underlying io.Writer.
func largeTrace(tb testing.TB, steps int, cfg *LogConfig) (produced int64, peakBuffer, writes int) {
	tb.Helper()
	var out countingWriter
	stream := jsonstream.New(&out)
	l := NewJsonStreamLogger(cfg, context.Background(), stream)
	l.env = &tracing.VMContext{TransactionState: &mockIBS{}}

	key := common.BigToHash(common.Big1)
	val := common.BigToHash(common.Big2)
	scope := &mockOpContext{
		memory: bytes.Repeat([]byte{0xab}, 4096),
		stack:  []uint256.Int{*new(uint256.Int).SetBytes(val[:]), *new(uint256.Int).SetBytes(key[:])},
	}
	for i := range steps {
		l.OnOpcodeV2(uint64(i), byte(vm.SSTORE), mdgas.MdGas{Execution: 100}, mdgas.MdGasCost{Execution: 3}, scope, nil, 1, nil)
		if n := len(stream.Buffer()); n > peakBuffer {
			peakBuffer = n
		}
	}
	closeStreamLikeCaller(l, stream)
	require.NoError(tb, stream.Flush())
	return out.n, peakBuffer, out.writes
}

// TestJsonStreamLogger_LargeTraceStaysBounded covers the case streaming exists
// for: one transaction whose trace dwarfs any buffer. Nothing in the RPC layer
// flushes inside a transaction, so the stream has to do it. Memory tracing used
// to bound it by accident, because memory words went through Write, which
// flushed per 32-byte word; with memory off nothing drained at all.
func TestJsonStreamLogger_LargeTraceStaysBounded(t *testing.T) {
	for name, cfg := range map[string]*LogConfig{
		"storage only":   {},
		"memory enabled": {EnableMemory: true},
	} {
		t.Run(name, func(t *testing.T) {
			steps := 20_000
			produced, peak, writes := largeTrace(t, steps, cfg)
			require.Greater(t, produced, int64(1<<20), "the trace must dwarf the buffer to mean anything")
			require.Less(t, peak, 4*jsonstream.FlushThreshold,
				"buffer peaked at %d for a %dMB response", peak, produced>>20)
			require.Less(t, writes, steps,
				"%d writes for %d steps: memory words must batch through the buffer, not forward one write per word", writes, steps)
		})
	}
}

// A step larger than FlushThreshold, written after its capture, still streams out in pieces: the
// stream's buffer does not grow to hold the whole step.
func TestJsonStreamLogger_LargeStepStaysBounded(t *testing.T) {
	var out countingWriter
	stream := jsonstream.New(&out)
	l := NewJsonStreamLogger(&LogConfig{EnableMemory: true}, t.Context(), stream)
	l.env = &tracing.VMContext{TransactionState: &mockIBS{}}
	scope := &mockOpContext{memory: bytes.Repeat([]byte{0xab}, jsonstream.FlushThreshold)}
	l.OnOpcodeV2(0, byte(vm.MLOAD), mdgas.MdGas{Execution: 100}, mdgas.MdGasCost{Execution: 3}, scope, nil, 1, nil)
	l.OnExitV2(0, nil, mdgas.MdGasUsage{}, nil, false)
	require.Greater(t, out.n, int64(2*jsonstream.FlushThreshold))
	require.Less(t, cap(stream.Buffer()), 2*jsonstream.FlushThreshold)
}

// TestStackJSONMatchesUint256Hex pins the stack encoding against uint256.Hex,
// which the RPC output has to stay byte-identical to. The interesting cases are
// the nibble boundaries: Hex counts nibbles, not bytes, so 0xf is one digit and
// 0x10 is two.
func TestStackJSONMatchesUint256Hex(t *testing.T) {
	var s stackJSON
	for _, str := range []string{
		"0", "1", "f", "10", "ff", "100",
		"1234567890abcdef",
		"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
		"0000000000000000000000000000000000000000000000000000000000000001",
		"8000000000000000000000000000000000000000000000000000000000000000",
	} {
		v := new(uint256.Int).SetBytes(common.FromHex("0x" + str))
		require.Equal(t, `["`+v.Hex()+`"]`, string(s.encode([]uint256.Int{*v})), "value 0x%s", str)
	}
}

// Consecutive steps reuse a slot's encoding while its value is unchanged, so a
// slot whose value changes, including back to zero, must be re-encoded.
func TestJsonStreamLogger_StackFollowsValueChanges(t *testing.T) {
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	l := NewJsonStreamLogger(&LogConfig{DisableStorage: true}, context.Background(), stream)
	l.env = &tracing.VMContext{TransactionState: &mockIBS{}}

	steps := [][]uint64{{0, 1}, {0, 1}, {0, 2}, {5, 0}, {5, 0, 7}, {5, 9, 7}, {5}, {}, {3}}
	for i, step := range steps {
		stack := make([]uint256.Int, len(step))
		for j, v := range step {
			stack[j].SetUint64(v)
		}
		l.OnOpcodeV2(uint64(i), byte(vm.ADD), mdgas.MdGas{Execution: 100}, mdgas.MdGasCost{Execution: 3}, &mockOpContext{stack: stack}, nil, 1, nil)
	}
	closeStreamLikeCaller(l, stream)
	require.NoError(t, stream.Flush())

	var decoded struct {
		StructLogs []struct {
			Stack []string `json:"stack"`
		} `json:"structLogs"`
	}
	require.NoError(t, json.Unmarshal(buf.Bytes(), &decoded), "produced %s", buf.Bytes())
	require.Len(t, decoded.StructLogs, len(steps))
	for i, step := range steps {
		want := make([]string, len(step))
		for j, v := range step {
			want[j] = uint256.NewInt(v).Hex()
		}
		require.Equal(t, want, decoded.StructLogs[i].Stack, "step %d", i)
	}
}

func TestJsonStreamLogger_HaltedStorageStepIsNotRecorded(t *testing.T) {
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	l := NewJsonStreamLogger(nil, t.Context(), stream)
	l.env = &tracing.VMContext{TransactionState: &mockIBS{}}

	haltedSstore := &mockOpContext{stack: []uint256.Int{*uint256.NewInt(7), *uint256.NewInt(1)}}
	haltedSload := &mockOpContext{stack: []uint256.Int{*uint256.NewInt(3)}}
	sstore := &mockOpContext{stack: []uint256.Int{*uint256.NewInt(9), *uint256.NewInt(2)}}
	l.OnOpcodeV2(0, byte(vm.SSTORE), mdgas.MdGas{Execution: 100}, mdgas.MdGasCost{}, haltedSstore, nil, 1, vm.ErrWriteProtection)
	l.OnOpcodeV2(1, byte(vm.SLOAD), mdgas.MdGas{Execution: 100}, mdgas.MdGasCost{}, haltedSload, nil, 1, vm.ErrOutOfGas)
	l.OnOpcodeV2(2, byte(vm.SSTORE), mdgas.MdGas{Execution: 100}, mdgas.MdGasCost{}, sstore, nil, 1, nil)
	closeStreamLikeCaller(l, stream)
	require.NoError(t, stream.Flush())

	var result struct {
		StructLogs []map[string]json.RawMessage `json:"structLogs"`
	}
	require.NoError(t, json.Unmarshal(buf.Bytes(), &result))
	require.Len(t, result.StructLogs, 3)
	require.NotContains(t, result.StructLogs[0], "storage")
	require.NotContains(t, result.StructLogs[1], "storage")
	require.JSONEq(t, `{"0x0000000000000000000000000000000000000000000000000000000000000002":"0x0000000000000000000000000000000000000000000000000000000000000009"}`,
		string(result.StructLogs[2]["storage"]))
}

// haltedStepCase is a step at pc 1 at depth 1, after a PUSH1 at pc 0, with the events the
// interpreter can send for it.
type haltedStepCase struct {
	name     string
	op       vm.OpCode
	stepErr  error  // error of the opcode hook: a halt found before the opcode runs
	fault    error  // error of the fault hook: a halt found while the opcode runs
	written  bool   // the step is already written when the fault arrives
	differs  string // which of the fault's "pc", "op" or "depth" differs from the step
	limit    int
	halted   bool
	wantLogs int
}

var haltedStepCases = []haltedStepCase{
	{name: "halt while the opcode runs", op: vm.JUMP, fault: vm.ErrInvalidJump, halted: true, wantLogs: 2},
	{name: "halt before the opcode runs", op: vm.SSTORE, stepErr: vm.ErrOutOfGas, halted: true, wantLogs: 2},
	{name: "completed REVERT", op: vm.REVERT, fault: vm.ErrExecutionReverted, wantLogs: 2},
	{name: "fault after the step was written", op: vm.CALL, fault: vm.ErrOutOfGas, written: true, wantLogs: 2},
	{name: "fault at another pc", op: vm.JUMP, fault: vm.ErrInvalidJump, differs: "pc", wantLogs: 2},
	{name: "fault of another opcode", op: vm.JUMP, fault: vm.ErrInvalidJump, differs: "op", wantLogs: 2},
	{name: "fault at another depth", op: vm.JUMP, fault: vm.ErrInvalidJump, differs: "depth", wantLogs: 2},
	{name: "fault of a step past the limit", op: vm.JUMP, fault: vm.ErrInvalidJump, limit: 1, wantLogs: 1},
}

// stepHooks are the hooks of a logger that record steps.
type stepHooks interface {
	OnOpcodeV2(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope tracing.OpContext, rData []byte, depth int, err error)
	OnFaultV2(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope tracing.OpContext, depth int, err error)
	OnExitV2(depth int, output []byte, gasUsed mdgas.MdGasUsage, err error, reverted bool)
}

// runHaltedStep sends the events of tc to l. The refund is 4 at the first step and 7 at the
// second; what the opcode changes after the capture of the second step must not reach its entry.
func runHaltedStep(l stepHooks, ts *mockIBS, tc haltedStepCase) {
	rData := []byte{0x22}
	scope := &mockOpContext{stack: []uint256.Int{*uint256.NewInt(5)}, memory: bytes.Repeat([]byte{0x11}, 32)}
	ts.refund, scope.refund = 4, 4
	l.OnOpcodeV2(0, byte(vm.PUSH1), mdgas.MdGas{Execution: 100, State: 50}, mdgas.MdGasCost{Execution: 3}, scope, rData, 1, nil)
	ts.refund, scope.refund = 7, 7
	l.OnOpcodeV2(1, byte(tc.op), mdgas.MdGas{Execution: 97, State: 50}, mdgas.MdGasCost{Execution: 8, State: 20}, scope, rData, 1, tc.stepErr)
	scope.stack = nil
	scope.memory[0], rData[0] = 0xff, 0xff
	ts.refund, scope.refund = 9, 9
	if tc.written {
		l.OnExitV2(1, nil, mdgas.MdGasUsage{}, nil, false) // a child frame of the step ends
	}
	if tc.fault != nil {
		pc, op, depth := uint64(1), tc.op, 1
		switch tc.differs {
		case "pc":
			pc = 7
		case "op":
			op = vm.JUMPI
		case "depth":
			depth = 2
		}
		l.OnFaultV2(pc, byte(op), mdgas.MdGas{}, mdgas.MdGasCost{}, scope, depth, vm.VMErrorFromErr(tc.fault))
	}
}

// wantErr is the error that the entry of the step of tc must have, or nil.
func (tc haltedStepCase) wantErr() error {
	switch {
	case !tc.halted:
		return nil
	case tc.stepErr != nil:
		return tc.stepErr
	}
	return tc.fault
}

// A step whose opcode halts its frame has the error and no cost on its own entry, whether the
// interpreter finds the halt before the opcode runs or while it runs. The entry keeps the state
// from before the opcode. A REVERT that completes is not a halt.
func TestJsonStreamLogger_HaltedStepHasErrorAndNoCost(t *testing.T) {
	for _, tc := range haltedStepCases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			stream := jsonstream.New(&buf)
			l := NewJsonStreamLogger(&LogConfig{Limit: tc.limit, DisableStorage: true, EnableMemory: true, EnableReturnData: true}, t.Context(), stream)
			ts := &mockIBS{}
			l.env = &tracing.VMContext{TransactionState: ts}
			runHaltedStep(l, ts, tc)
			closeStreamLikeCaller(l, stream)
			require.NoError(t, stream.Flush())

			var result struct {
				StructLogs []map[string]json.RawMessage `json:"structLogs"`
			}
			require.NoError(t, json.Unmarshal(buf.Bytes(), &result), "output: %s", buf.Bytes())
			require.Len(t, result.StructLogs, tc.wantLogs)
			require.JSONEq(t, `3`, string(result.StructLogs[0]["gasCost"]))
			require.JSONEq(t, `4`, string(result.StructLogs[0]["refund"]))
			require.NotContains(t, result.StructLogs[0], "error")
			if tc.wantLogs == 1 {
				return
			}
			step := result.StructLogs[1]
			require.JSONEq(t, `7`, string(step["refund"]))
			require.JSONEq(t, `["0x5"]`, string(step["stack"]))
			require.JSONEq(t, `["0x`+strings.Repeat("11", 32)+`"]`, string(step["memory"]))
			require.JSONEq(t, `"0x22"`, string(step["returnData"]))
			require.JSONEq(t, `50`, string(step["stateGasReservoir"]))
			if want := tc.wantErr(); want != nil {
				var msg string
				require.NoError(t, json.Unmarshal(step["error"], &msg))
				require.Equal(t, want.Error(), msg)
				require.JSONEq(t, `0`, string(step["gasCost"]))
				require.NotContains(t, step, "stateGasCost")
				return
			}
			require.NotContains(t, step, "error")
			require.JSONEq(t, `8`, string(step["gasCost"]))
			require.JSONEq(t, `20`, string(step["stateGasCost"]))
		})
	}
}

// The logger writes a CALL or CREATE step when its child frame ends, so it relies on the
// interpreter never reporting a fault for that opcode afterwards. Every call and create
// opcode is run here with a child that returns, reverts, or halts before or while its opcode
// runs, and no fault may follow the exit of a child of the faulted step.
func TestNoFaultAfterChildFrameExits(t *testing.T) {
	push := func(b []byte) []byte { return append([]byte{byte(vm.PUSH1) + byte(len(b)-1)}, b...) }
	// store puts b at the end of the first memory word.
	store := func(b []byte) []byte {
		return append(push(b), byte(vm.PUSH0), byte(vm.MSTORE))
	}
	initCodeFor := func(code []byte) []byte {
		return append(store(code), byte(vm.PUSH1), byte(len(code)), byte(vm.PUSH1), byte(32-len(code)), byte(vm.RETURN))
	}
	children := map[string][]byte{
		"returns":          {byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.RETURN)},
		"reverts":          {byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.REVERT)},
		"halts while run":  {byte(vm.PUSH1), 5, byte(vm.JUMP)},
		"halts before run": {byte(vm.INVALID)},
	}
	createCode := func(init []byte, op vm.OpCode) []byte {
		code := store(init)
		if op == vm.CREATE2 {
			code = append(code, byte(vm.PUSH0))
		}
		return append(code, byte(vm.PUSH1), byte(len(init)), byte(vm.PUSH1), byte(32-len(init)), byte(vm.PUSH0), byte(op))
	}
	faults := 0
	for name, child := range children {
		for _, op := range []vm.OpCode{vm.CALL, vm.CALLCODE, vm.DELEGATECALL, vm.STATICCALL, vm.CREATE, vm.CREATE2} {
			t.Run(name+"/"+op.String(), func(t *testing.T) {
				var code []byte
				if op == vm.CREATE || op == vm.CREATE2 {
					code = createCode(child, op)
				} else {
					// Deploy the child, then call it with no arguments.
					code = append(createCode(initCodeFor(child), vm.CREATE), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.PUSH0))
					addr := byte(vm.DUP5)
					if op == vm.CALL || op == vm.CALLCODE {
						code, addr = append(code, byte(vm.PUSH0)), byte(vm.DUP6)
					}
					code = append(code, addr, byte(vm.GAS), byte(op))
				}
				code = append(code, byte(vm.STOP))
				type event struct {
					kind  string
					depth int
				}
				var events []event
				hooks := &tracing.Hooks{
					OnOpcodeV2: func(_ uint64, _ byte, _ mdgas.MdGas, _ mdgas.MdGasCost, _ tracing.OpContext, _ []byte, depth int, _ error) {
						events = append(events, event{"opcode", depth})
					},
					OnFaultV2: func(_ uint64, _ byte, _ mdgas.MdGas, _ mdgas.MdGasCost, _ tracing.OpContext, depth int, _ error) {
						events = append(events, event{"fault", depth})
					},
					OnExitV2: func(int, []byte, mdgas.MdGasUsage, error, bool) { events = append(events, event{kind: "exit"}) },
				}
				_, _, err := runtime.Execute(code, nil, &runtime.Config{ChainConfig: chain.TestChainOsakaConfig, GasLimit: 1_000_000, EVMConfig: vm.Config{Tracer: hooks}})
				require.NoError(t, err)
				for i, e := range events {
					if e.kind != "fault" {
						continue
					}
					faults++
					for j := i - 1; j >= 0 && (events[j].kind != "opcode" || events[j].depth != e.depth); j-- {
						require.NotEqual(t, "exit", events[j].kind, "a fault at depth %d after a child frame of its step ended", e.depth)
					}
				}
			})
		}
	}
	require.Positive(t, faults, "the children that halt while their opcode runs report a fault")
}

// traceCode runs code through the interpreter with the RPC logger and returns its steps.
func traceCode(t *testing.T, config *chain.Config, code []byte) []map[string]json.RawMessage {
	t.Helper()
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	l := NewJsonStreamLogger(&LogConfig{DisableStack: true, DisableStorage: true}, t.Context(), stream)
	_, _, _ = runtime.Execute(code, nil, &runtime.Config{ChainConfig: config, GasLimit: 100_000, EVMConfig: vm.Config{Tracer: l.Tracer().Hooks}})
	closeStreamLikeCaller(l, stream)
	require.NoError(t, stream.Flush())
	var result struct {
		StructLogs []map[string]json.RawMessage `json:"structLogs"`
	}
	require.NoError(t, json.Unmarshal(buf.Bytes(), &result), "output: %s", buf.Bytes())
	return result.StructLogs
}

// The refund of a step is the transaction's counter before the step, so a change that the
// gas of an SSTORE makes shows from the next step.
func TestJsonStreamLogger_RefundBeforeStep(t *testing.T) {
	code := []byte{
		byte(vm.PUSH1), 1, byte(vm.PUSH0), byte(vm.SSTORE), // sets a slot that is zero at the start
		byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.SSTORE), // restores its zero
		byte(vm.STOP),
	}
	steps := traceCode(t, chain.TestChainOsakaConfig, code)
	require.Len(t, steps, 7)
	for i, step := range steps[:6] {
		require.NotContains(t, step, "refund", "step %d", i)
	}
	require.JSONEq(t, fmt.Sprint(params.SstoreWriteCreateEIP2929), string(steps[6]["refund"]))
}

// The op of a step is named from the opcode set of the fork. A byte that the fork does not define
// reads "opcode 0x.. not defined", while INVALID and an invalid immediate keep their names.
func TestJsonStreamLogger_OpNameFollowsFork(t *testing.T) {
	prague := chain.TestChainOsakaConfig.Copy()
	prague.OsakaTime = nil
	for _, tc := range []struct {
		name   string
		config *chain.Config
		code   []byte // the step checked is the last opcode
		op     string
		halted bool
	}{
		{"PUSH0 before Shanghai", chain.TestChainBerlinConfig, []byte{byte(vm.PUSH0)}, "opcode 0x5f not defined", true},
		{"PUSH0 at Osaka", chain.TestChainOsakaConfig, []byte{byte(vm.PUSH0)}, "PUSH0", false},
		{"CLZ at Prague", prague, []byte{byte(vm.PUSH0), byte(vm.CLZ)}, "opcode 0x1e not defined", true},
		{"CLZ at Osaka", chain.TestChainOsakaConfig, []byte{byte(vm.PUSH0), byte(vm.CLZ)}, "CLZ", false},
		{"DUPN at Osaka", chain.TestChainOsakaConfig, []byte{byte(vm.DUPN)}, "opcode 0xe6 not defined", true},
		{"undefined at every fork", chain.TestChainOsakaConfig, []byte{0x0c}, "opcode 0xc not defined", true},
		{"INVALID", chain.TestChainOsakaConfig, []byte{byte(vm.INVALID)}, "INVALID", true},
		{"DIFFICULTY before the merge", chain.TestChainBerlinConfig, []byte{byte(vm.DIFFICULTY)}, "DIFFICULTY", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pc := fmt.Sprint(len(tc.code) - 1)
			var step map[string]json.RawMessage
			for _, s := range traceCode(t, tc.config, tc.code) {
				if string(s["pc"]) == pc {
					step = s
				}
			}
			require.NotNil(t, step)
			require.JSONEq(t, `"`+tc.op+`"`, string(step["op"]))
			require.Equal(t, tc.halted, step["error"] != nil)
		})
	}
}

// An invalid immediate halts DUPN, which stays defined and keeps its name.
func TestJsonStreamLogger_InvalidImmediateKeepsOpName(t *testing.T) {
	steps := traceCode(t, chain.AllProtocolChanges, []byte{byte(vm.DUPN), 100})
	require.Len(t, steps, 1)
	require.JSONEq(t, `"DUPN"`, string(steps[0]["op"]))
	require.Contains(t, steps[0], "error")
}

// The members of a step keep their order and encoding byte for byte, with every optional
// member present and with the stack switched off.
func TestJsonStreamLogger_StepBytes(t *testing.T) {
	halt := errors.New(`stack "underflow"`)
	tests := []struct {
		name string
		cfg  LogConfig
		want string
	}{
		{
			name: "all members",
			cfg:  LogConfig{EnableMemory: true, EnableReturnData: true},
			want: `{"structLogs":[` +
				`{"pc":0,"op":"PUSH1","gas":100,"gasCost":3,"stateGasReservoir":50,"depth":1,"refund":4,"stack":["0x5"],"memory":["0x` + strings.Repeat("11", 32) + `"],"returnData":"0x22"},` +
				`{"pc":2,"op":"SSTORE","gas":97,"gasCost":8,"stateGasCost":-20,"stateGasReservoir":50,"depth":1,"refund":4,"stack":["0x7","0x5"],"memory":["0x` + strings.Repeat("11", 32) + `"],"returnData":"0x22","storage":{"0x0000000000000000000000000000000000000000000000000000000000000005":"0x0000000000000000000000000000000000000000000000000000000000000007"}},` +
				`{"pc":3,"op":"POP","gas":89,"gasCost":0,"depth":2,"error":"stack \"underflow\"","stack":[],"memory":["0x` + strings.Repeat("11", 32) + `"],"returnData":"0x22"}` +
				`],"gas":0,"failed":false}`,
		},
		{
			name: "no stack",
			cfg:  LogConfig{DisableStack: true, DisableStorage: true},
			want: `{"structLogs":[` +
				`{"pc":0,"op":"PUSH1","gas":100,"gasCost":3,"stateGasReservoir":50,"depth":1,"refund":4},` +
				`{"pc":2,"op":"SSTORE","gas":97,"gasCost":8,"stateGasCost":-20,"stateGasReservoir":50,"depth":1,"refund":4},` +
				`{"pc":3,"op":"POP","gas":89,"gasCost":0,"depth":2,"error":"stack \"underflow\""}` +
				`],"gas":0,"failed":false}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			stream := jsonstream.New(&buf)
			l := NewJsonStreamLogger(&tt.cfg, t.Context(), stream)
			l.env = &tracing.VMContext{TransactionState: &mockIBS{}}
			rData := []byte{0x22}
			scope := &mockOpContext{stack: []uint256.Int{*uint256.NewInt(5)}, memory: bytes.Repeat([]byte{0x11}, 32), refund: 4}
			l.OnOpcodeV2(0, byte(vm.PUSH1), mdgas.MdGas{Execution: 100, State: 50}, mdgas.MdGasCost{Execution: 3}, scope, rData, 1, nil)
			scope.stack = []uint256.Int{*uint256.NewInt(7), *uint256.NewInt(5)}
			l.OnOpcodeV2(2, byte(vm.SSTORE), mdgas.MdGas{Execution: 97, State: 50}, mdgas.MdGasCost{Execution: 8, State: -20}, scope, rData, 1, nil)
			scope.stack, scope.refund = nil, 0
			l.OnOpcodeV2(3, byte(vm.POP), mdgas.MdGas{Execution: 89}, mdgas.MdGasCost{Execution: 2}, scope, rData, 2, halt)
			closeStreamLikeCaller(l, stream)
			require.NoError(t, stream.Flush())
			require.Equal(t, tt.want, buf.String())
		})
	}
}

// Each contract reports only the slots it read or wrote, whatever other contracts and steps
// without storage ran in between.
func TestJsonStreamLogger_StorageIsPerContract(t *testing.T) {
	var buf bytes.Buffer
	stream := jsonstream.New(&buf)
	l := NewJsonStreamLogger(&LogConfig{DisableStack: true}, t.Context(), stream)
	l.env = &tracing.VMContext{TransactionState: &mockIBS{}}
	a := &mockOpContext{address: accounts.InternAddress(common.HexToAddress("0xa"))}
	b := &mockOpContext{address: accounts.InternAddress(common.HexToAddress("0xb"))}
	gas, cost := mdgas.MdGas{Execution: 100}, mdgas.MdGasCost{Execution: 3}

	l.OnOpcodeV2(0, byte(vm.ADD), gas, cost, a, nil, 1, nil)
	a.stack = []uint256.Int{*uint256.NewInt(5)}
	l.OnOpcodeV2(1, byte(vm.SLOAD), gas, cost, a, nil, 1, nil)
	b.stack = []uint256.Int{*uint256.NewInt(9), *uint256.NewInt(6)}
	l.OnOpcodeV2(0, byte(vm.SSTORE), gas, cost, b, nil, 2, nil)
	a.stack = []uint256.Int{*uint256.NewInt(7)}
	l.OnOpcodeV2(2, byte(vm.SLOAD), gas, cost, a, nil, 1, nil)
	closeStreamLikeCaller(l, stream)
	require.NoError(t, stream.Flush())

	var result struct {
		StructLogs []map[string]json.RawMessage `json:"structLogs"`
	}
	require.NoError(t, json.Unmarshal(buf.Bytes(), &result), "output: %s", buf.Bytes())
	require.Len(t, result.StructLogs, 4)
	slot := func(n byte) string { return common.BytesToHash([]byte{n}).Hex() }
	require.NotContains(t, result.StructLogs[0], "storage")
	require.JSONEq(t, `{"`+slot(5)+`":"`+slot(0)+`"}`, string(result.StructLogs[1]["storage"]))
	require.JSONEq(t, `{"`+slot(6)+`":"`+slot(9)+`"}`, string(result.StructLogs[2]["storage"]))
	require.JSONEq(t, `{"`+slot(5)+`":"`+slot(0)+`","`+slot(7)+`":"`+slot(0)+`"}`, string(result.StructLogs[3]["storage"]))
}
