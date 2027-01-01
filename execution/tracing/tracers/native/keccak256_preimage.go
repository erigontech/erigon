// Copyright 2025 The go-ethereum Authors
// (original work)
// Copyright 2026 The Erigon Authors
// (modifications)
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
	"maps"
	"slices"
	"sync/atomic"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

func init() {
	register("keccak256PreimageTracer", newKeccak256PreimageTracer)
}

var keccak256Opcodes = tracing.NewOpcodeMask(byte(vm.KECCAK256))

// keccak256PreimageTracer maps the hash of each KECCAK256 operation of a transaction to its preimage. It sees an
// operation before it runs, so it also records one that then fails or is reverted.
type keccak256PreimageTracer struct {
	preimages map[common.Hash]hexutil.Bytes
	// recordedBytes is the size of the result so far, as maxTraceBytes counts it: each new preimage at the size of its
	// entry. A KECCAK256 that runs out of gas on memory growth is still recorded, with up to 1 MiB of zero padding that
	// gas does not pay for, so a repeat of such an operation counts its padding again.
	recordedBytes int
	reason        atomic.Pointer[error]
}

func newKeccak256PreimageTracer(_ *tracers.Context, _ json.RawMessage) (*tracers.Tracer, error) {
	t := &keccak256PreimageTracer{preimages: make(map[common.Hash]hexutil.Bytes)}
	return &tracers.Tracer{
		Hooks: &tracing.Hooks{
			OnOpcodeV2:   t.OnOpcodeV2,
			OnOpcodeMask: keccak256Opcodes,
		},
		GetResult:         t.GetResult,
		MarshalFastJSONTo: t.MarshalFastJSONTo,
		Stop:              t.Stop,
	}, nil
}

// OnOpcodeV2 checks the opcode as well: the opcode mask only filters the interpreter, and a wrapping tracer forwards
// every opcode.
func (t *keccak256PreimageTracer) OnOpcodeV2(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope tracing.OpContext, rData []byte, depth int, err error) {
	if op != byte(vm.KECCAK256) || t.reason.Load() != nil {
		return
	}
	preimage, inMemory, unpaid, ok := readKeccakPreimage(scope, err)
	if !ok || !reserveTraceBytes(&t.recordedBytes, unpaid, t.Stop) {
		return
	}
	hash := crypto.Keccak256Hash(preimage)
	if _, ok := t.preimages[hash]; ok {
		return
	}
	if !reserveTraceBytes(&t.recordedBytes, preimageEntrySize(preimage)-unpaid, t.Stop) {
		return
	}
	if inMemory {
		preimage = bytes.Clone(preimage)
	}
	t.preimages[hash] = preimage
}

// readKeccakPreimage reads the input of a KECCAK256 operation that has not run yet: a slice of memory, or a zero-padded
// copy when the input ends past memory. unpaid is the size of that padding when the operation failed, as it never paid
// for the memory growth behind it. ok is false on a stack underflow or an input that cannot be read.
func readKeccakPreimage(scope tracing.OpContext, err error) (preimage []byte, inMemory bool, unpaid int, ok bool) {
	stack := scope.StackData()
	if len(stack) < 2 { // the operation fails with a stack underflow
		return nil, false, 0, false
	}
	offset, size := tracers.StackBack(stack, 0).Uint64(), tracers.StackBack(stack, 1).Uint64()
	if size == 0 { // the EVM reads no memory for an empty range, whatever its offset
		return nil, false, 0, true
	}
	memory := scope.MemoryData()
	end := offset + size
	if end >= offset && end <= uint64(len(memory)) {
		return memory[offset:end], true, 0, true
	}
	preimage, copyErr := tracers.GetMemoryCopyPadded(memory, int64(offset), int64(size))
	if copyErr != nil {
		return nil, false, 0, false
	}
	if err != nil {
		unpaid = int(end) - max(int(offset), len(memory))
	}
	return preimage, false, unpaid, true
}

// preimageEntrySize is the size of a preimage's entry in the result: "0x<hash>":"0x<preimage>" and a comma.
func preimageEntrySize(preimage []byte) int {
	return hexutil.QuotedLen(length.Hash) + len(":") + hexutil.QuotedLen(len(preimage)) + len(",")
}

// GetResult writes through MarshalFastJSONTo into a buffer sized for the whole result up front, so a large result is
// allocated once.
func (t *keccak256PreimageTracer) GetResult() (json.RawMessage, error) {
	if p := t.reason.Load(); p != nil {
		return nil, *p
	}
	size := len("{}")
	for _, preimage := range t.preimages {
		size += preimageEntrySize(preimage)
	}
	var buf bytes.Buffer
	buf.Grow(size)
	if err := jsonstream.MarshalTo(&buf, t); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (t *keccak256PreimageTracer) MarshalFastJSONTo(s *jsonstream.Stream) error {
	if p := t.reason.Load(); p != nil {
		return *p
	}
	s.WriteObjectStart()
	for _, h := range slices.SortedFunc(maps.Keys(t.preimages), common.Hash.Cmp) {
		jsonstream.HexKey(s, h[:])
		s.WriteHex(t.preimages[h])
	}
	s.WriteObjectEnd()
	return nil
}

// Stop keeps the first reason: the EVM runs on after the tracer stops itself, so a later stop, such as the request
// deadline, does not replace it.
func (t *keccak256PreimageTracer) Stop(err error) {
	t.reason.CompareAndSwap(nil, &err)
}
