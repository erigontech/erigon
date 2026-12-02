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
	"encoding/json"
	"errors"
	"sync/atomic"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/vm"
)

func init() {
	register("keccak256PreimageTracer", newKeccak256PreimageTracer)
}

// maxPreimageBytes bounds the preimage bytes one transaction records. A KECCAK256 that runs out of gas on memory growth
// is still recorded, with up to 1 MiB of zero padding that gas does not pay for, so the padding is charged on every call,
// repeats included, and the other bytes of a new preimage once.
const maxPreimageBytes = 64 << 20

var errPreimageLimit = errors.New("keccak256PreimageTracer: recorded preimages exceed the size limit")

var keccak256Opcodes = tracing.NewOpcodeMask(byte(vm.KECCAK256))

// keccak256PreimageTracer maps the hash of each KECCAK256 operation of a transaction to its preimage. It sees an
// operation before it runs, so it also records one that then fails or is reverted.
type keccak256PreimageTracer struct {
	preimages     map[common.Hash]hexutil.Bytes
	recordedBytes int
	stopReason    atomic.Pointer[error]
}

func newKeccak256PreimageTracer(_ *tracers.Context, _ json.RawMessage) (*tracers.Tracer, error) {
	t := &keccak256PreimageTracer{preimages: make(map[common.Hash]hexutil.Bytes)}
	return &tracers.Tracer{
		Hooks: &tracing.Hooks{
			OnOpcodeV2:   t.OnOpcodeV2,
			OnOpcodeMask: keccak256Opcodes,
		},
		GetResult: t.GetResult,
		Stop:      t.Stop,
	}, nil
}

// OnOpcodeV2 checks the opcode as well: the opcode mask only filters the interpreter, and a wrapping tracer forwards
// every opcode.
func (t *keccak256PreimageTracer) OnOpcodeV2(pc uint64, op byte, gas mdgas.MdGas, cost mdgas.MdGasCost, scope tracing.OpContext, rData []byte, depth int, _ error) {
	if op != byte(vm.KECCAK256) || t.stopReason.Load() != nil {
		return
	}
	stack := scope.StackData()
	if len(stack) < 2 { // the operation fails with a stack underflow
		return
	}
	offset, size := tracers.StackBack(stack, 0).Uint64(), tracers.StackBack(stack, 1).Uint64()
	memory := scope.MemoryData()
	preimage, err := tracers.GetMemoryCopyPadded(memory, int64(offset), int64(size))
	if err != nil {
		return
	}
	padding := max(int(offset+size)-max(int(offset), len(memory)), 0)
	if t.record(padding) {
		return
	}
	hash := crypto.Keccak256Hash(preimage)
	if _, ok := t.preimages[hash]; ok {
		return
	}
	if t.record(len(preimage) - padding) {
		return
	}
	t.preimages[hash] = preimage
}

// record adds n bytes to the recorded total and reports whether that passed the limit, in which case the tracer is
// stopped.
func (t *keccak256PreimageTracer) record(n int) bool {
	t.recordedBytes += n
	if t.recordedBytes > maxPreimageBytes {
		t.Stop(errPreimageLimit)
		return true
	}
	return false
}

func (t *keccak256PreimageTracer) GetResult() (json.RawMessage, error) {
	if p := t.stopReason.Load(); p != nil {
		return nil, *p
	}
	return json.Marshal(t.preimages)
}

func (t *keccak256PreimageTracer) Stop(err error) {
	t.stopReason.Store(&err)
}
