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

package jsonrpc

import (
	"bytes"
	"context"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
)

func (api *OtterscanAPIImpl) TraceTransaction(ctx context.Context, hash common.Hash) ([]*TraceEntry, error) {
	release, err := api.acquireTraceSlot(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	tracer := NewTransactionTracer(ctx)
	tracer.budget = newTraceBudget(ctx, api.traceLimit)
	if _, err := api.runTracer(ctx, tx, hash, &tracers.Tracer{
		Hooks: tracer.TracingHooks(),
	}); err != nil {
		return nil, err
	}
	if tracer.budget.exceeded() {
		return nil, tracer.budget.err()
	}

	return tracer.Results, nil
}

type TraceEntry struct {
	Type   string         `json:"type"`
	Depth  int            `json:"depth"`
	From   common.Address `json:"from"`
	To     common.Address `json:"to"`
	Value  *hexutil.U256  `json:"value"`
	Input  hexutil.Bytes  `json:"input"`
	Output hexutil.Bytes  `json:"output"`
}

type TransactionTracer struct {
	ctx     context.Context
	Results []*TraceEntry
	depth   int // computed from CaptureStart, CaptureEnter, and CaptureExit calls
	stack   []*TraceEntry
	hooks   *tracing.Hooks
	builtin bool         // Whether the last frame entered is a precompile; it has no subframes, so its exit comes next
	budget  *traceBudget // Once it is exceeded the tracer keeps nothing more; nil has no limit
}

func NewTransactionTracer(ctx context.Context) *TransactionTracer {
	tracer := &TransactionTracer{
		ctx:     ctx,
		Results: make([]*TraceEntry, 0),
		stack:   make([]*TraceEntry, 0),
	}
	tracer.hooks = &tracing.Hooks{
		OnEnterV2: tracer.OnEnterV2,
		OnExitV2:  tracer.OnExitV2,
	}

	return tracer
}

func (t *TransactionTracer) TracingHooks() *tracing.Hooks {
	return t.hooks
}

func (t *TransactionTracer) OnEnterV2(depth int, typRaw byte, from accounts.Address, to accounts.Address, precompile bool, input []byte, gas mdgas.MdGas, value uint256.Int, code []byte) {
	if t.budget.exceeded() {
		return
	}
	if !precompile && !t.budget.reserve(traceFrameSize+2*len(input)) {
		return
	}
	t.builtin = precompile
	t.depth = depth
	typ := vm.OpCode(typRaw)

	inputCopy := bytes.Clone(input)

	var entry *TraceEntry
	switch typ {
	case vm.CALL:
		entry = &TraceEntry{"CALL", t.depth, from.Value(), to.Value(), (*hexutil.U256)(&value), inputCopy, nil}
	case vm.STATICCALL:
		entry = &TraceEntry{"STATICCALL", t.depth, from.Value(), to.Value(), nil, inputCopy, nil}
	case vm.DELEGATECALL:
		entry = &TraceEntry{"DELEGATECALL", t.depth, from.Value(), to.Value(), nil, inputCopy, nil}
	case vm.CALLCODE:
		entry = &TraceEntry{"CALLCODE", t.depth, from.Value(), to.Value(), (*hexutil.U256)(&value), inputCopy, nil}
	case vm.CREATE:
		entry = &TraceEntry{"CREATE", t.depth, from.Value(), to.Value(), (*hexutil.U256)(&value), inputCopy, nil}
	case vm.CREATE2:
		entry = &TraceEntry{"CREATE2", t.depth, from.Value(), to.Value(), (*hexutil.U256)(&value), inputCopy, nil}
	case vm.SELFDESTRUCT:
		entry = &TraceEntry{"SELFDESTRUCT", t.depth, from.Value(), to.Value(), (*hexutil.U256)(&value), nil, nil}
	default:
		// safeguard in case new CALL-like opcodes are introduced but not handled,
		// otherwise CaptureExit/stack will get out of sync
		entry = &TraceEntry{"UNKNOWN", t.depth, from.Value(), to.Value(), (*hexutil.U256)(&value), inputCopy, nil}
	}

	// Ignore precompiles in the returned trace (maybe we shouldn't?)
	if !precompile {
		t.Results = append(t.Results, entry)
	}

	// stack precompiles in order to match captureEndOrExit
	t.stack = append(t.stack, entry)
}

func (t *TransactionTracer) OnExitV2(depth int, output []byte, gasUsed mdgas.MdGasUsage, err error, reverted bool) {
	if t.budget.exceeded() {
		return
	}
	t.depth = depth
	builtin := t.builtin
	t.builtin = false

	lastIdx := len(t.stack) - 1
	pop := t.stack[lastIdx]
	t.stack = t.stack[:lastIdx]
	// A precompile's entry is not in the results.
	if !builtin && !t.budget.reserve(2*len(output)) {
		return
	}

	pop.Output = bytes.Clone(output)
}
