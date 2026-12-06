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

package calltracer

import (
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

type CallTracer struct {
	hooks *tracing.Hooks
	froms map[accounts.Address]struct{}
	tos   map[accounts.Address]struct{}
	// The last two recorded pairs: a repeated call, also one that alternates with another call
	// (caller -> proxy, proxy -> implementation), skips the two map writes.
	recent [2]callPair
}

type callPair struct{ from, to accounts.Address }

func NewCallTracer(hooks *tracing.Hooks) *CallTracer {
	return &CallTracer{
		hooks: hooks,
	}
}

func (ct *CallTracer) TracingHooks() *tracing.Hooks        { return ct.hooks }
func (ct *CallTracer) SetTransaction(tx types.Transaction) {}
func (ct *CallTracer) Found() bool                         { return true }

func (ct *CallTracer) Tracer() *tracers.Tracer {
	var hooks tracing.Hooks
	if ct.hooks != nil {
		hooks = *ct.hooks
	}
	hooks.OnEnterV2 = func(depth int, typ byte, from accounts.Address, to accounts.Address, precompile bool, input []byte, gas mdgas.MdGas, value uint256.Int, code []byte) {
		ct.OnEnterV2(from, to)
		ct.hooks.EmitEnter(depth, typ, from, to, precompile, input, gas, value, code)
	}
	return &tracers.Tracer{
		Hooks: &hooks,
	}
}

func (ct *CallTracer) Reset() {
	ct.froms, ct.tos = nil, nil
}
func (ct *CallTracer) Froms() map[accounts.Address]struct{} { return ct.froms }
func (ct *CallTracer) Tos() map[accounts.Address]struct{}   { return ct.tos }

func (ct *CallTracer) OnEnterV2(from accounts.Address, to accounts.Address) {
	pair := callPair{from, to}
	if ct.froms == nil {
		ct.froms = map[accounts.Address]struct{}{}
		ct.tos = map[accounts.Address]struct{}{}
		ct.recent[0] = pair // the shift below copies it to recent[1]: no zero pair or pair from before Reset stays
	} else if pair == ct.recent[0] || pair == ct.recent[1] {
		return
	}
	ct.froms[from], ct.tos[to] = struct{}{}, struct{}{}
	ct.recent = [2]callPair{pair, ct.recent[0]}
}
