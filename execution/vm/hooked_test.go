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

package vm_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers/logger"
	"github.com/erigontech/erigon/execution/vm"
)

// TestAccessListTracerKeepsFastPath fails when the access-list tracer would go back
// to runTraced: an op of its mask joins the fast path, or it gets a gas change or
// fault hook.
func TestAccessListTracerKeepsFastPath(t *testing.T) {
	t.Parallel()
	hooks := logger.NewAccessListTracer(nil, nil, nil).Hooks()
	require.True(t, vm.KeepsFastPath(hooks))

	base := tracing.Hooks{
		OnOpcodeV2:   func(uint64, byte, mdgas.MdGas, mdgas.MdGasCost, tracing.OpContext, []byte, int, error) {},
		OnOpcodeMask: hooks.OnOpcodeMask,
	}
	allOps := base
	allOps.OnOpcodeMask = nil
	require.False(t, vm.KeepsFastPath(&allOps), "a hook on every op needs runTraced")
	gasChange := base
	gasChange.OnGasChangeV2 = func(mdgas.MdGas, mdgas.MdGas, tracing.GasChangeReason) {}
	require.False(t, vm.KeepsFastPath(&gasChange), "a gas change hook needs runTraced")
	fault := base
	fault.OnFaultV2 = func(uint64, byte, mdgas.MdGas, mdgas.MdGasCost, tracing.OpContext, int, error) {}
	require.False(t, vm.KeepsFastPath(&fault), "a fault hook needs runTraced")
}
