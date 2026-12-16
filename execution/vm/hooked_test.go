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
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/tracing/tracers/logger"
	_ "github.com/erigontech/erigon/execution/tracing/tracers/native"
	"github.com/erigontech/erigon/execution/vm"
)

// TestStateAccessTracersKeepFastPath fails when the access-list or prestate tracer
// would go back to runTraced: an op of their mask joins the fast path, or they get
// a gas change or fault hook.
func TestStateAccessTracersKeepFastPath(t *testing.T) {
	t.Parallel()
	prestate, err := tracers.New("prestateTracer", &tracers.Context{}, nil)
	require.NoError(t, err)
	for name, hooks := range map[string]*tracing.Hooks{
		"accessList": logger.NewAccessListTracer(nil, nil, nil).Hooks(),
		"prestate":   prestate.Hooks,
	} {
		require.True(t, vm.KeepsFastPath(hooks), name)
	}

	base := tracing.Hooks{
		OnOpcodeV2:   func(uint64, byte, mdgas.MdGas, mdgas.MdGasCost, tracing.OpContext, []byte, int, error) {},
		OnOpcodeMask: tracers.StateAccessOpcodes,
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
