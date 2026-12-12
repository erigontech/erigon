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
	"github.com/erigontech/erigon/execution/vm"
)

// TestStateAccessTracersKeepFastPath fails when an op of the access-list and prestate
// tracers' mask joins the fast path, which would send these tracers back to runTraced.
func TestStateAccessTracersKeepFastPath(t *testing.T) {
	t.Parallel()
	hooks := &tracing.Hooks{
		OnOpcodeV2:   func(uint64, byte, mdgas.MdGas, mdgas.MdGasCost, tracing.OpContext, []byte, int, error) {},
		OnOpcodeMask: tracers.StateAccessOpcodes,
	}
	require.True(t, vm.KeepsFastPath(hooks))
	hooks.OnOpcodeMask = nil
	require.False(t, vm.KeepsFastPath(hooks), "a hook on every op needs runTraced")
}
