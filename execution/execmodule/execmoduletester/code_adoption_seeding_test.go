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

package execmoduletester

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestBlockWithUnresolvableCodeAdoptionIsBad(t *testing.T) {
	adopter := common.Address{0xa1}
	m, pack := newAdoptionChain(t, []common.Address{adopter})
	block := pack.Blocks[0]
	list := block.BlockAccessList().Copy()
	replaced := false
	for i := range list {
		if list[i].Address == adopter {
			require.Len(t, list[i].CodeChanges, 1)
			require.False(t, list[i].CodeChanges[0].CodeHash.IsNil())
			list[i].CodeChanges[0].CodeHash = accounts.InternCodeHash(common.Hash{1})
			replaced = true
		}
	}
	require.True(t, replaced)
	sidecar := types.NewBlockAccessListSidecar(list)
	hash, err := sidecar.Hash()
	require.NoError(t, err)
	header := block.Header()
	header.BlockAccessListHash = &hash
	bad := block.WithSeal(header).WithBlockAccessListSidecar(sidecar)

	status, err := m.InsertBlocks(t.Context(), []*types.Block{bad})
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, status)
	result, err := m.UpdateForkChoice(t.Context(), bad.Header())
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusBadBlock, result.Status, result.ValidationError)
}
