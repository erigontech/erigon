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

package execmodule_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
)

// A parent whose total difficulty is simply not stored yet reads back as
// (nil, nil), so the refusal has no wrapped error to report. The soak's
// forbidden-pattern gate matches the message prefix, so the prefix is part of
// the contract.
func TestInsertBlocks_MissingParentTdReportsWithoutAFormatVerb(t *testing.T) {
	ctx := t.Context()
	m := execmoduletester.New(t)
	chainPack, err := m.GenerateChain(6, func(int, *blockgen.BlockGen) {})
	require.NoError(t, err)

	orphan := chainPack.Blocks[5]
	_, err = m.InsertBlocks(ctx, []*types.Block{orphan})
	require.Error(t, err)

	msg := err.Error()
	require.Contains(t, msg, "parent's total difficulty not found")
	require.NotContains(t, msg, "%!w", "a nil error reached the format verb: %s", msg)
	require.False(t, strings.HasSuffix(msg, ": "), "message ends in a dangling separator: %s", msg)
}
