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

package aura

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

func TestEpochReaderWithMemoryWrites(t *testing.T) {
	stored := newEpochReader(mdbxtest.NewTestDB(t, dbcfg.ConsensusDB))
	require.NoError(t, stored.PutEpoch(common.Hash{1}, 1, []byte{1}))
	require.NoError(t, stored.PutEpoch(common.Hash{3}, 3, []byte{3}))
	require.NoError(t, stored.PutPendingEpoch(common.Hash{3}, 3, []byte{3}))
	require.NoError(t, stored.PutEpoch(common.Hash{5}, 5, []byte{5}))

	mem := stored.withMemoryWrites()
	require.NoError(t, mem.PutEpoch(common.Hash{2}, 2, []byte{2}))
	require.NoError(t, mem.PutEpoch(common.Hash{4}, 3, []byte{4}))
	require.NoError(t, mem.PutPendingEpoch(common.Hash{2}, 2, []byte{2}))

	requireEpoch := func(t *testing.T, r *NonTransactionalEpochReader, hash common.Hash, number uint64, epoch, pending []byte) {
		t.Helper()
		v, err := r.GetEpoch(hash, number)
		require.NoError(t, err)
		require.Equal(t, epoch, v)
		v, err = r.GetPendingEpoch(hash, number)
		require.NoError(t, err)
		require.Equal(t, pending, v)
	}
	requireFind := func(t *testing.T, r *NonTransactionalEpochReader, number uint64, wantHash common.Hash) {
		t.Helper()
		_, hash, _, err := r.FindBeforeOrEqualNumber(number)
		require.NoError(t, err)
		require.Equal(t, wantHash, hash)
	}

	// The writes of the memory reader stay out of the database.
	requireEpoch(t, stored, common.Hash{2}, 2, nil, nil)
	requireEpoch(t, stored, common.Hash{4}, 3, nil, nil)
	requireFind(t, stored, 4, common.Hash{3})

	// The memory reader sees its own writes and the stored epochs; at the same number its own epoch wins.
	requireEpoch(t, mem, common.Hash{2}, 2, []byte{2}, []byte{2})
	requireEpoch(t, mem, common.Hash{3}, 3, []byte{3}, []byte{3})
	requireFind(t, mem, 1, common.Hash{1})
	requireFind(t, mem, 2, common.Hash{2})
	requireFind(t, mem, 4, common.Hash{4})
	requireFind(t, mem, 9, common.Hash{5})
}
