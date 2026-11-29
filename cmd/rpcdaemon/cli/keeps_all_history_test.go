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

package cli

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/prune"
)

func TestKeepsAllHistoryFromStoredPruneMode(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode prune.Mode
		want bool
	}{
		{"archive", prune.ArchiveMode, true},
		{"full", prune.FullMode, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				_, err := prune.EnsureNotChanged(tx, tc.mode)
				return err
			}))
			require.Equal(t, tc.want, readKeepsAllHistory(t, db))
		})
	}
}

// erigon init writes a chaindata with no prune mode; the node may store a pruned one later.
func TestKeepsAllHistoryWithNoStoredPruneMode(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.False(t, readKeepsAllHistory(t, db))
}

// The node treats an empty stored value as no value.
func TestKeepsAllHistoryWithEmptyStoredPruneMode(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.DatabaseInfo, kv.PruneHistory, []byte{})
	}))
	require.False(t, readKeepsAllHistory(t, db))
}

func readKeepsAllHistory(t *testing.T, db kv.RoDB) (keepsAll bool) {
	t.Helper()
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) (err error) {
		keepsAll, err = keepsAllHistory(tx)
		return err
	}))
	return keepsAll
}
