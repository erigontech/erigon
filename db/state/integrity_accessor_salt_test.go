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

package state_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIntegrityAccessorSalt(t *testing.T) {
	db, agg := testDbAggregatorWithFiles(t, &testAggConfig{stepSize: 10})
	ctx := t.Context()
	check := func(failFast bool) error {
		ac := agg.BeginFilesRo()
		defer ac.Close()
		return ac.IntegrityAccessorSalt(ctx, failFast)
	}
	require.NoError(t, check(false))

	saltPath := filepath.Join(agg.Dirs().Snap, "salt-state.txt")
	salt, err := os.ReadFile(saltPath)
	require.NoError(t, err)
	require.Len(t, salt, 4)
	salt[0] ^= 0xff
	require.NoError(t, os.WriteFile(saltPath, salt, 0o644))
	require.NoError(t, agg.OpenFolder(db))

	err = check(false)
	require.Error(t, err)
	for _, accessor := range []string{".kvi", ".efi", ".kvei"} {
		require.Contains(t, err.Error(), accessor)
	}
	require.Error(t, check(true))
}
