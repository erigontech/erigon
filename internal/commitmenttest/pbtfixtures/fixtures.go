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

package pbtfixtures

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func Path(t testing.TB, name string) string {
	t.Helper()
	root, err := os.Getwd()
	require.NoError(t, err)
	for {
		manifest, err := os.ReadFile(filepath.Join(root, "test-fixtures.json"))
		if os.IsNotExist(err) && filepath.Dir(root) != root {
			root = filepath.Dir(root)
			continue
		}
		require.NoError(t, err)
		var pins struct{ PBT struct{ SHA256 string } }
		require.NoError(t, json.Unmarshal(manifest, &pins))
		dir := filepath.Join(root, "test-fixtures-cache", "pbt")
		digest, err := os.ReadFile(filepath.Join(dir, ".sha256"))
		require.NoError(t, err, "run make test-fixtures-pbt")
		require.NotEmpty(t, pins.PBT.SHA256)
		require.Equal(t, pins.PBT.SHA256, strings.TrimSpace(string(digest)), "run make test-fixtures-pbt")
		return filepath.Join(dir, "testdata", name)
	}
}

func Load[T any](t testing.TB, name string) T {
	t.Helper()
	data, err := os.ReadFile(Path(t, name))
	require.NoError(t, err)
	var value T
	require.NoError(t, json.Unmarshal(data, &value), name)
	return value
}
