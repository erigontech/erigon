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

package mapreduce

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMapNamesThePartialByRangeAndMap(t *testing.T) {
	dir := t.TempDir()
	m := testMap("copy")
	id, err := m.Identity()
	require.NoError(t, err)

	path, err := Map(t.Context(), m, Range{From: 100, To: 200}, strings.NewReader("partition"), dir)
	require.NoError(t, err)
	require.Equal(t, filepath.Join(dir, PartialName(Range{From: 100, To: 200}, id)), path)
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "partition", string(got))

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1, "only the partial is left behind")
}

func TestMapIdentityCoversTheArguments(t *testing.T) {
	copyID, err := testMap("copy").Identity()
	require.NoError(t, err)
	otherID, err := testMap("other").Identity()
	require.NoError(t, err)
	require.NotEqual(t, copyID, otherID, "the same binary run as another map is another map")
}

func TestMapReusesAnExistingPartial(t *testing.T) {
	dir := t.TempDir()
	r := Range{From: 0, To: 10}
	first, err := Map(t.Context(), testMap("copy"), r, strings.NewReader("first"), dir)
	require.NoError(t, err)

	second, err := Map(t.Context(), testMap("copy"), r, strings.NewReader("second"), dir)
	require.NoError(t, err)
	require.Equal(t, first, second)
	got, err := os.ReadFile(second)
	require.NoError(t, err)
	require.Equal(t, "first", string(got), "a partial is a pure function of (partition, map): it is not mapped again")
}

func TestMapThatFailsLeavesNoPartial(t *testing.T) {
	dir := t.TempDir()
	_, err := Map(t.Context(), testMap("fail"), Range{From: 0, To: 10}, strings.NewReader("partition"), dir)
	require.ErrorContains(t, err, "map gave up")
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries, "a partial that exists is a complete one")
}
