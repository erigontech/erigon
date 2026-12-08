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

package snaptype

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// A part is a member of a set still being established. Nothing outside its
// producer may see it, and relying on each caller to filter by extension is
// how one leaks into a visible set - so the parser refuses it outright.
func TestPartIsNotAParseableFile(t *testing.T) {
	t.Parallel()

	const final = "v1.1-004130-004140-transactions.seg"

	t.Run("the final name parses", func(t *testing.T) {
		info, _, ok := ParseFileName("/snap", final)
		require.True(t, ok)
		require.Equal(t, uint64(4130000), info.From)
	})

	t.Run("the part does not", func(t *testing.T) {
		_, _, ok := ParseFileName("/snap", final+PartSuffix)
		require.False(t, ok, "a part must not parse as a snapshot file")
	})

	t.Run("an accessor part does not either", func(t *testing.T) {
		_, _, ok := ParseFileName("/snap", "v1.1-004130-004140-transactions.idx"+PartSuffix)
		require.False(t, ok)
	})

	t.Run("a directory scan skips parts", func(t *testing.T) {
		d := t.TempDir()
		for _, n := range []string{final, final + PartSuffix} {
			require.NoError(t, os.WriteFile(filepath.Join(d, n), []byte("0123456789"), 0o644))
		}
		got, err := ParseDir(d)
		require.NoError(t, err)
		require.Len(t, got, 1, "only the finished file is discoverable")
		require.Equal(t, ".seg", got[0].Ext)
	})
}
