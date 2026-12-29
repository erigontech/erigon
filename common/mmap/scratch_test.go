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

package mmap

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestScratchUnmapAfterFileClose(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "scratch")
	require.NoError(t, err)
	defer f.Close()
	_, err = f.WriteString("abc")
	require.NoError(t, err)

	m, err := OpenScratch(f, 3)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, m.Unmap()) })
	require.NoError(t, f.Close())

	require.Equal(t, "abc", string(m))
	m[0] = 'x'
	require.Equal(t, "xbc", string(m))
	require.NoError(t, m.Unmap())
	require.Nil(t, m)
}
