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

package integrity

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/state/statecfg"
)

func writeHeadersSegment(t *testing.T, dirs datadir.Dirs, from, to uint64, entries int) {
	t.Helper()
	ver := statecfg.Schema.HeadersBlock.FileVersion.DataSeg.Current
	path := filepath.Join(dirs.Snap, snaptype.SegmentFileName(ver, from, to, snaptype2.Enums.Headers))
	c, err := seg.NewCompressor(t.Context(), "t", path, dirs.Tmp, seg.DefaultCfg, log.LvlError, log.New())
	require.NoError(t, err)
	defer c.Close()
	c.DisableFsync()
	for i := range entries {
		require.NoError(t, c.AddWord([]byte{byte(i), 7, 7, 7, 7, 7, 7, 7}))
	}
	require.NoError(t, c.Compress())
}

func TestCheckBlockEntryCounts(t *testing.T) {
	t.Parallel()

	t.Run("a conforming datadir passes", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		writeHeadersSegment(t, dirs, 1000, 2000, 1000)
		require.NoError(t, CheckBlockEntryCounts(t.Context(), dirs, false))
	})

	t.Run("a short file is reported", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		writeHeadersSegment(t, dirs, 1000, 2000, 999)
		err := CheckBlockEntryCounts(t.Context(), dirs, false)
		require.ErrorIs(t, err, ErrIntegrity)
	})

	t.Run("failFast returns the first file's own error", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		writeHeadersSegment(t, dirs, 1000, 2000, 998)
		err := CheckBlockEntryCounts(t.Context(), dirs, true)
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrIntegrity)
	})

	t.Run("the check is registered as a fast check", func(t *testing.T) {
		require.Contains(t, FastChecks, BlockEntryCounts)
		require.Contains(t, AllChecks, BlockEntryCounts)
	})
}
