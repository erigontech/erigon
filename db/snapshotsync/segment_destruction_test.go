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

package snapshotsync

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/snaptype"
	snaptype2 "github.com/erigontech/erigon/db/snaptype2"
)

// A segment's indexes are useless without the bytes they point into, so
// retiring one retires them. Enumerating only the indexes this segment opened
// leaves behind any that reached disk without being opened — a downloaded
// index, or one built by another process — and nothing else removes them.
func TestCloseAndRemoveFiles_RemovesIndexesItNeverOpened(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	ver := snaptype2.Headers.Versions().Current

	createTestSegmentFile(t, 0, 1000, snaptype2.Headers.Enum(), dir, ver, logger)

	segPath := filepath.Join(dir, snaptype.SegmentFileName(ver, false, 0, 1000, snaptype2.Headers.Enum()))
	idxPath := filepath.Join(dir, snaptype.IdxFileName(ver, false, 0, 1000, snaptype2.Headers.Enum().String()))
	require.FileExists(t, segPath)
	require.FileExists(t, idxPath)

	s := NewDirtySegment(snaptype2.Headers, ver, false, 0, 1000, false)
	require.NoError(t, s.Open(dir), "the segment opens its data without its indexes")

	s.closeAndRemoveFiles()

	require.NoFileExists(t, segPath)
	require.NoFileExists(t, idxPath, "index outlived the segment it points into")
}

// Unlinking an index is not enough on its own: the seeder advertises by name
// and keeps serving whatever it was not told to drop. The list that retires a
// segment has to name every index, including ones no handle was held on.
func TestSegmentSetMemberPaths_NamesIndexesNoHandleWasHeldOn(t *testing.T) {
	logger := log.New()
	dir := t.TempDir()
	ver := snaptype2.Headers.Versions().Current

	createTestSegmentFile(t, 0, 1000, snaptype2.Headers.Enum(), dir, ver, logger)
	idxName := snaptype.IdxFileName(ver, false, 0, 1000, snaptype2.Headers.Enum().String())

	s := NewDirtySegment(snaptype2.Headers, ver, false, 0, 1000, false)
	require.NoError(t, s.Open(dir))

	require.Contains(t, s.SetMemberPaths(dir), idxName,
		"an index on disk was left out of the list that retires the segment")
}
