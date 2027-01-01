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

package snapshotsynctest

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/node/ethconfig"
)

// OpenShortStateSegment opens segments of 1000 slots of the table. The segment of firstLost lost its words from that
// slot on after it was indexed. The segment after it is intact.
func OpenShortStateSegment(tb testing.TB, table string, firstLost uint64, word func(slot uint64) []byte) *snapshotsync.CaplinStateSnapshots {
	tb.Helper()
	const width = 1000
	from := firstLost - firstLost%width
	dirs, logger := datadir.New(tb.TempDir()), log.New()
	types := snapshotsync.SnapshotTypes{KeyValueGetters: map[string]snapshotsync.KeyValueGetter{
		table: func(slot uint64) ([]byte, []byte, error) { return nil, word(slot), nil },
	}}
	open := func() *snapshotsync.CaplinStateSnapshots {
		s := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{}, dirs, types, logger)
		tb.Cleanup(s.Close)
		return s
	}
	dump := open()
	require.NoError(tb, dump.DumpCaplinState(tb.Context(), from+2*width, width, 0, dirs, 1, log.LvlDebug, logger))
	dump.Close() // Windows cannot remove an open file
	typeIndex := slices.IndexFunc(snaptype.CaplinStateSnapshotTypes, func(t snaptype.Type) bool { return t.Name() == table })
	file := snaptype.CaplinStateSnapshotTypes[typeIndex].FileInfo(dirs.SnapCaplin, from, from+width).Path
	require.NoError(tb, dir.RemoveFile(file))
	short, err := seg.NewCompressor(tb.Context(), "test", file, dirs.Tmp, seg.DefaultCfg, log.LvlDebug, logger)
	require.NoError(tb, err)
	defer short.Close()
	for slot := from; slot < firstLost; slot++ {
		require.NoError(tb, short.AddUncompressedWord(word(slot)))
	}
	require.NoError(tb, short.Compress())
	snapshots := open()
	require.NoError(tb, snapshots.OpenFolder())
	_, err = snapshots.Get(table, firstLost)
	require.ErrorIs(tb, err, snapshotsync.ErrMissingWord)
	return snapshots
}
