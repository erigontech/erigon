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
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
)

// "Need" has to mean absent AND not already coming. An index the
// downloader has been asked for is not missing — it is in flight, and
// building it produces a different file under the same name, whichever
// of the two lands second.
func TestBuildMissedIndices_DoesNotBuildWhatIsAlreadyComing(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	logger := log.New()
	dirs := datadir.New(t.TempDir())

	s, idxPath := openUnindexedSegment(t, dirs, logger)
	var asked []string
	s.SetExpectedByDownload(func(name string) bool {
		asked = append(asked, name)
		return true
	})

	built, err := s.buildMissedIndices("test", t.Context(), dirs, nil, 1, logger)
	require.NoError(t, err)

	require.False(t, built, "nothing may be built while a canonical copy is on its way")
	require.NoFileExists(t, idxPath)
	require.Contains(t, asked, filepath.Base(idxPath),
		"the predicate must be asked about the index, not the segment")
}

// Nothing is coming, so the index is genuinely missing and is built.
func TestBuildMissedIndices_BuildsWhenNothingIsComing(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	logger := log.New()
	dirs := datadir.New(t.TempDir())

	s, idxPath := openUnindexedSegment(t, dirs, logger)
	s.SetExpectedByDownload(func(string) bool { return false })

	built, err := s.buildMissedIndices("test", t.Context(), dirs, nil, 1, logger)
	require.NoError(t, err)
	require.True(t, built)
	require.FileExists(t, idxPath)
}

// A view with no downloader behind it knows of nothing in flight, so it
// behaves as it always did.
func TestBuildMissedIndices_NoDownloaderStillBuilds(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	logger := log.New()
	dirs := datadir.New(t.TempDir())

	s, idxPath := openUnindexedSegment(t, dirs, logger)

	built, err := s.buildMissedIndices("test", t.Context(), dirs, nil, 1, logger)
	require.NoError(t, err)
	require.True(t, built)
	require.FileExists(t, idxPath)
}

// A locally built index is not byte-identical to the published one, so a node
// that builds what the downloader owns ends up holding a file it cannot
// advertise. However long the wait, building is the wrong answer to it.
func TestBuildMissedIndices_NeverBuildsWhatTheDownloaderOwns(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	logger := log.New()
	dirs := datadir.New(t.TempDir())

	s, idxPath := openUnindexedSegment(t, dirs, logger)
	s.SetExpectedByDownload(func(string) bool { return true })

	now := time.Unix(1764600000, 0).UTC()
	s.SetIndexWaitClock(func() time.Time { return now })

	built, err := s.buildMissedIndices("test", t.Context(), dirs, nil, 1, logger)
	require.NoError(t, err)
	require.False(t, built)
	require.NoFileExists(t, idxPath)

	// Past the bound the wait is reported, never ended: a locally built index
	// is not the file the downloader is fetching, so building one would leave
	// the node holding bytes it cannot advertise.
	now = now.Add(IndexWaitBound + time.Second)
	built, err = s.buildMissedIndices("test", t.Context(), dirs, nil, 1, logger)
	require.NoError(t, err)
	require.False(t, built, "a long wait is not a licence to build a different file")
	require.NoFileExists(t, idxPath)
}

// A wait that goes on is worth saying out loud, but once per bound — not once
// per sweep, which on a real node is thousands of times a minute.
func TestBuildMissedIndices_ReportsALongWaitOncePerBound(t *testing.T) {
	s := &BaseRoSnapshots{}
	now := time.Unix(1764600000, 0).UTC()
	s.SetIndexWaitClock(func() time.Time { return now })

	require.False(t, s.overdue("v2.0-000000-000100-headers.idx"))
	require.False(t, s.overdue("v2.0-000000-000100-headers.idx"))

	now = now.Add(IndexWaitBound + time.Second)
	require.True(t, s.overdue("v2.0-000000-000100-headers.idx"))
	require.False(t, s.overdue("v2.0-000000-000100-headers.idx"), "rearmed, not latched")

	now = now.Add(IndexWaitBound + time.Second)
	require.True(t, s.overdue("v2.0-000000-000100-headers.idx"))
}
