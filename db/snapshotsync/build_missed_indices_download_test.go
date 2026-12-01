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

// Waiting for a download that never produces a file is a stall, not
// patience: the publisher sat on block 0 with seventy completions and
// no index on disk. Past the bound the node builds rather than wait on
// something that may never arrive.
func TestBuildMissedIndices_BuildsOnceTheWaitHasGoneOnTooLong(t *testing.T) {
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
	require.False(t, built, "still within the bound, so still waiting")
	require.NoFileExists(t, idxPath)

	now = now.Add(IndexWaitBound + time.Second)
	built, err = s.buildMissedIndices("test", t.Context(), dirs, nil, 1, logger)
	require.NoError(t, err)
	require.True(t, built, "the download has had long enough")
	require.FileExists(t, idxPath)
}
