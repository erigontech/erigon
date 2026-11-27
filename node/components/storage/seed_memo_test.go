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

package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
)

// writeSeeded puts a data file and its metainfo sidecar under snapDir.
func writeSeeded(t *testing.T, snapDir, relPath string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Join(snapDir, filepath.Dir(relPath)), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, relPath), []byte("data"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, relPath+".torrent"), []byte("meta"), 0o644))
}

func TestAlreadySeededFollowsTheMetainfo(t *testing.T) {
	t.Parallel()
	const relPath = "accessor/v1.1-storage.375-376.vi"
	snapDir := t.TempDir()
	writeSeeded(t, snapDir, relPath)

	require.True(t, alreadySeeded(snapDir, relPath, map[string]struct{}{}),
		"a file with its metainfo on disk needs no reseeding")

	require.NoError(t, dir.RemoveFile(filepath.Join(snapDir, relPath+".torrent")))

	require.False(t, alreadySeeded(snapDir, relPath, map[string]struct{}{}),
		"a file that lost its metainfo is absent from every manifest and must be seeded again")
}

func TestAlreadySeededDedupsWithinOneBatch(t *testing.T) {
	t.Parallel()
	const relPath = "accessor/v2.1-accounts.375-376.efi"
	snapDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(snapDir, "accessor"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, relPath), []byte("data"), 0o644))

	queued := map[string]struct{}{relPath: {}}
	require.True(t, alreadySeeded(snapDir, relPath, queued),
		"a name this batch already picked up is not queued twice")
}

func TestAlreadySeededIgnoresUnseededFile(t *testing.T) {
	t.Parallel()
	const relPath = "history/v2.1-accounts.375-376.v"
	snapDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(snapDir, "history"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, relPath), []byte("data"), 0o644))

	require.False(t, alreadySeeded(snapDir, relPath, map[string]struct{}{}),
		"a file with no metainfo has not been seeded")
}

// The unwind's trim deletes files between the ChangeSet that named them and
// the Seed call that would hand them over. The downloader lstats every member
// and fails the whole batch on the first miss, so the survivors are dropped
// too — a gone file must never reach it.
func TestAlreadySeededSkipsAFileThatIsGone(t *testing.T) {
	t.Parallel()
	const relPath = "accessor/v2.1-accounts.392-393.efi"
	snapDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(snapDir, "accessor"), 0o755))

	require.True(t, alreadySeeded(snapDir, relPath, map[string]struct{}{}),
		"a file the trim already deleted must not be handed to the downloader")
}
