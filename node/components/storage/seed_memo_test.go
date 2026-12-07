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
	"github.com/erigontech/erigon/node/components/storage/snapshot"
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

// stalledHoleInventory is a set whose rebuild never ran: a member was removed
// with intent to rebuild, so the set is in flux, but no producer is writing.
type stalledHoleInventory struct{}

func (stalledHoleInventory) IsWriting(string) bool { return false }

// writingInventory is a set a producer is part-way through.
type writingInventory struct{}

func (writingInventory) IsWriting(string) bool { return true }

// A set member whose bytes are complete must still get its sidecar when a
// sibling is missing and nothing is rebuilding it. The sidecar is what puts a
// file in a manifest, so a member left without one is unadvertisable for as
// long as the hole stays open — which is forever once the rebuild has stalled.
func TestSeedDecision_AStalledSiblingDoesNotDeferACompleteMember(t *testing.T) {
	t.Parallel()
	const relPath = "v1.1-004140-004150-transactions.seg"
	snapDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, relPath), []byte("data"), 0o644))

	entry := &snapshot.FileEntry{Name: relPath, Local: true}
	action, got := seedDecision(stalledHoleInventory{}, snapDir, entry, map[string]struct{}{})
	require.Equal(t, seedQueue, action, "a complete member of a set with a stalled hole must be seeded")
	require.Equal(t, relPath, got)
}

// Bytes a producer is still writing must not be hashed: the torrent would
// describe a file that does not exist once the remaining writes land.
func TestSeedDecision_DefersWhileAProducerIsWriting(t *testing.T) {
	t.Parallel()
	const relPath = "v1.1-004140-004150-transactions.seg"
	snapDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, relPath), []byte("data"), 0o644))

	entry := &snapshot.FileEntry{Name: relPath, Local: true}
	action, _ := seedDecision(writingInventory{}, snapDir, entry, map[string]struct{}{})
	require.Equal(t, seedSkip, action, "a member whose bytes are still moving must not be hashed")
}

// Disk is authoritative: an entry nothing backs must be dropped rather than
// handed to the downloader, whose batch lstat would reject every file with it.
func TestSeedDecision_ForgetsAnEntryDiskNoLongerBacks(t *testing.T) {
	t.Parallel()
	const relPath = "v1.1-004140-004150-transactions.seg"
	snapDir := t.TempDir()

	entry := &snapshot.FileEntry{Name: relPath, Local: true}
	action, _ := seedDecision(stalledHoleInventory{}, snapDir, entry, map[string]struct{}{})
	require.Equal(t, seedSkip, action, "alreadySeeded already treats a missing file as nothing to seed")
}
