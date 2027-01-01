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

package commands

import (
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/db/datadir"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/internal/commitmenttest/commitmentflags"
)

const (
	testSourceStepSize          = 1562500
	testSourceStepsInFrozenFile = 64
)

func sourceDatadirFixture(t *testing.T) datadir.Dirs {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	for _, name := range []string{
		"v1.0-accounts.0-64.kv", "v1.0-accounts.0-64.bt", "v1.0-accounts.0-64.kvei",
		"v1.0-storage.0-64.kv", "v1.0-storage.0-64.bt",
		"v1.0-code.0-64.kv", "v1.0-code.0-64.bt",
		"v1.0-commitment.0-64.kv", "v1.0-commitment.0-64.kvi",
	} {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, name), []byte(name), 0o644))
	}
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapHistory, "v1.0-accounts.0-64.v"), []byte("acc-hist"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapHistory, "v1.0-commitment.0-64.v"), []byte("com-hist"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapIdx, "v1.0-commitment.0-64.ef"), []byte("com-idx"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapAccessors, "v1.0-commitment.0-64.vi"), []byte("com-vi"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapAccessors, "v1.0-commitment.0-64.efi"), []byte("com-efi"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, "salt-state.txt"), []byte("salt"), 0o644))
	refs := true
	require.NoError(t, dbstate.WriteErigonDBSettings(dirs, &dbstate.ErigonDBSettings{
		StepSize: testSourceStepSize, StepsInFrozenFile: testSourceStepsInFrozenFile, ReferencesInCommitmentBranches: &refs,
	}))
	return dirs
}

func hexBinSourceDatadirFixture(t *testing.T) datadir.Dirs {
	t.Helper()
	dirs := sourceDatadirFixture(t)
	refs := false
	variant, hash := dbstate.TrieVariantHexBin, commitment.PBinHashBlake3
	require.NoError(t, dbstate.WriteErigonDBSettings(dirs, &dbstate.ErigonDBSettings{
		StepSize: testSourceStepSize, StepsInFrozenFile: testSourceStepsInFrozenFile, ReferencesInCommitmentBranches: &refs,
		TrieVariant: &variant, TrieHash: &hash,
	}))
	return dirs
}

func withBinCommitmentProcess(t *testing.T, hash string) {
	t.Helper()
	commitmentflags.Restore(t)
	statecfg.ExperimentalBinCommitment = true
	statecfg.BinCommitmentHash = hash
	if hash != "" {
		require.NoError(t, commitment.SetPBinHashSuite(hash))
	}
}

func domainFileNames(t *testing.T, snapDomain string) []string {
	t.Helper()
	entries, err := os.ReadDir(snapDomain)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	sort.Strings(names)
	return names
}

func TestLinkSnapshotsLinksInputsAndOmitsCommitment(t *testing.T) {
	src := sourceDatadirFixture(t)
	out := datadir.New(t.TempDir())
	_, err := linkSnapshotsExceptCommitment(src.Snap, out.Snap)
	require.NoError(t, err)
	require.Equal(t, []string{
		"v1.0-accounts.0-64.bt", "v1.0-accounts.0-64.kv", "v1.0-accounts.0-64.kvei",
		"v1.0-code.0-64.bt", "v1.0-code.0-64.kv", "v1.0-storage.0-64.bt", "v1.0-storage.0-64.kv",
	}, domainFileNames(t, out.SnapDomain))
	for _, name := range []string{"v1.0-accounts.0-64.kv", "v1.0-storage.0-64.kv", "v1.0-code.0-64.kv"} {
		sourceInfo, statErr := os.Stat(filepath.Join(src.SnapDomain, name))
		require.NoError(t, statErr)
		outputInfo, statErr := os.Stat(filepath.Join(out.SnapDomain, name))
		require.NoError(t, statErr)
		require.True(t, os.SameFile(sourceInfo, outputInfo))
	}
	require.FileExists(t, filepath.Join(out.SnapHistory, "v1.0-accounts.0-64.v"))
	require.NoFileExists(t, filepath.Join(out.SnapIdx, "v1.0-commitment.0-64.ef"))
	require.NoFileExists(t, filepath.Join(out.Snap, dbstate.ERIGONDB_SETTINGS_FILE))
}

func TestLinkSnapshotsSkipsCommitmentStopMarker(t *testing.T) {
	src := sourceDatadirFixture(t)
	marker := filepath.Join(src.Snap, dbstate.COMMITMENT_STOP_FILE)
	require.NoError(t, os.WriteFile(marker, []byte(`{"commitment":true}`), 0o644))
	out := datadir.New(t.TempDir())
	_, err := linkSnapshotsExceptCommitment(src.Snap, out.Snap)
	require.NoError(t, err)
	require.NoFileExists(t, filepath.Join(out.Snap, dbstate.COMMITMENT_STOP_FILE))
	require.FileExists(t, marker)
}

func TestLinkSnapshotsSkipsPBTStagingDirectories(t *testing.T) {
	src := sourceDatadirFixture(t)
	for _, prefix := range []string{".attach-pbt-123", ".import-pbt-123"} {
		stale := filepath.Join(src.Snap, prefix, "snapshots", "domain", "v1.0-accounts.0-1.kv")
		require.NoError(t, os.MkdirAll(filepath.Dir(stale), 0o755))
		require.NoError(t, os.WriteFile(stale, []byte(prefix), 0o644))
	}
	out := datadir.New(t.TempDir())
	_, err := linkSnapshotsExceptCommitment(src.Snap, out.Snap)
	require.NoError(t, err)
	for _, prefix := range []string{".attach-pbt-123", ".import-pbt-123"} {
		require.NoFileExists(t, filepath.Join(out.Snap, prefix, "snapshots", "domain", "v1.0-accounts.0-1.kv"))
	}
}

func TestLinkSnapshotsKeepsLinksAndRefusesForeignFile(t *testing.T) {
	src := sourceDatadirFixture(t)
	out := datadir.New(t.TempDir())
	before := snapshotTree(t, src.Snap)
	_, err := linkSnapshotsExceptCommitment(src.Snap, out.Snap)
	require.NoError(t, err)
	linked, err := linkSnapshotsExceptCommitment(src.Snap, out.Snap)
	require.NoError(t, err)
	require.Zero(t, linked)
	foreign := filepath.Join(out.SnapDomain, "v1.0-accounts.0-64.kv")
	require.NoError(t, dir.RemoveFile(foreign))
	require.NoError(t, os.WriteFile(foreign, []byte("foreign"), 0o644))
	_, err = linkSnapshotsExceptCommitment(src.Snap, out.Snap)
	require.ErrorContains(t, err, "does not match source")
	require.Equal(t, before, snapshotTree(t, src.Snap))
}

func TestLinkSnapshotsRefusesNonRegularSourceFile(t *testing.T) {
	src := sourceDatadirFixture(t)
	require.NoError(t, os.Symlink(filepath.Join(src.SnapDomain, "v1.0-accounts.0-64.kv"), filepath.Join(src.SnapDomain, "v1.0-storage.64-128.kv")))
	_, err := linkSnapshotsExceptCommitment(src.Snap, datadir.New(t.TempDir()).Snap)
	require.ErrorContains(t, err, "not a regular file")
}

func TestPathsOverlap(t *testing.T) {
	src := sourceDatadirFixture(t)
	symlinked := filepath.Join(t.TempDir(), "out")
	require.NoError(t, os.Symlink(src.DataDir, symlinked))
	for _, path := range []string{src.DataDir, filepath.Join(src.Snap, "out"), symlinked} {
		nested, err := pathsOverlap(src.DataDir, path)
		require.NoError(t, err)
		require.True(t, nested, path)
	}
	nested, err := pathsOverlap(src.DataDir, filepath.Join(t.TempDir(), "out"))
	require.NoError(t, err)
	require.False(t, nested)
}

func TestDatadirHasFiles(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "snapshots"), 0o755))
	hasFiles, err := datadirHasFiles(root)
	require.NoError(t, err)
	require.False(t, hasFiles)
	require.NoError(t, os.WriteFile(filepath.Join(root, "stale"), []byte("stale"), 0o644))
	hasFiles, err = datadirHasFiles(root)
	require.NoError(t, err)
	require.True(t, hasFiles)
}
