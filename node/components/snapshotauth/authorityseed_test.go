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

package snapshotauth

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

func seedStoreIn(t *testing.T) AuthoritySeedStore {
	t.Helper()
	d := t.TempDir()
	return AuthoritySeedStore{
		Path:       filepath.Join(d, "datadir", "snapshot-authority.seed"),
		BackupPath: filepath.Join(d, "backup", "snapshot-authority.seed"),
	}
}

func TestAuthoritySeed_CreatedOnceAndReloaded(t *testing.T) {
	s := seedStoreIn(t)

	first, err := s.LoadOrCreate()
	require.NoError(t, err)
	require.Len(t, first, scid.MinSeedLen)

	second, err := s.LoadOrCreate()
	require.NoError(t, err)
	require.Equal(t, first, second, "a restart must not change the key that extends the log")
}

// The seed is the other half the datadir cannot be allowed to take with it.
func TestAuthoritySeed_SourcedFromBackupWhenTheDatadirIsGone(t *testing.T) {
	s := seedStoreIn(t)
	first, err := s.LoadOrCreate()
	require.NoError(t, err)

	require.NoError(t, dir.RemoveAll(filepath.Dir(s.Path)))

	restored, err := s.LoadOrCreate()
	require.NoError(t, err)
	require.Equal(t, first, restored)

	_, err = os.Stat(s.Path)
	require.NoError(t, err, "the primary copy is put back")
}

func TestAuthoritySeed_IsNotWorldReadable(t *testing.T) {
	s := seedStoreIn(t)
	_, err := s.LoadOrCreate()
	require.NoError(t, err)

	for _, p := range []string{s.Path, s.BackupPath} {
		info, err := os.Stat(p)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o600), info.Mode().Perm(), "%s", p)
	}
}

// Regenerating over a damaged seed would leave a log nothing can extend.
func TestAuthoritySeed_DamagedSeedIsAnErrorNotAFreshOne(t *testing.T) {
	s := seedStoreIn(t)
	_, err := s.LoadOrCreate()
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(s.Path, []byte("short"), 0o600))

	_, err = s.LoadOrCreate()
	require.Error(t, err)
}

func TestAuthoritySeed_DivergedCopiesAreRefused(t *testing.T) {
	s := seedStoreIn(t)
	_, err := s.LoadOrCreate()
	require.NoError(t, err)

	other := make([]byte, scid.MinSeedLen)
	for i := range other {
		other[i] = 0x5e
	}
	require.NoError(t, os.WriteFile(s.BackupPath, other, 0o600))

	_, err = s.LoadOrCreate()
	require.Error(t, err, "two different keys, no safe pick")
}

func TestAuthoritySeed_NoBackupConfiguredStillWorks(t *testing.T) {
	s := AuthoritySeedStore{Path: filepath.Join(t.TempDir(), "snapshot-authority.seed")}

	seed, err := s.LoadOrCreate()
	require.NoError(t, err)
	require.Len(t, seed, scid.MinSeedLen)
}
