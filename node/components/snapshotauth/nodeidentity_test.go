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
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

func storeIn(t *testing.T) NodeIdentityStore {
	t.Helper()
	dir := t.TempDir()
	return NodeIdentityStore{
		Path:       filepath.Join(dir, "datadir", "snapshot-identity.json"),
		BackupPath: filepath.Join(dir, "backup", "snapshot-identity.json"),
	}
}

func seedOf(fill byte) []byte {
	b := make([]byte, 32)
	for i := range b {
		b[i] = fill
	}
	return b
}

func nodeKeySet() [][]byte {
	k := make([]byte, 33)
	k[0] = 0x02
	return [][]byte{k}
}

func mintAt(t *testing.T, s NodeIdentityStore, seed []byte) *NodeIdentity {
	t.Helper()
	id, err := s.LoadOrMint(t.Context(), scid.SeedKeyring{Seed: seed}, nodeKeySet(), time.Unix(1764500000, 0).UTC())
	require.NoError(t, err)
	return id
}

func TestNodeIdentity_MintsOnceAndReloads(t *testing.T) {
	s := storeIn(t)

	first := mintAt(t, s, seedOf(0x11))
	require.NotEmpty(t, first.SCID)
	require.Equal(t, "did:scid:vh:1:"+first.SCID, first.DID)

	second := mintAt(t, s, seedOf(0x11))
	require.Equal(t, first.SCID, second.SCID, "a restart is not a new identity")
}

// The seed decides the identity only at mint. After adoption the node's own
// key is deliberately out of the authority set, so a seed that no longer
// matches must not re-mint.
func TestNodeIdentity_ADifferentSeedDoesNotReMint(t *testing.T) {
	s := storeIn(t)
	first := mintAt(t, s, seedOf(0x11))

	second := mintAt(t, s, seedOf(0x99))
	require.Equal(t, first.SCID, second.SCID, "the log is authoritative, not the seed")
}

func TestNodeIdentity_MaintainsTheBackup(t *testing.T) {
	s := storeIn(t)
	id := mintAt(t, s, seedOf(0x11))

	backup, err := os.ReadFile(s.BackupPath)
	require.NoError(t, err)
	require.NotEmpty(t, backup)

	primary, err := os.ReadFile(s.Path)
	require.NoError(t, err)
	require.Equal(t, primary, backup)
	require.NotEmpty(t, id.SCID)
}

// The point of the backup: the datadir is disposable.
func TestNodeIdentity_StartSourcesTheBackupWhenTheDatadirIsGone(t *testing.T) {
	s := storeIn(t)
	first := mintAt(t, s, seedOf(0x11))

	require.NoError(t, dir.RemoveAll(filepath.Dir(s.Path)))

	restored := mintAt(t, s, seedOf(0x11))
	require.Equal(t, first.SCID, restored.SCID,
		"wiping the datadir must not cost the identity")

	_, err := os.Stat(s.Path)
	require.NoError(t, err, "the primary copy is put back")
}

func TestNodeIdentity_CorruptLogIsAnErrorNotAFreshIdentity(t *testing.T) {
	s := storeIn(t)
	mintAt(t, s, seedOf(0x11))
	require.NoError(t, os.WriteFile(s.Path, []byte("{not a log"), 0o600))

	_, err := s.LoadOrMint(t.Context(), scid.SeedKeyring{Seed: seedOf(0x11)}, nodeKeySet(), time.Unix(1764500000, 0).UTC())
	require.Error(t, err, "silently minting a new identity would lose every delegation")
}

// A tampered entry must not read as a shorter, still-valid history.
func TestNodeIdentity_TamperedLogIsRefused(t *testing.T) {
	s := storeIn(t)
	mintAt(t, s, seedOf(0x11))

	raw, err := os.ReadFile(s.Path)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(s.Path, append(raw[:len(raw)-1], ' '), 0o600))

	_, err = s.LoadOrMint(t.Context(), scid.SeedKeyring{Seed: seedOf(0x11)}, nodeKeySet(), time.Unix(1764500000, 0).UTC())
	require.Error(t, err)
}

// Two copies that are not the same history is a fork, and picking one
// silently would make the node answer differently depending on which disk
// survived.
func TestNodeIdentity_DivergedCopiesAreRefused(t *testing.T) {
	s := storeIn(t)
	mintAt(t, s, seedOf(0x11))

	other := storeIn(t)
	stranger := mintAt(t, other, seedOf(0x77))
	raw, err := os.ReadFile(other.Path)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(s.BackupPath, raw, 0o600))

	_, err = s.LoadOrMint(t.Context(), scid.SeedKeyring{Seed: seedOf(0x11)}, nodeKeySet(), time.Unix(1764500000, 0).UTC())
	require.Error(t, err, "two different identities, no safe pick")
	require.NotEmpty(t, stranger.SCID)
}

func TestNodeIdentity_NoBackupConfiguredStillWorks(t *testing.T) {
	dir := t.TempDir()
	s := NodeIdentityStore{Path: filepath.Join(dir, "snapshot-identity.json")}

	id, err := s.LoadOrMint(t.Context(), scid.SeedKeyring{Seed: seedOf(0x11)}, nodeKeySet(), time.Unix(1764500000, 0).UTC())
	require.NoError(t, err)
	require.NotEmpty(t, id.SCID)
}
