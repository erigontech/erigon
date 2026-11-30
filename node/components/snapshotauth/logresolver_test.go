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

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

func logDirWith(t *testing.T, entries []map[string]any, id string) string {
	t.Helper()
	d := t.TempDir()
	raw, err := scid.MarshalLog(entries)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(d, id+".json"), raw, 0o600))
	return d
}

// An operator can hand a node the trust root's log the same way they
// hand it the trust root itself, with no network involved.
func TestDirLogResolver_ResolvesATrustRootFromDisk(t *testing.T) {
	entries, id := claimLog(t, seedOf(0x11), hostKey(t))
	dir := logDirWith(t, entries, id)

	roots, err := ParseTrustRoots(scid.DIDPrefix + id)
	require.NoError(t, err)

	resolved, err := ResolveTrustRoots(roots, DirLogResolver(dir))
	require.NoError(t, err)
	require.Len(t, resolved, 1)
	require.Equal(t, id, resolved[0].SCID)
	require.NotEmpty(t, resolved[0].State.Authorities)
}

// A log filed under the wrong name is caught by the binding back to the
// requested identity, not by trusting the filename.
func TestDirLogResolver_MisfiledLogIsRefused(t *testing.T) {
	entries, id := claimLog(t, seedOf(0x11), hostKey(t))
	_, other := claimLog(t, seedOf(0x22), hostKey(t))
	dir := logDirWith(t, entries, other)

	roots, err := ParseTrustRoots(scid.DIDPrefix + other)
	require.NoError(t, err)

	_, err = ResolveTrustRoots(roots, DirLogResolver(dir))
	require.Error(t, err)
	require.Contains(t, err.Error(), "does not identify it")
	require.NotEmpty(t, id)
}

func TestDirLogResolver_MissingLogNamesWhereItLooked(t *testing.T) {
	dir := t.TempDir()
	_, id := claimLog(t, seedOf(0x11), hostKey(t))

	_, err := DirLogResolver(dir)(id)
	require.Error(t, err)
	require.Contains(t, err.Error(), dir)
}

// A trust root's identity must not be resolvable by path traversal from
// whatever string arrived in a config or off the wire.
func TestDirLogResolver_RefusesANameThatIsNotAnIdentifier(t *testing.T) {
	dir := t.TempDir()
	for _, bad := range []string{"../secrets", "a/b", "", "."} {
		_, err := DirLogResolver(dir)(bad)
		require.Error(t, err, "%q", bad)
	}
}
