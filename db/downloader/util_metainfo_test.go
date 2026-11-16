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

package downloader

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// A file rebuilt in place keeps its name and its sidecar. The sidecar
// then measures bytes the file no longer holds, and every validator
// reading it condemns a file that is in fact correct.
func TestMetainfoDescribesFile_StaleAfterRebuildInPlace(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	const name = "domain/v2.1-commitment.382-383.kvi"
	require.NoError(t, os.MkdirAll(filepath.Join(root, "domain"), 0o755))
	path := filepath.Join(root, name)
	require.NoError(t, os.WriteFile(path, bytes.Repeat([]byte("a"), 4096), 0o644))

	created, err := BuildTorrentIfNeed(t.Context(), name, root, NewAtomicTorrentFS(root))
	require.NoError(t, err)
	require.True(t, created)

	describes, err := metainfoDescribesFile(root, name)
	require.NoError(t, err)
	require.True(t, describes, "a freshly minted sidecar describes its file")

	require.NoError(t, os.WriteFile(path, bytes.Repeat([]byte("a"), 2048), 0o644))

	describes, err = metainfoDescribesFile(root, name)
	require.NoError(t, err)
	require.False(t, describes, "the sidecar measures bytes the rebuilt file no longer holds")
}

// No sidecar contradicts nothing, so it must not be reported as stale —
// otherwise every first-time seed would try to drop a file that is not
// there.
func TestMetainfoDescribesFile_NoSidecarContradictsNothing(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	const name = "domain/v2.1-commitment.382-383.kvi"
	require.NoError(t, os.MkdirAll(filepath.Join(root, "domain"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(root, name), []byte("abc"), 0o644))

	describes, err := metainfoDescribesFile(root, name)
	require.NoError(t, err)
	require.True(t, describes)
}
