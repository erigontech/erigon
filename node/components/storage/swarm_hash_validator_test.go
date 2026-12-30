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
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/components/storage/validation"
)

const anotherHash = "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd"

func rebuiltFile(t *testing.T) (dir, name string) {
	t.Helper()
	dir = t.TempDir()
	name = "v2.0-accounts.414-415.kv"
	content := bytes.Repeat([]byte("erigon-rebuilt-step"), 5000)
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), content, 0o644))
	return dir, name
}

func agreeing(hash string, names ...string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		if slices.Contains(names, name) {
			return hash, true
		}
		return "", false
	}
}

// A rebuild reproduces a name, not necessarily the bytes the swarm bound to it.
// Advertising those would offer one node's generation under an agreed name, so
// the file is held back — on disk and readable, but not offered.
func TestBytesTheSwarmBoundElsewhereAreNotAdvertised(t *testing.T) {
	t.Parallel()
	dir, name := rebuiltFile(t)
	writeTorrentFor(t, filepath.Join(dir, name))
	v := &SwarmHashValidator{SnapDir: dir, Agreed: agreeing(anotherHash, name)}

	err := v.ValidateStep(context.Background(), []*snapshot.FileEntry{{Name: name, Local: true}})

	require.Error(t, err)
	require.NotErrorIs(t, err, validation.ErrPause, "the disagreement is settled, not transient")
}

// The ordinary case: the rebuild reproduced the agreed bytes, so the name goes
// back to being publishable with nothing further to decide.
func TestRebuiltBytesMatchingTheSwarmAreAdvertised(t *testing.T) {
	t.Parallel()
	dir, name := rebuiltFile(t)
	dataPath := filepath.Join(dir, name)
	writeTorrentFor(t, dataPath)
	own, err := infoHashOfTorrent(dataPath + ".torrent")
	require.NoError(t, err)
	v := &SwarmHashValidator{SnapDir: dir, Agreed: agreeing(own, name)}

	require.NoError(t, v.ValidateStep(context.Background(),
		[]*snapshot.FileEntry{{Name: name, Local: true}}))
}

// A name the swarm has bound to nothing has nothing to disagree with: the node
// produced a range of its own, which is the ordinary case for a frontier it is
// ahead on.
func TestANameTheSwarmHasNotBoundIsAdvertised(t *testing.T) {
	t.Parallel()
	dir, name := rebuiltFile(t)
	writeTorrentFor(t, filepath.Join(dir, name))
	v := &SwarmHashValidator{SnapDir: dir, Agreed: agreeing(anotherHash)}

	require.NoError(t, v.ValidateStep(context.Background(),
		[]*snapshot.FileEntry{{Name: name, Local: true}}))
}

// The sidecar is minted after the bytes land, so a file without one yet has no
// hash to compare and the question is asked again next sweep.
func TestAFileWithNoSidecarYetIsAskedAgain(t *testing.T) {
	t.Parallel()
	dir, name := rebuiltFile(t)
	v := &SwarmHashValidator{SnapDir: dir, Agreed: agreeing(anotherHash, name)}

	err := v.ValidateStep(context.Background(), []*snapshot.FileEntry{{Name: name, Local: true}})

	require.ErrorIs(t, err, validation.ErrPause)
}
