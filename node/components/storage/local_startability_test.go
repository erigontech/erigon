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
)

// A selection can be sound and only partly realised: the node holds values
// to one step while the set it is fetching reaches further. In that window
// its own files are what execution resumes from, and nothing else asks
// whether they can be resumed from.
func TestTheLocalFileSetAnswersWhetherItCanBeResumedFrom(t *testing.T) {
	t.Parallel()
	write := func(t *testing.T, snapDir string, names ...string) {
		t.Helper()
		for _, name := range names {
			full := filepath.Join(snapDir, name)
			require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
			require.NoError(t, os.WriteFile(full, []byte("x"), 0o600))
		}
	}

	t.Run("values without the resume step cannot be resumed from", func(t *testing.T) {
		snapDir := t.TempDir()
		write(t, snapDir,
			"domain/v2.0-commitment.406-407.kv",
			"domain/v2.1-accounts.406-407.kv",
			"history/v2.1-accounts.405-406.v",
			"history/v2.0-storage.405-406.v",
			"history/v2.1-code.405-406.v",
		)
		step, gap := startabilityGapOnDisk(snapDir)
		require.True(t, gap)
		require.Equal(t, uint64(406), step)
	})

	t.Run("the resume step held makes it startable", func(t *testing.T) {
		snapDir := t.TempDir()
		write(t, snapDir,
			"domain/v2.0-commitment.406-407.kv",
			"history/v2.1-accounts.406-407.v",
			"history/v2.0-storage.406-407.v",
			"history/v2.1-code.406-407.v",
		)
		_, gap := startabilityGapOnDisk(snapDir)
		require.False(t, gap)
	})

	t.Run("an empty datadir has no frontier to resume into", func(t *testing.T) {
		_, gap := startabilityGapOnDisk(t.TempDir())
		require.False(t, gap)
		_, gap = startabilityGapOnDisk("")
		require.False(t, gap)
	})
}
