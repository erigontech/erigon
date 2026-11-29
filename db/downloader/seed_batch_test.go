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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// The seed list is a snapshot of names taken by a disk scan, so a file can be
// deleted before Seed reaches it. That name is unseedable, but the rest of the
// batch is fine and must still be registered.
func TestSeedContinuesPastAFileThatVanished(t *testing.T) {
	require := require.New(t)
	test := newDownloaderTest(t)
	ctx := t.Context()

	present := "b.seg"
	require.NoError(os.WriteFile(filepath.Join(test.dirs.Snap, present), []byte(present), 0o666))

	grpcServer, _ := NewGrpcServer(test.downloader)
	server := NewRpcClient(DirectGrpcServerClient(grpcServer), test.dirs.Snap)

	require.NoError(server.Seed(ctx, []string{"a.seg", present}))
	require.Equal(1, len(test.downloader.torrentClient.Torrents()))
}

// A name that fails for any other reason is reported, but it must not cost the
// rest of the batch either — Delete has always worked this way.
func TestSeedReportsABadNameWithoutDroppingTheRest(t *testing.T) {
	require := require.New(t)
	test := newDownloaderTest(t)
	ctx := t.Context()

	present := "b.seg"
	require.NoError(os.WriteFile(filepath.Join(test.dirs.Snap, present), []byte(present), 0o666))

	grpcServer, _ := NewGrpcServer(test.downloader)
	server := NewRpcClient(DirectGrpcServerClient(grpcServer), test.dirs.Snap)

	err := server.Seed(ctx, []string{"../escape.seg", present})
	require.Error(err)
	require.Contains(err.Error(), "escape.seg")
	require.Equal(1, len(test.downloader.torrentClient.Torrents()))
}
