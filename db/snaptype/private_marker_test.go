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

package snaptype_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/snaptype"
)

func TestPrivateMarkerRoundTrip(t *testing.T) {
	snapDir := t.TempDir()
	marker := filepath.Join(snapDir, snaptype.PrivateMarkerName)

	present, err := snaptype.HasPrivateMarker(snapDir)
	require.NoError(t, err)
	require.False(t, present)

	created, err := snaptype.WritePrivateMarker(snapDir)
	require.NoError(t, err)
	require.True(t, created)
	content, err := os.ReadFile(marker)
	require.NoError(t, err)
	require.Equal(t, "private\n", string(content))
	require.NoFileExists(t, marker+".tmp")

	present, err = snaptype.HasPrivateMarker(snapDir)
	require.NoError(t, err)
	require.True(t, present)

	created, err = snaptype.WritePrivateMarker(snapDir)
	require.NoError(t, err)
	require.False(t, created)
}

func TestPrivateMarkerThatCannotBeReadIsAnError(t *testing.T) {
	for title, write := range map[string]func(marker string) error{
		"directory":     func(marker string) error { return os.Mkdir(marker, 0o700) },
		"other content": func(marker string) error { return os.WriteFile(marker, []byte("public\n"), 0o600) },
		"empty":         func(marker string) error { return os.WriteFile(marker, nil, 0o600) },
	} {
		t.Run(title, func(t *testing.T) {
			snapDir := t.TempDir()
			marker := filepath.Join(snapDir, snaptype.PrivateMarkerName)
			require.NoError(t, write(marker))
			present, err := snaptype.HasPrivateMarker(snapDir)
			require.ErrorContains(t, err, marker)
			require.False(t, present)
			created, err := snaptype.WritePrivateMarker(snapDir)
			require.ErrorContains(t, err, marker)
			require.False(t, created)
		})
	}
}

func TestIsPrivateName(t *testing.T) {
	for name, private := range map[string]bool{
		"caplin-private.txt":                          true,
		"caplin-private.txt.torrent":                  true,
		"v1.1-000020-000030-beaconblocks.seg":         true,
		"v1.1-000020-000030-beaconblocks.idx":         true,
		"v1.1-000020-000030-beaconblocks.seg.torrent": true,
		"v1.1-000000000-000000100-beaconblocks.seg":   true,
		"v1.1-000020-000030-blobsidecars.seg":         false,
		"v1.1-000020-000030-blocksidecars.idx":        false,
		"v1.1-000020-000030-headers.seg":              false,
		"caplin/v1.1-000000-000050-BlockRoot.seg":     false,
		"domain/v2.0-accounts.0-64.kv":                false,
		"salt-blocks.txt":                             false,
		"erigondb.toml":                               false,
	} {
		require.Equal(t, private, snaptype.IsPrivateName(name), name)
	}
}
