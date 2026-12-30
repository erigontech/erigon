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

	for _, tc := range []struct{ write, stored uint64 }{{30_000, 30_000}, {40_000, 30_000}, {20_000, 20_000}} {
		require.NoError(t, snaptype.WritePrivateMarker(snapDir, tc.write))
		firstSlot, present, err := snaptype.ReadPrivateMarker(snapDir)
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, tc.stored, firstSlot, "after writing %d", tc.write)
	}
	content, err := os.ReadFile(marker)
	require.NoError(t, err)
	require.Equal(t, "private\n20000\n", string(content))
	require.NoFileExists(t, marker+".tmp")

	isPrivate, err := snaptype.PrivateNames(snapDir)
	require.NoError(t, err)
	require.True(t, isPrivate("v1.1-000020-000030-beaconblocks.seg"))
}

func TestWritePrivateMarkerLeavesLinkedFileIntact(t *testing.T) {
	snapDir := t.TempDir()
	marker := filepath.Join(snapDir, snaptype.PrivateMarkerName)
	target := filepath.Join(snapDir, "unrelated")
	require.NoError(t, os.WriteFile(target, []byte("original"), 0o600))
	if err := os.Symlink(target, marker+".tmp"); err != nil {
		t.Logf("using a hard link because symlink creation failed: %v", err)
		require.NoError(t, os.Link(target, marker+".tmp"))
	}

	require.NoError(t, snaptype.WritePrivateMarker(snapDir, 30_000))
	require.NoFileExists(t, marker+".tmp")
	content, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, "original", string(content))
	info, err := os.Lstat(marker)
	require.NoError(t, err)
	require.True(t, info.Mode().IsRegular())
	slot, present, err := snaptype.ReadPrivateMarker(snapDir)
	require.NoError(t, err)
	require.True(t, present)
	require.EqualValues(t, 30_000, slot)
}

func privateNamesOfMarkedDir(t *testing.T, snapDir string) func(string) bool {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, snaptype.PrivateMarkerName), []byte("private\n"), 0o600))
	isPrivate, err := snaptype.PrivateNames(snapDir)
	require.NoError(t, err)
	return isPrivate
}

func TestPrivateNamesNeedTheMarker(t *testing.T) {
	const segment = "v1.1-000020-000030-beaconblocks.seg"
	snapDir := t.TempDir()

	isPrivate, err := snaptype.PrivateNames(snapDir)
	require.NoError(t, err)
	require.False(t, isPrivate(segment))

	require.True(t, privateNamesOfMarkedDir(t, snapDir)(segment))
}

func TestPrivateMarkerAcceptsFirstSlot(t *testing.T) {
	for _, slot := range []string{"30000", "0", "18446744073709551615"} {
		t.Run(slot, func(t *testing.T) {
			snapDir := t.TempDir()
			marker := filepath.Join(snapDir, snaptype.PrivateMarkerName)
			require.NoError(t, os.WriteFile(marker, []byte("private\n"+slot+"\n"), 0o600))

			isPrivate, err := snaptype.PrivateNames(snapDir)
			require.NoError(t, err)
			require.True(t, isPrivate("v1.1-000020-000030-beaconblocks.seg"))
		})
	}
}

func TestPrivateMarkerRejectsMalformedContent(t *testing.T) {
	snapDir := t.TempDir()
	marker := filepath.Join(snapDir, snaptype.PrivateMarkerName)
	const sum = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	for _, content := range []string{
		"private\nx\n",
		"private\npending v1.1-000010-000020-beaconblocks.seg\n",
		"private\npending " + sum + " ../v1.1-000010-000020-beaconblocks.seg\n",
		"private\nv1.1-000010-000020-beaconblocks.idx\n",
		"private\npending " + sum + " v1.1-000010-000020-beaconblocks.seg\n30000\n",
		"private\n30000",
		"private\n30000\n\n",
		"private\n-1\n",
		"private\n 1\n",
		"private\n\n",
		"private\n18446744073709551616\n",
		"private",
		"",
	} {
		require.NoError(t, os.WriteFile(marker, []byte(content), 0o600))
		isPrivate, err := snaptype.PrivateNames(snapDir)
		require.ErrorContains(t, err, "unexpected content", "marker %q", content)
		require.Nil(t, isPrivate)
	}
}

func TestPrivateMarkerThatCannotBeReadIsAnError(t *testing.T) {
	for title, write := range map[string]func(marker string) error{
		"directory":     func(marker string) error { return os.Mkdir(marker, 0o700) },
		"other content": func(marker string) error { return os.WriteFile(marker, []byte("public\n"), 0o600) },
		"empty":         func(marker string) error { return os.WriteFile(marker, nil, 0o600) },
		"bad slot":      func(marker string) error { return os.WriteFile(marker, []byte("private\nx\n"), 0o600) },
		"cut slot":      func(marker string) error { return os.WriteFile(marker, []byte("private\n30"), 0o600) },
	} {
		t.Run(title, func(t *testing.T) {
			snapDir := t.TempDir()
			marker := filepath.Join(snapDir, snaptype.PrivateMarkerName)
			require.NoError(t, write(marker))
			isPrivate, err := snaptype.PrivateNames(snapDir)
			require.ErrorContains(t, err, marker)
			require.Nil(t, isPrivate)
			require.ErrorContains(t, snaptype.WritePrivateMarker(snapDir, 1), marker)
		})
	}
}

func TestPrivateNames(t *testing.T) {
	isPrivate := privateNamesOfMarkedDir(t, t.TempDir())
	for name, private := range map[string]bool{
		snaptype.PrivateMarkerName:                    true,
		snaptype.PrivateMarkerName + ".torrent":       true,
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

		`C:\erigon\snapshots\` + snaptype.PrivateMarkerName:       true,
		`C:\erigon\snapshots\v1.1-000020-000030-beaconblocks.seg`: true,
		`C:\erigon\snapshots\v1.1-000020-000030-headers.seg`:      false,
	} {
		require.Equal(t, private, isPrivate(name), name)
	}
}
