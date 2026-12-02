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

package fetch

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/snapcfg"
)

func genesisFile(t *testing.T, items snapcfg.PreverifiedItems) string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, snapcfg.WritePinnedGenesis(dir, items))
	return filepath.Join(dir, snapcfg.GenesisFileName)
}

func TestPinGenesisIntoAFreshDatadir(t *testing.T) {
	snapDir := t.TempDir()
	items := snapcfg.PreverifiedItems{{Name: "v1.1-000000-000100-headers.seg", Hash: "aa"}}

	require.NoError(t, pinGenesis(snapDir, genesisFile(t, items)))

	got, present, err := snapcfg.LoadPinnedGenesis(snapDir)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, items, got)
}

func TestPinGenesisKeepsTheSamePin(t *testing.T) {
	snapDir := t.TempDir()
	items := snapcfg.PreverifiedItems{{Name: "v1.1-000000-000100-headers.seg", Hash: "aa"}}
	require.NoError(t, snapcfg.WritePinnedGenesis(snapDir, items))

	require.NoError(t, pinGenesis(snapDir, genesisFile(t, items)))
}

func TestPinGenesisRefusesToChangeThePin(t *testing.T) {
	snapDir := t.TempDir()
	require.NoError(t, snapcfg.WritePinnedGenesis(snapDir, snapcfg.PreverifiedItems{{Name: "v1.1-000000-000100-headers.seg", Hash: "aa"}}))
	other := genesisFile(t, snapcfg.PreverifiedItems{{Name: "v1.1-000000-000100-headers.seg", Hash: "bb"}})

	require.Error(t, pinGenesis(snapDir, other))
}

func TestPinGenesisRefusesAnUnreadableFile(t *testing.T) {
	bad := filepath.Join(t.TempDir(), snapcfg.GenesisFileName)
	require.NoError(t, os.WriteFile(bad, []byte("not toml ="), 0o644))
	require.Error(t, pinGenesis(t.TempDir(), bad))
}
