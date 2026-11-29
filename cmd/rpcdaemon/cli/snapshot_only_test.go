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

package cli

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/execution/chain/networkname"
)

func TestConfigureSnapshotOnly(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	snapDir := filepath.Join(dataDir, datadir.SnapDir)

	cfg := &httpcfg.HttpCfg{}
	require.NoError(t, ConfigureSnapshotOnly(cfg, snapDir, ":8545", networkname.Hoodi))
	require.Equal(t, dataDir, cfg.Dirs.DataDir, "the lock and the era receipts sit beside the snapshots")
	require.Equal(t, snapDir, cfg.Dirs.Snap)
	require.Equal(t, "", cfg.HttpListenAddress)
	require.Equal(t, 8545, cfg.HttpPort)
	require.Equal(t, networkname.Hoodi, cfg.Snap.ChainName)

	require.ErrorContains(t, ConfigureSnapshotOnly(cfg, dataDir, ":8545", ""), datadir.SnapDir, "a datadir is not its snapshot directory")
	require.ErrorContains(t, ConfigureSnapshotOnly(cfg, snapDir, "8545", ""), "--listen")
}
