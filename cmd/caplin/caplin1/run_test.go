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

package caplin1

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/db/datadir"
)

func TestRunCaplinServiceRefusesPQ(t *testing.T) {
	dirs := datadir.Open(t.TempDir())
	cfg := clparams.CaplinConfig{
		CustomConfigPath:       "../../../cl/clparams/testdata/pq-devnet-2/config.yaml",
		CustomGenesisStatePath: filepath.Join(dirs.DataDir, "genesis.ssz"),
	}
	err := RunCaplinService(t.Context(), nil, cfg, dirs, nil, nil, nil, nil)
	require.EqualError(t, err, "PQ support is incomplete")
	files, err := os.ReadDir(dirs.DataDir)
	require.NoError(t, err)
	require.Empty(t, files)
}
