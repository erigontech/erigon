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
	cfg := clparams.CaplinConfig{
		CustomConfigPath:       "../../../cl/clparams/testdata/pq.yaml",
		CustomGenesisStatePath: filepath.Join(t.TempDir(), "genesis.ssz"),
	}
	dirs := datadir.Open(t.TempDir())
	err := RunCaplinService(t.Context(), nil, cfg, dirs, nil, nil, nil, nil)
	require.EqualError(t, err, "PQ support is incomplete: PQ_FORK_EPOCH is scheduled at 5")
	files, err := os.ReadDir(dirs.DataDir)
	require.NoError(t, err)
	require.Empty(t, files)
}

func TestRunCaplinServiceRejectsUnknownNetwork(t *testing.T) {
	cfg := clparams.CaplinConfig{NetworkId: clparams.CustomNetwork}
	err := RunCaplinService(t.Context(), nil, cfg, datadir.Open(t.TempDir()), nil, nil, nil, nil)
	require.ErrorContains(t, err, "unknown Caplin network")
}

func TestRunCaplinServiceChecksPrivateMarker(t *testing.T) {
	for _, tc := range []struct {
		want string
		cfg  clparams.CaplinConfig
		dir  bool
	}{
		{"--caplin.blocks-archive", clparams.CaplinConfig{Retention: clparams.CaplinRetention{Blocks: true}}, false},
		{"--caplin.states-archive", clparams.CaplinConfig{Retention: clparams.CaplinRetention{Blocks: true, States: true}}, false},
		{"--caplin.blobs-archive-from-slot", clparams.CaplinConfig{Retention: clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true}}}, false},
		{"not a regular file", clparams.CaplinConfig{}, true},
	} {
		t.Run(tc.want, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			path := filepath.Join(dirs.Snap, "caplin-private.txt")
			require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, "v1.1-000000-000100-beaconblocks.seg"), nil, 0o600))
			if tc.dir {
				require.NoError(t, os.Mkdir(path, 0o700))
			} else {
				require.NoError(t, os.WriteFile(path, []byte("private\n"), 0o600))
			}
			err := RunCaplinService(t.Context(), nil, tc.cfg, dirs, nil, nil, nil, nil)
			require.ErrorContains(t, err, path)
			require.ErrorContains(t, err, tc.want)
		})
	}
}
