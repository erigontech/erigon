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
	"compress/gzip"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/genesisdb"
	"github.com/erigontech/erigon/cl/phase1/core/checkpoint_sync"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/datadir"
)

func TestIzarGenesisStartAndRestart(t *testing.T) {
	for _, tc := range []struct {
		preset      string
		core, orbit int
		root        string
		epochRoots  []string
	}{
		{
			preset: "minimal", core: 40, orbit: 16,
			root: "0x90170fd5af328c68b5535ee941bb6818afb8cb84e5e60996894981ced765560d",
			epochRoots: []string{
				"0xa307d76509de8aa9d57078d9da3665ff8c6442f2ada1eac87cc64f39cfc3fb83",
				"0x92c6dd04b930950dd366ed15c2003dd55580291339b67143f8bda52abe0d3d94",
				"0xd7689f94b4b7a7b9d4fb33b6dc69e3853e2119e446fbfe72a0e443bce7bcaac0",
				"0x618657ddb7fbc503d08147fed53f7a9f605f681f932b5551746cebcebca1b5d5",
			},
		},
		{
			preset: "mainnet", core: 128, orbit: 0,
			root: "0x484e0c6ce8eb500fae74c1b365900f2da37ec5e122a5921090d2616bb5fe6bc1",
			epochRoots: []string{
				"0x4582b92be989851b23e2cc225b1bb89654e1117bfd03cb812d96fb19006e7f52",
				"0x936d05e91a25781da62c07cfa3f787b5454a07a9f71ad3fdfce5bbfc82e3d793",
				"0x35083b9425657f6f0b687729523719571c3b6aad51f2292786d96d2cc45fcb4c",
				"0x8f1b07e9c6beefe936b020421699fa2908a0357cec6276bb0802d24c0b64d336",
			},
		},
	} {
		t.Run(tc.preset, func(t *testing.T) {
			cfg, _, err := clparams.CustomConfig("testdata/izar_genesis_" + tc.preset + ".yaml")
			require.NoError(t, err)
			genesis, err := loadGenesisStateFromSSZ(readGzip(t, "testdata/izar_genesis_"+tc.preset+".ssz.gz"), &cfg)
			require.NoError(t, err)
			dirs := datadir.New(t.TempDir())
			require.NoError(t, genesisdb.NewGenesisDB(&cfg, dirs.CaplinGenesis).Initialize(genesis))
			restart := func() *state.CachingBeaconState {
				s, err := checkpoint_sync.ReadOrFetchLatestBeaconState(t.Context(), dirs, &cfg, clparams.CaplinConfig{DisabledCheckpointSync: true}, genesisdb.NewGenesisDB(&cfg, dirs.CaplinGenesis))
				require.NoError(t, err)
				require.Equal(t, clparams.IzarVersion, s.Version())
				return s
			}

			s := restart()
			requireStateRoot(t, tc.root, s)
			set := s.GetAttestingSets().Get(0)
			require.Equal(t, tc.core, set.Core.Length())
			require.Equal(t, tc.orbit, set.Orbit.Length())
			for i, root := range tc.epochRoots {
				require.NoError(t, transition.DefaultMachine.ProcessSlots(s, uint64(i+1)*cfg.SlotsPerEpoch))
				requireStateRoot(t, root, s)
			}

			lastRoot := tc.epochRoots[len(tc.epochRoots)-1]
			copied, err := s.Copy()
			require.NoError(t, err)
			requireStateRoot(t, lastRoot, copied)
			enc, err := utils.EncodeSSZSnappy(copied)
			require.NoError(t, err)
			record := checkpoint_sync.EncodeFinalizedStateRoot(enc, common.HexToHash(lastRoot))
			require.NoError(t, os.WriteFile(filepath.Join(dirs.CaplinLatest, clparams.LatestFinalizedStateFileName), enc, 0o644))
			require.NoError(t, os.WriteFile(filepath.Join(dirs.CaplinLatest, checkpoint_sync.FinalizedStateRootFileName(enc)), record, 0o644))
			finalized := restart()
			requireStateRoot(t, lastRoot, finalized)
			require.Equal(t, lastRoot, finalized.PeekPreviousStateRoot().Hex())
		})
	}
}

func requireStateRoot(t *testing.T, want string, s *state.CachingBeaconState) {
	t.Helper()
	root, err := s.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, want, common.Hash(root).Hex())
}

func readGzip(t *testing.T, path string) []byte {
	t.Helper()
	file, err := os.Open(path)
	require.NoError(t, err)
	defer file.Close()
	reader, err := gzip.NewReader(file)
	require.NoError(t, err)
	data, err := io.ReadAll(reader)
	require.NoError(t, err)
	return data
}
