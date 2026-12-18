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

package snapshotsync

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/db/kv"
)

func TestDumpRandaoMixes(t *testing.T) {
	for _, slotsPerEpoch := range []uint64{8, 16} {
		cfg := clparams.MainnetBeaconConfig
		cfg.SlotsPerEpoch = slotsPerEpoch
		to := 2 * slotsPerEpoch
		mix := func(slot uint64) []byte {
			return append(make([]byte, 31), byte(slot))
		}

		t.Run("missing epoch start row freezes nothing", func(t *testing.T) {
			files, err := dumpEpochRowsTestRange(t, &cfg, kv.RandaoMixes, map[uint64][]byte{0: mix(0)}, to)
			require.NoError(t, err)
			require.Empty(t, files)
		})

		t.Run("complete rows are written, other slots stay empty", func(t *testing.T) {
			rows := map[uint64][]byte{0: mix(0), slotsPerEpoch: mix(slotsPerEpoch)}
			files, err := dumpEpochRowsTestRange(t, &cfg, kv.RandaoMixes, rows, to)
			require.NoError(t, err)
			require.Len(t, files, 1)
			words := readSegmentWords(t, files[0])
			require.Len(t, words, int(to))
			for slot, word := range words {
				if uint64(slot)%slotsPerEpoch == 0 {
					require.Equal(t, mix(uint64(slot)), word)
				} else {
					require.Empty(t, word)
				}
			}
		})

		t.Run("row of wrong length is rejected", func(t *testing.T) {
			rows := map[uint64][]byte{0: mix(0), slotsPerEpoch: {1, 2, 3}}
			_, err := dumpEpochRowsTestRange(t, &cfg, kv.RandaoMixes, rows, to)
			require.ErrorContains(t, err, "expected 32 bytes, got 3")
		})

		t.Run("rows are required from the genesis epoch on", func(t *testing.T) {
			genesisCfg := cfg
			genesisCfg.GenesisSlot = slotsPerEpoch

			files, err := dumpEpochRowsTestRange(t, &genesisCfg, kv.RandaoMixes, nil, slotsPerEpoch)
			require.NoError(t, err)
			require.Len(t, files, 1)

			files, err = dumpEpochRowsTestRange(t, &genesisCfg, kv.RandaoMixes, map[uint64][]byte{0: mix(0)}, to)
			require.NoError(t, err)
			require.Empty(t, files)
		})

		t.Run("genesis slot inside an epoch requires that epoch's row", func(t *testing.T) {
			genesisCfg := cfg
			genesisCfg.GenesisSlot = slotsPerEpoch + 1

			files, err := dumpEpochRowsTestRange(t, &genesisCfg, kv.RandaoMixes, map[uint64][]byte{0: mix(0)}, to)
			require.NoError(t, err)
			require.Empty(t, files)
		})
	}
}
