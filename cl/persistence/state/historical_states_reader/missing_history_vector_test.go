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

package historical_states_reader

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

// A dense block_roots/state_roots history slot with a missing snapshot entry (a
// frozen data gap, never a valid state) must surface as ErrMissingHistoryVectorData
// so the antiquary re-antiquates past it instead of stalling permanently.
func TestReadHistoryHashVector_MissingEntryIsTyped(t *testing.T) {
	const size = uint64(64)
	const slot = 2 * size // needFromGenesis=0; window [slot-size, slot-1]

	genesisState, err := initial_state.GetGenesisState(t.Context(), chainspec.MainnetChainID)
	require.NoError(t, err)

	for _, tc := range []struct {
		name string
		hole uint64
	}{
		{"first-slot hole", slot - size},
		{"mid-window hole", slot - size/2},
		{"trailing hole", slot - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			tx, err := db.BeginRw(context.Background())
			require.NoError(t, err)
			defer tx.Rollback()

			var h [32]byte
			for s := slot - size; s < slot; s++ {
				if s == tc.hole {
					continue
				}
				h[0], h[1] = byte(s), byte(s>>8)
				require.NoError(t, tx.Put(kv.BlockRoot, base_encoding.Encode64ToBytes4(s), h[:]))
			}

			r := NewHistoricalStatesReader(&clparams.MainnetBeaconConfig, nil, nil, genesisState, nil, nil)
			getter := state_accessors.GetValFnTxAndSnapshot(tx, nil)
			out := solid.NewHashVector(int(size))

			err = r.readHistoryHashVector(tx, getter, genesisState.BlockRoots(), slot, size, kv.BlockRoot, out)
			require.ErrorIs(t, err, ErrMissingHistoryVectorData)
			require.ErrorContains(t, err, kv.BlockRoot)
		})
	}
}

// A non-empty but wrong-length entry is corruption, not a missing slot: it must
// surface as a hard error rather than ErrMissingHistoryVectorData (which would
// make the antiquary back off and retry forever).
func TestReadHistoryHashVector_CorruptEntryIsHardError(t *testing.T) {
	const size = uint64(64)
	const slot = 2 * size
	const corruptAt = slot - size/2

	genesisState, err := initial_state.GetGenesisState(t.Context(), chainspec.MainnetChainID)
	require.NoError(t, err)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	var h [32]byte
	for s := slot - size; s < slot; s++ {
		v := h[:]
		if s == corruptAt {
			v = h[:5] // non-empty, wrong length
		}
		h[0], h[1] = byte(s), byte(s>>8)
		require.NoError(t, tx.Put(kv.BlockRoot, base_encoding.Encode64ToBytes4(s), v))
	}

	r := NewHistoricalStatesReader(&clparams.MainnetBeaconConfig, nil, nil, genesisState, nil, nil)
	getter := state_accessors.GetValFnTxAndSnapshot(tx, nil)
	out := solid.NewHashVector(int(size))

	err = r.readHistoryHashVector(tx, getter, genesisState.BlockRoots(), slot, size, kv.BlockRoot, out)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrMissingHistoryVectorData)
	require.ErrorContains(t, err, "corrupt")
}

func TestReconstructUint64ListDump_ScanStopsAtLowestRowSlot(t *testing.T) {
	const readSlot, size = 3000, 8
	for _, tc := range []struct {
		name         string
		bucket       string
		version      clparams.StateVersion
		genesisSlot  uint64
		lowestSlot   uint64
		genesisRowed bool
	}{
		{"slashings", kv.ValidatorSlashings, clparams.Phase0Version, 1600, 1536, true},
		{"inactivity with altair genesis", kv.InactivityScores, clparams.AltairVersion, 1600, 1600, true},
		{"inactivity with phase0 genesis", kv.InactivityScores, clparams.Phase0Version, 1600, 1600, false},
		{"inactivity with phase0 genesis at slot 0", kv.InactivityScores, clparams.Phase0Version, 0, 0, false},
	} {
		genesisState := state.New(&clparams.MainnetBeaconConfig)
		genesisState.SetVersion(tc.version)
		require.NoError(t, genesisState.SetSlot(tc.genesisSlot))
		r := NewHistoricalStatesReader(&clparams.MainnetBeaconConfig, nil, nil, genesisState, nil, nil)
		read := func(t *testing.T, rows map[uint64][]byte) (keys []uint64, err error) {
			getter := func(bucket string, key []byte) ([]byte, error) {
				require.Equal(t, tc.bucket, bucket)
				slot := base_encoding.Decode64FromBytes4(key)
				require.LessOrEqual(t, slot, uint64(readSlot))
				keys = append(keys, slot)
				return rows[slot], nil
			}
			err = r.ReconstructUint64ListDump(getter, readSlot, tc.bucket, size, solid.NewUint64ListSSZ(size))
			return keys, err
		}

		t.Run(tc.name+"/no rows", func(t *testing.T) {
			keys, err := read(t, nil)
			require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
			require.GreaterOrEqual(t, slices.Min(keys), tc.lowestSlot)
			if tc.genesisRowed {
				require.Equal(t, []uint64{tc.lowestSlot}, keys)
			}
		})
		if tc.genesisRowed {
			t.Run(tc.name+"/genesis row lost with a later row", func(t *testing.T) {
				keys, err := read(t, map[uint64][]byte{tc.lowestSlot + 64: zstdDump(t, size*8)})
				require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
				require.LessOrEqual(t, len(keys), 2)
			})
		}
		if !tc.genesisRowed && tc.version == clparams.Phase0Version {
			t.Run(tc.name+"/first row above the genesis slot", func(t *testing.T) {
				_, err := read(t, map[uint64][]byte{tc.genesisSlot + 32: zstdDump(t, size*8)})
				require.NoError(t, err)
			})
		}
		t.Run(tc.name+"/row at the lowest slot", func(t *testing.T) {
			keys, err := read(t, map[uint64][]byte{tc.lowestSlot: zstdDump(t, size*8)})
			require.NoError(t, err)
			require.Contains(t, keys, uint64(readSlot), "the scan must start at the requested slot")
			require.GreaterOrEqual(t, slices.Min(keys), tc.lowestSlot)
		})
	}
}
