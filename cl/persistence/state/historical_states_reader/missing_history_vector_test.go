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
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snapshotsync"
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

// Blocks at slots 33, 35 and 64. Both tables have a row at the first block of an epoch.
func TestReconstructUint64ListDumpWithMissingWords(t *testing.T) {
	const size = 2
	cfg := &clparams.MainnetBeaconConfig
	r := &HistoricalStatesReader{cfg: cfg, genesisState: state.New(cfg)}
	slotData := map[uint64][]byte{}
	putSlotData := func(slot uint64, sd state_accessors.SlotData) {
		sd.Eth1Data, sd.Fork = &cltypes.Eth1Data{}, &cltypes.Fork{}
		var buf bytes.Buffer
		require.NoError(t, sd.Serialize(&buf))
		slotData[slot] = buf.Bytes()
	}
	tx, err := mdbxtest.NewTestDB(t, dbcfg.ChainDB).BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	for _, table := range []string{kv.InactivityScores, kv.ValidatorSlashings} {
		for _, slot := range []uint64{33, 35, 64} {
			putSlotData(slot, state_accessors.SlotData{ValidatorLength: size})
		}
		rows := map[uint64][]byte{0: zstdDump(t, size*8), 33: zstdDump(t, size*8)}
		getter := withMissingWords(func(name string, key []byte) ([]byte, error) {
			if name == kv.SlotData {
				return slotData[base_encoding.Decode64FromBytes4(key)], nil
			}
			return rows[base_encoding.Decode64FromBytes4(key)], nil
		}, table)
		read := func(slot uint64) error {
			return r.ReconstructUint64ListDump(tx, getter, slot, table, size, solid.NewUint64ListSSZ(size))
		}
		require.NoError(t, read(35), table)
		require.ErrorIs(t, read(64), snapshotsync.ErrMissingWord, "%s: first block of an epoch", table)

		putSlotData(35, state_accessors.SlotData{ValidatorLength: size + 1})
		if table == kv.InactivityScores {
			require.ErrorIs(t, read(35), snapshotsync.ErrMissingWord, "new validator")
		} else {
			require.NoError(t, read(35), "new validator")
			putSlotData(35, state_accessors.SlotData{ValidatorLength: size, ProposerSlashings: 1})
			require.ErrorIs(t, read(35), snapshotsync.ErrMissingWord, "proposer slashing")
			putSlotData(35, state_accessors.SlotData{ValidatorLength: size, AttesterSlashings: 1})
			require.ErrorIs(t, read(35), snapshotsync.ErrMissingWord, "attester slashing")
		}
		putSlotData(35, state_accessors.SlotData{ValidatorLength: size})
		delete(rows, 33)
		require.ErrorIs(t, read(35), snapshotsync.ErrMissingWord, "%s: first block of an epoch with an empty first slot", table)
		delete(rows, 0)
		require.ErrorIs(t, read(0), snapshotsync.ErrMissingWord, "%s: genesis slot", table)
	}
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
			err = r.ReconstructUint64ListDump(nil, getter, readSlot, tc.bucket, size, solid.NewUint64ListSSZ(size))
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
