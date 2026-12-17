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
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

// The epoch 2 seed uses the final randao mix of epoch 0, which the antiquary stores at RandaoMixes[slot 0].
func TestReadRandaoMixBySlotAndIndex_Epoch2SeedMix(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	genesisState, err := initial_state.GetGenesisState(t.Context(), chainspec.MainnetChainID)
	require.NoError(t, err)

	epoch0Mix := common.HexToHash("0xaa")
	getter := func(table string, key []byte) ([]byte, error) {
		if table == kv.RandaoMixes && bytes.Equal(key, base_encoding.Encode64ToBytes4(0)) {
			return epoch0Mix[:], nil
		}
		return nil, nil
	}
	r := NewHistoricalStatesReader(cfg, nil, nil, genesisState, nil, nil)

	epoch := uint64(2)
	mixPosition := (epoch + cfg.EpochsPerHistoricalVector - cfg.MinSeedLookahead - 1) % cfg.EpochsPerHistoricalVector
	mix, err := r.ReadRandaoMixBySlotAndIndex(getter, epoch*cfg.SlotsPerEpoch, mixPosition)
	require.NoError(t, err)
	require.Equal(t, epoch0Mix, mix)
}

func TestReadRandaoMixBySlotAndIndex_GenesisFallbackUsesIndex(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	genesisState, err := initial_state.GetGenesisState(t.Context(), chainspec.MainnetChainID)
	require.NoError(t, err)

	const index = 5
	genesisMix := common.HexToHash("0xbb")
	require.NoError(t, genesisState.SetRandaoMixAt(index, genesisMix))
	getter := func(table string, key []byte) ([]byte, error) { return nil, nil }
	r := NewHistoricalStatesReader(cfg, nil, nil, genesisState, nil, nil)

	mix, err := r.ReadRandaoMixBySlotAndIndex(getter, cfg.SlotsPerEpoch, index)
	require.NoError(t, err)
	require.Equal(t, genesisMix, mix)
}

func TestReadRandaoMixBySlotAndIndex_WrappedIndex(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	genesisState, err := initial_state.GetGenesisState(t.Context(), chainspec.MainnetChainID)
	require.NoError(t, err)

	n := cfg.EpochsPerHistoricalVector
	storedMix := common.HexToHash("0xdd")
	getter := func(table string, key []byte) ([]byte, error) {
		if table == kv.RandaoMixes && bytes.Equal(key, base_encoding.Encode64ToBytes4((n-1)*cfg.SlotsPerEpoch)) {
			return storedMix[:], nil
		}
		return nil, nil
	}
	r := NewHistoricalStatesReader(cfg, nil, nil, genesisState, nil, nil)

	mix, err := r.ReadRandaoMixBySlotAndIndex(getter, (n+1)*cfg.SlotsPerEpoch, n-1)
	require.NoError(t, err)
	require.Equal(t, storedMix, mix)
}

func smallRandaoCfg() *clparams.BeaconChainConfig {
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 8
	cfg.EpochsPerHistoricalVector = 8
	return &cfg
}

func testMix(tag, n uint64) common.Hash {
	var h common.Hash
	binary.BigEndian.PutUint64(h[:8], tag)
	binary.BigEndian.PutUint64(h[8:16], n)
	return h
}

// readRandaoMixesFixture stores a row for each epoch in rows and the intra mix of the state slot,
// then reads the vector of that state.
func readRandaoMixesFixture(t *testing.T, epoch uint64, rows []uint64) (solid.HashVectorSSZ, error) {
	t.Helper()
	cfg := smallRandaoCfg()
	genesisState, err := initial_state.GetGenesisState(t.Context(), chainspec.MainnetChainID)
	require.NoError(t, err)
	for i := range cfg.EpochsPerHistoricalVector {
		require.NoError(t, genesisState.SetRandaoMixAt(int(i), testMix(1, i)))
	}
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()
	for _, e := range rows {
		mix := testMix(2, e)
		require.NoError(t, tx.Put(kv.RandaoMixes, base_encoding.Encode64ToBytes4(e*cfg.SlotsPerEpoch), mix[:]))
	}
	slot := epoch * cfg.SlotsPerEpoch
	intra := testMix(3, epoch)
	require.NoError(t, tx.Put(kv.IntraRandaoMixes, base_encoding.Encode64ToBytes4(slot), intra[:]))

	r := NewHistoricalStatesReader(cfg, nil, nil, genesisState, nil, nil)
	out := solid.NewHashVector(int(cfg.EpochsPerHistoricalVector))
	err = r.readRandaoMixes(state_accessors.GetValFnTxAndSnapshot(tx, nil), slot, out)
	return out, err
}

func expectedRandaoVector(epoch, size uint64) []common.Hash {
	want := make([]common.Hash, size)
	for k := range size {
		pos := (epoch + size - k) % size
		switch {
		case k == 0:
			want[pos] = testMix(3, epoch)
		case k > epoch:
			want[pos] = testMix(1, pos)
		default:
			want[pos] = testMix(2, epoch-k)
		}
	}
	return want
}

func rowEpochs(from, to uint64) []uint64 {
	var rows []uint64
	for e := from; e < to; e++ {
		rows = append(rows, e)
	}
	return rows
}

func TestReadRandaoMixes_CompleteRows(t *testing.T) {
	const size = 8
	for _, tc := range []struct {
		name  string
		epoch uint64
		rows  []uint64
	}{
		{"genesis epoch", 0, nil},
		{"epoch below vector size", 3, rowEpochs(0, 3)},
		// The row of epoch-size is not required; rows from the state epoch on must not be used.
		{"epoch above vector size", 20, rowEpochs(13, 26)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := readRandaoMixesFixture(t, tc.epoch, tc.rows)
			require.NoError(t, err)
			want := expectedRandaoVector(tc.epoch, size)
			for i := range size {
				require.Equal(t, want[i], out.Get(i), "position %d", i)
			}
		})
	}
}

func TestReadRandaoMixes_MissingRow(t *testing.T) {
	rows := append(rowEpochs(13, 16), rowEpochs(17, 20)...)
	_, err := readRandaoMixesFixture(t, 20, rows)
	require.ErrorIs(t, err, ErrRandaoMixUnavailable)
}
