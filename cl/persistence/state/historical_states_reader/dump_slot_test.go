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
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

func dumpGetter(t *testing.T, table string, length int) state_accessors.GetValFn {
	t.Helper()
	encoder, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	dump := encoder.EncodeAll(make([]byte, length), nil)
	encoder.Close()
	return func(name string, _ []byte) ([]byte, error) {
		if name == table {
			return dump, nil
		}
		return nil, nil
	}
}

func TestEffectiveBalanceDumpPartialValue(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error { return state_accessors.SetStateProcessingProgress(tx, 3073) }))
	reader := &HistoricalStatesReader{cfg: &clparams.MainnetBeaconConfig}
	for _, tc := range []struct {
		name      string
		slot      uint64
		length    int
		wantError bool
	}{
		{"forward whole values", 1568, 8, false},
		{"forward partial value", 1568, 9, true},
		{"exact partial value", 1536, 9, true},
		{"backward partial value", 2560, 9, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			getter := dumpGetter(t, kv.EffectiveBalancesDump, tc.length)
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				values, err := reader.reconstructDiffedUint64List(tx, getter, 2, tc.slot, kv.ValidatorEffectiveBalance, kv.EffectiveBalancesDump)
				if tc.wantError {
					require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
				} else {
					require.NoError(t, err)
					require.Len(t, values, 16)
				}
				return nil
			}))
		})
	}
}

func TestBalanceDumpPartialValue(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error { return state_accessors.SetStateProcessingProgress(tx, 3073) }))
	reader := &HistoricalStatesReader{cfg: &clparams.MainnetBeaconConfig}
	for _, tc := range []struct {
		name      string
		slot      uint64
		length    int
		wantError bool
	}{
		{"exact whole values", 1536, 16, false},
		{"exact partial value", 1536, 9, true},
		{"exact truncated values", 1536, 8, true},
		{"forward whole values", 1568, 8, false},
		{"forward partial value", 1568, 9, true},
		{"backward partial value", 2560, 9, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			getter := dumpGetter(t, kv.BalancesDump, tc.length)
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				values, err := reader.reconstructBalances(tx, getter, 2, tc.slot, kv.ValidatorBalance, kv.BalancesDump)
				if tc.wantError {
					require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
				} else {
					require.NoError(t, err)
					require.Len(t, values, 16)
				}
				return nil
			}))
		})
	}
}

func TestBalanceDumpDecodeErrorIsPreserved(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	reader := &HistoricalStatesReader{cfg: &clparams.MainnetBeaconConfig}
	getter := func(string, []byte) ([]byte, error) { return []byte("not a zstd frame"), nil }
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		_, err := reader.reconstructBalances(tx, getter, 2, 1536, kv.ValidatorBalance, kv.BalancesDump)
		require.Error(t, err)
		require.NotErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
		return nil
	}))
}
