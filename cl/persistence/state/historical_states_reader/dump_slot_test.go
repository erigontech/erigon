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
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

func dumpGetter(t *testing.T, table string, dump []byte, validatorLengths map[uint64]uint64) state_accessors.GetValFn {
	t.Helper()
	slotData := make(map[uint64][]byte, len(validatorLengths))
	for slot, length := range validatorLengths {
		var buf bytes.Buffer
		sd := &state_accessors.SlotData{Eth1Data: &cltypes.Eth1Data{}, Fork: &cltypes.Fork{}, ValidatorLength: length}
		require.NoError(t, sd.Serialize(&buf))
		slotData[slot] = buf.Bytes()
	}
	return func(name string, key []byte) ([]byte, error) {
		switch name {
		case table:
			return dump, nil
		case kv.SlotData:
			return slotData[base_encoding.Decode64FromBytes4(key)], nil
		}
		return nil, nil
	}
}

func zstdDump(t *testing.T, length int) []byte {
	t.Helper()
	encoder, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	defer encoder.Close()
	return encoder.EncodeAll(make([]byte, length), nil)
}

func TestUint64ListDumpLength(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error { return state_accessors.SetStateProcessingProgress(tx, 3073) }))
	reader := &HistoricalStatesReader{cfg: &clparams.MainnetBeaconConfig, genesisState: state.New(&clparams.MainnetBeaconConfig)}
	readers := []struct {
		name string
		dump string
		read func(tx kv.Tx, getter state_accessors.GetValFn, slot uint64) ([]byte, error)
	}{
		{"effective balances", kv.EffectiveBalancesDump, func(tx kv.Tx, getter state_accessors.GetValFn, slot uint64) ([]byte, error) {
			return reader.reconstructDiffedUint64List(tx, getter, 2, slot, kv.ValidatorEffectiveBalance, kv.EffectiveBalancesDump)
		}},
		{"balances", kv.BalancesDump, func(tx kv.Tx, getter state_accessors.GetValFn, slot uint64) ([]byte, error) {
			return reader.reconstructBalances(tx, getter, 2, slot, kv.ValidatorBalance, kv.BalancesDump)
		}},
	}
	for _, tc := range []struct {
		name             string
		slot             uint64
		dumpBytes        int
		validatorLengths map[uint64]uint64
		wantError        bool
	}{
		{"exact whole values", 1536, 16, map[uint64]uint64{1536: 2}, false},
		{"exact partial value", 1536, 9, map[uint64]uint64{1536: 2}, true},
		{"exact short dump", 1536, 8, map[uint64]uint64{1536: 2}, true},
		{"exact extra partial value", 1536, 17, map[uint64]uint64{1536: 2}, true},
		{"forward registry growth", 1568, 8, map[uint64]uint64{1536: 1}, false},
		{"forward short dump without growth", 1568, 8, map[uint64]uint64{1536: 2}, true},
		{"forward partial value", 1568, 9, map[uint64]uint64{1536: 1}, true},
		{"forward dump larger than slot registry", 1568, 24, map[uint64]uint64{1536: 3}, true},
		{"forward missed dump slot", 1568, 8, map[uint64]uint64{1530: 1}, false},
		{"forward missed dump slot short dump", 1568, 8, map[uint64]uint64{1530: 2}, true},
		{"backward registry shrink", 2560, 24, map[uint64]uint64{3072: 3}, false},
		{"backward partial value", 2560, 9, map[uint64]uint64{3072: 2}, true},
		{"backward extra partial value", 2560, 17, map[uint64]uint64{3072: 2}, true},
		{"backward dump smaller than slot registry", 2560, 8, map[uint64]uint64{3072: 1}, true},
	} {
		for _, r := range readers {
			t.Run(r.name+"/"+tc.name, func(t *testing.T) {
				getter := dumpGetter(t, r.dump, zstdDump(t, tc.dumpBytes), tc.validatorLengths)
				require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
					values, err := r.read(tx, getter, tc.slot)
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
}

func TestBalanceDumpDecodeErrorIsPreserved(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	reader := &HistoricalStatesReader{cfg: &clparams.MainnetBeaconConfig, genesisState: state.New(&clparams.MainnetBeaconConfig)}
	getter := dumpGetter(t, kv.BalancesDump, []byte("not a zstd frame"), map[uint64]uint64{1536: 2})
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		_, err := reader.reconstructBalances(tx, getter, 2, 1536, kv.ValidatorBalance, kv.BalancesDump)
		require.Error(t, err)
		require.NotErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
		return nil
	}))
}
