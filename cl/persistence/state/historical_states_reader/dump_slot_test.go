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
	"encoding/binary"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snapshotsync"
)

// withMissingWords returns the getter with a missing segment word at each slot without a row in the table.
func withMissingWords(getter state_accessors.GetValFn, table string) state_accessors.GetValFn {
	return func(name string, key []byte) ([]byte, error) {
		v, err := getter(name, key)
		if name == table && err == nil && len(v) == 0 {
			return nil, snapshotsync.ErrMissingWord
		}
		return v, err
	}
}

func dumpGetter(t *testing.T, table string, dump []byte, validatorLengths map[uint64]uint64) state_accessors.GetValFn {
	return dumpAndDiffGetter(t, table, dump, "", nil, validatorLengths)
}

func dumpAndDiffGetter(t *testing.T, table string, dump []byte, diffTable string, diffs map[uint64][]byte, validatorLengths map[uint64]uint64) state_accessors.GetValFn {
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
		case diffTable:
			return diffs[base_encoding.Decode64FromBytes4(key)], nil
		case kv.SlotData:
			return slotData[base_encoding.Decode64FromBytes4(key)], nil
		}
		return nil, nil
	}
}

func uint64List(values ...uint64) []byte {
	out := make([]byte, 0, len(values)*8)
	for _, v := range values {
		out = binary.LittleEndian.AppendUint64(out, v)
	}
	return out
}

func listDiff(t *testing.T, oldList, newList []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, base_encoding.ComputeCompressedSerializedUint64ListDiff(&buf, oldList, newList))
	return bytes.Clone(buf.Bytes())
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
		name, dump, diff string
		read             func(tx kv.Tx, getter state_accessors.GetValFn, slot uint64) ([]byte, error)
	}{
		{"effective balances", kv.EffectiveBalancesDump, kv.ValidatorEffectiveBalance, func(tx kv.Tx, getter state_accessors.GetValFn, slot uint64) ([]byte, error) {
			return reader.reconstructEffectiveBalances(tx, getter, 2, slot)
		}},
		{"balances", kv.BalancesDump, kv.ValidatorBalance, func(tx kv.Tx, getter state_accessors.GetValFn, slot uint64) ([]byte, error) {
			return reader.reconstructBalances(tx, getter, 2, slot, kv.ValidatorBalance, kv.BalancesDump)
		}},
	}
	for _, tc := range []struct {
		name             string
		slot             uint64
		dumpBytes        int
		validatorLengths map[uint64]uint64
		growthDiff       bool
		wantError        bool
	}{
		{"exact whole values", 1536, 16, map[uint64]uint64{1536: 2}, false, false},
		{"exact partial value", 1536, 9, map[uint64]uint64{1536: 2}, false, true},
		{"exact short dump", 1536, 8, map[uint64]uint64{1536: 2}, false, true},
		{"exact extra partial value", 1536, 17, map[uint64]uint64{1536: 2}, false, true},
		{"forward registry growth", 1568, 8, map[uint64]uint64{1536: 1}, true, false},
		{"forward registry growth without diff", 1568, 8, map[uint64]uint64{1536: 1}, false, true},
		{"forward short dump without growth", 1568, 8, map[uint64]uint64{1536: 2}, true, true},
		{"forward partial value", 1568, 9, map[uint64]uint64{1536: 1}, true, true},
		{"forward dump larger than slot registry", 1568, 24, map[uint64]uint64{1536: 3}, false, true},
		{"forward missed dump slot", 1568, 8, map[uint64]uint64{1530: 1}, true, false},
		{"forward missed dump slot short dump", 1568, 8, map[uint64]uint64{1530: 2}, true, true},
		{"backward registry shrink", 2560, 24, map[uint64]uint64{3072: 3}, false, false},
		{"backward partial value", 2560, 9, map[uint64]uint64{3072: 2}, false, true},
		{"backward extra partial value", 2560, 17, map[uint64]uint64{3072: 2}, false, true},
		{"backward dump smaller than slot registry", 2560, 8, map[uint64]uint64{3072: 1}, false, true},
	} {
		for _, r := range readers {
			t.Run(r.name+"/"+tc.name, func(t *testing.T) {
				var diffs map[uint64][]byte
				if tc.growthDiff {
					diffs = map[uint64][]byte{1568: listDiff(t, uint64List(0), uint64List(0, 0))}
				}
				if tc.slot == 2560 {
					diffs = map[uint64][]byte{3072: listDiff(t, uint64List(0, 0), uint64List(0, 0, 0))}
				}
				getter := dumpAndDiffGetter(t, r.dump, zstdDump(t, tc.dumpBytes), r.diff, diffs, tc.validatorLengths)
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

func TestForwardGrowthNeedsDiffAndSlotData(t *testing.T) {
	encoder, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	dump := encoder.EncodeAll(uint64List(5_000), nil)
	require.NoError(t, encoder.Close())
	growth := listDiff(t, uint64List(5_000), uint64List(5_001, 7_000))
	for _, r := range []struct{ name, dump, diff string }{
		{"effective balances", kv.EffectiveBalancesDump, kv.ValidatorEffectiveBalance},
		{"balances", kv.BalancesDump, kv.ValidatorBalance},
	} {
		for _, tc := range []struct {
			name          string
			diff          bool
			canonicalDump bool
			wantError     bool
		}{
			{"growth diff", true, false, false},
			{"growth diff missing", false, false, true},
			{"dump slot block without slot data", true, true, true},
		} {
			t.Run(r.name+"/"+tc.name, func(t *testing.T) {
				db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
				require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
					if tc.canonicalDump {
						if err := beacon_indicies.MarkRootCanonical(tx, 1536, common.Hash{1}); err != nil {
							return err
						}
					}
					return state_accessors.SetStateProcessingProgress(tx, 3073)
				}))
				var diffs map[uint64][]byte
				if tc.diff {
					diffs = map[uint64][]byte{1568: growth}
				}
				getter := dumpAndDiffGetter(t, r.dump, dump, r.diff, diffs, map[uint64]uint64{1530: 1})
				reader := &HistoricalStatesReader{cfg: &clparams.MainnetBeaconConfig, genesisState: state.New(&clparams.MainnetBeaconConfig)}
				require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
					var values []byte
					var err error
					if r.dump == kv.BalancesDump {
						values, err = reader.reconstructBalances(tx, getter, 2, 1568, r.diff, r.dump)
					} else {
						values, err = reader.reconstructEffectiveBalances(tx, getter, 2, 1568)
					}
					if tc.wantError {
						require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
					} else {
						require.NoError(t, err)
						require.Equal(t, uint64List(5_001, 7_000), values)
					}
					return nil
				}))
			})
		}
	}
}

func TestEffectiveBalanceReplayNeedsCrossingDiffs(t *testing.T) {
	zeros := zstdDump(t, 16)
	crossing := listDiff(t, uint64List(0, 0), uint64List(1, 0))
	for _, tc := range []struct {
		name             string
		slot             uint64
		validatorLengths map[uint64]uint64
		diffs            map[uint64][]byte
		want             []byte
		wantError        bool
		canonicalOnly    []uint64
	}{
		{"forward epoch crossing", 1568, map[uint64]uint64{1536: 2, 1568: 2}, map[uint64][]byte{1568: crossing}, uint64List(1, 0), false, nil},
		{"forward epoch crossing diff lost", 1568, map[uint64]uint64{1536: 2, 1568: 2}, nil, nil, true, nil},
		{"forward crossing after empty slots", 1600, map[uint64]uint64{1536: 2, 1600: 2}, nil, nil, true, nil},
		{"forward blocks inside one epoch", 1539, map[uint64]uint64{1536: 2, 1537: 2, 1539: 2}, nil, make([]byte, 16), false, nil},
		{"forward missed dump slot crossing diff lost", 1537, map[uint64]uint64{1530: 2, 1537: 2}, nil, nil, true, nil},
		{"backward epoch crossing", 2560, map[uint64]uint64{2560: 2, 3072: 2}, map[uint64][]byte{3072: listDiff(t, uint64List(1, 0), uint64List(0, 0))}, uint64List(1, 0), false, nil},
		{"backward epoch crossing diff lost", 2560, map[uint64]uint64{2560: 2, 3072: 2}, nil, nil, true, nil},
		{"forward validator count change in one epoch", 1537, map[uint64]uint64{1536: 2, 1537: 3}, nil, nil, true, nil},
		{"backward validator count change in one epoch", 2560, map[uint64]uint64{2560: 2, 2561: 3, 3072: 2}, map[uint64][]byte{3072: listDiff(t, uint64List(0, 0), uint64List(0, 0))}, nil, true, nil},
		{"backward blocks inside one epoch", 2560, map[uint64]uint64{2560: 2, 2561: 2}, nil, make([]byte, 16), false, nil},
		{"forward block without slot data", 1600, map[uint64]uint64{1536: 2, 1600: 2}, map[uint64][]byte{1600: crossing}, nil, true, []uint64{1568}},
		{"backward block without slot data", 3008, map[uint64]uint64{3008: 2, 3072: 2}, map[uint64][]byte{3072: crossing}, nil, true, []uint64{3040}},
		{"backward previous block without slot data", 3008, map[uint64]uint64{3072: 2}, map[uint64][]byte{3072: crossing}, nil, true, []uint64{3000}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				for _, slot := range tc.canonicalOnly {
					if err := beacon_indicies.MarkRootCanonical(tx, slot, common.Hash{1}); err != nil {
						return err
					}
				}
				return state_accessors.SetStateProcessingProgress(tx, 3073)
			}))
			reader := &HistoricalStatesReader{cfg: &clparams.MainnetBeaconConfig, genesisState: state.New(&clparams.MainnetBeaconConfig)}
			getter := dumpAndDiffGetter(t, kv.EffectiveBalancesDump, zeros, kv.ValidatorEffectiveBalance, tc.diffs, tc.validatorLengths)
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				values, err := reader.reconstructEffectiveBalances(tx, getter, 2, tc.slot)
				if tc.wantError {
					require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
				} else {
					require.NoError(t, err)
					require.Equal(t, tc.want, values)
				}

				values, err = reader.reconstructEffectiveBalances(tx, withMissingWords(getter, kv.ValidatorEffectiveBalance), 2, tc.slot)
				switch {
				case len(tc.canonicalOnly) != 0:
					require.ErrorIs(t, err, state_accessors.ErrHistoryRebuildRequired)
				case tc.wantError:
					require.ErrorIs(t, err, snapshotsync.ErrMissingWord)
				default:
					require.NoError(t, err)
					require.Equal(t, tc.want, values)
				}
				return nil
			}))
		})
	}
}

func TestEffectiveBalanceReplayIgnoresSlotsBelowGenesis(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := beacon_indicies.MarkRootCanonical(tx, 63, common.Hash{1}); err != nil {
			return err
		}
		return state_accessors.SetStateProcessingProgress(tx, 3073)
	}))
	genesisState := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, genesisState.SetSlot(64))
	reader := &HistoricalStatesReader{cfg: &clparams.MainnetBeaconConfig, genesisState: genesisState}
	getter := dumpAndDiffGetter(t, kv.EffectiveBalancesDump, zstdDump(t, 0), kv.ValidatorEffectiveBalance, nil, map[uint64]uint64{64: 0})
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		_, err := reader.reconstructEffectiveBalances(tx, getter, 0, 65)
		return err
	}))
}
