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
	"context"
	"maps"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/compress"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/node/ethconfig"
)

const pqDump = clparams.SlotsPerDump

// File names hold slots in thousands, so the dumped range must be a multiple of 1000.
const pqRange = 3_000

func pqRow(kind byte, payload []byte) []byte {
	_, enc := compress.EncodeZstdIfNeed(nil, payload, true)
	return append([]byte{kind}, enc...)
}

var (
	pqFullRow      = pqRow(base_encoding.PQRegistrationsRowFull, []byte{8, 0, 0, 0, 8, 0, 0, 0})
	pqValidDiffRow = pqRow(base_encoding.PQRegistrationsRowDiff, make([]byte, 16))
)

func hezeAtSlot4Config() *clparams.BeaconChainConfig {
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 4
	cfg.HezeForkEpoch = 1
	return &cfg
}

func dumpPQRegistrationsTestRange(t *testing.T, cfg *clparams.BeaconChainConfig, rows map[uint64][]byte, to uint64) []string {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	require.NoError(t, os.MkdirAll(dirs.SnapCaplin, 0o755))
	require.NoError(t, os.MkdirAll(dirs.Tmp, 0o755))
	getter := func(slot uint64) ([]byte, []byte, error) { return nil, rows[slot], nil }
	types := SnapshotTypes{
		KeyValueGetters: map[string]KeyValueGetter{kv.PQRegistrations: requirePQRegistrationsRows(cfg, getter)},
		Compression:     map[string]bool{},
	}
	snapshots := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: "test"}, dirs, types, log.New())
	t.Cleanup(snapshots.Close)
	require.NoError(t, snapshots.DumpCaplinState(context.Background(), to, to, 0, dirs, 1, log.LvlDebug, log.New()))
	files, err := filepath.Glob(filepath.Join(dirs.SnapCaplin, "*.seg"))
	require.NoError(t, err)
	return files
}

func TestDumpPQRegistrationsSkipsMissingPostForkDumpRow(t *testing.T) {
	files := dumpPQRegistrationsTestRange(t, hezeAtSlot4Config(), map[uint64][]byte{4: pqFullRow}, pqRange)
	require.Empty(t, files)
}

func TestDumpPQRegistrationsSkipsMissingRowAtDumpAlignedForkSlot(t *testing.T) {
	cfg := hezeAtSlot4Config()
	cfg.HezeForkEpoch = pqDump / cfg.SlotsPerEpoch
	require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, nil, pqRange))
	rows := map[uint64][]byte{pqDump: pqFullRow}
	require.Len(t, dumpPQRegistrationsTestRange(t, cfg, rows, pqRange), 1)
}

func TestDumpPQRegistrationsRequiresRowAtNonDumpAlignedForkSlot(t *testing.T) {
	cfg := hezeAtSlot4Config()
	forkSlot := cfg.HezeForkEpoch * cfg.SlotsPerEpoch
	dumpRow := pqFullRow
	require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, map[uint64][]byte{pqDump: dumpRow}, pqRange))
	require.Len(t, dumpPQRegistrationsTestRange(t, cfg, map[uint64][]byte{forkSlot: dumpRow, pqDump: dumpRow}, pqRange), 1)
}

func TestDumpPQRegistrationsRequiresFullRowAtRequiredSlots(t *testing.T) {
	cfg := hezeAtSlot4Config()
	full := pqFullRow
	diff := pqValidDiffRow
	require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, map[uint64][]byte{4: full, pqDump: diff}, pqRange), "diff row at a dump slot")
	require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, map[uint64][]byte{4: diff, pqDump: full}, pqRange), "diff row at the fork slot")
	require.Len(t, dumpPQRegistrationsTestRange(t, cfg, map[uint64][]byte{4: full, pqDump: full, 10: diff}, pqRange), 1)
}

func TestDumpPQRegistrationsRejectsUnreadableFullRows(t *testing.T) {
	cfg := hezeAtSlot4Config()
	for name, bad := range map[string][]byte{
		"marker only":    {base_encoding.PQRegistrationsRowFull},
		"marker garbage": {base_encoding.PQRegistrationsRowFull, 1, 2, 3},
	} {
		t.Run(name, func(t *testing.T) {
			require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, map[uint64][]byte{4: bad, pqDump: pqFullRow}, pqRange), "fork slot")
			require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, map[uint64][]byte{4: pqFullRow, pqDump: bad}, pqRange), "dump slot")
		})
	}
}

func TestDumpPQRegistrationsRejectsCorruptRowAtNonRequiredSlot(t *testing.T) {
	cfg := hezeAtSlot4Config()
	base := map[uint64][]byte{4: pqFullRow, pqDump: pqFullRow}
	for name, bad := range map[string][]byte{
		"marker only":            {base_encoding.PQRegistrationsRowDiff},
		"not zstd":               {base_encoding.PQRegistrationsRowDiff, 1},
		"unknown kind":           append([]byte{9}, pqValidDiffRow[1:]...),
		"truncated":              pqRow(base_encoding.PQRegistrationsRowDiff, make([]byte, 7)),
		"truncated builder part": pqRow(base_encoding.PQRegistrationsRowDiff, make([]byte, 12)),
		"trailing byte":          pqRow(base_encoding.PQRegistrationsRowDiff, make([]byte, 17)),
		"corrupt full row":       pqRow(base_encoding.PQRegistrationsRowFull, make([]byte, 3)),
	} {
		t.Run(name, func(t *testing.T) {
			rows := map[uint64][]byte{pqDump + 7: bad}
			maps.Copy(rows, base)
			require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, rows, pqRange))
		})
	}
}

func TestDumpPQRegistrationsWritesExactSparseWords(t *testing.T) {
	want := pqFullRow
	rows := map[uint64][]byte{4: pqFullRow, pqDump: want, pqDump + 7: pqValidDiffRow}
	files := dumpPQRegistrationsTestRange(t, hezeAtSlot4Config(), rows, pqRange)
	require.Len(t, files, 1)
	info, _, ok := snaptype.ParseFileName("", filepath.Base(files[0]))
	require.True(t, ok)
	require.Equal(t, uint64(0), info.From)
	require.Equal(t, uint64(pqRange), info.To)
	words := readSegmentWords(t, files[0])
	require.Len(t, words, pqRange)
	for slot, word := range words {
		require.Equal(t, rows[uint64(slot)], append([]byte(nil), word...), "slot %d", slot)
	}
}

func TestDumpPQRegistrationsAllowsEmptyPreForkRange(t *testing.T) {
	cfg := hezeAtSlot4Config()
	cfg.HezeForkEpoch = 2 * pqDump
	files := dumpPQRegistrationsTestRange(t, cfg, nil, pqRange)
	require.Len(t, files, 1)
}

func TestRequirePQRegistrationsRowsNilConfigChecksNothing(t *testing.T) {
	getter := requirePQRegistrationsRows(nil, func(uint64) ([]byte, []byte, error) {
		return nil, []byte{1, 2, 3}, nil
	})
	_, value, err := getter(10)
	require.NoError(t, err)
	require.Equal(t, []byte{1, 2, 3}, value)
}

func TestCaplinStateBlocksAvailableAtHezeFork(t *testing.T) {
	tests := []struct {
		name  string
		files []Range
		want  uint64
	}{
		{name: "no files", want: 19_999},
		{name: "files before fork", files: []Range{{from: 0, to: 10_000}}, want: 19_999},
		{name: "files past fork", files: []Range{{from: 0, to: 10_000}, {from: 10_000, to: 30_000}}, want: 29_999},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			logger := log.New()
			dirs := datadir.New(t.TempDir())
			for table := range MakeCaplinStateSnapshotsTypes(nil, nil).KeyValueGetters {
				if table != kv.PQRegistrations {
					writeCaplinStateFixture(t, dirs.SnapCaplin, table, 0, 50_000, logger)
				}
			}
			for _, r := range test.files {
				writeCaplinStateFixture(t, dirs.SnapCaplin, kv.PQRegistrations, r.from, r.to, logger)
			}

			cfg := clparams.MainnetBeaconConfig
			cfg.SlotsPerEpoch = 32
			cfg.GloasForkEpoch = 0
			cfg.HezeForkEpoch = 625
			s := openTestCaplinStateSnapshotsWithTypes(t, dirs, MakeCaplinStateSnapshotsTypes(nil, &cfg), logger)

			require.Equal(t, test.want, s.BlocksAvailable())
		})
	}
}
