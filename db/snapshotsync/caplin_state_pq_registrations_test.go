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
	"errors"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/compress"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/node/ethconfig"
)

const pqDump = clparams.SlotsPerDump

// File names hold slots in thousands, so the dumped range must be a multiple of 1000.
const pqRange = 3_000

func pqRow(kind byte, previousSlot uint64, payload []byte) []byte {
	_, enc := compress.EncodeZstdIfNeed(nil, payload, true)
	return append(base_encoding.AppendPQRegistrationsRowHeader(nil, kind, previousSlot), enc...)
}

func pqFull(previousSlot uint64) []byte {
	return pqRow(base_encoding.PQRegistrationsRowFull, previousSlot, []byte{8, 0, 0, 0, 8, 0, 0, 0})
}

func pqDiff(previousSlot uint64) []byte {
	return pqRow(base_encoding.PQRegistrationsRowDiff, previousSlot, make([]byte, 16))
}

var pqFullRow = pqFull(base_encoding.PQRegistrationsNoPreviousRow)

func hezeAtSlot4Config() *clparams.BeaconChainConfig {
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 4
	cfg.HezeForkEpoch = 1
	return &cfg
}

func dumpPQRegistrationsTestRange(t *testing.T, cfg *clparams.BeaconChainConfig, rows map[uint64][]byte, to uint64) []string {
	t.Helper()
	snapshots, dirs := newPQRegistrationsTestSnapshots(t, cfg, rows)
	require.NoError(t, snapshots.DumpCaplinState(context.Background(), to, to, 0, dirs, 1, log.LvlDebug, log.New()))
	return pqRegistrationsSegmentFiles(t, dirs)
}

func newPQRegistrationsTestSnapshots(t *testing.T, cfg *clparams.BeaconChainConfig, rows map[uint64][]byte) (*CaplinStateSnapshots, datadir.Dirs) {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	getter := func(slot uint64) ([]byte, []byte, error) { return nil, rows[slot], nil }
	types := SnapshotTypes{
		KeyValueGetters: map[string]KeyValueGetter{kv.PQRegistrations: requirePQRegistrationsRows(cfg, getter)},
		Compression:     map[string]bool{},
		Config:          cfg,
	}
	snapshots := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: "test"}, dirs, types, log.New())
	t.Cleanup(snapshots.Close)
	return snapshots, dirs
}

func pqRegistrationsSegmentFiles(t *testing.T, dirs datadir.Dirs) []string {
	t.Helper()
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
	require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, map[uint64][]byte{pqDump: pqFullRow}, pqRange))
	require.Len(t, dumpPQRegistrationsTestRange(t, cfg, map[uint64][]byte{forkSlot: pqFullRow, pqDump: pqFull(forkSlot)}, pqRange), 1)
}

func TestDumpPQRegistrationsRequiresFullRowAtRequiredSlots(t *testing.T) {
	cfg := hezeAtSlot4Config()
	require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, map[uint64][]byte{4: pqFullRow, pqDump: pqDiff(4)}, pqRange), "diff row at a dump slot")
	require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, map[uint64][]byte{4: pqDiff(base_encoding.PQRegistrationsNoPreviousRow), pqDump: pqFull(4)}, pqRange), "diff row at the fork slot")
	require.Len(t, dumpPQRegistrationsTestRange(t, cfg, map[uint64][]byte{4: pqFullRow, 10: pqDiff(4), pqDump: pqFull(10)}, pqRange), 1)
}

func TestDumpPQRegistrationsRejectsUnreadableFullRows(t *testing.T) {
	cfg := hezeAtSlot4Config()
	for name, bad := range map[string]func(previousSlot uint64) []byte{
		"marker only": func(uint64) []byte { return []byte{base_encoding.PQRegistrationsRowFull} },
		"marker garbage": func(previousSlot uint64) []byte {
			return append(base_encoding.AppendPQRegistrationsRowHeader(nil, base_encoding.PQRegistrationsRowFull, previousSlot), 1, 2, 3)
		},
	} {
		t.Run(name, func(t *testing.T) {
			require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, map[uint64][]byte{4: bad(base_encoding.PQRegistrationsNoPreviousRow), pqDump: pqFull(4)}, pqRange), "fork slot")
			require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, map[uint64][]byte{4: pqFullRow, pqDump: bad(4)}, pqRange), "dump slot")
		})
	}
}

func TestDumpPQRegistrationsRejectsCorruptRowAtNonRequiredSlot(t *testing.T) {
	cfg := hezeAtSlot4Config()
	for name, bad := range map[string][]byte{
		"marker only":            {base_encoding.PQRegistrationsRowDiff},
		"not zstd":               append(base_encoding.AppendPQRegistrationsRowHeader(nil, base_encoding.PQRegistrationsRowDiff, pqDump), 1),
		"unknown kind":           append([]byte{9}, pqDiff(pqDump)[1:]...),
		"truncated":              pqRow(base_encoding.PQRegistrationsRowDiff, pqDump, make([]byte, 7)),
		"truncated builder part": pqRow(base_encoding.PQRegistrationsRowDiff, pqDump, make([]byte, 12)),
		"trailing byte":          pqRow(base_encoding.PQRegistrationsRowDiff, pqDump, make([]byte, 17)),
		"corrupt full row":       pqRow(base_encoding.PQRegistrationsRowFull, pqDump, make([]byte, 3)),
	} {
		t.Run(name, func(t *testing.T) {
			rows := map[uint64][]byte{4: pqFullRow, pqDump: pqFull(4), pqDump + 7: bad}
			require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, rows, pqRange))
		})
	}
}

func TestDumpPQRegistrationsWritesExactSparseWords(t *testing.T) {
	rows := map[uint64][]byte{4: pqFullRow, pqDump: pqFull(4), pqDump + 7: pqDiff(pqDump)}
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

func pqListsOf(validators ...uint64) *solid.PQRegistrations {
	lists := solid.NewPQRegistrations(1<<20, 1<<20)
	for _, index := range validators {
		lists.Validators.Append(&solid.ValidatorPQRegistration{ValidatorIndex: index})
	}
	return lists
}

func pqFullRowOf(t testing.TB, previousSlot uint64, lists *solid.PQRegistrations) []byte {
	t.Helper()
	payload, err := lists.EncodeSSZ(nil)
	require.NoError(t, err)
	return pqRow(base_encoding.PQRegistrationsRowFull, previousSlot, payload)
}

func pqDiffRowOf(t testing.TB, previousSlot uint64, pre, post *solid.PQRegistrations) []byte {
	t.Helper()
	payload, err := base_encoding.EncodePQRegistrationsDiff(pre, post)
	require.NoError(t, err)
	return pqRow(base_encoding.PQRegistrationsRowDiff, previousSlot, payload)
}

func TestDumpPQRegistrationsReplaysDiffsAgainstTheirBase(t *testing.T) {
	cfg := hezeAtSlot4Config()
	empty, one, two, three := pqListsOf(), pqListsOf(1), pqListsOf(1, 2), pqListsOf(1, 2, 3)
	rows := func(second *solid.PQRegistrations, secondPre *solid.PQRegistrations) map[uint64][]byte {
		return map[uint64][]byte{
			4:      pqFullRowOf(t, base_encoding.PQRegistrationsNoPreviousRow, empty),
			10:     pqDiffRowOf(t, 4, empty, one),
			20:     pqDiffRowOf(t, 10, secondPre, second),
			pqDump: pqFullRowOf(t, 20, second),
		}
	}
	require.Len(t, dumpPQRegistrationsTestRange(t, cfg, rows(two, one), pqRange), 1)
	require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, rows(three, two), pqRange), "the diff is computed against a base with an addition that the chain lacks")
}

func TestDumpPQRegistrationsChecksTheChainOfLinks(t *testing.T) {
	cfg := hezeAtSlot4Config()
	rows := func() map[uint64][]byte {
		return map[uint64][]byte{4: pqFullRow, 10: pqDiff(4), 20: pqDiff(10), pqDump: pqFull(20)}
	}
	require.Len(t, dumpPQRegistrationsTestRange(t, cfg, rows(), pqRange), 1)

	lastDiffLost := rows()
	delete(lastDiffLost, 20)
	require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, lastDiffLost, pqRange), "the full row names the lost diff")

	middleDiffLost := rows()
	middleDiffLost[30] = pqDiff(20)
	middleDiffLost[pqDump] = pqFull(30)
	delete(middleDiffLost, 20)
	require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, middleDiffLost, pqRange), "the diff after the lost one names it")

	forkRowWithPrevious := rows()
	forkRowWithPrevious[4] = pqFull(3)
	require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, forkRowWithPrevious, pqRange))
}

func TestDumpPQRegistrationsChecksLinksAndDiffsAcrossRanges(t *testing.T) {
	cfg := hezeAtSlot4Config()
	const secondDump = 2 * pqDump
	require.Less(t, uint64(pqRange), uint64(secondDump), "the second range starts in the middle of the interval of the first dump slot")
	empty, one, two := pqListsOf(), pqListsOf(1), pqListsOf(1, 2)
	build := func(secondDiff []byte) map[uint64][]byte {
		return map[uint64][]byte{
			4:          pqFullRowOf(t, base_encoding.PQRegistrationsNoPreviousRow, empty),
			pqDump:     pqFullRowOf(t, 4, empty),
			2_000:      pqDiffRowOf(t, pqDump, empty, one),
			secondDump: pqFullRowOf(t, 2_000, one),
			3_500:      secondDiff,
			4_608:      pqFullRowOf(t, 3_500, two),
		}
	}
	good := func() map[uint64][]byte { return build(pqDiffRowOf(t, secondDump, one, two)) }
	segmentFilesAfter := func(rows map[uint64][]byte) int {
		t.Helper()
		snapshots, dirs := newPQRegistrationsTestSnapshots(t, cfg, rows)
		require.NoError(t, snapshots.DumpCaplinState(context.Background(), pqRange, pqRange, 0, dirs, 1, log.LvlDebug, log.New()))
		require.NoError(t, snapshots.OpenFolder())
		require.Len(t, pqRegistrationsSegmentFiles(t, dirs), 1)
		for slot := range rows {
			if slot < pqRange {
				delete(rows, slot)
			}
		}
		require.NoError(t, snapshots.DumpCaplinState(context.Background(), 2*pqRange, pqRange, 0, dirs, 1, log.LvlDebug, log.New()))
		return len(pqRegistrationsSegmentFiles(t, dirs))
	}
	require.Equal(t, 2, segmentFilesAfter(good()), "the rows before the second range come from the first snapshot")
	skippedRow := build(pqDiffRowOf(t, secondDump, one, two))
	skippedRow[3_010] = pqDiffRowOf(t, 2_000, one, one)
	require.Equal(t, 1, segmentFilesAfter(skippedRow), "the full row skips the row before it in the second range")
}

func TestDumpPQRegistrationsChecksFirstRowsAgainstTheFrozenRangeBefore(t *testing.T) {
	cfg := hezeAtSlot4Config()
	const secondDump = 2 * pqDump
	empty, one, two := pqListsOf(), pqListsOf(1), pqListsOf(1, 2)
	segmentFilesAfter := func(firstPrevious uint64, firstDiffBase *solid.PQRegistrations) int {
		t.Helper()
		rows := map[uint64][]byte{
			4:      pqFullRowOf(t, base_encoding.PQRegistrationsNoPreviousRow, empty),
			pqDump: pqFullRowOf(t, 4, empty),
			2_000:  pqDiffRowOf(t, pqDump, empty, one),
		}
		snapshots, dirs := newPQRegistrationsTestSnapshots(t, cfg, rows)
		require.NoError(t, snapshots.DumpCaplinState(context.Background(), pqRange, pqRange, 0, dirs, 1, log.LvlDebug, log.New()))
		require.Len(t, pqRegistrationsSegmentFiles(t, dirs), 1)
		require.NoError(t, snapshots.OpenFolder())
		clear(rows)
		rows[3_010] = pqDiffRowOf(t, firstPrevious, firstDiffBase, two)
		rows[secondDump] = pqFullRowOf(t, 3_010, two)
		rows[3*pqDump] = pqFullRowOf(t, secondDump, two)
		require.NoError(t, snapshots.DumpCaplinState(context.Background(), 2*pqRange, pqRange, 0, dirs, 1, log.LvlDebug, log.New()))
		return len(pqRegistrationsSegmentFiles(t, dirs))
	}
	require.Equal(t, 2, segmentFilesAfter(2_000, one))
	require.Equal(t, 1, segmentFilesAfter(1_999, one), "the first row of the second range does not name the last row of the first range")
	require.Equal(t, 1, segmentFilesAfter(2_000, two), "the first diff of the second range does not fit the lists that the first range leaves")
}

func TestPQRegistrationsReplayPrimeReturnsReadErrors(t *testing.T) {
	cfg := hezeAtSlot4Config()
	errRead := errors.New("read failed")

	err := NewPQRegistrationsReplay(cfg).Prime(func(uint64) ([]byte, error) { return nil, errRead }, pqDump+10)
	require.ErrorIs(t, err, errRead)
	require.NotErrorIs(t, err, errIncompleteStateRange)

	badLink := map[uint64][]byte{pqDump: pqFullRowOf(t, 4, pqListsOf()), 20 + pqDump: pqDiffRowOf(t, 7, pqListsOf(), pqListsOf(1))}
	err = NewPQRegistrationsReplay(cfg).Prime(func(slot uint64) ([]byte, error) { return badLink[slot], nil }, 30+pqDump)
	require.ErrorIs(t, err, errIncompleteStateRange)
}

func TestDumpPQRegistrationsFreezesRangeAfterSkippedRange(t *testing.T) {
	cfg := hezeAtSlot4Config()
	empty, one := pqListsOf(), pqListsOf(1)
	rows := map[uint64][]byte{
		4:     pqFullRowOf(t, base_encoding.PQRegistrationsNoPreviousRow, empty),
		10:    pqDiffRowOf(t, 4, one, one),
		1_536: pqFullRowOf(t, 10, empty),
		2_000: pqDiffRowOf(t, 1_536, empty, one),
		3_072: pqFullRowOf(t, 2_000, one),
		4_608: pqFullRowOf(t, 3_072, one),
	}
	snapshots, dirs := newPQRegistrationsTestSnapshots(t, cfg, rows)
	require.NoError(t, snapshots.DumpCaplinState(context.Background(), 6_000, 3_000, 0, dirs, 1, log.LvlDebug, log.New()))
	require.Len(t, pqRegistrationsSegmentFiles(t, dirs), 1)
}

func TestDumpPQRegistrationsChecksLinkOfFirstRowAfterRange(t *testing.T) {
	cfg := hezeAtSlot4Config()
	require.Less(t, uint64(pqRange), uint64(2*pqDump))
	rows := func(nextPrevious uint64) map[uint64][]byte {
		return map[uint64][]byte{
			4:          pqFullRow,
			pqDump:     pqFull(4),
			2_000:      pqDiff(pqDump),
			2 * pqDump: pqFull(nextPrevious),
		}
	}
	require.Len(t, dumpPQRegistrationsTestRange(t, cfg, rows(2_000), pqRange), 1)
	require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, rows(2_500), pqRange), "the next full row names a row that the range lacks")
	noNextRow := rows(2_000)
	delete(noNextRow, 2*pqDump)
	require.Len(t, dumpPQRegistrationsTestRange(t, cfg, noNextRow, pqRange), 1, "no row after the range yet")
}

func TestDumpPQRegistrationsRejectsUnreadableRowAfterRange(t *testing.T) {
	cfg := hezeAtSlot4Config()
	unreadable := map[string][]byte{
		"corrupt payload": append(base_encoding.AppendPQRegistrationsRowHeader(nil, base_encoding.PQRegistrationsRowDiff, 2_500), 1, 2, 3),
		"old layout":      append([]byte{2}, pqDiff(2_500)[5:]...),
	}
	for name, next := range unreadable {
		t.Run(name, func(t *testing.T) {
			rows := map[uint64][]byte{4: pqFullRow, pqDump: pqFull(4), 2_000: pqDiff(pqDump), 3_010: next}
			require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, rows, pqRange))
			rows[3_010] = pqDiff(2_000)
			require.Len(t, dumpPQRegistrationsTestRange(t, cfg, rows, pqRange), 1)
		})
	}
}

func TestPQRegistrationsReplayPrimeRequiresFullRow(t *testing.T) {
	cfg := hezeAtSlot4Config()
	rows := map[uint64][]byte{4: pqFullRow, pqDump + 10: pqDiff(4)}
	err := NewPQRegistrationsReplay(cfg).Prime(func(slot uint64) ([]byte, error) { return rows[slot], nil }, pqDump+30)
	require.ErrorIs(t, err, errIncompleteStateRange)
}

func TestDumpPQRegistrationsFreezesRangeContainingForkSlot(t *testing.T) {
	cfg := hezeAtSlot4Config()
	cfg.HezeForkEpoch = 3_200 / cfg.SlotsPerEpoch
	forkSlot := cfg.HezeForkEpoch * cfg.SlotsPerEpoch
	rows := map[uint64][]byte{
		forkSlot:   pqFull(base_encoding.PQRegistrationsNoPreviousRow),
		3 * pqDump: pqFull(forkSlot),
	}
	snapshots, dirs := newPQRegistrationsTestSnapshots(t, cfg, rows)
	require.NoError(t, snapshots.DumpCaplinState(context.Background(), 2*pqRange, pqRange, 0, dirs, 1, log.LvlDebug, log.New()))
	require.Len(t, pqRegistrationsSegmentFiles(t, dirs), 2)
}

func TestDumpPQRegistrationsRejectsWrittenUnreadableRowAtRequiredSlotAfterRange(t *testing.T) {
	cfg := hezeAtSlot4Config()
	unreadable := map[string][]byte{
		"corrupt full row": append(base_encoding.AppendPQRegistrationsRowHeader(nil, base_encoding.PQRegistrationsRowFull, 2_000), 1, 2, 3),
		"diff row":         pqDiff(2_000),
	}
	for name, next := range unreadable {
		t.Run(name, func(t *testing.T) {
			rows := map[uint64][]byte{4: pqFullRow, pqDump: pqFull(4), 2 * pqDump: next}
			require.Empty(t, dumpPQRegistrationsTestRange(t, cfg, rows, pqRange))
		})
	}
}

func TestDumpPQRegistrationsFreezesRangeStartingAtHezeGenesis(t *testing.T) {
	cfg := hezeAtSlot4Config()
	cfg.HezeForkEpoch = 0
	rows := map[uint64][]byte{0: pqFull(base_encoding.PQRegistrationsNoPreviousRow), pqDump: pqFull(0), 2 * pqDump: pqFull(pqDump)}
	require.Len(t, dumpPQRegistrationsTestRange(t, cfg, rows, pqRange), 1)
}

func TestDumpPQRegistrationsFreezesRangeWithRowAtLastSlot(t *testing.T) {
	cfg := hezeAtSlot4Config()
	rows := map[uint64][]byte{4: pqFullRow, pqDump: pqFull(4), pqRange - 1: pqDiff(pqDump), 2 * pqDump: pqFull(pqRange - 1)}
	require.Len(t, dumpPQRegistrationsTestRange(t, cfg, rows, pqRange), 1)
}

func TestDumpPQRegistrationsFreezesRangeWithTwoRowsBeforeNextDumpSlot(t *testing.T) {
	cfg := hezeAtSlot4Config()
	rows := map[uint64][]byte{4: pqFullRow, pqDump: pqFull(4), 2_000: pqDiff(pqDump), 3_010: pqDiff(2_000), 2 * pqDump: pqFull(3_010)}
	require.Len(t, dumpPQRegistrationsTestRange(t, cfg, rows, pqRange), 1)
}

func TestDumpCaplinStateSkipsPQRegistrationsRangeWhenPrimeFails(t *testing.T) {
	cfg := hezeAtSlot4Config()
	rows := map[uint64][]byte{2_000: pqDiff(pqDump), 2 * pqDump: pqFull(2_000), 3 * pqDump: pqFull(2 * pqDump)}
	snapshots, dirs := newPQRegistrationsTestSnapshots(t, cfg, rows)
	require.NoError(t, snapshots.DumpCaplinState(context.Background(), 2*pqRange, pqRange, 0, dirs, 1, log.LvlDebug, log.New()))
	require.Empty(t, pqRegistrationsSegmentFiles(t, dirs))
}

func TestMakeCaplinStateSnapshotsTypesReplaysPQRegistrations(t *testing.T) {
	cfg := hezeAtSlot4Config()
	segmentFiles := func(rows map[uint64][]byte) int {
		t.Helper()
		db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
		require.NoError(t, db.Update(context.Background(), func(tx kv.RwTx) error {
			for slot, row := range rows {
				if err := tx.Put(kv.PQRegistrations, base_encoding.Encode64ToBytes4(slot), row); err != nil {
					return err
				}
			}
			return nil
		}))
		dirs := datadir.New(t.TempDir())
		snapshots := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: "test"}, dirs, MakeCaplinStateSnapshotsTypes(db, cfg), log.New())
		t.Cleanup(snapshots.Close)
		require.NoError(t, snapshots.DumpCaplinState(context.Background(), pqRange, pqRange, 0, dirs, 1, log.LvlDebug, log.New()))
		files, err := filepath.Glob(filepath.Join(dirs.SnapCaplin, "*-"+kv.PQRegistrations+".seg"))
		require.NoError(t, err)
		return len(files)
	}
	rows := map[uint64][]byte{4: pqFullRow, 10: pqDiff(4), pqDump: pqFull(10)}
	require.Equal(t, 1, segmentFiles(rows))
	rows[pqRange] = pqDiff(10)
	require.Zero(t, segmentFiles(rows), "the next row skips the full row in the dump")
	delete(rows, pqRange)
	rows[pqDump] = pqFull(20)
	require.Zero(t, segmentFiles(rows), "the full row names a row that is not in the table")
}

func TestDumpPQRegistrationsPrimesFromTheLastSlotOfTheFrozenRange(t *testing.T) {
	cfg := hezeAtSlot4Config()
	empty, one := pqListsOf(), pqListsOf(1)
	rows := map[uint64][]byte{
		4:           pqFullRowOf(t, base_encoding.PQRegistrationsNoPreviousRow, empty),
		pqDump:      pqFullRowOf(t, 4, empty),
		pqRange - 1: pqDiffRowOf(t, pqDump, empty, one),
		2 * pqDump:  pqFullRowOf(t, pqRange-1, one),
		3 * pqDump:  pqFullRowOf(t, 2*pqDump, one),
	}
	snapshots, dirs := newPQRegistrationsTestSnapshots(t, cfg, rows)
	require.NoError(t, snapshots.DumpCaplinState(context.Background(), pqRange, pqRange, 0, dirs, 1, log.LvlDebug, log.New()))
	require.NoError(t, snapshots.OpenFolder())
	require.Len(t, pqRegistrationsSegmentFiles(t, dirs), 1)
	for slot := range rows {
		if slot < pqRange {
			delete(rows, slot)
		}
	}
	require.NoError(t, snapshots.DumpCaplinState(context.Background(), 2*pqRange, pqRange, 0, dirs, 1, log.LvlDebug, log.New()))
	require.Len(t, pqRegistrationsSegmentFiles(t, dirs), 2)
}

func freezeRangeAfterSkippedRange(t *testing.T, rowsAtRetry func(rows map[uint64][]byte)) int {
	t.Helper()
	cfg := hezeAtSlot4Config()
	empty, one := pqListsOf(), pqListsOf(1)
	rows := map[uint64][]byte{
		4:     pqFullRowOf(t, base_encoding.PQRegistrationsNoPreviousRow, empty),
		10:    pqDiffRowOf(t, 4, one, one),
		1_536: pqFullRowOf(t, 10, empty),
		2_000: pqDiffRowOf(t, 1_536, empty, one),
		3_072: pqFullRowOf(t, 2_000, one),
		4_608: pqFullRowOf(t, 3_072, one),
	}
	snapshots, dirs := newPQRegistrationsTestSnapshots(t, cfg, rows)
	require.NoError(t, snapshots.DumpCaplinState(context.Background(), 6_000, 3_000, 0, dirs, 1, log.LvlDebug, log.New()))
	require.Len(t, pqRegistrationsSegmentFiles(t, dirs), 1, "the second range is frozen, the first is skipped")
	require.NoError(t, snapshots.OpenFolder())

	rows[10] = pqDiffRowOf(t, 4, empty, one)
	rowsAtRetry(rows)
	require.NoError(t, snapshots.DumpCaplinState(context.Background(), 6_000, 3_000, 0, dirs, 1, log.LvlDebug, log.New()))
	return len(pqRegistrationsSegmentFiles(t, dirs))
}

func TestDumpPQRegistrationsChecksLinkOfSuccessorOnlyInFrozenSegment(t *testing.T) {
	files := freezeRangeAfterSkippedRange(t, func(rows map[uint64][]byte) {
		delete(rows, 2_000)
		delete(rows, 3_072)
		delete(rows, 4_608)
	})
	require.Equal(t, 1, files, "the frozen successor names a row that the range lacks")
}

func TestDumpPQRegistrationsReadsSuccessorFromFrozenSegmentBeforeTable(t *testing.T) {
	files := freezeRangeAfterSkippedRange(t, func(rows map[uint64][]byte) {
		rows[3_072] = pqFullRowOf(t, 2_500, pqListsOf(1))
	})
	require.Equal(t, 2, files, "the frozen successor names the last row of the range")
}

func TestDumpPQRegistrationsRejectsUnreadableSuccessorInFrozenSegment(t *testing.T) {
	cfg := hezeAtSlot4Config()
	empty, one := pqListsOf(), pqListsOf(1)
	rows := map[uint64][]byte{
		4:     pqFullRowOf(t, base_encoding.PQRegistrationsNoPreviousRow, empty),
		1_536: pqFullRowOf(t, 4, empty),
		2_000: pqDiffRowOf(t, 1_536, empty, one),
		3_072: pqDiffRowOf(t, 2_000, one, one),
		4_608: pqFullRowOf(t, 3_072, one),
	}
	unchecked, dirs := newPQRegistrationsTestSnapshots(t, nil, rows)
	require.NoError(t, unchecked.DumpCaplinState(context.Background(), 6_000, 3_000, 0, dirs, 1, log.LvlDebug, log.New()))
	firstRange, err := filepath.Glob(filepath.Join(dirs.SnapCaplin, "*-000000-000003-*"))
	require.NoError(t, err)
	require.NotEmpty(t, firstRange)
	for _, file := range firstRange {
		require.NoError(t, dir.RemoveFile(file))
	}
	unchecked.Close()

	getter := func(slot uint64) ([]byte, []byte, error) { return nil, rows[slot], nil }
	types := SnapshotTypes{
		KeyValueGetters: map[string]KeyValueGetter{kv.PQRegistrations: requirePQRegistrationsRows(cfg, getter)},
		Compression:     map[string]bool{},
		Config:          cfg,
	}
	snapshots := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: "test"}, dirs, types, log.New())
	t.Cleanup(snapshots.Close)
	require.NoError(t, snapshots.OpenFolder())
	require.NoError(t, snapshots.DumpCaplinState(context.Background(), 6_000, 3_000, 0, dirs, 1, log.LvlDebug, log.New()))
	require.Len(t, pqRegistrationsSegmentFiles(t, dirs), 1, "the frozen successor is a diff at a slot that requires a full row")
}

func TestDumpPQRegistrationsLooksAheadOnlyToTheFirstRequiredRowAfterRange(t *testing.T) {
	const rangeEnd = 192_000
	require.Zero(t, rangeEnd%pqDump)
	cfg := hezeAtSlot4Config()
	empty, one := pqListsOf(), pqListsOf(1)
	rows := map[uint64][]byte{4: pqFullRowOf(t, base_encoding.PQRegistrationsNoPreviousRow, empty)}
	previous := uint64(4)
	for slot := uint64(pqDump); slot < rangeEnd; slot += pqDump {
		rows[slot] = pqFullRowOf(t, previous, empty)
		previous = slot
	}
	rows[rangeEnd+1] = pqDiffRowOf(t, rangeEnd, empty, one)
	snapshots, dirs := newPQRegistrationsTestSnapshots(t, cfg, rows)
	require.NoError(t, snapshots.DumpCaplinState(context.Background(), rangeEnd, rangeEnd, 0, dirs, 1, log.LvlDebug, log.New()))
	require.Len(t, pqRegistrationsSegmentFiles(t, dirs), 1, "rows after the full row at the range end link to that row, not to the range")
}

func freezeRangeInMiddleGap(t *testing.T, rowsAtRetry func(rows map[uint64][]byte)) int {
	t.Helper()
	cfg := hezeAtSlot4Config()
	empty, one := pqListsOf(), pqListsOf(1)
	rows := map[uint64][]byte{
		4:     pqFullRowOf(t, base_encoding.PQRegistrationsNoPreviousRow, empty),
		1_536: pqFullRowOf(t, 4, empty),
		3_072: pqFullRowOf(t, 1_536, empty),
		3_500: pqDiffRowOf(t, 3_072, one, one),
		4_608: pqFullRowOf(t, 3_500, empty),
		5_500: pqDiffRowOf(t, 4_608, empty, one),
		6_144: pqFullRowOf(t, 5_500, one),
		7_680: pqFullRowOf(t, 6_144, one),
		9_216: pqFullRowOf(t, 7_680, one),
	}
	snapshots, dirs := newPQRegistrationsTestSnapshots(t, cfg, rows)
	require.NoError(t, snapshots.DumpCaplinState(context.Background(), 9_000, 3_000, 0, dirs, 1, log.LvlDebug, log.New()))
	require.Len(t, pqRegistrationsSegmentFiles(t, dirs), 2, "the first and the last range are frozen, the middle one is skipped")
	require.NoError(t, snapshots.OpenFolder())

	rows[3_500] = pqDiffRowOf(t, 3_072, empty, one)
	rows[4_608] = pqFullRowOf(t, 3_500, one)
	rows[5_500] = pqDiffRowOf(t, 4_608, one, one)
	rowsAtRetry(rows)
	require.NoError(t, snapshots.DumpCaplinState(context.Background(), 9_000, 3_000, 0, dirs, 1, log.LvlDebug, log.New()))
	return len(pqRegistrationsSegmentFiles(t, dirs))
}

func TestDumpPQRegistrationsReadsSuccessorFromFrozenSegmentAfterGap(t *testing.T) {
	files := freezeRangeInMiddleGap(t, func(rows map[uint64][]byte) {
		rows[6_144] = pqFullRowOf(t, 4_608, pqListsOf(1))
	})
	require.Equal(t, 3, files, "the frozen successor names the last row of the range, the table copy does not")

	files = freezeRangeInMiddleGap(t, func(rows map[uint64][]byte) {
		delete(rows, 5_500)
	})
	require.Equal(t, 2, files, "the frozen successor names a row that the range lacks")
}

func TestDumpCaplinStateContinuesAfterAMissingSegmentWord(t *testing.T) {
	cfg := hezeAtSlot4Config()
	empty := pqListsOf()
	rows := map[uint64][]byte{
		4:          pqFullRowOf(t, base_encoding.PQRegistrationsNoPreviousRow, empty),
		pqDump:     pqFullRowOf(t, 4, empty),
		2 * pqDump: pqFullRowOf(t, pqDump, empty),
		3 * pqDump: pqFullRowOf(t, 2*pqDump, empty),
	}
	snapshots, dirs := newPQRegistrationsTestSnapshots(t, cfg, rows)
	require.NoError(t, snapshots.DumpCaplinState(t.Context(), pqRange, pqRange, 0, dirs, 1, log.LvlDebug, log.New()))
	files := pqRegistrationsSegmentFiles(t, dirs)
	require.Len(t, files, 1)
	require.NoError(t, dir.RemoveFile(files[0]))
	short, err := seg.NewCompressor(t.Context(), "test", files[0], dirs.Tmp, seg.DefaultCfg, log.LvlDebug, log.New())
	require.NoError(t, err)
	defer short.Close()
	for slot := range uint64(pqRange - 1) {
		require.NoError(t, short.AddUncompressedWord(rows[slot]))
	}
	require.NoError(t, short.Compress())

	types := snapshots.snapshotTypes
	types.KeyValueGetters = map[string]KeyValueGetter{kv.PQRegistrations: types.KeyValueGetters[kv.PQRegistrations]}
	for _, table := range []string{kv.BalancesDump, kv.StateEvents} {
		types.KeyValueGetters[table] = func(uint64) ([]byte, []byte, error) { return nil, []byte{1}, nil }
	}
	reopened := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: "test"}, dirs, types, log.New())
	t.Cleanup(reopened.Close)
	require.NoError(t, reopened.OpenFolder())
	_, err = reopened.Get(kv.PQRegistrations, pqRange-1)
	require.ErrorIs(t, err, ErrMissingWord)

	require.NoError(t, reopened.DumpCaplinState(t.Context(), 2*pqRange, pqRange, 0, dirs, 1, log.LvlDebug, log.New()))
	require.Len(t, pqRegistrationsSegmentFiles(t, dirs), 5, "two files for each other table, none after the missing word")
}
