// Copyright 2024 The Erigon Authors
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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	dir2 "github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
)

func firstJobFrom(jobs []caplinStateDumpJob, name string) (uint64, bool) {
	for _, j := range jobs {
		if j.name == name {
			return j.from, true
		}
	}
	return 0, false
}

func countJobs(jobs []caplinStateDumpJob, name string) uint64 {
	var n uint64
	for _, j := range jobs {
		if j.name == name {
			n++
		}
	}
	return n
}

// overlapsCoverage reports whether any job lands inside an existing covered range.
func overlapsCoverage(jobs []caplinStateDumpJob, name string, covered []Range) bool {
	for _, j := range jobs {
		if j.name != name {
			continue
		}
		for _, r := range covered {
			if j.from < r.to && r.from < j.to {
				return true
			}
		}
	}
	return false
}

// A new state-snapshot type added to an already-populated datadir must not drag
// the dump back to genesis for types that are already caught up: only missing
// ranges are scheduled, so a full base file is never re-sliced into overlaps.
func TestPlanStateDumpResumesPerType(t *testing.T) {
	const blocksPerFile = 50_000
	coverage := map[string][]Range{
		"Covered": {{from: 0, to: 10_400_000}}, // already at head
		"Lagging": {{from: 0, to: 2_700_000}},  // newly added type, behind
		"Empty":   nil,                         // brand-new type, nothing on disk
	}

	jobs := planStateDump(coverage, 10_400_000, blocksPerFile)

	for _, j := range jobs {
		require.Equal(t, blocksPerFile, int(j.to-j.from), "every job must be exactly one full file")
	}
	for name, cov := range coverage {
		require.False(t, overlapsCoverage(jobs, name, cov), "type %s scheduled a job overlapping existing coverage", name)
	}

	require.Zero(t, countJobs(jobs, "Covered"), "caught-up type must not be re-dumped")

	laggingFrom, ok := firstJobFrom(jobs, "Lagging")
	require.True(t, ok, "lagging type must be dumped")
	require.Equal(t, uint64(2_700_000), laggingFrom, "lagging type must resume at its coverage end")
	require.Equal(t, uint64((10_400_000-2_700_000)/blocksPerFile), countJobs(jobs, "Lagging"))

	emptyFrom, ok := firstJobFrom(jobs, "Empty")
	require.True(t, ok, "empty type must be dumped from genesis")
	require.Equal(t, uint64(0), emptyFrom)
	require.Equal(t, uint64(10_400_000/blocksPerFile), countJobs(jobs, "Empty"))
}

// A gap between existing segments must be filled, without re-dumping (and thus
// overlapping) a larger already-present segment that follows the gap.
func TestPlanStateDumpFillsGapWithoutOverlap(t *testing.T) {
	const blocksPerFile = 50_000
	covered := []Range{
		{from: 0, to: 7_150_000},
		{from: 7_200_000, to: 10_400_000}, // 7.15M..7.2M missing; tail is one large segment
	}
	jobs := planStateDump(map[string][]Range{"X": covered}, 10_400_000, blocksPerFile)

	require.Equal(t, uint64(1), countJobs(jobs, "X"), "only the single missing file should be scheduled")
	from, _ := firstJobFrom(jobs, "X")
	require.Equal(t, uint64(7_150_000), from)
	require.False(t, overlapsCoverage(jobs, "X", covered))
}

// An unaligned coverage tail must resume exactly at its end, never flooring to a
// file boundary below it (which would overlap the existing tail).
func TestPlanStateDumpUnalignedResumeHasNoOverlap(t *testing.T) {
	const blocksPerFile = 50_000
	covered := []Range{{from: 0, to: 2_725_000}}
	jobs := planStateDump(map[string][]Range{"X": covered}, 2_825_000, blocksPerFile)

	from, ok := firstJobFrom(jobs, "X")
	require.True(t, ok)
	require.Equal(t, uint64(2_725_000), from, "must resume at coverage end, not floor below it")
	require.False(t, overlapsCoverage(jobs, "X", covered))
}

func TestMissingRanges(t *testing.T) {
	require.Equal(t, []Range(nil), missingRanges([]Range{{from: 0, to: 100}}, 100), "fully covered → nothing missing")
	require.Equal(t, []Range{{from: 0, to: 100}}, missingRanges(nil, 100), "empty → all missing")
	require.Equal(t, []Range{{from: 70, to: 100}}, missingRanges([]Range{{from: 0, to: 70}}, 100), "trailing tail")
	require.Equal(t, []Range{{from: 50, to: 60}}, missingRanges([]Range{{from: 0, to: 50}, {from: 60, to: 100}}, 100), "interior gap only")
	require.Equal(t, []Range(nil), missingRanges([]Range{{from: 0, to: 200}}, 100), "coverage beyond toSlot → nothing missing")
}

func segmentNonEmptyWords(t *testing.T, path string) map[uint64]string {
	t.Helper()
	d, err := seg.NewDecompressor(path)
	require.NoError(t, err)
	defer d.Close()
	words := map[uint64]string{}
	g := d.MakeGetter()
	for i := uint64(0); g.HasNext(); i++ {
		if w, _ := g.Next(nil); len(w) > 0 {
			words[i] = string(w)
		}
	}
	return words
}

func TestDumpCaplinStateKeepsSegmentWithoutIndex(t *testing.T) {
	words := map[uint64]string{0: "first", 500: "middle", 999: "last"}
	cases := []struct {
		name, version string
		width         uint64
	}{
		{name: "same name", version: "v1.1-", width: 1000},
		{name: "older version name", version: "v1.0-", width: 1000},
		{name: "wider dump", version: "v1.1-", width: 2000},
	}
	for _, table := range []string{kv.BalancesDump, kv.StateEvents} {
		for _, c := range cases {
			for _, rowsPruned := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/%s/rowsPruned=%t", table, c.name, rowsPruned), func(t *testing.T) {
					ctx, logger := context.Background(), log.New()
					dirs := datadir.New(t.TempDir())
					db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
					require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
						for slot, word := range words {
							if err := tx.Put(table, base_encoding.Encode64ToBytes4(slot), []byte(word)); err != nil {
								return err
							}
						}
						return nil
					}))
					openAndDump := func(toSlot, width uint64) *CaplinStateSnapshots {
						snTypes := MakeCaplinStateSnapshotsTypes(db, &clparams.MainnetBeaconConfig)
						snTypes.KeyValueGetters = map[string]KeyValueGetter{table: snTypes.KeyValueGetters[table]}
						s := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, snTypes, logger)
						t.Cleanup(s.Close)
						require.NoError(t, s.OpenFolder())
						require.NoError(t, s.DumpCaplinState(ctx, toSlot, width, 0, dirs, 1, log.LvlDebug, logger))
						require.NoError(t, s.OpenFolder())
						require.NoError(t, s.RemoveOverlaps(nil))
						return s
					}
					segName, err := caplinStateFileName(table, 0, 1000)
					require.NoError(t, err)
					segPath := filepath.Join(dirs.SnapCaplin, segName)
					require.NoError(t, os.WriteFile(segPath+".123.tmp", []byte("partial"), 0o644))

					openAndDump(1000, 1000).Close()
					require.Equal(t, words, segmentNonEmptyWords(t, segPath))

					require.NoError(t, dir2.RemoveFile(strings.TrimSuffix(segPath, ".seg")+".idx"))
					keptPath := filepath.Join(dirs.SnapCaplin, strings.Replace(segName, "v1.1-", c.version, 1))
					require.NoError(t, os.Rename(segPath, keptPath))
					if rowsPruned {
						require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.ClearTable(table) }))
					}

					s := openAndDump(2*c.width, c.width)
					require.FileExists(t, keptPath)
					require.Equal(t, words, segmentNonEmptyWords(t, keptPath))
					require.Equal(t, []Range{{from: 0, to: 1000}, {from: 1000, to: 1000 + c.width}}, s.coveredRangesForType(table))
					for slot, word := range words {
						got, err := s.Get(table, slot)
						require.NoError(t, err)
						require.Equal(t, word, string(got), "slot %d is not served from the segment", slot)
					}
				})
			}
		}
	}
}

func TestDumpCaplinStateStopsOnSegmentItCannotIndex(t *testing.T) {
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	seg, idx := writeCaplinStateFixture(t, dirs.SnapCaplin, kv.BalancesDump, 0, 1000, logger)
	require.NoError(t, dir2.RemoveFile(idx))
	require.NoError(t, os.MkdirAll(filepath.Join(idx, "in-the-way"), 0o755))

	s := openTestCaplinStateSnapshots(t, dirs, kv.BalancesDump, logger)
	require.ErrorContains(t, s.DumpCaplinState(t.Context(), 2000, 1000, 0, dirs, 1, log.LvlDebug, logger), "build missed indices")
	require.Equal(t, map[uint64]string{0: "\x01"}, segmentNonEmptyWords(t, seg))
}

func TestCaplinStateCorruptSegmentStopsOpenFolder(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	segName, err := caplinStateFileName(kv.BalancesDump, 0, 1000)
	require.NoError(t, err)
	segPath := filepath.Join(dirs.SnapCaplin, segName)
	require.NoError(t, os.WriteFile(segPath, []byte("corrupt"), 0o644))

	types := SnapshotTypes{KeyValueGetters: map[string]KeyValueGetter{kv.BalancesDump: nil}}
	s := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, types, log.New())
	t.Cleanup(s.Close)
	require.ErrorContains(t, s.OpenFolder(), segName)
	content, err := os.ReadFile(segPath)
	require.NoError(t, err)
	require.Equal(t, "corrupt", string(content))
}
