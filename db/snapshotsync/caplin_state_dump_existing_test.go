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

func TestDumpCaplinStateKeepsGoingPastASegmentItCannotIndex(t *testing.T) {
	ctx, logger := t.Context(), log.New()
	dirs := datadir.New(t.TempDir())
	row := func(uint64) ([]byte, []byte, error) { return nil, []byte("row"), nil }
	types := SnapshotTypes{KeyValueGetters: map[string]KeyValueGetter{kv.StateEvents: row, kv.BalancesDump: row}}
	s := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, types, logger)
	t.Cleanup(s.Close)
	require.NoError(t, s.DumpCaplinState(ctx, 1000, 1000, 0, dirs, 1, log.LvlDebug, logger))

	path := func(table string, from uint64, ext string) string {
		name, err := caplinStateFileName(table, from, from+1000)
		require.NoError(t, err)
		return filepath.Join(dirs.SnapCaplin, strings.TrimSuffix(name, ".seg")+ext)
	}
	full, err := os.ReadFile(path(kv.StateEvents, 0, ".seg"))
	require.NoError(t, err)
	truncated := full[:len(full)/2]
	require.NoError(t, os.WriteFile(path(kv.StateEvents, 0, ".seg"), truncated, 0o644))
	require.NoError(t, dir2.RemoveFile(path(kv.StateEvents, 0, ".idx")))
	require.NoError(t, dir2.RemoveFile(path(kv.BalancesDump, 0, ".idx")))
	require.NoError(t, s.OpenFolder())

	err = s.DumpCaplinState(ctx, 2000, 1000, 0, dirs, 1, log.LvlDebug, logger)
	require.FileExists(t, path(kv.BalancesDump, 1000, ".seg"))
	require.NoError(t, err)
	got, err := s.Get(kv.BalancesDump, 5)
	require.NoError(t, err)
	require.Equal(t, "row", string(got))
	require.FileExists(t, path(kv.StateEvents, 1000, ".seg"))
	require.NoFileExists(t, path(kv.StateEvents, 0, ".idx"))
	after, err := os.ReadFile(path(kv.StateEvents, 0, ".seg"))
	require.NoError(t, err)
	require.Equal(t, truncated, after)

	require.NoError(t, s.OpenFolder())
	require.Equal(t, uint64(2000), s.ContiguousCoverageEnd(kv.BalancesDump))
	require.Zero(t, s.ContiguousCoverageEnd(kv.StateEvents))
	require.ElementsMatch(t, []string{
		path(kv.BalancesDump, 0, ".seg"), path(kv.BalancesDump, 1000, ".seg"), path(kv.StateEvents, 1000, ".seg"),
	}, s.SegFileNames(0, 2000))
}

func TestDumpCaplinStateDoesNotIndexAWrongWordCount(t *testing.T) {
	logger := log.New()
	row := func(uint64) ([]byte, []byte, error) { return nil, []byte("row"), nil }
	for _, c := range []struct{ words, named uint64 }{{words: 1000, named: 2000}, {words: 2000, named: 1000}} {
		dirs := datadir.New(t.TempDir())
		made, madeIdx := writeCaplinStateFixture(t, dirs.SnapCaplin, kv.BalancesDump, 0, c.words, logger)
		name, err := caplinStateFileName(kv.BalancesDump, 0, c.named)
		require.NoError(t, err)
		segPath := filepath.Join(dirs.SnapCaplin, name)
		require.NoError(t, dir2.RemoveFile(madeIdx))
		require.NoError(t, os.Rename(made, segPath))

		types := SnapshotTypes{KeyValueGetters: map[string]KeyValueGetter{kv.BalancesDump: row}}
		s := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, types, logger)
		t.Cleanup(s.Close)
		require.NoError(t, s.OpenFolder())
		require.NoError(t, s.DumpCaplinState(t.Context(), c.named+1000, 1000, 0, dirs, 1, log.LvlDebug, logger))

		require.NoFileExists(t, strings.TrimSuffix(segPath, ".seg")+".idx")
		next, err := caplinStateFileName(kv.BalancesDump, c.named, c.named+1000)
		require.NoError(t, err)
		require.FileExists(t, filepath.Join(dirs.SnapCaplin, next))
		require.NoError(t, s.OpenFolder())
		require.Zero(t, s.ContiguousCoverageEnd(kv.BalancesDump))
	}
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
