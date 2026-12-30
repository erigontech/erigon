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
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/common/background"
	dir2 "github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
)

func segmentNonEmptyWords(t *testing.T, path string) map[uint64]string {
	t.Helper()
	words := map[uint64]string{}
	for i, w := range readSegmentWords(t, path) {
		if len(w) > 0 {
			words[uint64(i)] = string(w)
		}
	}
	return words
}

type stateDumpDB struct {
	kv.RoDB
	views       int
	longest     time.Duration
	onFirstView func(context.Context)
	steps       *int
}

type stateDumpTx struct {
	kv.Tx
	steps *int
}

func (tx stateDumpTx) Cursor(table string) (kv.Cursor, error) {
	c, err := tx.Tx.Cursor(table)
	return stateDumpCursor{c, tx.steps}, err
}

type stateDumpCursor struct {
	kv.Cursor
	steps *int
}

func (c stateDumpCursor) Next() ([]byte, []byte, error) {
	*c.steps++
	return c.Cursor.Next()
}

func (db *stateDumpDB) View(ctx context.Context, f func(kv.Tx) error) error {
	return db.RoDB.View(ctx, func(tx kv.Tx) error {
		db.views++
		if db.steps != nil {
			tx = stateDumpTx{tx, db.steps}
		}
		if db.views == 1 && db.onFirstView != nil {
			db.onFirstView(ctx)
		}
		start := time.Now()
		err := f(tx)
		db.longest = max(db.longest, time.Since(start))
		return err
	})
}

func dumpTableTypes(db kv.RoDB, table string) SnapshotTypes {
	types := MakeCaplinStateSnapshotsTypes(db, &clparams.MainnetBeaconConfig)
	types.KeyValueGetters = map[string]KeyValueGetter{table: types.KeyValueGetters[table]}
	return types
}

func TestDumpCaplinStateBatches(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	words := map[uint64]string{
		0: strings.Repeat("a", 600<<10), 1: strings.Repeat("b", 600<<10),
		2: strings.Repeat("c", 1<<20+1), 3: "next",
		258: "end", 259: "start", 999: "last",
	}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for slot, word := range words {
			if err := tx.Put(kv.BalancesDump, base_encoding.Encode64ToBytes4(slot), []byte(word)); err != nil {
				return err
			}
		}
		require.NoError(t, tx.Put(kv.BalancesDump, append(base_encoding.Encode64ToBytes4(5), 1), []byte("wrong size")))
		return tx.Put(kv.BalancesDump, base_encoding.Encode64ToBytes4(1000), []byte("outside"))
	}))
	dirs := datadir.New(t.TempDir())
	reads := &stateDumpDB{RoDB: db}
	s := openTestCaplinStateSnapshotsWithTypes(t, dirs, dumpTableTypes(reads, kv.BalancesDump), log.New())
	require.NoError(t, s.DumpCaplinState(t.Context(), 1000, 1000, 0, dirs, 1, log.LvlDebug, log.New()))
	path := snaptype.BalancesDump.FileInfo(dirs.SnapCaplin, 0, 1000).Path
	require.Equal(t, words, segmentNonEmptyWords(t, path))
	require.Equal(t, 11, reads.views)
}

func TestDumpCaplinStateBatchStopsAtMalformedKey(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		require.NoError(t, tx.Put(kv.BalancesDump, []byte{0, 0, 1, 0, 1}, []byte("long")))
		return tx.Put(kv.BalancesDump, []byte{0, 0, 2}, []byte("short"))
	}))
	var steps int
	reads := &stateDumpDB{RoDB: db, steps: &steps}
	get := dumpTableTypes(reads, kv.BalancesDump).dumpGetter(t.Context(), kv.BalancesDump, 0, 512)
	for slot := range uint64(512) {
		_, word, err := get(slot)
		require.NoError(t, err)
		require.Empty(t, word)
	}
	require.Equal(t, 1, steps)
}

func TestDumpCaplinStateCancelRead(t *testing.T) {
	for _, table := range []string{kv.BalancesDump, kv.BlockRoot} {
		t.Run(table, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var readErr error
			db := &stateDumpDB{RoDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB), onFirstView: func(c context.Context) {
				cancel()
				readErr = c.Err()
			}}
			dirs := datadir.New(t.TempDir())
			s := openTestCaplinStateSnapshotsWithTypes(t, dirs, dumpTableTypes(db, table), log.New())
			err := s.DumpCaplinState(ctx, 2000, 2000, 0, dirs, 1, log.LvlDebug, log.New())
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, 1, db.views)
			require.ErrorIs(t, readErr, context.Canceled)
			require.Empty(t, stateFiles(t, dirs, table))
		})
	}
}

func TestDumpCaplinStateCancelBeforeDelete(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s, dirs := newBlockRootDumpSnapshots(t, func(slot uint64) ([]byte, []byte, error) {
		if slot == 999 {
			cancel()
		}
		return slotRootGetter(slot)
	})
	err := s.DumpCaplinStateWithDelete(ctx, 1000, 1000, 0, dirs, 1, log.LvlDebug, log.New(), func(context.Context, []string) error {
		t.Fatal("delete after cancellation")
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
}

func TestDumpCaplinStateWrappedKey(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		require.NoError(t, tx.Put(kv.BalancesDump, base_encoding.Encode64ToBytes4(math.MaxUint32), []byte("last")))
		return tx.Put(kv.BalancesDump, base_encoding.Encode64ToBytes4(0), []byte("zero"))
	}))
	types := dumpTableTypes(db, kv.BalancesDump)
	const from = uint64(math.MaxUint32)
	get := types.dumpGetter(t.Context(), kv.BalancesDump, from, from+2)
	for slot := from; slot < from+2; slot++ {
		_, want, err := types.KeyValueGetters[kv.BalancesDump](slot)
		require.NoError(t, err)
		_, got, err := get(slot)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

func TestDumpCaplinStateGetterOverride(t *testing.T) {
	db := &stateDumpDB{RoDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB)}
	types := dumpTableTypes(db, kv.BlockRoot)
	types.KeyValueGetters[kv.BlockRoot] = slotRootGetter
	dirs := datadir.New(t.TempDir())
	s := openTestCaplinStateSnapshotsWithTypes(t, dirs, types, log.New())
	dumpAndReopen(t, s, dirs, 1000, 1000)
	requireStateRows(t, s, kv.BlockRoot, 0, 1000, 1)
	require.Zero(t, db.views)
}

func TestDumpCaplinStateRequiredRowAtBatchBoundary(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	dirs := datadir.New(t.TempDir())
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 256
	types := MakeCaplinStateSnapshotsTypes(db, &cfg)
	types.KeyValueGetters = map[string]KeyValueGetter{kv.RandaoMixes: types.KeyValueGetters[kv.RandaoMixes]}
	types.Compression[kv.RandaoMixes] = true
	s := openTestCaplinStateSnapshotsWithTypes(t, dirs, types, log.New())
	put := func(slot uint64, word []byte) {
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return tx.Put(kv.RandaoMixes, base_encoding.Encode64ToBytes4(slot), word)
		}))
	}
	dump := func() error {
		return s.DumpCaplinState(t.Context(), 1000, 1000, 0, dirs, 1, log.LvlDebug, log.New())
	}
	put(0, make([]byte, 32))
	put(512, make([]byte, 32))
	put(768, make([]byte, 32))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.RandaoMixes, append(base_encoding.Encode64ToBytes4(256), 0), []byte{1})
	}))
	require.NoError(t, dump())
	require.Empty(t, stateFiles(t, dirs, kv.RandaoMixes))
	put(256, []byte{1})
	require.ErrorContains(t, dump(), "slot 256: expected 32 bytes, got 1")
	require.Empty(t, stateFiles(t, dirs, kv.RandaoMixes))
	want := bytes.Repeat([]byte{1}, 32)
	put(256, want)
	require.NoError(t, dump())
	words := readSegmentWords(t, snaptype.RandaoMixes.FileInfo(dirs.SnapCaplin, 0, 1000).Path)
	require.Len(t, words, 1000)
	require.Empty(t, words[255])
	require.Equal(t, want, words[256])
	require.Empty(t, words[257])
}

func writeCaplinStateSegment(t *testing.T, path string, words int) {
	t.Helper()
	c, err := seg.NewCompressor(t.Context(), "test", path, filepath.Dir(path), seg.DefaultCfg, log.LvlDebug, log.New())
	require.NoError(t, err)
	defer c.Close()
	c.DisableFsync()
	for i := range words {
		require.NoError(t, c.AddUncompressedWord(fmt.Appendf(nil, "old%d", i)))
	}
	require.NoError(t, c.Compress())
}

func TestDumpCaplinStateDoesNotCountAShortSegment(t *testing.T) {
	row := func(slot uint64) ([]byte, []byte, error) { return nil, fmt.Appendf(nil, "row%d", slot), nil }
	noRow := func(uint64) ([]byte, []byte, error) { return nil, nil, nil }
	for _, c := range []struct {
		name, table string
		getter      KeyValueGetter
		dumpedAgain bool
	}{
		{name: "rows present", table: kv.BalancesDump, getter: row, dumpedAgain: true},
		{name: "rows missing", table: kv.BlockRoot, getter: noRow},
		{name: "rows present, dump holds a view", table: kv.ValidatorEffectiveBalance, getter: row, dumpedAgain: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, logger := t.Context(), log.New()
			dirs := datadir.New(t.TempDir())
			segName, err := caplinStateFileName(c.table, 0, 1000)
			require.NoError(t, err)
			segPath := filepath.Join(dirs.SnapCaplin, segName)
			writeCaplinStateSegment(t, segPath, 500)

			types := SnapshotTypes{KeyValueGetters: map[string]KeyValueGetter{c.table: c.getter}}
			s := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, types, logger)
			t.Cleanup(s.Close)
			require.NoError(t, s.OpenFolder())
			require.NoError(t, s.DumpCaplinState(ctx, 1000, 1000, 0, dirs, 1, log.LvlDebug, logger))
			require.NoError(t, s.OpenFolder())

			var got []byte
			require.NotPanics(t, func() { got, err = s.Get(c.table, 700) })
			require.NoError(t, err)
			if !c.dumpedAgain {
				require.Nil(t, got)
				require.Zero(t, s.ContiguousCoverageEnd(c.table))
				require.NoFileExists(t, strings.TrimSuffix(segPath, ".seg")+".idx")
				require.Len(t, readSegmentWords(t, segPath), 500)
				return
			}
			require.Equal(t, "row700", string(got))
			require.Equal(t, uint64(1000), s.ContiguousCoverageEnd(c.table))
		})
	}
}

func TestDumpCaplinStateContinuesWhenTheDownloaderCannotDropAShortFile(t *testing.T) {
	dirs := newMergeTestDirs(t)
	short := snaptype.BlockRoot.FileInfo(dirs.SnapCaplin, 10_000, 20_000)
	writeBlockRootWords(t, dirs, short.Path, 10_000, 19_999)
	before, err := os.ReadFile(short.Path)
	require.NoError(t, err)
	var warnings strings.Builder
	logger := log.New()
	logger.SetHandler(log.LvlFilterHandler(log.LvlWarn, log.StreamHandler(&warnings, log.LogfmtFormat())))
	s := openTestCaplinStateSnapshotsWithTypes(t, dirs, SnapshotTypes{KeyValueGetters: map[string]KeyValueGetter{
		kv.BalancesDump: dumpSlotRootGetter,
		kv.BlockRoot:    slotRootGetter,
		kv.StateRoot:    slotRootGetter,
	}}, logger)

	err = s.DumpCaplinStateWithDelete(t.Context(), 40_000, 10_000, 0, dirs, 1, log.LvlDebug, logger, func(_ context.Context, names []string) error {
		require.Len(t, names, 1)
		if names[0] == "caplin/"+short.Name() {
			return errors.New("downloader unavailable")
		}
		return nil
	})
	require.NoError(t, err)
	require.Contains(t, warnings.String(), "downloader unavailable")
	require.NoError(t, s.OpenFolder())
	require.EqualValues(t, 40_000, s.ContiguousCoverageEnd(kv.BalancesDump))
	require.EqualValues(t, 40_000, s.ContiguousCoverageEnd(kv.StateRoot))
	require.EqualValues(t, 10_000, s.ContiguousCoverageEnd(kv.BlockRoot))
	require.Equal(t, []Range{{0, 10_000}, {20_000, 30_000}, {30_000, 40_000}}, s.coveredRangesForType(kv.BlockRoot))
	after, err := os.ReadFile(short.Path)
	require.NoError(t, err)
	require.True(t, bytes.Equal(before, after))
}

func TestDumpCaplinStateStopsWhenDeleteIsCancelled(t *testing.T) {
	var lastSlot uint64
	s, dirs := newBlockRootDumpSnapshots(t, func(slot uint64) ([]byte, []byte, error) {
		lastSlot = slot
		return slotRootGetter(slot)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := s.DumpCaplinStateWithDelete(ctx, 20_000, 10_000, 0, dirs, 1, log.LvlDebug, log.New(), func(ctx context.Context, _ []string) error {
		cancel()
		return ctx.Err()
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, uint64(9_999), lastSlot)
}

func TestDumpCaplinStateReturnsARefusedRangeOnCancellation(t *testing.T) {
	s, dirs := newBlockRootDumpSnapshots(t, slotRootGetter)
	f := snaptype.BlockRoot.FileInfo(dirs.SnapCaplin, 0, 10_000)
	require.NoError(t, os.MkdirAll(filepath.Join(f.Path+".torrent", "occupied"), 0o755))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := s.DumpCaplinStateWithDelete(ctx, 10_000, 10_000, 0, dirs, 1, log.LvlDebug, log.New(), func(context.Context, []string) error {
		cancel()
		return nil
	})
	require.ErrorIs(t, err, errStateRangeRefused)
}

func TestDumpCaplinStateContinuesWithOtherTablesAfterRefusingARange(t *testing.T) {
	for _, tc := range []struct {
		name    string
		from    uint64
		warning string
	}{
		{"file name cannot hold the range", 500, "does not match the range 500-10000"},
		{"torrent cannot be removed", 0, ".seg.torrent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := newMergeTestDirs(t)
			output := snaptype.BalancesDump.FileInfo(dirs.SnapCaplin, tc.from, 10_000)
			var want []Range
			if tc.from == 0 {
				require.NoError(t, os.MkdirAll(filepath.Join(output.Path+".torrent", "occupied"), 0o755))
			} else {
				writeStateRanges(t, dirs, kv.BalancesDump, tc.from, 0, tc.from)
				want = []Range{{0, tc.from}}
			}
			var warnings strings.Builder
			logger := log.New()
			logger.SetHandler(log.LvlFilterHandler(log.LvlWarn, log.StreamHandler(&warnings, log.LogfmtFormat())))
			s := openTestCaplinStateSnapshotsWithTypes(t, dirs, SnapshotTypes{KeyValueGetters: mergeTestGetters}, logger)

			err := s.DumpCaplinState(t.Context(), 20_000, 10_000, 0, dirs, 1, log.LvlDebug, logger)
			require.NoError(t, err)
			require.Equal(t, 1, strings.Count(warnings.String(), "lvl=warn"))
			require.Contains(t, warnings.String(), output.Name())
			require.Contains(t, warnings.String(), tc.warning)
			require.Contains(t, warnings.String(), fmt.Sprintf("from=%d to=10000", tc.from))
			require.NoFileExists(t, output.Path)
			require.NoError(t, s.OpenFolder())
			require.Equal(t, want, s.coveredRangesForType(kv.BalancesDump))
			require.Equal(t, []Range{{0, 10_000}, {10_000, 20_000}}, s.visibleRangesForType(kv.BlockRoot))
		})
	}
}

func openSegmentCount(s *CaplinStateSnapshots, table, segName string) int {
	count := 0
	countOpen := func(sn *DirtySegment) {
		if sn.Decompressor != nil && sn.FileName() == segName {
			count++
		}
	}
	s.WalkDirtySegments(s.typeEnums[table], func(sn *DirtySegment) bool {
		countOpen(sn)
		return true
	})
	s.dirtyLock.RLock()
	defer s.dirtyLock.RUnlock()
	s.forEachRetired(countOpen)
	return count
}

func TestDumpCaplinStateOpensAShortSegmentOnceWhileAViewIsOpen(t *testing.T) {
	ctx, logger := t.Context(), log.New()
	dirs := datadir.New(t.TempDir())
	segName, err := caplinStateFileName(kv.BlockRoot, 0, 1000)
	require.NoError(t, err)
	writeCaplinStateSegment(t, filepath.Join(dirs.SnapCaplin, segName), 500)

	noRow := func(uint64) ([]byte, []byte, error) { return nil, nil, nil }
	types := SnapshotTypes{KeyValueGetters: map[string]KeyValueGetter{kv.BlockRoot: noRow}}
	s := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, types, logger)
	t.Cleanup(s.Close)
	require.NoError(t, s.OpenFolder())
	view := s.View()
	defer view.Close()

	for range 3 {
		require.NoError(t, s.OpenFolder())
	}
	require.Equal(t, 1, openSegmentCount(s, kv.BlockRoot, segName))

	for range 3 {
		require.NoError(t, s.DumpCaplinState(ctx, 1000, 1000, 0, dirs, 1, log.LvlDebug, logger))
		require.NoError(t, s.OpenFolder())
	}
	require.Equal(t, 1, openSegmentCount(s, kv.BlockRoot, segName))
}

func TestDumpCaplinStateReplacesAShortSegmentWhileAViewIsOpen(t *testing.T) {
	ctx, logger := t.Context(), log.New()
	dirs := datadir.New(t.TempDir())
	table := kv.ValidatorEffectiveBalance
	completeName, err := caplinStateFileName(table, 0, 1000)
	require.NoError(t, err)
	shortName, err := caplinStateFileName(table, 1000, 2000)
	require.NoError(t, err)

	row := func(slot uint64) ([]byte, []byte, error) { return nil, fmt.Appendf(nil, "row%d", slot), nil }
	types := SnapshotTypes{KeyValueGetters: map[string]KeyValueGetter{table: row}}
	s := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, types, logger)
	t.Cleanup(s.Close)
	writeCaplinStateSegment(t, filepath.Join(dirs.SnapCaplin, completeName), 1000)
	require.NoError(t, s.OpenFolder())
	require.NoError(t, s.BuildMissingIndices(ctx, logger))
	writeCaplinStateSegment(t, filepath.Join(dirs.SnapCaplin, shortName), 500)
	require.NoError(t, s.OpenFolder())
	short, ok := FindOpenSegment(s.dirty[s.typeEnums[table]], shortName)
	require.True(t, ok)

	view := s.View()
	defer view.Close()
	require.NoError(t, s.DumpCaplinState(ctx, 2000, 1000, 0, dirs, 1, log.LvlDebug, logger))

	old, ok := view.VisibleSegment(500, table)
	require.True(t, ok)
	word, err := old.Get(500)
	require.NoError(t, err)
	require.Equal(t, "old500", string(word))
	_, ok = view.VisibleSegment(1500, table)
	require.False(t, ok)
	require.Nil(t, short.Decompressor)

	require.NoError(t, s.OpenFolder())
	view.Close()

	require.Equal(t, 1, openSegmentCount(s, table, shortName))
	got, err := s.Get(table, 1500)
	require.NoError(t, err)
	require.Equal(t, "row1500", string(got))
	require.Equal(t, uint64(2000), s.ContiguousCoverageEnd(table))
}

func TestDumpCaplinStatePublishesNoFileSetForANewFile(t *testing.T) {
	ctx, logger := t.Context(), log.New()
	dirs := datadir.New(t.TempDir())
	row := func(slot uint64) ([]byte, []byte, error) { return nil, fmt.Appendf(nil, "row%d", slot), nil }
	types := SnapshotTypes{KeyValueGetters: map[string]KeyValueGetter{kv.BalancesDump: row, kv.ValidatorEffectiveBalance: row}}
	s := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, types, logger)
	t.Cleanup(s.Close)
	require.NoError(t, s.OpenFolder())
	generation := s.visible.Load().generation

	require.NoError(t, s.DumpCaplinState(ctx, 2000, 1000, 0, dirs, 1, log.LvlDebug, logger))
	for table := range types.KeyValueGetters {
		for from := uint64(0); from < 2000; from += 1000 {
			segName, err := caplinStateFileName(table, from, from+1000)
			require.NoError(t, err)
			require.FileExists(t, filepath.Join(dirs.SnapCaplin, segName))
		}
	}
	require.Equal(t, generation, s.visible.Load().generation)
}

func newStateWithFailingIndexBuilds(t *testing.T, failures int32) (*CaplinStateSnapshots, string, *atomic.Int32, func()) {
	t.Helper()
	ctx, logger := t.Context(), log.New()
	dirs := datadir.New(t.TempDir())
	segName, err := caplinStateFileName(kv.BalancesDump, 0, 1000)
	require.NoError(t, err)
	segPath := filepath.Join(dirs.SnapCaplin, segName)
	writeCaplinStateSegment(t, segPath, 1000)

	row := func(uint64) ([]byte, []byte, error) { return nil, []byte("row"), nil }
	types := SnapshotTypes{KeyValueGetters: map[string]KeyValueGetter{kv.BalancesDump: row}}
	s := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, types, logger)
	t.Cleanup(s.Close)
	builds := &atomic.Int32{}
	s.SetIndexBuilder(snaptype.BalancesDump, snaptype.IndexBuilderFunc(func(ctx context.Context, info snaptype.FileInfo, salt uint32, cfg *chain.Config, tmpDir string, p *background.Progress, lvl log.Lvl, logger log.Logger) error {
		if builds.Add(1) <= failures {
			return errors.New("cannot index")
		}
		return simpleIdx(ctx, info, salt, cfg, tmpDir, p, lvl, logger)
	}))
	require.NoError(t, s.OpenFolder())
	return s, segPath, builds, func() {
		require.NoError(t, s.DumpCaplinState(ctx, 1000, 1000, 0, dirs, 1, log.LvlDebug, logger))
		require.NoError(t, s.OpenFolder())
	}
}

func TestDumpCaplinStateTriesAFailedIndexBuildOnce(t *testing.T) {
	_, _, builds, dump := newStateWithFailingIndexBuilds(t, math.MaxInt32)
	for range 3 {
		dump()
	}
	require.EqualValues(t, 1, builds.Load())
}

func TestDumpCaplinStateRetriesAFailedIndexBuildAfterAnHour(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _, builds, dump := newStateWithFailingIndexBuilds(t, 1)
		dump()
		require.Zero(t, s.ContiguousCoverageEnd(kv.BalancesDump))

		time.Sleep(time.Hour)
		dump()
		require.EqualValues(t, 2, builds.Load())
		require.Equal(t, uint64(1000), s.ContiguousCoverageEnd(kv.BalancesDump))
	})
}

func TestDumpCaplinStateForgetsAFailedIndexBuildOfARemovedFile(t *testing.T) {
	s, segPath, _, dump := newStateWithFailingIndexBuilds(t, math.MaxInt32)
	dump()
	require.Len(t, s.indexFailed, 1)

	require.NoError(t, s.OpenList(nil, false))
	require.NoError(t, dir2.RemoveFile(segPath))
	dump()
	require.Empty(t, s.indexFailed)
}

func TestDumpCaplinStateKeepsSegmentWithoutIndex(t *testing.T) {
	words := map[uint64]string{0: "first", 500: "middle", 999: "last"}
	cases := []struct {
		name, version string
		width         uint64
		covered       []Range
	}{
		{name: "same name", version: "v1.1-", width: 1000, covered: []Range{{from: 0, to: 1000}, {from: 1000, to: 2000}}},
		{name: "older version name", version: "v1.0-", width: 1000, covered: []Range{{from: 0, to: 1000}, {from: 1000, to: 2000}}},
		{name: "wider dump", version: "v1.1-", width: 2000, covered: []Range{{from: 0, to: 1000}, {from: 1000, to: 2000}, {from: 2000, to: 4000}}},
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
					require.Equal(t, c.covered, s.coveredRangesForType(table))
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
	for _, c := range []struct {
		name    string
		badIdx  []byte
		openErr string
	}{
		{name: "no index"},
		{name: "corrupt index", badIdx: []byte("not an index"), openErr: "StateEvents"},
	} {
		t.Run(c.name, func(t *testing.T) {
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
			openFolder := func() {
				if err := s.OpenFolder(); c.openErr == "" {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, c.openErr)
				}
			}
			full, err := os.ReadFile(path(kv.StateEvents, 0, ".seg"))
			require.NoError(t, err)
			truncated := full[:len(full)/2]
			require.NoError(t, os.WriteFile(path(kv.StateEvents, 0, ".seg"), truncated, 0o644))
			require.NoError(t, dir2.RemoveFile(path(kv.StateEvents, 0, ".idx")))
			if c.badIdx != nil {
				require.NoError(t, os.WriteFile(path(kv.StateEvents, 0, ".idx"), c.badIdx, 0o644))
			}
			require.NoError(t, dir2.RemoveFile(path(kv.BalancesDump, 0, ".idx")))
			s.Close()
			s = NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, types, logger)
			t.Cleanup(s.Close)
			openFolder()

			err = s.DumpCaplinState(ctx, 2000, 1000, 0, dirs, 1, log.LvlDebug, logger)
			require.FileExists(t, path(kv.BalancesDump, 1000, ".seg"))
			require.NoError(t, err)
			require.FileExists(t, path(kv.StateEvents, 1000, ".seg"))
			after, err := os.ReadFile(path(kv.StateEvents, 0, ".seg"))
			require.NoError(t, err)
			require.Equal(t, truncated, after)

			openFolder()
			got, err := s.Get(kv.BalancesDump, 5)
			require.NoError(t, err)
			require.Equal(t, "row", string(got))
			require.Equal(t, uint64(2000), s.ContiguousCoverageEnd(kv.BalancesDump))
			require.Zero(t, s.ContiguousCoverageEnd(kv.StateEvents))
			require.ElementsMatch(t, []string{
				path(kv.BalancesDump, 0, ".seg"), path(kv.BalancesDump, 1000, ".seg"), path(kv.StateEvents, 1000, ".seg"),
			}, s.SegFileNames(0, 2000))
		})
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
