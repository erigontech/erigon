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

package antiquary

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/synced_data"
	"github.com/erigontech/erigon/cl/clparams"
	state_accessors "github.com/erigontech/erigon/cl/persistence/state"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces/downloaderproto"
)

type rawNameDownloader struct {
	mu      sync.Mutex
	seeded  []string
	deleted []string
	seedErr error
}

func (d *rawNameDownloader) Seed(_ context.Context, paths []string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.seeded = append(d.seeded, paths...)
	return d.seedErr
}

func (d *rawNameDownloader) Delete(_ context.Context, paths []string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.deleted = append(d.deleted, paths...)
	return nil
}

func (d *rawNameDownloader) Download(context.Context, *downloaderproto.DownloadRequest) error {
	return nil
}

func everySlotWord(slot uint64) ([]byte, []byte, error) {
	word := make([]byte, length.Hash)
	binary.BigEndian.PutUint64(word, slot)
	return nil, word, nil
}

func dumpSlotWord(slot uint64) ([]byte, []byte, error) {
	if slot%clparams.SlotsPerDump != 0 {
		return nil, nil, nil
	}
	return everySlotWord(slot)
}

func mergeStateGetters() map[string]snapshotsync.KeyValueGetter {
	return map[string]snapshotsync.KeyValueGetter{kv.BlockRoot: everySlotWord, kv.BalancesDump: dumpSlotWord}
}

func openStateSnapshots(t *testing.T, dirs datadir.Dirs, getters map[string]snapshotsync.KeyValueGetter) *snapshotsync.CaplinStateSnapshots {
	t.Helper()
	s := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs,
		snapshotsync.SnapshotTypes{KeyValueGetters: getters}, log.New())
	t.Cleanup(s.Close)
	require.NoError(t, s.OpenFolder())
	return s
}

var (
	stateFixturesMu sync.Mutex
	stateFixtures   = make(map[uint64]fstest.MapFS)
)

func stateFixture(t *testing.T, width uint64) fstest.MapFS {
	t.Helper()
	stateFixturesMu.Lock()
	defer stateFixturesMu.Unlock()
	if files := stateFixtures[width]; files != nil {
		return files
	}
	dirs := datadir.New(t.TempDir())
	writer := openStateSnapshots(t, dirs, mergeStateGetters())
	require.NoError(t, writer.DumpCaplinState(t.Context(), 1_000_000, width, 0, dirs, 1, log.LvlDebug, log.New()))
	writer.Close()
	files := fstest.MapFS{}
	entries, err := os.ReadDir(dirs.SnapCaplin)
	require.NoError(t, err)
	for _, entry := range entries {
		data, err := os.ReadFile(filepath.Join(dirs.SnapCaplin, entry.Name()))
		require.NoError(t, err)
		files[entry.Name()] = &fstest.MapFile{Data: data}
	}
	stateFixtures[width] = files
	return files
}

func stateFileRanges(t *testing.T, s *snapshotsync.CaplinStateSnapshots, table string) string {
	t.Helper()
	view := s.View()
	defer view.Close()
	var ranges snapshotsync.Ranges
	for _, sn := range view.VisibleSegments(table) {
		ranges = append(ranges, snapshotsync.NewRange(sn.From(), sn.To()))
	}
	return ranges.String()
}

func stepRanges(to, width uint64) string {
	var ranges snapshotsync.Ranges
	for from := uint64(0); from < to; from += width {
		ranges = append(ranges, snapshotsync.NewRange(from, from+width))
	}
	return ranges.String()
}

func requireStateWords(t *testing.T, s *snapshotsync.CaplinStateSnapshots, table string, to uint64) {
	t.Helper()
	getter := mergeStateGetters()[table]
	for slot := range to {
		got, err := s.Get(table, slot)
		if err != nil {
			t.Fatalf("%s slot %d: %v", table, slot, err)
		}
		_, want, err := getter(slot)
		if err != nil {
			t.Fatalf("%s source slot %d: %v", table, slot, err)
		}
		if !bytes.Equal(want, got) {
			require.Failf(t, "word differs", "%s slot %d: want %x, got %x", table, slot, want, got)
		}
	}
}

func stateMergeAntiquary(t *testing.T, d *rawNameDownloader, snapgen bool) (*Antiquary, datadir.Dirs, uint64) {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	require.NoError(t, os.CopyFS(dirs.SnapCaplin, stateFixture(t, 100_000)))
	a, to := openStateMergeAntiquary(t, dirs, d, snapgen)
	return a, dirs, to
}

func openStateMergeAntiquary(t *testing.T, dirs datadir.Dirs, d *rawNameDownloader, snapgen bool) (*Antiquary, uint64) {
	t.Helper()
	blocks, preState, postState := tests.GetCapellaRandom()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	reader := tests.LoadChain(blocks, db, t)
	sd := synced_data.NewSyncedDataManager(&clparams.MainnetBeaconConfig, true)
	require.NoError(t, sd.OnHeadState(postState))

	getters := mergeStateGetters()
	getters[kv.StateEvents] = nil
	stateSn := openStateSnapshots(t, dirs, getters)

	a := NewAntiquary(t.Context(), nil, preState, state_accessors.NewStaticValidatorTable(), &clparams.MainnetBeaconConfig, dirs, d, db,
		stateSn, nil, reader, sd, log.New(), true, true, true, snapgen, 0, nil, nil)
	return a, blocks[len(blocks)-1].Block.Slot + 33
}

func stateDownloaderNames(table string, to, width uint64) (names []string) {
	for from := uint64(0); from < to; from += width {
		for _, ext := range []string{"seg", "idx"} {
			names = append(names, fmt.Sprintf("caplin/v1.1-%06d-%06d-%s.%s", from/1_000, (from+width)/1_000, table, ext))
		}
	}
	return names
}

func TestIncrementBeaconStateMergesOneStateTablePerPass(t *testing.T) {
	t.Parallel()
	d := &rawNameDownloader{}
	a, dirs, to := stateMergeAntiquary(t, d, true)
	inputs, err := filepath.Glob(filepath.Join(dirs.SnapCaplin, "*.seg"))
	require.NoError(t, err)

	require.NoError(t, a.IncrementBeaconState(t.Context(), to))

	require.Equal(t, stepRanges(1_000_000, 1_000_000), stateFileRanges(t, a.stateSn, kv.BlockRoot))
	require.Equal(t, stepRanges(1_000_000, 100_000), stateFileRanges(t, a.stateSn, kv.BalancesDump), "one merge per pass")
	const output = "v1.1-000000-001000-BlockRoot.seg"
	require.ElementsMatch(t, append(inputs, filepath.Join(dirs.SnapCaplin, output)), d.seeded)
	require.ElementsMatch(t, append(stateDownloaderNames(kv.BlockRoot, 1_000_000, 100_000), "caplin/"+output), d.deleted)
	requireStateWords(t, a.stateSn, kv.BlockRoot, 1_000_000)

	require.NoError(t, a.IncrementBeaconState(t.Context(), to))

	require.Equal(t, stepRanges(1_000_000, 1_000_000), stateFileRanges(t, a.stateSn, kv.BalancesDump))
	requireStateWords(t, a.stateSn, kv.BalancesDump, 1_000_000)
}

func stateAntiquaryWithFailingSeeds(t *testing.T, d *rawNameDownloader, snapgen bool) (*Antiquary, datadir.Dirs, uint64) {
	t.Helper()
	a, dirs, to := stateMergeAntiquary(t, d, snapgen)
	a.removeStateOverlapsAndSeed(t.Context(), 1_000_000)
	if snapgen {
		require.Len(t, d.seeded, 20)
	} else {
		require.Empty(t, d.seeded)
	}
	d.seeded = nil
	d.seedErr = errors.New("downloader unreachable")
	return a, dirs, to
}

func TestIncrementBeaconStateKeepsItsStateWhenAStateMergeFails(t *testing.T) {
	d := &rawNameDownloader{}
	a, dirs, to := stateAntiquaryWithFailingSeeds(t, d, true)
	output := filepath.Join(dirs.SnapCaplin, "v1.1-000000-001000-BlockRoot.seg")

	require.NoError(t, a.IncrementBeaconState(t.Context(), to))

	require.NotNil(t, a.currentState, "a failed merge must not drop the replayed state")
	require.Equal(t, []string{output}, d.seeded, "one build for one attempt")
	require.NoFileExists(t, output)
	require.Equal(t, stepRanges(1_000_000, 100_000), stateFileRanges(t, a.stateSn, kv.BlockRoot))

	require.NoError(t, a.IncrementBeaconState(t.Context(), to))
	require.Len(t, d.seeded, 1, "the next pass must skip the merge")

	require.NoError(t, a.IncrementBeaconState(t.Context(), to))
	require.Equal(t, []string{output, filepath.Join(dirs.SnapCaplin, "v1.1-000000-001000-BalancesDump.seg")}, d.seeded,
		"the pass after the skipped one tries the next table")
}

func TestFailingStateMergeRetriesWithinTenPasses(t *testing.T) {
	t.Parallel()
	d := &rawNameDownloader{}
	a, _, to := stateAntiquaryWithFailingSeeds(t, d, true)

	var skipped, longest int
	for range 40 {
		attempts := len(d.seeded)
		require.NoError(t, a.IncrementBeaconState(t.Context(), to))
		skipped++
		if len(d.seeded) > attempts {
			skipped = 0
		}
		longest = max(longest, skipped)
	}

	require.LessOrEqual(t, longest, 9, "a pass runs once per finalized epoch, so this many skipped passes is about an hour")
}

func TestStateMergeBackoffStopsGrowingAtNinePasses(t *testing.T) {
	a := NewAntiquary(t.Context(), nil, nil, nil, &clparams.MainnetBeaconConfig, datadir.Dirs{}, nil, nil, nil, nil, nil, nil, log.New(), true, true, true, false, 0, nil, nil)

	for range 5 {
		a.stateMerges.backoff.failed()
	}

	require.Equal(t, 9, ticksUntilReady(t, &a.stateMerges.backoff))
}

func TestIncrementBeaconStateMergesStateOnlyWithSnapgen(t *testing.T) {
	d := &rawNameDownloader{}
	a, _, to := stateMergeAntiquary(t, d, false)

	require.NoError(t, a.IncrementBeaconState(t.Context(), to))

	require.Equal(t, stepRanges(1_000_000, 100_000), stateFileRanges(t, a.stateSn, kv.BlockRoot))
	require.Equal(t, stepRanges(1_000_000, 100_000), stateFileRanges(t, a.stateSn, kv.BalancesDump))
	require.Empty(t, d.seeded)
	require.Empty(t, d.deleted)
}

func mergedStateFilesToSeed(dirs datadir.Dirs, snapgen bool) []string {
	if !snapgen {
		return nil
	}
	return []string{
		filepath.Join(dirs.SnapCaplin, "v1.1-000000-001000-BlockRoot.seg"),
		filepath.Join(dirs.SnapCaplin, "v1.1-000000-001000-BalancesDump.seg"),
	}
}

func TestIncrementBeaconStateSeedsMergedFilesAfterRestart(t *testing.T) {
	donor := stateFixture(t, 1_000_000)
	for _, snapgen := range []bool{false, true} {
		t.Run(fmt.Sprintf("snapgen=%t", snapgen), func(t *testing.T) {
			d := &rawNameDownloader{}
			a, dirs, to := stateMergeAntiquary(t, d, snapgen)
			require.NoError(t, os.CopyFS(dirs.SnapCaplin, donor))

			require.NoError(t, a.IncrementBeaconState(t.Context(), to))

			require.ElementsMatch(t, append(stateDownloaderNames(kv.BlockRoot, 1_000_000, 100_000),
				stateDownloaderNames(kv.BalancesDump, 1_000_000, 100_000)...), d.deleted)
			want := mergedStateFilesToSeed(dirs, snapgen)
			require.ElementsMatch(t, want, d.seeded)

			a.stateSn.Close()
			d = &rawNameDownloader{}
			a, to = openStateMergeAntiquary(t, dirs, d, snapgen)
			require.NoError(t, a.IncrementBeaconState(t.Context(), to))
			require.Empty(t, d.deleted)
			require.ElementsMatch(t, want, d.seeded)
		})
	}
}

func TestIncrementBeaconStateRetriesFailedSeeds(t *testing.T) {
	donor := stateFixture(t, 1_000_000)
	for _, snapgen := range []bool{false, true} {
		for _, restart := range []bool{false, true} {
			t.Run(fmt.Sprintf("snapgen=%t/restart=%t", snapgen, restart), func(t *testing.T) {
				d := &rawNameDownloader{}
				a, dirs, to := stateAntiquaryWithFailingSeeds(t, d, snapgen)
				require.NoError(t, os.CopyFS(dirs.SnapCaplin, donor))
				require.NoError(t, a.IncrementBeaconState(t.Context(), to))
				want := mergedStateFilesToSeed(dirs, snapgen)
				require.ElementsMatch(t, want, d.seeded)
				require.NotEmpty(t, d.deleted)
				for _, name := range d.deleted {
					require.NoFileExists(t, filepath.Join(dirs.Snap, name))
				}
				created, err := downloader.BuildTorrentIfNeed(t.Context(), "caplin/v1.1-000000-001000-BlockRoot.seg", dirs.Snap, downloader.NewAtomicTorrentFS(dirs.Snap))
				require.NoError(t, err)
				require.True(t, created)
				d.seeded, d.deleted, d.seedErr = nil, nil, nil
				if restart {
					a.stateSn.Close()
					d = &rawNameDownloader{}
					a, to = openStateMergeAntiquary(t, dirs, d, snapgen)
				}
				require.NoError(t, a.IncrementBeaconState(t.Context(), to))
				require.ElementsMatch(t, want, d.seeded)
				require.NoError(t, a.IncrementBeaconState(t.Context(), to))
				require.Empty(t, d.deleted)
				require.ElementsMatch(t, want, d.seeded)
			})
		}
	}
}

type stateTorrentDownloader struct {
	rawNameDownloader
	root string
}

func (d *stateTorrentDownloader) Seed(ctx context.Context, paths []string) error {
	for _, path := range paths {
		if _, err := downloader.BuildTorrentIfNeed(ctx, "caplin/"+filepath.Base(path), d.root, downloader.NewAtomicTorrentFS(d.root)); err != nil {
			return err
		}
	}
	return d.rawNameDownloader.Seed(ctx, paths)
}

func TestStateReplacementDropsTheOldTorrent(t *testing.T) {
	t.Parallel()
	for _, merge := range []bool{false, true} {
		for _, tc := range []struct{ attached, missing bool }{
			{}, {attached: true}, {missing: true}, {attached: true, missing: true},
		} {
			t.Run(fmt.Sprintf("merge=%t/downloader=%t/missing=%t", merge, tc.attached, tc.missing), func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				width := uint64(50_000)
				if merge {
					width = 1_000_000
					require.NoError(t, os.CopyFS(dirs.SnapCaplin, stateFixture(t, 100_000)))
				}
				output := writeStateFixture(t, dirs.SnapCaplin, kv.BlockRoot, 0, width, log.New())
				require.NoError(t, dir.RemoveFile(strings.TrimSuffix(output, ".seg")+".idx"))
				key := "caplin/" + filepath.Base(output)
				created, err := downloader.BuildTorrentIfNeed(t.Context(), key, dirs.Snap, downloader.NewAtomicTorrentFS(dirs.Snap))
				require.NoError(t, err)
				require.True(t, created)
				if tc.missing {
					require.NoError(t, dir.RemoveFile(output))
				}
				d := &stateTorrentDownloader{root: dirs.Snap}
				a := &Antiquary{
					ctx:                t.Context(),
					dirs:               dirs,
					snapgen:            true,
					logger:             log.New(),
					stateSn:            openStateSnapshots(t, dirs, map[string]snapshotsync.KeyValueGetter{kv.BlockRoot: everySlotWord}),
					sn:                 &freezeblocks.CaplinSnapshots{},
					statePruneDisabled: true,
				}
				if tc.attached {
					a.downloader = d
				}
				if merge {
					require.NoError(t, a.mergeStates())
				} else {
					a.currentState = state.New(&clparams.MainnetBeaconConfig)
					require.NoError(t, a.currentState.SetSlot(2*width+safetyMargin))
					to, err := a.dumpCaplinStateIfDue(t.Context())
					require.NoError(t, err)
					a.removeStateOverlapsAndSeed(t.Context(), to)
				}
				require.Equal(t, stepRanges(width, width), stateFileRanges(t, a.stateSn, kv.BlockRoot))
				if !tc.attached {
					require.NoFileExists(t, output+".torrent")
					return
				}
				require.Equal(t, []string{output}, d.seeded)
				assert.Contains(t, d.deleted, key)
				mi, err := metainfo.LoadFromFile(output + ".torrent")
				require.NoError(t, err)
				info, err := mi.UnmarshalInfo()
				require.NoError(t, err)
				data, err := os.ReadFile(output)
				require.NoError(t, err)
				assert.EqualValues(t, len(data), info.Length)
				pieces, err := metainfo.GeneratePieces(bytes.NewReader(data), info.PieceLength, nil)
				require.NoError(t, err)
				require.Equal(t, pieces, info.Pieces)
			})
		}
	}
}

func TestDumpCaplinStateIfDueKeepsTheFiftyThousandSlotGrid(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	a := &Antiquary{
		snapgen:            true,
		stateSn:            openStateSnapshots(t, dirs, mergeStateGetters()),
		sn:                 &freezeblocks.CaplinSnapshots{},
		dirs:               dirs,
		logger:             log.New(),
		statePruneDisabled: true,
		currentState:       state.New(&clparams.MainnetBeaconConfig),
	}
	due := uint64(200_000 + safetyMargin)

	require.NoError(t, a.currentState.SetSlot(due-1))
	dumpedTo, err := a.dumpCaplinStateIfDue(t.Context())
	require.NoError(t, err)
	require.Equal(t, stepRanges(100_000, 50_000), stateFileRanges(t, a.stateSn, kv.BlockRoot))
	require.Equal(t, uint64(100_000), dumpedTo)

	before, err := os.ReadDir(dirs.SnapCaplin)
	require.NoError(t, err)
	dumpedTo, err = a.dumpCaplinStateIfDue(t.Context())
	require.NoError(t, err)
	require.Zero(t, dumpedTo)
	after, err := os.ReadDir(dirs.SnapCaplin)
	require.NoError(t, err)
	require.Equal(t, before, after)

	require.NoError(t, a.currentState.SetSlot(due))
	dumpedTo, err = a.dumpCaplinStateIfDue(t.Context())
	require.NoError(t, err)
	require.Equal(t, uint64(150_000), dumpedTo)
	require.Equal(t, stepRanges(150_000, 50_000), stateFileRanges(t, a.stateSn, kv.BlockRoot))
	require.Equal(t, stepRanges(150_000, 50_000), stateFileRanges(t, a.stateSn, kv.BalancesDump))
}

func stoppedStateMergeDatadir(t *testing.T) (datadir.Dirs, string) {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	require.NoError(t, os.CopyFS(dirs.SnapCaplin, stateFixture(t, 100_000)))
	name := "v1.1-000000-001000-BlockRoot.seg"
	segment, err := stateFixture(t, 1_000_000).ReadFile(name)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapCaplin, name), segment, 0o644))
	return dirs, filepath.Join(dirs.SnapCaplin, "v1.1-000000-001000-BlockRoot.idx")
}

func newStateLoop(t *testing.T, ctx context.Context, dirs datadir.Dirs, logger log.Logger) *Antiquary {
	t.Helper()
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	stateSn := openStateSnapshots(t, dirs, mergeStateGetters())
	return NewAntiquary(ctx, nil, nil, nil, &clparams.MainnetBeaconConfig, dirs, nil, db, stateSn, sn, nil, nil, logger, false, true, false, false, 0, nil, nil)
}

func stateLoopContext(t *testing.T) (context.Context, context.CancelFunc) {
	if deadline, ok := t.Deadline(); ok {
		return context.WithDeadline(t.Context(), deadline)
	}
	return context.WithCancel(t.Context())
}

func runStateLoopToRestart(t *testing.T, dirs datadir.Dirs, messages ...string) *Antiquary {
	t.Helper()
	ctx, cancel := stateLoopContext(t)
	defer cancel()
	records := make(chan *log.Record, 10_000)
	logger := log.New()
	logger.SetHandler(log.ChannelHandler(records))
	a := newStateLoop(t, ctx, dirs, logger)
	done := make(chan error, 1)
	go func() { done <- a.Loop() }()
	for _, msg := range append(messages, "[Antiquary] Restarting Caplin") {
		for seen := false; !seen; {
			select {
			case r := <-records:
				seen = r.Msg == msg
			case err := <-done:
				require.FailNow(t, "the loop must run on", "%v", err)
			case <-ctx.Done():
				require.FailNow(t, "missing log record", "%s", msg)
			}
		}
	}
	cancel()
	if err := <-done; err != nil {
		require.ErrorIs(t, err, context.Canceled)
	}
	return a
}

func TestLoopIndexesAStateSegmentLeftWithoutItsIndex(t *testing.T) {
	dirs, idxPath := stoppedStateMergeDatadir(t)

	a := runStateLoopToRestart(t, dirs)
	require.Equal(t, stepRanges(1_000_000, 1_000_000), stateFileRanges(t, a.stateSn, kv.BlockRoot), "the merged segment must be indexed and visible at startup")

	a.removeStateOverlapsAndSeed(t.Context(), 0)

	require.Equal(t, stepRanges(1_000_000, 1_000_000), stateFileRanges(t, a.stateSn, kv.BlockRoot))
	files, err := filepath.Glob(filepath.Join(dirs.SnapCaplin, "*-BlockRoot.*"))
	require.NoError(t, err)
	slices.Sort(files)
	require.Equal(t, []string{idxPath, filepath.Join(dirs.SnapCaplin, "v1.1-000000-001000-BlockRoot.seg")}, files)
	requireStateWords(t, a.stateSn, kv.BlockRoot, 1_000_000)
}

func TestLoopDoesNotWarnWhenShutdownInterruptsStateIndexing(t *testing.T) {
	dirs, _ := stoppedStateMergeDatadir(t)
	ctx, cancel := stateLoopContext(t)
	defer cancel()
	var warnings strings.Builder
	logger := log.New()
	logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
		if strings.HasPrefix(r.Msg, "Generating idx for ") {
			cancel()
		}
		return r.Lvl == log.LvlWarn
	}, log.StreamHandler(&warnings, log.LogfmtFormat())))

	err := newStateLoop(t, ctx, dirs, logger).Loop()
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	assert.NoError(t, err)
	require.Empty(t, warnings.String())
}

func TestLoopRunsOnWhenAStateIndexCannotBeBuilt(t *testing.T) {
	dirs, idxPath := stoppedStateMergeDatadir(t)
	require.NoError(t, os.MkdirAll(filepath.Join(idxPath, "occupied"), 0o755))
	runStateLoopToRestart(t, dirs, "[Antiquary] Failed to index state segments")
}
