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

package app

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
)

func openRetireDatadir(t *testing.T, chainName string) (datadir.Dirs, kv.TemporalRwDB, func()) {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	writeTestErigonDBSettings(t, dirs, 16, 2)
	for _, name := range []string{"salt-blocks.txt", "salt-state.txt"} {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), []byte{0, 0, 0, 0}, 0o644))
	}
	settings, err := state.ResolveErigonDBSettings(dirs, log.New(), true)
	require.NoError(t, err)
	db, closeDB := openTestTemporalDB(t, dirs, settings)
	writeChainMetadata(t, t.Context(), db, chainName, 1)
	return dirs, db, closeDB
}

func legacyChaindataUnderV3(t *testing.T, withV3 bool) datadir.Dirs {
	t.Helper()
	for _, name := range []string{"COMMITMENT_V3", "ERIGON_COMMITMENT_V3"} {
		t.Setenv(name, "")
		require.NoError(t, os.Unsetenv(name))
	}
	t.Cleanup(statecfg.SetCommitmentV3(statecfg.ExperimentalCommitmentV3))

	statecfg.SetCommitmentV3(false)
	dirs, db, closeDB := openRetireDatadir(t, networkname.Test)
	writeAccountSteps(t, db, 64)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		const head = 200
		for blockNum := range uint64(head) {
			if err := rawdbv3.TxNums.Append(tx, blockNum, blockNum); err != nil {
				return err
			}
		}
		if withV3 {
			if err := tx.Put(kv.TblCommitmentVals, append([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfb}, commitment.KeyCommitmentV3State...), []byte{1}); err != nil {
				return err
			}
		}
		if err := stages.SaveStageProgress(tx, stages.Execution, head-1); err != nil {
			return err
		}
		return stages.SaveStageProgress(tx, stages.Senders, head-1)
	}))
	closeDB()
	statecfg.SetCommitmentV3(true)
	return dirs
}

func TestRetireRefusesLegacyChaindataCommitmentUnderV3(t *testing.T) {
	for _, tc := range []struct {
		name   string
		withV3 bool
	}{
		{"legacy state", false},
		{"legacy and v3 state", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := legacyChaindataUnderV3(t, tc.withV3)
			retireErr := doRetireCommand(t.Context(), &cli.Command{}, dirs)
			commitmentFiles, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-commitment.*"))
			require.NoError(t, err)
			require.Empty(t, commitmentFiles, "retire err: %v", retireErr)
			require.ErrorContains(t, retireErr, "chaindata "+dirs.Chaindata+" holds legacy commitment state, but the commitment v3 trie is selected: to run with the commitment v3 trie, either run `integration stage_exec --reset` or remove chaindata (`rm -rf '"+dirs.Chaindata+"'`)")
		})
	}
}

func TestSegLSOpensStateOfChaindataOfTheOtherTrie(t *testing.T) {
	dirs := legacyChaindataUnderV3(t, false)
	var out bytes.Buffer
	logger := log.New()
	logger.SetHandler(log.StreamHandler(&out, log.LogfmtFormat()))
	require.NoError(t, lsDatadir(t.Context(), dirs, logger))
	require.NotContains(t, out.String(), "state aggregator unavailable")
}

func TestSegCommandsRefuseLegacyChaindataUnderV3(t *testing.T) {
	for _, tc := range []struct {
		args []string
		file func(datadir.Dirs) string
	}{
		{[]string{"verify-state"}, func(d datadir.Dirs) string { return filepath.Join(d.SnapAccessors, "v2.0-accounts.0-1.vi") }},
		{[]string{"export-preimages"}, func(d datadir.Dirs) string { return filepath.Join(d.SnapAccessors, "v2.0-accounts.0-1.vi") }},
		{[]string{"accessor", "--rebuild"}, func(d datadir.Dirs) string { return filepath.Join(d.SnapAccessors, "v2.0-accounts.0-1.vi") }},
		{[]string{"accessor"}, func(d datadir.Dirs) string { return filepath.Join(d.Snap, "v2.0-000000-000100-headers.idx") }},
		{[]string{"squeeze", "--type=blocks"}, func(d datadir.Dirs) string { return filepath.Join(d.Snap, "v1.1-000000-000100-headers.seg") }},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			dirs := legacyChaindataUnderV3(t, false)
			file := tc.file(dirs)
			require.NoError(t, os.WriteFile(file, nil, 0o644))
			app := &cli.Command{Name: "erigon", Commands: []*cli.Command{&snapshotCommand}}
			err := app.Run(t.Context(), append([]string{"erigon", "seg"}, append(tc.args, "--log.dir.disable", "--datadir", dirs.DataDir)...))
			require.ErrorContains(t, err, "chaindata "+dirs.Chaindata+" holds legacy commitment state")
			require.FileExists(t, file)
		})
	}
}

func writeCaplinSegment(t *testing.T, dirs datadir.Dirs, typ snaptype.Type, from, to uint64) []string {
	t.Helper()
	f := typ.FileInfo(dirs.Snap, from, to)
	c, err := seg.NewCompressor(t.Context(), "test", f.Path, dirs.Tmp, seg.DefaultCfg, log.LvlDebug, log.New())
	require.NoError(t, err)
	defer c.Close()
	c.DisableFsync()
	require.NoError(t, c.AddWord([]byte{1}))
	require.NoError(t, c.Compress())
	require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), f, 0, dirs.Tmp, &background.Progress{}, log.LvlDebug, log.New()))
	require.NoError(t, os.WriteFile(f.Path+".torrent", nil, 0o644))
	return []string{f.Path, filepath.Join(dirs.Snap, typ.IdxFileNames(from, to)[0]), f.Path + ".torrent"}
}

func caplinBlockAndBlobFiles(t *testing.T, dirs datadir.Dirs) []string {
	t.Helper()
	var res []string
	for _, pattern := range []string{"*-beaconblocks.*", "*-blobsidecars.*", "*-blocksidecars.*"} {
		files, err := filepath.Glob(filepath.Join(dirs.Snap, pattern))
		require.NoError(t, err)
		res = append(res, files...)
	}
	return res
}

func TestRetireRemovesCoveredCaplinFiles(t *testing.T) {
	for _, typ := range []snaptype.Type{snaptype.BeaconBlocks, snaptype.BlobSidecars} {
		t.Run(typ.Name(), func(t *testing.T) {
			dirs, _, closeDB := openRetireDatadir(t, networkname.Mainnet)
			closeDB()
			merged := writeCaplinSegment(t, dirs, typ, 0, snaptype.Erigon2MergeLimit)
			for from := uint64(0); from < snaptype.Erigon2MergeLimit; from += snaptype.CaplinMergeLimit {
				writeCaplinSegment(t, dirs, typ, from, from+snaptype.CaplinMergeLimit)
			}
			publishable := func() error {
				return checkIfCaplinSnapshotsPublishable(dirs, true, &clparams.MainnetBeaconConfig)
			}
			require.ErrorContains(t, publishable(), "overlapping")

			require.NoError(t, doRetireCommand(t.Context(), &cli.Command{}, dirs))

			require.NoError(t, publishable())
			require.ElementsMatch(t, merged, caplinBlockAndBlobFiles(t, dirs))
		})
	}
}

func TestRetireSelectsPublishedBeaconVersionWithMarker(t *testing.T) {
	dirs, _, closeDB := openRetireDatadir(t, networkname.Mainnet)
	closeDB()
	blocks := snaptype.BeaconBlocks
	const limit = snaptype.CaplinMergeLimit
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, snaptype.PrivateMarkerName), []byte("private\n0\n"), 0o600))
	files := writeCaplinSegment(t, dirs, blocks, 0, limit)
	newer := blocks.FileName(blocks.Versions().Current.BumpMinor(), 0, limit)
	newerIdx := filepath.Join(dirs.Snap, blocks.IdxFileName(blocks.Versions().Current.BumpMinor(), 0, limit))
	for _, pair := range [][2]string{{files[0], filepath.Join(dirs.Snap, newer)}, {files[1], newerIdx}, {files[2], filepath.Join(dirs.Snap, newer+".torrent")}} {
		data, err := os.ReadFile(pair[0])
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(pair[1], data, 0o600))
	}
	require.NoError(t, doRetireCommand(t.Context(), &cli.Command{}, dirs))
	require.NoFileExists(t, files[0])
	require.FileExists(t, filepath.Join(dirs.Snap, newer))
}

func TestRetireKeepsCaplinFiles(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	for _, tc := range []struct {
		name   string
		chain  string
		ranges [][2]uint64
	}{
		{"chain without beacon config", networkname.Test, [][2]uint64{{0, 2 * limit}, {0, limit}, {limit, 2 * limit}}},
		{"no overlap", networkname.Mainnet, [][2]uint64{{0, limit}, {limit, 2 * limit}}},
		{"partial overlap", networkname.Mainnet, [][2]uint64{{0, 2 * limit}, {limit, 3 * limit}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs, _, closeDB := openRetireDatadir(t, tc.chain)
			closeDB()
			var files []string
			for _, typ := range []snaptype.Type{snaptype.BeaconBlocks, snaptype.BlobSidecars} {
				for _, r := range tc.ranges {
					files = append(files, writeCaplinSegment(t, dirs, typ, r[0], r[1])...)
				}
			}

			require.NoError(t, doRetireCommand(t.Context(), &cli.Command{}, dirs))

			require.ElementsMatch(t, files, caplinBlockAndBlobFiles(t, dirs))
		})
	}
}

func TestRetireOrphanedCaplinIdx(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	for _, typ := range []snaptype.Type{snaptype.BeaconBlocks, snaptype.BlobSidecars} {
		for _, tc := range []struct {
			name       string
			ranges     [2][2]uint64
			lostSeg    int
			idxRemoved bool
		}{
			{"covered idx without seg is removed", [2][2]uint64{{0, 2 * limit}, {0, limit}}, 1, true},
			{"covered idx with seg stays", [2][2]uint64{{0, 2 * limit}, {0, limit}}, 0, false},
			{"uncovered idx without seg stays", [2][2]uint64{{0, limit}, {limit, 2 * limit}}, 1, false},
		} {
			t.Run(typ.Name()+" "+tc.name, func(t *testing.T) {
				dirs, _, closeDB := openRetireDatadir(t, networkname.Mainnet)
				closeDB()
				var files [2][]string
				for i, r := range tc.ranges {
					files[i] = writeCaplinSegment(t, dirs, typ, r[0], r[1])
				}
				segPath, idxPath, torrentPath := files[tc.lostSeg][0], files[tc.lostSeg][1], files[tc.lostSeg][2]
				require.NoError(t, dir.RemoveFile(segPath))
				require.NoError(t, dir.RemoveFile(torrentPath))
				want := files[1-tc.lostSeg]
				if !tc.idxRemoved {
					want = append(want, idxPath)
				}

				require.NoError(t, doRetireCommand(t.Context(), &cli.Command{}, dirs))

				require.ElementsMatch(t, want, caplinBlockAndBlobFiles(t, dirs))
			})
		}
	}
}

func TestRetireRemovesOrphanedBlockIdx(t *testing.T) {
	dirs, _, closeDB := openRetireDatadir(t, networkname.Mainnet)
	closeDB()
	txnFiles := func() []string {
		files, err := filepath.Glob(filepath.Join(dirs.Snap, "*-transactions*"))
		require.NoError(t, err)
		return files
	}
	typ := snaptype2.Transactions.Enum()
	duWriteSegment(t, dirs.Snap, 0, 2_000, typ)
	want := txnFiles()
	duWriteSegment(t, dirs.Snap, 0, 1_000, typ)
	require.NoError(t, dir.RemoveFile(filepath.Join(dirs.Snap, snaptype.SegmentFileName(version.V1_0, 0, 1_000, typ))))

	require.NoError(t, doRetireCommand(t.Context(), &cli.Command{}, dirs))

	require.ElementsMatch(t, want, txnFiles())
}
