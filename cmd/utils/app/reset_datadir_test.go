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
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cmd/caplin/caplin1"
	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
)

// writeChainMetadata is a test helper that writes a genesis canonical hash and chain config
// to the database, mimicking what a real Erigon node writes during initialisation.
func writeChainMetadata(t *testing.T, ctx context.Context, db kv.RwDB, chainName string, chainID uint64) common.Hash {
	t.Helper()
	genesisHash := common.HexToHash("0xd4e56740f876aef8c010b86a40d5f56745a118d0906a34e69aec8c0db1cb8fa3")
	chainCfg := &chain.Config{
		ChainName: chainName,
		ChainID:   uint256.NewInt(chainID),
	}
	err := db.Update(ctx, func(tx kv.RwTx) error {
		if err := rawdb.WriteCanonicalHash(tx, genesisHash, 0); err != nil {
			return err
		}
		return rawdb.WriteChainConfig(tx, genesisHash, chainCfg)
	})
	require.NoError(t, err)
	return genesisHash
}

// TestGetChainNameFromChainData_OldSchema verifies that chain-name detection works on a
// database that contains only the metadata tables (simulating an older Erigon version's
// schema). Without the WithTableCfg fix, opening such a DB in Accede+Readonly mode would
// fail because the MDBX wrapper tries to validate every table in ChaindataTablesCfg.
func TestGetChainNameFromChainData_OldSchema(t *testing.T) {
	ctx := context.Background()
	logger := log.New()
	chainDataDir := filepath.Join(t.TempDir(), "chaindata")

	// Create a database with ONLY the two tables needed for chain-name discovery.
	// This is the most extreme old-schema scenario: everything except the metadata
	// tables is missing. If getChainNameFromChainData depends on any other table,
	// this test catches it.
	db, err := mdbx.New(dbcfg.ChainDB, logger).
		Path(chainDataDir).
		WithTableCfg(ChaindataSchemaForGenesis).
		Open(ctx)
	require.NoError(t, err)

	writeChainMetadata(t, ctx, db, "mainnet", 1)
	db.Close()

	result, err := getChainNameFromChainData(ctx, logger, chainDataDir)
	require.NoError(t, err, "should not fail on a DB with only metadata tables")
	require.True(t, result.Ok, "chain name should be detected")
	require.Equal(t, "mainnet", result.Value)
}

// TestGetChainNameFromChainData_CurrentSchema verifies the happy path: a fully migrated
// database with all current tables must still work correctly after the fix.
func TestGetChainNameFromChainData_CurrentSchema(t *testing.T) {
	ctx := context.Background()
	logger := log.New()
	chainDataDir := filepath.Join(t.TempDir(), "chaindata")

	// Create a database with the full current ChaindataTablesCfg — this is what a
	// fully migrated node would have.
	db, err := mdbx.New(dbcfg.ChainDB, logger).
		Path(chainDataDir).
		Open(ctx)
	require.NoError(t, err)

	writeChainMetadata(t, ctx, db, "mainnet", 1)
	db.Close()

	result, err := getChainNameFromChainData(ctx, logger, chainDataDir)
	require.NoError(t, err, "should not fail on a current-schema DB")
	require.True(t, result.Ok)
	require.Equal(t, "mainnet", result.Value)
}

// TestGetChainNameFromChainData_NonMainnet verifies that chain detection is not hardcoded to
// mainnet — it must correctly read whatever chain name is stored in the database.
func TestGetChainNameFromChainData_NonMainnet(t *testing.T) {
	ctx := context.Background()
	logger := log.New()
	chainDataDir := filepath.Join(t.TempDir(), "chaindata")

	db, err := mdbx.New(dbcfg.ChainDB, logger).
		Path(chainDataDir).
		WithTableCfg(ChaindataSchemaForGenesis).
		Open(ctx)
	require.NoError(t, err)

	writeChainMetadata(t, ctx, db, "sepolia", 11155111)
	db.Close()

	result, err := getChainNameFromChainData(ctx, logger, chainDataDir)
	require.NoError(t, err)
	require.True(t, result.Ok)
	require.Equal(t, "sepolia", result.Value)
}

// TestGetChainNameFromChainData_EmptyDB verifies behaviour when the database exists but
// contains no chain metadata (no genesis hash, no config). This represents a freshly
// created but never-initialised datadir.
func TestGetChainNameFromChainData_EmptyDB(t *testing.T) {
	ctx := context.Background()
	logger := log.New()
	chainDataDir := filepath.Join(t.TempDir(), "chaindata")

	db, err := mdbx.New(dbcfg.ChainDB, logger).
		Path(chainDataDir).
		WithTableCfg(ChaindataSchemaForGenesis).
		Open(ctx)
	require.NoError(t, err)
	db.Close()

	// No chain metadata written — the function should return Ok=false with no error.
	result, err := getChainNameFromChainData(ctx, logger, chainDataDir)
	require.NoError(t, err)
	require.False(t, result.Ok, "empty DB should not yield a chain name")
}

// TestGetChainNameFromChainData_NonExistentDir verifies graceful handling when the
// chaindata directory does not exist.
func TestGetChainNameFromChainData_NonExistentDir(t *testing.T) {
	ctx := context.Background()
	logger := log.New()
	chainDataDir := filepath.Join(t.TempDir(), "nonexistent", "chaindata")

	result, err := getChainNameFromChainData(ctx, logger, chainDataDir)
	require.Error(t, err)
	require.False(t, result.Ok)
}

func TestResetKeepLocalSnapshotsFlag(t *testing.T) {
	for _, tc := range []struct {
		args    []string
		keep    bool
		wantErr bool
	}{
		{args: nil, keep: false},
		{args: []string{"--keep-local-snapshots"}, keep: true},
		{args: []string{"--local=false"}, keep: true},
		{args: []string{"--local"}, keep: false},
		{args: []string{"-l=false"}, keep: true},
		{args: []string{"--local=false", "--keep-local-snapshots"}, wantErr: true},
	} {
		local, keepFlag := removeLocalFlag, keepLocalSnapshotsFlag
		var keep bool
		var err error
		cmd := &cli.Command{
			Name:  "reset",
			Flags: []cli.Flag{&local, &keepFlag},
			Action: func(_ context.Context, cmd *cli.Command) error {
				keep, err = keepLocalSnapshots(cmd)
				return nil
			},
		}
		require.NoError(t, cmd.Run(context.Background(), append([]string{"reset"}, tc.args...)), "%v", tc.args)
		if tc.wantErr {
			require.Error(t, err, "%v", tc.args)
			continue
		}
		require.NoError(t, err, "%v", tc.args)
		require.Equal(t, tc.keep, keep, "%v", tc.args)
	}
}

func newTestResetCommand() *cli.Command {
	dataDir, chainFlag, dryRun, keepLocal, local, mixed, preverified := utils.DataDirFlag, utils.ChainFlag, dryRunFlag, keepLocalSnapshotsFlag, removeLocalFlag, allowMixedStateFlag, PreverifiedFlag
	caplin, caplinBlobs := resetCaplinFlag, resetCaplinBlobsFlag
	return &cli.Command{
		Name:   "reset",
		Flags:  []cli.Flag{&dataDir, &chainFlag, &dryRun, &keepLocal, &local, &mixed, &preverified, &caplin, &caplinBlobs},
		Action: resetCliAction,
	}
}

func TestResetOnLegacyDatadirLoadsTheDefaultTrie(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Cleanup(statecfg.SetCommitmentV3(statecfg.DefaultCommitmentV3))
		t.Setenv(snapcfg.RemotePreverifiedEnvKey, "")
		dirs := datadir.New(t.TempDir())
		require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, "v2.0-commitment.0-1.kv"), nil, 0o644))
		require.NoError(t, os.WriteFile(dirs.PreverifiedPath(), []byte("'domain/v2.0-commitment.0-1.kv' = '0000000000000000000000000000000000000000'\n"), 0o644))

		require.NoError(t, newTestResetCommand().Run(t.Context(), []string{"reset", "--datadir", dirs.DataDir, "--chain", "mainnet", "--dry-run", "--preverified", "local"}))
		require.Equal(t, statecfg.DefaultCommitmentV3, statecfg.ExperimentalCommitmentV3, "reset is the way off the legacy trie, so the legacy files must not select the manifest")
	})
}

func TestResetKeepsMarkerWithRetainedBeaconSegment(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(statecfg.DefaultCommitmentV3))
	t.Setenv(snapcfg.RemotePreverifiedEnvKey, "")
	const name = "v1.1-000000-000100-beaconblocks.seg"
	for _, tc := range []struct {
		title    string
		marked   bool
		args     []string
		segment  bool
		markerAt bool
	}{
		{title: "no marker", segment: true},
		{title: "default", marked: true},
		{title: "keep local", marked: true, args: []string{"--keep-local-snapshots"}, segment: true, markerAt: true},
		{title: "caplin", marked: true, args: []string{"--caplin"}},
		{title: "caplin keep local", marked: true, args: []string{"--caplin", "--keep-local-snapshots"}, segment: true, markerAt: true},
	} {
		t.Run(tc.title, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			require.NoError(t, os.WriteFile(dirs.PreverifiedPath(), []byte("'"+name+"' = '1212121212121212121212121212121212121212'\n"), 0o600))
			marker := filepath.Join(dirs.Snap, snaptype.PrivateMarkerName)
			segment := filepath.Join(dirs.Snap, name)
			require.NoError(t, os.WriteFile(segment, []byte("local build"), 0o600))
			if tc.marked {
				require.NoError(t, os.WriteFile(marker, []byte("private\n"), 0o600))
			}

			require.NoError(t, newTestResetCommand().Run(t.Context(), append([]string{"reset", "--datadir", dirs.DataDir, "--chain", "mainnet", "--preverified", "local"}, tc.args...)))

			_, segmentErr := os.Stat(segment)
			_, markerErr := os.Stat(marker)
			if tc.marked && segmentErr == nil {
				require.NoError(t, markerErr, "reset kept private data under its published name without the marker")
			}
			require.Equal(t, tc.segment, segmentErr == nil, "segment kept")
			require.Equal(t, tc.markerAt, markerErr == nil, "marker kept")
		})
	}
}

func newResetTestDirs(t *testing.T) datadir.Dirs {
	t.Helper()
	t.Cleanup(statecfg.SetCommitmentV3(statecfg.DefaultCommitmentV3))
	t.Setenv(snapcfg.RemotePreverifiedEnvKey, "")
	return datadir.New(t.TempDir())
}

func runTestReset(t *testing.T, dirs datadir.Dirs, args ...string) string {
	t.Helper()
	logs, err := runTestResetErr(t, dirs, args...)
	require.NoError(t, err)
	return logs
}

func runTestResetErr(t *testing.T, dirs datadir.Dirs, args ...string) (string, error) {
	t.Helper()
	require.NoError(t, os.WriteFile(dirs.PreverifiedPath(), []byte("'v1.1-000000-000100-beaconblocks.seg' = '1212121212121212121212121212121212121212'\n"), 0o600))
	var logs bytes.Buffer
	unescaped := log.FormatFunc(func(r *log.Record) []byte { return []byte(fmt.Sprintln(append([]any{r.Msg}, r.Ctx...)...)) })
	oldHandler := log.Root().GetHandler()
	log.Root().SetHandler(log.SyncHandler(log.StreamHandler(&logs, unescaped)))
	defer log.Root().SetHandler(oldHandler)
	err := newTestResetCommand().Run(t.Context(), append([]string{"reset", "--datadir", dirs.DataDir, "--chain", "mainnet", "--preverified", "local"}, args...))
	return logs.String(), err
}

func caplinStores(dirs datadir.Dirs) []string {
	return []string{dirs.CaplinIndexing, dirs.CaplinBlobs, dirs.CaplinColumnData, dirs.CaplinLatest, dirs.CaplinHistory}
}

const (
	staleStoresWarning = "Caplin stores left in place and may no longer match the node's files. Use --caplin to reset Caplin. Add --caplin-blobs to remove blob sidecars and data columns."
	keptSidecars       = "Keeping caplin/blobs and caplin/column. Caplin needs the block index to serve these files. Add --caplin-blobs to remove both stores."
	blobHistoryWarning = "Peers need not serve blob sidecars and data columns older than the network's serving window; after the reset the older ones may come back only from a blob snapshot file or an archive endpoint"
)

func newResetDatadirWithCaplin(t *testing.T) (datadir.Dirs, []string) {
	t.Helper()
	dirs := newResetTestDirs(t)
	files := []string{filepath.Join(dirs.SnapDomain, "v2.0-accounts.0-1.kv")}
	for _, store := range append(caplinStores(dirs), dirs.CaplinGenesis, dirs.Chaindata) {
		files = append(files, filepath.Join(store, "data"))
	}
	for _, file := range files {
		require.NoError(t, os.WriteFile(file, []byte("data"), 0o600))
	}
	return dirs, files
}

func TestResetCaplinRetention(t *testing.T) {
	want := clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Distance: 2_000_000}}
	for _, tc := range []struct {
		name    string
		args    []string
		pending bool
		ran     bool
		drop    bool
		alias   bool
	}{
		{name: "plain", ran: true},
		{name: "dry run", args: []string{"--caplin", "--dry-run"}, ran: true},
		{name: "stored", args: []string{"--caplin"}},
		{name: "linked index", args: []string{"--caplin"}, alias: true},
		{name: "pending", args: []string{"--caplin"}, pending: true},
		{name: "drop sidecars", args: []string{"--caplin-blobs"}, drop: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := newResetTestDirs(t)
			require.NoError(t, os.WriteFile(filepath.Join(dirs.CaplinColumnData, "data"), []byte("data"), 0o600))
			if tc.alias {
				require.NoError(t, os.Symlink(dirs.CaplinIndexing, filepath.Join(dirs.CaplinLatest, "index")))
			}
			db, err := caplin1.OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
			require.NoError(t, err)
			err = db.Update(t.Context(), func(tx kv.RwTx) error {
				if err := beacon_indicies.WriteHighestFinalized(tx, 100); err != nil {
					return err
				}
				if tc.pending {
					return beacon_indicies.WriteCaplinRetentionPending(tx, want)
				}
				return beacon_indicies.WriteCaplinRetention(tx, want)
			})
			db.Close()
			require.NoError(t, err)
			runTestReset(t, dirs, tc.args...)
			if tc.drop {
				require.NoFileExists(t, filepath.Join(dirs.CaplinIndexing, "mdbx.dat"))
				require.NoFileExists(t, filepath.Join(dirs.CaplinColumnData, "data"))
				return
			}
			require.FileExists(t, filepath.Join(dirs.CaplinColumnData, "data"))
			db, err = caplin1.OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
			require.NoError(t, err)
			err = db.View(t.Context(), func(tx kv.Tx) error {
				ran, err := tx.Has(kv.HighestFinalized, kv.HighestFinalizedKey)
				require.NoError(t, err)
				require.Equal(t, tc.ran, ran)
				pending, err := beacon_indicies.ReadCaplinRetentionPending(tx)
				require.NoError(t, err)
				require.Equal(t, tc.pending, pending != nil)
				return nil
			})
			db.Close()
			require.NoError(t, err)
			var config clparams.CaplinConfig
			beacon := &clparams.MainnetBeaconConfig
			_, err = caplin1.ResolveCaplinRetention(t.Context(), dirs, "mainnet", &config, beacon, false, log.New())
			require.NoError(t, err)
			require.EqualValues(t, 14_000_000, config.ColumnRetentionFloor(beacon, 16_000_000))
			require.Equal(t, want, config.Retention)
		})
	}
}

func TestResetCaplinKeepsRunHistory(t *testing.T) {
	limit := clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Distance: 2_000_000}}
	minimal := clparams.CaplinRetention{}
	for _, tc := range []struct {
		name   string
		stored *clparams.CaplinRetention
		ran    bool
	}{
		{"deprecated blocks archive", &limit, true},
		{"minimal", &minimal, true},
		{"older datadir", nil, true},
		{"before first run", &minimal, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := newResetTestDirs(t)
			db, err := caplin1.OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
			require.NoError(t, err)
			err = db.Update(t.Context(), func(tx kv.RwTx) error {
				if tc.ran {
					if err := beacon_indicies.WriteHighestFinalized(tx, 0); err != nil {
						return err
					}
				}
				if tc.stored != nil {
					return beacon_indicies.WriteCaplinRetention(tx, *tc.stored)
				}
				return nil
			})
			db.Close()
			require.NoError(t, err)
			runTestReset(t, dirs, "--caplin")
			runTestReset(t, dirs, "--caplin")
			cfg := clparams.CaplinConfig{Retention: clparams.CaplinRetention{Blocks: true}}
			beacon := &clparams.MainnetBeaconConfig
			_, err = caplin1.ResolveCaplinRetention(t.Context(), dirs, "mainnet", &cfg, beacon, false, log.New())
			switch {
			case tc.stored == nil:
				require.NoError(t, err)
				require.False(t, cfg.RetentionStored)
			case !tc.ran:
				require.NoError(t, err)
				require.True(t, cfg.Retention.Blocks)
			case *tc.stored == minimal:
				require.ErrorContains(t, err, "cannot change Caplin retention")
			default:
				require.NoError(t, err)
				require.EqualValues(t, 14_000_000, cfg.ColumnRetentionFloor(beacon, 16_000_000))
				require.Equal(t, limit, cfg.Retention)
			}
		})
	}
}

func TestResetCaplinAfterUncleanStop(t *testing.T) {
	const env = "ERIGON_TEST_RESET_CAPLIN_INDEX"
	want := clparams.CaplinRetention{Blocks: true}
	if index := os.Getenv(env); index != "" {
		db, err := mdbx.New(dbcfg.CaplinDB, log.New()).Path(index).SafeNoSync().PollerSyncPeriod(time.Hour).Open(t.Context())
		require.NoError(t, err)
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return beacon_indicies.WriteCaplinRetention(tx, want)
		}))
		self, err := os.FindProcess(os.Getpid())
		require.NoError(t, err)
		fmt.Println("retention committed")
		require.NoError(t, self.Kill())
		return
	}
	dirs := newResetTestDirs(t)
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), env+"="+dirs.CaplinIndexing)
	out, err := cmd.CombinedOutput()
	require.Error(t, err)
	require.Contains(t, string(out), "retention committed")
	runTestReset(t, dirs, "--caplin")
	var cfg clparams.CaplinConfig
	_, err = caplin1.ResolveCaplinRetention(t.Context(), dirs, "mainnet", &cfg, &clparams.MainnetBeaconConfig, false, log.New())
	require.NoError(t, err)
	require.Equal(t, want, cfg.Retention)
}

func TestResetCaplinRefusesSharedData(t *testing.T) {
	dirs := newResetTestDirs(t)
	db, err := caplin1.OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
	require.NoError(t, err)
	db.Close()
	data := filepath.Join(dirs.CaplinIndexing, "mdbx.dat")
	require.NoError(t, os.Link(data, filepath.Join(dirs.DataDir, "other")))
	_, err = runTestResetErr(t, dirs, "--caplin")
	require.ErrorContains(t, err, "multiple hard links")
	require.FileExists(t, data)
}

func TestResetCaplinRefusesDamagedData(t *testing.T) {
	for _, contents := range []string{"", "broken"} {
		dirs := newResetTestDirs(t)
		data := filepath.Join(dirs.CaplinIndexing, "mdbx.dat")
		require.NoError(t, os.WriteFile(data, []byte(contents), 0o600))
		_, err := runTestResetErr(t, dirs, "--caplin")
		require.Error(t, err)
		info, err := os.Stat(data)
		require.NoError(t, err)
		require.EqualValues(t, len(contents), info.Size())
		got, err := os.ReadFile(data)
		require.NoError(t, err)
		require.Equal(t, contents, string(got))
	}
}

func TestResetCaplinRefusesSharedLock(t *testing.T) {
	dirs := newResetTestDirs(t)
	db, err := caplin1.OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
	require.NoError(t, err)
	db.Close()
	lock := filepath.Join(dirs.CaplinIndexing, "mdbx.lck")
	require.NoError(t, dir.RemoveFile(lock))
	other := filepath.Join(dirs.DataDir, "other")
	require.NoError(t, os.WriteFile(other, []byte("keep"), 0o600))
	require.NoError(t, os.Link(other, lock))
	_, err = runTestResetErr(t, dirs, "--caplin")
	data, readErr := os.ReadFile(other)
	require.NoError(t, readErr)
	require.Equal(t, "keep", string(data))
	require.ErrorContains(t, err, lock)
}

func TestResetCaplinRefusesUnreadableRetention(t *testing.T) {
	dirs, files := newResetDatadirWithCaplin(t)
	db, err := caplin1.OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
	require.NoError(t, err)
	err = db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.DatabaseInfo, []byte("CaplinRetention"), []byte("null"))
	})
	db.Close()
	require.NoError(t, err)
	_, err = runTestResetErr(t, dirs, "--caplin")
	require.ErrorContains(t, err, "stored Caplin retention is null")
	require.ErrorContains(t, err, "backup")
	require.ErrorContains(t, err, "--caplin-blobs")
	for _, file := range files {
		require.FileExists(t, file)
	}
	runTestReset(t, dirs, "--caplin-blobs")
	require.NoFileExists(t, filepath.Join(dirs.CaplinIndexing, "mdbx.dat"))
}

func TestResetCaplinKeepsSidecars(t *testing.T) {
	dirs, _ := newResetDatadirWithCaplin(t)
	logs := runTestReset(t, dirs, "--caplin")

	for _, store := range []string{dirs.CaplinBlobs, dirs.CaplinColumnData, dirs.CaplinGenesis} {
		require.FileExists(t, filepath.Join(store, "data"))
	}
	for _, store := range []string{dirs.CaplinIndexing, dirs.CaplinLatest, dirs.CaplinHistory} {
		require.NoFileExists(t, filepath.Join(store, "data"))
	}
	require.Equal(t, 1, strings.Count(logs, keptSidecars))
	require.NotContains(t, logs, blobHistoryWarning)
}

func TestResetCaplinDryRun(t *testing.T) {
	dirs, files := newResetDatadirWithCaplin(t)
	for _, tc := range []struct {
		name    string
		args    []string
		removed []string
	}{
		{name: "plain"},
		{name: "caplin", args: []string{"--caplin"}, removed: []string{dirs.CaplinIndexing, dirs.CaplinLatest, dirs.CaplinHistory}},
		{name: "all", args: []string{"--caplin", "--caplin-blobs"}, removed: caplinStores(dirs)},
		{name: "blobs", args: []string{"--caplin-blobs"}, removed: caplinStores(dirs)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := runTestReset(t, dirs, append(tc.args, "--dry-run")...)
			for _, file := range files {
				require.FileExists(t, file)
			}
			require.FileExists(t, dirs.PreverifiedPath())
			require.Equal(t, len(tc.removed), strings.Count(logs, "Removing Caplin dir"), "%s", logs)
			for _, store := range tc.removed {
				require.Contains(t, logs, "Removing Caplin dir path "+store)
			}
		})
	}
}

func TestResetCaplinRemovesDatabaseAndHotStores(t *testing.T) {
	dirs := newResetTestDirs(t)
	otherDisk := t.TempDir()
	require.NoError(t, dir.RemoveFile(dirs.CaplinColumnData))
	require.NoError(t, os.Symlink(otherDisk, dirs.CaplinColumnData))
	removed := []string{
		filepath.Join(dirs.CaplinIndexing, "mdbx.dat"),
		filepath.Join(dirs.CaplinIndexing, "beacon_indicies", "mdbx.dat"),
		filepath.Join(dirs.CaplinBlobs, "chaindata", "mdbx.dat"),
		filepath.Join(dirs.CaplinBlobs, "1", "blob"),
		filepath.Join(otherDisk, "1", "column"),
		filepath.Join(dirs.CaplinLatest, "latest.ssz_snappy"),
		filepath.Join(dirs.CaplinHistory, "mdbx.dat"),
	}
	kept := []string{
		filepath.Join(dirs.CaplinGenesis, "genesis.ssz_snappy"),
		filepath.Join(dirs.DataDir, "caplin-nodekey"),
		filepath.Join(dirs.DataDir, "caplin", "unknown-to-reset"),
	}
	for _, path := range slices.Concat(removed, kept) {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
		require.NoError(t, os.WriteFile(path, []byte("data"), 0o600))
	}
	requireFiles := func(paths []string) {
		t.Helper()
		for _, path := range paths {
			require.FileExists(t, path)
		}
	}

	logs := runTestReset(t, dirs, "--caplin", "--caplin-blobs", "--dry-run")
	requireFiles(slices.Concat(removed, kept))
	for _, store := range caplinStores(dirs) {
		require.Contains(t, logs, store, "dry run must list the store")
	}
	require.NotContains(t, logs, dirs.CaplinGenesis)
	require.NotContains(t, logs, staleStoresWarning)
	require.Equal(t, 1, strings.Count(logs, blobHistoryWarning), "dry run")

	logs = runTestReset(t, dirs)
	requireFiles(slices.Concat(removed, kept))
	require.Equal(t, 1, strings.Count(logs, staleStoresWarning))
	for _, store := range caplinStores(dirs) {
		require.Contains(t, logs, store, "the warning must name the store")
	}
	require.NotContains(t, logs, dirs.CaplinGenesis)
	require.NotContains(t, logs, blobHistoryWarning)

	logs = runTestReset(t, dirs, "--caplin", "--caplin-blobs")
	require.NotContains(t, logs, staleStoresWarning)
	require.Equal(t, 1, strings.Count(logs, blobHistoryWarning), "real run")
	for _, path := range removed {
		require.NoFileExists(t, path)
	}
	requireFiles(kept)
	require.NotContains(t, runTestReset(t, dirs), staleStoresWarning)
	link, err := os.Lstat(dirs.CaplinColumnData)
	require.NoError(t, err)
	require.NotZero(t, link.Mode()&os.ModeSymlink, "a store linked to another disk keeps its link")

	runTestReset(t, dirs, "--caplin", "--caplin-blobs")
	requireFiles(kept)
}

func TestResetCaplinWithoutCaplinDataDoesNothing(t *testing.T) {
	dirs := newResetTestDirs(t)

	logs := runTestReset(t, dirs, "--caplin")

	require.Contains(t, logs, "No Caplin database or hot stores")
	require.NotContains(t, logs, keptSidecars)
	require.NotContains(t, logs, blobHistoryWarning)
	for _, store := range caplinStores(dirs) {
		require.DirExists(t, store)
		require.NotContains(t, logs, store)
	}
	require.NotContains(t, runTestReset(t, dirs), staleStoresWarning)
}

func TestResetCaplinWarnsAboutBlobHistory(t *testing.T) {
	dirs := newResetTestDirs(t)

	for _, tc := range []struct {
		store string
		warns int
	}{
		{store: dirs.CaplinIndexing},
		{store: dirs.CaplinBlobs, warns: 1},
		{store: dirs.CaplinColumnData, warns: 1},
		{store: dirs.CaplinLatest},
		{store: dirs.CaplinHistory},
	} {
		require.NoError(t, os.MkdirAll(tc.store, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(tc.store, "data"), []byte("data"), 0o600))

		logs := runTestReset(t, dirs, "--caplin", "--dry-run")
		require.Equal(t, tc.warns, strings.Count(logs, keptSidecars), tc.store)
		require.NotContains(t, logs, blobHistoryWarning)

		logs = runTestReset(t, dirs, "--caplin", "--caplin-blobs")
		require.Equal(t, tc.warns, strings.Count(logs, blobHistoryWarning), tc.store)
		require.NotContains(t, logs, keptSidecars)
	}
}

func TestResetWithoutCaplinFlagSurvivesUnreadableStore(t *testing.T) {
	dirs := newResetTestDirs(t)
	require.NoError(t, dir.RemoveFile(dirs.CaplinLatest))
	require.NoError(t, os.WriteFile(dirs.CaplinLatest, []byte("not a directory"), 0o600))

	runTestReset(t, dirs)

	require.FileExists(t, dirs.CaplinLatest)
}

func TestResetCaplinRefusesUnreadableStoreBeforeRemoving(t *testing.T) {
	dirs := newResetTestDirs(t)
	snapshots := []string{
		filepath.Join(dirs.Snap, "v1.1-000100-000200-beaconblocks.seg"),
		filepath.Join(dirs.SnapDomain, "v2.0-accounts.0-1.kv"),
	}
	for _, path := range snapshots {
		require.NoError(t, os.WriteFile(path, []byte("local build"), 0o600))
	}

	for _, store := range caplinStores(dirs) {
		require.NoError(t, dir.RemoveFile(store))
		require.NoError(t, os.WriteFile(store, []byte("not a directory"), 0o600))

		_, err := runTestResetErr(t, dirs, "--caplin", "--caplin-blobs")

		require.ErrorContains(t, err, store)
		for _, path := range snapshots {
			require.FileExists(t, path)
		}
		require.NoError(t, dir.RemoveFile(store))
	}
}

func TestResetCaplinRefusesStoreLinkWithoutTarget(t *testing.T) {
	dirs := newResetTestDirs(t)
	require.NoError(t, dir.RemoveFile(dirs.CaplinBlobs))
	require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "dangling"), dirs.CaplinBlobs))
	snapshot := filepath.Join(dirs.SnapDomain, "v2.0-accounts.0-1.kv")
	require.NoError(t, os.WriteFile(snapshot, []byte("local build"), 0o600))

	_, err := runTestResetErr(t, dirs, "--caplin", "--caplin-blobs")

	require.ErrorContains(t, err, dirs.CaplinBlobs)
	require.FileExists(t, snapshot)
}

func TestResetCaplinIgnoresDanglingLinksInKeptStores(t *testing.T) {
	dirs, _ := newResetDatadirWithCaplin(t)
	require.NoError(t, dir.RemoveAll(dirs.CaplinBlobs))
	require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "dangling"), dirs.CaplinBlobs))
	require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "dangling"), filepath.Join(dirs.CaplinColumnData, "link")))

	logs := runTestReset(t, dirs, "--caplin")

	require.Contains(t, logs, "Could not check Caplin stores")
	require.NoFileExists(t, filepath.Join(dirs.CaplinLatest, "data"))
	require.FileExists(t, filepath.Join(dirs.CaplinColumnData, "data"))
	_, err := os.Lstat(dirs.CaplinBlobs)
	require.NoError(t, err)
}

func TestResetCaplinRefusesDanglingLinkInsideStore(t *testing.T) {
	dirs, files := newResetDatadirWithCaplin(t)
	link := filepath.Join(dirs.CaplinLatest, "link")
	require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "dangling"), link))

	_, err := runTestResetErr(t, dirs, "--caplin", "--dry-run")
	require.ErrorContains(t, err, link)
	_, err = runTestResetErr(t, dirs, "--caplin")

	require.ErrorContains(t, err, link)
	for _, file := range files {
		require.FileExists(t, file)
	}
}

func TestResetCaplinRefusesParentLinkWithoutTarget(t *testing.T) {
	dirs := newResetTestDirs(t)
	caplin := filepath.Dir(dirs.CaplinIndexing)
	require.NoError(t, dir.RemoveAll(caplin))
	require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "dangling"), caplin))
	snapshot := filepath.Join(dirs.SnapDomain, "v2.0-accounts.0-1.kv")
	require.NoError(t, os.WriteFile(snapshot, []byte("local build"), 0o600))

	_, err := runTestResetErr(t, dirs, "--caplin")

	require.ErrorContains(t, err, caplin)
	require.FileExists(t, snapshot)
}
