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
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/hexutil"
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
	"github.com/erigontech/erigon/execution/chain/spec"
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

	db, err := mdbx.New(dbcfg.ChainDB, logger).
		Path(chainDataDir).
		WithTableCfg(ChaindataSchemaForGenesis).
		Open(ctx)
	require.NoError(t, err)

	writeChainMetadata(t, ctx, db, "mainnet", 1)
	db.Close()

	result, err := readChainIdentity(ctx, logger, chainDataDir, "")
	require.NoError(t, err, "should not fail on a DB with only metadata tables")
	require.NotEqual(t, common.Hash{}, result.Hash, "chain name should be detected")
	require.Equal(t, "mainnet", result.Name)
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

	result, err := readChainIdentity(ctx, logger, chainDataDir, "")
	require.NoError(t, err, "should not fail on a current-schema DB")
	require.NotEqual(t, common.Hash{}, result.Hash)
	require.Equal(t, "mainnet", result.Name)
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

	result, err := readChainIdentity(ctx, logger, chainDataDir, "")
	require.NoError(t, err)
	require.NotEqual(t, common.Hash{}, result.Hash)
	require.Equal(t, "sepolia", result.Name)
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
	result, err := readChainIdentity(ctx, logger, chainDataDir, "")
	require.NoError(t, err)
	require.Equal(t, common.Hash{}, result.Hash, "empty DB should not yield a chain name")
}

// TestGetChainNameFromChainData_NonExistentDir verifies graceful handling when the
// chaindata directory does not exist.
func TestGetChainNameFromChainData_NonExistentDir(t *testing.T) {
	ctx := context.Background()
	logger := log.New()
	chainDataDir := filepath.Join(t.TempDir(), "nonexistent", "chaindata")

	result, err := readChainIdentity(ctx, logger, chainDataDir, "")
	require.Error(t, err)
	require.Equal(t, common.Hash{}, result.Hash)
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
	return &cli.Command{
		Name:   "reset",
		Flags:  []cli.Flag{&dataDir, &chainFlag, &dryRun, &keepLocal, &local, &mixed, &preverified},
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

const (
	resetManifest = "'salt-blocks.txt' = 'dadadadadadadadadadadadadadadadadadadada'\n"
	localHeaders  = "v1.1-000000-000100-headers.seg"
)

func resetCase(t *testing.T, name string, check func(*testing.T, datadir.Dirs)) {
	t.Helper()
	if testing.Short() {
		t.Skip("long-running test")
	}
	t.Run(name, func(t *testing.T) {
		const child = "ERIGON_RESET_TEST_CASE"
		if os.Getenv(child) != t.Name() {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+strings.ReplaceAll(t.Name(), "/", "$/^")+"$")
			cmd.Env = append(os.Environ(), child+"="+t.Name(), "TMPDIR="+t.TempDir())
			out, err := cmd.CombinedOutput()
			require.NoError(t, err, "%s", out)
			return
		}
		dirs := datadir.Open(t.TempDir())
		require.NoError(t, os.Mkdir(dirs.Snap, 0o700))
		for path, contents := range map[string]string{
			dirs.PreverifiedPath():                      resetManifest,
			filepath.Join(dirs.Snap, "salt-blocks.txt"): "salt",
			filepath.Join(dirs.Snap, localHeaders):      "local headers",
		} {
			require.NoError(t, os.WriteFile(path, []byte(contents), 0o600))
		}
		check(t, dirs)
	})
}

func writeResetDB(t *testing.T, dirs datadir.Dirs, write func(kv.RwTx) error) {
	t.Helper()
	db, err := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).WithTableCfg(ChaindataSchemaForGenesis).Open(t.Context())
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.Update(t.Context(), write))
	addResetSentinel(t, dirs)
}

func writeResetIdentity(t *testing.T, dirs datadir.Dirs, name string, hash common.Hash) {
	t.Helper()
	cfg := &chain.Config{ChainName: name, ChainID: uint256.NewInt(12345)}
	if spec, err := chainspec.ChainSpecByName(name); err == nil {
		cfg.ChainID = spec.Config.ChainID
	}
	writeResetConfig(t, dirs, hash, cfg)
}

func writeResetConfig(t *testing.T, dirs datadir.Dirs, hash common.Hash, cfg *chain.Config) {
	t.Helper()
	writeResetDB(t, dirs, func(tx kv.RwTx) error {
		if err := rawdb.WriteCanonicalHash(tx, hash, 0); err != nil {
			return err
		}
		return rawdb.WriteChainConfig(tx, hash, cfg)
	})
}

func runSnapshotsReset(t *testing.T, dirs datadir.Dirs, chainFlag string) error {
	t.Helper()
	t.Setenv(snapcfg.RemotePreverifiedEnvKey, "")
	args := []string{"--log.dir.disable"}
	if chainFlag != "" {
		args = append(args, "--chain="+chainFlag)
	}
	args = append(args, "snapshots", "reset", "--datadir", dirs.DataDir, "--preverified", "local")
	return runErigonCommand(args...)
}

func requireResetFile(t *testing.T, path, want string) {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, want, string(data), "%s", path)
}

func requireNoReset(t *testing.T, dirs datadir.Dirs, hasDB bool) {
	t.Helper()
	require.Empty(t, os.Getenv(snapcfg.RemotePreverifiedEnvKey), "reset entered the local manifest loader")
	requireResetFile(t, dirs.PreverifiedPath(), resetManifest)
	requireResetFile(t, filepath.Join(dirs.Snap, localHeaders), "local headers")
	requireResetFile(t, filepath.Join(dirs.Snap, "salt-blocks.txt"), "salt")
	if hasDB {
		require.FileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
		requireResetFile(t, filepath.Join(dirs.Chaindata, "reset-sentinel"), "chain data")
	} else {
		require.NoDirExists(t, dirs.Chaindata)
	}
}

func addResetSentinel(t *testing.T, dirs datadir.Dirs) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Chaindata, "reset-sentinel"), []byte("chain data"), 0o600))
}

func requireResetByChain(t *testing.T, dirs datadir.Dirs, chainFlag, wantChain string) {
	t.Helper()
	err := runSnapshotsReset(t, dirs, chainFlag)
	require.NoError(t, err)
	require.Equal(t, dirs.PreverifiedPath(), os.Getenv(snapcfg.RemotePreverifiedEnvKey))
	require.Equal(t, resetManifest, string(snapcfg.GetToml(wantChain)), "manifest for %s", wantChain)
	requireResetFile(t, filepath.Join(dirs.Snap, "salt-blocks.txt"), "salt")
	require.NoFileExists(t, filepath.Join(dirs.Snap, localHeaders))
	require.NoFileExists(t, dirs.PreverifiedPath())
	require.NoDirExists(t, dirs.Chaindata)
}

func requireWrongResetChain(t *testing.T, dirs datadir.Dirs, stored, flag chainspec.Spec) {
	t.Helper()
	writeResetIdentity(t, dirs, stored.Name, stored.GenesisHash)

	err := runSnapshotsReset(t, dirs, flag.Name)
	require.Errorf(t, err, "expected wrong-chain error, got %v", err)
	message := strings.ToLower(strings.ReplaceAll(err.Error(), dirs.DataDir, ""))
	require.Contains(t, message, stored.Name)
	require.Contains(t, message, flag.Name)
	requireNoReset(t, dirs, true)
}

func TestResetRejectsDifferentChain(t *testing.T) {
	for _, pair := range [][2]chainspec.Spec{{chainspec.Sepolia, chainspec.Mainnet}, {chainspec.Hoodi, chainspec.Sepolia}} {
		resetCase(t, pair[0].Name, func(t *testing.T, dirs datadir.Dirs) {
			requireWrongResetChain(t, dirs, pair[0], pair[1])
		})
	}
}

func TestResetDistinguishesChainsWithSharedGenesis(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	require.Equal(t, chainspec.Mainnet.GenesisHash, chainspec.Bloatnet.GenesisHash)
	for _, pair := range [][2]chainspec.Spec{{chainspec.Bloatnet, chainspec.Mainnet}, {chainspec.Mainnet, chainspec.Bloatnet}} {
		resetCase(t, pair[0].Name, func(t *testing.T, dirs datadir.Dirs) {
			requireWrongResetChain(t, dirs, pair[0], pair[1])
		})
	}
}

func TestResetRejectsCustomGenesis(t *testing.T) {
	for _, tc := range []struct {
		name, stored, flag string
		hash               common.Hash
	}{
		{"private", "private", "mainnet", common.HexToHash("0xfade")},
		{"claimed_mainnet", "mainnet", "mainnet", common.HexToHash("0xbeef")},
		{"wrong_stored_name", "mainnet", "mainnet", chainspec.Sepolia.GenesisHash},
		{"flag_matches_hash_only", "mainnet", "sepolia", chainspec.Sepolia.GenesisHash},
		{"wrong_name_implicit", "sepolia", "", chainspec.Mainnet.GenesisHash},
		{"dev", "dev", "dev", chainspec.Mainnet.GenesisHash},
		{"missing_config", "", "mainnet", chainspec.Mainnet.GenesisHash},
	} {
		resetCase(t, tc.name, func(t *testing.T, dirs datadir.Dirs) {
			if tc.name == "missing_config" {
				writeResetDB(t, dirs, func(tx kv.RwTx) error { return rawdb.WriteCanonicalHash(tx, tc.hash, 0) })
			} else {
				writeResetIdentity(t, dirs, tc.stored, tc.hash)
			}

			err := runSnapshotsReset(t, dirs, tc.flag)
			require.Errorf(t, err, "expected custom genesis error, got %v", err)
			require.Regexp(t, "(?i)custom|genesis|unrecogni[sz]ed chain", strings.ReplaceAll(err.Error(), dirs.DataDir, ""))
			requireNoReset(t, dirs, true)
		})
	}
}

func TestResetUsesStoredChain(t *testing.T) {
	for _, spec := range []chainspec.Spec{chainspec.Sepolia, chainspec.Hoodi, chainspec.Bloatnet} {
		resetCase(t, spec.Name, func(t *testing.T, dirs datadir.Dirs) {
			writeResetIdentity(t, dirs, spec.Name, spec.GenesisHash)
			requireResetByChain(t, dirs, "", spec.Name)
		})
	}
}

func TestResetWithoutChainUsesStoredNameOnSharedGenesis(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	require.Equal(t, chainspec.Mainnet.GenesisHash, chainspec.Bloatnet.GenesisHash)
	for _, tc := range []struct {
		name   string
		public bool
	}{
		{"mainnet", true},
		{"bloatnet", true},
		{"private-shadow", false},
		{"sepolia", false},
		{"", false},
	} {
		resetCase(t, "stored_"+tc.name, func(t *testing.T, dirs datadir.Dirs) {
			writeResetIdentity(t, dirs, tc.name, chainspec.Mainnet.GenesisHash)
			if tc.public {
				requireResetByChain(t, dirs, "", tc.name)
			} else {
				err := runSnapshotsReset(t, dirs, "")
				require.Errorf(t, err, "reset accepted custom name %q", tc.name)
				require.Regexp(t, "(?i)custom|genesis|unrecogni[sz]ed chain", strings.ReplaceAll(err.Error(), dirs.DataDir, ""))
				requireNoReset(t, dirs, true)
			}
			for _, name := range []string{"mainnet", "bloatnet", "sepolia"} {
				if !tc.public || name != tc.name {
					require.Empty(t, snapcfg.GetToml(name), "unexpected reset manifest for %s", name)
				}
			}
		})
	}
}

func TestResetRejectsUnnamedShadowFork(t *testing.T) {
	resetCase(t, "mainnet", func(t *testing.T, dirs datadir.Dirs) {
		spec := chainspec.Mainnet
		cfg := spec.Config.Copy()
		cfg.ChainName = ""
		cfg.OsakaTime = common.NewUint64(*cfg.OsakaTime + 1)
		writeResetConfig(t, dirs, spec.GenesisHash, cfg)
		err := runSnapshotsReset(t, dirs, spec.Name)
		require.ErrorContains(t, err, "custom")
		requireNoReset(t, dirs, true)
	})
}

func TestResetAcceptsMatchingChain(t *testing.T) {
	for _, spec := range []chainspec.Spec{chainspec.Sepolia, chainspec.Mainnet, chainspec.Bloatnet} {
		resetCase(t, spec.Name, func(t *testing.T, dirs datadir.Dirs) {
			writeResetIdentity(t, dirs, spec.Name, spec.GenesisHash)
			requireResetByChain(t, dirs, spec.Name, spec.Name)
		})
	}
	resetCase(t, "empty_name", func(t *testing.T, dirs datadir.Dirs) {
		cfg := chainspec.Sepolia.Config.Copy()
		cfg.ChainName = ""
		writeResetConfig(t, dirs, chainspec.Sepolia.GenesisHash, cfg)
		requireResetByChain(t, dirs, "sepolia", "sepolia")
	})
}

func TestResetEmptyDatadirRequiresChain(t *testing.T) {
	for _, shape := range []string{"no_chaindata", "no_block_zero"} {
		for _, flag := range []string{"", "sepolia", "hoodi"} {
			resetCase(t, shape+"_"+flag, func(t *testing.T, dirs datadir.Dirs) {
				hasDB := shape == "no_block_zero"
				if hasDB {
					writeResetDB(t, dirs, func(kv.RwTx) error { return nil })
				}
				if flag != "" {
					requireResetByChain(t, dirs, flag, flag)
					return
				}
				err := runSnapshotsReset(t, dirs, "")
				require.Errorf(t, err, "expected missing chain flag error, got %v", err)
				require.Regexp(t, "(?i)--chain|chain flag", err.Error())
				requireNoReset(t, dirs, hasDB)
			})
		}
	}
}

func writeUnreadableResetDB(t *testing.T, dirs datadir.Dirs, badConfig bool) {
	t.Helper()
	if badConfig {
		hash := chainspec.Sepolia.GenesisHash
		writeResetDB(t, dirs, func(tx kv.RwTx) error {
			if err := rawdb.WriteCanonicalHash(tx, hash, 0); err != nil {
				return err
			}
			return tx.Put(kv.ConfigTable, hash[:], []byte("{"))
		})
	} else {
		require.NoError(t, os.Mkdir(dirs.Chaindata, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Chaindata, "mdbx.dat"), []byte(strings.Repeat("invalid MDBX", 4096)), 0o600))
		addResetSentinel(t, dirs)
	}
}

func TestResetExplainsUnreadableChaindata(t *testing.T) {
	for _, kind := range []string{"open", "read"} {
		for _, flag := range []string{"", "mainnet"} {
			resetCase(t, kind+"_"+flag, func(t *testing.T, dirs datadir.Dirs) {
				writeUnreadableResetDB(t, dirs, kind == "read")
				err := runSnapshotsReset(t, dirs, flag)
				require.Errorf(t, err, "expected chaindata recovery error, got %v", err)
				message := strings.ToLower(err.Error())
				require.Regexp(t, "remove|delet|rm -", message)
				require.Contains(t, message, "chaindata")
				require.Regexp(t, "run|retry|repeat|try again|invoke|restart|snapshots reset|then (use|pass|specify)", message)
				require.Contains(t, message, "--chain")
				requireNoReset(t, dirs, true)
			})
		}
	}
}

func TestResetLocksBeforeReadingChaindata(t *testing.T) {
	for _, flag := range []string{"", "mainnet"} {
		resetCase(t, "locked_"+flag, func(t *testing.T, dirs datadir.Dirs) {
			writeUnreadableResetDB(t, dirs, true)
			lockFile := filepath.Join(dirs.Chaindata, "mdbx.lck")
			require.NoError(t, dir.RemoveAll(lockFile))
			unlock, err := dirs.TryFlock()
			require.NoError(t, err)
			defer unlock()
			err = runSnapshotsReset(t, dirs, flag)
			require.ErrorIs(t, err, datadir.ErrDataDirLocked)
			require.NoFileExists(t, lockFile, "reset opened MDBX while the datadir lock was held")
			requireNoReset(t, dirs, true)
		})
	}
}

func TestResetRequiresPublishedSnapshots(t *testing.T) {
	for _, name := range []string{chainspec.Test.Name, "private-network"} {
		resetCase(t, name, func(t *testing.T, dirs datadir.Dirs) {
			hasDB := name == chainspec.Test.Name
			if hasDB {
				writeResetIdentity(t, dirs, name, chainspec.Test.GenesisHash)
			}
			t.Setenv(snapcfg.RemotePreverifiedEnvKey, "")
			require.NoError(t, snapcfg.LoadPreverified(t.Context(), "local", &dirs, name, ""))
			require.Equal(t, resetManifest, string(snapcfg.GetToml(name)))
			_, known := snapcfg.KnownCfg(name)
			require.True(t, known, "local manifest registered %s", name)

			err := runSnapshotsReset(t, dirs, name)
			require.Errorf(t, err, "expected unpublished snapshot source error, got %v", err)
			message := strings.ToLower(strings.ReplaceAll(err.Error(), dirs.DataDir, ""))
			require.Contains(t, message, name)
			require.Regexp(t, "snapshot|preverified|publish|source", message)
			requireNoReset(t, dirs, hasDB)
		})
	}
}

func TestResetRejectsMalformedBlockZeroHash(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value []byte
	}{
		{"truncated", []byte{0}},
		{"oversized", append([]byte{1}, chainspec.Sepolia.GenesisHash[:]...)},
	} {
		resetCase(t, tc.name, func(t *testing.T, dirs datadir.Dirs) {
			writeResetDB(t, dirs, func(tx kv.RwTx) error {
				if err := tx.Put(kv.HeaderCanonical, hexutil.EncodeTs(0), tc.value); err != nil {
					return err
				}
				return rawdb.WriteChainConfig(tx, chainspec.Sepolia.GenesisHash, chainspec.Sepolia.Config)
			})
			err := runSnapshotsReset(t, dirs, "sepolia")
			require.Error(t, err)
			requireNoDeleteAdvice(t, dirs, err)
			requireNoReset(t, dirs, true)
		})
	}
}

func TestResetRejectsDanglingDatabaseLink(t *testing.T) {
	for _, entry := range []string{"chaindata", "mdbx.dat"} {
		resetCase(t, entry, func(t *testing.T, dirs datadir.Dirs) {
			link := dirs.Chaindata
			if entry == "mdbx.dat" {
				require.NoError(t, os.Mkdir(dirs.Chaindata, 0o700))
				link = filepath.Join(dirs.Chaindata, entry)
			}
			require.NoError(t, os.Symlink(filepath.Join(dirs.DataDir, "offline-volume"), link))
			err := runSnapshotsReset(t, dirs, "mainnet")
			require.FileExists(t, filepath.Join(dirs.Snap, localHeaders))
			require.Error(t, err)
			require.Empty(t, os.Getenv(snapcfg.RemotePreverifiedEnvKey))
			_, err = os.Lstat(link)
			require.NoError(t, err)
		})
	}
}

func TestResetReturnsUnreadableCause(t *testing.T) {
	resetCase(t, "invalid_config", func(t *testing.T, dirs datadir.Dirs) {
		writeUnreadableResetDB(t, dirs, true)
		err := runErigonCommand("--log.dir.disable", "--log.console.verbosity=error", "--chain=mainnet",
			"snapshots", "reset", "--datadir", dirs.DataDir, "--preverified", "local")
		require.Error(t, err)
		require.Contains(t, strings.ReplaceAll(err.Error(), dirs.Chaindata, "chaindata"), "invalid chain config JSON")
	})
}

func TestResetUsesStoredSpecWithoutCanonicalGenesis(t *testing.T) {
	resetCase(t, "sepolia", func(t *testing.T, dirs datadir.Dirs) {
		writeResetDB(t, dirs, func(tx kv.RwTx) error {
			return rawdb.WriteGenesis(tx, chainspec.Sepolia.Genesis())
		})
		requireResetByChain(t, dirs, "", chainspec.Sepolia.Name)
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
