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

package eth

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	chainidentity "github.com/erigontech/erigon/execution/chain/identity"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/stagedsync/rawdbreset"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/nodecfg"
)

func testGenesis(chainID uint64, gasLimit uint64) *types.Genesis {
	return &types.Genesis{
		Config:   &chain.Config{ChainID: uint256.NewInt(chainID)},
		GasLimit: gasLimit,
	}
}

func setupGenesis(db kv.RwDB, config *ethconfig.Config, dirs datadir.Dirs, logger log.Logger, tracer *tracers.Tracer) (*chain.Config, *types.Block, error) {
	var chainConfig *chain.Config
	var genesisBlock *types.Block
	if err := db.Update(context.Background(), func(tx kv.RwTx) (err error) {
		identity, err := resolveChainIdentity(tx, config)
		if err != nil {
			return err
		}
		chainConfig, genesisBlock, err = setupGenesisTx(tx, config, identity.Name, dirs, logger)
		if err == nil {
			config.Snapshot.ChainName = identity.PublicName()
		}
		return err
	}); err != nil {
		return nil, nil, err
	}
	notifyBlockchainInit(tracer, chainConfig)
	return chainConfig, genesisBlock, nil
}

// startGenesis runs this start's genesis selection and write on the DB, as New does.
func startGenesis(t *testing.T, db kv.RwDB, config *ethconfig.Config) (*chain.Config, *types.Block, error) {
	t.Helper()
	return setupGenesis(db, config, datadir.New(t.TempDir()), log.New(), nil)
}

func TestGenesisSpecWithoutBlockZero(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	saved := testGenesis(1337, 30_000_000)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.WriteGenesis(tx, saved)
	}))
	candidate := testGenesis(1338, 31_000_000)
	cfg, first, err := startGenesis(t, db, &ethconfig.Config{Genesis: candidate})
	require.NoError(t, err)
	require.Equal(t, saved.Config.ChainID, cfg.ChainID)
	require.Equal(t, saved.GasLimit, first.GasLimit())

	restart := &ethconfig.Config{}
	_, second, err := startGenesis(t, db, restart)
	require.NoError(t, err)
	require.Equal(t, first.Hash(), second.Hash())
	require.NotNil(t, restart.Genesis)
	require.Equal(t, saved.GasLimit, restart.Genesis.GasLimit)
}

// A restart with --override.genesis on a datadir initialised with another genesis
// must fail, not run the stored chain under the new file's network id.
func TestOverrideGenesisRestart(t *testing.T) {
	a := testGenesis(1337, 30_000_000)
	b := testGenesis(1338, 31_000_000)
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))

	_, first, err := startGenesis(t, db, &ethconfig.Config{Genesis: a, GenesisFromFile: true})
	require.NoError(t, err)

	t.Run("same genesis", func(t *testing.T) {
		_, block, err := startGenesis(t, db, &ethconfig.Config{Genesis: a, GenesisFromFile: true})
		require.NoError(t, err)
		require.Equal(t, first.Hash(), block.Hash())
	})

	t.Run("different genesis", func(t *testing.T) {
		for _, keepStoredChainConfig := range []bool{false, true} {
			tracerInitialized := false
			tracer := &tracers.Tracer{Hooks: &tracing.Hooks{
				OnBlockchainInit: func(*chain.Config) { tracerInitialized = true },
			}}
			_, _, err := setupGenesis(db, &ethconfig.Config{
				Genesis:               b,
				GenesisFromFile:       true,
				KeepStoredChainConfig: keepStoredChainConfig,
			}, datadir.New(t.TempDir()), log.New(), tracer)
			var mismatch *genesiswrite.GenesisMismatchError
			require.ErrorAs(t, err, &mismatch)
			require.Equal(t, first.Hash(), mismatch.Stored)
			require.False(t, tracerInitialized, "rejected genesis must not initialize the tracer")
		}
	})

	t.Run("different chain ID with stored config", func(t *testing.T) {
		changed := testGenesis(1338, a.GasLimit)
		_, _, err := startGenesis(t, db, &ethconfig.Config{Genesis: changed, GenesisFromFile: true, KeepStoredChainConfig: true})
		require.ErrorContains(t, err, "chain ID")
		require.NoError(t, db.View(context.Background(), func(tx kv.Tx) error {
			stored, err := rawdb.ReadChainConfig(tx, first.Hash())
			require.NoError(t, err)
			require.Equal(t, a.Config.ChainID, stored.ChainID)
			return nil
		}))
	})

	// Without --override.genesis the stored genesis still wins, as before.
	t.Run("chain default", func(t *testing.T) {
		config := &ethconfig.Config{Genesis: b}
		cfg, block, err := startGenesis(t, db, config)
		require.NoError(t, err)
		require.Equal(t, first.Hash(), block.Hash())
		require.Equal(t, uint64(1337), cfg.ChainID.Uint64())
		require.Equal(t, a.GasLimit, config.Genesis.GasLimit)
	})
}

func TestOverrideGenesisKeepsStoredChainConfig(t *testing.T) {
	genesis := testGenesis(1337, 30_000_000)
	genesis.Config = chain.TestChainOsakaConfig.Copy()
	genesis.Config.OsakaTime = common.NewUint64(100)
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	storedCfg, first, err := startGenesis(t, db, &ethconfig.Config{Genesis: genesis, GenesisFromFile: true})
	require.NoError(t, err)

	changed := *genesis
	changed.Config = genesis.Config.Copy()
	changed.Config.OsakaTime = common.NewUint64(200)
	var tracedConfig *chain.Config
	tracer := &tracers.Tracer{Hooks: &tracing.Hooks{
		OnBlockchainInit: func(cfg *chain.Config) { tracedConfig = cfg.Copy() },
	}}
	cfg, block, err := setupGenesis(db, &ethconfig.Config{
		Genesis:               &changed,
		GenesisFromFile:       true,
		KeepStoredChainConfig: true,
	}, datadir.New(t.TempDir()), log.New(), tracer)
	require.NoError(t, err)
	require.Equal(t, first.Hash(), block.Hash())
	require.Equal(t, storedCfg, cfg)
	require.Equal(t, cfg, tracedConfig, "tracer must receive the selected configuration")
	require.NoError(t, db.View(context.Background(), func(tx kv.Tx) error {
		persisted, err := rawdb.ReadChainConfig(tx, first.Hash())
		require.NoError(t, err)
		require.Equal(t, storedCfg, persisted)
		return nil
	}))
}

func TestOverrideGenesisCompatibilityErrorRollsBack(t *testing.T) {
	genesis := testGenesis(1337, 30_000_000)
	genesis.Config.HomesteadBlock = common.NewUint64(0)
	genesis.Config.TangerineWhistleBlock = common.NewUint64(0)
	genesis.Config.SpuriousDragonBlock = common.NewUint64(0)
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	storedCfg, block, err := startGenesis(t, db, &ethconfig.Config{Genesis: genesis, GenesisFromFile: true})
	require.NoError(t, err)

	head := block.Header()
	head.ParentHash = block.Hash()
	head.Number.SetUint64(1)
	head.Time = 1
	require.NoError(t, db.Update(context.Background(), func(tx kv.RwTx) error {
		require.NoError(t, tx.Delete(kv.ConfigTable, kv.GenesisKey))
		require.NoError(t, rawdb.WriteHeader(tx, head))
		require.NoError(t, rawdb.WriteCanonicalHash(tx, head.Hash(), head.Number.Uint64()))
		return rawdb.WriteHeadHeaderHash(tx, head.Hash())
	}))

	changed := *genesis
	changed.Config = genesis.Config.Copy()
	changed.Config.ChainID = uint256.NewInt(1338)
	_, _, err = startGenesis(t, db, &ethconfig.Config{Genesis: &changed, GenesisFromFile: true})
	var compatErr *chain.ConfigCompatError
	require.ErrorAs(t, err, &compatErr)
	require.Equal(t, "EIP155 chain ID", compatErr.What)
	require.ErrorContains(t, err, "incompatible chain config")
	require.NoError(t, db.View(context.Background(), func(tx kv.Tx) error {
		persisted, err := rawdb.ReadChainConfig(tx, block.Hash())
		require.NoError(t, err)
		require.Equal(t, storedCfg, persisted)
		hasGenesis, err := tx.Has(kv.ConfigTable, kv.GenesisKey)
		require.NoError(t, err)
		require.False(t, hasGenesis, "failed startup must not save the rejected genesis specification")
		return nil
	}))
}

func TestOverrideGenesisRestartWithForkOverride(t *testing.T) {
	genesis := &types.Genesis{
		Config:     chain.TestChainOsakaConfig.Copy(),
		GasLimit:   30_000_000,
		Difficulty: uint256.NewInt(0),
	}
	config := &ethconfig.Config{
		Genesis:               genesis,
		GenesisFromFile:       true,
		OverrideAmsterdamTime: common.NewUint64(0),
	}
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	var tracedConfig *chain.Config
	tracer := &tracers.Tracer{Hooks: &tracing.Hooks{
		OnBlockchainInit: func(cfg *chain.Config) { tracedConfig = cfg.Copy() },
	}}

	cfg, first, err := setupGenesis(db, config, datadir.New(t.TempDir()), log.New(), tracer)
	require.NoError(t, err)
	require.NotNil(t, first.Header().SlotNumber)
	require.Nil(t, genesis.Config.AmsterdamTime)
	require.Equal(t, cfg, tracedConfig, "tracer must receive the overridden configuration")

	tracedConfig = nil
	cfg, block, err := setupGenesis(db, config, datadir.New(t.TempDir()), log.New(), tracer)
	require.NoError(t, err)
	require.Equal(t, first.Hash(), block.Hash())
	require.Nil(t, genesis.Config.AmsterdamTime)
	require.Equal(t, cfg, tracedConfig, "tracer must receive the overridden configuration on restart")
}

func TestStoredSpecIdentityUsesForkOverride(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	g := &types.Genesis{Config: chain.TestChainOsakaConfig.Copy(), GasLimit: 30_000_000, Difficulty: uint256.NewInt(0)}
	cfg := &ethconfig.Config{OverrideAmsterdamTime: common.NewUint64(0)}
	var hash common.Hash
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		require.NoError(t, rawdb.WriteGenesis(tx, g))
		id, err := resolveChainIdentity(tx, cfg)
		require.NoError(t, err)
		hash = id.Hash
		return nil
	}))
	_, block, err := startGenesis(t, db, cfg)
	require.NoError(t, err)
	require.NotNil(t, block.Header().SlotNumber)
	require.Equal(t, block.Hash(), hash)
}

func TestGenesisSetupRejectsMissingBlockBody(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	_, first, err := startGenesis(t, db, &ethconfig.Config{Genesis: testGenesis(1337, 30_000_000)})
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		rawdb.DeleteBody(tx, first.Hash(), 0)
		return nil
	}))
	_, block, err := startGenesis(t, db, &ethconfig.Config{})
	if err == nil {
		t.Errorf("genesis setup succeeded with missing block 0 body, block = %v", block)
	}
}

func startGenesisFromDisk(t *testing.T, cfg *ethconfig.Config) (kv.RoDB, error) {
	t.Helper()
	db := IdentityDBForTest(t, cfg.Dirs)
	t.Cleanup(db.Close)
	_, _, err := setupGenesis(db, cfg, cfg.Dirs, log.New(), nil)
	return db, err
}

func IdentityDBForTest(t *testing.T, dirs datadir.Dirs) kv.RwDB {
	t.Helper()
	db, err := node.OpenDatabase(t.Context(), &nodecfg.Config{Dirs: dirs, MdbxDBSizeLimit: datasize.GB}, dbcfg.ChainDB, "", false, log.New())
	require.NoError(t, err)
	return db
}

func SeedIdentityForTest(t *testing.T, dirs datadir.Dirs, genesis *types.Genesis, cutoff uint64) common.Hash {
	t.Helper()
	db := IdentityDBForTest(t, dirs)
	defer db.Close()
	_, block, err := genesiswrite.CommitGenesisBlock(db, genesis, genesis.Config.ChainName, dirs, log.New())
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.RaiseCaplinBlobsArchiveFromSlot(tx, cutoff)
	}))
	return block.Hash()
}

func CheckGenesisForTest(t *testing.T, db kv.RoDB, hash common.Hash, genesis *types.Genesis) {
	t.Helper()
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		actual, err := rawdb.ReadCanonicalHash(tx, 0)
		require.NoError(t, err)
		require.Equal(t, hash, actual)
		cfg, err := rawdb.ReadChainConfig(tx, actual)
		require.NoError(t, err)
		require.NotNil(t, cfg)
		require.Equal(t, genesis.Config.ChainName, cfg.ChainName)
		require.Equal(t, genesis.Config.ChainID, cfg.ChainID)
		return nil
	}))
}

func ParseStartFlagsForTest(t *testing.T, cfg *ethconfig.Config, effective string, explicit bool, args ...string) *downloadercfg.Cfg {
	t.Helper()
	argv := []string{"--nodiscover"}
	if explicit {
		argv = append(argv, "--chain="+effective)
	} else if effective != utils.ChainFlag.Value {
		spec, err := chainspec.ChainSpecByName(effective)
		require.NoError(t, err)
		argv = append(argv, fmt.Sprintf("--networkid=%d", spec.NetworkIDOrChainID()))
	}
	dl := ParseStartArgsForTest(t, cfg, append(argv, args...)...)
	require.Equal(t, effective, cfg.Snapshot.ChainName)
	return dl
}

func ParseStartArgsForTest(t *testing.T, cfg *ethconfig.Config, args ...string) *downloadercfg.Cfg {
	t.Helper()
	flags := []cli.Flag{
		new(utils.ChainFlag), new(utils.DownloaderAddrFlag), new(utils.NetworkIdFlag), new(utils.SnapChainTomlURLFlag), &utils.WebSeedsFlag,
		new(utils.CaplinArchiveBlocksFlag), new(utils.CaplinArchiveStatesFlag), new(utils.CaplinArchiveBlobsFlag), new(utils.CaplinArchiveBlobsFromSlotFlag), new(utils.CaplinEnableSnapshotGeneration),
		new(utils.DevSlotTimeFlag), new(utils.DevValidatorSeedFlag), new(utils.DevValidatorCountFlag), new(utils.OverrideGenesisFlag), new(utils.NoDiscoverFlag), new(utils.KeepStoredChainConfigFlag),
	}
	argv := append([]string{"erigon"}, args...)
	var dl *downloadercfg.Cfg
	command := cli.Command{Flags: flags, Action: func(ctx context.Context, cmd *cli.Command) error {
		dl = utils.SetEthConfig(ctx, cmd, &nodecfg.Config{Dirs: cfg.Dirs}, cfg, log.New())
		return nil
	}}
	require.NoError(t, command.Run(t.Context(), argv))
	return dl
}

func PrivateGenesisForTest(name string, nonce uint64) *types.Genesis {
	g := chainspec.DeveloperGenesisBlock()
	g.Config.ChainID = uint256.NewInt(1)
	g.Config.ChainName = name
	g.Nonce = nonce
	return g
}

func DiskConfigForTest(dirs datadir.Dirs) *ethconfig.Config {
	cfg := ethconfig.Defaults
	cfg.Sync.ParallelStateFlushing = false
	cfg.Dirs = dirs
	cfg.TxPool.Disable = true
	cfg.KeepStoredChainConfig = true
	cfg.Snapshot.NoDownloader = true
	cfg.InternalCL = false
	cfg.WarmupKzgCtxOnInit = false
	cfg.Snapshot.ChainName = "mainnet"
	cfg.StateCacheBudget = datasize.MB
	return &cfg
}

func GenesisFileFlagForTest(t *testing.T, dirs datadir.Dirs, g *types.Genesis) string {
	t.Helper()
	file := filepath.Join(dirs.DataDir, "genesis.json")
	data, err := json.Marshal(g)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(file, data, 0o600))
	return "--override.genesis=" + file
}

func NamedGenesisForTest(spec chainspec.Spec, name string) *types.Genesis {
	g := *spec.Genesis()
	g.Config = g.Config.Copy()
	g.Config.ChainName = name
	return &g
}

func ResetStartupStateForTest(t *testing.T, dirs datadir.Dirs, hash common.Hash) {
	t.Helper()
	reader, _, snaps, db, err := SetUpBlockReader(t.Context(), IdentityDBForTest(t, dirs), dirs, DiskConfigForTest(dirs), log.New(), nil)
	require.NoError(t, err)
	defer snaps.Close()
	defer db.Close()
	require.Zero(t, reader.FrozenBlocks())
	require.NoError(t, rawdbreset.ResetState(db, t.Context(), dirs, reader, log.New()))
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		canonical, err := rawdb.ReadCanonicalHash(tx, 0)
		require.NoError(t, err)
		require.Zero(t, canonical)
		require.NotNil(t, rawdb.ReadBlock(tx, hash, 0))
		saved, err := rawdb.ReadGenesis(tx)
		require.NoError(t, err)
		require.NotNil(t, saved)
		return nil
	}))
}

func TestGenesisFileRestartUsesHashBeforeEffectiveChainName(t *testing.T) {
	for i, s := range []chainspec.Spec{chainspec.Sepolia, chainspec.Chiado} {
		for _, changeHash := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s_%t", s.Name, changeHash), func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				stored := s.Genesis()
				hash := SeedIdentityForTest(t, dirs, stored, 0)
				supplied := NamedGenesisForTest(s, "renamed-"+s.Name)
				if changeHash {
					supplied.GasLimit = stored.GasLimit + uint64(i+1)
				}
				newHash, err := genesiswrite.GenesisHashWithOverrides(supplied, nil, nil)
				require.NoError(t, err)
				require.Equal(t, changeHash, newHash != hash, "stored %s, supplied %s", hash, newHash)
				cfg := DiskConfigForTest(dirs)
				ParseStartFlagsForTest(t, cfg, "mainnet", false, GenesisFileFlagForTest(t, dirs, supplied), "--downloader.api.addr=127.0.0.1:1")
				cfg.KeepStoredChainConfig = true
				db, err := startGenesisFromDisk(t, cfg)
				if !changeHash {
					require.NoError(t, err)
					CheckGenesisForTest(t, db, hash, stored)
					return
				}
				var mismatch *genesiswrite.GenesisMismatchError
				require.ErrorAs(t, err, &mismatch)
				require.Equal(t, hash, mismatch.Stored)
				require.Equal(t, newHash, mismatch.New)
			})
		}
	}
}

func TestUnreadableChainConfigRequiresRemovalAndExplicitChain(t *testing.T) {
	for _, s := range []chainspec.Spec{chainspec.Sepolia, chainspec.Chiado} {
		for _, invalid := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s_%t", s.Name, invalid), func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				g := s.Genesis()
				hash := SeedIdentityForTest(t, dirs, g, 0)
				if invalid {
					db := IdentityDBForTest(t, dirs)
					err := db.Update(t.Context(), func(tx kv.RwTx) error {
						return tx.Put(kv.ConfigTable, hash[:], []byte("{"))
					})
					db.Close()
					require.NoError(t, err)
				}
				cfg := DiskConfigForTest(dirs)
				cfg.Snapshot.ChainName = s.Name
				db, err := startGenesisFromDisk(t, cfg)
				if !invalid {
					require.NoError(t, err)
					CheckGenesisForTest(t, db, hash, g)
					return
				}
				require.Error(t, err)
				msg := strings.ToLower(err.Error())
				require.Regexp(t, "remove|delete", msg)
				require.Contains(t, msg, "chaindata")
				require.Contains(t, msg, "--chain")
				require.Regexp(t, "again|retry|restart|re-run|rerun|run", msg)
			})
		}
	}
}

func TestCustomRestartUsesSuppliedForkSchedule(t *testing.T) {
	for _, tc := range []struct {
		name string
		time uint64
	}{
		{"private", 1800},
		{"dev", 1800},
		{"replay", 2751},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			g := chainspec.DeveloperGenesisBlock()
			if tc.name != "dev" {
				g.Config.ChainName = tc.name
			} else {
				first := DiskConfigForTest(dirs)
				ParseStartFlagsForTest(t, first, "dev", true, "--downloader.api.addr=127.0.0.1:1")
				g = first.Genesis
			}
			g.Config.AmsterdamTime = common.NewUint64(900)
			hash := SeedIdentityForTest(t, dirs, g, 0)
			require.Equal(t, chainidentity.Custom, chainidentity.New(hash, g.Config.ChainName).Kind)
			g.Config.AmsterdamTime = common.NewUint64(tc.time)
			cfg := DiskConfigForTest(dirs)
			ParseStartFlagsForTest(t, cfg, "mainnet", false, GenesisFileFlagForTest(t, dirs, g), "--downloader.api.addr=127.0.0.1:1")
			require.False(t, cfg.KeepStoredChainConfig)
			db, err := startGenesisFromDisk(t, cfg)
			require.NoError(t, err)
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				stored, err := rawdb.ReadChainConfig(tx, hash)
				require.NoError(t, err)
				require.NotNil(t, stored.AmsterdamTime)
				require.Equal(t, tc.time, *stored.AmsterdamTime, "Amsterdam time after --override.genesis")
				return nil
			}))
		})
	}
}

func TestStateResetKeepsPrivateGenesis(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	g := NamedGenesisForTest(chainspec.Mainnet, "private-shadow")
	hash := SeedIdentityForTest(t, dirs, g, 0)
	ResetStartupStateForTest(t, dirs, hash)

	cfg := DiskConfigForTest(dirs)
	cfg.Genesis = chainspec.Mainnet.Genesis()
	cfg.KeepStoredChainConfig = false
	restarted, err := startGenesisFromDisk(t, cfg)
	require.NoError(t, err)
	CheckGenesisForTest(t, restarted, hash, g)
}

func TestUnnamedMainnetInitStartsAsMainnetWithoutChainFlag(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	db := IdentityDBForTest(t, dirs)
	_, _, err := genesiswrite.CommitGenesisBlock(db, NamedGenesisForTest(chainspec.Mainnet, ""), "", dirs, log.New())
	require.NoError(t, err)
	db.Close()

	cfg := DiskConfigForTest(dirs)
	ParseStartFlagsForTest(t, cfg, chainspec.Mainnet.Name, false, "--downloader.api.addr=127.0.0.1:1")
	_, err = startGenesisFromDisk(t, cfg)
	require.NoError(t, err)
	require.Equal(t, chainspec.Mainnet.Name, cfg.Snapshot.ChainName)
}

func TestUnnamedMainnetGenesisWithPrivateChainIDStaysCustom(t *testing.T) {
	for _, reset := range []bool{false, true} {
		t.Run(fmt.Sprintf("reset_%t", reset), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			genesis := NamedGenesisForTest(chainspec.Mainnet, "")
			genesis.Config.ChainID = uint256.NewInt(1337)

			first := DiskConfigForTest(dirs)
			ParseStartFlagsForTest(t, first, chainspec.Mainnet.Name, false, GenesisFileFlagForTest(t, dirs, genesis), "--downloader.api.addr=127.0.0.1:1")
			require.True(t, first.GenesisFromFile)
			require.Empty(t, first.Genesis.Config.ChainName)
			firstDB := IdentityDBForTest(t, dirs)
			_, block, err := setupGenesis(firstDB, first, dirs, log.New(), nil)
			require.NoError(t, err)
			require.Equal(t, chainspec.Mainnet.GenesisHash, block.Hash())
			require.NoError(t, firstDB.View(t.Context(), func(tx kv.Tx) error {
				stored, readErr := rawdb.ReadChainConfig(tx, block.Hash())
				require.NoError(t, readErr)
				require.Empty(t, stored.ChainName)
				require.Equal(t, uint64(1337), stored.ChainID.Uint64())
				return nil
			}))
			firstDB.Close()

			if reset {
				ResetStartupStateForTest(t, dirs, block.Hash())
			}

			second := DiskConfigForTest(dirs)
			second.KeepStoredChainConfig = false
			ParseStartArgsForTest(t, second, "--nodiscover", "--downloader.api.addr=127.0.0.1:1")
			secondDB := IdentityDBForTest(t, dirs)
			chainConfig, _, err := setupGenesis(secondDB, second, dirs, log.New(), nil)
			require.NoError(t, err)
			require.Empty(t, chainConfig.ChainName)
			require.Equal(t, uint64(1337), chainConfig.ChainID.Uint64())
			CheckGenesisForTest(t, secondDB, block.Hash(), genesis)
			secondDB.Close()
		})
	}
}

func TestStartUsesStoredSpecWithoutCanonicalGenesis(t *testing.T) {
	t.Run("sepolia", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		db := IdentityDBForTest(t, dirs)
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return rawdb.WriteGenesis(tx, chainspec.Sepolia.Genesis())
		}))
		db.Close()

		cfg := DiskConfigForTest(dirs)
		cfg.Snapshot.ChainName = chainspec.Sepolia.Name
		cfg.ExplicitChain = true
		cfg.Genesis = chainspec.Mainnet.Genesis()
		restarted, err := startGenesisFromDisk(t, cfg)
		require.NoError(t, err)
		CheckGenesisForTest(t, restarted, chainspec.Sepolia.GenesisHash, chainspec.Sepolia.Genesis())
		require.Equal(t, chainspec.Sepolia.Name, cfg.Snapshot.ChainName)
	})
}

func TestStoredSpecChecksDefaultOnEveryStart(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	db := IdentityDBForTest(t, dirs)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.WriteGenesis(tx, chainspec.Sepolia.Genesis())
	}))
	db.Close()

	for _, attempt := range []string{"first", "restart"} {
		t.Run(attempt, func(t *testing.T) {
			cfg := DiskConfigForTest(dirs)
			cfg.Genesis = chainspec.Mainnet.Genesis()
			_, err := startGenesisFromDisk(t, cfg)
			require.ErrorContains(t, err, "stored chain")
			require.ErrorContains(t, err, chainspec.Sepolia.Name)
			require.ErrorContains(t, err, chainspec.Mainnet.Name)
		})
	}
}

func TestRestartRepairsStaleGenesisBeforeStateReset(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	spec := chainspec.Sepolia
	private := NamedGenesisForTest(spec, "private-shadow")
	hash := SeedIdentityForTest(t, dirs, private, 0)
	db := IdentityDBForTest(t, dirs)
	writeErr := db.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.WriteGenesis(tx, spec.Genesis())
	})
	db.Close()
	require.NoError(t, writeErr)
	t.Run("repair", func(t *testing.T) {
		restarted, err := startGenesisFromDisk(t, DiskConfigForTest(dirs))
		require.NoError(t, err)
		CheckGenesisForTest(t, restarted, hash, private)
	})
	ResetStartupStateForTest(t, dirs, hash)
	restarted, err := startGenesisFromDisk(t, DiskConfigForTest(dirs))
	require.NoError(t, err)
	CheckGenesisForTest(t, restarted, hash, private)
}

func TestStateResetKeepsGenesisHashAfterForkOverride(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	g := PrivateGenesisForTest("private", 1)
	g.Timestamp = 100
	hash := SeedIdentityForTest(t, dirs, g, 0)
	t.Run("override", func(t *testing.T) {
		cfg := DiskConfigForTest(dirs)
		cfg.OverrideOsakaTime = common.NewUint64(g.Timestamp - 1)
		cfg.OverrideAmsterdamTime = common.NewUint64(g.Timestamp)
		db, err := startGenesisFromDisk(t, cfg)
		require.NoError(t, err)
		require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
			stored, err := rawdb.ReadChainConfig(tx, hash)
			require.NoError(t, err)
			require.NotNil(t, stored)
			require.Equal(t, cfg.OverrideOsakaTime, stored.OsakaTime)
			require.Equal(t, cfg.OverrideAmsterdamTime, stored.AmsterdamTime)
			saved, err := rawdb.ReadGenesis(tx)
			require.NoError(t, err)
			require.NotNil(t, saved)
			require.Equal(t, g.Config, saved.Config)
			return nil
		}))
	})
	ResetStartupStateForTest(t, dirs, hash)
	db, err := startGenesisFromDisk(t, DiskConfigForTest(dirs))
	require.NoError(t, err)
	CheckGenesisForTest(t, db, hash, g)
}

func TestEmptyDatadirWritesDefaultGenesis(t *testing.T) {
	for _, emptyDB := range []bool{false, true} {
		t.Run(fmt.Sprint(emptyDB), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			if emptyDB {
				db := IdentityDBForTest(t, dirs)
				require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
					h, err := rawdb.ReadCanonicalHash(tx, 0)
					require.NoError(t, err)
					require.Zero(t, h)
					return nil
				}))
				db.Close()
			} else {
				require.NoFileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
			}
			cfg := DiskConfigForTest(dirs)
			ParseStartFlagsForTest(t, cfg, "mainnet", false, "--downloader.api.addr=127.0.0.1:1")
			cfg.KeepStoredChainConfig = true
			db, err := startGenesisFromDisk(t, cfg)
			require.NoError(t, err)
			CheckGenesisForTest(t, db, chainspec.Mainnet.GenesisHash, chainspec.Mainnet.Genesis())
		})
	}
}

func TestExplicitPublicChainRejectsCustomGenesis(t *testing.T) {
	for i, s := range []chainspec.Spec{chainspec.Mainnet, chainspec.Sepolia} {
		t.Run(s.Name+"_custom", func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			g := PrivateGenesisForTest(s.Name, uint64(73+i))
			hash := SeedIdentityForTest(t, dirs, g, 0)
			require.Empty(t, chainspec.ChainSpecsByGenesisHash(hash))
			cfg := DiskConfigForTest(dirs)
			ParseStartFlagsForTest(t, cfg, s.Name, true, "--downloader.api.addr=127.0.0.1:1")
			cfg.KeepStoredChainConfig = true
			_, err := startGenesisFromDisk(t, cfg)
			require.Errorf(t, err, "explicit %s accepted custom genesis %s", s.Name, hash)
			var mismatch *genesiswrite.GenesisMismatchError
			require.NotErrorAs(t, err, &mismatch)
			message := strings.ReplaceAll(err.Error(), dirs.DataDir, "datadir")
			require.Regexp(t, "(?i)custom|genesis|unrecognized|unrecognised", message)
		})
	}
}

func TestUnnamedGenesisOverridePreservesPrivateNameAfterStateReset(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	spec := chainspec.Mainnet
	private := NamedGenesisForTest(spec, "private-shadow")
	require.Equal(t, spec.GenesisHash, SeedIdentityForTest(t, dirs, private, 0))
	ResetStartupStateForTest(t, dirs, spec.GenesisHash)

	t.Run("override", func(t *testing.T) {
		cfg := DiskConfigForTest(dirs)
		file := GenesisFileFlagForTest(t, dirs, NamedGenesisForTest(spec, ""))
		ParseStartFlagsForTest(t, cfg, spec.Name, false, file, "--downloader.api.addr=127.0.0.1:1")
		db, err := startGenesisFromDisk(t, cfg)
		require.NoError(t, err)
		require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
			saved, err := rawdb.ReadGenesis(tx)
			require.NoError(t, err)
			require.NotNil(t, saved)
			require.NotNil(t, saved.Config)
			assert.Equal(t, private.Config.ChainName, saved.Config.ChainName, "saved genesis name")
			return nil
		}))
		CheckGenesisForTest(t, db, spec.GenesisHash, private)
	})
	cfg := DiskConfigForTest(dirs)
	ParseStartFlagsForTest(t, cfg, spec.Name, true, "--downloader.api.addr=127.0.0.1:1")
	_, err := startGenesisFromDisk(t, cfg)
	require.ErrorContains(t, err, `explicit chain "mainnet" does not match custom genesis`)
}

func TestMissingConfigRestoresSavedMainnet(t *testing.T) {
	spec := chainspec.Mainnet
	dirs := datadir.New(t.TempDir())
	hash := SeedIdentityForTest(t, dirs, spec.Genesis(), 0)
	db := IdentityDBForTest(t, dirs)
	err := db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.ConfigTable, hash[:])
	})
	db.Close()
	require.NoError(t, err)

	cfg := DiskConfigForTest(dirs)
	ParseStartFlagsForTest(t, cfg, spec.Name, false, "--downloader.api.addr=127.0.0.1:1")
	require.False(t, cfg.ExplicitChain)
	db = IdentityDBForTest(t, dirs)
	chainConfig, _, err := setupGenesis(db, cfg, dirs, log.New(), nil)
	db.Close()
	require.NoError(t, err)
	require.Equal(t, spec.Config, chainConfig)

	db = IdentityDBForTest(t, dirs)
	defer db.Close()
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		stored, err := rawdb.ReadChainConfig(tx, spec.GenesisHash)
		require.NoError(t, err)
		require.Equal(t, spec.Config, stored)
		return nil
	}))
}

func TestGenesisFileAfterStateResetMustMatchSavedIdentity(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	require.Equal(t, chainspec.Sepolia.GenesisHash, SeedIdentityForTest(t, dirs, chainspec.Sepolia.Genesis(), 0))
	ResetStartupStateForTest(t, dirs, chainspec.Sepolia.GenesisHash)
	cfg := DiskConfigForTest(dirs)
	file := GenesisFileFlagForTest(t, dirs, chainspec.Mainnet.Genesis())
	ParseStartFlagsForTest(t, cfg, chainspec.Mainnet.Name, false, file, "--downloader.api.addr=127.0.0.1:1")
	_, err := startGenesisFromDisk(t, cfg)
	var mismatch *genesiswrite.GenesisMismatchError
	require.ErrorAs(t, err, &mismatch)
	require.Equal(t, chainspec.Sepolia.GenesisHash, mismatch.Stored)
}

func TestNamedGenesisFileKeepsPrivateNameAfterStateReset(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	spec := chainspec.Mainnet
	private := NamedGenesisForTest(spec, "private-shadow")
	require.Equal(t, spec.GenesisHash, SeedIdentityForTest(t, dirs, private, 0))
	ResetStartupStateForTest(t, dirs, spec.GenesisHash)
	cfg := DiskConfigForTest(dirs)
	file := GenesisFileFlagForTest(t, dirs, NamedGenesisForTest(spec, spec.Name))
	ParseStartFlagsForTest(t, cfg, spec.Name, false, file, "--downloader.api.addr=127.0.0.1:1")
	db, err := startGenesisFromDisk(t, cfg)
	require.NoError(t, err)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		saved, err := rawdb.ReadGenesis(tx)
		require.NoError(t, err)
		require.NotNil(t, saved)
		require.Equal(t, private.Config.ChainName, saved.Config.ChainName, "saved genesis name")
		return nil
	}))
}

func TestInitGenesisFileAfterStateReset(t *testing.T) {
	for _, tc := range []struct {
		name      string
		seeded    chainspec.Spec
		savedName string
		fileName  string
		chain     string
		want      string
	}{
		{"named_file_keeps_saved_name", chainspec.Mainnet, "private-shadow", chainspec.Mainnet.Name, "", "private-shadow"},
		{"unnamed_file_keeps_saved_name", chainspec.Mainnet, "private-shadow", "", "", "private-shadow"},
		{"explicit_chain_keeps_saved_name", chainspec.Mainnet, "private-shadow", "", chainspec.Mainnet.Name, "private-shadow"},
		{"same_file_name_and_chain_keep_saved_name", chainspec.Mainnet, "private-shadow", chainspec.Mainnet.Name, chainspec.Mainnet.Name, "private-shadow"},
		{"explicit_chain_names_unnamed_saved_genesis", chainspec.Mainnet, "", "", chainspec.Mainnet.Name, chainspec.Mainnet.Name},
		{"other_genesis_takes_file_name", chainspec.Sepolia, "private-shadow", chainspec.Mainnet.Name, "", chainspec.Mainnet.Name},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			require.Equal(t, tc.seeded.GenesisHash, SeedIdentityForTest(t, dirs, NamedGenesisForTest(tc.seeded, tc.savedName), 0))
			ResetStartupStateForTest(t, dirs, tc.seeded.GenesisHash)
			db := IdentityDBForTest(t, dirs)
			defer db.Close()
			_, block, err := genesiswrite.CommitGenesisBlock(db, NamedGenesisForTest(chainspec.Mainnet, tc.fileName), tc.chain, dirs, log.New())
			require.NoError(t, err)
			require.Equal(t, chainspec.Mainnet.GenesisHash, block.Hash())
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				saved, err := rawdb.ReadGenesis(tx)
				require.NoError(t, err)
				require.NotNil(t, saved)
				require.Equal(t, tc.want, saved.Config.ChainName, "saved genesis name")
				cfg, err := rawdb.ReadChainConfig(tx, block.Hash())
				require.NoError(t, err)
				require.NotNil(t, cfg)
				require.Equal(t, tc.want, cfg.ChainName, "chain config name")
				return nil
			}))
		})
	}
}
