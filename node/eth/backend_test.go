package eth

import (
	"context"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cmd/caplin/caplin1"
	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/config3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/nodecfg"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/jsonrpc"
	"github.com/erigontech/erigon/txnprovider/shutter"
)

func TestShutterBlockStateUsesExecutionProgress(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		headHash := common.Hash{1}
		require.NoError(t, rawdb.WriteHeaderNumber(tx, headHash, 42))
		require.NoError(t, rawdb.WriteHeadHeaderHash(tx, headHash))
		require.NoError(t, stages.SaveStageProgress(tx, stages.Execution, 40))
		_, err := rawdb.IncrementStateVersion(tx)
		return err
	}))
	backend := &Ethereum{chainDB: db}
	state, err := backend.shutterBlockState(t.Context())
	require.NoError(t, err)
	require.Equal(t, shutter.BlockState{BlockNum: 40, StateVersionID: 1}, state)
}

func newStackWithTmpFile(t *testing.T) *node.Node {
	t.Helper()
	dirs := datadir.Open(filepath.Join(t.TempDir(), "erigon data"))
	require.NoError(t, os.Mkdir(dirs.DataDir, 0o700))
	dirs.Tmp = filepath.Join(dirs.DataDir, "file")
	require.NoError(t, os.WriteFile(dirs.Tmp, nil, 0o600))
	stack, err := node.New(t.Context(), &nodecfg.Config{Dirs: dirs}, log.New())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, stack.Close()) })
	return stack
}

func TestNewChecksEmbeddedCaplinBeforeOpeningChainDB(t *testing.T) {
	stack := newStackWithTmpFile(t)
	dirs := stack.Config().Dirs

	cfg := ethconfig.Config{InternalCL: true}
	cfg.CaplinConfig.CustomConfigPath = "../../cl/clparams/testdata/pq.yaml"
	cfg.CaplinConfig.CustomGenesisStatePath = filepath.Join(dirs.DataDir, "genesis.ssz")
	_, err := New(t.Context(), stack, &cfg, nil, log.New(), nil)
	require.EqualError(t, err, "PQ support is incomplete: PQ_FORK_EPOCH is scheduled at 5")
	require.NoDirExists(t, dirs.Chaindata)
	require.NoDirExists(t, dirs.CaplinIndexing)

	cfg.InternalCL = false
	_, err = New(t.Context(), stack, &cfg, nil, log.New(), nil)
	require.ErrorContains(t, err, "clean tmp dir")

	cfg.InternalCL = true
	cfg.CaplinConfig.CustomGenesisStatePath = ""
	_, err = New(t.Context(), stack, &cfg, nil, log.New(), nil)
	require.EqualError(t, err, "devnet config and genesis state paths must be set together")

	pq, err := os.ReadFile(cfg.CaplinConfig.CustomConfigPath)
	require.NoError(t, err)
	cfg.CaplinConfig.CustomConfigPath = filepath.Join(dirs.DataDir, "config.yaml")
	cfg.CaplinConfig.CustomGenesisStatePath = filepath.Join(dirs.DataDir, "genesis.ssz")
	require.NoError(t, os.WriteFile(cfg.CaplinConfig.CustomConfigPath, []byte("PRESET_BASE: minimal\n"), 0o600))
	devnet, err := clparams.ReadDevnetConfig(cfg.CaplinConfig.CustomConfigPath, cfg.CaplinConfig.CustomGenesisStatePath)
	require.NoError(t, err)
	_, err = New(t.Context(), stack, &cfg, nil, log.New(), nil)
	require.ErrorContains(t, err, "clean tmp dir")
	require.DirExists(t, dirs.CaplinIndexing)
	markCaplinRan(t, dirs.CaplinIndexing)
	require.NoError(t, os.WriteFile(cfg.CaplinConfig.CustomConfigPath, pq, 0o600))
	_, err = New(t.Context(), stack, &cfg, nil, log.New(), nil)
	require.EqualError(t, err, "PQ support is incomplete: PQ_FORK_EPOCH is scheduled at 5")
	require.NoDirExists(t, dirs.Chaindata)

	cfg.CaplinConfig.Devnet = devnet
	_, err = New(t.Context(), stack, &cfg, nil, log.New(), nil)
	require.ErrorContains(t, err, "clean tmp dir")
	err = caplin1.RunCaplinService(t.Context(), nil, cfg.CaplinConfig, dirs, nil, nil, nil, nil)
	require.ErrorContains(t, err, "could not read provided genesis state file")
	require.ErrorIs(t, err, os.ErrNotExist)
}

func newWithCaplinLogs(t *testing.T, stack *node.Node, cfg *ethconfig.Config) (string, error) {
	t.Helper()
	var logs strings.Builder
	logger := log.New()
	logger.SetHandler(log.StreamHandler(&logs, log.LogfmtFormat()))
	_, err := New(t.Context(), stack, cfg, nil, logger, nil)
	return logs.String(), err
}

func markCaplinRan(t *testing.T, indexPath string) {
	t.Helper()
	db, err := caplin1.OpenCaplinIndexDb(t.Context(), indexPath)
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteHighestFinalized(tx, 0)
	}))
}

func runCaplinWithRetention(t *testing.T, stack *node.Node, config clparams.CaplinConfig) string {
	t.Helper()
	cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID, CaplinConfig: config}
	logs, err := newWithCaplinLogs(t, stack, &cfg)
	require.ErrorContains(t, err, "clean tmp dir")
	markCaplinRan(t, stack.Config().Dirs.CaplinIndexing)
	return logs
}

func caplinPruneConfig(retention clparams.CaplinRetention) clparams.CaplinConfig {
	return clparams.CaplinConfig{PruneFlagsSet: true, Retention: retention}
}

func storeCaplinReduction(t *testing.T, stack *node.Node, next clparams.CaplinRetention) string {
	t.Helper()
	var logs strings.Builder
	logger := log.New()
	logger.SetHandler(log.StreamHandler(&logs, log.LogfmtFormat()))
	cfg := caplinPruneConfig(next)
	store, err := caplin1.ResolveCaplinRetention(t.Context(), stack.Config().Dirs, "mainnet", &cfg, &clparams.MainnetBeaconConfig, false, logger)
	require.NoError(t, err)
	require.NotNil(t, store)
	require.Empty(t, logs.String())
	chainDB := mdbxtest.NewChainDB(t, t.TempDir())
	defer chainDB.Close()
	db, err := caplin1.OpenCaplinIndexDb(t.Context(), stack.Config().Dirs.CaplinIndexing)
	require.NoError(t, err)
	err = store(db, chainDB)
	db.Close()
	require.NoError(t, err)
	require.NoError(t, chainDB.View(t.Context(), func(tx kv.Tx) error {
		slot, err := rawdb.ReadCaplinBlobsArchiveFromSlot(tx)
		require.Equal(t, next.Sidecars.Slot, slot)
		return err
	}))
	requireCaplinRetention(t, stack.Config().Dirs.CaplinIndexing, &next, nil)
	return logs.String()
}

func TestCaplinCustomNetworkResetAdvice(t *testing.T) {
	for _, tc := range []struct {
		name  string
		chain string
	}{
		{"override genesis", "mainnet"},
		{"unknown network", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stack := newStackWithTmpFile(t)
			dirs := stack.Config().Dirs
			minimal := clparams.CaplinRetention{}
			runCaplinWithRetention(t, stack, caplinPruneConfig(minimal))
			cfg := ethconfig.Config{InternalCL: true, NetworkID: 4242, GenesisFromFile: tc.chain != ""}
			cfg.Snapshot.ChainName = tc.chain
			cfg.CaplinConfig = caplinPruneConfig(clparams.CaplinRetention{Blocks: true})
			cfg.CaplinConfig.CustomConfigPath = filepath.Join(dirs.DataDir, "config.yaml")
			cfg.CaplinConfig.CustomGenesisStatePath = filepath.Join(dirs.DataDir, "genesis.ssz")
			require.NoError(t, os.WriteFile(cfg.CaplinConfig.CustomConfigPath, []byte("PRESET_BASE: mainnet\n"), 0o600))
			_, err := newWithCaplinLogs(t, stack, &cfg)
			require.ErrorContains(t, err, "cannot change Caplin retention")
			require.ErrorContains(t, err, "new datadir")
			require.NotContains(t, err.Error(), "seg reset")
			require.NoDirExists(t, dirs.Chaindata)
			requireCaplinRetention(t, dirs.CaplinIndexing, &minimal, nil)
		})
	}
}

func TestNewCaplinRetention(t *testing.T) {
	minimal := clparams.CaplinRetention{}
	archive := clparams.CaplinRetention{Blocks: true, States: true, Sidecars: clparams.CaplinFloor{Archive: true}}
	bounded := clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true, Slot: 100}}
	const (
		minimalFlag = "--caplin.prune.mode=minimal"
		archiveFlag = "--caplin.prune.mode=archive"
	)
	t.Run("upgrade without flags then archive", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		indexPath := stack.Config().Dirs.CaplinIndexing
		markCaplinRan(t, indexPath)

		cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID}
		logs, err := newWithCaplinLogs(t, stack, &cfg)
		require.ErrorContains(t, err, "clean tmp dir")
		requireCaplinRetention(t, indexPath, nil, nil)
		require.Equal(t, minimal, cfg.CaplinConfig.Retention)
		require.Empty(t, logs)

		cfg.CaplinConfig = caplinPruneConfig(archive)
		_, err = newWithCaplinLogs(t, stack, &cfg)
		require.ErrorContains(t, err, "clean tmp dir")
		requireCaplinRetention(t, indexPath, nil, nil)
		require.Equal(t, archive, cfg.CaplinConfig.Retention)
		require.NotContains(t, storeCaplinReduction(t, stack, archive), "Reduced Caplin retention")
	})

	for _, tc := range []struct {
		name          string
		stored, asked *clparams.CaplinRetention
		want          clparams.CaplinRetention
		engineAPI     bool
		refused       bool
		chain         string
	}{
		{name: "first start without flags", want: minimal},
		{name: "first start with flags", asked: &archive, want: archive},
		{name: "engine API", engineAPI: true, want: minimal},
		{name: "engine API with stored minimal", engineAPI: true, stored: &minimal, want: minimal},
		{name: "engine API with stored archive", engineAPI: true, stored: &archive, want: archive},
		{name: "no flags", stored: &archive, want: archive},
		{name: "stored bounded archive", stored: &bounded, want: bounded},
		{name: "same flags", stored: &archive, asked: &archive, want: archive},
		{name: "keep less", stored: &archive, asked: &minimal, want: minimal},
		{name: "keep more", stored: &minimal, asked: &archive, want: minimal, refused: true},
		{name: "keep more with chain", stored: &minimal, asked: &archive, want: minimal, refused: true, chain: "mainnet"},
		{name: "keep more without a snapshot list", stored: &minimal, asked: &archive, want: minimal, refused: true, chain: "dev"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stack := newStackWithTmpFile(t)
			dirs := stack.Config().Dirs
			if tc.stored != nil {
				db, err := caplin1.OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
				require.NoError(t, err)
				err = db.Update(t.Context(), func(tx kv.RwTx) error {
					if writeErr := beacon_indicies.WriteHighestFinalized(tx, 0); writeErr != nil {
						return writeErr
					}
					return beacon_indicies.WriteCaplinRetention(tx, *tc.stored)
				})
				db.Close()
				require.NoError(t, err)
			}

			cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID}
			cfg.Snapshot.ChainName = tc.chain
			if tc.asked != nil {
				cfg.CaplinConfig = caplinPruneConfig(*tc.asked)
			}
			cfg.CaplinConfig.EnableEngineAPI = tc.engineAPI
			output, err := newWithCaplinLogs(t, stack, &cfg)
			require.NoDirExists(t, dirs.Chaindata)
			switch {
			case tc.engineAPI && tc.want != minimal:
				require.ErrorContains(t, err, "--caplin.use-engine-api keeps only the minimal Caplin retention, but the datadir stores "+archiveFlag)
			case tc.refused:
				require.ErrorContains(t, err, "stored "+minimalFlag)
				require.ErrorContains(t, err, "requested "+archiveFlag)
				if tc.chain != "mainnet" {
					require.ErrorContains(t, err, "new datadir")
					require.NotContains(t, err.Error(), "seg reset")
					requireCaplinRetention(t, dirs.CaplinIndexing, tc.stored, nil)
					return
				}
				require.ErrorContains(t, err, "stop the node")
				command := "erigon seg reset --datadir=" + dir.ShellArg(dirs.DataDir)
				require.ErrorContains(t, err, command+" --chain="+tc.chain+" --caplin-blobs")
				require.ErrorContains(t, err, "removes chaindata")
				require.NotContains(t, err.Error(), "delete ")
				require.ErrorContains(t, err, "start with the new flags")
			default:
				require.ErrorContains(t, err, "clean tmp dir")
				require.Equal(t, tc.want, cfg.CaplinConfig.Retention)
			}
			switch {
			case tc.stored != nil && tc.asked == nil:
				require.Equal(t, 1, strings.Count(output, "\n"))
				require.Contains(t, output, "lvl=info")
				require.Contains(t, output, tc.stored.Flags())
			case tc.stored != nil && !tc.refused && *tc.stored != tc.want:
				require.Empty(t, output)
				requireCaplinRetention(t, dirs.CaplinIndexing, tc.stored, nil)
				cfg.CaplinConfig = caplinPruneConfig(*tc.stored)
				_, err = newWithCaplinLogs(t, stack, &cfg)
				require.ErrorContains(t, err, "clean tmp dir")
				require.Equal(t, *tc.stored, cfg.CaplinConfig.Retention)
				requireCaplinRetention(t, dirs.CaplinIndexing, tc.stored, nil)
				output = storeCaplinReduction(t, stack, tc.want)
				require.Equal(t, 1, strings.Count(output, "\n"))
				require.Contains(t, output, "lvl=warn")
				require.Contains(t, output, `old="`+archiveFlag+`"`)
				require.Contains(t, output, `new="`+minimalFlag+`"`)
			default:
				require.Empty(t, output)
			}

			requireCaplinRetention(t, dirs.CaplinIndexing, &tc.want, nil)
		})
	}
}

func TestCaplinWarnsWhenBlobArchiveLacksOlderColumns(t *testing.T) {
	archive := clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true}}
	for _, slots := range []uint64{131_072, 200_000} {
		stack := newStackWithTmpFile(t)
		runCaplinWithRetention(t, stack, caplinPruneConfig(archive))
		distance := clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Distance: slots}}
		logs := storeCaplinReduction(t, stack, distance)
		require.Equal(t, 1, strings.Count(logs, "\n"))
		require.Contains(t, logs, "Reduced Caplin retention")
		if slots == 131_072 {
			require.NotContains(t, logs, "data columns")
		} else {
			require.Contains(t, logs, "data columns older than the 131072-slot serving window are not on disk")
			require.Contains(t, logs, "this range fills as the head advances")
		}
	}
}

func TestCaplinStoredRetentionWarnsWhenBlobPruningResumes(t *testing.T) {
	for _, tc := range []struct {
		stored clparams.CaplinRetention
		want   string
	}{
		{
			stored: clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true, Slot: 9_000_000}},
			want:   "Caplin deletes blobs older than both the start slot and the serving window",
		},
		{
			stored: clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Distance: 200_000}},
			want:   "Caplin deletes expired blob folders except those kept as history",
		},
	} {
		t.Run(tc.stored.Flags(), func(t *testing.T) {
			stack := newStackWithTmpFile(t)
			runCaplinWithRetention(t, stack, caplinPruneConfig(tc.stored))
			cfg, _ := caplinConfigFromFlags(t, stack, "--caplin.blobs-no-pruning")
			logs := runCaplinWithRetention(t, stack, cfg.CaplinConfig)
			require.Contains(t, logs, "Remove the deprecated Caplin flags")
			require.Contains(t, logs, tc.want)
		})
	}
}

func TestCaplinCanKeepMoreBeforeItRuns(t *testing.T) {
	stack := newStackWithTmpFile(t)
	dirs := stack.Config().Dirs
	cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID}
	_, err := newWithCaplinLogs(t, stack, &cfg)
	require.ErrorContains(t, err, "clean tmp dir")
	require.NoDirExists(t, dirs.Chaindata)
	requireCaplinRetention(t, dirs.CaplinIndexing, &clparams.CaplinRetention{}, nil)

	archive := clparams.CaplinRetention{Blocks: true, States: true, Sidecars: clparams.CaplinFloor{Archive: true}}
	cfg.CaplinConfig = caplinPruneConfig(archive)
	_, err = newWithCaplinLogs(t, stack, &cfg)
	require.ErrorContains(t, err, "clean tmp dir")
	require.Equal(t, archive, cfg.CaplinConfig.Retention)
	requireCaplinRetention(t, dirs.CaplinIndexing, &archive, nil)

	cfg.CaplinConfig = clparams.CaplinConfig{}
	_, err = newWithCaplinLogs(t, stack, &cfg)
	require.ErrorContains(t, err, "clean tmp dir")
	require.Equal(t, archive, cfg.CaplinConfig.Retention)
	requireCaplinRetention(t, dirs.CaplinIndexing, &archive, nil)
}

func TestCaplinFailedStartKeepsOneWindow(t *testing.T) {
	stack := newStackWithTmpFile(t)
	window := clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Distance: 131_072}}
	runCaplinWithRetention(t, stack, caplinPruneConfig(window))
	cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID, CaplinConfig: caplinPruneConfig(clparams.CaplinRetention{})}
	logs, err := newWithCaplinLogs(t, stack, &cfg)
	require.ErrorContains(t, err, "clean tmp dir")
	require.Empty(t, logs)
	requireCaplinRetention(t, stack.Config().Dirs.CaplinIndexing, &window, nil)
	require.Contains(t, storeCaplinReduction(t, stack, clparams.CaplinRetention{}), "Reduced Caplin retention")
}

const engineColumnAdvice = "the --caplin.prune.* flags are ignored when engine API is enabled; --caplin.columns-keep-slots still applies and has no replacement in this mode"

func caplinConfigFromFlags(t *testing.T, stack *node.Node, flags ...string) (ethconfig.Config, string) {
	t.Helper()
	var logs strings.Builder
	previous := log.Root().GetHandler()
	log.Root().SetHandler(log.StreamHandler(&logs, log.LogfmtFormat()))
	defer log.Root().SetHandler(previous)
	cfg := ethconfig.Defaults
	cfg.WarmupKzgCtxOnInit = false
	chain, data, downloader := utils.ChainFlag, utils.DataDirFlag, utils.DownloaderAddrFlag
	engine, columns, mode := utils.CaplinUseEngineApiFlag, utils.CaplinColumnKeepSlotsFlag, utils.CaplinPruneModeFlag
	blocks, states, blobs := utils.CaplinArchiveBlocksFlag, utils.CaplinArchiveStatesFlag, utils.CaplinArchiveBlobsFlag
	immediate, noPruning := utils.CaplinImmediateBlobBackfillFlag, utils.CaplinDisableBlobPruningFlag
	app := cli.Command{
		Flags: []cli.Flag{&chain, &data, &downloader, &engine, &columns, &mode, &blocks, &states, &blobs, &immediate, &noPruning},
		Action: func(ctx context.Context, cmd *cli.Command) error {
			utils.SetEthConfig(ctx, cmd, stack.Config(), &cfg, log.New())
			return nil
		},
	}
	args := []string{"erigon", "--chain=mainnet", "--datadir=" + stack.Config().Dirs.DataDir, "--downloader.api.addr=localhost:9090"}
	require.NoError(t, app.Run(t.Context(), append(args, flags...)))
	return cfg, logs.String()
}

func TestCaplinEngineAPIIgnoresPruneFlagsWithColumnOverride(t *testing.T) {
	for _, prune := range []bool{false, true} {
		stack := newStackWithTmpFile(t)
		args := []string{"--caplin.use-engine-api", "--caplin.columns-keep-slots=1"}
		if prune {
			args = append(args, "--caplin.prune.mode=minimal")
		}
		cfg, _ := caplinConfigFromFlags(t, stack, args...)
		_, err := newWithCaplinLogs(t, stack, &cfg)
		require.Equal(t, engineColumnAdvice, cfg.CaplinConfig.RetentionAdvice, "flags: %v, start: %v", args, err)
		require.ErrorContains(t, err, "clean tmp dir")
		requireCaplinRetention(t, stack.Config().Dirs.CaplinIndexing, nil, &clparams.CaplinRetention{})
	}
}

func TestCaplinArchiveFlagsKeepSidecarDistance(t *testing.T) {
	window := clparams.CaplinFloor{Distance: 131_072}
	for _, flag := range []string{"--caplin.blocks-archive", "--caplin.states-archive"} {
		t.Run(flag, func(t *testing.T) {
			stack := newStackWithTmpFile(t)
			stored := clparams.CaplinRetention{Blocks: true, States: flag == "--caplin.states-archive", Sidecars: window}
			runCaplinWithRetention(t, stack, caplinPruneConfig(stored))
			cfg, _ := caplinConfigFromFlags(t, stack, flag)
			_, err := newWithCaplinLogs(t, stack, &cfg)
			require.ErrorContains(t, err, "clean tmp dir")
			require.Equal(t, stored, cfg.CaplinConfig.Retention)
			require.True(t, cfg.CaplinConfig.IsArchivedMode())
			requireCaplinRetention(t, stack.Config().Dirs.CaplinIndexing, &stored, nil)
		})
	}
	t.Run("add one window without prune flags", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		runCaplinWithRetention(t, stack, caplinPruneConfig(clparams.CaplinRetention{Blocks: true}))
		next := clparams.CaplinRetention{Blocks: true, Sidecars: window}
		runCaplinWithRetention(t, stack, clparams.CaplinConfig{Retention: next})
		requireCaplinRetention(t, stack.Config().Dirs.CaplinIndexing, &next, nil)
	})
}

func TestCaplinArchiveFlagsReplaceRetentionBeforeFirstRun(t *testing.T) {
	stack := newStackWithTmpFile(t)
	indexPath := stack.Config().Dirs.CaplinIndexing
	first, _ := caplinConfigFromFlags(t, stack, "--caplin.states-archive")
	_, err := newWithCaplinLogs(t, stack, &first)
	require.ErrorContains(t, err, "clean tmp dir")
	requireCaplinRetention(t, indexPath, &clparams.CaplinRetention{Blocks: true, States: true}, nil)

	blobs := clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true}}
	for start := 2; start <= 3; start++ {
		cfg, _ := caplinConfigFromFlags(t, stack, "--caplin.blobs-archive")
		_, err = newWithCaplinLogs(t, stack, &cfg)
		require.ErrorContains(t, err, "clean tmp dir", "start %d", start)
		require.Equal(t, blobs, cfg.CaplinConfig.Retention, "start %d", start)
		requireCaplinRetention(t, indexPath, &blobs, nil)
		markCaplinRan(t, indexPath)
	}
}

func TestCaplinAdviceKeepsActiveRetention(t *testing.T) {
	for _, tc := range []struct {
		first []string
		next  string
		want  string
		short string
	}{
		{
			first: []string{"--caplin.states-archive", "--caplin.blobs-immediate-backfill"},
			next:  "--caplin.blobs-immediate-backfill",
			want:  "--caplin.prune.distance=keep-all --caplin.prune.states=keep-all --caplin.prune.sidecars=131072",
			short: "--caplin.prune.sidecars=131072",
		},
		{
			first: []string{"--caplin.blobs-archive", "--caplin.blobs-no-pruning"},
			next:  "--caplin.columns-keep-slots=200000",
			want:  "--caplin.prune.distance=keep-all --caplin.prune.sidecars=keep-all",
			short: "--caplin.prune.sidecars=200000",
		},
		{
			first: []string{"--caplin.states-archive"},
			next:  "--caplin.blocks-archive",
			want:  "--caplin.prune.distance=keep-all --caplin.prune.states=keep-all",
			short: "--caplin.prune.distance=keep-all",
		},
	} {
		t.Run(tc.next, func(t *testing.T) {
			stack := newStackWithTmpFile(t)
			first, _ := caplinConfigFromFlags(t, stack, tc.first...)
			runCaplinWithRetention(t, stack, first.CaplinConfig)
			cfg, early := caplinConfigFromFlags(t, stack, tc.next)
			logs, err := newWithCaplinLogs(t, stack, &cfg)
			require.ErrorContains(t, err, "clean tmp dir")
			require.NotContains(t, early+logs, "use "+tc.short+`"`)
			require.NotContains(t, early+logs, "use "+tc.short+";")
			require.Contains(t, logs, "Deprecated Caplin flags: use "+tc.want)
		})
	}
}

func TestCaplinAdviceKeepsBlobDeletionWarning(t *testing.T) {
	stack := newStackWithTmpFile(t)
	first, _ := caplinConfigFromFlags(t, stack, "--caplin.blocks-archive", "--caplin.blobs-no-pruning")
	runCaplinWithRetention(t, stack, first.CaplinConfig)
	cfg, _ := caplinConfigFromFlags(t, stack, "--caplin.blobs-no-pruning")
	logs := runCaplinWithRetention(t, stack, cfg.CaplinConfig)
	require.Contains(t, logs, "use --caplin.prune.distance=keep-all; --caplin.blobs-no-pruning has no new form: without it, Caplin deletes expired blob folders except those kept as history")
}

func TestCaplinArchiveWarnsBeforeDroppingOlderColumns(t *testing.T) {
	for _, first := range [][]string{{"--caplin.blobs-archive"}, {"--caplin.blobs-archive", "--caplin.blobs-no-pruning"}} {
		t.Run(strings.Join(first, " "), func(t *testing.T) {
			stack := newStackWithTmpFile(t)
			cfg, _ := caplinConfigFromFlags(t, stack, first...)
			runCaplinWithRetention(t, stack, cfg.CaplinConfig)
			cfg, _ = caplinConfigFromFlags(t, stack, "--caplin.columns-keep-slots=200000")
			logs := runCaplinWithRetention(t, stack, cfg.CaplinConfig)
			require.Contains(t, logs, "--caplin.columns-keep-slots has no new form with a blob archive")
			require.Contains(t, logs, "131072")
		})
	}
}

func TestCaplinColumnOverrideOnRestart(t *testing.T) {
	columns := clparams.CaplinConfig{ColumnKeepSlots: 1, RetentionAdvice: "use no new flag; the default column window can turn lazy blob storage back on for supernodes"}
	minimal := clparams.CaplinRetention{}

	t.Run("stored minimal advice", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		runCaplinWithRetention(t, stack, clparams.CaplinConfig{})
		cfg, _ := caplinConfigFromFlags(t, stack, "--caplin.columns-keep-slots=131072")
		logs := runCaplinWithRetention(t, stack, cfg.CaplinConfig)
		require.Contains(t, logs, "the default column window can turn lazy blob storage back on for supernodes")
	})

	t.Run("reset advice with no pruning", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		runCaplinWithRetention(t, stack, clparams.CaplinConfig{})
		cfg, _ := caplinConfigFromFlags(t, stack, "--caplin.columns-keep-slots=200000", "--caplin.blobs-no-pruning")
		logs := runCaplinWithRetention(t, stack, cfg.CaplinConfig)
		require.Contains(t, logs, "need a new Caplin database")
		require.Contains(t, logs, "Caplin deletes expired blob folders except those kept as history")
	})

	t.Run("pending", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		indexPath := stack.Config().Dirs.CaplinIndexing
		for range 2 {
			runCaplinWithRetention(t, stack, columns)
			requireCaplinRetention(t, indexPath, nil, &minimal)
		}
	})

	t.Run("stored", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		indexPath := stack.Config().Dirs.CaplinIndexing
		runCaplinWithRetention(t, stack, clparams.CaplinConfig{})
		requireCaplinRetention(t, indexPath, &minimal, nil)

		cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID, CaplinConfig: columns}
		_, err := newWithCaplinLogs(t, stack, &cfg)
		require.ErrorContains(t, err, "--caplin.columns-keep-slots=1 keeps fewer data columns than the stored Caplin retention "+minimal.Flags())
		requireCaplinRetention(t, indexPath, &minimal, nil)
	})
}

func TestNewCaplinOverrideFlags(t *testing.T) {
	const advice = "use --caplin.prune.sidecars=131072; forward sync waits for missing beacon blocks back to the start of the blob serving window"
	minimal := clparams.CaplinRetention{}
	window := clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Distance: 131_072}}
	override := clparams.CaplinConfig{ImmediateBlobsBackfilling: true, RetentionAdvice: advice, AdvisedRetention: window}
	blocks := clparams.CaplinRetention{Blocks: true}
	blocksWindow := clparams.CaplinRetention{Blocks: true, Sidecars: window.Sidecars}
	archiveOverride := clparams.CaplinConfig{
		Retention: blocks, ImmediateBlobsBackfilling: true,
		RetentionAdvice:  "use --caplin.prune.distance=keep-all --caplin.prune.sidecars=131072",
		AdvisedRetention: blocksWindow,
	}
	distance := clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Distance: 300_000}}
	for _, tc := range []struct {
		name    string
		stored  clparams.CaplinRetention
		columns uint64
		refused bool
	}{
		{"stored distance, fewer columns", distance, 200_000, true},
		{"stored distance, same columns", distance, 300_000, false},
		{"stored minimal, fewer columns than the serving window", clparams.CaplinRetention{}, 131_071, true},
		{"stored minimal, the serving window", clparams.CaplinRetention{}, 131_072, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stack := newStackWithTmpFile(t)
			cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID}
			runCaplinWithRetention(t, stack, caplinPruneConfig(tc.stored))
			requireCaplinRetention(t, stack.Config().Dirs.CaplinIndexing, &tc.stored, nil)

			cfg.CaplinConfig = clparams.CaplinConfig{ColumnKeepSlots: tc.columns}
			_, err := newWithCaplinLogs(t, stack, &cfg)
			if tc.refused {
				require.ErrorContains(t, err, fmt.Sprintf("--caplin.columns-keep-slots=%d keeps fewer data columns than the stored Caplin retention %s", tc.columns, tc.stored.Flags()))
			} else {
				require.ErrorContains(t, err, "clean tmp dir")
			}
		})
	}

	t.Run("immediate backfill recommends one window", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		indexPath := stack.Config().Dirs.CaplinIndexing
		logs := runCaplinWithRetention(t, stack, override)
		require.Contains(t, logs, "Deprecated Caplin flags: "+advice)
		requireCaplinRetention(t, indexPath, nil, &minimal)
		runCaplinWithRetention(t, stack, caplinPruneConfig(window))
		requireCaplinRetention(t, indexPath, &window, nil)
	})

	t.Run("engine API override then one window", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		indexPath := stack.Config().Dirs.CaplinIndexing
		logs := runCaplinWithRetention(t, stack, clparams.CaplinConfig{
			EnableEngineAPI: true, ImmediateBlobsBackfilling: true,
			RetentionAdvice: "the --caplin.prune.* flags are ignored when engine API is enabled; --caplin.blobs-immediate-backfill still applies and has no replacement in this mode",
		})
		requireCaplinRetention(t, indexPath, nil, &minimal)
		require.Empty(t, logs)
		runCaplinWithRetention(t, stack, caplinPruneConfig(window))
		requireCaplinRetention(t, indexPath, &window, nil)
	})

	t.Run("engine API keeps the column override with stored minimal", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		runCaplinWithRetention(t, stack, clparams.CaplinConfig{})
		logs := runCaplinWithRetention(t, stack, clparams.CaplinConfig{
			EnableEngineAPI: true, ColumnKeepSlots: 200_000,
			RetentionAdvice: engineColumnAdvice,
		})
		require.Contains(t, logs, "Using stored Caplin retention")
		require.NotContains(t, logs, "Remove the deprecated Caplin flags")
	})

	t.Run("new datadir, archive flag and override", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		indexPath := stack.Config().Dirs.CaplinIndexing
		cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID}
		cfg.CaplinConfig = archiveOverride
		logs, err := newWithCaplinLogs(t, stack, &cfg)
		require.ErrorContains(t, err, "clean tmp dir")
		require.Equal(t, blocks, cfg.CaplinConfig.Retention)
		require.Contains(t, logs, "use "+blocksWindow.Flags())
		markCaplinRan(t, indexPath)
		requireCaplinRetention(t, indexPath, nil, &blocks)

		cfg.CaplinConfig = caplinPruneConfig(blocksWindow)
		_, err = newWithCaplinLogs(t, stack, &cfg)
		require.ErrorContains(t, err, "clean tmp dir")
		requireCaplinRetention(t, indexPath, &blocksWindow, nil)
	})

	t.Run("new datadir, fewer columns than the serving window", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID}
		cfg.CaplinConfig = caplinPruneConfig(minimal)
		cfg.CaplinConfig.ColumnKeepSlots = 1
		_, err := newWithCaplinLogs(t, stack, &cfg)
		require.ErrorContains(t, err, "--caplin.columns-keep-slots=1 keeps fewer data columns than the requested Caplin retention --caplin.prune.mode=minimal")
		requireCaplinRetention(t, stack.Config().Dirs.CaplinIndexing, nil, nil)
	})

	for _, tc := range []struct {
		name      string
		first     clparams.CaplinConfig
		ends      string
		caplinRan bool
	}{
		{"refused first start", clparams.CaplinConfig{EnableEngineAPI: true, ColumnKeepSlots: 1}, "--caplin.columns-keep-slots=1", false},
		{"override flag, first start ends before Caplin runs", clparams.CaplinConfig{RetentionAdvice: advice}, "clean tmp dir", false},
		{"override flag, first start runs Caplin", clparams.CaplinConfig{RetentionAdvice: advice}, "clean tmp dir", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stack := newStackWithTmpFile(t)
			indexPath := stack.Config().Dirs.CaplinIndexing
			cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID, CaplinConfig: tc.first}
			_, err := newWithCaplinLogs(t, stack, &cfg)
			require.ErrorContains(t, err, tc.ends)
			if tc.caplinRan {
				markCaplinRan(t, indexPath)
			}

			runCaplinWithRetention(t, stack, clparams.CaplinConfig{})
			requireCaplinRetention(t, indexPath, &minimal, nil)

			cfg.CaplinConfig = caplinPruneConfig(blocks)
			_, err = newWithCaplinLogs(t, stack, &cfg)
			require.ErrorContains(t, err, "cannot change Caplin retention")
		})
	}

	blobs := clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true}}
	const blobsAdvice = "use --caplin.prune.distance=keep-all --caplin.prune.sidecars=keep-all"

	blobOverride := clparams.CaplinConfig{Retention: blobs, BlobPruningDisabled: true, RetentionAdvice: blobsAdvice, AdvisedRetention: blobs}
	t.Run("plain restart promotes pending archive before Caplin runs", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		indexPath := stack.Config().Dirs.CaplinIndexing
		cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID, CaplinConfig: blobOverride}
		_, err := newWithCaplinLogs(t, stack, &cfg)
		require.ErrorContains(t, err, "clean tmp dir")
		requireCaplinRetention(t, indexPath, nil, &blobs)
		cfg.CaplinConfig = clparams.CaplinConfig{}
		_, err = newWithCaplinLogs(t, stack, &cfg)
		require.ErrorContains(t, err, "clean tmp dir")
		require.Equal(t, blobs, cfg.CaplinConfig.Retention)
		requireCaplinRetention(t, indexPath, &blobs, nil)
	})
	for _, tc := range []struct{ name, advice string }{
		{"with override", "the --caplin.prune.* flags are ignored when engine API is enabled"},
		{"without override", ""},
	} {
		t.Run("engine API refuses a pending blob archive "+tc.name, func(t *testing.T) {
			stack := newStackWithTmpFile(t)
			indexPath := stack.Config().Dirs.CaplinIndexing
			runCaplinWithRetention(t, stack, blobOverride)
			requireCaplinRetention(t, indexPath, nil, &blobs)

			cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID}
			cfg.CaplinConfig = clparams.CaplinConfig{EnableEngineAPI: true, RetentionAdvice: tc.advice}
			_, err := newWithCaplinLogs(t, stack, &cfg)
			require.ErrorContains(t, err, "--caplin.use-engine-api keeps only the minimal Caplin retention, but the datadir stores "+blobs.Flags())
			requireCaplinRetention(t, indexPath, nil, &blobs)
			runCaplinWithRetention(t, stack, blobOverride)
			requireCaplinRetention(t, indexPath, nil, &blobs)
		})
	}

	for _, first := range []clparams.CaplinConfig{archiveOverride, blobOverride} {
		t.Run("plain start keeps pending archive "+first.Retention.Flags(), func(t *testing.T) {
			stack := newStackWithTmpFile(t)
			indexPath := stack.Config().Dirs.CaplinIndexing
			runCaplinWithRetention(t, stack, first)
			requireCaplinRetention(t, indexPath, nil, &first.Retention)

			cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID}
			logs, err := newWithCaplinLogs(t, stack, &cfg)
			require.ErrorContains(t, err, "clean tmp dir")
			require.Equal(t, first.Retention, cfg.CaplinConfig.Retention)
			require.NotContains(t, logs, "Reduced Caplin retention")
			requireCaplinRetention(t, indexPath, &first.Retention, nil)
			runCaplinWithRetention(t, stack, caplinPruneConfig(first.Retention))
			requireCaplinRetention(t, indexPath, &first.Retention, nil)
		})
	}

	t.Run("same archive and override stay pending", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		indexPath := stack.Config().Dirs.CaplinIndexing
		runCaplinWithRetention(t, stack, archiveOverride)
		logs := runCaplinWithRetention(t, stack, archiveOverride)
		require.NotContains(t, logs, "Reduced Caplin retention")
		requireCaplinRetention(t, indexPath, nil, &blocks)
	})

	requirePendingRefusal := func(t *testing.T, stack *node.Node, err error, request clparams.CaplinRetention) {
		t.Helper()
		require.ErrorContains(t, err, "cannot change Caplin retention")
		require.ErrorContains(t, err, "deprecated flags")
		require.ErrorContains(t, err, minimal.Flags())
		require.ErrorContains(t, err, "requested "+request.Flags())
		require.ErrorContains(t, err, "erigon seg reset --datadir="+dir.ShellArg(stack.Config().Dirs.DataDir))
		require.NotContains(t, err.Error(), "stored")
		requireCaplinRetention(t, stack.Config().Dirs.CaplinIndexing, nil, &minimal)
	}

	t.Run("override cannot add a blob archive", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		runCaplinWithRetention(t, stack, override)
		cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID, CaplinConfig: blobOverride}
		cfg.Snapshot.ChainName = "mainnet"
		_, err := newWithCaplinLogs(t, stack, &cfg)
		requirePendingRefusal(t, stack, err, blobs)
	})

	bounded := func(slot uint64) clparams.CaplinConfig {
		r := clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true, Slot: slot}}
		return clparams.CaplinConfig{
			Retention: r, BlobPruningDisabled: true, AdvisedRetention: r,
			RetentionAdvice: "use " + r.Flags() + "; --caplin.blobs-no-pruning has no new form: without it, Caplin deletes blobs older than both the start slot and the serving window",
		}
	}
	t.Run("override keeps pending bounded archive", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		indexPath := stack.Config().Dirs.CaplinIndexing
		first := bounded(9_000_000)
		runCaplinWithRetention(t, stack, first)
		logs := runCaplinWithRetention(t, stack, override)
		require.NotContains(t, logs, "Reduced Caplin retention")
		requireCaplinRetention(t, indexPath, nil, &first.Retention)
		runCaplinWithRetention(t, stack, caplinPruneConfig(first.Retention))
		requireCaplinRetention(t, indexPath, &first.Retention, nil)
	})

	t.Run("only prune flags can raise the pending archive slot", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		indexPath := stack.Config().Dirs.CaplinIndexing
		first := bounded(9_000_000)
		runCaplinWithRetention(t, stack, first)
		next := bounded(9_500_000)
		logs := runCaplinWithRetention(t, stack, next)
		require.NotContains(t, logs, "Reduced Caplin retention")
		requireCaplinRetention(t, indexPath, nil, &first.Retention)
		logs = runCaplinWithRetention(t, stack, caplinPruneConfig(next.Retention))
		require.NotContains(t, logs, "Reduced Caplin retention")
		requireCaplinRetention(t, indexPath, nil, &first.Retention)
		logs = storeCaplinReduction(t, stack, next.Retention)
		require.Contains(t, logs, "Reduced Caplin retention")
		requireCaplinRetention(t, indexPath, &next.Retention, nil)
	})

	for _, tc := range []struct {
		name   string
		starts []clparams.CaplinConfig
	}{
		{"after override", []clparams.CaplinConfig{override}},
		{"after override then plain", []clparams.CaplinConfig{override, {}}},
		{"after plain", []clparams.CaplinConfig{{}}},
	} {
		for _, request := range []clparams.CaplinRetention{
			window,
			distance,
		} {
			t.Run(tc.name+"/"+request.Flags(), func(t *testing.T) {
				stack := newStackWithTmpFile(t)
				indexPath := stack.Config().Dirs.CaplinIndexing
				for _, start := range tc.starts {
					runCaplinWithRetention(t, stack, start)
				}
				cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID}
				cfg.Snapshot.ChainName = "mainnet"
				cfg.CaplinConfig = caplinPruneConfig(request)
				_, err := newWithCaplinLogs(t, stack, &cfg)
				if request == window {
					require.ErrorContains(t, err, "clean tmp dir")
					requireCaplinRetention(t, indexPath, &request, nil)
					return
				}
				if tc.starts[len(tc.starts)-1].RetentionAdvice != "" {
					requirePendingRefusal(t, stack, err, request)
				} else {
					require.ErrorContains(t, err, "cannot change Caplin retention")
					requireCaplinRetention(t, indexPath, &minimal, nil)
				}
			})
		}
	}

	for _, tc := range []struct {
		name        string
		first       *clparams.CaplinConfig
		replacement clparams.CaplinRetention
		blocksNote  string
	}{
		{"long column override needs a new database", nil, clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Distance: 2_000_000}}, "this also downloads and keeps all beacon blocks"},
		{"longer columns after immediate backfill", &override, clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Distance: 200_000}}, "forward sync waits for missing beacon blocks back to the start of the blob serving window"},
		{"longer columns after plain start", &clparams.CaplinConfig{}, clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Distance: 200_000}}, "forward sync waits for missing beacon blocks back to the start of the blob serving window"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stack := newStackWithTmpFile(t)
			if tc.first != nil {
				runCaplinWithRetention(t, stack, *tc.first)
			}
			replacement := tc.replacement
			logs := runCaplinWithRetention(t, stack, clparams.CaplinConfig{
				ColumnKeepSlots: replacement.Sidecars.Distance, AdvisedRetention: replacement,
				RetentionAdvice: "use " + replacement.Flags() + "; --caplin.prune.sidecars also takes all data columns and stores whole blobs; " + tc.blocksNote,
			})
			require.Contains(t, logs, "need a new Caplin database")
			require.Contains(t, logs, replacement.Flags())
			require.NotContains(t, logs, "use "+replacement.Flags())
		})
	}

	for _, stored := range []clparams.CaplinRetention{blocks, {Blocks: true, States: true}} {
		t.Run("column advice keeps "+stored.Flags(), func(t *testing.T) {
			stack := newStackWithTmpFile(t)
			runCaplinWithRetention(t, stack, caplinPruneConfig(stored))
			replacement := clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Distance: 200_000}}
			logs := runCaplinWithRetention(t, stack, clparams.CaplinConfig{
				ColumnKeepSlots: 200_000, RetentionAdvice: "use " + replacement.Flags(), AdvisedRetention: replacement,
			})
			require.Contains(t, logs, "the replacement flags "+stored.Flags()+" --caplin.prune.sidecars=200000 need a new Caplin database")
		})
	}

	t.Run("column override does not retain blocks", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		replacement := clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Distance: 2_000_000}}
		runCaplinWithRetention(t, stack, clparams.CaplinConfig{
			ColumnKeepSlots: 2_000_000, AdvisedRetention: replacement,
			RetentionAdvice: "use " + replacement.Flags() + "; --caplin.prune.sidecars also takes all data columns and stores whole blobs; this also downloads and keeps all beacon blocks",
		})
		cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID}
		cfg.Snapshot.ChainName = "mainnet"
		cfg.CaplinConfig = caplinPruneConfig(blocks)
		_, err := newWithCaplinLogs(t, stack, &cfg)
		requirePendingRefusal(t, stack, err, blocks)
	})

	t.Run("stored archive", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		archive := clparams.CaplinRetention{Blocks: true, States: true, Sidecars: clparams.CaplinFloor{Archive: true}}
		cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID}
		runCaplinWithRetention(t, stack, caplinPruneConfig(archive))
		requireCaplinRetention(t, stack.Config().Dirs.CaplinIndexing, &archive, nil)

		cfg.CaplinConfig = override
		logs, err := newWithCaplinLogs(t, stack, &cfg)
		require.ErrorContains(t, err, "clean tmp dir")
		require.Regexp(t, `lvl=warn .*Remove the deprecated Caplin flags.*stored="--caplin\.prune\.mode=archive"`, logs)
		require.NotContains(t, logs, "131072")
		requireCaplinRetention(t, stack.Config().Dirs.CaplinIndexing, &archive, nil)

		cfg.CaplinConfig = caplinPruneConfig(blocks)
		cfg.CaplinConfig.ColumnKeepSlots = 1
		_, err = newWithCaplinLogs(t, stack, &cfg)
		require.ErrorContains(t, err, "--caplin.columns-keep-slots=1 keeps fewer data columns than the requested Caplin retention "+blocks.Flags())
		requireCaplinRetention(t, stack.Config().Dirs.CaplinIndexing, &archive, nil)

		cfg.CaplinConfig = archiveOverride
		logs, err = newWithCaplinLogs(t, stack, &cfg)
		require.ErrorContains(t, err, "clean tmp dir")
		require.Equal(t, archive, cfg.CaplinConfig.Retention)
		require.NotContains(t, logs, "Reduced Caplin retention")
		require.Contains(t, logs, "Remove the deprecated Caplin flags. Without them, Caplin keeps what the stored retention keeps.")
		require.NotContains(t, logs, "this run only")
		requireCaplinRetention(t, stack.Config().Dirs.CaplinIndexing, &archive, nil)
	})

	t.Run("empty index after interrupted start", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		indexPath := stack.Config().Dirs.CaplinIndexing
		db, err := caplin1.OpenCaplinIndexDb(t.Context(), indexPath)
		require.NoError(t, err)
		db.Close()
		cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID, CaplinConfig: override}
		_, err = newWithCaplinLogs(t, stack, &cfg)
		require.ErrorContains(t, err, "clean tmp dir")
		requireCaplinRetention(t, indexPath, nil, &minimal)
	})

	t.Run("older datadir", func(t *testing.T) {
		stack := newStackWithTmpFile(t)
		indexPath := stack.Config().Dirs.CaplinIndexing
		markCaplinRan(t, indexPath)

		for _, start := range []clparams.CaplinConfig{
			{}, override, archiveOverride, {Retention: blocks, AdvisedRetention: blocks},
		} {
			logs := runCaplinWithRetention(t, stack, start)
			if start.RetentionAdvice != "" {
				require.Contains(t, logs, "Deprecated Caplin flags: "+start.RetentionAdvice)
			}
			requireCaplinRetention(t, indexPath, nil, nil)
		}

		runCaplinWithRetention(t, stack, caplinPruneConfig(blobs))
		requireCaplinRetention(t, indexPath, nil, nil)
		require.NotContains(t, storeCaplinReduction(t, stack, blobs), "Reduced Caplin retention")
	})
}

func requireCaplinRetention(t *testing.T, indexPath string, stored, pending *clparams.CaplinRetention) {
	t.Helper()
	require.DirExists(t, indexPath)
	db, err := caplin1.OpenCaplinIndexDb(t.Context(), indexPath)
	require.NoError(t, err)
	defer db.Close()
	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	got, err := beacon_indicies.ReadCaplinRetention(tx)
	require.NoError(t, err)
	require.Equal(t, stored, got)
	got, err = beacon_indicies.ReadCaplinRetentionPending(tx)
	require.NoError(t, err)
	require.Equal(t, pending, got)
}

func TestNewSkipsCaplinRetention(t *testing.T) {
	for _, tc := range []struct {
		name       string
		networkID  uint64
		internalCL bool
	}{
		{name: "external CL", networkID: chainspec.MainnetChainID},
		{name: "unsupported network", internalCL: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stack := newStackWithTmpFile(t)
			cfg := ethconfig.Config{NetworkID: tc.networkID, InternalCL: tc.internalCL}
			_, err := New(t.Context(), stack, &cfg, nil, log.New(), nil)
			require.ErrorContains(t, err, "clean tmp dir")
			require.NoDirExists(t, stack.Config().Dirs.CaplinIndexing)
		})
	}
}

func TestRemoveContents(t *testing.T) {
	tmpDirName := t.TempDir()
	//t.Logf("creating %s/root...", rootName)
	rootName := filepath.Join(tmpDirName, "root")
	err := os.Mkdir(rootName, 0o750)
	require.NoError(t, err)
	//fmt.Println("OK")
	for i := range 3 {
		outerName := filepath.Join(rootName, fmt.Sprintf("outer_%d", i+1))
		//t.Logf("creating %s... ", outerName)
		err = os.Mkdir(outerName, 0o750)
		require.NoError(t, err)
		//t.Logf("OK")
		for j := range 2 {
			innerName := filepath.Join(outerName, fmt.Sprintf("inner_%d", j+1))
			//t.Logf("creating %s... ", innerName)
			err = os.Mkdir(innerName, 0o750)
			require.NoError(t, err)
			//t.Log("OK")
			for k := range 2 {
				innestName := filepath.Join(innerName, fmt.Sprintf("innest_%d", k+1))
				//t.Logf("creating %s... ", innestName)
				err = os.Mkdir(innestName, 0o750)
				require.NoError(t, err)
				//t.Log("OK")
			}
		}
	}
	list, err := os.ReadDir(rootName)
	require.NoError(t, err)

	require.Len(t, list, 3)

	err = RemoveContents(rootName)
	require.NoError(t, err)

	list, err = os.ReadDir(rootName)
	require.NoError(t, err)

	require.Empty(t, list)
}

// MCP serves only the namespaces --http.api enables: it must not force admin, debug
// or trace on, and an empty list gives it no namespace-backed RPC methods.
func TestMCPNamespacesFollowHTTPAPI(t *testing.T) {
	for _, tc := range []struct {
		name string
		api  []string
		want []string
	}{
		{"eth only", []string{"eth"}, []string{"eth"}},
		{"debug enabled", []string{"eth", "debug"}, []string{"debug", "eth"}},
		{"empty", nil, []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := httpcfg.HttpCfg{API: tc.api}
			logger := log.New()
			apis := jsonrpc.APIList(nil, nil, nil, nil, nil, nil, freezeblocks.NewBlockReader(nil), &cfg, nil, logger, nil, nil)
			srv, err := newMCPRPCServer(apis, &cfg, logger)
			require.NoError(t, err)
			defer srv.Stop()
			client := rpc.DialInProc(srv, logger)
			defer client.Close()

			modules, err := client.SupportedModules()
			require.NoError(t, err)
			got := slices.Sorted(maps.Keys(modules))
			got = slices.DeleteFunc(got, func(ns string) bool { return ns == "rpc" })
			require.Equal(t, tc.want, got)
		})
	}
}

func TestSetUpBlockReaderRebuildsMissedAccessor(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	stateDB := temporaltest.NewTestDB(t, dirs)
	tx, sd := temporaltest.NewTestTxSD(t, stateDB)
	addr := common.Address{1}
	require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, addr[:], accounts.SerialiseV3(&accounts.Account{Nonce: 1}), config3.DefaultStepSize, nil))
	require.NoError(t, sd.Flush(t.Context(), tx))
	require.NoError(t, tx.Commit())
	require.NoError(t, stateDB.(*temporal.DB).BuildFiles(2*config3.DefaultStepSize, math.MaxUint64))
	stateDB.Close()
	accessors, err := filepath.Glob(filepath.Join(dirs.SnapDomain, "*-accounts.0-1.bt"))
	require.NoError(t, err)
	require.Len(t, accessors, 1)
	require.NoError(t, dir.RemoveFile(accessors[0]))

	chainDB := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, chainDB.Update(t.Context(), func(tx kv.RwTx) error {
		return stages.SaveStageProgress(tx, stages.Snapshots, 1)
	}))
	cfg := ethconfig.Defaults
	_, _, blockSnapshots, temporalDB, err := SetUpBlockReader(t.Context(), chainDB, dirs, &cfg, &chain.Config{ChainName: networkname.Test}, log.New(), nil)
	require.NoError(t, err)
	t.Cleanup(blockSnapshots.Close)
	t.Cleanup(temporalDB.Close)
	require.FileExists(t, accessors[0])
}

type snapshotOnSchemaCheck struct {
	kv.RwDB
	publish func()
}

func (db snapshotOnSchemaCheck) AllTables() kv.TableCfg {
	db.publish()
	return db.RwDB.AllTables()
}

func TestNewReleasesDBOnUnsupportedCommitmentFile(t *testing.T) {
	t.Setenv("ERIGON_COMMITMENT_V3", "")
	t.Cleanup(statecfg.SetCommitmentV3(true))
	dirs := datadir.New(t.TempDir())
	stack, err := node.New(t.Context(), &nodecfg.Config{Dirs: dirs}, log.New())
	require.NoError(t, err)
	defer stack.Close()
	db := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return stages.SaveStageProgress(tx, stages.Snapshots, 1)
	}))
	db.Close()
	const name = "v4.0-commitment.0-1.kv"
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, name), nil, 0o644))
	for range 2 {
		cfg := ethconfig.Defaults
		cfg.Dirs = dirs
		cfg.Snapshot.NoDownloader = true
		cfg.WarmupKzgCtxOnInit = false
		_, err = New(t.Context(), stack, &cfg, nil, log.New(), nil)
		require.ErrorIs(t, err, version.ErrVersionIsNotSupported)
		require.ErrorContains(t, err, name)
	}
}

func TestSetUpBlockReaderRefusesLateCommitmentFile(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	name := "v3.0-commitment.0-1.kv"
	if statecfg.ExperimentalCommitmentV3 {
		name = "v2.0-commitment.0-1.kv"
	}
	db := snapshotOnSchemaCheck{mdbxtest.NewTestDB(t, dbcfg.ChainDB), func() {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, name), nil, 0o644))
	}}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return stages.SaveStageProgress(tx, stages.Snapshots, 1)
	}))
	cfg := ethconfig.Defaults
	cfg.Snapshot.NoDownloader = true
	_, _, blocks, temporalDB, err := SetUpBlockReader(t.Context(), db, dirs, &cfg, &chain.Config{ChainName: networkname.Test}, log.New(), nil)
	if err == nil {
		blocks.Close()
		temporalDB.Close()
	}
	require.ErrorIs(t, err, version.ErrVersionIsNotSupported)
	require.ErrorContains(t, err, name)
}

func TestSetUpBlockReaderRefusesChaindataOfTheOtherTrie(t *testing.T) {
	for _, tc := range []struct {
		name    string
		v3      bool
		key     []byte
		wantErr string
	}{
		{"v3 on legacy state", true, commitment.KeyCommitmentState, "holds legacy commitment state, but the commitment v3 trie is selected"},
		{"legacy on v3 state", false, commitment.KeyCommitmentV3State, "holds commitment v3 state, but the legacy commitment trie is selected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(tc.v3))
			dirs := datadir.New(t.TempDir())
			chainDB := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
			t.Cleanup(chainDB.Close)
			require.NoError(t, chainDB.Update(t.Context(), func(tx kv.RwTx) error {
				return tx.Put(kv.TblCommitmentVals, append([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe}, tc.key...), []byte{1})
			}))
			cfg := ethconfig.Defaults
			cfg.Snapshot.NoDownloader = true
			_, _, blockSnapshots, temporalDB, err := SetUpBlockReader(t.Context(), chainDB, dirs, &cfg, &chain.Config{ChainName: networkname.Test}, log.New(), nil)
			if err == nil {
				blockSnapshots.Close()
				temporalDB.Close()
			}
			require.ErrorContains(t, err, tc.wantErr)
			require.ErrorContains(t, err, "`rm -rf '"+dirs.Chaindata+"'`")
		})
	}
}

func TestCommitmentHistoryMismatchReportsStoredSetting(t *testing.T) {
	for _, stored := range []bool{false, true} {
		t.Run(strconv.FormatBool(stored), func(t *testing.T) {
			_, tx := mdbxtest.NewTestTx(t)
			require.NoError(t, rawdb.WriteDBCommitmentHistoryEnabled(tx, stored))
			err := checkAndSetCommitmentHistoryFlag(tx, datadir.Dirs{}, &ethconfig.Config{KeepExecutionProofs: !stored})
			require.ErrorContains(t, err, "--prune.include-commitment-history="+strconv.FormatBool(stored))
			if stored {
				require.NotContains(t, err.Error(), "--prune.commitment-history.distance")
			} else {
				require.ErrorContains(t, err, "without --prune.commitment-history.distance")
			}
		})
	}
}
