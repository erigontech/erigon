package eth

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"maps"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cmd/caplin/caplin1"
	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto/kzg"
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

func TestNewCaplinRetention(t *testing.T) {
	stack := newStackWithTmpFile(t)
	dirs := stack.Config().Dirs
	require.NoError(t, os.MkdirAll(filepath.Dir(dirs.CaplinRetentionPath()), 0o700))
	stored := clparams.CaplinRetention{Blocks: true}
	data, err := json.Marshal(stored)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(dirs.CaplinRetentionPath(), data, 0o600))

	cfg := ethconfig.Config{InternalCL: true, NetworkID: chainspec.MainnetChainID}
	cfg.Snapshot.ChainName = "mainnet"
	_, err = New(t.Context(), stack, &cfg, nil, log.New(), nil)
	require.ErrorContains(t, err, "clean tmp dir")
	require.Equal(t, stored, cfg.CaplinConfig.Retention)

	cfg.CaplinConfig.Retention.States = true
	cfg.CaplinConfig.PruneFlagsSet = true
	_, err = New(t.Context(), stack, &cfg, nil, log.New(), nil)
	require.ErrorContains(t, err, "stored "+stored.Flags())
	require.ErrorContains(t, err, "requested "+cfg.CaplinConfig.Retention.Flags())
	require.ErrorContains(t, err, "erigon seg reset --datadir="+dir.ShellArg(dirs.DataDir)+" --chain=mainnet --caplin-blobs")
	require.NoDirExists(t, dirs.Chaindata)
	cfg.GenesisFromFile = true
	_, err = New(t.Context(), stack, &cfg, nil, log.New(), nil)
	require.ErrorContains(t, err, "new datadir")
	require.NotContains(t, err.Error(), "seg reset")
	cfg.InternalCL = false
	_, err = New(t.Context(), stack, &cfg, nil, log.New(), nil)
	require.ErrorContains(t, err, "clean tmp dir")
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

func TestNewErrorClosesDatabases(t *testing.T) {
	busy, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer busy.Close()
	dirs := datadir.New(t.TempDir())
	stack, err := node.New(t.Context(), &nodecfg.Config{
		Dirs: dirs, MdbxDBSizeLimit: datasize.GB, DisableSentry: true, PrivateApiAddr: busy.Addr().String(),
	}, log.New())
	require.NoError(t, err)
	defer stack.Close()
	for range 2 {
		cfg := ethconfig.Defaults
		cfg.Dirs = dirs
		cfg.Snapshot.NoDownloader = true
		cfg.WarmupKzgCtxOnInit = false
		cfg.StateCacheBudget = datasize.MB
		cfg.TxPool.DBDir = dirs.TxPool
		cfg.TxPool.MdbxDBSizeLimit = datasize.GB
		_, err = New(t.Context(), stack, &cfg, nil, log.New(), nil)
		require.ErrorContains(t, err, "private api")
	}
}

// kzgLog is a log handler closed by the record that ends the KZG warmup.
type kzgLog chan struct{}

func (c kzgLog) Enabled(context.Context, log.Lvl) bool { return true }

func (c kzgLog) Log(r *log.Record) error {
	if strings.HasPrefix(r.Msg, "KZG crypto context ready") {
		close(c)
	}
	return nil
}

func TestNewDoesNotLogAfterChaindataError(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Chaindata, "mdbx.dat"), bytes.Repeat([]byte{1}, 1<<20), 0o644))
	stack, err := node.New(t.Context(), &nodecfg.Config{Dirs: dirs, MdbxDBSizeLimit: datasize.GB}, log.New())
	require.NoError(t, err)
	defer stack.Close()
	warmed := make(kzgLog)
	logger := log.New()
	logger.SetHandler(warmed)
	cfg := ethconfig.Defaults
	cfg.Dirs = dirs
	cfg.WarmupKzgCtxOnInit = true
	_, err = New(t.Context(), stack, &cfg, nil, logger, nil)
	require.ErrorContains(t, err, "chaindata")
	kzg.InitKZGCtx()
	select {
	case <-warmed:
		t.Fatal("the KZG warmup outlived New")
	case <-time.After(100 * time.Millisecond):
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

func TestDevBeaconURL(t *testing.T) {
	require.Equal(t, "http://127.0.0.1:5555", devBeaconURL("", "tcp"))
	require.Equal(t, "http://127.0.0.1:5052", devBeaconURL(":5052", "tcp4"))
	require.Equal(t, "http://[::1]:5052", devBeaconURL(":5052", "tcp6"))
	require.Equal(t, "http://[::1]:5052", devBeaconURL("[::1]:5052", "tcp"))
	require.Equal(t, "http://beacon:5052", devBeaconURL("beacon:5052", "tcp"))
}
