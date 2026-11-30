package eth

import (
	"context"
	"fmt"
	"maps"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cmd/caplin/caplin1"

	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/config3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces/downloaderproto"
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

type recordingSnapshotDownloader struct {
	downloaderproto.UnimplementedDownloaderServer
	requests chan *downloaderproto.DownloadRequest
}

func (d *recordingSnapshotDownloader) Download(ctx context.Context, req *downloaderproto.DownloadRequest) (*emptypb.Empty, error) {
	if req.GetLogTarget() == "header-chain" {
		return &emptypb.Empty{}, nil
	}
	select {
	case d.requests <- req:
		return nil, status.Error(codes.InvalidArgument, "snapshot request recorded")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestEmbeddedCaplinSnapshotDownloadsUseStoredRetention(t *testing.T) {
	const env = "ERIGON_TEST_EMBEDDED_CAPLIN_RETENTION"
	if os.Getenv(env) == "" {
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
		defer cancel()
		child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestEmbeddedCaplinSnapshotDownloadsUseStoredRetention$", "-test.v")
		child.Env = append(os.Environ(), env+"=1")
		output, err := child.CombinedOutput()
		require.NoError(t, err, "%s", output)
		return
	}

	dirs := datadir.New(t.TempDir())
	indexDB, err := caplin1.OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
	require.NoError(t, err)
	err = indexDB.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteCaplinRetention(tx, clparams.CaplinRetention{Mode: clparams.CaplinPruneModeArchive})
	})
	indexDB.Close()
	require.NoError(t, err)

	files := []string{
		"v1.1-008620-008630-beaconblocks.seg",
		"v1.1-008620-008630-blobsidecars.seg",
		"caplin/v1.0-008620-008630-stateEvents.seg",
	}
	var manifest strings.Builder
	for _, name := range files {
		fmt.Fprintf(&manifest, "%q = %q\n", name, "0123456789abcdef0123456789abcdef01234567")
	}
	require.NoError(t, snapcfg.SetToml(networkname.Mainnet, []byte(manifest.String()), false))

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	downloader := &recordingSnapshotDownloader{requests: make(chan *downloaderproto.DownloadRequest, 2)}
	server := grpc.NewServer()
	downloaderproto.RegisterDownloaderServer(server, downloader)
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()

	nodeConfig := nodecfg.DefaultConfig
	nodeConfig.Dirs = dirs
	nodeConfig.DisableSentry = true
	logger := log.New()
	stack, err := node.New(t.Context(), &nodeConfig, logger)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, stack.Close()) })

	checkpoint := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		<-req.Context().Done()
	}))
	t.Cleanup(checkpoint.Close)
	clparams.ConfigurableCheckpointsURLs = []string{checkpoint.URL}

	config := ethconfig.Defaults
	config.Dirs = dirs
	config.InternalCL = true
	config.Snapshot.ChainName = networkname.Mainnet
	config.Snapshot.DownloaderAddr = listener.Addr().String()
	config.Downloader = nil
	config.TxPool.Disable = true
	backend, err := New(t.Context(), stack, &config, logger, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, backend.Stop()) })

	for _, stage := range []struct {
		name string
		sync *stagedsync.Sync
	}{
		{name: "default", sync: backend.stagedSync},
		{name: "pipeline", sync: backend.pipelineStagedSync},
	} {
		t.Run(stage.name, func(t *testing.T) {
			tx, err := backend.chainDB.BeginTemporalRw(t.Context())
			require.NoError(t, err)
			defer tx.Rollback()
			require.ErrorContains(t, stage.sync.RunSnapshots(nil, tx), "snapshot request recorded")

			select {
			case request := <-downloader.requests:
				var got []string
				for _, item := range request.GetItems() {
					got = append(got, item.GetPath())
				}
				require.ElementsMatch(t, files, got)
			default:
				t.Fatal("snapshot download request was not recorded")
			}
		})
	}
}
