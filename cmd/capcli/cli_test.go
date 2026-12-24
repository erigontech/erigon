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

package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/c2h5oh/datasize"
	mapset "github.com/deckarep/golang-set/v3"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cmd/caplin/caplin1"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/node/ethconfig"
)

// beaconAPIRequests are the request helpers of the older capcli commands, each taking the URL it requests.
func beaconAPIRequests(t *testing.T) map[string]func(uri string) error {
	return map[string]func(base string) error{
		"block": func(base string) error {
			_, err := retrieveAndSanitizeBlockFromRemoteEndpoint(t.Context(), &clparams.MainnetBeaconConfig, base, nil)
			return err
		},
		"state": func(base string) error {
			_, err := getBeaconState(t.Context(), &clparams.MainnetBeaconConfig, base, 0)
			return err
		},
		"head": func(base string) error {
			_, err := getHead(t.Context(), base)
			return err
		},
		"state root": func(base string) error {
			_, err := getStateRootAtSlot(t.Context(), base, 0)
			return err
		},
		"benchmark": func(base string) error {
			_, err := timeRequest(t.Context(), base, "application/json", "GET", "")
			return err
		},
	}
}

func TestBeaconAPIRequestsKeepTheEndpointSecretOutOfErrors(t *testing.T) {
	closed, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	host := closed.Addr().String()
	require.NoError(t, closed.Close())

	requests := beaconAPIRequests(t)
	for name, request := range requests {
		t.Run(name, func(t *testing.T) {
			err := request("http://user:pw-secret@" + host + "/path-secret")
			require.Error(t, err)
			for _, secret := range []string{"pw-secret", "path-secret", "user"} {
				require.NotContains(t, err.Error(), secret)
			}
			require.Contains(t, err.Error(), host)

			for _, malformed := range []string{"http://h/%zz/path-secret", "http://user:Ab3x/path-secret@h/"} {
				err = request(malformed)
				require.Error(t, err)
				require.NotContains(t, err.Error(), "path-secret")
				require.NotContains(t, err.Error(), "Ab3x", "a parse error quotes the malformed part")
			}
		})
	}
}

func TestBeaconAPIRequestsHandleErrorResponsesWithoutPanic(t *testing.T) {
	statusErrors := map[string]string{
		"block":      "checkpoint sync failed, bad status code 401",
		"state":      "checkpoint sync failed, bad status code 401",
		"head":       "bad status code 401",
		"state root": "bad status code 401",
		"benchmark":  "bad status code 401",
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		switch r.URL.Path {
		case "/eth/v2/debug/beacon/heads":
			_, _ = w.Write([]byte(`{"data":[{"slot":"1"}]}`))
		case "/eth/v1/beacon/states/0/root":
			_, _ = w.Write([]byte(`{"data":{"root":"0x` + strings.Repeat("0", 63) + `1"}}`))
		default:
			_, _ = w.Write([]byte(`{"code":401,"message":"unauthorized"}`))
		}
	}))
	t.Cleanup(srv.Close)

	for name, request := range beaconAPIRequests(t) {
		t.Run(name, func(t *testing.T) {
			var err error
			require.NotPanics(t, func() { err = request(srv.URL + "?apikey=query-secret") })
			require.ErrorContains(t, err, statusErrors[name])
			require.NotContains(t, err.Error(), "query-secret")
		})
	}
}

func TestMalformedResponsesErrorWithoutQuotingThePayload(t *testing.T) {
	for name, tc := range map[string]struct {
		body    string
		request func(base string) error
	}{
		"invalid hex root": {
			body:    `{"data":{"root":"0x` + "zz" + strings.Repeat("0", 62) + `"}}`,
			request: func(base string) error { _, err := getStateRootAtSlot(t.Context(), base, 0); return err },
		},
		"short root": {
			body:    `{"data":{"root":"0x1234"}}`,
			request: func(base string) error { _, err := getStateRootAtSlot(t.Context(), base, 0); return err },
		},
		"invalid slot": {
			body:    `{"data":[{"slot":"https://x/?apikey=K"}]}`,
			request: func(base string) error { _, err := getHead(t.Context(), base); return err },
		},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(tc.body))
			}))
			t.Cleanup(srv.Close)

			err := tc.request(srv.URL)
			require.Error(t, err)
			require.NotContains(t, err.Error(), "apikey")
		})
	}
}

type recordingTransport func(*http.Request) (*http.Response, error)

func (f recordingTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type recordingBody struct {
	io.ReadCloser
	closed *bool
}

func (b *recordingBody) Close() error {
	*b.closed = true
	return b.ReadCloser.Close()
}

func TestGetStateRootAtSlotReturnsZeroHashOnNotFound(t *testing.T) {
	closed := false
	original := http.DefaultTransport
	http.DefaultTransport = recordingTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusNotFound,
			Header:     http.Header{},
			Body: &recordingBody{
				ReadCloser: io.NopCloser(strings.NewReader(`{"code":404,"message":"not found"}`)),
				closed:     &closed,
			},
		}, nil
	})
	t.Cleanup(func() { http.DefaultTransport = original })

	root, err := getStateRootAtSlot(t.Context(), "http://beacon", 0)
	require.NoError(t, err)
	require.Equal(t, common.Hash{}, root)
	require.True(t, closed)
}

func TestBeaconAPIRequestsKeepTheEndpointSecretOutOfServerEchoes(t *testing.T) {
	handlers := map[string]http.HandlerFunc{
		// A malformed redirect is quoted by net/http, and a server can repeat the request's path and query in it.
		"malformed redirect": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", r.URL.Path+"/%zz?"+r.URL.RawQuery)
			w.WriteHeader(http.StatusFound)
		},
		"echoed trailer": func(w http.ResponseWriter, r *http.Request) {
			conn, buf, err := http.NewResponseController(w).Hijack()
			if err != nil {
				return
			}
			defer conn.Close()
			_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n" + r.RequestURI + "\r\n\r\n")
			_ = buf.Flush()
		},
	}
	for server, handler := range handlers {
		srv := httptest.NewServer(handler)
		t.Cleanup(srv.Close)
		t.Run(server, func(t *testing.T) {
			for name, request := range beaconAPIRequests(t) {
				t.Run(name, func(t *testing.T) {
					err := request(srv.URL + "/path-secret?apikey=query-secret")
					require.Error(t, err)
					require.NotContains(t, err.Error(), "path-secret")
					require.NotContains(t, err.Error(), "query-secret")
				})
			}
		})
	}
}

// notADatadir is a regular file: a command that touches its datadir fails on it.
func notADatadir(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	return path
}

var malformedEndpoints = []string{"beacon.example:5052/?apikey=key-secret", "ftp://beacon.example/key-secret", "http:///key-secret", "http://h/%zz/key-secret", "http://user:key-secret/x@h/", "http://:5052/key-secret"}

// A malformed --endpoint stops the fill before it touches the datadir, and the error names the flag by position so a
// key in the value stays out of it.
func TestBlobArchiveStoreFillRefusesAMalformedEndpoint(t *testing.T) {
	for _, endpoint := range malformedEndpoints {
		fill := &BlobArchiveStoreFill{
			chainCfg:     chainCfg{Chain: "mainnet"},
			outputFolder: outputFolder{Datadir: notADatadir(t)},
			Endpoints:    []string{"https://beacon.example", endpoint},
		}
		err := fill.Run(t.Context())
		require.ErrorContains(t, err, "--endpoint 2", endpoint)
		require.NotContains(t, err.Error(), "key-secret")
	}
}

func TestChainEndpointRefusesAMalformedEndpoint(t *testing.T) {
	for _, endpoint := range malformedEndpoints {
		chain := &ChainEndpoint{chainCfg: chainCfg{Chain: "mainnet"}, outputFolder: outputFolder{Datadir: notADatadir(t)}, Endpoint: endpoint}
		err := chain.Run(t.Context())
		require.ErrorContains(t, err, "--endpoint", endpoint)
		require.NotContains(t, err.Error(), "key-secret")
	}
}

// TestHandleCheckersDetectOpenResources verifies that the cross-platform MDBX probe and
// Linux /proc/self checks catch open Caplin DB and snapshot handles before Close(), and
// clear once closed without cancelling the parent context.
func TestHandleCheckersDetectOpenResources(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	dirs := datadir.New(t.TempDir())
	writeCapcliSnapshotSegment(t, dirs, snaptype.BeaconBlocks, 0, snaptype.CaplinMergeLimit, func(uint64) []byte { return []byte{1} })

	_, _, closeDBs, err := caplin1.OpenCaplinDatabase(ctx, dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	require.NoError(t, err)
	closedDB := false
	defer func() {
		if !closedDB {
			closeDBs()
		}
	}()

	_, beaconConfig, _, err := clparams.GetConfigsByNetworkName(networkname.Mainnet)
	require.NoError(t, err)
	freezingCfg := ethconfig.Defaults.Snapshot
	freezingCfg.ChainName = networkname.Mainnet
	csn := freezeblocks.NewCaplinSnapshots(freezingCfg, beaconConfig, dirs, log.Root())
	require.NoError(t, csn.OpenFolder())
	closedSnap := false
	defer func() {
		if !closedSnap {
			csn.Close()
		}
	}()

	if runtime.GOOS == "linux" {
		require.NotEmpty(t, openPathsUnder(t, dirs.CaplinIndexing), "expected open handles for CaplinIndexing while db is open")
		require.NotEmpty(t, openPathsUnder(t, dirs.Snap), "expected open handles for Snap while csn is open")
	}
	probeWhileOpen, err := mdbx.New(dbcfg.CaplinDB, log.New()).Path(dirs.CaplinIndexing).Exclusive(true).Open(ctx)
	if err == nil {
		probeWhileOpen.Close()
	}
	require.Error(t, err, "expected Exclusive(true) to reject already-open MDBX")

	csn.Close()
	closedSnap = true
	closeDBs()
	closedDB = true

	// Assert BEFORE cancel() so we prove Close() released handles rather than ctx cancellation.
	assertMDBXClosed(t, dbcfg.CaplinDB, dirs.CaplinIndexing)
	assertMDBXClosed(t, dbcfg.CaplinDB, filepath.Join(dirs.CaplinBlobs, "chaindata"))
	assertDirHandlesClosed(t, dirs.Snap)
}

func TestCommandsCloseHandlesBeforeContextCancel(t *testing.T) {
	dummyWord := func(uint64) []byte { return []byte{1} }

	type commandCase struct {
		name          string
		wantErr       bool
		needSalt      bool
		needBeaconSeg bool
		needBlobSeg   bool
		needStateSeg  bool
		needEL        bool
		prepare       func(t *testing.T, ctx context.Context, dirs datadir.Dirs)
		afterRun      func(t *testing.T, err error)
		run           func(t *testing.T, ctx context.Context, dirs datadir.Dirs) error
	}

	var checkpointHit atomic.Bool

	cases := []commandCase{
		{
			name:     "DumpSnapshots",
			needSalt: true,
			run: func(t *testing.T, ctx context.Context, dirs datadir.Dirs) error {
				cmd := &DumpSnapshots{
					chainCfg:     chainCfg{Chain: networkname.Mainnet},
					outputFolder: outputFolder{Datadir: dirs.DataDir},
				}
				return cmd.Run(ctx)
			},
		},
		{
			name:          "CheckSnapshots",
			wantErr:       true,
			needBeaconSeg: true,
			run: func(t *testing.T, ctx context.Context, dirs datadir.Dirs) error {
				cmd := &CheckSnapshots{
					chainCfg:     chainCfg{Chain: networkname.Mainnet},
					outputFolder: outputFolder{Datadir: dirs.DataDir},
				}
				return cmd.Run(ctx)
			},
		},
		{
			name:          "LoopSnapshots",
			needBeaconSeg: true,
			run: func(t *testing.T, ctx context.Context, dirs datadir.Dirs) error {
				cmd := &LoopSnapshots{
					chainCfg:     chainCfg{Chain: networkname.Mainnet},
					outputFolder: outputFolder{Datadir: dirs.DataDir},
				}
				return cmd.Run(ctx)
			},
		},
		{
			name:          "RetrieveHistoricalState",
			wantErr:       true,
			needBeaconSeg: true,
			needStateSeg:  true,
			needEL:        true,
			prepare: func(t *testing.T, ctx context.Context, dirs datadir.Dirs) {
				checkpointHit.Store(false)
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					checkpointHit.Store(true)
					http.NotFound(w, r)
				}))
				t.Cleanup(srv.Close)
				prevURLs := clparams.ConfigurableCheckpointsURLs
				clparams.ConfigurableCheckpointsURLs = []string{srv.URL}
				t.Cleanup(func() {
					clparams.ConfigurableCheckpointsURLs = prevURLs
				})
			},
			afterRun: func(t *testing.T, err error) {
				require.True(t, checkpointHit.Load(), "expected RetrieveHistoricalState to reach checkpoint sync after opening all DBs and snapshot folders (got err=%v)", err)
			},
			run: func(t *testing.T, ctx context.Context, dirs datadir.Dirs) error {
				cmd := &RetrieveHistoricalState{
					chainCfg:     chainCfg{Chain: networkname.Mainnet},
					outputFolder: outputFolder{Datadir: dirs.DataDir},
				}
				return cmd.Run(ctx)
			},
		},
		{
			name:          "BlobArchiveStoreCheck",
			needBeaconSeg: true,
			needBlobSeg:   true,
			run: func(t *testing.T, ctx context.Context, dirs datadir.Dirs) error {
				cmd := &BlobArchiveStoreCheck{
					chainCfg:     chainCfg{Chain: networkname.Mainnet},
					outputFolder: outputFolder{Datadir: dirs.DataDir},
				}
				return cmd.Run(ctx)
			},
		},
		{
			name:          "DumpBlobsSnapshots",
			needSalt:      true,
			needBeaconSeg: true,
			run: func(t *testing.T, ctx context.Context, dirs datadir.Dirs) error {
				cmd := &DumpBlobsSnapshots{
					chainCfg:     chainCfg{Chain: networkname.Mainnet},
					outputFolder: outputFolder{Datadir: dirs.DataDir},
				}
				return cmd.Run(ctx)
			},
		},
		{
			name:          "CheckBlobsSnapshots",
			needBeaconSeg: true,
			needBlobSeg:   true,
			run: func(t *testing.T, ctx context.Context, dirs datadir.Dirs) error {
				cmd := &CheckBlobsSnapshots{
					chainCfg:     chainCfg{Chain: networkname.Mainnet},
					outputFolder: outputFolder{Datadir: dirs.DataDir},
				}
				return cmd.Run(ctx)
			},
		},
		{
			name:          "CheckBlobsSnapshotsCount",
			needBeaconSeg: true,
			needBlobSeg:   true,
			run: func(t *testing.T, ctx context.Context, dirs datadir.Dirs) error {
				cmd := &CheckBlobsSnapshotsCount{
					chainCfg:     chainCfg{Chain: networkname.Mainnet},
					outputFolder: outputFolder{Datadir: dirs.DataDir},
				}
				return cmd.Run(ctx)
			},
		},
		{
			name:          "DumpBlobsSnapshotsToStore",
			needBeaconSeg: true,
			needBlobSeg:   true,
			run: func(t *testing.T, ctx context.Context, dirs datadir.Dirs) error {
				cmd := &DumpBlobsSnapshotsToStore{
					chainCfg:     chainCfg{Chain: networkname.Mainnet},
					outputFolder: outputFolder{Datadir: dirs.DataDir},
				}
				return cmd.Run(ctx)
			},
		},
		{
			name:         "DumpStateSnapshots",
			needSalt:     true,
			needStateSeg: true,
			run: func(t *testing.T, ctx context.Context, dirs datadir.Dirs) error {
				cmd := &DumpStateSnapshots{
					chainCfg:     chainCfg{Chain: networkname.Mainnet},
					outputFolder: outputFolder{Datadir: dirs.DataDir},
					StepSize:     snaptype.CaplinMergeLimit,
				}
				return cmd.Run(ctx)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			dirs := datadir.New(t.TempDir())
			if tc.needSalt {
				_, err := snaptype.LoadSalt(dirs.Snap, true, log.New())
				require.NoError(t, err)
			}
			if tc.needBeaconSeg {
				writeCapcliSnapshotSegment(t, dirs, snaptype.BeaconBlocks, 0, snaptype.CaplinMergeLimit, dummyWord)
			}
			if tc.needBlobSeg {
				writeCapcliSnapshotSegment(t, dirs, snaptype.BlobSidecars, 0, snaptype.CaplinMergeLimit, dummyWord)
			}
			if tc.needStateSeg {
				writeCaplinStateSnapshotFixture(t, dirs, kv.BlockRoot, 0, snaptype.CaplinMergeLimit)
			}
			if tc.needEL {
				_, err := dbstate.GetStateIndicesSalt(dirs, true, log.New())
				require.NoError(t, err)
				writeELHeaderSnapshotFixture(t, dirs, 0, snaptype.CaplinMergeLimit)
				chainDB, err := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).Open(ctx)
				require.NoError(t, err)
				chainDB.Close()
			}
			if tc.prepare != nil {
				tc.prepare(t, ctx, dirs)
			}

			err := tc.run(t, ctx, dirs)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			if tc.afterRun != nil {
				tc.afterRun(t, err)
			}

			// Verify handles are closed BEFORE ctx is cancelled.
			assertMDBXClosed(t, dbcfg.CaplinDB, dirs.CaplinIndexing)
			assertMDBXClosed(t, dbcfg.CaplinDB, filepath.Join(dirs.CaplinBlobs, "chaindata"))
			if tc.needEL {
				assertMDBXClosed(t, dbcfg.ChainDB, dirs.Chaindata)
			}
			assertDirHandlesClosed(t, dirs.Snap)
		})
	}
}

func TestCaplinDumpCommandsIndexAsTheNodeRebuildDoes(t *testing.T) {
	newDirs := func(t *testing.T) datadir.Dirs {
		dirs := datadir.New(t.TempDir())
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, "salt-blocks.txt"), []byte{0, 0, 0, 1}, 0o644))
		return dirs
	}
	rebuildBlockAndBlobIndexes := func(t *testing.T, dirs datadir.Dirs) error {
		sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
		defer sn.Close()
		return sn.BuildMissingIndices(t.Context(), log.New())
	}
	t.Run("DumpSnapshots", func(t *testing.T) {
		dirs := newDirs(t)
		func() {
			db, err := openCaplinDB(t.Context(), dirs.CaplinIndexing, false)
			require.NoError(t, err)
			defer db.Close()
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				var parent common.Hash
				for slot := uint64(0); slot < snaptype.CaplinMergeLimit; slot += 1000 {
					root := common.Hash{byte(slot/1000 + 1)}
					require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot, root))
					require.NoError(t, beacon_indicies.WriteParentBlockRoot(tx, root, parent))
					require.NoError(t, tx.Put(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, root), []byte{1}))
					parent = root
				}
				return nil
			}))
		}()
		cmd := &DumpSnapshots{
			chainCfg:     chainCfg{Chain: networkname.Mainnet},
			outputFolder: outputFolder{Datadir: dirs.DataDir},
			To:           snaptype.CaplinMergeLimit,
		}
		require.NoError(t, cmd.Run(t.Context()))
		requireRebuildWritesEqualIndexes(t, filepath.Join(dirs.Snap, "*-beaconblocks.idx"), func() error {
			return rebuildBlockAndBlobIndexes(t, dirs)
		})
	})
	t.Run("DumpBlobsSnapshots", func(t *testing.T) {
		dirs := newDirs(t)
		writeCapcliSnapshotSegment(t, dirs, snaptype.BeaconBlocks, fillTestSlot, fillTestSlot+snaptype.CaplinMergeLimit, func(uint64) []byte { return nil })
		cmd := &DumpBlobsSnapshots{
			chainCfg:     chainCfg{Chain: networkname.Mainnet},
			outputFolder: outputFolder{Datadir: dirs.DataDir},
			From:         fillTestSlot,
			To:           fillTestSlot + snaptype.CaplinMergeLimit,
		}
		require.NoError(t, cmd.Run(t.Context()))
		requireRebuildWritesEqualIndexes(t, filepath.Join(dirs.Snap, "*-blocksidecars.idx"), func() error {
			return rebuildBlockAndBlobIndexes(t, dirs)
		})
	})
	t.Run("DumpStateSnapshots", func(t *testing.T) {
		dirs := newDirs(t)
		cmd := &DumpStateSnapshots{
			chainCfg:     chainCfg{Chain: networkname.Mainnet},
			outputFolder: outputFolder{Datadir: dirs.DataDir},
			To:           1000,
			StepSize:     1000,
		}
		require.NoError(t, cmd.Run(t.Context()))
		requireRebuildWritesEqualIndexes(t, filepath.Join(dirs.SnapCaplin, "*.idx"), func() error {
			sn := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, snapshotsync.MakeCaplinStateSnapshotsTypes(nil, &clparams.MainnetBeaconConfig), log.New())
			defer sn.Close()
			if err := sn.OpenFolder(); err != nil {
				return err
			}
			return sn.BuildMissingIndices(t.Context(), log.New())
		})
	})
}

func requireRebuildWritesEqualIndexes(t *testing.T, pattern string, rebuild func() error) {
	t.Helper()
	indexSalt := func(file string) uint32 {
		idx, err := recsplit.OpenIndex(file)
		require.NoError(t, err)
		defer idx.Close()
		return idx.Salt()
	}
	files, err := filepath.Glob(pattern)
	require.NoError(t, err)
	require.NotEmpty(t, files, pattern)
	dumped := make(map[string][]byte, len(files))
	for _, file := range files {
		require.Equal(t, uint32(1), indexSalt(file), filepath.Base(file))
		dumped[file], err = os.ReadFile(file)
		require.NoError(t, err)
		require.NoError(t, dir.RemoveFile(file))
	}
	require.NoError(t, rebuild())
	for _, file := range files {
		rebuilt, err := os.ReadFile(file)
		require.NoError(t, err)
		require.True(t, bytes.Equal(dumped[file], rebuilt), "%s: the node rebuild (salt %d) differs from the dump (salt 1)", filepath.Base(file), indexSalt(file))
	}
}

func assertMDBXClosed(t *testing.T, label kv.Label, path string) {
	t.Helper()
	assertDirHandlesClosed(t, path)

	probe, err := mdbx.New(label, log.New()).Path(path).Exclusive(true).Open(t.Context())
	require.NoError(t, err, "expected MDBX at %s to be closed before ctx cancellation", path)
	probe.Close()
}

func assertDirHandlesClosed(t *testing.T, root string) {
	t.Helper()
	if runtime.GOOS == "linux" {
		require.Empty(t, openPathsUnder(t, root), "expected zero open fds/mmaps under %s before ctx cancellation", root)
	}
	if runtime.GOOS == "windows" {
		require.NoError(t, dir.RemoveAll(root), "expected %s to be removable on Windows before ctx cancellation", root)
	}
}

func openPathsUnder(t *testing.T, root string) []string {
	t.Helper()
	cleanRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		cleanRoot = filepath.Clean(root)
	}
	prefix := cleanRoot + string(filepath.Separator)
	matchesPath := func(p string) bool {
		p = strings.TrimSuffix(p, " (deleted)")
		if resolved, err := filepath.EvalSymlinks(p); err == nil {
			p = resolved
		}
		p = filepath.Clean(p)
		return p == cleanRoot || strings.HasPrefix(p, prefix)
	}

	var leaks []string
	const procFDDir = "/proc/self/fd"
	fdEntries, err := os.ReadDir(procFDDir)
	require.NoError(t, err)
	for _, entry := range fdEntries {
		target, err := os.Readlink(procFDDir + "/" + entry.Name())
		if err != nil {
			continue
		}
		if matchesPath(target) {
			leaks = append(leaks, "fd:"+entry.Name()+"->"+target)
		}
	}

	mapsData, err := os.ReadFile("/proc/self/maps")
	require.NoError(t, err)
	for line := range strings.SplitSeq(string(mapsData), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 6 {
			continue
		}
		pathField := strings.Join(fields[5:], " ")
		if matchesPath(pathField) {
			leaks = append(leaks, "mmap:"+pathField)
		}
	}
	return leaks
}

func writeELHeaderSnapshotFixture(t *testing.T, dirs datadir.Dirs, from, to uint64) {
	t.Helper()
	name := snaptype2.Headers.Enum()
	headerVer := snaptype2.Headers.Versions().Current
	idxVer := snaptype2.Indexes.HeaderHash.Version.Current
	segPath := filepath.Join(dirs.Snap, snaptype.SegmentFileName(headerVer, from, to, name))
	idxPath := filepath.Join(dirs.Snap, snaptype.IdxFileName(idxVer, from, to, name.String()))
	writeRecSplitSegmentFixture(t, segPath, idxPath, dirs.Tmp, 0)
}

func writeCaplinStateSnapshotFixture(t *testing.T, dirs datadir.Dirs, table string, from, to uint64) {
	t.Helper()
	segName := strings.ReplaceAll(snaptype.BeaconBlocks.FileName(version.ZeroVersion, from, to), "beaconblocks", table)
	segPath := filepath.Join(dirs.SnapCaplin, segName)
	idxPath := strings.TrimSuffix(segPath, ".seg") + ".idx"
	writeRecSplitSegmentFixture(t, segPath, idxPath, dirs.Tmp, from)
}

func writeRecSplitSegmentFixture(t *testing.T, segPath, idxPath, tmpDir string, baseDataID uint64) {
	t.Helper()
	logger := log.New()
	compressCfg := seg.DefaultCfg
	compressCfg.MinPatternScore = 100
	c, err := seg.NewCompressor(t.Context(), "test", segPath, tmpDir, compressCfg, log.LvlDebug, logger)
	require.NoError(t, err)
	defer c.Close()
	c.DisableFsync()
	require.NoError(t, c.AddWord([]byte{1}))
	require.NoError(t, c.Compress())

	idx, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
		KeyCount:   1,
		BucketSize: 10,
		TmpDir:     tmpDir,
		IndexFile:  idxPath,
		LeafSize:   8,
		BaseDataID: baseDataID,
	}, logger)
	require.NoError(t, err)
	defer idx.Close()
	idx.DisableFsync()
	require.NoError(t, idx.AddKey([]byte{1}, 0))
	require.NoError(t, idx.Build(t.Context()))
}

func TestCommandsBuildRequestURLsFromTheEndpointQuery(t *testing.T) {
	_, beaconConfig, _, err := clparams.GetConfigsByNetworkName(networkname.Mainnet)
	require.NoError(t, err)
	head := cltypes.NewSignedBeaconBlock(beaconConfig, clparams.Phase0Version)
	head.Block.Slot = 100
	head.Block.ParentRoot = common.Hash{1}
	headSSZ, err := head.EncodeSSZ(nil)
	require.NoError(t, err)

	requests := mapset.NewSet[string]()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(r.RequestURI)
		switch {
		case strings.HasSuffix(r.URL.Path, "/eth/v2/debug/beacon/heads"):
			_, _ = w.Write([]byte(`{"data":[{"slot":"100"}]}`))
		case strings.HasSuffix(r.URL.Path, "/states/0/root"):
			_, _ = w.Write([]byte(`{"data":{"root":"0x0000000000000000000000000000000000000000000000000000000000000001"}}`))
		case strings.HasSuffix(r.URL.Path, "/eth/v2/beacon/blocks/head"):
			_, _ = w.Write(headSSZ)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	endpoint := srv.URL + "/?apikey=K"
	prefixedEndpoint := srv.URL + "/prefix/?apikey=K"

	t.Run("ArchiveSanitizer base query", func(t *testing.T) {
		a := &ArchiveSanitizer{
			chainCfg:     chainCfg{Chain: networkname.Mainnet},
			BeaconApiURL: endpoint,
			IntervalSlot: 50,
		}
		err := a.Run(t.Context())
		require.Error(t, err, "the state request gets a 404; the URL is what this test pins")
		require.True(t, requests.ContainsOne("/eth/v2/debug/beacon/heads?apikey=K"))
		require.True(t, requests.ContainsOne("/eth/v1/beacon/states/0/root?apikey=K"))
		require.True(t, requests.ContainsOne("/eth/v2/debug/beacon/states/0?apikey=K"))
	})

	t.Run("BenchmarkNode base query", func(t *testing.T) {
		b := &BenchmarkNode{
			chainCfg: chainCfg{Chain: networkname.Mainnet},
			BaseURL:  endpoint,
			Endpoint: "/eth/v1/beacon/states/{slot}/validators",
			OutCSV:   filepath.Join(t.TempDir(), "out.csv"),
		}
		require.NoError(t, b.Run(t.Context()))
		require.True(t, requests.ContainsOne("/eth/v1/beacon/states/0/validators?apikey=K"))
	})

	t.Run("BenchmarkNode template query", func(t *testing.T) {
		b := &BenchmarkNode{
			chainCfg: chainCfg{Chain: networkname.Mainnet},
			BaseURL:  prefixedEndpoint,
			Endpoint: "/validators?id=42",
			OutCSV:   filepath.Join(t.TempDir(), "out.csv"),
		}
		require.NoError(t, b.Run(t.Context()))
		require.True(t, requests.ContainsOne("/prefix/validators?apikey=K&id=42"))
	})

	t.Run("BenchmarkNode template invalid escape", func(t *testing.T) {
		b := &BenchmarkNode{
			chainCfg: chainCfg{Chain: networkname.Mainnet},
			BaseURL:  prefixedEndpoint,
			Endpoint: "/eth/%zz",
			OutCSV:   filepath.Join(t.TempDir(), "out.csv"),
		}
		require.Error(t, b.Run(t.Context()))
	})

	t.Run("BenchmarkNode template trailing slash", func(t *testing.T) {
		b := &BenchmarkNode{
			chainCfg: chainCfg{Chain: networkname.Mainnet},
			BaseURL:  srv.URL + "/prefix",
			Endpoint: "/",
			OutCSV:   filepath.Join(t.TempDir(), "out.csv"),
		}
		require.NoError(t, b.Run(t.Context()))
		require.True(t, requests.ContainsOne("/prefix/"))
	})

	t.Run("ChainEndpoint base query", func(t *testing.T) {
		c := &ChainEndpoint{
			chainCfg:     chainCfg{Chain: networkname.Mainnet},
			outputFolder: outputFolder{Datadir: t.TempDir()},
			Endpoint:     prefixedEndpoint,
		}
		err := c.Run(t.Context())
		require.Error(t, err, "the parent-block request gets a 404; the URLs are what this test pins")
		require.True(t, requests.ContainsOne("/prefix/eth/v2/beacon/blocks/head?apikey=K"))
		require.True(t, requests.ContainsOne("/prefix/eth/v2/beacon/blocks/0x0100000000000000000000000000000000000000000000000000000000000000?apikey=K"))
	})
}

func runCompareRoots(t *testing.T, ref, target, from, to string) (string, error) {
	t.Helper()
	app := &cli.Command{Name: "capcli", Commands: commands()}
	require.NotNil(t, app.Command("compare-roots"))
	out := filepath.Join(t.TempDir(), "roots.csv")
	err := app.Run(t.Context(), []string{
		"capcli", "compare-roots", "--ref", ref, "--target", target,
		"--from", from, "--to", to, "--out-csv", out,
	})
	return out, err
}

func readRootCSV(t *testing.T, out string) [][]string {
	t.Helper()
	f, err := os.Open(out)
	require.NoError(t, err)
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	require.NoError(t, err)
	return rows
}

func TestCompareRoots(t *testing.T) {
	root := "0x" + strings.Repeat("a", 64)
	var paths []string
	original := http.DefaultClient
	http.DefaultClient = &http.Client{Transport: recordingTransport(func(r *http.Request) (*http.Response, error) {
		paths = append(paths, r.URL.String())
		time.Sleep(time.Duration(len(paths)) * time.Microsecond)
		body := `{"data":{"root":"` + root + `"}}`
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}
	t.Cleanup(func() { http.DefaultClient = original })
	synctest.Test(t, func(t *testing.T) {
		out, err := runCompareRoots(t, "http://ref", "http://target", "7", "9")
		require.NoError(t, err)
		require.Equal(t, [][]string{
			{"slot", "result", "ref_root", "target_root", "ref_ns", "target_ns"},
			{"7", "match", root, root, "1000", "2000"},
			{"8", "match", root, root, "4000", "3000"},
		}, readRootCSV(t, out))
	})
	require.Equal(t, []string{
		"http://ref/eth/v1/beacon/states/7/root", "http://target/eth/v1/beacon/states/7/root",
		"http://target/eth/v1/beacon/states/8/root", "http://ref/eth/v1/beacon/states/8/root",
	}, paths)
}

func TestCompareRootsValidatesEndpointsBeforeWriting(t *testing.T) {
	for _, tc := range []struct{ flag, ref, target string }{
		{"--ref", "http://h/%zz/key-secret", "http://target"},
		{"--target", "http://ref", "http://:5052/key-secret"},
	} {
		t.Run(tc.flag, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "roots.csv")
			require.NoError(t, os.WriteFile(out, []byte("previous report"), 0o600))
			c := CompareRoots{Ref: tc.ref, Target: tc.target, To: 1, OutCSV: out}
			err := c.Run(t.Context())
			data, readErr := os.ReadFile(out)
			require.NoError(t, readErr)
			require.Equal(t, "previous report", string(data))
			require.ErrorContains(t, err, tc.flag)
			require.NotContains(t, err.Error(), "key-secret")
		})
	}
}

func TestCompareRootsReportsEverySlot(t *testing.T) {
	a, b := "0x"+strings.Repeat("a", 64), "0x"+strings.Repeat("b", 64)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		root := a
		switch r.URL.Path {
		case "/target/eth/v1/beacon/states/0/root":
			root = b
		case "/target/eth/v1/beacon/states/1/root", "/target/eth/v1/beacon/states/2/root",
			"/ref/eth/v1/beacon/states/2/root", "/ref/eth/v1/beacon/states/3/root":
			http.NotFound(w, r)
			return
		case "/target/eth/v1/beacon/states/5/root":
			root = "0x" + strings.Repeat("0", 64)
		case "/ref/eth/v1/beacon/states/6/root":
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, `{"data":{"root":"`+root+`"}}`)
	}))
	t.Cleanup(srv.Close)
	ref, target := srv.URL+"/ref", srv.URL+"/target"
	out, err := runCompareRoots(t, ref, target, "0", "5")
	require.ErrorContains(t, err, "1 mismatched, 3 missing")
	rows := readRootCSV(t, out)
	require.Len(t, rows, 6)
	require.Equal(t, []string{"0", "mismatch", a, b}, rows[1][:4])
	require.Equal(t, []string{"1", "missing", a, ""}, rows[2][:4])
	require.Equal(t, []string{"2", "missing", "", ""}, rows[3][:4])
	require.Equal(t, []string{"3", "missing", "", a}, rows[4][:4])
	require.Equal(t, []string{"4", "match", a, a}, rows[5][:4])

	_, err = runCompareRoots(t, ref, target, "0", "1")
	require.ErrorContains(t, err, "1 mismatched, 0 missing")
	_, err = runCompareRoots(t, ref, target, "1", "2")
	require.ErrorContains(t, err, "0 mismatched, 1 missing")
	_, err = runCompareRoots(t, ref, target, "5", "6")
	require.ErrorContains(t, err, "target: beacon eth/v1/beacon/states/5/root: no state root found")
	_, err = runCompareRoots(t, ref, target, "6", "7")
	require.ErrorContains(t, err, "ref: beacon eth/v1/beacon/states/6/root: bad status code 503")
	out, err = runCompareRoots(t, ref, target, "7", "7")
	require.ErrorContains(t, err, "--from must be less than --to")
	require.NoFileExists(t, out)
}

func TestBeaconAPITypedResponses(t *testing.T) {
	rootText := "0x" + strings.Repeat("0", 63) + "1"
	for _, tc := range []struct {
		name string
		body string
		want common.Hash
	}{
		{"plain", `{"data":{"root":"` + rootText + `"}}`, common.Hash{31: 1}},
		{"escaped prefix", `{"data":{"root":"\u0030x` + strings.Repeat("0", 63) + `1"}}`, common.Hash{31: 1}},
		{"escaped digit", `{"data":{"root":"0x` + strings.Repeat("0", 63) + `\u0031"}}`, common.Hash{31: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/eth/v2/debug/beacon/heads" {
					_, _ = w.Write([]byte(`{"data":[{"slot":"12345"}]}`))
					return
				}
				_, _ = w.Write([]byte(tc.body))
			}))
			t.Cleanup(srv.Close)
			slot, err := getHead(t.Context(), srv.URL)
			require.NoError(t, err)
			require.Equal(t, uint64(12345), slot)
			root, err := getStateRootAtSlot(t.Context(), srv.URL, slot)
			require.NoError(t, err)
			require.Equal(t, tc.want, root)
		})
	}
}

func TestBeaconAPIEmptyData(t *testing.T) {
	for _, tc := range []struct {
		name    string
		body    string
		request func(string) error
		want    string
		rootErr bool
	}{
		{"head", `{"data":[]}`, func(base string) error { _, err := getHead(t.Context(), base); return err }, "beacon eth/v2/debug/beacon/heads: no head found", false},
		{"invalid head slot", `{"data":[{"slot":"query-secret"}]}`, func(base string) error { _, err := getHead(t.Context(), base); return err }, "beacon eth/v2/debug/beacon/heads: invalid beacon head slot", false},
		{"missing root", `{"data":{}}`, func(base string) error { _, err := getStateRootAtSlot(t.Context(), base, 42); return err }, "beacon eth/v1/beacon/states/42/root: no state root found", true},
		{"empty root", `{"data":{"root":""}}`, func(base string) error { _, err := getStateRootAtSlot(t.Context(), base, 42); return err }, "beacon eth/v1/beacon/states/42/root: no state root found", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(tc.body)) }))
			t.Cleanup(srv.Close)
			err := tc.request(srv.URL + "?apikey=query-secret")
			if tc.rootErr {
				require.ErrorIs(t, err, errNoStateRoot)
			}
			require.ErrorContains(t, err, tc.want)
			require.NotContains(t, err.Error(), "query-secret")
			require.NotContains(t, err.Error(), srv.URL)
		})
	}
}

func TestBeaconAPIErrorContext(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		request func(string) error
		path    string
	}{
		{"head status", http.StatusUnauthorized, func(base string) error { _, err := getHead(t.Context(), base); return err }, "eth/v2/debug/beacon/heads"},
		{"root status", http.StatusUnauthorized, func(base string) error { _, err := getStateRootAtSlot(t.Context(), base, 42); return err }, "eth/v1/beacon/states/42/root"},
		{"head empty", http.StatusOK, func(base string) error { _, err := getHead(t.Context(), base); return err }, "eth/v2/debug/beacon/heads"},
		{"root empty", http.StatusOK, func(base string) error { _, err := getStateRootAtSlot(t.Context(), base, 42); return err }, "eth/v1/beacon/states/42/root"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(tc.status) }))
			t.Cleanup(srv.Close)
			err := tc.request(srv.URL + "?apikey=query-secret")
			require.ErrorContains(t, err, "beacon "+tc.path+": ")
			require.NotContains(t, err.Error(), "query-secret")
			require.NotContains(t, err.Error(), srv.URL)
		})
	}
}

func TestBeaconAPIUsesDefaultClient(t *testing.T) {
	original := http.DefaultClient
	http.DefaultClient = &http.Client{Transport: recordingTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"data":[{"slot":"12345"}]}`))}, nil
	})}
	t.Cleanup(func() { http.DefaultClient = original })
	slot, err := getHead(t.Context(), "http://beacon")
	require.NoError(t, err)
	require.Equal(t, uint64(12345), slot)
}

func TestBeaconAPITransportErrorOmitsBaseURL(t *testing.T) {
	original := http.DefaultClient
	http.DefaultClient = &http.Client{Transport: recordingTransport(func(r *http.Request) (*http.Response, error) {
		return nil, errors.New("connection failed")
	})}
	t.Cleanup(func() { http.DefaultClient = original })
	_, err := getHead(t.Context(), "https://beacon.example?apikey=query-secret")
	require.ErrorContains(t, err, "beacon eth/v2/debug/beacon/heads: ")
	require.ErrorContains(t, err, "HTTP request failed")
	require.NotContains(t, err.Error(), "https://beacon.example")
	require.NotContains(t, err.Error(), "query-secret")
}

func TestArchiveSanitizerRejectsInvalidStateRoots(t *testing.T) {
	for _, tc := range []struct {
		name    string
		body    string
		status  int
		wantErr string
	}{
		{"zero root", `{"data":{"root":"0x` + strings.Repeat("0", 64) + `"}}`, http.StatusOK, "no state root found"},
		{"duplicate null root", `{"data":{"root":"0x` + strings.Repeat("0", 63) + `1","root":null}}`, http.StatusOK, "no state root found"},
		{"zero before valid root", `{"data":{"root":"0x` + strings.Repeat("0", 64) + `","root":"0x` + strings.Repeat("0", 63) + `1"}}`, http.StatusOK, "no state root found"},
		{"null before valid root", `{"data":{"root":null,"root":"0x` + strings.Repeat("0", 63) + `1"}}`, http.StatusOK, "no state root found"},
		{"empty before valid root", `{"data":{"root":"","root":"0x` + strings.Repeat("0", 63) + `1"}}`, http.StatusOK, "no state root found"},
		{"duplicate after malformed root", `{"data":{"root":"0x12","root":"0x` + strings.Repeat("0", 63) + `1"}}`, http.StatusOK, "beacon eth/v1/beacon/states/1/root: "},
		{"not found", "", http.StatusNotFound, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requests := mapset.NewSet[string]()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(r.URL.Path)
				switch r.URL.Path {
				case "/eth/v2/debug/beacon/heads":
					_, _ = w.Write([]byte(`{"data":[{"slot":"2"}]}`))
				case "/eth/v1/beacon/states/0/root":
					w.WriteHeader(http.StatusNotFound)
				case "/eth/v1/beacon/states/1/root":
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte(tc.body))
				default:
					w.WriteHeader(http.StatusInternalServerError)
				}
			}))
			t.Cleanup(srv.Close)
			a := &ArchiveSanitizer{
				chainCfg:     chainCfg{Chain: networkname.Mainnet},
				BeaconApiURL: srv.URL,
				IntervalSlot: 1,
			}
			err := a.Run(t.Context())
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}
			require.True(t, requests.Contains("/eth/v1/beacon/states/0/root"))
			require.True(t, requests.Contains("/eth/v1/beacon/states/1/root"))
			require.False(t, requests.Contains("/eth/v2/debug/beacon/states/1"))
		})
	}
}

func TestRetrieveHistoricalStateSelectsTheCommitmentTrieOfTheDatadir(t *testing.T) {
	for _, name := range []string{"COMMITMENT_V3", "ERIGON_COMMITMENT_V3"} {
		t.Setenv(name, "")
		require.NoError(t, os.Unsetenv(name))
	}
	t.Cleanup(statecfg.SetCommitmentV3(true))
	dirs := datadir.New(t.TempDir())
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, "v2.0-commitment.0-1.kv"), nil, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dirs.CaplinIndexing, "beacon_indicies"), nil, 0o644))

	err := (&RetrieveHistoricalState{chainCfg: chainCfg{Chain: networkname.Mainnet}, outputFolder: outputFolder{Datadir: dirs.DataDir}}).Run(t.Context())
	require.Error(t, err)
	require.False(t, statecfg.ExperimentalCommitmentV3, "retrieve-historical-state kept the v3 trie on a datadir with legacy commitment files, err: %v", err)
}

func TestRetrieveHistoricalStateRefusesChaindataOfTheOtherTrie(t *testing.T) {
	for _, name := range []string{"COMMITMENT_V3", "ERIGON_COMMITMENT_V3"} {
		t.Setenv(name, "")
		require.NoError(t, os.Unsetenv(name))
	}
	t.Cleanup(statecfg.SetCommitmentV3(true))
	dirs := datadir.New(t.TempDir())
	// The command opens this DB in accede mode, so it keeps this small geometry: the default 2 TB map exhausts the Windows paging file.
	chainDB := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MapSize(datasize.GB).GrowthStep(16 * datasize.MB).MustOpen()
	require.NoError(t, chainDB.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.TblCommitmentVals, append([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe}, commitment.KeyCommitmentState...), []byte{1})
	}))
	chainDB.Close()
	for _, name := range []string{"salt-blocks.txt", "salt-state.txt"} {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), []byte{0, 0, 0, 0}, 0o644))
	}
	var checkpointHit atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checkpointHit.Store(true)
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	prevURLs := clparams.ConfigurableCheckpointsURLs
	clparams.ConfigurableCheckpointsURLs = []string{srv.URL}
	t.Cleanup(func() { clparams.ConfigurableCheckpointsURLs = prevURLs })

	err := (&RetrieveHistoricalState{chainCfg: chainCfg{Chain: networkname.Mainnet}, outputFolder: outputFolder{Datadir: dirs.DataDir}}).Run(t.Context())
	require.ErrorContains(t, err, "chaindata "+dirs.Chaindata+" holds legacy commitment state")
	require.False(t, checkpointHit.Load())
}
