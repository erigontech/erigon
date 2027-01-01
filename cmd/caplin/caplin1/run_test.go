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

package caplin1

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/persistence/genesisdb"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/chain/networkname"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/p2p/enode"
)

func TestCaplinRetention(t *testing.T) {
	minimal := clparams.CaplinRetention{}
	archive := clparams.CaplinRetention{Blocks: true, States: true, Sidecars: clparams.CaplinFloor{Archive: true}}
	bounded := clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true, Slot: 50}}
	blocks := clparams.CaplinRetention{Blocks: true}
	distance := clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Distance: 300_000}}
	window := clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Distance: 131_072}}
	prune := func(r clparams.CaplinRetention) clparams.CaplinConfig {
		return clparams.CaplinConfig{PruneFlagsSet: true, Retention: r}
	}
	override := clparams.CaplinConfig{ImmediateBlobsBackfilling: true, AdvisedRetention: window}
	engine := clparams.CaplinConfig{EnableEngineAPI: true}
	columns := clparams.CaplinConfig{ColumnKeepSlots: 1}
	const increase = "cannot change Caplin retention"
	for _, tc := range []struct {
		name    string
		starts  []clparams.CaplinConfig
		want    *clparams.CaplinRetention
		refusal string
	}{
		{"first start", []clparams.CaplinConfig{{}}, &minimal, ""},
		{"plain restart", []clparams.CaplinConfig{prune(archive), {}}, &archive, ""},
		{"refuse increase", []clparams.CaplinConfig{{}, prune(archive)}, &minimal, increase},
		{"override first", []clparams.CaplinConfig{override, prune(distance)}, &minimal, increase},
		{"override then plain", []clparams.CaplinConfig{override, {}, prune(window)}, &window, ""},
		{"override cannot add archive", []clparams.CaplinConfig{override, {Retention: archive}}, &minimal, increase},
		{"override keeps archive", []clparams.CaplinConfig{{Retention: archive, ImmediateBlobsBackfilling: true}, {}, override}, &archive, ""},
		{"legacy flags keep states", []clparams.CaplinConfig{prune(archive), {Retention: blocks}}, &archive, ""},
		{"reduce", []clparams.CaplinConfig{prune(archive), prune(minimal), {}}, &minimal, ""},
		{"raise slot", []clparams.CaplinConfig{prune(archive), prune(bounded), {}}, &bounded, ""},
		{"refuse lower slot", []clparams.CaplinConfig{prune(bounded), prune(archive)}, &bounded, increase},
		{"preserve slot", []clparams.CaplinConfig{prune(bounded), override}, &bounded, ""},
		{"legacy columns", []clparams.CaplinConfig{{}, columns}, &minimal, ""},
		{"repeat columns", []clparams.CaplinConfig{columns, columns}, &minimal, ""},
		{"columns at distance", []clparams.CaplinConfig{prune(distance), {ColumnKeepSlots: 300_000}}, &distance, ""},
		{"columns below distance", []clparams.CaplinConfig{prune(distance), columns}, &distance, "keeps fewer data columns"},
		{"engine", []clparams.CaplinConfig{engine, columns}, &minimal, ""},
		{"engine refuses archive", []clparams.CaplinConfig{prune(archive), engine}, &archive, "--caplin.use-engine-api"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			index, err := OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
			require.NoError(t, err)
			defer index.Close()
			beacon := &clparams.MainnetBeaconConfig
			for i, cfg := range tc.starts {
				previous, err := ReadCaplinRetention(dirs)
				require.NoError(t, err)
				slot, err := ResolveCaplinRetention(t.Context(), dirs, "mainnet", &cfg, beacon, false, log.New())
				if tc.refusal != "" && i == len(tc.starts)-1 {
					require.ErrorContains(t, err, tc.refusal)
					break
				}
				require.NoError(t, err)
				if previous != nil {
					require.Equal(t, previous.Sidecars.Slot, slot)
				}
				before, err := ReadCaplinRetention(dirs)
				require.NoError(t, err)
				require.Equal(t, previous, before)
				require.NoError(t, storeCaplinRetention(t.Context(), dirs, index, &cfg, beacon, log.New()))
				require.Equal(t, &cfg.Retention, cfg.StoredRetention)
				require.NoError(t, index.Update(t.Context(), func(tx kv.RwTx) error {
					return beacon_indicies.WriteHighestFinalized(tx, 0)
				}))
			}
			stored, err := ReadCaplinRetention(dirs)
			require.NoError(t, err)
			require.Equal(t, tc.want, stored)
		})
	}
}

func TestCaplinRetentionResetAdvice(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	data, err := json.Marshal(clparams.CaplinRetention{Blocks: true})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(dirs.CaplinRetentionPath(), data, 0o600))

	for _, standalone := range []bool{false, true} {
		t.Run(fmt.Sprintf("standalone=%t", standalone), func(t *testing.T) {
			var cfg clparams.CaplinConfig
			if !standalone {
				cfg.PruneFlagsSet = true
				cfg.Retention = clparams.CaplinRetention{Blocks: true, States: true}
			}
			_, err := ResolveCaplinRetention(t.Context(), dirs, "mainnet", &cfg, &clparams.MainnetBeaconConfig, standalone, log.New())
			assert.ErrorContains(t, err, "--caplin-blobs --dry-run")
			assert.ErrorContains(t, err, "verify that --chain matches the datadir")
			assert.ErrorContains(t, err, "chaindata, blob sidecars and data columns")
			assert.ErrorContains(t, err, "By default it also removes local snapshot files outside the published list")
		})
	}
}

func TestCaplinRetentionWarnings(t *testing.T) {
	archive := clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true}}
	distance := clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Distance: 200_000}}
	window := clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Distance: 131_072}}
	minimal := clparams.CaplinRetention{}
	for _, tc := range []struct {
		name             string
		previous, next   clparams.CaplinRetention
		reduced, columns bool
	}{
		{"archive to distance", archive, distance, true, true},
		{"archive to window", archive, window, true, false},
		{"window to minimal", window, minimal, true, false},
		{"minimal to window", minimal, window, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			index, err := OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
			require.NoError(t, err)
			defer index.Close()
			beacon := &clparams.MainnetBeaconConfig
			cfg := clparams.CaplinConfig{PruneFlagsSet: true, Retention: tc.previous}
			require.NoError(t, storeCaplinRetention(t.Context(), dirs, index, &cfg, beacon, log.New()))

			var logs bytes.Buffer
			logger := log.New()
			logger.SetHandler(log.StreamHandler(&logs, log.LogfmtFormat()))
			cfg.Retention = tc.next
			_, err = ResolveCaplinRetention(t.Context(), dirs, "mainnet", &cfg, beacon, false, logger)
			require.NoError(t, err)
			require.NoError(t, storeCaplinRetention(t.Context(), dirs, index, &cfg, beacon, logger))
			if tc.reduced {
				require.Contains(t, logs.String(), `lvl=warn msg="Reduced Caplin retention"`)
				require.Contains(t, logs.String(), tc.previous.Flags())
				require.Contains(t, logs.String(), tc.next.Flags())
			} else {
				require.NotContains(t, logs.String(), "Reduced Caplin retention")
			}
			if tc.columns {
				require.Contains(t, logs.String(), `columns="data columns older than the 131072-slot serving window are not on disk, and this range fills as the head advances"`)
			} else {
				require.NotContains(t, logs.String(), "columns=")
			}
		})
	}
}

func TestCaplinRetentionChangedDuringCheckpoint(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	var standalone clparams.CaplinConfig
	_, err := ResolveCaplinRetention(t.Context(), dirs, "mainnet", &standalone, nil, true, log.New())
	require.NoError(t, err)
	index, err := OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
	require.NoError(t, err)
	defer index.Close()
	beacon := &clparams.MainnetBeaconConfig
	other := clparams.CaplinConfig{PruneFlagsSet: true, Retention: clparams.CaplinRetention{Blocks: true}}
	require.NoError(t, storeCaplinRetention(t.Context(), dirs, index, &other, beacon, log.New()))
	err = storeCaplinRetention(t.Context(), dirs, index, &standalone, beacon, log.New())
	require.ErrorContains(t, err, "changed during startup")
	stored, err := ReadCaplinRetention(dirs)
	require.NoError(t, err)
	require.Equal(t, &other.Retention, stored)
	stale := other
	other.Retention.Blocks = false
	require.NoError(t, storeCaplinRetention(t.Context(), dirs, index, &other, beacon, log.New()))
	require.ErrorContains(t, storeCaplinRetention(t.Context(), dirs, index, &stale, beacon, log.New()), "changed during startup")
}

func TestCaplinLegacyArchiveSlot(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	beacon := &clparams.MainnetBeaconConfig
	bounded := clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true, Slot: 9_000_000}}
	cfg := clparams.CaplinConfig{Retention: bounded}
	slot, err := ResolveCaplinRetention(t.Context(), dirs, "mainnet", &cfg, beacon, false, log.New())
	require.NoError(t, err)
	require.Zero(t, slot)

	index, err := OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
	require.NoError(t, err)
	err = index.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteHighestFinalized(tx, 0)
	})
	index.Close()
	require.NoError(t, err)

	slot, err = ResolveCaplinRetention(t.Context(), dirs, "mainnet", &cfg, beacon, false, log.New())
	require.NoError(t, err)
	require.Equal(t, bounded.Sidecars.Slot, slot)
	cfg.PruneFlagsSet = true
	slot, err = ResolveCaplinRetention(t.Context(), dirs, "mainnet", &cfg, beacon, false, log.New())
	require.NoError(t, err)
	require.Zero(t, slot)
	require.NoFileExists(t, dirs.CaplinRetentionPath())
}

func TestCaplinRetentionUpgrade(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	index, err := OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
	require.NoError(t, err)
	defer index.Close()
	require.NoError(t, index.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteHighestFinalized(tx, 0)
	}))
	beacon := &clparams.MainnetBeaconConfig
	for _, cfg := range []clparams.CaplinConfig{{}, {ImmediateBlobsBackfilling: true}, {Retention: clparams.CaplinRetention{Blocks: true}}} {
		_, err := ResolveCaplinRetention(t.Context(), dirs, "mainnet", &cfg, beacon, false, log.New())
		require.NoError(t, err)
		require.NoError(t, storeCaplinRetention(t.Context(), dirs, index, &cfg, beacon, log.New()))
		require.Nil(t, cfg.StoredRetention)
		require.NoFileExists(t, dirs.CaplinRetentionPath())
	}
	cfg := clparams.CaplinConfig{PruneFlagsSet: true, Retention: clparams.CaplinRetention{Blocks: true}}
	require.NoError(t, storeCaplinRetention(t.Context(), dirs, index, &cfg, beacon, log.New()))
	got, err := ReadCaplinRetention(dirs)
	require.NoError(t, err)
	require.Equal(t, &cfg.Retention, got)
}

func TestCaplinRetentionWithoutChainWriter(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	beacon := &clparams.MainnetBeaconConfig
	chain := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	defer chain.Close()
	index, err := OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
	require.NoError(t, err)
	defer index.Close()
	cfg := clparams.CaplinConfig{PruneFlagsSet: true, Retention: clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true}}}
	require.NoError(t, storeCaplinRetention(t.Context(), dirs, index, &cfg, beacon, log.New()))
	cfg.Retention.Sidecars.Slot = 50
	_, err = ResolveCaplinRetention(t.Context(), dirs, "mainnet", &cfg, beacon, false, log.New())
	require.NoError(t, err)
	writer, err := chain.BeginRw(t.Context())
	require.NoError(t, err)
	defer writer.Rollback()
	done := make(chan error, 1)
	go func() { done <- storeCaplinRetention(t.Context(), dirs, index, &cfg, beacon, log.New()) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		writer.Rollback()
		require.NoError(t, <-done)
		t.Fatal("retention store waited 5 seconds for the chaindata writer")
	}
	stored, err := ReadCaplinRetention(dirs)
	require.NoError(t, err)
	require.Equal(t, &cfg.Retention, stored)
}

func TestCaplinRetentionFile(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	const data = `{"Blocks":true,"States":false,"Sidecars":{"Archive":true,"Slot":7,"Distance":0}}`
	require.NoError(t, os.WriteFile(dirs.CaplinRetentionPath(), []byte(data), 0o600))
	stored, err := ReadCaplinRetention(dirs)
	require.NoError(t, err)
	require.Equal(t, &clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true, Slot: 7}}, stored)
}

func TestCaplinRetentionStaleTempFile(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	index, err := OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
	require.NoError(t, err)
	defer index.Close()
	original := filepath.Join(dirs.DataDir, "original")
	require.NoError(t, os.WriteFile(original, []byte("keep"), 0o600))
	tmp := dirs.CaplinRetentionPath() + ".tmp"
	require.NoError(t, os.Link(original, tmp))
	cfg := clparams.CaplinConfig{PruneFlagsSet: true}
	require.NoError(t, storeCaplinRetention(t.Context(), dirs, index, &cfg, &clparams.MainnetBeaconConfig, log.New()))
	data, err := os.ReadFile(original)
	require.NoError(t, err)
	require.Equal(t, "keep", string(data))
	require.NoFileExists(t, tmp)
	stored, err := ReadCaplinRetention(dirs)
	require.NoError(t, err)
	require.Equal(t, &cfg.Retention, stored)
}

func TestCaplinRetentionRejectsInvalidFile(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	for _, invalid := range []string{
		`null`, `{}{}`, "", `{}`,
		`{"Blocks":false,"States":false,"Sidecars":{"Archive":false,"Slot":0,"Distance":0},"Future":true}`,
		`{"Blocks":false,"States":false,"Sidecars":{"Archive":false,"Slot":0,"Distance":0,"Future":true}}`,
		`{"States":false,"Sidecars":{"Archive":false,"Slot":0,"Distance":0}}`,
		`{"Blocks":false,"Sidecars":{"Archive":false,"Slot":0,"Distance":0}}`,
		`{"Blocks":false,"States":false}`,
		`{"Blocks":false,"States":false,"Sidecars":{"Slot":0,"Distance":0}}`,
		`{"Blocks":false,"States":false,"Sidecars":{"Archive":false,"Distance":0}}`,
		`{"Blocks":false,"States":false,"Sidecars":{"Archive":false,"Slot":0}}`,
		`{"Blocks":null,"States":false,"Sidecars":{"Archive":false,"Slot":0,"Distance":0}}`,
		`{"Blocks":false,"States":null,"Sidecars":{"Archive":false,"Slot":0,"Distance":0}}`,
		`{"Blocks":false,"States":false,"Sidecars":null}`,
		`{"Blocks":false,"States":false,"Sidecars":{"Archive":null,"Slot":0,"Distance":0}}`,
		`{"Blocks":false,"States":false,"Sidecars":{"Archive":false,"Slot":null,"Distance":0}}`,
		`{"Blocks":false,"States":false,"Sidecars":{"Archive":false,"Slot":0,"Distance":null}}`,
	} {
		t.Run(invalid, func(t *testing.T) {
			require.NoError(t, os.WriteFile(dirs.CaplinRetentionPath(), []byte(invalid), 0o600))
			_, err := ResolveCaplinRetention(t.Context(), dirs, "mainnet", &clparams.CaplinConfig{}, &clparams.MainnetBeaconConfig, false, log.New())
			require.ErrorContains(t, err, dirs.CaplinRetentionPath())
		})
	}
}

const caplinCaseDirKey = "ERIGON_TEST_CAPLIN_CASE_DIR"

func caplinStartCase(t *testing.T, name string, test func(*testing.T)) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		const key = "ERIGON_TEST_CAPLIN_GENESIS_CASE"
		if os.Getenv(key) == t.Name() {
			test(t)
			return
		}
		pattern := "^" + strings.ReplaceAll(regexp.QuoteMeta(t.Name()), "/", "$/^") + "$"
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.timeout=180s", "-test.run="+pattern)
		cmd.Env = append(os.Environ(), key+"="+t.Name(), caplinCaseDirKey+"="+t.TempDir())
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
	})
}

const hoodiGenesisURL = "https://github.com/eth-clients/hoodi/raw/main/metadata/genesis.ssz"

type genesisTransport func(*http.Request) (*http.Response, error)

func (f genesisTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func checkCaplinStart(t *testing.T, dirs datadir.Dirs, cfg clparams.CaplinConfig, hoodiSSZ []byte, wantCheckpoint bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var checkpoints, downloads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/eth/v2/debug/beacon/states/finalized" || r.Header.Get("Accept") != "application/octet-stream" {
			t.Errorf("unexpected checkpoint request %s %s", r.Method, r.URL)
		}
		checkpoints.Add(1)
		cancel()
		<-r.Context().Done()
	}))
	defer server.Close()
	clparams.ConfigurableCheckpointsURLs = []string{server.URL}
	http.DefaultClient = &http.Client{Transport: genesisTransport(func(r *http.Request) (*http.Response, error) {
		if hoodiSSZ != nil && r.Method == "GET" && r.URL.String() == hoodiGenesisURL {
			downloads.Add(1)
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/octet-stream"}}, Body: io.NopCloser(bytes.NewReader(hoodiSSZ))}, nil
		}
		if "http://"+r.URL.Host == server.URL {
			return server.Client().Transport.RoundTrip(r)
		}
		t.Errorf("unexpected HTTP request %s", r.URL)
		return nil, fmt.Errorf("unexpected HTTP request %s", r.URL)
	})}
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	cfg.BootstrapNodes = []string{enode.NewV4(&key.PublicKey, net.IPv4(127, 0, 0, 1), 1, 1).URLv4()}
	cfg.StaticPeers = []string{}
	cfg.ResumeMaxStalenessEpochs = 1
	err = RunCaplinService(ctx, nil, cfg, dirs, nil, nil, nil, semaphore.NewWeighted(1))
	if hoodiSSZ != nil {
		require.EqualValues(t, 1, downloads.Load(), "first Hoodi genesis GETs")
	}
	if wantCheckpoint {
		require.EqualValues(t, 1, checkpoints.Load(), "matching genesis did not reach checkpoint: %v", err)
		return
	}
	assert.EqualValues(t, 0, checkpoints.Load(), "checkpoint GETs before refusing foreign genesis")
	var mismatch *raw.GenesisValidatorsRootMismatchError
	require.ErrorAs(t, err, &mismatch)
	if hoodiSSZ == nil {
		require.ErrorContains(t, err, "remove <datadir>/caplin and resync only if they are correct")
		return
	}
	expected, rootErr := initial_state.GetGenesisValidatorsRoot(chainspec.HoodiChainID)
	require.NoError(t, rootErr)
	actual, rootErr := raw.GenesisValidatorsRootFromSSZ(hoodiSSZ)
	require.NoError(t, rootErr)
	for _, want := range []string{hoodiGenesisURL, expected.String(), actual.String()} {
		require.ErrorContains(t, err, want)
	}
	require.NotContains(t, err.Error(), "remove <datadir>/caplin")
}

func embeddedGenesis(t *testing.T, name string) (clparams.NetworkType, *state.CachingBeaconState) {
	t.Helper()
	_, _, id, err := clparams.GetConfigsByNetworkName(name)
	require.NoError(t, err)
	st, err := initial_state.GetGenesisState(t.Context(), id)
	require.NoError(t, err)
	require.NotNil(t, st)
	return id, st
}

func TestCaplinChecksStoredRootAgainstEmbeddedGenesis(t *testing.T) {
	for i, name := range []string{"mainnet", "sepolia", "gnosis", "chiado", "bloatnet"} {
		for _, foreign := range []bool{false, true} {
			caplinStartCase(t, fmt.Sprintf("%s_changed_%t", name, foreign), func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				id, st := embeddedGenesis(t, name)
				st.SetGenesisTime(st.GenesisTime() + 1)
				if foreign {
					root := st.GenesisValidatorsRoot()
					root[(31+7*i)%32] ^= 1
					st.SetGenesisValidatorsRoot(root)
				}
				require.NoError(t, genesisdb.NewGenesisDB(st.BeaconConfig(), dirs.CaplinGenesis).Initialize(st))
				checkCaplinStart(t, dirs, clparams.CaplinConfig{NetworkId: id}, nil, !foreign)
			})
		}
	}
}

func TestCaplinChecksStoredRootAgainstSuppliedDevGenesis(t *testing.T) {
	for i, name := range []string{"a", "b"} {
		for _, foreign := range []bool{false, true} {
			caplinStartCase(t, fmt.Sprintf("%s_changed_%t", name, foreign), func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				_, st := embeddedGenesis(t, "sepolia")
				root := st.GenesisValidatorsRoot()
				root[3+i] ^= 0x80
				st.SetGenesisValidatorsRoot(root)
				cfg := clparams.CaplinConfig{CustomConfigPath: filepath.Join(dirs.DataDir, "config.yaml"), CustomGenesisStatePath: filepath.Join(dirs.DataDir, "genesis.ssz")}
				require.NoError(t, os.WriteFile(cfg.CustomConfigPath, []byte("PRESET_BASE: mainnet\n"), 0o600))
				b, err := st.EncodeSSZ(nil)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(cfg.CustomGenesisStatePath, b, 0o600))
				st.SetGenesisTime(st.GenesisTime() + 1)
				if foreign {
					root[31-i] ^= 1
					st.SetGenesisValidatorsRoot(root)
				}
				require.NoError(t, genesisdb.NewGenesisDB(st.BeaconConfig(), dirs.CaplinGenesis).Initialize(st))
				checkCaplinStart(t, dirs, cfg, nil, !foreign)
			})
		}
	}
}

func anchorCaplinPastGenesis(t *testing.T, dirs datadir.Dirs, genesis *state.CachingBeaconState) {
	t.Helper()
	anchor, err := genesis.Copy()
	require.NoError(t, err)
	require.NoError(t, transition.DefaultMachine.ProcessSlots(anchor, anchor.BeaconConfig().SlotsPerEpoch))
	encoded, err := anchor.EncodeSSZ(nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dirs.CaplinLatest, clparams.LatestFinalizedStateFileName), utils.CompressSnappy(encoded), 0o600))

	db, _, closeDBs, err := OpenCaplinDatabase(t.Context(), dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	require.NoError(t, err)
	defer closeDBs()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockHeaderAndIndicies(tx, &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{}}, true)
	}))
}

func TestCaplinUsesStoredDevGenesisTime(t *testing.T) {
	const phaseKey = "ERIGON_TEST_CAPLIN_GENESIS_LOCK_PHASE"
	if phase := os.Getenv(phaseKey); phase != "" {
		caseDir := os.Getenv(caplinCaseDirKey)
		require.NotEmpty(t, caseDir)
		dirs := datadir.Open(caseDir)
		ctx, writer, err := lockCaplinWriter(t.Context(), dirs)
		if phase == "busy" {
			require.ErrorIs(t, err, datadir.ErrDataDirLocked)
			return
		}
		require.NoError(t, err)
		defer writer.close()
		_, _, writer.closeDBs, err = OpenCaplinDatabase(ctx, dirs.CaplinIndexing, dirs.CaplinBlobs, false)
		require.NoError(t, err)
		return
	}
	runChild := func(t *testing.T, phase string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCaplinUsesStoredDevGenesisTime$", "-test.v", "-test.timeout=30s")
		cmd.Env = append(os.Environ(), phaseKey+"="+phase)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		require.Contains(t, string(out), "--- PASS: TestCaplinUsesStoredDevGenesisTime")
	}
	for _, fromHistory := range []bool{false, true} {
		caplinStartCase(t, fmt.Sprintf("stored_genesis_time_from_history_%t", fromHistory), func(t *testing.T) {
			dirs := datadir.New(os.Getenv(caplinCaseDirKey))
			_, supplied := embeddedGenesis(t, "sepolia")
			stored, err := supplied.Copy()
			require.NoError(t, err)
			storedTime := stored.GenesisTime()
			supplied.SetGenesisTime(storedTime + 1)

			genesisDB := genesisdb.NewGenesisDB(stored.BeaconConfig(), dirs.CaplinGenesis)
			require.NoError(t, genesisDB.Initialize(stored))

			configPath := filepath.Join(dirs.DataDir, "config.yaml")
			genesisStatePath := filepath.Join(dirs.DataDir, "genesis.ssz")
			require.NoError(t, os.WriteFile(configPath, []byte("PRESET_BASE: mainnet\n"), 0o600))
			stateBytes, err := supplied.EncodeSSZ(nil)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(genesisStatePath, stateBytes, 0o600))

			var listenConfig net.ListenConfig
			listener, err := listenConfig.Listen(t.Context(), "tcp", "127.0.0.1:0")
			require.NoError(t, err)
			apiAddress := listener.Addr().String()
			require.NoError(t, listener.Close())

			apiPath := "/eth/v1/beacon/genesis"
			if fromHistory {
				apiPath = "/eth/v2/debug/beacon/states/0"
				anchorCaplinPastGenesis(t, dirs, stored)
			}

			clparams.ConfigurableCheckpointsURLs = nil
			config := clparams.CaplinConfig{
				CustomConfigPath:       configPath,
				CustomGenesisStatePath: genesisStatePath,
				CaplinDiscoveryAddr:    "127.0.0.1",
				CaplinDisableQUIC:      true,
				LocalDiscovery:         true,
				SentinelAddr:           "127.0.0.1",
				BootstrapNodes:         []string{},
				StaticPeers:            []string{},
			}
			config.BeaconAPIRouter.Active = true
			config.BeaconAPIRouter.Beacon = true
			config.BeaconAPIRouter.Debug = fromHistory
			config.BeaconAPIRouter.Protocol = "tcp"
			config.BeaconAPIRouter.Address = apiAddress

			retired := filepath.Join(dirs.CaplinColumnData, ".pruning-1")
			require.NoError(t, os.MkdirAll(retired, 0o700))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			runErr := make(chan error, 1)
			type stores struct {
				indexDB kv.RwDB
				columns blob_storage.DataColumnStorage
				graph   fork_graph.ForkGraph
			}
			started := make(chan stores, 1)
			hold := make(chan struct{})
			releaseWriter := sync.OnceFunc(func() { close(hold) })
			defer releaseWriter()
			go func() {
				if !fromHistory {
					runErr <- RunCaplinService(ctx, nil, config, dirs, nil, nil, nil, semaphore.NewWeighted(1))
					return
				}
				runErr <- runCaplinService(ctx, nil, config, dirs, nil, nil, nil, semaphore.NewWeighted(1),
					func(indexDB kv.RwDB, columns blob_storage.DataColumnStorage, graph fork_graph.ForkGraph) {
						started <- stores{indexDB, columns, graph}
						<-hold
					})
			}()

			var gotTime uint64
			var exited error
			serviceExited := false
			require.EventuallyWithT(t, func(collect *assert.CollectT) {
				select {
				case exited = <-runErr:
					serviceExited = true
					return
				default:
				}
				client := http.Client{Timeout: 500 * time.Millisecond}
				request, requestErr := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+apiAddress+apiPath, nil)
				if requestErr != nil {
					collect.Errorf("last error: %v", requestErr)
					return
				}
				if fromHistory {
					request.Header.Set("Accept", "application/octet-stream")
				}
				response, requestErr := client.Do(request)
				if requestErr != nil {
					collect.Errorf("last error: %v", requestErr)
					return
				}
				defer response.Body.Close()
				if response.StatusCode != http.StatusOK {
					collect.Errorf("last error: unexpected HTTP status: %s", response.Status)
					return
				}
				if fromHistory {
					var genesisTime [8]byte
					if _, readErr := io.ReadFull(response.Body, genesisTime[:]); readErr != nil {
						collect.Errorf("last error: %v", readErr)
						return
					}
					gotTime = binary.LittleEndian.Uint64(genesisTime[:])
					return
				}
				var body struct {
					Data struct {
						GenesisTime uint64 `json:"genesis_time,string"`
					} `json:"data"`
				}
				if decodeErr := json.NewDecoder(response.Body).Decode(&body); decodeErr != nil {
					collect.Errorf("last error: %v", decodeErr)
					return
				}
				gotTime = body.Data.GenesisTime
			}, 90*time.Second, 100*time.Millisecond)
			require.False(t, serviceExited, "Caplin exited before the API answered: %v", exited)
			release, lockErr := dirs.TryCaplinFlock()
			if release != nil {
				release()
			}
			require.ErrorIs(t, lockErr, datadir.ErrDataDirLocked)
			require.Eventually(t, func() bool {
				_, err := os.Stat(retired)
				return os.IsNotExist(err)
			}, 5*time.Second, 10*time.Millisecond, "Caplin must resume pending bucket cleanup at startup")
			if fromHistory {
				var held stores
				select {
				case held = <-started:
				case <-time.After(5 * time.Second):
					require.FailNow(t, "antiquary worker did not start")
				}
				removeColumns := func() error {
					return held.columns.RemoveColumnSidecars(t.Context(), 1, common.Hash{1}, 0)
				}
				viewDB := func() error {
					return held.indexDB.View(t.Context(), func(kv.Tx) error { return nil })
				}
				require.NoError(t, removeColumns())
				require.NoError(t, viewDB())
				cancel()
				require.Eventually(t, func() bool {
					return errors.Is(removeColumns(), io.ErrClosedPipe)
				}, 30*time.Second, 10*time.Millisecond, "shutdown did not close the column storage")
				select {
				case err := <-runErr:
					t.Fatalf("shutdown did not wait for the antiquary worker: %v", err)
				case <-time.After(250 * time.Millisecond):
				}
				require.NoError(t, viewDB())
				release, lockErr = dirs.TryCaplinFlock()
				if release != nil {
					release()
				}
				require.ErrorIs(t, lockErr, datadir.ErrDataDirLocked)
				runChild(t, "busy")
				releaseWriter()
				require.ErrorIs(t, <-runErr, context.Canceled)
				require.Error(t, viewDB())
				require.ErrorIs(t, held.graph.DumpBeaconStateOnDisk(held.graph.AnchorRoot(), stored, true), io.ErrClosedPipe)
				runChild(t, "reopen")
			} else {
				cancel()
				require.ErrorIs(t, <-runErr, context.Canceled)
			}
			release, lockErr = dirs.TryCaplinFlock()
			require.NoError(t, lockErr)
			release()
			require.Equal(t, storedTime, gotTime)
		})
	}
}

func hoodiGenesisSample(t *testing.T, changedByte int) *state.CachingBeaconState {
	t.Helper()
	_, st, _ := tests.GetCapellaRandom()
	require.NoError(t, st.UpgradeToDeneb())
	require.NoError(t, st.SetSlot(0))
	root := common.HexToHash("0x212f13fc4df078b6cb7db228f1c8307566dcecf900867401a92023d7ba99cb5f")
	if changedByte >= 0 {
		root[changedByte] ^= 1
	}
	st.SetGenesisValidatorsRoot(root)
	return st
}

func TestCaplinChecksStoredHoodiGenesisWithoutDownloading(t *testing.T) {
	for _, changedByte := range []int{-1, 1, 30} {
		caplinStartCase(t, fmt.Sprint(changedByte), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			st := hoodiGenesisSample(t, changedByte)
			_, cfg := clparams.GetConfigsByNetwork(chainspec.HoodiChainID)
			require.NoError(t, genesisdb.NewGenesisDB(cfg, dirs.CaplinGenesis).Initialize(st))
			checkCaplinStart(t, dirs, clparams.CaplinConfig{NetworkId: chainspec.HoodiChainID}, nil, changedByte < 0)
		})
	}
}

func TestCaplinChecksHoodiDownloadBeforeWritingGenesis(t *testing.T) {
	for _, changedByte := range []int{-1, 0, 31} {
		caplinStartCase(t, fmt.Sprint(changedByte), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			st := hoodiGenesisSample(t, changedByte)
			b, err := st.EncodeSSZ(nil)
			require.NoError(t, err)
			db := genesisdb.NewGenesisDB(st.BeaconConfig(), dirs.CaplinGenesis)
			t.Cleanup(func() {
				ok, err := db.IsInitialized()
				require.NoError(t, err)
				require.Equal(t, changedByte < 0, ok, "Hoodi genesis DB initialized")
			})
			checkCaplinStart(t, dirs, clparams.CaplinConfig{NetworkId: chainspec.HoodiChainID}, b, changedByte < 0)
		})
	}
}

func TestCaplinReportsForeignGenesisAcrossForkLayouts(t *testing.T) {
	caplinStartCase(t, "stored_sepolia_on_bloatnet", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		_, st := embeddedGenesis(t, "sepolia")
		require.NoError(t, genesisdb.NewGenesisDB(st.BeaconConfig(), dirs.CaplinGenesis).Initialize(st))
		checkCaplinStart(t, dirs, clparams.CaplinConfig{NetworkId: chainspec.BloatnetNetworkID}, nil, false)
	})
	caplinStartCase(t, "downloaded_sepolia_on_hoodi", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		_, st := embeddedGenesis(t, "sepolia")
		ssz, err := st.EncodeSSZ(nil)
		require.NoError(t, err)
		checkCaplinStart(t, dirs, clparams.CaplinConfig{NetworkId: chainspec.HoodiChainID}, ssz, false)
	})
}

func TestStoredGenesisWithCompleteForeignRootBeforeSlot(t *testing.T) {
	caplinStartCase(t, "mainnet", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		expected, err := initial_state.GetGenesisValidatorsRoot(chainspec.MainnetChainID)
		require.NoError(t, err)
		actual, err := initial_state.GetGenesisValidatorsRoot(chainspec.SepoliaChainID)
		require.NoError(t, err)
		require.NotEqual(t, expected, actual)
		prefix := append(make([]byte, 8), actual[:]...)
		path := filepath.Join(dirs.CaplinGenesis, "genesis_state.ssz_snappy")
		require.NoError(t, os.WriteFile(path, utils.CompressSnappy(prefix), 0o600))
		cfg := clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID}
		err = RunCaplinService(t.Context(), nil, cfg, dirs, nil, nil, nil, semaphore.NewWeighted(1))
		require.ErrorContains(t, err, "remove <datadir>/caplin and resync only if they are correct")
		require.ErrorContains(t, err, expected.String())
		require.ErrorContains(t, err, actual.String())
	})
}

func TestRunCaplinServiceRefusesPQ(t *testing.T) {
	cfg := clparams.CaplinConfig{
		CustomConfigPath:       "../../../cl/clparams/testdata/pq.yaml",
		CustomGenesisStatePath: filepath.Join(t.TempDir(), "genesis.ssz"),
	}
	dirs := datadir.Open(t.TempDir())
	err := RunCaplinService(t.Context(), nil, cfg, dirs, nil, nil, nil, nil)
	require.EqualError(t, err, "PQ support is incomplete: PQ_FORK_EPOCH is scheduled at 5")
	files, err := os.ReadDir(dirs.DataDir)
	require.NoError(t, err)
	require.Empty(t, files)
}

func TestRunCaplinServiceWriterLock(t *testing.T) {
	caplinStartCase(t, "shared_datadir", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		unlock, err := dirs.TryFlock()
		require.NoError(t, err)
		defer unlock()

		genesis := filepath.Join(dirs.CaplinGenesis, "genesis_state.ssz_snappy")
		require.NoError(t, os.Mkdir(genesis, 0o700))
		start := func() error {
			cfg := clparams.CaplinConfig{NetworkId: chainspec.MainnetChainID}
			return RunCaplinService(t.Context(), nil, cfg, dirs, nil, nil, nil, semaphore.NewWeighted(1))
		}
		release, err := dirs.TryCaplinFlock()
		require.NoError(t, err)
		err = start()
		release()
		require.ErrorIs(t, err, datadir.ErrDataDirLocked)

		var pathErr *os.PathError
		require.ErrorAs(t, start(), &pathErr)
		require.Equal(t, genesis, pathErr.Path)
		release, err = dirs.TryCaplinFlock()
		require.NoError(t, err)
		release()
	})
}

func TestSnapshotWriterStopHoldsCaplinLockUntilWriterReturns(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	segment, _, ok := snaptype.ParseFileName(dirs.Snap, snaptype.BeaconBlocks.FileName(version.ZeroVersion, 0, 1000))
	require.True(t, ok)
	compressor, err := seg.NewCompressor(t.Context(), t.Name(), segment.Path, dirs.Tmp, seg.DefaultCfg, log.LvlDebug, log.New())
	require.NoError(t, err)
	defer compressor.Close()
	for range 1000 {
		require.NoError(t, compressor.AddWord(nil))
	}
	require.NoError(t, compressor.Compress())

	synctest.Test(t, func(t *testing.T) {
		sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
		defer sn.Close()
		started, canceled, release, stopped := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
		sn.SetIndexBuilder(snaptype.BeaconBlocks, snaptype.IndexBuilderFunc(func(ctx context.Context, _ snaptype.FileInfo, _ uint32, _ *chain.Config, _ string, _ *background.Progress, _ log.Lvl, _ log.Logger) error {
			close(started)
			<-ctx.Done()
			close(canceled)
			<-release
			return ctx.Err()
		}))

		ctx, writer, err := lockCaplinWriter(t.Context(), dirs)
		require.NoError(t, err)
		antiq := antiquary.NewAntiquary(ctx, nil, nil, nil, &clparams.MainnetBeaconConfig, dirs, nil, nil, nil, sn, nil, nil, log.New(), false, true, false, true, 0, nil, nil)
		var loopErr error
		writer.Go(func() { loopErr = antiq.Loop() })
		synctest.Wait()
		select {
		case <-started:
		default:
			close(release)
			writer.close()
			require.FailNow(t, "antiquary did not start the index builder")
		}

		go func() {
			defer close(stopped)
			writer.close()
		}()
		synctest.Wait()
		select {
		case <-canceled:
		default:
			assert.Fail(t, "shutdown did not cancel the index builder")
		}
		select {
		case <-stopped:
			assert.Fail(t, "shutdown returned while the index builder was running")
		default:
		}
		unlock, err := dirs.TryCaplinFlock()
		if err == nil {
			unlock()
		}
		assert.ErrorIs(t, err, datadir.ErrDataDirLocked)

		close(release)
		<-stopped
		assert.ErrorIs(t, loopErr, context.Canceled)
		unlock, err = dirs.TryCaplinFlock()
		require.NoError(t, err)
		unlock()
	})
}

func TestClosedCaplinDatabaseRefusesBlobFiles(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	_, blobStorage, closeDBs, err := OpenCaplinDatabase(t.Context(), dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	require.NoError(t, err)
	closeDBs()

	header := &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: 1}}
	sidecar := cltypes.NewBlobSidecar(0, &cltypes.Blob{}, common.Bytes48{}, common.Bytes48{}, header, solid.NewHashVector(cltypes.CommitmentBranchSize))
	root := common.Hash{1}
	require.Error(t, blobStorage.WriteBlobSidecars(t.Context(), root, []*cltypes.BlobSidecar{sidecar}))
	exists, err := blobStorage.BlobSidecarExists(t.Context(), header.Header.Slot, root, sidecar.Index)
	require.NoError(t, err)
	require.False(t, exists, "closed Caplin database left a blob file")
}

func TestRunCaplinServiceRejectsUnknownNetwork(t *testing.T) {
	cfg := clparams.CaplinConfig{NetworkId: clparams.CustomNetwork}
	err := RunCaplinService(t.Context(), nil, cfg, datadir.Open(t.TempDir()), nil, nil, nil, nil)
	require.ErrorContains(t, err, "unknown Caplin network")
}

func TestRunCaplinServiceChecksPrivateMarker(t *testing.T) {
	for _, tc := range []struct {
		want string
		cfg  clparams.CaplinConfig
		dir  bool
	}{
		{"--caplin.blocks-archive", clparams.CaplinConfig{Retention: clparams.CaplinRetention{Blocks: true}}, false},
		{"--caplin.states-archive", clparams.CaplinConfig{Retention: clparams.CaplinRetention{Blocks: true, States: true}}, false},
		{"--caplin.blobs-archive-from-slot", clparams.CaplinConfig{Retention: clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true}}}, false},
		{"not a regular file", clparams.CaplinConfig{}, true},
	} {
		t.Run(tc.want, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			path := filepath.Join(dirs.Snap, "caplin-private.txt")
			require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, "v1.1-000000-000100-beaconblocks.seg"), nil, 0o600))
			if tc.dir {
				require.NoError(t, os.Mkdir(path, 0o700))
			} else {
				require.NoError(t, os.WriteFile(path, []byte("private\n"), 0o600))
			}
			err := RunCaplinService(t.Context(), nil, tc.cfg, dirs, nil, nil, nil, nil)
			require.ErrorContains(t, err, path)
			require.ErrorContains(t, err, tc.want)
		})
	}
}
