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

package eth_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"
	"github.com/miekg/dns"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cl/clparams"
	erigond "github.com/erigontech/erigon/cmd/erigon/node"
	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/cmd/utils/app"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/state"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/engineapi/engineapitester"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node"
	erigoncli "github.com/erigontech/erigon/node/cli"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/eth"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/nodecfg"
	"github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/enode"
	ethproto "github.com/erigontech/erigon/p2p/protocols/eth"
)

func isolatedStart(t *testing.T, name string, run func(*testing.T)) string {
	t.Helper()
	if testing.Short() {
		t.Skip("long-running test")
	}
	return isolatedStartIn(t, name, "", run)
}

func isolatedStartIn(t *testing.T, name, dataDir string, run func(*testing.T)) string {
	owner := t
	t.Helper()
	t.Run(name, func(t *testing.T) {
		const key = "ERIGON_START_IDENTITY_CASE"
		if os.Getenv(key) == t.Name() {
			transport := http.DefaultTransport
			http.DefaultTransport = startTransport(func(req *http.Request) (*http.Response, error) {
				if !net.ParseIP(req.URL.Hostname()).IsLoopback() && req.URL.Hostname() != "localhost" {
					return nil, fmt.Errorf("unexpected non-loopback request %s", req.URL)
				}
				return transport.RoundTrip(req)
			})
			run(t)
			return
		}
		parts := strings.Split(t.Name(), "/")
		for i, part := range parts {
			parts[i] = "^" + regexp.QuoteMeta(part) + "$"
		}
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.timeout=90s", "-test.run="+strings.Join(parts, "/"))
		tmp := t.TempDir()
		if dataDir == "" {
			dataDir = owner.TempDir()
		}
		cmd.Env = append(os.Environ(), key+"="+t.Name(), "ERIGON_START_IDENTITY_DIR="+dataDir, "TMPDIR="+tmp, "TMP="+tmp, "TEMP="+tmp,
			"SNAPS_GIT_BRANCH=identity-test", "ERIGON_REMOTE_PREVERIFIED=")
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
	})
	return dataDir
}

func storedCutoff(t *testing.T, dirs datadir.Dirs) uint64 {
	t.Helper()
	db := eth.IdentityDBForTest(t, dirs)
	defer db.Close()
	var slot uint64
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) (err error) {
		slot, err = rawdb.ReadCaplinBlobsArchiveFromSlot(tx)
		return err
	}))
	return slot
}

func startStored(t *testing.T, dirs datadir.Dirs, effective string, explicit bool, cutoff uint64) (engineapitester.EngineApiTester, error) {
	t.Helper()
	return engineapitester.InitialiseEngineApiTester(t.Context(), engineapitester.EngineApiTesterInitArgs{
		DataDir: dirs.DataDir, Logger: log.New(), NoGenesisCommit: true, NoEmptyBlock1: true, DisableTxPool: true,
		EthConfigTweaker: func(c *ethconfig.Config) {
			snapshot, caplin, pool := c.Snapshot, c.CaplinConfig, c.TxPool
			eth.ParseStartFlagsForTest(t, c, effective, explicit, "--downloader.api.addr=127.0.0.1:1")
			c.Snapshot.NoDownloader = snapshot.NoDownloader
			c.Snapshot.DownloaderAddr = ""
			c.CaplinConfig, c.TxPool = caplin, pool
			c.InternalCL = false
			c.KeepStoredChainConfig = true
			c.CaplinConfig.BlobsArchiveFromSlot = cutoff
		},
	})
}

func knownStart(t *testing.T, spec chainspec.Spec, effective string, explicit bool, before, after uint64) {
	t.Helper()
	dirs := datadir.New(os.Getenv("ERIGON_START_IDENTITY_DIR"))
	g := spec.Genesis()
	require.Equal(t, spec.GenesisHash, eth.SeedIdentityForTest(t, dirs, g, before))
	require.Equal(t, before, storedCutoff(t, dirs))
	tester, err := startStored(t, dirs, effective, explicit, after)
	if err == nil {
		require.NoError(t, tester.Close())
	}
	allowed := effective == spec.Name
	if allowed {
		require.NoError(t, err)
		require.Equal(t, after, storedCutoff(t, dirs))
	} else {
		require.Errorf(t, err, "expected stored %s to reject effective %s, got %v", spec.Name, effective, err)
		var mismatch *genesiswrite.GenesisMismatchError
		require.NotErrorAs(t, err, &mismatch)
		message := strings.ToLower(strings.ReplaceAll(err.Error(), dirs.DataDir, "datadir"))
		require.Contains(t, message, "eth.new:")
		require.Contains(t, message, spec.Name)
		require.Contains(t, message, effective)
		require.Equal(t, before, storedCutoff(t, dirs), "cutoff after chain refusal")
	}
	db := eth.IdentityDBForTest(t, dirs)
	defer db.Close()
	eth.CheckGenesisForTest(t, db, spec.GenesisHash, g)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		for _, key := range [][]byte{kvcfg.PersistReceipts, kv.CommitmentLayoutFlagKey, kv.PruneHistory, kv.PruneBlocks, kv.PruneCommitmentHistory, kv.PruneReceipts} {
			written, err := tx.Has(kv.DatabaseInfo, key)
			require.NoError(t, err)
			assert.Equal(t, allowed, written, "stored setting %q after start", key)
		}
		return nil
	}))
}

func TestDefaultChainMismatchRollsBackBlobCutoff(t *testing.T) {
	for i, s := range []chainspec.Spec{chainspec.Sepolia, chainspec.Chiado} {
		for _, effective := range []string{s.Name, "mainnet"} {
			before, after := uint64(31+i), uint64(113+i)
			path := isolatedStart(t, s.Name+"_"+effective, func(t *testing.T) {
				knownStart(t, s, effective, false, before, after)
			})
			if path != "" && effective != s.Name {
				if got := storedCutoff(t, datadir.Open(path)); got != before {
					t.Errorf("%s cutoff after refusal = %d, want %d", s.Name, got, before)
				}
			}
		}
	}
}

func TestKnownChainsWithSharedGenesisMustMatchByName(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	require.Equal(t, chainspec.Mainnet.GenesisHash, chainspec.Bloatnet.GenesisHash)
	for _, p := range [][2]chainspec.Spec{{chainspec.Bloatnet, chainspec.Mainnet}, {chainspec.Mainnet, chainspec.Bloatnet}} {
		for _, effective := range []string{p[0].Name, p[1].Name} {
			isolatedStart(t, p[0].Name+"_"+effective, func(t *testing.T) { knownStart(t, p[0], effective, false, 0, 0) })
		}
	}
}

func TestExplicitChainMustMatchKnownDatadir(t *testing.T) {
	for i, p := range [][2]chainspec.Spec{
		{chainspec.Sepolia, chainspec.Mainnet},
		{chainspec.Hoodi, chainspec.Sepolia},
		{chainspec.Mainnet, chainspec.Bloatnet},
		{chainspec.Bloatnet, chainspec.Mainnet},
	} {
		for _, effective := range []string{p[0].Name, p[1].Name} {
			isolatedStart(t, p[0].Name+"_"+effective, func(t *testing.T) {
				knownStart(t, p[0], effective, true, uint64(31+i), uint64(113+i))
			})
		}
	}
}

func TestExplicitPublicChainRejectsCustomGenesis(t *testing.T) {
	for i, s := range []chainspec.Spec{chainspec.Mainnet, chainspec.Sepolia} {
		isolatedStart(t, s.Name+"_known", func(t *testing.T) { knownStart(t, s, s.Name, true, 0, 0) })
		isolatedStart(t, s.Name+"_custom", func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			g := eth.PrivateGenesisForTest(s.Name, uint64(73+i))
			hash := eth.SeedIdentityForTest(t, dirs, g, 0)
			require.Empty(t, chainspec.ChainSpecsByGenesisHash(hash))
			tester, err := startStored(t, dirs, s.Name, true, 0)
			if err == nil {
				require.NoError(t, tester.Close())
			}
			require.Errorf(t, err, "explicit %s accepted custom genesis %s", s.Name, hash)
			var mismatch *genesiswrite.GenesisMismatchError
			require.NotErrorAs(t, err, &mismatch)
			message := strings.ReplaceAll(err.Error(), dirs.DataDir, "datadir")
			require.Contains(t, message, "eth.New:")
			require.Regexp(t, "(?i)custom|genesis|unrecognized|unrecognised", message)
		})
	}
}

func TestExplicitDevRestartsStoredDevGenesis(t *testing.T) {
	for _, nonce := range []uint64{0, 47} {
		isolatedStart(t, fmt.Sprint(nonce), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			g := chainspec.DeveloperGenesisBlock()
			g.Nonce = nonce
			hash := eth.SeedIdentityForTest(t, dirs, g, 0)
			require.Empty(t, g.Config.ChainName)
			for _, start := range []string{"first", "restart"} {
				t.Run(start, func(t *testing.T) {
					cfg := eth.DiskConfigForTest(dirs)
					eth.ParseStartFlagsForTest(t, cfg, "dev", true, "--downloader.api.addr=127.0.0.1:1")
					cfg.InternalCL = false
					cfg.Snapshot.NoDownloader = true
					cfg.Snapshot.DownloaderAddr = ""
					cfg.KeepStoredChainConfig = true
					backend, err := startBackend(t, cfg, nil)
					require.NoError(t, err)
					eth.CheckGenesisForTest(t, backend.ChainDB(), hash, g)
					id, err := backend.NetVersion()
					require.NoError(t, err)
					require.EqualValues(t, 1337, id)
				})
			}
		})
	}
}

func startFromDisk(t *testing.T, cfg *ethconfig.Config, dl *downloadercfg.Cfg) (kv.RoDB, error) {
	t.Helper()
	backend, err := startBackend(t, cfg, dl)
	if err != nil {
		return nil, err
	}
	return backend.ChainDB(), nil
}

func startBackend(t *testing.T, cfg *ethconfig.Config, dl *downloadercfg.Cfg) (*eth.Ethereum, error) {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	nc := &nodecfg.Config{
		Dirs: cfg.Dirs, MdbxDBSizeLimit: datasize.GB,
		P2P: p2p.Config{PrivateKey: key, ListenAddr: "127.0.0.1:0", NoDiscovery: true, NoDial: true, MaxPeers: 1, MaxPendingPeers: 1, ProtocolVersion: []uint{direct.ETH68}},
	}
	nc.Http.JWTSecretPath = filepath.Join(cfg.Dirs.DataDir, "jwt.hex")
	nc.Http.AuthRpcHTTPListenAddress = "127.0.0.1"
	stack, err := node.New(t.Context(), nc, log.New())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, stack.Close()) })
	backend, err := eth.New(t.Context(), stack, cfg, dl, log.New(), nil)
	if err != nil {
		return nil, err
	}
	if err := backend.Init(stack, cfg); err != nil {
		require.NoError(t, backend.Stop())
		return nil, err
	}
	if err := stack.Start(); err != nil {
		return nil, err
	}
	return backend, nil
}

type diskStarter struct {
	name  string
	start func(*testing.T, *ethconfig.Config, *downloadercfg.Cfg) (kv.RoDB, error)
}

func startWithHarnessOptions(t *testing.T, cfg *ethconfig.Config, dl *downloadercfg.Cfg) (kv.RoDB, error) {
	t.Helper()
	var live *ethconfig.Config
	args := engineapitester.EngineApiTesterInitArgs{
		DataDir: cfg.Dirs.DataDir, Logger: log.New(), NoGenesisCommit: true, DownloaderCfg: dl,
		NoEmptyBlock1: true, DisableTxPool: true,
		EthConfigTweaker: func(c *ethconfig.Config) {
			pool := c.TxPool
			*c = *cfg
			c.TxPool = pool
			live = c
		},
	}
	tester, err := engineapitester.InitialiseEngineApiTester(t.Context(), args)
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { require.NoError(t, tester.Close()) })
	cfg.CaplinConfig.NetworkId = live.CaplinConfig.NetworkId
	cfg.InternalCL = live.InternalCL
	return tester.ChainDB, nil
}

func omitGenesisName(t *testing.T, file string) {
	t.Helper()
	data, err := os.ReadFile(file)
	require.NoError(t, err)
	var genesis, config map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &genesis))
	require.NoError(t, json.Unmarshal(genesis["config"], &config))
	delete(config, "chainName")
	genesis["config"], err = json.Marshal(config)
	require.NoError(t, err)
	data, err = json.Marshal(genesis)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(file, data, 0o600))
}

func TestEmptyDatadirWritesDefaultGenesis(t *testing.T) {
	for _, emptyDB := range []bool{false, true} {
		for _, runner := range diskStarters {
			isolatedStart(t, fmt.Sprint(emptyDB)+"_"+runner.name, func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				if emptyDB {
					db := eth.IdentityDBForTest(t, dirs)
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
				cfg := eth.DiskConfigForTest(dirs)
				eth.ParseStartFlagsForTest(t, cfg, "mainnet", false, "--downloader.api.addr=127.0.0.1:1")
				cfg.InternalCL = false
				cfg.TxPool.Disable = true
				cfg.Snapshot.NoDownloader = true
				cfg.Snapshot.DownloaderAddr = ""
				cfg.KeepStoredChainConfig = true
				db, err := runner.start(t, cfg, nil)
				require.NoError(t, err)
				eth.CheckGenesisForTest(t, db, chainspec.Mainnet.GenesisHash, chainspec.Mainnet.Genesis())
			})
		}
	}
}

type startTransport func(*http.Request) (*http.Response, error)

func (f startTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func loopbackBootnodes(t *testing.T) []string {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	return []string{enode.NewV4(&key.PublicKey, net.IPv4(127, 0, 0, 1), 1, 1).URLv4()}
}

type startSources struct {
	url                                   string
	manifests, webseedLists, webseedFiles atomic.Int32
	webseedNames                          chan string
	checkpoints                           chan string
	slotSeconds                           atomic.Uint64
}

const startManifest = "'salt-blocks.txt' = 'dadadadadadadadadadadadadadadadadadadada'\n"

func recordStartSources(t *testing.T) *startSources {
	t.Helper()
	s := &startSources{webseedNames: make(chan string, 8), checkpoints: make(chan string, 2)}
	stop := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "GET required", http.StatusMethodNotAllowed)
			return
		}
		switch {
		case r.URL.Path == "/manifest.toml":
			s.manifests.Add(1)
			_, _ = fmt.Fprint(w, startManifest)
		case strings.HasPrefix(r.URL.Path, "/webseed/"):
			s.webseedLists.Add(1)
			s.webseedNames <- filepath.Base(r.URL.Path)
			_, _ = fmt.Fprintf(w, "'local' = 'v1:http://%s/files'\n", r.Host)
		case strings.HasPrefix(r.URL.Path, "/checkpoint/"):
			s.checkpoints <- strings.Split(r.URL.Path, "/")[2]
			select {
			case <-r.Context().Done():
			case <-stop:
			}
		case strings.HasPrefix(r.URL.Path, "/files/"):
			s.webseedFiles.Add(1)
			http.NotFound(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(func() { close(stop); server.Close() })
	u, err := url.Parse(server.URL)
	require.NoError(t, err)
	s.url = server.URL
	transport := server.Client().Transport
	http.DefaultClient = &http.Client{Transport: startTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host == u.Host {
			if strings.HasPrefix(req.URL.Path, "/checkpoint/") {
				s.slotSeconds.Store(clparams.GetBeaconConfig().SecondsPerSlot)
			}
			return transport.RoundTrip(req)
		}
		if req.URL.Host == "raw.githubusercontent.com" && strings.Contains(req.URL.Path, "/webseed/") {
			redirected := req.Clone(req.Context())
			redirected.URL.Scheme, redirected.URL.Host, redirected.Host = u.Scheme, u.Host, u.Host
			redirected.URL.Path = "/webseed/" + filepath.Base(req.URL.Path)
			return transport.RoundTrip(redirected)
		}
		return nil, fmt.Errorf("unexpected outbound request %s", req.URL)
	})}
	clparams.ConfigurableCheckpointsURLs = nil
	for id := range clparams.CheckpointSyncEndpoints {
		clparams.CheckpointSyncEndpoints[id] = []string{fmt.Sprintf("%s/checkpoint/%d", server.URL, id)}
	}
	return s
}

var diskStarters = []diskStarter{{"node", startFromDisk}, {"harness", startWithHarnessOptions}}

func localStartNetworking(t *testing.T, cfg *ethconfig.Config, dl *downloadercfg.Cfg) {
	t.Helper()
	cfg.TxPool.Disable = true
	cfg.CaplinConfig.StaticPeers = []string{}
	cfg.CaplinConfig.BootstrapNodes = loopbackBootnodes(t)
	dl.ClientConfig.NoDHT = true
	dl.ClientConfig.DisableTrackers = true
	dl.ClientConfig.NoDefaultPortForwarding = true
	dl.ClientConfig.DialForPeerConns = false
	dl.ClientConfig.AcceptPeerConnections = false
	dl.ClientConfig.DisableIPv6 = true
	dl.ClientConfig.ListenHost = func(string) string { return "127.0.0.1" }
	dl.ClientConfig.ListenPort = 0
}

func (s *startSources) expectNoRequests(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		assert.Zero(t, s.manifests.Load(), "private manifest GETs")
		assert.Zero(t, s.webseedLists.Load(), "private webseed list GETs")
		assert.Zero(t, s.webseedFiles.Load(), "private webseed file GETs")
		select {
		case network := <-s.checkpoints:
			t.Errorf("private chain sent a request to checkpoint network %s", network)
		default:
		}
	})
}

func startWithSources(t *testing.T, runner diskStarter, g *types.Genesis, stored bool, effective, networkFlag string, custom bool) {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	sources := recordStartSources(t)
	require.NoError(t, os.MkdirAll(dirs.Log, 0o700))
	var h common.Hash
	var args []string
	if stored {
		h = eth.SeedIdentityForTest(t, dirs, g, 0)
	} else {
		require.NoFileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
		var err error
		h, err = genesiswrite.GenesisHashWithOverrides(g, nil, nil)
		require.NoError(t, err)
		args = append(args, eth.GenesisFileFlagForTest(t, dirs, g))
	}
	if networkFlag != "" {
		args = append(args, "--networkid="+networkFlag)
	}
	args = append(args, "--"+utils.SnapChainTomlURLFlag.Name+"="+sources.url+"/manifest.toml")
	cfg := eth.DiskConfigForTest(dirs)
	dl := eth.ParseStartFlagsForTest(t, cfg, effective, false, args...)
	require.NotNil(t, dl)
	require.False(t, cfg.Snapshot.NoDownloader)
	if runner.name == "harness" && stored && networkFlag == "" {
		cfg.NetworkID = 0
	}
	require.Equal(t, !stored, cfg.GenesisFromFile)
	cfg.KeepStoredChainConfig = true
	cfg.InternalCL = true
	cfg.CaplinConfig.NetworkId = clparams.CustomNetwork
	localStartNetworking(t, cfg, dl)
	if custom {
		sources.expectNoRequests(t)
	}
	db, err := runner.start(t, cfg, dl)
	require.NoError(t, err)
	eth.CheckGenesisForTest(t, db, h, g)
	_, pattern := http.DefaultServeMux.Handler(httptest.NewRequestWithContext(t.Context(), http.MethodGet, downloader.TorrentClientStatusPath, nil))
	if custom {
		require.Empty(t, chainspec.ChainSpecsByGenesisHash(h))
		assert.Empty(t, pattern, "local downloader registered its status handler")
		assert.NoFileExists(t, filepath.Join(dirs.Downloader, "mdbx.dat"))
		assert.False(t, cfg.InternalCL && clparams.EmbeddedSupported(uint64(cfg.CaplinConfig.NetworkId)), "selected public Caplin network %d", cfg.CaplinConfig.NetworkId)
		return
	}
	require.EqualValues(t, 1, sources.manifests.Load(), "known manifest GETs")
	require.Positive(t, sources.webseedLists.Load(), "known webseed list GETs")
	require.Eventually(t, func() bool { return sources.webseedFiles.Load() > 0 }, 5*time.Second, 10*time.Millisecond, "known webseed file GETs")
	require.Equal(t, downloader.TorrentClientStatusPath, pattern)
	require.FileExists(t, filepath.Join(dirs.Downloader, "mdbx.dat"))
}

type identitySequence struct {
	seed, file *types.Genesis
	keep       bool
	chain      string
	networkID  uint64
	hash       common.Hash
	stored     string
	public     string
}

func (seq identitySequence) run(t *testing.T, name string) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		path := isolatedStart(t, "first", func(t *testing.T) {
			dirs := datadir.New(os.Getenv("ERIGON_START_IDENTITY_DIR"))
			switch {
			case seq.seed == nil:
				require.NoFileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
			case seq.seed.Config.ChainName == "":
				initUnnamedGenesis(t, dirs, seq.seed, "")
				db := eth.IdentityDBForTest(t, dirs)
				eth.CheckGenesisForTest(t, db, seq.hash, seq.seed)
				db.Close()
			default:
				require.Equal(t, seq.hash, eth.SeedIdentityForTest(t, dirs, seq.seed, 0))
			}
			if seq.file != nil {
				flag := eth.GenesisFileFlagForTest(t, dirs, seq.file)
				if seq.file.Config.ChainName == "" {
					omitGenesisName(t, strings.TrimPrefix(flag, "--override.genesis="))
				}
			}
			seq.start(t, dirs)
		})
		isolatedStartIn(t, "second", path, func(t *testing.T) {
			dirs := datadir.Open(os.Getenv("ERIGON_START_IDENTITY_DIR"))
			require.FileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
			seq.start(t, dirs)
		})
		isolatedStartIn(t, "reset", path, func(t *testing.T) {
			dirs := datadir.Open(os.Getenv("ERIGON_START_IDENTITY_DIR"))
			require.FileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
			seq.reset(t, dirs)
		})
	})
}

func (seq identitySequence) start(t *testing.T, dirs datadir.Dirs) {
	t.Helper()
	require.NoError(t, os.MkdirAll(dirs.Log, 0o700))
	sources := recordStartSources(t)
	var args []string
	if seq.file != nil {
		args = append(args, "--override.genesis="+filepath.Join(dirs.DataDir, "genesis.json"))
	}
	if seq.keep {
		args = append(args, "--keep.stored.chain.config")
	}
	if seq.chain != "" {
		args = append(args, "--chain="+seq.chain)
	}
	if seq.networkID != 0 {
		args = append(args, fmt.Sprintf("--networkid=%d", seq.networkID))
	}
	cfg := eth.DiskConfigForTest(dirs)
	dl := eth.ParseStartArgsForTest(t, cfg, args...)
	require.NotNil(t, dl)
	require.Equal(t, seq.keep, cfg.KeepStoredChainConfig)
	require.Equal(t, seq.file != nil, cfg.GenesisFromFile)
	require.False(t, cfg.Snapshot.NoDownloader)
	cfg.Snapshot.ChainTomlURL = sources.url + "/manifest.toml"
	localStartNetworking(t, cfg, dl)
	manifest, readErr := os.ReadFile(dirs.PreverifiedPath())
	if !errors.Is(readErr, os.ErrNotExist) {
		require.NoError(t, readErr)
	}
	if seq.public == "" {
		sources.expectNoRequests(t)
	}
	backend, startErr := startBackend(t, cfg, dl)
	require.NoErrorf(t, startErr, "start with %v", args)
	require.Equal(t, seq.hash, backend.GenesisBlock().Hash(), "running block 0")
	require.NoError(t, backend.ChainDB().View(t.Context(), func(tx kv.Tx) error {
		hash, err := rawdb.ReadCanonicalHash(tx, 0)
		require.NoError(t, err)
		require.Equal(t, seq.hash, hash, "stored block 0")
		stored, err := rawdb.ReadChainConfig(tx, hash)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, seq.stored, stored.ChainName, "stored block 0 name")
		if seq.seed != nil && seq.file != nil {
			want := seq.file.Config
			if seq.keep {
				want = seq.seed.Config
			}
			assert.Equal(t, want.OsakaTime, stored.OsakaTime, "Osaka time with keep=%t", seq.keep)
			assert.Equal(t, want.AmsterdamTime, stored.AmsterdamTime, "Amsterdam time with keep=%t", seq.keep)
		}
		return nil
	}))
	if seq.networkID != 0 {
		got, err := backend.NetVersion()
		require.NoError(t, err)
		assert.Equal(t, seq.networkID, got, "EL network ID")
	}
	reader, _ := backend.BlockIO()
	assert.Equal(t, seq.public, reader.FreezingCfg().ChainName, "block reader chain")
	_, pattern := http.DefaultServeMux.Handler(httptest.NewRequestWithContext(t.Context(), http.MethodGet, downloader.TorrentClientStatusPath, nil))
	if seq.public == "" {
		assert.False(t, cfg.InternalCL, "embedded Caplin on a private chain")
		assert.Empty(t, pattern, "private downloader handler")
		assert.NoFileExists(t, filepath.Join(dirs.Downloader, "mdbx.dat"))
		return
	}
	assert.Equal(t, downloader.TorrentClientStatusPath, pattern, "public downloader handler")
	assert.FileExists(t, filepath.Join(dirs.Downloader, "mdbx.dat"))
	if manifest == nil {
		assert.EqualValues(t, 1, sources.manifests.Load(), "manifest GETs for %s", seq.public)
		manifest = []byte(startManifest)
	}
	assert.Equal(t, manifest, snapcfg.GetToml(seq.public), "manifest for %s", seq.public)
	assert.Positive(t, sources.webseedLists.Load(), "webseed list GETs for %s", seq.public)
	for len(sources.webseedNames) > 0 {
		assert.Equal(t, seq.public+".toml", <-sources.webseedNames, "webseed list")
	}
	_, _, network, err := clparams.GetConfigsByNetworkName(seq.public)
	require.NoError(t, err)
	require.Equal(t, network, cfg.CaplinConfig.NetworkId, "Caplin network")
	require.True(t, cfg.InternalCL, "embedded Caplin for %s", seq.public)
	select {
	case got := <-sources.checkpoints:
		assert.Equal(t, fmt.Sprint(network), got, "checkpoint network")
	case <-time.After(20 * time.Second):
		t.Fatalf("no checkpoint request for %s", seq.public)
	}
}

func (seq identitySequence) reset(t *testing.T, dirs datadir.Dirs) {
	t.Helper()
	const manifest = "'salt-state.txt' = 'abababababababababababababababababababab'\n"
	if err := dir.RemoveFile(dirs.PreverifiedPath()); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	require.NoError(t, os.WriteFile(dirs.PreverifiedPath(), []byte(manifest), 0o600))
	cmd := app.MakeApp("erigon", nil, erigoncli.DefaultFlags)
	cmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
	err := cmd.Run(t.Context(), []string{"erigon", "--log.dir.disable", "snapshots", "reset", "--datadir", dirs.DataDir, "--preverified", "local"})
	if seq.public == "" {
		require.Errorf(t, err, "reset accepted custom chain %q", seq.stored)
		require.Regexp(t, "(?i)custom|genesis|unrecogni[sz]ed chain", err.Error())
		require.Empty(t, os.Getenv(snapcfg.RemotePreverifiedEnvKey))
		require.FileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
		return
	}
	require.NoError(t, err)
	require.Equal(t, manifest, string(snapcfg.GetToml(seq.public)), "reset manifest for %s", seq.public)
	require.NoDirExists(t, dirs.Chaindata)
}

func TestNamedGenesisFileStartsAndRestartsOnItsPublicNetwork(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	for _, s := range []chainspec.Spec{chainspec.Sepolia, chainspec.Chiado, chainspec.Bloatnet, chainspec.Mainnet} {
		identitySequence{
			file: eth.NamedGenesisForTest(s, s.Name), hash: s.GenesisHash, stored: s.Name, public: s.Name,
		}.run(t, s.Name)
	}
}

func TestUnnamedGenesisFileStaysPrivateOnPublicHash(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	for _, s := range []chainspec.Spec{chainspec.Sepolia, chainspec.Bloatnet} {
		identitySequence{file: eth.NamedGenesisForTest(s, ""), hash: s.GenesisHash}.run(t, s.Name)
	}
}

func TestGenesisFileWithUnmatchedNameStaysPrivate(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	for _, tc := range []struct {
		spec chainspec.Spec
		name string
	}{
		{chainspec.Bloatnet, "sepolia"},
		{chainspec.Sepolia, "mainnet"},
		{chainspec.Mainnet, "private-shadow"},
		{chainspec.Sepolia, "local-test"},
	} {
		identitySequence{
			file: eth.NamedGenesisForTest(tc.spec, tc.name), hash: tc.spec.GenesisHash, stored: tc.name,
		}.run(t, tc.spec.Name+"_"+tc.name)
	}
}

func TestUnknownNetworkIDAloneKeepsMainnetAndTheExplicitELID(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	for _, id := range []uint64{87654321, 42345678} {
		identitySequence{
			networkID: id, hash: chainspec.Mainnet.GenesisHash, stored: "mainnet", public: "mainnet",
		}.run(t, fmt.Sprint(id))
	}
}

func TestKnownNetworkIDAloneSelectsItsPublicChain(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	for _, tc := range []struct {
		id   uint64
		spec chainspec.Spec
	}{
		{11155111, chainspec.Sepolia},
		{12159, chainspec.Bloatnet},
	} {
		identitySequence{
			networkID: tc.id, hash: tc.spec.GenesisHash, stored: tc.spec.Name, public: tc.spec.Name,
		}.run(t, fmt.Sprint(tc.id))
	}
}

func TestPublicGenesisOverrideKeepsStoredShadowChainPrivate(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	for _, name := range []string{"private-shadow", "local-replay"} {
		seed := eth.NamedGenesisForTest(chainspec.Mainnet, name)
		file := eth.NamedGenesisForTest(chainspec.Mainnet, "mainnet")
		if name == "local-replay" {
			seed.Config.AmsterdamTime = common.NewUint64(2000000000)
			file.Config.AmsterdamTime = common.NewUint64(2100000000)
		}
		identitySequence{
			seed: seed, file: file, hash: chainspec.Mainnet.GenesisHash, stored: name,
		}.run(t, name)
	}
}

func TestChainAndGenesisFlagsAreMutuallyExclusive(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	const child = "ERIGON_TEST_CHAIN_CONFLICT"
	if path := os.Getenv(child); path != "" {
		cfg := eth.DiskConfigForTest(datadir.New(path))
		eth.ParseStartArgsForTest(t, cfg, "--chain="+os.Getenv("ERIGON_TEST_EXPLICIT_CHAIN"), "--override.genesis="+filepath.Join(path, "genesis.json"))
		t.Fatal("SetEthConfig accepted both --chain and --override.genesis")
	}
	for _, s := range []chainspec.Spec{chainspec.Mainnet, chainspec.Sepolia} {
		t.Run(s.Name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			eth.GenesisFileFlagForTest(t, dirs, eth.NamedGenesisForTest(s, s.Name))
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestChainAndGenesisFlagsAreMutuallyExclusive$")
			cmd.Env = append(os.Environ(), child+"="+dirs.DataDir, "ERIGON_TEST_EXPLICIT_CHAIN="+s.Name, "TMPDIR="+dirs.Tmp)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit, "%s", out)
			require.Equal(t, 1, exit.ExitCode(), "%s", out)
			require.Contains(t, string(out), "Fatal: --override.genesis and --chain are mutually exclusive")
		})
	}
}

func TestCustomRestartDisablesPublicSources(t *testing.T) {
	for _, runner := range diskStarters {
		for i, flag := range []string{"", "1"} {
			isolatedStart(t, runner.name+"_custom_"+flag, func(t *testing.T) {
				startWithSources(t, runner, eth.PrivateGenesisForTest("mainnet", uint64(130+i)), true, "mainnet", flag, true)
			})
			isolatedStart(t, runner.name+"_known_"+flag, func(t *testing.T) {
				startWithSources(t, runner, chainspec.Mainnet.Genesis(), true, "mainnet", flag, false)
			})
		}
	}
}

func TestCustomFirstStartDisablesPublicSources(t *testing.T) {
	for _, runner := range diskStarters {
		for i, s := range []chainspec.Spec{chainspec.Mainnet, chainspec.Sepolia} {
			isolatedStart(t, runner.name+"_"+s.Name+"_custom", func(t *testing.T) {
				startWithSources(t, runner, eth.PrivateGenesisForTest(s.Name, uint64(170+i)), false, s.Name, "", true)
			})
			isolatedStart(t, runner.name+"_"+s.Name+"_known", func(t *testing.T) { startWithSources(t, runner, s.Genesis(), false, s.Name, "", false) })
		}
	}
}

func TestEmbeddedCaplinUsesStoredChainWithDifferentNetworkID(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	for _, s := range []chainspec.Spec{chainspec.Sepolia, chainspec.Chiado} {
		for _, id := range []uint64{1, s.Config.ChainID.Uint64(), 87654321} {
			identitySequence{
				seed: s.Genesis(), chain: s.Name, networkID: id, hash: s.GenesisHash, stored: s.Name, public: s.Name,
			}.run(t, fmt.Sprintf("%s_%d", s.Name, id))
		}
	}
}

func TestExplicitChainRecordsOnlyTheChainFlag(t *testing.T) {
	for _, tc := range []struct {
		name, chain string
		explicit    bool
		flags       []string
	}{
		{"default", "mainnet", false, nil},
		{"network", "mainnet", false, []string{"--networkid=1"}},
		{"chain", "mainnet", true, nil},
		{"both", "sepolia", true, []string{"--networkid=1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := eth.DiskConfigForTest(datadir.New(t.TempDir()))
			flags := append([]string{"--downloader.api.addr=127.0.0.1:1"}, tc.flags...)
			eth.ParseStartFlagsForTest(t, cfg, tc.chain, tc.explicit, flags...)
			require.Equal(t, tc.explicit, cfg.ExplicitChain)
		})
	}
}

func TestSuppliedBeaconConfigUsesOnlyExplicitBootnodes(t *testing.T) {
	for _, preset := range []string{"minimal", "mainnet"} {
		t.Run(preset, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(file, []byte("PRESET_BASE: "+preset+"\n"), 0o600))
			for _, explicit := range [][]string{nil, loopbackBootnodes(t)} {
				_, network, err := clparams.CustomConfig(file)
				require.NoError(t, err)
				config := clparams.CaplinConfig{CustomConfigPath: file, BootstrapNodes: explicit}
				config.ApplyNetworkOverrides(&network)
				if len(explicit) == 0 {
					assert.Len(t, network.BootNodes, 0, "inherited %d bootnodes", len(network.BootNodes))
				} else {
					require.Equal(t, explicit, network.BootNodes)
				}
			}
		})
	}
}

func TestCustomDatadirStartsCaplinWithSuppliedBeaconConfig(t *testing.T) {
	for _, seconds := range []uint64{3, 7} {
		isolatedStart(t, fmt.Sprint(seconds), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			fixture := eth.DiskConfigForTest(dirs)
			eth.ParseStartFlagsForTest(t, fixture, "dev", true, "--dev.slot-time="+fmt.Sprint(seconds), "--downloader.api.addr=127.0.0.1:1")
			g := eth.PrivateGenesisForTest("mainnet", seconds)
			hash := eth.SeedIdentityForTest(t, dirs, g, 0)
			sources := recordStartSources(t)
			clparams.ConfigurableCheckpointsURLs = []string{sources.url + "/checkpoint/supplied"}
			cfg := eth.DiskConfigForTest(dirs)
			cfg.InternalCL = true
			cfg.CaplinConfig.CustomGenesisStatePath = fixture.CaplinConfig.CustomGenesisStatePath
			cfg.CaplinConfig.CustomConfigPath = fixture.CaplinConfig.CustomConfigPath
			cfg.CaplinConfig.CaplinNAT = "none"
			cfg.CaplinConfig.BootstrapNodes = loopbackBootnodes(t)
			cfg.CaplinConfig.StaticPeers = []string{}
			db, err := startFromDisk(t, cfg, nil)
			require.NoError(t, err)
			eth.CheckGenesisForTest(t, db, hash, g)
			select {
			case <-sources.checkpoints:
				require.Equal(t, seconds, sources.slotSeconds.Load(), "slot duration from the running Caplin")
			case <-time.After(20 * time.Second):
				t.Fatal("supplied beacon config did not reach the local checkpoint endpoint")
			}
		})
	}
}

func TestPrivateNetworkIDRestartsKnownSepolia(t *testing.T) {
	isolatedStart(t, "sepolia", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		eth.SeedIdentityForTest(t, dirs, chainspec.Sepolia.Genesis(), 0)
		cfg := eth.DiskConfigForTest(dirs)
		eth.ParseStartArgsForTest(t, cfg, "--networkid=87654321", "--downloader.api.addr=127.0.0.1:1")
		require.False(t, cfg.ExplicitChain)
		require.EqualValues(t, 87654321, cfg.NetworkID)
		cfg.Snapshot.NoDownloader = true
		_, err := startFromDisk(t, cfg, nil)
		require.NoError(t, err, "private network ID must allow a known Sepolia datadir to restart")
		require.EqualValues(t, chainspec.SepoliaChainID, cfg.CaplinConfig.NetworkId)
		require.True(t, cfg.InternalCL)
	})
}

func TestCustomWithoutBeaconConfigReportsNoInternalCL(t *testing.T) {
	isolatedStart(t, "implicit_mainnet", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		eth.SeedIdentityForTest(t, dirs, eth.PrivateGenesisForTest("private", 758), 0)
		cfg := eth.DiskConfigForTest(dirs)
		eth.ParseStartFlagsForTest(t, cfg, "mainnet", false, "--downloader.api.addr=127.0.0.1:1")
		cfg.Snapshot.NoDownloader = true
		_, err := startFromDisk(t, cfg, nil)
		require.NoError(t, err)
		require.False(t, clparams.EmbeddedSupported(uint64(cfg.CaplinConfig.NetworkId)))
		require.False(t, cfg.CaplinConfig.IsDevnet())
		require.Falsef(t, cfg.InternalCL, "InternalCL=%t with no beacon service", cfg.InternalCL)
	})
}

func TestRestartPreservesPrivateNameWithPublicGenesisHash(t *testing.T) {
	for _, keep := range []bool{true, false} {
		isolatedStart(t, fmt.Sprint(keep), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			g := eth.NamedGenesisForTest(chainspec.Mainnet, "private-shadow")
			require.Equal(t, chainspec.Mainnet.GenesisHash, eth.SeedIdentityForTest(t, dirs, g, 0))
			sources := recordStartSources(t)
			cfg := eth.DiskConfigForTest(dirs)
			dl := eth.ParseStartFlagsForTest(t, cfg, "mainnet", false)
			cfg.KeepStoredChainConfig = keep
			cfg.InternalCL = false
			cfg.Snapshot.NoDownloader = true
			db, err := startFromDisk(t, cfg, dl)
			require.NoError(t, err)
			assert.EqualValues(t, 0, sources.webseedLists.Load(), "public webseed list requests")
			eth.CheckGenesisForTest(t, db, chainspec.Mainnet.GenesisHash, g)
		})
	}
}

func TestUnnamedGenesisOverridePreservesPrivateNameAfterStateReset(t *testing.T) {
	isolatedStart(t, "private-shadow", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		spec := chainspec.Mainnet
		private := eth.NamedGenesisForTest(spec, "private-shadow")
		require.Equal(t, spec.GenesisHash, eth.SeedIdentityForTest(t, dirs, private, 0))
		eth.ResetStartupStateForTest(t, dirs, spec.GenesisHash)

		t.Run("override", func(t *testing.T) {
			cfg := eth.DiskConfigForTest(dirs)
			file := eth.GenesisFileFlagForTest(t, dirs, eth.NamedGenesisForTest(spec, ""))
			eth.ParseStartFlagsForTest(t, cfg, spec.Name, false, file, "--downloader.api.addr=127.0.0.1:1")
			cfg.InternalCL = false
			cfg.Snapshot.NoDownloader = true
			db, err := startFromDisk(t, cfg, nil)
			require.NoError(t, err)
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				saved, err := rawdb.ReadGenesis(tx)
				require.NoError(t, err)
				require.NotNil(t, saved)
				require.NotNil(t, saved.Config)
				assert.Equal(t, private.Config.ChainName, saved.Config.ChainName, "saved genesis name")
				return nil
			}))
			eth.CheckGenesisForTest(t, db, spec.GenesisHash, private)
		})
		cfg := eth.DiskConfigForTest(dirs)
		eth.ParseStartFlagsForTest(t, cfg, spec.Name, true, "--downloader.api.addr=127.0.0.1:1")
		cfg.InternalCL = false
		cfg.Snapshot.NoDownloader = true
		_, err := startBackend(t, cfg, nil)
		require.ErrorContains(t, err, `explicit chain "mainnet" does not match custom genesis`)
	})
}

func TestForeignGenesisOverridePreservesBlobCutoff(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	const readKey = "ERIGON_TEST_OBSERVE_CUTOFF"
	if path := os.Getenv(readKey); path != "" {
		db, err := mdbx.New(dbcfg.ChainDB, log.New()).Path(path).Readonly(true).Accede(true).Open(t.Context())
		require.NoError(t, err)
		defer db.Close()
		require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
			slot, err := rawdb.ReadCaplinBlobsArchiveFromSlot(tx)
			require.NoError(t, err)
			require.EqualValues(t, 17, slot, "committed cutoff after GenesisMismatchError")
			return nil
		}))
		return
	}
	isolatedStart(t, "hoodi_on_sepolia", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		require.Equal(t, chainspec.Sepolia.GenesisHash, eth.SeedIdentityForTest(t, dirs, chainspec.Sepolia.Genesis(), 17))
		cfg := eth.DiskConfigForTest(dirs)
		eth.ParseStartFlagsForTest(t, cfg, "mainnet", false, eth.GenesisFileFlagForTest(t, dirs, chainspec.Hoodi.Genesis()), "--downloader.api.addr=127.0.0.1:1")
		cfg.CaplinConfig.BlobsArchiveFromSlot = 83
		_, err := startFromDisk(t, cfg, nil)
		var mismatch *genesiswrite.GenesisMismatchError
		require.ErrorAs(t, err, &mismatch)
		require.Equal(t, chainspec.Hoodi.GenesisHash, mismatch.New)
		require.Equal(t, chainspec.Sepolia.GenesisHash, mismatch.Stored)
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestForeignGenesisOverridePreservesBlobCutoff$")
		cmd.Env = append(os.Environ(), readKey+"="+dirs.Chaindata)
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
	})
}

func TestExplicitEmptyWebseedDisablesDefaultList(t *testing.T) {
	isolatedStart(t, "mainnet", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		eth.SeedIdentityForTest(t, dirs, chainspec.Mainnet.Genesis(), 0)
		cfg := eth.DiskConfigForTest(dirs)
		sources := recordStartSources(t)
		dl := eth.ParseStartArgsForTest(t, cfg, "--webseed=")
		require.True(t, utils.WebSeedsFlag.IsSet())
		cfg.InternalCL = false
		cfg.Snapshot.NoDownloader = true
		_, err := startFromDisk(t, cfg, dl)
		require.NoError(t, err)
		assert.EqualValues(t, 0, sources.webseedLists.Load(), "default list GETs with --webseed=")
		assert.Empty(t, dl.WebSeedUrls)
	})
}

func TestUnreadableDatabaseAtNodeStartGivesRemovalHint(t *testing.T) {
	t.Run("damaged_file", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Chaindata, "mdbx.dat"), bytes.Repeat([]byte{0x77}, 64*1024), 0o600))
		_, err := startFromDisk(t, eth.DiskConfigForTest(dirs), nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "remove the chaindata directory")
	})
}

func TestRegisteredELChainWithoutEmbeddedCL(t *testing.T) {
	isolatedStart(t, "test", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		g := eth.NamedGenesisForTest(chainspec.Test, chainspec.Test.Name)
		require.Equal(t, chainspec.Test.GenesisHash, eth.SeedIdentityForTest(t, dirs, g, 0))
		cfg := eth.DiskConfigForTest(dirs)
		cfg.Snapshot.ChainName = chainspec.Test.Name
		_, err := startFromDisk(t, cfg, nil)
		require.NoError(t, err, "EL-only start with a known identity")
	})
}

func TestFreshRegisteredChainKeepsNameOnRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	dirs := datadir.New(t.TempDir())
	spec := chainspec.Test
	for _, start := range []string{"first", "restart"} {
		t.Run(start, func(t *testing.T) {
			cfg := eth.DiskConfigForTest(dirs)
			eth.ParseStartFlagsForTest(t, cfg, spec.Name, true, "--downloader.api.addr=127.0.0.1:1")
			cfg.Snapshot.NoDownloader = true
			backend, err := startBackend(t, cfg, nil)
			require.NoError(t, err)
			reader, _ := backend.BlockIO()
			assert.Equal(t, spec.Name, reader.FreezingCfg().ChainName)
			eth.CheckGenesisForTest(t, backend.ChainDB(), spec.GenesisHash, eth.NamedGenesisForTest(spec, spec.Name))
		})
	}
}

func TestOverrideWithSharedHashUsesStoredNameForPublicSources(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	for _, tc := range []struct {
		name         string
		stored, file chainspec.Spec
	}{
		{"mainnet_on_bloatnet", chainspec.Bloatnet, chainspec.Mainnet},
		{"bloatnet_on_mainnet", chainspec.Mainnet, chainspec.Bloatnet},
		{"same_file", chainspec.Bloatnet, chainspec.Bloatnet},
	} {
		for _, keep := range []bool{false, true} {
			identitySequence{
				seed: eth.NamedGenesisForTest(tc.stored, tc.stored.Name), file: eth.NamedGenesisForTest(tc.file, tc.file.Name),
				keep: keep, hash: tc.stored.GenesisHash, stored: tc.stored.Name, public: tc.stored.Name,
			}.run(t, fmt.Sprintf("%s_keep_%t", tc.name, keep))
		}
	}
}

func serveWithEmbeddedCaplin(t *testing.T, ctx context.Context, chainName string, cfg *ethconfig.Config) <-chan error {
	t.Helper()
	spec, err := chainspec.ChainSpecByName(chainName)
	require.NoError(t, err)
	eth.SeedIdentityForTest(t, cfg.Dirs, spec.Genesis(), 0)
	cfg.Snapshot.ChainName = chainName
	cfg.InternalCL = true
	cfg.CaplinConfig.BootstrapNodes = loopbackBootnodes(t)
	cfg.CaplinConfig.StaticPeers = []string{}
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	nc := &nodecfg.Config{
		Dirs: cfg.Dirs, MdbxDBSizeLimit: datasize.GB, DisableSentry: true,
		P2P: p2p.Config{PrivateKey: key, ListenAddr: "127.0.0.1:0", NoDiscovery: true, NoDial: true, MaxPeers: 1, ProtocolVersion: []uint{direct.ETH68}},
	}
	nc.Http.JWTSecretPath = filepath.Join(cfg.Dirs.DataDir, "jwt.hex")
	nc.Http.AuthRpcHTTPListenAddress = "127.0.0.1"
	stopped := make(chan error, 1)
	go func() {
		n, err := erigond.New(ctx, nc, cfg, nil, log.New(), nil)
		if err == nil {
			err = n.Serve()
		}
		stopped <- err
	}()
	return stopped
}

func TestEmbeddedCaplinStartupErrorEndsServeWithCause(t *testing.T) {
	for _, tc := range []struct {
		chain  string
		status int
	}{{"sepolia", http.StatusTeapot}, {"chiado", 0}} {
		isolatedStart(t, tc.chain, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			cfg := eth.DiskConfigForTest(datadir.New(t.TempDir()))
			want := fmt.Sprint(tc.status)
			request := make(chan struct{}, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.status == 0 || r.URL.Path != "/eth/v2/debug/beacon/states/finalized" {
					t.Errorf("unexpected checkpoint request %s", r.URL)
					w.WriteHeader(http.StatusNotFound)
					return
				}
				http.Error(w, http.StatusText(tc.status), tc.status)
				select {
				case request <- struct{}{}:
				default:
				}
			}))
			defer server.Close()
			clparams.ConfigurableCheckpointsURLs = []string{server.URL}
			if tc.status == 0 {
				want = "missing-beacon-config.yaml"
				cfg.CaplinConfig.CustomConfigPath = filepath.Join(cfg.Dirs.DataDir, want)
				cfg.CaplinConfig.CustomGenesisStatePath = filepath.Join(cfg.Dirs.DataDir, "genesis.ssz")
			}
			stopped := serveWithEmbeddedCaplin(t, ctx, tc.chain, cfg)
			if tc.status != 0 {
				select {
				case <-request:
				case <-time.After(20 * time.Second):
					t.Fatal("embedded Caplin did not request its checkpoint")
				}
			}
			select {
			case err := <-stopped:
				require.ErrorContains(t, err, want, "embedded Caplin failure must reach the erigon caller")
			case <-time.After(10 * time.Second):
				cancel()
				select {
				case err := <-stopped:
					t.Fatalf("node remained live after Caplin failure %q; returned %v only after caller cancellation", want, err)
				case <-time.After(10 * time.Second):
					t.Fatal("node still running after caller cancellation")
				}
			}
		})
	}
}

func TestEmbeddedCaplinCallerCancellationEndsServeCleanly(t *testing.T) {
	isolatedStart(t, "sepolia", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		request := make(chan struct{}, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/eth/v2/debug/beacon/states/finalized" {
				t.Errorf("unexpected checkpoint request %s", r.URL)
			}
			request <- struct{}{}
			<-r.Context().Done()
		}))
		defer server.Close()
		defer server.CloseClientConnections()
		clparams.ConfigurableCheckpointsURLs = []string{server.URL}
		stopped := serveWithEmbeddedCaplin(t, ctx, "sepolia", eth.DiskConfigForTest(datadir.New(t.TempDir())))
		select {
		case <-request:
		case err := <-stopped:
			t.Fatalf("Serve returned before caller cancellation: %v", err)
		case <-time.After(20 * time.Second):
			t.Fatal("embedded Caplin did not request its checkpoint")
		}
		cancel()
		select {
		case err := <-stopped:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("Serve did not return after caller cancellation")
		}
	})
}

func TestPrivateNetworkIDLoadsStoredSnapshotSources(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	for _, tc := range []struct {
		chain string
		id    uint64
	}{
		{"sepolia", 0},
		{"", 87654321},
	} {
		identitySequence{
			seed: chainspec.Sepolia.Genesis(), chain: tc.chain, networkID: tc.id,
			hash: chainspec.Sepolia.GenesisHash, stored: "sepolia", public: "sepolia",
		}.run(t, fmt.Sprintf("%s_%d", tc.chain, tc.id))
	}
}

func TestBlockReaderKeepsStoredNameWithDownloaderDisabled(t *testing.T) {
	for _, pair := range [][2]chainspec.Spec{{chainspec.Bloatnet, chainspec.Mainnet}, {chainspec.Mainnet, chainspec.Bloatnet}} {
		stored, file := pair[0], pair[1]
		isolatedStart(t, stored.Name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			eth.SeedIdentityForTest(t, dirs, stored.Genesis(), 0)
			sources := recordStartSources(t)
			cfg := eth.DiskConfigForTest(dirs)
			dl := eth.ParseStartArgsForTest(t, cfg, eth.GenesisFileFlagForTest(t, dirs, eth.NamedGenesisForTest(file, file.Name)))
			cfg.Snapshot.NoDownloader = true
			localStartNetworking(t, cfg, dl)
			backend, err := startBackend(t, cfg, dl)
			require.NoError(t, err)
			reader, _ := backend.BlockIO()
			require.Equal(t, stored.Name, reader.FreezingCfg().ChainName, "block reader after genesis override")
			select {
			case name := <-sources.webseedNames:
				require.Equal(t, stored.Name+".toml", name)
			default:
				t.Fatal("no webseed list request")
			}
			_, _, want, err := clparams.GetConfigsByNetworkName(stored.Name)
			require.NoError(t, err)
			select {
			case network := <-sources.checkpoints:
				require.Equal(t, fmt.Sprint(want), network)
			case <-time.After(15 * time.Second):
				t.Fatal("no checkpoint request")
			}
		})
	}
}

func TestRejectedGenesisKeepsStoredIdentity(t *testing.T) {
	for _, pair := range [][2]chainspec.Spec{{chainspec.Sepolia, chainspec.Hoodi}, {chainspec.Mainnet, chainspec.Sepolia}} {
		stored, file := pair[0], pair[1]
		path := isolatedStart(t, stored.Name, func(t *testing.T) {
			dirs := datadir.New(os.Getenv("ERIGON_START_IDENTITY_DIR"))
			require.Equal(t, stored.GenesisHash, eth.SeedIdentityForTest(t, dirs, stored.Genesis(), 17))
			cfg := eth.DiskConfigForTest(dirs)
			dl := eth.ParseStartArgsForTest(t, cfg, eth.GenesisFileFlagForTest(t, dirs, eth.NamedGenesisForTest(file, file.Name)), "--downloader.api.addr=127.0.0.1:1")
			cfg.CaplinConfig.BlobsArchiveFromSlot = 83
			_, err := startFromDisk(t, cfg, dl)
			var mismatch *genesiswrite.GenesisMismatchError
			require.ErrorAs(t, err, &mismatch)
			require.Equal(t, stored.GenesisHash, mismatch.Stored)
			require.Equal(t, file.GenesisHash, mismatch.New)
		})
		if path != "" {
			dirs := datadir.Open(path)
			require.EqualValues(t, 17, storedCutoff(t, dirs), "cutoff after rejected genesis")
			db := eth.IdentityDBForTest(t, dirs)
			eth.CheckGenesisForTest(t, db, stored.GenesisHash, stored.Genesis())
			db.Close()
		}
	}
}

func TestNilGenesisKeepsMainnetName(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	dirs := datadir.New(t.TempDir())
	tester, err := engineapitester.InitialiseEngineApiTester(t.Context(), engineapitester.EngineApiTesterInitArgs{
		DataDir: dirs.DataDir, Logger: log.New(), NoGenesisCommit: true, NoEmptyBlock1: true, DisableTxPool: true, DisableSentry: true,
		EthConfigTweaker: func(cfg *ethconfig.Config) {
			cfg.Snapshot.ChainName = chainspec.Sepolia.Name
		},
	})
	require.NoError(t, err)
	require.NoError(t, tester.Close())
	db := eth.IdentityDBForTest(t, dirs)
	defer db.Close()
	eth.CheckGenesisForTest(t, db, chainspec.Mainnet.GenesisHash, chainspec.Mainnet.Genesis())
}

func TestGenesisFileDoesNotReuseWebseedsAcrossChains(t *testing.T) {
	isolatedStart(t, "sepolia_then_mainnet", func(t *testing.T) {
		sources := recordStartSources(t)
		mainnet := eth.DiskConfigForTest(datadir.New(t.TempDir()))
		require.NoError(t, os.MkdirAll(mainnet.Dirs.Log, 0o700))
		dl := eth.ParseStartFlagsForTest(t, mainnet, "mainnet", false)
		localStartNetworking(t, mainnet, dl)
		mainnet.InternalCL = false
		mainnet.Snapshot.ChainTomlURL = sources.url + "/manifest.toml"

		sepolia := eth.DiskConfigForTest(datadir.New(t.TempDir()))
		eth.ParseStartFlagsForTest(t, sepolia, "mainnet", false, eth.GenesisFileFlagForTest(t, sepolia.Dirs, chainspec.Sepolia.Genesis()), "--downloader.api.addr=127.0.0.1:1")
		sepolia.InternalCL = false
		sepolia.Snapshot.NoDownloader = true
		sepolia.Snapshot.DownloaderAddr = ""
		_, err := startFromDisk(t, sepolia, dl)
		require.NoError(t, err)
		db, err := startFromDisk(t, mainnet, dl)
		require.NoError(t, err)
		eth.CheckGenesisForTest(t, db, chainspec.Mainnet.GenesisHash, chainspec.Mainnet.Genesis())
		var lookups []string
		for len(sources.webseedNames) > 0 {
			lookups = append(lookups, <-sources.webseedNames)
		}
		require.Contains(t, lookups, "mainnet.toml", "webseed lists fetched across both starts")
	})
}

func TestPrivateSnapshotRestartCreatesMissingSalts(t *testing.T) {
	for _, tc := range []struct {
		name, stored string
		nonce        uint64
		chain        string
		explicit     bool
	}{
		{"implicit_mainnet", "private", 971, "mainnet", false},
		{"sepolia", "sepolia", 12377, "dev", true},
	} {
		isolatedStart(t, tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			if tc.explicit {
				require.NoError(t, os.MkdirAll(dirs.Log, 0o700))
			}
			g := eth.PrivateGenesisForTest(tc.stored, tc.nonce)
			hash := eth.SeedIdentityForTest(t, dirs, g, 0)
			require.Empty(t, chainspec.ChainSpecsByGenesisHash(hash))
			cfg := eth.DiskConfigForTest(dirs)
			dl := eth.ParseStartFlagsForTest(t, cfg, tc.chain, tc.explicit)
			if tc.explicit {
				cfg.InternalCL = false
			}
			require.False(t, cfg.Snapshot.NoDownloader)
			dl.ClientConfig.DisableTrackers = true
			dl.ClientConfig.NoDHT = true
			dl.ClientConfig.NoDefaultPortForwarding = true
			dl.ClientConfig.DisableIPv6 = true
			dl.ClientConfig.ListenHost = func(string) string { return "127.0.0.1" }
			dl.ClientConfig.ListenPort = 0
			salts := []string{"salt-blocks.txt", "salt-state.txt"}
			for _, salt := range salts {
				if err := dir.RemoveFile(filepath.Join(dirs.Snap, salt)); err != nil && !errors.Is(err, os.ErrNotExist) {
					t.Fatal(err)
				}
			}
			db, err := startFromDisk(t, cfg, dl)
			require.NoError(t, err)
			eth.CheckGenesisForTest(t, db, hash, g)
			for _, salt := range salts {
				assert.FileExists(t, filepath.Join(dirs.Snap, salt))
			}
		})
	}
}

func TestMissingConfigRestoresSavedMainnet(t *testing.T) {
	t.Setenv("ERIGON_MDBX_DURABLE", "true")
	spec := chainspec.Mainnet
	path := isolatedStart(t, "mainnet", func(t *testing.T) {
		dirs := datadir.New(os.Getenv("ERIGON_START_IDENTITY_DIR"))
		hash := eth.SeedIdentityForTest(t, dirs, spec.Genesis(), 0)
		db := eth.IdentityDBForTest(t, dirs)
		err := db.Update(t.Context(), func(tx kv.RwTx) error {
			return tx.Delete(kv.ConfigTable, hash[:])
		})
		db.Close()
		require.NoError(t, err)

		cfg := eth.DiskConfigForTest(dirs)
		eth.ParseStartFlagsForTest(t, cfg, spec.Name, false, "--downloader.api.addr=127.0.0.1:1")
		require.False(t, cfg.ExplicitChain)
		cfg.Snapshot.NoDownloader = true
		cfg.InternalCL = false
		backend, err := startBackend(t, cfg, nil)
		require.NoError(t, err)
		assert.Equal(t, spec.Name, cfg.Snapshot.ChainName)
		require.Equal(t, spec.Config, backend.ChainConfig())
	})
	if path != "" {
		db := eth.IdentityDBForTest(t, datadir.Open(path))
		defer db.Close()
		require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
			stored, err := rawdb.ReadChainConfig(tx, spec.GenesisHash)
			require.NoError(t, err)
			require.Equal(t, spec.Config, stored)
			return nil
		}))
	}
}

func TestMissingConfigRequiresMatchingGenesisSpec(t *testing.T) {
	for _, tc := range []struct {
		name string
		spec *types.Genesis
	}{
		{"missing", nil},
		{"different", chainspec.Sepolia.Genesis()},
		{"no_config", &types.Genesis{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			hash := eth.SeedIdentityForTest(t, dirs, eth.PrivateGenesisForTest("private", 41), 17)
			db := eth.IdentityDBForTest(t, dirs)
			err := db.Update(t.Context(), func(tx kv.RwTx) error {
				require.NoError(t, tx.Delete(kv.ConfigTable, hash[:]))
				if tc.spec == nil {
					return tx.Delete(kv.ConfigTable, kv.GenesisKey)
				}
				return rawdb.WriteGenesis(tx, tc.spec)
			})
			db.Close()
			require.NoError(t, err)
			cfg := eth.DiskConfigForTest(dirs)
			cfg.CaplinConfig.BlobsArchiveFromSlot = 83
			_, err = startBackend(t, cfg, nil)
			require.ErrorContains(t, err, "remove the chaindata directory and run again with --chain")
			require.EqualValues(t, 17, storedCutoff(t, dirs))
		})
	}
}

func TestMissingConfigKeepsGenesisOverridePrivate(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	for _, keep := range []bool{false, true} {
		t.Run(fmt.Sprintf("keep=%t", keep), func(t *testing.T) {
			seq := identitySequence{file: chainspec.Hoodi.Genesis(), hash: chainspec.Hoodi.GenesisHash, keep: keep}
			path := isolatedStart(t, "first", func(t *testing.T) {
				dirs := datadir.New(os.Getenv("ERIGON_START_IDENTITY_DIR"))
				hash := eth.SeedIdentityForTest(t, dirs, eth.NamedGenesisForTest(chainspec.Hoodi, ""), 0)
				require.Equal(t, seq.hash, hash)
				db := eth.IdentityDBForTest(t, dirs)
				err := db.Update(t.Context(), func(tx kv.RwTx) error {
					return tx.Delete(kv.ConfigTable, hash[:])
				})
				db.Close()
				require.NoError(t, err)
				eth.GenesisFileFlagForTest(t, dirs, seq.file)
				seq.start(t, dirs)
			})
			isolatedStartIn(t, "restart", path, func(t *testing.T) {
				seq.start(t, datadir.Open(os.Getenv("ERIGON_START_IDENTITY_DIR")))
			})
		})
	}
}

func offlineELTree(t *testing.T, label string) string {
	t.Helper()
	key, _, ok := strings.Cut(chainspec.Mainnet.DNSNetwork, "@")
	require.True(t, ok)
	domain := label + "..localhost."
	_, err := new(dns.Msg).SetQuestion(domain, dns.TypeTXT).Pack()
	require.Error(t, err, "the discovery TXT query can be sent")
	return key + "@" + domain
}

func localELDefaults(t *testing.T, withDNS bool) {
	t.Helper()
	for _, name := range []string{"mainnet", "sepolia", "bloatnet"} {
		spec, err := chainspec.ChainSpecByName(name)
		require.NoError(t, err)
		spec.Bootnodes = make([]string, len(spec.Bootnodes))
		for i := range spec.Bootnodes {
			spec.Bootnodes[i] = loopbackBootnodes(t)[0]
		}
		if withDNS && spec.DNSNetwork != "" {
			spec.DNSNetwork = offlineELTree(t, spec.Name)
		} else {
			spec.DNSNetwork = ""
		}
		chainspec.RegisterChainSpec(spec.Name, spec)
	}
	static := chainspec.StaticPeerURLsOfChain("sepolia")
	require.NotEmpty(t, static)
	for i := range static {
		static[i] = loopbackBootnodes(t)[0]
	}
}

func startEL(t *testing.T, seed, file *types.Genesis, args ...string) (*eth.Ethereum, *p2p.Server) {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	var hash common.Hash
	if seed != nil {
		hash = eth.SeedIdentityForTest(t, dirs, seed, 0)
	}
	if file != nil {
		args = append(args, eth.GenesisFileFlagForTest(t, dirs, file))
		if seed == nil {
			var err error
			hash, err = genesiswrite.GenesisHashWithOverrides(file, nil, nil)
			require.NoError(t, err)
		}
	}
	nc := &nodecfg.Config{
		Dirs: dirs, MdbxDBSizeLimit: datasize.GB,
		P2P: p2p.Config{ListenAddr: "127.0.0.1:0", MaxPeers: 12, MaxPendingPeers: 12, DiscoveryV5: true, ProtocolVersion: []uint{direct.ETH69}},
	}
	nc.Http.JWTSecretPath = filepath.Join(dirs.DataDir, "jwt.hex")
	nc.Http.AuthRpcHTTPListenAddress = "127.0.0.1"
	cfg := eth.DiskConfigForTest(dirs)
	var dl *downloadercfg.Cfg
	cmd := cli.Command{
		Flags: []cli.Flag{
			&utils.ChainFlag, &utils.NetworkIdFlag, &utils.OverrideGenesisFlag, &utils.KeepStoredChainConfigFlag,
			&utils.BootnodesFlag, &utils.StaticPeersFlag, &utils.DNSDiscoveryFlag, &utils.NetrestrictFlag,
			&utils.ExternalConsensusFlag, &utils.TxPoolDisableFlag, &utils.NoDownloaderFlag, &utils.DownloaderAddrFlag,
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			utils.SetP2PConfig(c, &nc.P2P, nc.NodeName(), dirs.DataDir, log.New())
			dl = utils.SetEthConfig(ctx, c, nc, cfg, log.New())
			return nil
		},
	}
	argv := []string{"erigon", "--netrestrict=127.0.0.0/8", "--externalcl", "--txpool.disable", "--no-downloader", "--downloader.api.addr=127.0.0.1:1"}
	require.NoError(t, cmd.Run(t.Context(), append(argv, args...)))
	stack, err := node.New(t.Context(), nc, log.New())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, stack.Close()) })
	backend, err := eth.New(t.Context(), stack, cfg, dl, log.New(), nil)
	require.NoError(t, err)
	require.NoError(t, backend.Init(stack, cfg))
	require.NoError(t, stack.Start())
	if hash != (common.Hash{}) {
		require.Equal(t, hash, backend.GenesisBlock().Hash())
	}
	info, err := backend.NodesInfo(1)
	require.NoError(t, err)
	require.Len(t, info.NodesInfo, 1)
	srv := backend.LocalP2PServerForTest()
	require.NotNil(t, srv)
	require.Equal(t, info.NodesInfo[0].Enode, srv.Self().URLv4())
	require.False(t, srv.NoDial)
	require.Positive(t, srv.MaxPeers)
	require.NotNil(t, srv.DiscV5())
	require.Positive(t, srv.Self().TCP())
	require.Positive(t, srv.Self().UDP())
	require.NotEmpty(t, srv.Protocols)
	return backend, srv
}

func checkELNetworkID(t *testing.T, backend *eth.Ethereum, want uint64) {
	t.Helper()
	id, err := backend.NetVersion()
	require.NoError(t, err)
	proto := backend.LocalP2PServerForTest().Protocols[0]
	require.EqualValues(t, direct.ETH69, proto.Version)
	local, remote := p2p.MsgPipe()
	done := make(chan *p2p.PeerError, 1)
	go func() {
		defer local.Close()
		done <- proto.Run(p2p.NewPeer(enode.ID{1}, [64]byte{1}, "probe", nil, false), local)
	}()
	msg, err := remote.ReadMsg()
	require.NoError(t, remote.Close())
	peerErr := <-done
	require.NoErrorf(t, err, "sentry ended the handshake before Status: %v", peerErr)
	defer msg.Release()
	require.EqualValues(t, ethproto.StatusMsg, msg.Code)
	var status ethproto.StatusPacket69
	require.NoError(t, msg.Decode(&status))
	require.Equal(t, backend.GenesisBlock().Hash(), status.Genesis)
	if id != want || status.NetworkID != want {
		t.Errorf("NetVersion=%d, sentry ETH/69 Status.NetworkID=%d, want both %d", id, status.NetworkID, want)
	}
}

func TestELKnownChainDialsItsBootnode(t *testing.T) {
	for _, spec := range []chainspec.Spec{chainspec.Mainnet, chainspec.Sepolia} {
		isolatedStart(t, spec.Name, func(t *testing.T) {
			localELDefaults(t, false)
			listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			require.NoError(t, err)
			defer listener.Close()
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			addr := listener.Addr().(*net.TCPAddr)
			spec.Bootnodes = []string{enode.NewV4(&key.PublicKey, addr.IP, addr.Port, 1).URLv4()}
			spec.DNSNetwork = ""
			chainspec.RegisterChainSpec(spec.Name, spec)
			var seed *types.Genesis
			var args []string
			if spec.Name == "sepolia" {
				seed = spec.Genesis()
				args = []string{"--chain=sepolia", "--networkid=1"}
			}
			backend, srv := startEL(t, seed, nil, args...)
			require.Equal(t, spec.GenesisHash, backend.GenesisBlock().Hash())
			require.NoError(t, listener.SetDeadline(time.Now().Add(10*time.Second)))
			conn, err := listener.AcceptTCP()
			require.NoError(t, err, "no TCP dial to %s bootnode %s", spec.Name, addr)
			require.NoError(t, conn.Close())
			checkELDiscovery(t, srv, spec.Bootnodes, chainspec.StaticPeerURLsOfChain(spec.Name), nil)
			checkELNetworkID(t, backend, 1)
		})
	}
}

func TestELCustomUsesChainID(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	for _, tc := range []struct {
		name string
		id   uint64
	}{
		{"mainnet", 1337},
		{"lab", 1<<32 + 19},
	} {
		g := eth.PrivateGenesisForTest(tc.name, tc.id)
		g.Config.ChainID = uint256.NewInt(tc.id)
		for _, input := range []struct {
			name         string
			stored, file *types.Genesis
		}{
			{"stored", g, nil},
			{"file", nil, g},
		} {
			isolatedStart(t, fmt.Sprintf("%s_%d", input.name, tc.id), func(t *testing.T) {
				localELDefaults(t, false)
				backend, _ := startEL(t, input.stored, input.file)
				require.Equal(t, g.Config.ChainID, backend.ChainConfig().ChainID)
				checkELNetworkID(t, backend, tc.id)
			})
		}
	}
}

func TestELKnownGenesisFileUsesSpecNetworkID(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	for _, tc := range []struct {
		stored, file *chainspec.Spec
		want         uint64
	}{
		{&chainspec.Bloatnet, &chainspec.Bloatnet, 12159},
		{nil, &chainspec.Bloatnet, 12159},
		{&chainspec.Bloatnet, &chainspec.Mainnet, 12159},
		{&chainspec.Mainnet, &chainspec.Bloatnet, 1},
		{&chainspec.Sepolia, &chainspec.Sepolia, 987654321},
	} {
		name := "fresh"
		var seed *types.Genesis
		if tc.stored != nil {
			name, seed = tc.stored.Name, tc.stored.Genesis()
		}
		isolatedStart(t, name+"_with_"+tc.file.Name, func(t *testing.T) {
			localELDefaults(t, false)
			if name == "sepolia" {
				spec, err := chainspec.ChainSpecByName(name)
				require.NoError(t, err)
				spec.NetworkID = tc.want
				chainspec.RegisterChainSpec(spec.Name, spec)
			}
			backend, _ := startEL(t, seed, tc.file.Genesis())
			checkELNetworkID(t, backend, tc.want)
		})
	}
}

func TestELExplicitNetworkIDWins(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	g := eth.PrivateGenesisForTest("mainnet", 9821)
	g.Config.ChainID = uint256.NewInt(702)
	bloatnet := chainspec.Bloatnet.Genesis()
	for _, tc := range []struct {
		name       string
		seed, file *types.Genesis
		id         uint64
	}{
		{"bloatnet", bloatnet, bloatnet, 5},
		{"bloatnet_default_value", bloatnet, bloatnet, 1},
		{"custom_restart", g, nil, 1},
		{"custom_file", nil, g, 1<<32 + 23},
	} {
		isolatedStart(t, tc.name, func(t *testing.T) {
			localELDefaults(t, false)
			backend, _ := startEL(t, tc.seed, tc.file, fmt.Sprintf("--networkid=%d", tc.id))
			checkELNetworkID(t, backend, tc.id)
		})
	}
}

func checkELDiscovery(t *testing.T, srv *p2p.Server, boot, static, trees []string) {
	t.Helper()
	for _, set := range []struct {
		name  string
		nodes []*enode.Node
		want  []string
	}{
		{"bootnodes v4", srv.BootstrapNodes, boot},
		{"bootnodes v5", srv.BootstrapNodesV5, boot},
		{"static peers", srv.StaticNodes, static},
	} {
		if len(set.nodes) != len(set.want) {
			t.Errorf("sentry %s count=%d, want %d", set.name, len(set.nodes), len(set.want))
			continue
		}
		for i, n := range set.nodes {
			assert.Equalf(t, set.want[i], n.URLv4(), "sentry %s[%d]", set.name, i)
		}
	}
	if len(boot) == 0 {
		if nodes := srv.DiscV5().AllNodes(); len(nodes) != 0 {
			t.Errorf("discv5 routing table has %d nodes, want 0", len(nodes))
		}
	}
	if !slices.Equal(srv.DiscoveryDNS, trees) {
		t.Errorf("sentry DNS=%q, want %q", srv.DiscoveryDNS, trees)
	}
	for _, proto := range srv.Protocols {
		if active := proto.DialCandidates != nil; active != (len(trees) != 0) {
			t.Errorf("%s/%d DNS iterator active=%t, want %t", proto.Name, proto.Version, active, !active)
		}
	}
}

func TestELCustomDropsImplicitDiscovery(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	g := eth.PrivateGenesisForTest("mainnet", 942)
	lab := eth.PrivateGenesisForTest("lab", 527)
	lab.Config.ChainID = uint256.NewInt(7321)
	for _, tc := range []struct {
		name       string
		seed, file *types.Genesis
		args       []string
	}{
		{"restart", g, nil, nil},
		{"file", nil, g, nil},
		{"private_name_public_hash", eth.NamedGenesisForTest(chainspec.Mainnet, "shadow"), nil, nil},
		{"unregistered", lab, nil, nil},
		{"unnamed_file", nil, eth.PrivateGenesisForTest("", 378), nil},
		{"sepolia_defaults", g, nil, []string{"--networkid=11155111"}},
		{"sepolia_defaults_file", nil, g, []string{"--networkid=11155111"}},
	} {
		isolatedStart(t, tc.name, func(t *testing.T) {
			localELDefaults(t, true)
			backend, srv := startEL(t, tc.seed, tc.file, tc.args...)
			if tc.seed == g || tc.file == g {
				require.NotEqual(t, chainspec.Mainnet.GenesisHash, backend.GenesisBlock().Hash())
				require.Equal(t, "mainnet", backend.ChainConfig().ChainName)
				require.Equal(t, uint256.NewInt(1), backend.ChainConfig().ChainID)
			}
			checkELDiscovery(t, srv, nil, nil, nil)
		})
	}
}

func TestELCustomKeepsOnlyExplicitDiscovery(t *testing.T) {
	for _, flag := range []string{"bootnodes", "staticpeers", "discovery.dns"} {
		for _, mode := range []string{"restart", "file", "same_as_default"} {
			isolatedStart(t, flag+"_"+mode, func(t *testing.T) {
				localELDefaults(t, true)
				seed := eth.PrivateGenesisForTest("mainnet", 942)
				var file *types.Genesis
				var args []string
				values := map[string][]string{
					"bootnodes":     loopbackBootnodes(t),
					"staticpeers":   loopbackBootnodes(t),
					"discovery.dns": {offlineELTree(t, "first")},
				}
				switch mode {
				case "file":
					seed, file = nil, seed
					values["bootnodes"] = append(values["bootnodes"], loopbackBootnodes(t)...)
					values["staticpeers"] = append(values["staticpeers"], loopbackBootnodes(t)...)
					values["discovery.dns"] = append(values["discovery.dns"], offlineELTree(t, "second"))
				case "same_as_default":
					args = append(args, "--networkid=11155111")
					spec, err := chainspec.ChainSpecByName("sepolia")
					require.NoError(t, err)
					values["bootnodes"] = spec.Bootnodes
					values["staticpeers"] = chainspec.StaticPeerURLsOfChain(spec.Name)
					values["discovery.dns"] = []string{spec.DNSNetwork}
				}
				want := map[string][]string{flag: slices.Clone(values[flag])}
				args = append(args, "--"+flag+"="+strings.Join(want[flag], ","))
				_, srv := startEL(t, seed, file, args...)
				checkELDiscovery(t, srv, want["bootnodes"], want["staticpeers"], want["discovery.dns"])
			})
		}
	}
}

func TestELCombinedDiscoveryFlagsOverrideDefaults(t *testing.T) {
	for _, name := range []string{"custom", "sepolia"} {
		isolatedStart(t, name, func(t *testing.T) {
			localELDefaults(t, true)
			g := eth.PrivateGenesisForTest("mainnet", 942)
			if name == "sepolia" {
				g = chainspec.Sepolia.Genesis()
			}
			boot, static := loopbackBootnodes(t), loopbackBootnodes(t)
			trees := []string{offlineELTree(t, name+"-one"), offlineELTree(t, name+"-two")}
			_, srv := startEL(t, g, g, "--networkid=11155111", "--bootnodes="+boot[0],
				"--staticpeers="+static[0], "--discovery.dns="+strings.Join(trees, ","))
			checkELDiscovery(t, srv, boot, static, trees)
		})
	}
}

func TestELKnownKeepsDiscoveryDefaults(t *testing.T) {
	for _, name := range []string{"mainnet", "sepolia"} {
		isolatedStart(t, name, func(t *testing.T) {
			localELDefaults(t, true)
			spec, err := chainspec.ChainSpecByName(name)
			require.NoError(t, err)
			var args []string
			if name == "sepolia" {
				args = []string{"--chain=sepolia"}
			}
			backend, srv := startEL(t, nil, nil, args...)
			require.Equal(t, spec.GenesisHash, backend.GenesisBlock().Hash())
			checkELDiscovery(t, srv, spec.Bootnodes, chainspec.StaticPeerURLsOfChain(name), []string{spec.DNSNetwork})
			checkELNetworkID(t, backend, spec.Config.ChainID.Uint64())
		})
	}
}

func TestELKnownDiscoveryFollowsStoredIdentityWithFile(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"bloatnet", nil},
		{"sepolia", nil},
		{"sepolia", []string{"--networkid=1"}},
	} {
		isolatedStart(t, tc.name+strings.Join(tc.args, ""), func(t *testing.T) {
			localELDefaults(t, true)
			spec, err := chainspec.ChainSpecByName(tc.name)
			require.NoError(t, err)
			boot := slices.Clone(spec.Bootnodes)
			static := slices.Clone(chainspec.StaticPeerURLsOfChain(tc.name))
			var trees []string
			if spec.DNSNetwork != "" {
				trees = []string{spec.DNSNetwork}
			}
			_, srv := startEL(t, spec.Genesis(), spec.Genesis(), tc.args...)
			checkELDiscovery(t, srv, boot, static, trees)
		})
	}
}

func initUnnamedGenesis(t *testing.T, dirs datadir.Dirs, g *types.Genesis, chain string) {
	t.Helper()
	file := strings.TrimPrefix(eth.GenesisFileFlagForTest(t, dirs, g), "--override.genesis=")
	omitGenesisName(t, file)
	args := []string{"erigon", "--log.dir.disable", "init", "--datadir", dirs.DataDir}
	if chain != "" {
		args = append(args, "--chain="+chain)
	}
	cmd := app.MakeApp("erigon", nil, erigoncli.DefaultFlags)
	cmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
	require.NoError(t, cmd.Run(t.Context(), append(args, file)))
}

func TestRepeatedUnnamedMainnetInit(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	spec := chainspec.Mainnet
	for _, chain := range []string{"", spec.Name} {
		t.Run(fmt.Sprintf("explicit=%t", chain != ""), func(t *testing.T) {
			path := isolatedStart(t, "first", func(t *testing.T) {
				dirs := datadir.New(os.Getenv("ERIGON_START_IDENTITY_DIR"))
				initUnnamedGenesis(t, dirs, spec.Genesis(), "")
			})
			isolatedStartIn(t, "second", path, func(t *testing.T) {
				dirs := datadir.Open(os.Getenv("ERIGON_START_IDENTITY_DIR"))
				initUnnamedGenesis(t, dirs, spec.Genesis(), chain)
				db := eth.IdentityDBForTest(t, dirs)
				defer db.Close()
				eth.CheckGenesisForTest(t, db, spec.GenesisHash, eth.NamedGenesisForTest(spec, chain))
			})
		})
	}
}

func TestExplicitSepoliaInitKeepsNameOnBothWrites(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	spec := chainspec.Sepolia
	init := func(t *testing.T) {
		dirs := datadir.New(os.Getenv("ERIGON_START_IDENTITY_DIR"))
		initUnnamedGenesis(t, dirs, spec.Genesis(), spec.Name)
		db := eth.IdentityDBForTest(t, dirs)
		defer db.Close()
		eth.CheckGenesisForTest(t, db, spec.GenesisHash, spec.Genesis())
	}
	path := isolatedStart(t, "first", init)
	isolatedStartIn(t, "start", path, func(t *testing.T) {
		dirs := datadir.Open(os.Getenv("ERIGON_START_IDENTITY_DIR"))
		t.Run("default", func(t *testing.T) {
			cfg := eth.DiskConfigForTest(dirs)
			eth.ParseStartFlagsForTest(t, cfg, "mainnet", false, "--downloader.api.addr=127.0.0.1:1")
			_, err := startBackend(t, cfg, nil)
			require.ErrorContains(t, err, `stored chain "sepolia" does not match effective chain "mainnet"`)
		})
		cfg := eth.DiskConfigForTest(dirs)
		eth.ParseStartFlagsForTest(t, cfg, spec.Name, false, "--downloader.api.addr=127.0.0.1:1")
		require.False(t, cfg.ExplicitChain)
		cfg.InternalCL = false
		cfg.Snapshot.NoDownloader = true
		backend, err := startBackend(t, cfg, nil)
		require.NoError(t, err)
		reader, _ := backend.BlockIO()
		require.Equal(t, spec.Name, reader.FreezingCfg().ChainName)
		eth.CheckGenesisForTest(t, backend.ChainDB(), spec.GenesisHash, spec.Genesis())
	})
	isolatedStartIn(t, "second", path, init)
}

func TestUnnamedInitUsesOnlyMatchingExplicitChain(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	spec := chainspec.Sepolia
	seed := eth.NamedGenesisForTest(spec, "")
	identitySequence{seed: seed, hash: spec.GenesisHash}.run(t, "implicit")
	identitySequence{
		seed: seed, hash: spec.GenesisHash, chain: spec.Name, stored: spec.Name, public: spec.Name,
	}.run(t, "explicit")
}

func TestCustomRestartWithUnrepresentableNetworkID(t *testing.T) {
	t.Setenv("ERIGON_MDBX_DURABLE", "true")
	for _, id := range []*uint256.Int{uint256.NewInt(0), new(uint256.Int).Lsh(uint256.NewInt(1), 64)} {
		t.Run(id.String(), func(t *testing.T) {
			path := isolatedStart(t, "restart", func(t *testing.T) {
				dirs := datadir.New(os.Getenv("ERIGON_START_IDENTITY_DIR"))
				g := eth.PrivateGenesisForTest("lab", 513)
				g.Config.ChainID = id
				hash := eth.SeedIdentityForTest(t, dirs, g, 17)
				require.Empty(t, chainspec.ChainSpecsByGenesisHash(hash))
				cfg := eth.DiskConfigForTest(dirs)
				eth.ParseStartFlagsForTest(t, cfg, "mainnet", false, "--downloader.api.addr=127.0.0.1:1", "--caplin.blobs-archive-from-slot=83")
				require.EqualValues(t, 83, cfg.CaplinConfig.BlobsArchiveFromSlot)
				cfg.InternalCL = false
				cfg.TxPool.Disable = true
				cfg.Snapshot.NoDownloader = true
				backend, err := startBackend(t, cfg, nil)
				require.NoError(t, err, "restart with stored chain ID %s and no --networkid", id)
				eth.CheckGenesisForTest(t, backend.ChainDB(), hash, g)
				network, err := backend.NetVersion()
				require.NoError(t, err)
				require.Equal(t, uint64(1), network)
			})
			if path != "" && t.Failed() {
				if slot := storedCutoff(t, datadir.Open(path)); slot != 17 {
					t.Errorf("blob cutoff after refused restart = %d, want 17", slot)
				}
			}
		})
	}
}

func TestCustomNetworkIDRefusalReleasesChaindata(t *testing.T) {
	isolatedStart(t, "retry", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		g := eth.PrivateGenesisForTest("lab", 514)
		g.Config.ChainID = uint256.NewInt(0)
		hash := eth.SeedIdentityForTest(t, dirs, g, 0)
		t.Run("refused", func(t *testing.T) {
			wrong := eth.DiskConfigForTest(dirs)
			eth.ParseStartFlagsForTest(t, wrong, "mainnet", true, "--downloader.api.addr=127.0.0.1:1")
			wrong.Snapshot.NoDownloader = true
			_, err := startBackend(t, wrong, nil)
			require.ErrorContains(t, err, `explicit chain "mainnet" does not match custom genesis`)
			require.Zero(t, storedCutoff(t, dirs))
		})
		cfg := eth.DiskConfigForTest(dirs)
		eth.ParseStartArgsForTest(t, cfg, "--nodiscover", "--downloader.api.addr=127.0.0.1:1", "--networkid=7")
		cfg.Snapshot.NoDownloader = true
		cfg.TxPool.Disable = true
		backend, err := startBackend(t, cfg, nil)
		require.NoError(t, err, "retry with --networkid=7")
		eth.CheckGenesisForTest(t, backend.ChainDB(), hash, g)
		id, err := backend.NetVersion()
		require.NoError(t, err)
		require.EqualValues(t, 7, id)
	})
}

func TestRejectedGenesisChainIDPreservesBlobCutoff(t *testing.T) {
	t.Setenv("ERIGON_MDBX_DURABLE", "true")
	path := isolatedStart(t, "keep stored config", func(t *testing.T) {
		dirs := datadir.New(os.Getenv("ERIGON_START_IDENTITY_DIR"))
		g := eth.PrivateGenesisForTest("lab", 515)
		eth.SeedIdentityForTest(t, dirs, g, 17)
		g.Config.ChainID = uint256.NewInt(2)
		cfg := eth.DiskConfigForTest(dirs)
		eth.ParseStartArgsForTest(t, cfg, eth.GenesisFileFlagForTest(t, dirs, g), "--keep.stored.chain.config", "--downloader.api.addr=127.0.0.1:1")
		cfg.CaplinConfig.BlobsArchiveFromSlot = 83
		_, err := startBackend(t, cfg, nil)
		require.ErrorContains(t, err, "genesis chain ID mismatch")
		require.EqualValues(t, 17, storedCutoff(t, dirs))
	})
	if path != "" {
		require.EqualValues(t, 17, storedCutoff(t, datadir.Open(path)))
	}
}

func TestAdoptedNameSurvivesStateReset(t *testing.T) {
	isolatedStart(t, "sepolia", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		spec := chainspec.Sepolia
		require.Equal(t, spec.GenesisHash, eth.SeedIdentityForTest(t, dirs, eth.NamedGenesisForTest(spec, ""), 0))
		start := func(t *testing.T, arg string) {
			cfg := eth.DiskConfigForTest(dirs)
			eth.ParseStartArgsForTest(t, cfg, arg, "--nodiscover", "--downloader.api.addr=127.0.0.1:1")
			require.Equal(t, arg == "--chain=sepolia", cfg.ExplicitChain)
			cfg.InternalCL = false
			cfg.TxPool.Disable = true
			cfg.Snapshot.NoDownloader = true
			backend, err := startBackend(t, cfg, nil)
			require.NoError(t, err)
			require.Equal(t, spec.GenesisHash, backend.GenesisBlock().Hash())
			reader, _ := backend.BlockIO()
			assert.Equal(t, spec.Name, reader.FreezingCfg().ChainName, "block reader chain")
			eth.CheckGenesisForTest(t, backend.ChainDB(), spec.GenesisHash, spec.Genesis())
		}
		t.Run("adopt", func(t *testing.T) { start(t, "--chain=sepolia") })
		t.Run("before", func(t *testing.T) { start(t, "--networkid=11155111") })
		eth.ResetStartupStateForTest(t, dirs, spec.GenesisHash)
		t.Run("after", func(t *testing.T) { start(t, "--networkid=11155111") })
	})
}

func TestSepoliaFileKeepsCaplinWithELOnlyNetworkID(t *testing.T) {
	isolatedStart(t, "1337", func(t *testing.T) {
		spec := chainspec.Sepolia
		dirs := datadir.New(t.TempDir())
		require.Equal(t, spec.GenesisHash, eth.SeedIdentityForTest(t, dirs, spec.Genesis(), 0))
		eth.GenesisFileFlagForTest(t, dirs, spec.Genesis())
		identitySequence{
			seed: spec.Genesis(), file: spec.Genesis(), networkID: 1337,
			hash: spec.GenesisHash, stored: spec.Name, public: spec.Name,
		}.start(t, dirs)
	})
}

func requireCommitmentRefs(t *testing.T, cfg *ethconfig.Config, dl *downloadercfg.Cfg) {
	t.Helper()
	require.False(t, cfg.Snapshot.NoDownloader)
	require.Equal(t, new(true), cfg.CommitmentRefsFirstStart())
	path := filepath.Join(cfg.Dirs.Snap, state.ERIGONDB_SETTINGS_FILE)
	require.NoFileExists(t, path)
	backend, err := startBackend(t, cfg, dl)
	require.NoError(t, err)
	reader, _ := backend.BlockIO()
	require.Eventually(t, reader.Snapshots().DownloadReady, 10*time.Second, 10*time.Millisecond)
	require.FileExists(t, path, "after snapshot stage: erigondb.toml absent, want references_in_commitment_branches=true")
	settings, err := state.ResolveErigonDBSettings(cfg.Dirs, log.New(), false)
	require.NoError(t, err)
	require.True(t, settings.RefsInCommitmentBranches(), "after snapshot stage: references_in_commitment_branches=false, want true")
}

func TestCustomFirstStartPersistsCommitmentRefsWithExternalDownloader(t *testing.T) {
	isolatedStart(t, "external", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		cfg := eth.DiskConfigForTest(dirs)
		g := eth.PrivateGenesisForTest("lab", 612)
		g.Config.ChainID = uint256.NewInt(8675309)
		cmd := app.MakeApp("erigon", func(ctx context.Context, c *cli.Command) error {
			dl := utils.SetEthConfig(ctx, c, &nodecfg.Config{Dirs: dirs}, cfg, log.New())
			require.Nil(t, dl)
			return nil
		}, erigoncli.DefaultFlags)
		require.NoError(t, cmd.Run(t.Context(), []string{
			"erigon", eth.GenesisFileFlagForTest(t, dirs, g), "--externalcl",
			"--commitment.plainValues=false", "--downloader.api.addr=127.0.0.1:1",
		}))
		require.Equal(t, "127.0.0.1:1", cfg.Snapshot.DownloaderAddr)
		requireCommitmentRefs(t, cfg, nil)
	})
}

func TestNewReleasesChaindataAfterDiscoveryError(t *testing.T) {
	for _, input := range []string{"webseed", "static peers"} {
		t.Run(input, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			cfg := eth.DiskConfigForTest(dirs)
			spec := chainspec.Sepolia
			cfg.Genesis = spec.Genesis()
			cfg.Snapshot.ChainName = spec.Name
			var dl *downloadercfg.Cfg
			if input == "webseed" {
				client := http.DefaultClient
				t.Cleanup(func() { http.DefaultClient = client })
				http.DefaultClient = &http.Client{Transport: startTransport(func(*http.Request) (*http.Response, error) {
					return nil, errors.New("offline")
				})}
				old := snapcfg.EmbeddedWebseeds[spec.Name]
				t.Cleanup(func() { snapcfg.EmbeddedWebseeds[spec.Name] = old })
				snapcfg.EmbeddedWebseeds[spec.Name] = []string{"invalid"}
				dl = &downloadercfg.Cfg{}
			} else {
				peers := chainspec.StaticPeerURLsOfChain(spec.Name)
				require.NotEmpty(t, peers)
				old := peers[0]
				t.Cleanup(func() { peers[0] = old })
				peers[0] = "invalid"
			}
			_, err := startBackend(t, cfg, dl)
			require.ErrorContains(t, err, "parse "+input)
			db := eth.IdentityDBForTest(t, dirs)
			defer db.Close()
			eth.CheckGenesisForTest(t, db, spec.GenesisHash, spec.Genesis())
		})
	}
}

func TestResetMatchesStartIdentity(t *testing.T) {
	for _, tc := range []struct {
		name     string
		spec     chainspec.Spec
		explicit bool
	}{
		{"unnamed_init", chainspec.Sepolia, true},
		{"missing_config", chainspec.Sepolia, true},
		{"missing_config_implicit", chainspec.Mainnet, false},
	} {
		isolatedStart(t, tc.name, func(t *testing.T) {
			spec := tc.spec
			prepare := func() datadir.Dirs {
				dirs := datadir.New(t.TempDir())
				if tc.name == "unnamed_init" {
					initUnnamedGenesis(t, dirs, spec.Genesis(), "")
					db := eth.IdentityDBForTest(t, dirs)
					defer db.Close()
					eth.CheckGenesisForTest(t, db, spec.GenesisHash, eth.NamedGenesisForTest(spec, ""))
				} else {
					hash := eth.SeedIdentityForTest(t, dirs, spec.Genesis(), 0)
					require.Equal(t, spec.GenesisHash, hash)
					db := eth.IdentityDBForTest(t, dirs)
					defer db.Close()
					require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
						saved, err := rawdb.ReadGenesis(tx)
						require.NoError(t, err)
						require.Equal(t, spec.Name, saved.Config.ChainName)
						got, err := genesiswrite.GenesisHashWithOverrides(saved, nil, nil)
						require.NoError(t, err)
						require.Equal(t, hash, got)
						return tx.Delete(kv.ConfigTable, hash[:])
					}))
				}
				return dirs
			}
			start, reset := prepare(), prepare()
			cfg := eth.DiskConfigForTest(start)
			require.NoError(t, os.MkdirAll(start.Log, 0o700))
			flags := []string{"erigon", "--no-downloader", "--externalcl", "--webseed=", "--txpool.disable"}
			if tc.explicit {
				flags = append(flags, "--chain="+spec.Name)
			}
			var dl *downloadercfg.Cfg
			startCmd := app.MakeApp("erigon", func(ctx context.Context, c *cli.Command) error {
				dl = utils.SetEthConfig(ctx, c, &nodecfg.Config{Dirs: start}, cfg, log.New())
				return nil
			}, erigoncli.DefaultFlags)
			require.NoError(t, startCmd.Run(t.Context(), flags))
			require.Equal(t, tc.explicit, cfg.ExplicitChain)
			backend, err := startBackend(t, cfg, dl)
			require.NoError(t, err)
			eth.CheckGenesisForTest(t, backend.ChainDB(), spec.GenesisHash, spec.Genesis())
			reader, _ := backend.BlockIO()
			public := reader.FreezingCfg().ChainName
			require.Equal(t, spec.Name, public)

			require.NoError(t, os.WriteFile(reset.PreverifiedPath(), []byte(startManifest), 0o600))
			cmd := app.MakeApp("erigon", nil, erigoncli.DefaultFlags)
			cmd.ExitErrHandler = func(context.Context, *cli.Command, error) {}
			err = cmd.Run(t.Context(), append(flags, "--log.dir.disable", "snapshots", "reset", "--datadir", reset.DataDir, "--preverified", "local"))
			if err != nil {
				t.Fatalf("eth.New selected %q, snapshots reset returned %v", public, err)
			}
			require.Equal(t, startManifest, string(snapcfg.GetToml(public)))
			require.NoDirExists(t, reset.Chaindata)
		})
	}
}

func TestCustomFirstStartPersistsCommitmentRefs(t *testing.T) {
	isolatedStart(t, "custom", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		cfg := eth.DiskConfigForTest(dirs)
		require.NoError(t, os.MkdirAll(dirs.Log, 0o700))
		g := eth.PrivateGenesisForTest("lab", 612)
		g.Config.ChainID = uint256.NewInt(8675309)
		sources := recordStartSources(t)
		var dl *downloadercfg.Cfg
		cmd := cli.Command{
			Flags: []cli.Flag{&utils.ChainFlag, &utils.OverrideGenesisFlag, &utils.CommitmentPlainValuesFlag, &utils.ExternalConsensusFlag, &utils.SnapChainTomlURLFlag},
			Action: func(ctx context.Context, c *cli.Command) error {
				dl = utils.SetEthConfig(ctx, c, &nodecfg.Config{Dirs: dirs}, cfg, log.New())
				return nil
			},
		}
		require.NoError(t, cmd.Run(t.Context(), []string{
			"erigon", eth.GenesisFileFlagForTest(t, dirs, g), "--externalcl",
			"--commitment.plainValues=false", "--" + utils.SnapChainTomlURLFlag.Name + "=" + sources.url + "/manifest.toml",
		}))
		require.NotNil(t, dl)
		require.Empty(t, cfg.Snapshot.DownloaderAddr)
		localStartNetworking(t, cfg, dl)
		requireCommitmentRefs(t, cfg, dl)
		_, pattern := http.DefaultServeMux.Handler(httptest.NewRequestWithContext(t.Context(), http.MethodGet, downloader.TorrentClientStatusPath, nil))
		t.Logf("local downloader=%t, manifest requests=%d", pattern != "", sources.manifests.Load())
	})
}

func TestEthNewRefusesArchiveOnPrivateMarker(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	path := filepath.Join(dirs.Snap, "caplin-private.txt")
	sentinel := filepath.Join(dirs.Tmp, "sentinel")
	require.NoError(t, os.WriteFile(path, []byte("private\n"), 0o600))
	require.NoError(t, os.WriteFile(sentinel, nil, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, "v1.1-000000-000100-beaconblocks.seg"), nil, 0o600))
	cfg := eth.DiskConfigForTest(dirs)
	cfg.CaplinConfig.ArchiveBlocks = true
	_, err := startBackend(t, cfg, nil)
	require.ErrorContains(t, err, path)
	require.ErrorContains(t, err, "--caplin.blocks-archive")
	require.FileExists(t, sentinel, "refusal came after the tmp dir cleanup")
}
