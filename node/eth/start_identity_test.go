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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/rawdb"
	chainidentity "github.com/erigontech/erigon/execution/chain/identity"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/engineapi/engineapitester"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/eth"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/nodecfg"
	"github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/enode"
)

func isolatedStart(t *testing.T, name string, run func(*testing.T)) string {
	owner := t
	var dataDir string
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
		dataDir = owner.TempDir()
		cmd.Env = append(os.Environ(), key+"="+t.Name(), "ERIGON_START_IDENTITY_DIR="+dataDir, "TMPDIR="+tmp, "TMP="+tmp, "TEMP="+tmp,
			"SNAPS_GIT_BRANCH=identity-test", "ERIGON_REMOTE_PREVERIFIED=")
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
	})
	return dataDir
}

func identityDB(t *testing.T, dirs datadir.Dirs) kv.RwDB {
	t.Helper()
	db, err := node.OpenDatabase(t.Context(), &nodecfg.Config{Dirs: dirs, MdbxDBSizeLimit: datasize.GB}, dbcfg.ChainDB, "", false, log.New())
	require.NoError(t, err)
	return db
}

func seedIdentity(t *testing.T, dirs datadir.Dirs, genesis *types.Genesis, cutoff uint64) common.Hash {
	t.Helper()
	db := identityDB(t, dirs)
	defer db.Close()
	_, block, err := genesiswrite.CommitGenesisBlock(db, genesis, genesis.Config.ChainName, dirs, log.New())
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.RaiseCaplinBlobsArchiveFromSlot(tx, cutoff)
	}))
	return block.Hash()
}

func storedCutoff(t *testing.T, dirs datadir.Dirs) uint64 {
	t.Helper()
	db := identityDB(t, dirs)
	defer db.Close()
	var slot uint64
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) (err error) {
		slot, err = rawdb.ReadCaplinBlobsArchiveFromSlot(tx)
		return err
	}))
	return slot
}

func checkGenesis(t *testing.T, db kv.RoDB, hash common.Hash, genesis *types.Genesis) {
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

func parseStartFlags(t *testing.T, cfg *ethconfig.Config, effective string, explicit bool, args ...string) *downloadercfg.Cfg {
	t.Helper()
	chainFlag := utils.ChainFlag
	flags := []cli.Flag{
		&chainFlag, &utils.DownloaderAddrFlag, &utils.NetworkIdFlag, &utils.SnapChainTomlURLFlag,
		&utils.CaplinArchiveBlocksFlag, &utils.CaplinArchiveStatesFlag, &utils.CaplinArchiveBlobsFlag, &utils.CaplinArchiveBlobsFromSlotFlag, &utils.CaplinEnableSnapshotGeneration,
		&utils.DevSlotTimeFlag, &utils.DevValidatorSeedFlag, &utils.DevValidatorCountFlag, &utils.OverrideGenesisFlag, &utils.NoDiscoverFlag,
	}
	argv := []string{"erigon", "--nodiscover"}
	if explicit {
		argv = append(argv, "--chain="+effective)
	} else if effective != chainFlag.Value {
		spec, err := chainspec.ChainSpecByName(effective)
		require.NoError(t, err)
		id := spec.NetworkID
		if id == 0 {
			id = spec.Config.ChainID.Uint64()
		}
		argv = append(argv, fmt.Sprintf("--networkid=%d", id))
	}
	argv = append(argv, args...)
	var dl *downloadercfg.Cfg
	command := cli.Command{Flags: flags, Action: func(ctx context.Context, cmd *cli.Command) error {
		dl = utils.SetEthConfig(ctx, cmd, &nodecfg.Config{Dirs: cfg.Dirs}, cfg, log.New())
		return nil
	}}
	require.NoError(t, command.Run(t.Context(), argv))
	require.Equal(t, effective, cfg.Snapshot.ChainName)
	return dl
}

func startStored(t *testing.T, dirs datadir.Dirs, g *types.Genesis, effective string, explicit bool, cutoff uint64) (engineapitester.EngineApiTester, error) {
	t.Helper()
	return engineapitester.InitialiseEngineApiTester(t.Context(), engineapitester.EngineApiTesterInitArgs{
		DataDir: dirs.DataDir, Logger: log.New(), Genesis: g, NoEmptyBlock1: true, DisableTxPool: true,
		EthConfigTweaker: func(c *ethconfig.Config) {
			snapshot, caplin, pool := c.Snapshot, c.CaplinConfig, c.TxPool
			parseStartFlags(t, c, effective, explicit, "--downloader.api.addr=127.0.0.1:1")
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
	require.Equal(t, spec.GenesisHash, seedIdentity(t, dirs, g, before))
	require.Equal(t, before, storedCutoff(t, dirs))
	tester, err := startStored(t, dirs, g, effective, explicit, after)
	if err == nil {
		checkGenesis(t, tester.ChainDB, spec.GenesisHash, g)
		require.NoError(t, tester.Close())
	}
	if effective == spec.Name {
		require.NoError(t, err)
		require.Equal(t, after, storedCutoff(t, dirs))
		return
	}
	require.Errorf(t, err, "expected stored %s to reject effective %s, got %v", spec.Name, effective, err)
	var mismatch *genesiswrite.GenesisMismatchError
	require.NotErrorAs(t, err, &mismatch)
	message := strings.ToLower(strings.ReplaceAll(err.Error(), dirs.DataDir, "datadir"))
	require.Contains(t, message, "eth.new:")
	require.Contains(t, message, spec.Name)
	require.Contains(t, message, effective)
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
	require.Equal(t, chainspec.Mainnet.GenesisHash, chainspec.Bloatnet.GenesisHash)
	for _, p := range [][2]chainspec.Spec{{chainspec.Bloatnet, chainspec.Mainnet}, {chainspec.Mainnet, chainspec.Bloatnet}} {
		for _, effective := range []string{p[0].Name, p[1].Name} {
			isolatedStart(t, p[0].Name+"_"+effective, func(t *testing.T) { knownStart(t, p[0], effective, false, 0, 0) })
		}
	}
}

func TestExplicitChainMustMatchKnownDatadir(t *testing.T) {
	for _, p := range [][2]chainspec.Spec{{chainspec.Sepolia, chainspec.Mainnet}, {chainspec.Hoodi, chainspec.Sepolia}} {
		for _, effective := range []string{p[0].Name, p[1].Name} {
			isolatedStart(t, p[0].Name+"_"+effective, func(t *testing.T) { knownStart(t, p[0], effective, true, 0, 0) })
		}
	}
}

func privateGenesis(name string, nonce uint64) *types.Genesis {
	g := chainspec.DeveloperGenesisBlock()
	g.Config.ChainID = uint256.NewInt(1)
	g.Config.ChainName = name
	g.Nonce = nonce
	return g
}

func TestExplicitPublicChainRejectsCustomGenesis(t *testing.T) {
	for i, s := range []chainspec.Spec{chainspec.Mainnet, chainspec.Sepolia} {
		isolatedStart(t, s.Name+"_known", func(t *testing.T) { knownStart(t, s, s.Name, true, 0, 0) })
		isolatedStart(t, s.Name+"_custom", func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			g := privateGenesis(s.Name, uint64(73+i))
			hash := seedIdentity(t, dirs, g, 0)
			require.Empty(t, chainspec.ChainSpecsByGenesisHash(hash))
			tester, err := startStored(t, dirs, g, s.Name, true, 0)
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
			hash := seedIdentity(t, dirs, g, 0)
			require.Empty(t, g.Config.ChainName)
			first, err := startStored(t, dirs, g, "dev", true, 0)
			require.NoError(t, err)
			checkGenesis(t, first.ChainDB, hash, g)
			require.NoError(t, first.Close())
			tester, err := startStored(t, dirs, g, "dev", true, 0)
			require.NoError(t, err)
			defer func() { require.NoError(t, tester.Close()) }()
			checkGenesis(t, tester.ChainDB, hash, g)
		})
	}
}

func startFromDisk(t *testing.T, cfg *ethconfig.Config, dl *downloadercfg.Cfg) (kv.RoDB, error) {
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
	return backend.ChainDB(), nil
}

type diskStarter struct {
	name  string
	start func(*testing.T, *ethconfig.Config, *downloadercfg.Cfg) (kv.RoDB, error)
}

func startWithHarnessOptions(t *testing.T, cfg *ethconfig.Config, dl *downloadercfg.Cfg) (kv.RoDB, error) {
	t.Helper()
	var live *ethconfig.Config
	args := engineapitester.EngineApiTesterInitArgs{
		DataDir: cfg.Dirs.DataDir, Logger: log.New(), Genesis: chainspec.DeveloperGenesisBlock(),
		NoEmptyBlock1: true, DisableTxPool: true,
		EthConfigTweaker: func(c *ethconfig.Config) {
			pool := c.TxPool
			*c = *cfg
			c.TxPool = pool
			live = c
		},
	}
	args.NoGenesisCommit = true
	args.DownloaderCfg = dl
	tester, err := engineapitester.InitialiseEngineApiTester(t.Context(), args)
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { require.NoError(t, tester.Close()) })
	cfg.CaplinConfig.NetworkId = live.CaplinConfig.NetworkId
	cfg.InternalCL = live.InternalCL
	return tester.ChainDB, nil
}

func diskConfig(dirs datadir.Dirs) *ethconfig.Config {
	cfg := ethconfig.Defaults
	cfg.Sync.ParallelStateFlushing = false
	cfg.Dirs = dirs
	cfg.TxPool.Disable = true
	cfg.KeepStoredChainConfig = true
	cfg.Snapshot.NoDownloader = true
	cfg.InternalCL = false
	cfg.Snapshot.ChainName = "mainnet"
	cfg.StateCacheBudget = datasize.MB
	return &cfg
}

func genesisFileFlag(t *testing.T, dirs datadir.Dirs, g *types.Genesis) string {
	t.Helper()
	file := filepath.Join(dirs.DataDir, "genesis.json")
	data, err := json.Marshal(g)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(file, data, 0o600))
	return "--override.genesis=" + file
}

func TestGenesisFileRestartUsesHashBeforeEffectiveChainName(t *testing.T) {
	for i, s := range []chainspec.Spec{chainspec.Sepolia, chainspec.Chiado} {
		for _, changeHash := range []bool{false, true} {
			isolatedStart(t, fmt.Sprintf("%s_%t", s.Name, changeHash), func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				stored := s.Genesis()
				hash := seedIdentity(t, dirs, stored, 0)
				supplied := *stored
				supplied.Config = stored.Config.Copy()
				supplied.Config.ChainName = "renamed-" + s.Name
				if changeHash {
					supplied.GasLimit = stored.GasLimit + uint64(i+1)
				}
				block, ts, err := genesiswrite.GenesisToBlock(&supplied)
				require.NoError(t, err)
				newHash := block.Hash()
				ts.Close()
				require.Equal(t, changeHash, newHash != hash, "stored %s, supplied %s", hash, newHash)
				cfg := diskConfig(dirs)
				parseStartFlags(t, cfg, "mainnet", false, genesisFileFlag(t, dirs, &supplied), "--downloader.api.addr=127.0.0.1:1")
				cfg.InternalCL = false
				cfg.TxPool.Disable = true
				cfg.Snapshot.NoDownloader = true
				cfg.Snapshot.DownloaderAddr = ""
				cfg.KeepStoredChainConfig = true
				db, err := startFromDisk(t, cfg, nil)
				if !changeHash {
					require.NoError(t, err)
					checkGenesis(t, db, hash, stored)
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
			isolatedStart(t, fmt.Sprintf("%s_%t", s.Name, invalid), func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				g := s.Genesis()
				hash := seedIdentity(t, dirs, g, 0)
				if invalid {
					db := identityDB(t, dirs)
					err := db.Update(t.Context(), func(tx kv.RwTx) error {
						return tx.Put(kv.ConfigTable, hash[:], []byte("{"))
					})
					db.Close()
					require.NoError(t, err)
				}
				cfg := diskConfig(dirs)
				cfg.Snapshot.ChainName = s.Name
				db, err := startFromDisk(t, cfg, nil)
				if !invalid {
					require.NoError(t, err)
					checkGenesis(t, db, hash, g)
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

func TestEmptyDatadirWritesDefaultGenesis(t *testing.T) {
	for _, emptyDB := range []bool{false, true} {
		for _, runner := range diskStarters {
			isolatedStart(t, fmt.Sprint(emptyDB)+"_"+runner.name, func(t *testing.T) {
				dirs := datadir.New(t.TempDir())
				if emptyDB {
					db := identityDB(t, dirs)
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
				cfg := diskConfig(dirs)
				parseStartFlags(t, cfg, "mainnet", false, "--downloader.api.addr=127.0.0.1:1")
				cfg.InternalCL = false
				cfg.TxPool.Disable = true
				cfg.Snapshot.NoDownloader = true
				cfg.Snapshot.DownloaderAddr = ""
				cfg.KeepStoredChainConfig = true
				db, err := runner.start(t, cfg, nil)
				require.NoError(t, err)
				checkGenesis(t, db, chainspec.Mainnet.GenesisHash, chainspec.Mainnet.Genesis())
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
			_, _ = fmt.Fprintln(w, "'salt-blocks.txt' = 'dadadadadadadadadadadadadadadadadadadada'")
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

var (
	nodeStarter  = diskStarter{"node", startFromDisk}
	diskStarters = []diskStarter{nodeStarter, {"harness", startWithHarnessOptions}}
)

func startWithSources(t *testing.T, runner diskStarter, g *types.Genesis, stored bool, effective string, explicit bool, networkFlag string, custom bool) {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	sources := recordStartSources(t)
	require.NoError(t, os.MkdirAll(dirs.Log, 0o700))
	var h common.Hash
	var args []string
	if stored {
		h = seedIdentity(t, dirs, g, 0)
	} else {
		require.NoFileExists(t, filepath.Join(dirs.Chaindata, "mdbx.dat"))
		b, ts, err := genesiswrite.GenesisToBlock(g)
		require.NoError(t, err)
		h = b.Hash()
		ts.Close()
		args = append(args, genesisFileFlag(t, dirs, g))
	}
	if networkFlag != "" {
		args = append(args, "--networkid="+networkFlag)
	}
	args = append(args, "--"+utils.SnapChainTomlURLFlag.Name+"="+sources.url+"/manifest.toml")
	cfg := diskConfig(dirs)
	dl := parseStartFlags(t, cfg, effective, explicit, args...)
	require.NotNil(t, dl)
	require.False(t, cfg.Snapshot.NoDownloader)
	if runner.name == "harness" && stored && !explicit && networkFlag == "" {
		cfg.NetworkID = 0
	}
	require.Equal(t, !stored, cfg.GenesisFromFile)
	cfg.TxPool.Disable = true
	cfg.KeepStoredChainConfig = true
	cfg.InternalCL = true
	cfg.CaplinConfig.NetworkId = clparams.CustomNetwork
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
	if custom {
		t.Cleanup(func() {
			select {
			case network := <-sources.checkpoints:
				t.Errorf("custom execution chain contacted checkpoint for beacon network %s", network)
			default:
			}
		})
	}
	db, err := runner.start(t, cfg, dl)
	require.NoError(t, err)
	checkGenesis(t, db, h, g)
	_, pattern := http.DefaultServeMux.Handler(httptest.NewRequestWithContext(t.Context(), http.MethodGet, downloader.TorrentClientStatusPath, nil))
	if custom {
		require.Empty(t, chainspec.ChainSpecsByGenesisHash(h))
		assert.EqualValues(t, 0, sources.manifests.Load(), "manifest GETs on custom chain")
		assert.EqualValues(t, 0, sources.webseedLists.Load(), "webseed list GETs on custom chain")
		assert.EqualValues(t, 0, sources.webseedFiles.Load(), "webseed file GETs on custom chain")
		assert.Empty(t, pattern, "local downloader registered its status handler")
		assert.NoFileExists(t, filepath.Join(dirs.Downloader, "mdbx.dat"))
		assert.False(t, cfg.InternalCL && clparams.EmbeddedSupported(uint64(cfg.CaplinConfig.NetworkId)), "selected public Caplin network %d", cfg.CaplinConfig.NetworkId)
		return
	}
	require.EqualValues(t, 1, sources.manifests.Load(), "known manifest GETs")
	require.Positive(t, sources.webseedLists.Load(), "known webseed list GETs")
	require.Equal(t, downloader.TorrentClientStatusPath, pattern)
	require.FileExists(t, filepath.Join(dirs.Downloader, "mdbx.dat"))
	if !explicit {
		return
	}
	_, _, want, err := clparams.GetConfigsByNetworkName(g.Config.ChainName)
	require.NoError(t, err)
	select {
	case actual := <-sources.checkpoints:
		require.Equal(t, fmt.Sprint(want), actual, "Caplin checkpoint network")
	case <-time.After(20 * time.Second):
		t.Fatalf("no Caplin checkpoint request for network %d", want)
	}
}

func TestCustomRestartDisablesPublicSources(t *testing.T) {
	for _, runner := range diskStarters {
		for i, flag := range []string{"", "1"} {
			isolatedStart(t, runner.name+"_custom_"+flag, func(t *testing.T) {
				startWithSources(t, runner, privateGenesis("mainnet", uint64(130+i)), true, "mainnet", false, flag, true)
			})
			isolatedStart(t, runner.name+"_known_"+flag, func(t *testing.T) {
				startWithSources(t, runner, chainspec.Mainnet.Genesis(), true, "mainnet", false, flag, false)
			})
		}
	}
}

func TestCustomFirstStartDisablesPublicSources(t *testing.T) {
	for _, runner := range diskStarters {
		for i, s := range []chainspec.Spec{chainspec.Mainnet, chainspec.Sepolia} {
			isolatedStart(t, runner.name+"_"+s.Name+"_custom", func(t *testing.T) {
				startWithSources(t, runner, privateGenesis(s.Name, uint64(170+i)), false, s.Name, false, "", true)
			})
			isolatedStart(t, runner.name+"_"+s.Name+"_known", func(t *testing.T) { startWithSources(t, runner, s.Genesis(), false, s.Name, false, "", false) })
		}
	}
}

func TestEmbeddedCaplinUsesStoredChainWithDifferentNetworkID(t *testing.T) {
	for _, s := range []chainspec.Spec{chainspec.Sepolia, chainspec.Chiado} {
		for _, id := range []string{"1", s.Config.ChainID.String(), "87654321"} {
			isolatedStart(t, s.Name+"_"+id, func(t *testing.T) { startWithSources(t, nodeStarter, s.Genesis(), true, s.Name, true, id, false) })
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
		isolatedStart(t, tc.name, func(t *testing.T) {
			cfg := diskConfig(datadir.New(t.TempDir()))
			flags := append([]string{"--downloader.api.addr=127.0.0.1:1"}, tc.flags...)
			parseStartFlags(t, cfg, tc.chain, tc.explicit, flags...)
			require.Equal(t, tc.explicit, cfg.ExplicitChain)
		})
	}
}

func TestSuppliedBeaconConfigUsesOnlyExplicitBootnodes(t *testing.T) {
	for _, preset := range []string{"minimal", "mainnet"} {
		t.Run(preset, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(file, []byte("PRESET_BASE: "+preset+"\n"), 0o600))
			key, err := crypto.GenerateKey()
			require.NoError(t, err)
			loopback := enode.NewV4(&key.PublicKey, net.IPv4(127, 0, 0, 1), 9000, 9000).URLv4()
			for _, explicit := range [][]string{nil, {loopback}} {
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
			fixture := diskConfig(dirs)
			parseStartFlags(t, fixture, "dev", true, "--dev.slot-time="+fmt.Sprint(seconds), "--downloader.api.addr=127.0.0.1:1")
			g := privateGenesis("mainnet", seconds)
			hash := seedIdentity(t, dirs, g, 0)
			sources := recordStartSources(t)
			clparams.ConfigurableCheckpointsURLs = []string{sources.url + "/checkpoint/supplied"}
			cfg := diskConfig(dirs)
			cfg.InternalCL = true
			cfg.CaplinConfig.CustomGenesisStatePath = fixture.CaplinConfig.CustomGenesisStatePath
			cfg.CaplinConfig.CustomConfigPath = fixture.CaplinConfig.CustomConfigPath
			cfg.CaplinConfig.CaplinNAT = "none"
			cfg.CaplinConfig.BootstrapNodes = loopbackBootnodes(t)
			cfg.CaplinConfig.StaticPeers = []string{}
			db, err := startFromDisk(t, cfg, nil)
			require.NoError(t, err)
			checkGenesis(t, db, hash, g)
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
		seedIdentity(t, dirs, chainspec.Sepolia.Genesis(), 0)
		cfg := diskConfig(dirs)
		cmd := cli.Command{Flags: []cli.Flag{&utils.ChainFlag, &utils.NetworkIdFlag, &utils.DownloaderAddrFlag}, Action: func(ctx context.Context, cmd *cli.Command) error {
			utils.SetEthConfig(ctx, cmd, &nodecfg.Config{Dirs: dirs}, cfg, log.New())
			return nil
		}}
		require.NoError(t, cmd.Run(t.Context(), []string{"erigon", "--networkid=87654321", "--downloader.api.addr=127.0.0.1:1"}))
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
		seedIdentity(t, dirs, privateGenesis("private", 758), 0)
		cfg := diskConfig(dirs)
		parseStartFlags(t, cfg, "mainnet", false, "--downloader.api.addr=127.0.0.1:1")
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
			g := *chainspec.Mainnet.Genesis()
			g.Config = g.Config.Copy()
			g.Config.ChainName = "private-shadow"
			require.Equal(t, chainspec.Mainnet.GenesisHash, seedIdentity(t, dirs, &g, 0))
			sources := recordStartSources(t)
			cfg := diskConfig(dirs)
			dl := parseStartFlags(t, cfg, "mainnet", false)
			cfg.KeepStoredChainConfig = keep
			cfg.InternalCL = false
			cfg.Snapshot.NoDownloader = true
			db, err := startFromDisk(t, cfg, dl)
			require.NoError(t, err)
			assert.EqualValues(t, 0, sources.webseedLists.Load(), "public webseed list requests")
			checkGenesis(t, db, chainspec.Mainnet.GenesisHash, &g)
		})
	}
}

func TestForeignGenesisOverridePreservesBlobCutoff(t *testing.T) {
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
		require.Equal(t, chainspec.Sepolia.GenesisHash, seedIdentity(t, dirs, chainspec.Sepolia.Genesis(), 17))
		cfg := diskConfig(dirs)
		parseStartFlags(t, cfg, "mainnet", false, genesisFileFlag(t, dirs, chainspec.Hoodi.Genesis()), "--downloader.api.addr=127.0.0.1:1")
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
		seedIdentity(t, dirs, chainspec.Mainnet.Genesis(), 0)
		cfg := diskConfig(dirs)
		sources := recordStartSources(t)
		var dl *downloadercfg.Cfg
		cmd := cli.Command{Flags: []cli.Flag{&utils.ChainFlag, &utils.WebSeedsFlag}, Action: func(ctx context.Context, cmd *cli.Command) error {
			require.True(t, cmd.IsSet(utils.WebSeedsFlag.Name))
			dl = utils.SetEthConfig(ctx, cmd, &nodecfg.Config{Dirs: dirs}, cfg, log.New())
			return nil
		}}
		require.NoError(t, cmd.Run(t.Context(), []string{"erigon", "--webseed="}))
		cfg.InternalCL = false
		cfg.Snapshot.NoDownloader = true
		_, err := startFromDisk(t, cfg, dl)
		require.NoError(t, err)
		assert.EqualValues(t, 0, sources.webseedLists.Load(), "default list GETs with --webseed=")
		assert.Empty(t, dl.WebSeedUrls)
	})
}

func TestUnreadableDatabaseAtNodeStartGivesRemovalHint(t *testing.T) {
	isolatedStart(t, "damaged_file", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Chaindata, "mdbx.dat"), bytes.Repeat([]byte{0x77}, 64*1024), 0o600))
		_, err := startFromDisk(t, diskConfig(dirs), nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "remove the chaindata directory")
	})
}

func TestRegisteredELChainWithoutEmbeddedCL(t *testing.T) {
	isolatedStart(t, "test", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		g := *chainspec.Test.Genesis()
		g.Config = g.Config.Copy()
		g.Config.ChainName = chainspec.Test.Name
		require.Equal(t, chainspec.Test.GenesisHash, seedIdentity(t, dirs, &g, 0))
		cfg := diskConfig(dirs)
		cfg.Snapshot.ChainName = chainspec.Test.Name
		_, err := startFromDisk(t, cfg, nil)
		require.NoError(t, err, "EL-only start with a known identity")
	})
}

func TestOverrideWithSharedHashUsesStoredNameForPublicSources(t *testing.T) {
	for _, keep := range []bool{true, false} {
		isolatedStart(t, fmt.Sprint(keep), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			require.Equal(t, chainspec.Mainnet.GenesisHash, seedIdentity(t, dirs, chainspec.Bloatnet.Genesis(), 0))
			sources := recordStartSources(t)
			cfg := diskConfig(dirs)
			dl := parseStartFlags(t, cfg, "mainnet", false, genesisFileFlag(t, dirs, chainspec.Mainnet.Genesis()))
			cfg.KeepStoredChainConfig = keep
			cfg.InternalCL = false
			cfg.Snapshot.NoDownloader = true
			_, err := startFromDisk(t, cfg, dl)
			require.NoError(t, err)
			for len(sources.webseedNames) > 0 {
				assert.NotEqual(t, "mainnet.toml", <-sources.webseedNames, "mainnet webseed GET on stored bloatnet")
			}
		})
	}
}

func TestCustomRestartUsesSuppliedForkSchedule(t *testing.T) {
	for _, name := range []string{"private", "dev"} {
		isolatedStart(t, name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			g := chainspec.DeveloperGenesisBlock()
			if name == "private" {
				g.Config.ChainName = name
			} else {
				first := diskConfig(dirs)
				parseStartFlags(t, first, "dev", true, "--downloader.api.addr=127.0.0.1:1")
				g = first.Genesis
			}
			g.Config.AmsterdamTime = common.NewUint64(900)
			hash := seedIdentity(t, dirs, g, 0)
			require.Equal(t, chainidentity.Custom, chainidentity.Resolve(hash, g.Config.ChainName))
			g.Config.AmsterdamTime = common.NewUint64(1800)
			cfg := diskConfig(dirs)
			parseStartFlags(t, cfg, "mainnet", false, genesisFileFlag(t, dirs, g), "--downloader.api.addr=127.0.0.1:1")
			require.False(t, cfg.KeepStoredChainConfig)
			cfg.Snapshot.NoDownloader = true
			db, err := startFromDisk(t, cfg, nil)
			require.NoError(t, err)
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				stored, err := rawdb.ReadChainConfig(tx, hash)
				require.NoError(t, err)
				require.NotNil(t, stored.AmsterdamTime)
				require.EqualValues(t, 1800, *stored.AmsterdamTime, "Amsterdam time after --override.genesis")
				return nil
			}))
		})
	}
}

func TestPrivateNetworkIDLoadsStoredSnapshotSources(t *testing.T) {
	for _, flag := range []string{"--chain=sepolia", "--networkid=87654321"} {
		isolatedStart(t, flag, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			seedIdentity(t, dirs, chainspec.Sepolia.Genesis(), 0)
			sources := recordStartSources(t)
			cfg := diskConfig(dirs)
			var dl *downloadercfg.Cfg
			cmd := cli.Command{Flags: []cli.Flag{&utils.ChainFlag, &utils.NetworkIdFlag, &utils.SnapChainTomlURLFlag}, Action: func(ctx context.Context, cmd *cli.Command) error {
				dl = utils.SetEthConfig(ctx, cmd, &nodecfg.Config{Dirs: dirs}, cfg, log.New())
				return nil
			}}
			require.NoError(t, cmd.Run(t.Context(), []string{"erigon", flag, "--" + utils.SnapChainTomlURLFlag.Name + "=" + sources.url + "/manifest.toml"}))
			require.NotNil(t, dl)
			require.False(t, cfg.Snapshot.NoDownloader)
			cfg.CaplinConfig.BootstrapNodes = loopbackBootnodes(t)
			dl.ClientConfig.DisableTrackers = true
			dl.ClientConfig.NoDHT = true
			dl.ClientConfig.NoDefaultPortForwarding = true
			dl.ClientConfig.DisableIPv6 = true
			dl.ClientConfig.ListenHost = func(string) string { return "127.0.0.1" }
			dl.ClientConfig.ListenPort = 0
			_, err := startFromDisk(t, cfg, dl)
			require.NoError(t, err)
			require.Equal(t, "sepolia", cfg.Snapshot.ChainName)
			select {
			case network := <-sources.checkpoints:
				require.Equal(t, fmt.Sprint(chainspec.SepoliaChainID), network)
			case <-time.After(15 * time.Second):
				t.Fatal("no checkpoint request")
			}
			assert.Positive(t, sources.webseedLists.Load(), "Sepolia webseed list GETs")
			assert.EqualValues(t, 1, sources.manifests.Load(), "Sepolia manifest GETs")
			assert.FileExists(t, filepath.Join(dirs.Downloader, "mdbx.dat"))
		})
	}
}

func TestSharedGenesisOverrideKeepsCaplinOnStoredNetwork(t *testing.T) {
	isolatedStart(t, "bloatnet_on_mainnet", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		require.Equal(t, chainspec.Mainnet.GenesisHash, seedIdentity(t, dirs, chainspec.Mainnet.Genesis(), 0))
		sources := recordStartSources(t)
		cfg := diskConfig(dirs)
		parseStartFlags(t, cfg, "mainnet", false, genesisFileFlag(t, dirs, chainspec.Bloatnet.Genesis()), "--downloader.api.addr=127.0.0.1:1")
		require.False(t, cfg.KeepStoredChainConfig)
		cfg.Snapshot.NoDownloader = true
		_, err := startFromDisk(t, cfg, nil)
		require.NoError(t, err)
		select {
		case network := <-sources.checkpoints:
			require.Equal(t, fmt.Sprint(chainspec.MainnetChainID), network, "checkpoint network on stored mainnet")
		case <-time.After(15 * time.Second):
			t.Fatal("no checkpoint request")
		}
	})
}

func TestBloatnetGenesisFileRetainsStoredPublicSources(t *testing.T) {
	isolatedStart(t, "same_file", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		g := chainspec.Bloatnet.Genesis()
		seedIdentity(t, dirs, g, 0)
		sources := recordStartSources(t)
		cfg := diskConfig(dirs)
		dl := parseStartFlags(t, cfg, "mainnet", false, genesisFileFlag(t, dirs, g), "--"+utils.SnapChainTomlURLFlag.Name+"="+sources.url+"/manifest.toml")
		require.True(t, cfg.InternalCL)
		cfg.CaplinConfig.BootstrapNodes = loopbackBootnodes(t)
		dl.ClientConfig.DisableTrackers = true
		dl.ClientConfig.NoDHT = true
		dl.ClientConfig.NoDefaultPortForwarding = true
		dl.ClientConfig.DisableIPv6 = true
		dl.ClientConfig.ListenHost = func(string) string { return "127.0.0.1" }
		dl.ClientConfig.ListenPort = 0
		_, err := startFromDisk(t, cfg, dl)
		require.NoError(t, err)
		assert.EqualValues(t, 1, sources.manifests.Load(), "manifest GETs for stored bloatnet")
		assert.Equal(t, clparams.NetworkType(chainspec.BloatnetNetworkID), cfg.CaplinConfig.NetworkId, "Caplin network for stored bloatnet")
		assert.True(t, cfg.InternalCL, "embedded Caplin on a stored public chain")
	})
}

func TestBlockReaderKeepsEffectiveNameAfterGenesisOverride(t *testing.T) {
	isolatedStart(t, "stored_bloatnet", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		seedIdentity(t, dirs, chainspec.Bloatnet.Genesis(), 0)
		sources := recordStartSources(t)
		cfg := diskConfig(dirs)
		dl := parseStartFlags(t, cfg, "mainnet", false, genesisFileFlag(t, dirs, chainspec.Mainnet.Genesis()))
		cfg.Snapshot.NoDownloader = true
		cfg.CaplinConfig.BootstrapNodes = loopbackBootnodes(t)
		_, err := startFromDisk(t, cfg, dl)
		require.NoError(t, err)
		require.Equal(t, "bloatnet", dl.ChainName)
		select {
		case name := <-sources.webseedNames:
			require.Equal(t, "bloatnet.toml", name)
		default:
			t.Fatal("no webseed list request")
		}
		select {
		case network := <-sources.checkpoints:
			require.Equal(t, fmt.Sprint(chainspec.BloatnetNetworkID), network)
		case <-time.After(15 * time.Second):
			t.Fatal("no checkpoint request")
		}
		require.Equal(t, dl.ChainName, cfg.Snapshot.ChainName, "snapshot name after SetUpBlockReader")
	})
}

func TestRejectedGenesisKeepsEffectiveName(t *testing.T) {
	isolatedStart(t, "sepolia", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		seedIdentity(t, dirs, chainspec.Sepolia.Genesis(), 0)
		cfg := diskConfig(dirs)
		dl := parseStartFlags(t, cfg, "mainnet", false, genesisFileFlag(t, dirs, chainspec.Hoodi.Genesis()), "--downloader.api.addr=127.0.0.1:1")
		_, err := startFromDisk(t, cfg, dl)
		var mismatch *genesiswrite.GenesisMismatchError
		require.ErrorAs(t, err, &mismatch)
		require.Equal(t, chainspec.Hoodi.GenesisHash, mismatch.New)
		require.Equal(t, "mainnet", cfg.Snapshot.ChainName, "effective name after rejected genesis")
	})
}

func TestPrivateSnapshotRestartCreatesMissingSalts(t *testing.T) {
	isolatedStart(t, "implicit_mainnet", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		seedIdentity(t, dirs, privateGenesis("private", 971), 0)
		cfg := diskConfig(dirs)
		dl := parseStartFlags(t, cfg, "mainnet", false)
		dl.ClientConfig.DisableTrackers = true
		dl.ClientConfig.NoDHT = true
		dl.ClientConfig.NoDefaultPortForwarding = true
		dl.ClientConfig.DisableIPv6 = true
		dl.ClientConfig.ListenHost = func(string) string { return "127.0.0.1" }
		dl.ClientConfig.ListenPort = 0
		require.False(t, cfg.Snapshot.NoDownloader)
		salts := []string{"salt-blocks.txt", "salt-state.txt"}
		for _, name := range salts {
			if err := dir.RemoveFile(filepath.Join(dirs.Snap, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
		}
		_, err := startFromDisk(t, cfg, dl)
		require.NoError(t, err)
		for _, name := range salts {
			_, err := os.Stat(filepath.Join(dirs.Snap, name))
			if errors.Is(err, os.ErrNotExist) {
				t.Errorf("private restart with effective name %q left %s absent", cfg.Snapshot.ChainName, name)
			} else {
				require.NoError(t, err)
			}
		}
	})
}

func TestPrivateDevRestartCreatesSaltsForPublicName(t *testing.T) {
	isolatedStart(t, "sepolia", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		require.NoError(t, os.MkdirAll(dirs.Log, 0o700))
		g := privateGenesis("sepolia", 12377)
		hash := seedIdentity(t, dirs, g, 0)
		require.Empty(t, chainspec.ChainSpecsByGenesisHash(hash))
		cfg := diskConfig(dirs)
		dl := parseStartFlags(t, cfg, "dev", true)
		cfg.InternalCL = false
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
		checkGenesis(t, db, hash, g)
		for _, salt := range salts {
			if _, err := os.Stat(filepath.Join(dirs.Snap, salt)); errors.Is(err, os.ErrNotExist) {
				t.Errorf("custom genesis named sepolia left %s absent", salt)
			} else {
				require.NoError(t, err)
			}
		}
	})
}
